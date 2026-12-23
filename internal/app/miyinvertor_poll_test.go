package app

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/clock"
	"energy-mk/internal/logging"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
	"energy-mk/internal/source/miyinvertor"
	"energy-mk/internal/source/offenergy"
	"energy-mk/internal/source/ranok"
	"energy-mk/internal/store"
)

// --- fakes -------------------------------------------------------------------

type fakeOperatorHealth struct {
	mu   sync.Mutex
	byOp map[model.OperatorID]model.SourceHealth
}

func (f *fakeOperatorHealth) LoadSourceHealth(_ context.Context, _ model.SourceID, _ model.RegionID, operator model.OperatorID) (model.SourceHealth, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	health, ok := f.byOp[operator]
	return health, ok, nil
}

func (f *fakeOperatorHealth) SaveSourceHealth(_ context.Context, health model.SourceHealth) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.byOp[health.Operator] = health
	return nil
}

func (f *fakeOperatorHealth) get(operator model.OperatorID) (model.SourceHealth, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	health, ok := f.byOp[operator]
	return health, ok
}

type fakeOperatorSink struct {
	mu        sync.Mutex
	byOp      map[model.OperatorID][]model.Snapshot
	saveError error
}

func (f *fakeOperatorSink) SaveSnapshots(_ context.Context, snapshots []model.Snapshot) error {
	if f.saveError != nil {
		return f.saveError
	}
	if len(snapshots) == 0 {
		return nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	operator := snapshots[0].Operator
	f.byOp[operator] = append(f.byOp[operator], snapshots...)
	return nil
}

func (f *fakeOperatorSink) get(operator model.OperatorID) []model.Snapshot {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]model.Snapshot(nil), f.byOp[operator]...)
}

type fakeOperatorObservations struct {
	mu   sync.Mutex
	seen map[string]observation
}

func observationMapKey(key observationKey, digest string) string {
	return string(key.Operator) + "/" + string(key.Queue) + "/" + key.DateLabel + "/" + digest
}

func (f *fakeOperatorObservations) Observation(_ context.Context, key observationKey, digest string) (observation, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	prior, ok := f.seen[observationMapKey(key, digest)]
	return prior, ok, nil
}

// SaveObservation mirrors the store's insert-on-conflict-do-nothing: a
// recurring digest keeps the first observation already recorded for it.
func (f *fakeOperatorObservations) SaveObservation(_ context.Context, observation observation) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := observationMapKey(observation.Key, observation.Digest)
	if _, exists := f.seen[key]; !exists {
		f.seen[key] = observation
	}
	return nil
}

// recordingTransport serves miyinvertor pages from a map and records every
// requested path, so a test can prove no other source is ever queried.
type recordingTransport struct {
	mu       sync.Mutex
	pages    map[string][]byte
	failures map[string]bool
	requests []string
	unmapped []string
}

func (r *recordingTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	r.mu.Lock()
	r.requests = append(r.requests, request.URL.Path)
	fail := r.failures[request.URL.Path]
	body, ok := r.pages[request.URL.Path]
	if !ok && !fail {
		r.unmapped = append(r.unmapped, request.URL.Path)
	}
	r.mu.Unlock()
	if fail {
		return &http.Response{
			StatusCode: http.StatusNotFound,
			Status:     "404 Not Found",
			Header:     http.Header{"Content-Type": {"text/plain"}},
			Body:       http.NoBody,
			Request:    request,
		}, nil
	}
	if !ok {
		return nil, errors.New("recording transport: unexpected request " + request.URL.Path)
	}
	return &http.Response{
		StatusCode: http.StatusOK,
		Status:     "200 OK",
		Header:     http.Header{"Content-Type": {"text/html; charset=utf-8"}},
		Body:       io.NopCloser(bytes.NewReader(body)),
		Request:    request,
	}, nil
}

func (r *recordingTransport) paths() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.requests...)
}

// pageTransport serves the captured pages for the requested paths.
type pageBody struct{ body []byte }

func readMiyinvertorFixture(t *testing.T, name string) []byte {
	t.Helper()
	body, err := os.ReadFile(filepath.Join("..", "source", "miyinvertor", "testdata", name))
	if err != nil {
		t.Fatalf("read fixture %s: %v", name, err)
	}
	return body
}

// dnemBody derives the ДнЕМ page from the captured ЦЕК page: the parser sees
// the same layout with the operator identity in both title and heading.
func dnemBody(t *testing.T) []byte {
	t.Helper()
	body := string(readMiyinvertorFixture(t, "dnipro-cek.html"))
	replaced := strings.ReplaceAll(body, "Дніпропетровська область (ЦЕК)", "Дніпропетровська область (ДнЕМ)")
	if replaced == body {
		t.Fatal("fixture identity was not replaced")
	}
	return []byte(replaced)
}

func dniproRegistry(t *testing.T) *source.RegionRegistry {
	t.Helper()
	var regions []source.Region
	for _, region := range source.DefaultRegions() {
		if region.ID == "dnipro" {
			regions = append(regions, region)
		}
	}
	registry, err := source.NewRegionRegistry(regions)
	if err != nil {
		t.Fatalf("region registry: %v", err)
	}
	return registry
}

func newOperatorPoller(t *testing.T, regions *source.RegionRegistry, now *clock.FakeClock, transport http.RoundTripper) (*miyinvertorPoller, *fakeOperatorHealth, *fakeOperatorSink) {
	t.Helper()
	client, err := miyinvertor.NewClient("https://miyinvertor.test",
		miyinvertor.WithHTTPClient(&http.Client{Transport: transport}),
		miyinvertor.WithNow(now.Now))
	if err != nil {
		t.Fatalf("miyinvertor client: %v", err)
	}
	plugin, err := miyinvertor.NewSource(client)
	if err != nil {
		t.Fatalf("miyinvertor source: %v", err)
	}
	registry, err := source.NewOperatorRegistry(plugin)
	if err != nil {
		t.Fatalf("operator registry: %v", err)
	}
	health := &fakeOperatorHealth{byOp: map[model.OperatorID]model.SourceHealth{}}
	sink := &fakeOperatorSink{byOp: map[model.OperatorID][]model.Snapshot{}}
	poller := &miyinvertorPoller{
		policy:       policyForTestRegions(regions),
		registry:     registry,
		regions:      regions,
		clock:        now,
		health:       health,
		sink:         sink,
		observations: &fakeOperatorObservations{seen: map[string]observation{}},
		thresholds:   ranok.Thresholds{FetchRecency: time.Hour, MaxPublicationAge: 24 * time.Hour},
		source:       miyinvertor.SourceID,
	}
	return poller, health, sink
}

func policyForTestRegions(regions *source.RegionRegistry) regionalPolicyReader {
	policies := make(map[model.RegionID]store.RegionalPolicy)
	for _, region := range regions.Regions() {
		policy := store.RegionalPolicy{RegionID: string(region.ID), Enabled: region.Enabled}
		for _, operator := range region.Operators {
			op := store.OperatorRegionalPolicy{OperatorID: string(operator.ID)}
			for _, provider := range operator.ScheduleProviders {
				endpoint := "gpv"
				if provider != "official" {
					for _, binding := range operator.Bindings {
						if binding.Source == provider {
							endpoint = binding.Slug
							break
						}
					}
				}
				op.Routes = append(op.Routes, store.RegionalRoute{SourceID: string(provider), EndpointID: endpoint})
			}
			policy.Operators = append(policy.Operators, op)
		}
		policies[region.ID] = policy
	}
	return regionalPolicyReaderFunc(func(_ context.Context, region model.RegionID) (store.RegionalPolicy, error) {
		policy, ok := policies[region]
		if !ok {
			return store.RegionalPolicy{}, store.ErrUnsupportedRegionalPolicy
		}
		return policy, nil
	})
}

func operatorResultFor(round OperatorPollRound, operator model.OperatorID) (OperatorResult, bool) {
	for _, result := range round.Results {
		if result.Operator == operator {
			return result, true
		}
	}
	return OperatorResult{}, false
}

func operatorFailureFor(round OperatorPollRound, operator model.OperatorID) (OperatorFailure, bool) {
	for _, failure := range round.Failures {
		if failure.Operator == operator {
			return failure, true
		}
	}
	return OperatorFailure{}, false
}

// pollBoundaryRecorder observes attempt facts and body captures so a poll test
// can prove which responses became durable evidence.
type pollBoundaryRecorder struct {
	mu       sync.Mutex
	endpoint map[string]string
	facts    map[string]source.AttemptFacts
	bodies   map[string][]byte
}

func newPollBoundaryRecorder() *pollBoundaryRecorder {
	return &pollBoundaryRecorder{
		endpoint: make(map[string]string),
		facts:    make(map[string]source.AttemptFacts),
		bodies:   make(map[string][]byte),
	}
}

func (r *pollBoundaryRecorder) Reserve(_ context.Context, _ string, _ string, endpoint string) (string, error) {
	id := endpoint + "/attempt"
	r.mu.Lock()
	defer r.mu.Unlock()
	r.endpoint[id] = endpoint
	return id, nil
}

func (r *pollBoundaryRecorder) Finish(_ context.Context, id string, facts source.AttemptFacts) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.facts[r.endpoint[id]] = facts
	return nil
}

func (r *pollBoundaryRecorder) CaptureBody(_ context.Context, id string, body []byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.bodies[r.endpoint[id]] = append([]byte(nil), body...)
}

func (r *pollBoundaryRecorder) fact(endpoint string) (source.AttemptFacts, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	facts, ok := r.facts[endpoint]
	return facts, ok
}

func (r *pollBoundaryRecorder) captured(endpoint string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, ok := r.bodies[endpoint]
	return ok
}

func TestMiyinvertorPollOversizedPageIsCapacityBeforeParse(t *testing.T) {
	now := clock.NewFakeClock(time.Date(2026, time.November, 23, 12, 0, 0, 0, time.UTC))
	oversized := strings.Repeat("x", 8*1024*1024+1)
	transport := &recordingTransport{
		pages: map[string][]byte{
			"/grafik/dnipro":     []byte(oversized),
			"/grafik/dnipro-cek": readMiyinvertorFixture(t, "dnipro-cek.html"),
		},
		failures: map[string]bool{},
	}
	poller, health, sink := newOperatorPoller(t, dniproRegistry(t), now, transport)
	recorder := newPollBoundaryRecorder()

	round := poller.Poll(source.WithAttemptRecorder(context.Background(), recorder))
	failure, ok := operatorFailureFor(round, "dnem")
	if !ok {
		t.Fatalf("oversized dnem page has no failure outcome: %+v", round)
	}
	if !errors.Is(failure.Err, miyinvertor.ErrPageTooLarge) || failure.ErrorClass != apperr.Class(miyinvertor.ErrPageTooLarge) {
		t.Fatalf("dnem failure = %+v, want the non-retryable size classification", failure)
	}
	if errors.Is(failure.Err, context.DeadlineExceeded) {
		t.Fatalf("oversized page was reported as a deadline: %v", failure.Err)
	}
	if len(sink.get("dnem")) != 0 {
		t.Fatalf("oversized page stored %d snapshots", len(sink.get("dnem")))
	}
	if recorder.captured("dnipro") {
		t.Fatal("oversized page body was captured as evidence")
	}
	facts, ok := recorder.fact("dnipro")
	if !ok || facts.Class != "size" || facts.Succeeded || facts.Bytes != int64(len(oversized)) {
		t.Fatalf("oversized attempt facts = %+v (present %v)", facts, ok)
	}
	if result, ok := operatorResultFor(round, "tsek"); !ok || len(result.Snapshots) != 24 {
		t.Fatalf("sibling tsek result = %+v (present %v), want unaffected pages", result, ok)
	}
	if degraded, ok := health.get("dnem"); !ok || degraded.ConsecutiveFailures != 1 {
		t.Fatalf("dnem health = %+v (present %v)", degraded, ok)
	}
}

// overflowOnlySource is an official-identity source that cannot supply
// independent catalogue evidence, so the poll boundary classifies only the
// failed schedule fetch.
type overflowOnlySource struct{}

func (overflowOnlySource) ID() model.SourceID { return offenergy.SourceID }
func (overflowOnlySource) Capabilities() []source.Capability {
	return []source.Capability{{Region: offenergy.Region, Kind: source.CapabilitySchedules, Operators: []model.OperatorID{offenergy.Operator}}}
}
func (overflowOnlySource) Fetch(context.Context, source.FetchRequest) ([]source.OperatorFetch, error) {
	return nil, errors.New("not used")
}

func TestOfficialEndpointOverflowIsCapacityBeforeParse(t *testing.T) {
	const limit = 64
	overflowPath := offenergy.PathTimeSeries
	var mu sync.Mutex
	requested := make(map[string]int)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		mu.Lock()
		requested[request.URL.Path]++
		mu.Unlock()
		if request.URL.Path == overflowPath {
			_, _ = io.WriteString(writer, strings.Repeat("x", limit+1))
			return
		}
		_, _ = io.WriteString(writer, `[]`)
	}))
	t.Cleanup(server.Close)
	client, err := offenergy.NewClient(server.URL, offenergy.WithMaxBodyBytes(limit), offenergy.WithRetryDelay(0))
	if err != nil {
		t.Fatal(err)
	}
	recorder := newPollBoundaryRecorder()
	outcomes, err := client.Fetch(source.WithAttemptRecorder(context.Background(), recorder), source.FetchRequest{Region: offenergy.Region, Kind: source.CapabilitySchedules})
	if err != nil || len(outcomes) != 1 {
		t.Fatalf("fetch = %+v, error = %v", outcomes, err)
	}
	if !errors.Is(outcomes[0].Err, apperr.ErrSourceUnavailable) || errors.Is(outcomes[0].Err, apperr.ErrPayloadIncompatible) || len(outcomes[0].Payload.Body) != 0 {
		t.Fatalf("overflow outcome = %+v, want a fetch/capacity failure without a body", outcomes[0])
	}
	mu.Lock()
	requests := make(map[string]int, len(requested))
	for path, count := range requested {
		requests[path] = count
	}
	mu.Unlock()
	if requests[overflowPath] != 1 {
		t.Fatalf("overflow endpoint requests = %d, want no retry", requests[overflowPath])
	}
	for path, count := range requests {
		if path == overflowPath {
			continue
		}
		if count != 1 {
			t.Fatalf("sibling endpoint %s requests = %d, want 1", path, count)
		}
	}
	for path := range requests {
		if _, pathErr := offenergyPathToID(path); pathErr != nil {
			t.Fatalf("unexpected endpoint %q", path)
		}
		if recorder.captured(offenergyPathToEndpointName(path)) {
			t.Fatalf("endpoint %s body was captured as parse-rejection evidence", path)
		}
	}

	now := clock.NewFakeClock(time.Date(2026, time.November, 30, 21, 20, 0, 0, time.UTC))
	health := &fakeOperatorHealth{byOp: map[model.OperatorID]model.SourceHealth{}}
	poller := &miyinvertorPoller{
		clock:      now,
		health:     health,
		sink:       &fakeOperatorSink{byOp: map[model.OperatorID][]model.Snapshot{}},
		thresholds: ranok.Thresholds{FetchRecency: time.Hour, MaxPublicationAge: 24 * time.Hour},
		source:     offenergy.SourceID,
	}
	region := source.Region{ID: offenergy.Region, Enabled: true}
	history := &historyResultState{parse: "failed", commit: "unattempted", stage: "fetch", class: "unknown"}
	ctx := context.WithValue(context.Background(), historyResultKey{}, history)
	selection := source.OperatorSelection{
		Source:     overflowOnlySource{},
		Capability: source.Capability{Region: offenergy.Region, Kind: source.CapabilitySchedules},
		Role:       source.OperatorRolePrimary,
	}
	result, failure, pollErr := poller.pollOperator(ctx, region, outcomes[0], selection, "")
	if result != nil || failure == nil || pollErr == nil {
		t.Fatalf("overflow poll outcome = %+v/%+v/%v", result, failure, pollErr)
	}
	if failure.ErrorClass != apperr.Class(apperr.ErrSourceUnavailable) || errors.Is(failure.Err, apperr.ErrPayloadIncompatible) {
		t.Fatalf("overflow failure = %+v, want fetch/capacity rather than parse rejection", failure)
	}
	if history.parse != "failed" || history.stage != "fetch" || history.class != "capacity" {
		t.Fatalf("history state = %+v, want fetch/capacity with no parser rejection", history)
	}
	if stored, ok := health.get(offenergy.Operator); !ok || stored.Incompatible || stored.IncompatibleCount != 0 {
		t.Fatalf("overflow health = %+v (present %v), want no payload-incompatibility record", stored, ok)
	}
}

// offenergyPathToID maps a request path back to the endpoint identity used by
// the history recorder, failing on any unexpected path.
func offenergyPathToID(path string) (string, error) {
	switch path {
	case offenergy.PathGPVQueues:
		return "gpv", nil
	case offenergy.PathTimeSeries:
		return "time_series", nil
	case offenergy.PathActiveDays:
		return "active", nil
	case offenergy.PathGAVQueues:
		return "gav", nil
	case offenergy.PathSGAVQueues:
		return "sgav", nil
	}
	return "", errors.New("unexpected official endpoint " + path)
}

func offenergyPathToEndpointName(path string) string {
	id, _ := offenergyPathToID(path)
	return id
}

// --- round behavior ----------------------------------------------------------

func TestMiyinvertorPollRoundIngestsBothDniproOperatorsIndependently(t *testing.T) {
	now := clock.NewFakeClock(time.Date(2026, time.November, 23, 12, 0, 0, 0, time.UTC))
	transport := &recordingTransport{
		pages: map[string][]byte{
			"/grafik/dnipro":     dnemBody(t),
			"/grafik/dnipro-cek": readMiyinvertorFixture(t, "dnipro-cek.html"),
		},
		failures: map[string]bool{},
	}
	poller, health, sink := newOperatorPoller(t, dniproRegistry(t), now, transport)

	round := poller.Poll(context.Background())
	if round.Err != nil {
		t.Fatalf("round error = %v", round.Err)
	}
	if len(round.Failures) != 0 {
		t.Fatalf("failures = %+v, want none", round.Failures)
	}
	if len(round.Results) != 2 {
		t.Fatalf("results = %d, want one per Dnipro operator", len(round.Results))
	}
	for _, operator := range []model.OperatorID{"dnem", "tsek"} {
		result, ok := operatorResultFor(round, operator)
		if !ok {
			t.Fatalf("missing result for %s", operator)
		}
		if result.Source != miyinvertor.SourceID || result.Region != "dnipro" {
			t.Fatalf("%s provenance = %s/%s", operator, result.Source, result.Region)
		}
		if len(result.Snapshots) != 24 {
			t.Fatalf("%s snapshots = %d, want 24", operator, len(result.Snapshots))
		}
		for _, snapshot := range result.Snapshots {
			if snapshot.Operator != operator {
				t.Fatalf("%s snapshot operator = %s", operator, snapshot.Operator)
			}
			if snapshot.Provenance.HasPublishedAt {
				t.Fatalf("%s snapshot must not carry a publication time", operator)
			}
			if snapshot.Stale {
				t.Fatalf("%s snapshot is stale after a fresh fetch", operator)
			}
		}
		stored, ok := health.get(operator)
		if !ok || stored.ConsecutiveFailures != 0 || stored.Stale {
			t.Fatalf("%s health = %+v (present %v)", operator, stored, ok)
		}
		if len(sink.get(operator)) != 24 {
			t.Fatalf("%s stored snapshots = %d, want 24", operator, len(sink.get(operator)))
		}
	}

	paths := transport.paths()
	sort.Strings(paths)
	want := []string{"/grafik/dnipro", "/grafik/dnipro-cek"}
	if len(paths) != len(want) || paths[0] != want[0] || paths[1] != want[1] {
		t.Fatalf("requested paths = %v, want only the miyinvertor operator pages %v", paths, want)
	}
}

func TestMiyinvertorPollRoundIsolatesEachDniproOperatorFailure(t *testing.T) {
	cases := []struct {
		name   string
		failed model.OperatorID
		path   string
	}{
		{name: "dnem fails, tsek usable", failed: "dnem", path: "/grafik/dnipro"},
		{name: "tsek fails, dnem usable", failed: "tsek", path: "/grafik/dnipro-cek"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			now := clock.NewFakeClock(time.Date(2026, time.November, 23, 12, 0, 0, 0, time.UTC))
			transport := &recordingTransport{
				pages: map[string][]byte{
					"/grafik/dnipro":     dnemBody(t),
					"/grafik/dnipro-cek": readMiyinvertorFixture(t, "dnipro-cek.html"),
				},
				failures: map[string]bool{testCase.path: true},
			}
			poller, health, sink := newOperatorPoller(t, dniproRegistry(t), now, transport)

			round := poller.Poll(context.Background())
			if !errors.Is(round.Err, apperr.ErrSourceUnavailable) {
				t.Fatalf("round error = %v, want a wrapped source-unavailable failure", round.Err)
			}
			healthy := model.OperatorID("dnem")
			if testCase.failed == "dnem" {
				healthy = "tsek"
			}
			result, ok := operatorResultFor(round, healthy)
			if !ok {
				t.Fatalf("usable operator %s has no result", healthy)
			}
			if result.Health.Stale || len(result.Snapshots) != 24 {
				t.Fatalf("%s result = %+v, want fresh usable data", healthy, result)
			}
			if len(sink.get(testCase.failed)) != 0 {
				t.Fatalf("failed operator %s must not store snapshots", testCase.failed)
			}
			if len(sink.get(healthy)) != 24 {
				t.Fatalf("usable operator %s snapshots = %d, want 24", healthy, len(sink.get(healthy)))
			}

			failure, ok := operatorFailureFor(round, testCase.failed)
			if !ok {
				t.Fatalf("failed operator %s has no failure outcome", testCase.failed)
			}
			if failure.ErrorClass == "" || failure.Err == nil {
				t.Fatalf("%s failure = %+v, want a classified error", testCase.failed, failure)
			}

			degraded, ok := health.get(testCase.failed)
			if !ok || degraded.ConsecutiveFailures != 1 {
				t.Fatalf("%s health = %+v (present %v), want one recorded failure", testCase.failed, degraded, ok)
			}
			unaffected, ok := health.get(healthy)
			if !ok || unaffected.ConsecutiveFailures != 0 || unaffected.Stale {
				t.Fatalf("%s health = %+v (present %v), want an unaffected success", healthy, unaffected, ok)
			}

			paths := transport.paths()
			for _, path := range paths {
				if path != "/grafik/dnipro" && path != "/grafik/dnipro-cek" {
					t.Fatalf("unexpected request to %q: only miyinvertor pages may be fetched", path)
				}
			}
		})
	}
}

// malformedOperatorPage keeps the page title (the only operator identifier an
// operator page carries) but drops the queue structure, so the page parses as
// the requested operator and then fails structural validation.
func malformedOperatorPage(title string) []byte {
	return []byte("<html><head><title>" + title + "</title></head><body><p class=\"wait\">structure changed</p></body></html>")
}

// TestMiyinvertorPollRoundIsolatesDniproMalformedPage proves operator
// isolation when one page is fetched successfully but its body is rejected by
// the parser: the round reports exactly one success and one failure in either
// direction, the healthy operator keeps usable fresh data, and no other source
// is contacted.
func TestMiyinvertorPollRoundIsolatesDniproMalformedPage(t *testing.T) {
	cases := []struct {
		name    string
		failed  model.OperatorID
		healthy model.OperatorID
		pages   map[string][]byte
	}{
		{
			name:    "malformed dnem page leaves tsek usable",
			failed:  "dnem",
			healthy: "tsek",
			pages: map[string][]byte{
				"/grafik/dnipro":     malformedOperatorPage("Дніпропетровська область"),
				"/grafik/dnipro-cek": readMiyinvertorFixture(t, "dnipro-cek.html"),
			},
		},
		{
			name:    "malformed tsek page leaves dnem usable",
			failed:  "tsek",
			healthy: "dnem",
			pages: map[string][]byte{
				"/grafik/dnipro":     dnemBody(t),
				"/grafik/dnipro-cek": malformedOperatorPage("Дніпропетровська область (ЦЕК)"),
			},
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			now := clock.NewFakeClock(time.Date(2026, time.November, 23, 12, 0, 0, 0, time.UTC))
			transport := &recordingTransport{pages: testCase.pages, failures: map[string]bool{}}
			poller, health, sink := newOperatorPoller(t, dniproRegistry(t), now, transport)

			round := poller.Poll(context.Background())
			if !errors.Is(round.Err, apperr.ErrPayloadIncompatible) {
				t.Fatalf("round error = %v, want a wrapped payload-incompatible failure", round.Err)
			}
			if len(round.Results) != 1 || len(round.Failures) != 1 {
				t.Fatalf("round results/failures = %d/%d, want exactly one of each: %+v", len(round.Results), len(round.Failures), round)
			}

			result, ok := operatorResultFor(round, testCase.healthy)
			if !ok {
				t.Fatalf("usable operator %s has no result", testCase.healthy)
			}
			if result.Source != miyinvertor.SourceID || result.Region != "dnipro" || result.Operator != testCase.healthy {
				t.Fatalf("healthy provenance = %s/%s/%s", result.Source, result.Region, result.Operator)
			}
			if result.Health.Stale || len(result.Snapshots) != 24 {
				t.Fatalf("%s result = %+v, want fresh usable data", testCase.healthy, result)
			}
			for _, snapshot := range result.Snapshots {
				if snapshot.Operator != testCase.healthy {
					t.Fatalf("%s snapshot carries operator %s: operators must not merge", testCase.healthy, snapshot.Operator)
				}
				if snapshot.Source != miyinvertor.SourceID || snapshot.Region != "dnipro" || snapshot.Stale {
					t.Fatalf("%s snapshot = %+v, want fresh miyinvertor dnipro provenance", testCase.healthy, snapshot)
				}
			}
			if len(sink.get(testCase.healthy)) != 24 {
				t.Fatalf("usable operator %s stored snapshots = %d, want 24", testCase.healthy, len(sink.get(testCase.healthy)))
			}
			if len(sink.get(testCase.failed)) != 0 {
				t.Fatalf("malformed operator %s must store no snapshots", testCase.failed)
			}

			failure, ok := operatorFailureFor(round, testCase.failed)
			if !ok {
				t.Fatalf("malformed operator %s has no failure outcome", testCase.failed)
			}
			if failure.ErrorClass != apperr.Class(apperr.ErrPayloadIncompatible) || !errors.Is(failure.Err, apperr.ErrPayloadIncompatible) {
				t.Fatalf("%s failure = %+v, want a payload-incompatible class", testCase.failed, failure)
			}
			degraded, ok := health.get(testCase.failed)
			if !ok || degraded.ConsecutiveFailures != 1 {
				t.Fatalf("%s health = %+v (present %v), want one recorded failure", testCase.failed, degraded, ok)
			}
			unaffected, ok := health.get(testCase.healthy)
			if !ok || unaffected.ConsecutiveFailures != 0 || unaffected.Stale {
				t.Fatalf("%s health = %+v (present %v), want an unaffected success", testCase.healthy, unaffected, ok)
			}

			allowed := map[string]bool{"/grafik/dnipro": true, "/grafik/dnipro-cek": true}
			for _, path := range transport.paths() {
				if !allowed[path] {
					t.Fatalf("unexpected request to %q: no other source may be fetched", path)
				}
			}
			if transport.unmapped != nil {
				t.Fatalf("unexpected requests = %v", transport.unmapped)
			}
		})
	}
}

// emergencyAuthorityFixture is a local, network-free official adapter. It is
// registered so Mykolaiv's authoritative catalogue evidence can resolve, but
// its schedule fetch deliberately fails: the route under test must remain
// MiyInvertor, and any schedule request to this stub is a fixture error.
type emergencyAuthorityFixture struct {
	gav  offenergy.Catalogue
	sgav offenergy.Catalogue
}

func (f *emergencyAuthorityFixture) ID() model.SourceID { return offenergy.SourceID }

func (f *emergencyAuthorityFixture) Capabilities() []source.Capability {
	return []source.Capability{{
		Region:    offenergy.Region,
		Kind:      source.CapabilitySchedules,
		Operators: []model.OperatorID{offenergy.Operator},
	}}
}

func (f *emergencyAuthorityFixture) Fetch(context.Context, source.FetchRequest) ([]source.OperatorFetch, error) {
	return nil, fmt.Errorf("%w: emergency authority is not a schedule route", apperr.ErrSourceUnavailable)
}

func (f *emergencyAuthorityFixture) FetchEvidence(context.Context) (offenergy.Catalogue, offenergy.Catalogue, error) {
	return f.gav, f.sgav, nil
}

func TestMiyinvertorPollRoundNeverRequestsAnotherSource(t *testing.T) {
	now := clock.NewFakeClock(time.Date(2026, time.November, 23, 12, 0, 0, 0, time.UTC))
	transport := &recordingTransport{
		pages: map[string][]byte{
			"/grafik/mykolaiv": readMiyinvertorFixture(t, "mykolaiv.html"),
		},
		failures: map[string]bool{},
	}
	var regions []source.Region
	for _, region := range source.DefaultRegions() {
		if region.ID == "mykolaiv" {
			regions = append(regions, region)
		}
	}
	registry, err := source.NewRegionRegistry(regions)
	if err != nil {
		t.Fatalf("region registry: %v", err)
	}
	poller, _, _ := newOperatorPoller(t, registry, now, transport)

	bundle, err := offenergy.ParseBundle(officialEnvelope(t), now.Now())
	if err != nil {
		t.Fatalf("parse local emergency evidence fixture: %v", err)
	}
	miyinvertorSource, ok := poller.registry.Source(miyinvertor.SourceID)
	if !ok {
		t.Fatal("miyinvertor adapter is not registered")
	}
	authority := &emergencyAuthorityFixture{gav: bundle.GAV, sgav: bundle.SGAV}
	operatorRegistry, err := source.NewOperatorRegistryWithPolicy(operatorSourcePolicy(), miyinvertorSource, authority)
	if err != nil {
		t.Fatalf("operator registry with emergency authority: %v", err)
	}
	poller.registry = operatorRegistry
	// The regional schedule route under test is MiyInvertor; official remains
	// registered only as the independent emergency authority.
	poller.policy = regionalPolicyReaderFunc(func(_ context.Context, region model.RegionID) (store.RegionalPolicy, error) {
		if region != "mykolaiv" {
			return store.RegionalPolicy{}, store.ErrUnsupportedRegionalPolicy
		}
		return store.RegionalPolicy{RegionID: "mykolaiv", Enabled: true, Operators: []store.OperatorRegionalPolicy{{
			OperatorID: "mykolaivoblenergo",
			Routes:     []store.RegionalRoute{{SourceID: "miyinvertor", EndpointID: "mykolaiv"}},
		}}}, nil
	})

	round := poller.Poll(context.Background())
	if round.Err != nil {
		t.Fatalf("round error = %v", round.Err)
	}
	paths := transport.paths()
	if len(paths) != 1 || paths[0] != "/grafik/mykolaiv" {
		t.Fatalf("requested paths = %v, want only /grafik/mykolaiv", paths)
	}
	if transport.unmapped != nil {
		t.Fatalf("unexpected requests = %v", transport.unmapped)
	}
}

func TestMiyinvertorPollObservationsUseExactDigestOnRecurrence(t *testing.T) {
	now := clock.NewFakeClock(time.Date(2026, time.November, 23, 12, 0, 0, 0, time.UTC))
	poller, _, _ := newOperatorPoller(t, dniproRegistry(t), now, &recordingTransport{})
	observations := poller.observations.(*fakeOperatorObservations)

	firstSeen := time.Date(2026, time.November, 23, 8, 0, 0, 0, time.UTC)
	later := time.Date(2026, time.November, 23, 10, 0, 0, 0, time.UTC)
	recurred := time.Date(2026, time.November, 23, 12, 0, 0, 0, time.UTC)
	key := observationKey{
		Source:    miyinvertor.SourceID,
		Region:    "dnipro",
		Operator:  "dnem",
		Queue:     "1",
		DateLabel: "23.11",
	}
	// The queue first showed digest A, then changed to B. When A recurs the
	// observation must come from the exact digest row, not the latest row.
	observations.seen[observationMapKey(key, "digest-a")] = observation{Key: key, Digest: "digest-a", FirstObservedAt: firstSeen}
	observations.seen[observationMapKey(key, "digest-b")] = observation{Key: key, Digest: "digest-b", FirstObservedAt: later}

	snapshots := []model.Snapshot{
		{
			Source:    miyinvertor.SourceID,
			Region:    "dnipro",
			Operator:  "dnem",
			Queue:     "1",
			DateLabel: "23.11",
			Provenance: model.Provenance{
				Source:    string(miyinvertor.SourceID),
				Digest:    "digest-a",
				FetchedAt: recurred,
			},
		},
		{
			Source:    miyinvertor.SourceID,
			Region:    "dnipro",
			Operator:  "tsek",
			Queue:     "1",
			DateLabel: "23.11",
			Provenance: model.Provenance{
				Source:    string(miyinvertor.SourceID),
				Digest:    "digest-a",
				FetchedAt: recurred,
			},
		},
	}

	applied, err := poller.applyObservations(context.Background(), snapshots)
	if err != nil {
		t.Fatalf("apply observations: %v", err)
	}
	if got := applied[0].Provenance.FirstObservedAt; !got.Equal(firstSeen) {
		t.Fatalf("recurring dnem digest first observation = %s, want the exact-digest time %s", got, firstSeen)
	}
	if got := applied[1].Provenance.FirstObservedAt; !got.Equal(recurred) {
		t.Fatalf("tsek first observation = %s, want its own first sighting %s", got, recurred)
	}
	if stored := observations.seen[observationMapKey(key, "digest-b")]; !stored.FirstObservedAt.Equal(later) {
		t.Fatalf("unrelated digest observation changed to %s, want %s", stored.FirstObservedAt, later)
	}
	tsekKey := key
	tsekKey.Operator = "tsek"
	if stored := observations.seen[observationMapKey(tsekKey, "digest-a")]; !stored.FirstObservedAt.Equal(recurred) {
		t.Fatalf("tsek observation = %+v, want its own first sighting %s", stored, recurred)
	}
}

func TestMiyinvertorPollRoundFailsWhenNoActiveSourceIsSelected(t *testing.T) {
	now := clock.NewFakeClock(time.Date(2026, time.November, 23, 12, 0, 0, 0, time.UTC))
	transport := &recordingTransport{pages: map[string][]byte{}, failures: map[string]bool{}}
	poller, _, _ := newOperatorPoller(t, dniproRegistry(t), now, transport)
	empty, err := source.NewOperatorRegistry()
	if err != nil {
		t.Fatalf("empty operator registry: %v", err)
	}
	poller.registry = empty

	round := poller.Poll(context.Background())
	if round.Err == nil {
		t.Fatal("round error = nil, want a missing active source selection failure")
	}
	if len(round.Results) != 0 || len(round.Failures) != 0 {
		t.Fatalf("round = %+v, want no operator outcomes without a selection", round)
	}
	if paths := transport.paths(); len(paths) != 0 {
		t.Fatalf("requested paths = %v, want no request without a selection", paths)
	}
}

// TestSuccessfulPollPreservesIncompatibleCount proves a recovery does not erase
// the accumulated incompatible-payload counter used for admin diagnostics.
func TestSuccessfulPollPreservesIncompatibleCount(t *testing.T) {
	now := clock.NewFakeClock(time.Date(2026, time.November, 23, 12, 0, 0, 0, time.UTC))
	transport := &recordingTransport{
		pages: map[string][]byte{
			"/grafik/dnipro":     dnemBody(t),
			"/grafik/dnipro-cek": readMiyinvertorFixture(t, "dnipro-cek.html"),
		},
		failures: map[string]bool{},
	}
	poller, health, _ := newOperatorPoller(t, dniproRegistry(t), now, transport)
	health.byOp["tsek"] = model.SourceHealth{
		Source:              miyinvertor.SourceID,
		Region:              "dnipro",
		Operator:            "tsek",
		Incompatible:        true,
		IncompatibleCount:   3,
		ConsecutiveFailures: 2,
		ErrorClass:          "payload_incompatible",
	}

	round := poller.Poll(context.Background())
	if round.Err != nil {
		t.Fatalf("round error = %v", round.Err)
	}
	stored, ok := health.get("tsek")
	if !ok {
		t.Fatal("successful poll stored no tsek health")
	}
	if stored.IncompatibleCount != 3 {
		t.Errorf("incompatible count = %d, want preserved 3", stored.IncompatibleCount)
	}
	if stored.Incompatible {
		t.Error("incompatible flag still set after a compatible payload")
	}
	if stored.ConsecutiveFailures != 0 {
		t.Errorf("consecutive failures = %d, want reset 0", stored.ConsecutiveFailures)
	}
}

// rejectedTsekPageWithUnmappedQueue derives the ЦЕК page carrying an extra
// unmapped queue and missing a required one. Fixed queue coverage still applies
// to every non-ДнЕМ operator, so the payload is rejected as a whole while the
// mapping gap observed on the same page must still reach failure health. The
// ДнЕМ page cannot serve this purpose: only its latest validated publication
// defines its exact queue IDs, so an added or omitted ID is a valid catalogue.
func rejectedTsekPageWithUnmappedQueue(t *testing.T) []byte {
	t.Helper()
	base := readMiyinvertorFixture(t, "dnipro-cek.html")
	injected := strings.Replace(string(base), "</ul>", `<li class="qc" id="q-9-9" data-q="9.9"><div class="day"><div class="day-h"><b>Сьогодні, 23 листопада</b></div><p class="times">Без світла: <span>01:00–02:00</span></p></div></li></ul>`, 1)
	if injected == string(base) {
		t.Fatal("fixture queues list was not found")
	}
	trimmed := regexp.MustCompile(`(?s)<li class="qc" id="q-6-2".*?</li>`).ReplaceAllString(injected, "")
	if trimmed == injected {
		t.Fatal("required queue 6.2 was not removed")
	}
	return []byte(trimmed)
}

// TestMiyinvertorPollRoundRecordsMappingGapWhenPayloadRejected covers the
// precedence rule at ingestion on the operator whose coverage is still fixed:
// a structural defect rejects the whole ЦЕК payload and stores no snapshot for
// it, the mapping gap observed on that same rejected page is recorded in the
// affected operator's health, and the sibling ДнЕМ operator, whose catalogue is
// dynamic, stays usable and undegraded.
func TestMiyinvertorPollRoundRecordsMappingGapWhenPayloadRejected(t *testing.T) {
	now := clock.NewFakeClock(time.Date(2026, time.November, 23, 12, 0, 0, 0, time.UTC))
	transport := &recordingTransport{
		pages: map[string][]byte{
			"/grafik/dnipro":     dnemBody(t),
			"/grafik/dnipro-cek": rejectedTsekPageWithUnmappedQueue(t),
		},
		failures: map[string]bool{},
	}
	poller, health, sink := newOperatorPoller(t, dniproRegistry(t), now, transport)

	round := poller.Poll(context.Background())
	if !errors.Is(round.Err, apperr.ErrPayloadIncompatible) {
		t.Fatalf("round error = %v, want a wrapped payload-incompatible failure", round.Err)
	}
	if len(round.Results) != 1 || len(round.Failures) != 1 {
		t.Fatalf("round results/failures = %d/%d, want exactly one of each: %+v", len(round.Results), len(round.Failures), round)
	}

	const gap = "ЦЕК/9.9"
	failure, ok := operatorFailureFor(round, "tsek")
	if !ok {
		t.Fatal("rejected tsek operator has no failure outcome")
	}
	if failure.ErrorClass != apperr.Class(apperr.ErrPayloadIncompatible) {
		t.Fatalf("tsek failure = %+v, want a payload-incompatible class", failure)
	}
	if len(failure.Health.MappingGaps) != 1 || failure.Health.MappingGaps[0] != gap {
		t.Fatalf("tsek failure health mapping gaps = %v, want [%s]", failure.Health.MappingGaps, gap)
	}
	degraded, ok := health.get("tsek")
	if !ok || degraded.ConsecutiveFailures != 1 {
		t.Fatalf("tsek health = %+v (present %v), want one recorded failure", degraded, ok)
	}
	if len(degraded.MappingGaps) != 1 || degraded.MappingGaps[0] != gap {
		t.Fatalf("tsek stored health mapping gaps = %v, want [%s]", degraded.MappingGaps, gap)
	}
	if len(sink.get("tsek")) != 0 {
		t.Fatalf("rejected tsek stored %d snapshots, want none", len(sink.get("tsek")))
	}
	if _, ok := operatorResultFor(round, "tsek"); ok {
		t.Fatal("rejected tsek must not produce a usable result")
	}

	result, ok := operatorResultFor(round, "dnem")
	if !ok {
		t.Fatal("usable dnem operator has no result")
	}
	if len(result.Snapshots) != 24 || result.Health.Stale {
		t.Fatalf("dnem result = %+v, want fresh usable data", result)
	}
	if len(result.MappingGaps) != 0 || len(result.Health.MappingGaps) != 0 {
		t.Fatalf("dnem mapping gaps = %v/%v, want none", result.MappingGaps, result.Health.MappingGaps)
	}
	if len(sink.get("dnem")) != 24 {
		t.Fatalf("dnem stored snapshots = %d, want 24", len(sink.get("dnem")))
	}
	unaffected, ok := health.get("dnem")
	if !ok || unaffected.ConsecutiveFailures != 0 || unaffected.Stale || len(unaffected.MappingGaps) != 0 {
		t.Fatalf("dnem health = %+v (present %v), want an unaffected success", unaffected, ok)
	}
}

// --- operational records -----------------------------------------------------

// failingOperatorSource fails the shared request itself, so the registry owns
// the single request-scoped record and no operator is fanned out.
type failingOperatorSource struct{ err error }

func (failingOperatorSource) ID() model.SourceID { return miyinvertor.SourceID }

func (failingOperatorSource) Capabilities() []source.Capability {
	return []source.Capability{{
		Region:    "dnipro",
		Kind:      source.CapabilitySchedules,
		Operators: []model.OperatorID{"dnem", "tsek"},
	}}
}

func (source failingOperatorSource) Fetch(context.Context, source.FetchRequest) ([]source.OperatorFetch, error) {
	return nil, source.err
}

// failingRoundCommit fails every durable operator round commit.
type failingRoundCommit struct{ err error }

func (f failingRoundCommit) SaveOperatorRound(context.Context, []model.Snapshot, model.SourceHealth, ...store.DNEMPublication) (bool, error) {
	return false, f.err
}

// failingHealthSave loads the previous health normally but fails every write.
type failingHealthSave struct {
	*fakeOperatorHealth
	err error
}

func (f *failingHealthSave) SaveSourceHealth(context.Context, model.SourceHealth) error {
	return f.err
}

func newPollCaptureLogger() (*slog.Logger, *bytes.Buffer) {
	buf := &bytes.Buffer{}
	return slog.New(slog.NewJSONHandler(buf, nil)), buf
}

func recordsForMessage(t *testing.T, buf *bytes.Buffer, message string) []map[string]any {
	t.Helper()
	var records []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		if line == "" {
			continue
		}
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("decode record %q: %v", line, err)
		}
		if record["msg"] == message {
			records = append(records, record)
		}
	}
	return records
}

func singleRegionRegistry(t *testing.T, id model.RegionID) *source.RegionRegistry {
	t.Helper()
	var regions []source.Region
	for _, region := range source.DefaultRegions() {
		if region.ID == id {
			regions = append(regions, region)
		}
	}
	registry, err := source.NewRegionRegistry(regions)
	if err != nil {
		t.Fatalf("region registry: %v", err)
	}
	return registry
}

// TestMiyinvertorPollSharedRequestFailureLogsOneRequestRecord proves a failed
// shared request yields exactly one request-scoped record and never fans the
// same failure out per operator.
func TestMiyinvertorPollSharedRequestFailureLogsOneRequestRecord(t *testing.T) {
	now := clock.NewFakeClock(time.Date(2026, time.November, 23, 12, 0, 0, 0, time.UTC))
	log, buf := newPollCaptureLogger()
	poller, _, _ := newOperatorPoller(t, dniproRegistry(t), now, &recordingTransport{})
	failing, err := source.NewOperatorRegistry(failingOperatorSource{err: apperr.ErrSourceUnavailable})
	if err != nil {
		t.Fatalf("failing operator registry: %v", err)
	}
	poller.registry = failing.WithLogger(log)
	poller.logger = log

	round := poller.Poll(context.Background())
	if round.Err == nil {
		t.Fatal("round error = nil, want the shared request failure")
	}
	requestRecords := recordsForMessage(t, buf, logging.MsgOutboundRequestFailed)
	if len(requestRecords) != 1 {
		t.Fatalf("request records = %d, want exactly 1", len(requestRecords))
	}
	if got := requestRecords[0]["region"]; got != "dnipro" {
		t.Fatalf("request record region = %v, want dnipro", got)
	}
	if got := requestRecords[0]["error_class"]; got != "source_unavailable" {
		t.Fatalf("request record class = %v, want source_unavailable", got)
	}
	if operatorRecords := recordsForMessage(t, buf, logging.MsgSourceOperatorFailed); len(operatorRecords) != 0 {
		t.Fatalf("operator records = %d, want none for a shared request failure", len(operatorRecords))
	}
	if len(round.Failures) != 0 {
		t.Fatalf("round failures = %d, want none for a shared request failure", len(round.Failures))
	}
}

// TestMiyinvertorPollBadOperatorLogsOneOperatorRecord proves a shared success
// plus one rejected page yields exactly one operator-scoped record and no
// request-failure record.
func TestMiyinvertorPollBadOperatorLogsOneOperatorRecord(t *testing.T) {
	now := clock.NewFakeClock(time.Date(2026, time.November, 23, 12, 0, 0, 0, time.UTC))
	transport := &recordingTransport{
		pages: map[string][]byte{
			"/grafik/dnipro":     malformedOperatorPage("Дніпропетровська область"),
			"/grafik/dnipro-cek": readMiyinvertorFixture(t, "dnipro-cek.html"),
		},
		failures: map[string]bool{},
	}
	log, buf := newPollCaptureLogger()
	poller, _, _ := newOperatorPoller(t, dniproRegistry(t), now, transport)
	poller.registry = poller.registry.WithLogger(log)
	poller.logger = log

	round := poller.Poll(context.Background())
	if len(round.Results) != 1 || len(round.Failures) != 1 {
		t.Fatalf("round results/failures = %d/%d, want exactly one of each", len(round.Results), len(round.Failures))
	}
	operatorRecords := recordsForMessage(t, buf, logging.MsgSourceOperatorFailed)
	if len(operatorRecords) != 1 {
		t.Fatalf("operator records = %d, want exactly 1: %v", len(operatorRecords), operatorRecords)
	}
	record := operatorRecords[0]
	if record["operator"] != "dnem" || record["stage"] != "parse" || record["error_class"] != "payload_incompatible" {
		t.Fatalf("operator record = %v, want dnem/parse/payload_incompatible", record)
	}
	if record["source"] != string(miyinvertor.SourceID) || record["region"] != "dnipro" {
		t.Fatalf("operator record scope = %v/%v, want miyinvertor/dnipro", record["source"], record["region"])
	}
	if requestRecords := recordsForMessage(t, buf, logging.MsgOutboundRequestFailed); len(requestRecords) != 0 {
		t.Fatalf("request records = %d, want none after a shared success", len(requestRecords))
	}
}

// TestMiyinvertorPollCommitFailureLogsOneStorageRecord proves a durable commit
// failure is logged once with a bounded stage and keeps the existing failure
// health persistence.
func TestMiyinvertorPollCommitFailureLogsOneStorageRecord(t *testing.T) {
	now := clock.NewFakeClock(time.Date(2026, time.November, 23, 12, 0, 0, 0, time.UTC))
	transport := &recordingTransport{
		pages:    map[string][]byte{"/grafik/mykolaiv": readMiyinvertorFixture(t, "mykolaiv.html")},
		failures: map[string]bool{},
	}
	log, buf := newPollCaptureLogger()
	poller, health, _ := newOperatorPoller(t, singleRegionRegistry(t, "mykolaiv"), now, transport)
	poller.logger = log
	poller.commit = failingRoundCommit{err: errors.New("commit unavailable")}

	round := poller.Poll(context.Background())
	if round.Err == nil {
		t.Fatal("round error = nil, want the commit failure")
	}
	records := recordsForMessage(t, buf, logging.MsgInternalStorageFault)
	if len(records) != 1 {
		t.Fatalf("storage records = %d, want exactly 1: %v", len(records), records)
	}
	record := records[0]
	if record["stage"] != "commit" || record["operation"] != "commit" || record["error_class"] != "internal" {
		t.Fatalf("storage record = %v, want commit/internal", record)
	}
	if record["operator"] != "mykolaivoblenergo" || record["region"] != "mykolaiv" {
		t.Fatalf("storage record scope = %v/%v", record["operator"], record["region"])
	}
	if changes := recordsForMessage(t, buf, logging.MsgContentChanged); len(changes) != 0 {
		t.Fatalf("content-change records after failed commit = %d, want none: %v", len(changes), changes)
	}
	stored, ok := health.get("mykolaivoblenergo")
	if !ok || stored.ConsecutiveFailures != 1 {
		t.Fatalf("health = %+v (present %v), want the preserved one-failure row", stored, ok)
	}
}

// TestMiyinvertorPollHealthSaveFailureLogsOneStorageRecord proves a failed
// health persistence is logged once and leaves the stored health rows
// unchanged.
func TestMiyinvertorPollHealthSaveFailureLogsOneStorageRecord(t *testing.T) {
	now := clock.NewFakeClock(time.Date(2026, time.November, 23, 12, 0, 0, 0, time.UTC))
	transport := &recordingTransport{
		pages:    map[string][]byte{"/grafik/mykolaiv": readMiyinvertorFixture(t, "mykolaiv.html")},
		failures: map[string]bool{},
	}
	log, buf := newPollCaptureLogger()
	poller, health, sink := newOperatorPoller(t, singleRegionRegistry(t, "mykolaiv"), now, transport)
	poller.logger = log
	poller.health = &failingHealthSave{fakeOperatorHealth: health, err: errors.New("health unavailable")}

	round := poller.Poll(context.Background())
	if round.Err == nil {
		t.Fatal("round error = nil, want the health save failure")
	}
	records := recordsForMessage(t, buf, logging.MsgInternalStorageFault)
	if len(records) != 1 {
		t.Fatalf("storage records = %d, want exactly 1: %v", len(records), records)
	}
	if records[0]["stage"] != "health" {
		t.Fatalf("storage record stage = %v, want health", records[0]["stage"])
	}
	if got, _ := health.get("mykolaivoblenergo"); len(got.Source) != 0 {
		t.Fatalf("stored health = %+v, want unchanged empty rows", got)
	}
	if len(sink.get("mykolaivoblenergo")) != 24 {
		t.Fatalf("stored snapshots = %d, want the 24 already persisted", len(sink.get("mykolaivoblenergo")))
	}
}
