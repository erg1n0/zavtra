package app

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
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
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
	"energy-mk/internal/source/miyinvertor"
	"energy-mk/internal/source/ranok"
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

// dnemBody derives the ДнЕМ page from the captured ЦЕК page: the only
// difference the parser relies on is the document title.
func dnemBody(t *testing.T) []byte {
	t.Helper()
	body := string(readMiyinvertorFixture(t, "dnipro-cek.html"))
	replaced := strings.Replace(body, "Дніпропетровська область (ЦЕК)", "Дніпропетровська область", 1)
	if replaced == body {
		t.Fatal("fixture title was not replaced")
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

// rejectedPageWithUnmappedQueue derives an operator page that carries an extra
// unmapped queue and is missing a required one, so the payload is rejected as
// a whole while the mapping gap observed on the same page must still reach
// failure health.
func rejectedPageWithUnmappedQueue(t *testing.T, base []byte) []byte {
	t.Helper()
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
// precedence rule at ingestion: a structural defect rejects the whole operator
// payload and stores no snapshot for it, the mapping gap observed on that same
// rejected page is recorded in the affected operator's health, and the other
// Dnipro operator stays usable and undegraded.
func TestMiyinvertorPollRoundRecordsMappingGapWhenPayloadRejected(t *testing.T) {
	now := clock.NewFakeClock(time.Date(2026, time.November, 23, 12, 0, 0, 0, time.UTC))
	transport := &recordingTransport{
		pages: map[string][]byte{
			"/grafik/dnipro":     rejectedPageWithUnmappedQueue(t, dnemBody(t)),
			"/grafik/dnipro-cek": readMiyinvertorFixture(t, "dnipro-cek.html"),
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

	const gap = "ДнЕМ (ДТЕК)/9.9"
	failure, ok := operatorFailureFor(round, "dnem")
	if !ok {
		t.Fatal("rejected dnem operator has no failure outcome")
	}
	if failure.ErrorClass != apperr.Class(apperr.ErrPayloadIncompatible) {
		t.Fatalf("dnem failure = %+v, want a payload-incompatible class", failure)
	}
	if len(failure.Health.MappingGaps) != 1 || failure.Health.MappingGaps[0] != gap {
		t.Fatalf("dnem failure health mapping gaps = %v, want [%s]", failure.Health.MappingGaps, gap)
	}
	degraded, ok := health.get("dnem")
	if !ok || degraded.ConsecutiveFailures != 1 {
		t.Fatalf("dnem health = %+v (present %v), want one recorded failure", degraded, ok)
	}
	if len(degraded.MappingGaps) != 1 || degraded.MappingGaps[0] != gap {
		t.Fatalf("dnem stored health mapping gaps = %v, want [%s]", degraded.MappingGaps, gap)
	}
	if len(sink.get("dnem")) != 0 {
		t.Fatalf("rejected dnem stored %d snapshots, want none", len(sink.get("dnem")))
	}
	if _, ok := operatorResultFor(round, "dnem"); ok {
		t.Fatal("rejected dnem must not produce a usable result")
	}

	result, ok := operatorResultFor(round, "tsek")
	if !ok {
		t.Fatal("usable tsek operator has no result")
	}
	if len(result.Snapshots) != 24 || result.Health.Stale {
		t.Fatalf("tsek result = %+v, want fresh usable data", result)
	}
	if len(result.MappingGaps) != 0 || len(result.Health.MappingGaps) != 0 {
		t.Fatalf("tsek mapping gaps = %v/%v, want none", result.MappingGaps, result.Health.MappingGaps)
	}
	if len(sink.get("tsek")) != 24 {
		t.Fatalf("tsek stored snapshots = %d, want 24", len(sink.get("tsek")))
	}
	unaffected, ok := health.get("tsek")
	if !ok || unaffected.ConsecutiveFailures != 0 || unaffected.Stale || len(unaffected.MappingGaps) != 0 {
		t.Fatalf("tsek health = %+v (present %v), want an unaffected success", unaffected, ok)
	}
}
