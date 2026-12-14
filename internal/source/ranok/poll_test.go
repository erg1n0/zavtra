package ranok_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/clock"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
	"energy-mk/internal/source/ranok"
)

type fakeSource struct {
	bodies map[model.RegionID][]byte
	errs   map[model.RegionID]error
	delay  time.Duration
	fixed  time.Time

	mu          sync.Mutex
	fetched     []model.RegionID
	inFlight    int
	maxInFlight int
}

func (f *fakeSource) ID() model.SourceID                { return "ranok" }
func (f *fakeSource) Capabilities() []source.Capability { return nil }

func (f *fakeSource) Fetch(ctx context.Context, request source.FetchRequest) (source.RawPayload, error) {
	f.mu.Lock()
	f.inFlight++
	if f.inFlight > f.maxInFlight {
		f.maxInFlight = f.inFlight
	}
	f.fetched = append(f.fetched, request.Region)
	f.mu.Unlock()
	defer func() {
		f.mu.Lock()
		f.inFlight--
		f.mu.Unlock()
	}()

	if f.delay > 0 {
		select {
		case <-time.After(f.delay):
		case <-ctx.Done():
			return source.RawPayload{}, ctx.Err()
		}
	}
	if err := f.errs[request.Region]; err != nil {
		return source.RawPayload{}, err
	}
	body, ok := f.bodies[request.Region]
	if !ok {
		return source.RawPayload{}, errors.New("fake source has no body")
	}
	return source.RawPayload{
		Source:    "ranok",
		Region:    request.Region,
		Kind:      request.Kind,
		Body:      body,
		FetchedAt: f.fixed,
	}, nil
}

type fakeHealthStore struct {
	mu      sync.Mutex
	entries map[model.RegionID]model.SourceHealth
}

func newFakeHealthStore() *fakeHealthStore {
	return &fakeHealthStore{entries: make(map[model.RegionID]model.SourceHealth)}
}

func (f *fakeHealthStore) LoadSourceHealth(_ context.Context, _ model.SourceID, region model.RegionID) (model.SourceHealth, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	health, ok := f.entries[region]
	return health, ok, nil
}

func (f *fakeHealthStore) SaveSourceHealth(_ context.Context, health model.SourceHealth) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.entries[health.Region] = health
	return nil
}

func (f *fakeHealthStore) get(region model.RegionID) model.SourceHealth {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.entries[region]
}

type fakeSink struct {
	mu      sync.Mutex
	results map[model.RegionID]ranok.RegionResult
}

func newFakeSink() *fakeSink {
	return &fakeSink{results: make(map[model.RegionID]ranok.RegionResult)}
}

func (f *fakeSink) SaveRegionSnapshots(_ context.Context, result ranok.RegionResult) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.results[result.Region] = result
	return nil
}

func (f *fakeSink) saved(region model.RegionID) (ranok.RegionResult, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	result, ok := f.results[region]
	return result, ok
}

func pollerFor(t *testing.T, src source.Source, registry *source.RegionRegistry, health ranok.HealthStore, sink ranok.SnapshotSink, options ...ranok.PollerOption) *ranok.Poller {
	t.Helper()
	poller, err := ranok.NewPoller(src, registry, health, sink, options...)
	if err != nil {
		t.Fatalf("new poller: %v", err)
	}
	return poller
}

func TestPollRoundIsolatesOneRegionFailure(t *testing.T) {
	fixed := time.Date(2026, 11, 17, 8, 10, 0, 0, time.UTC)
	src := &fakeSource{
		bodies: map[model.RegionID][]byte{
			"mykolaiv": parserFixture(t, "mykolaiv-scheduled"),
		},
		errs: map[model.RegionID]error{
			"dnipro": apperr.ErrSourceUnavailable,
		},
		fixed: fixed,
	}
	health := newFakeHealthStore()
	sink := newFakeSink()
	poller := pollerFor(t, src, trialRegistry(t), health, sink,
		ranok.WithPollerClock(clock.NewFakeClock(fixed)),
		ranok.WithObservations(newFakeObservations()),
	)

	round := poller.Poll(context.Background())
	if len(round.Results) != 1 || round.Results[0].Region != "mykolaiv" {
		t.Fatalf("results = %+v, want only mykolaiv", round.Results)
	}
	if len(round.Failures) != 1 || round.Failures[0].Region != "dnipro" {
		t.Fatalf("failures = %+v, want only dnipro", round.Failures)
	}
	if !errors.Is(round.Err, apperr.ErrSourceUnavailable) {
		t.Fatalf("round error = %v, want ErrSourceUnavailable", round.Err)
	}
	if _, saved := sink.saved("dnipro"); saved {
		t.Fatal("a failed region must not record a successful refresh")
	}
	result, saved := sink.saved("mykolaiv")
	if !saved || len(result.Snapshots) == 0 {
		t.Fatalf("mykolaiv snapshots = %v, want a successful refresh", result.Snapshots)
	}
	if result.Health.Stale {
		t.Fatal("fresh snapshots within both thresholds must not be stale")
	}

	okHealth := health.get("mykolaiv")
	if okHealth.ConsecutiveFailures != 0 || !okHealth.LastSuccessAt.Equal(fixed) || !ranok.Healthy(okHealth) {
		t.Fatalf("mykolaiv health = %+v, want a healthy success", okHealth)
	}
	failedHealth := health.get("dnipro")
	if failedHealth.ConsecutiveFailures != 1 || failedHealth.ErrorClass != "source_unavailable" || !failedHealth.Stale {
		t.Fatalf("dnipro health = %+v, want one stale source failure", failedHealth)
	}
	if ranok.Healthy(failedHealth) {
		t.Fatal("a failing stale region must never be healthy")
	}
}

// TestPollRoundOwnsEachFailedRegionOnce proves the silent Ranok poller reports
// a shared source outage once per enabled region at the round boundary: one
// failure and one degraded health row each, no successful snapshot writes, and
// no merged cross-region failure. Ranok has no production registry wiring, so
// this round is the owning boundary.
func TestPollRoundOwnsEachFailedRegionOnce(t *testing.T) {
	fixed := time.Date(2026, 11, 17, 8, 10, 0, 0, time.UTC)
	src := &fakeSource{
		errs: map[model.RegionID]error{
			"mykolaiv": apperr.ErrSourceUnavailable,
			"dnipro":   apperr.ErrSourceUnavailable,
		},
		fixed: fixed,
	}
	health := newFakeHealthStore()
	sink := newFakeSink()
	poller := pollerFor(t, src, trialRegistry(t), health, sink,
		ranok.WithPollerClock(clock.NewFakeClock(fixed)),
		ranok.WithObservations(newFakeObservations()),
	)

	round := poller.Poll(context.Background())
	if len(round.Results) != 0 || len(round.Failures) != 2 {
		t.Fatalf("results/failures = %d/%d, want 0/2", len(round.Results), len(round.Failures))
	}
	if !errors.Is(round.Err, apperr.ErrSourceUnavailable) {
		t.Fatalf("round error = %v, want ErrSourceUnavailable", round.Err)
	}
	if len(src.fetched) != 2 {
		t.Fatalf("fetches = %v, want one per enabled region", src.fetched)
	}
	for _, failure := range round.Failures {
		if failure.ErrorClass != "source_unavailable" {
			t.Fatalf("region %s class = %q, want source_unavailable", failure.Region, failure.ErrorClass)
		}
		if _, saved := sink.saved(failure.Region); saved {
			t.Fatalf("region %s stored a successful refresh on failure", failure.Region)
		}
		if got := health.get(failure.Region); got.ConsecutiveFailures != 1 || !got.Stale {
			t.Fatalf("region %s health = %+v, want one stale failure", failure.Region, got)
		}
	}
}

func TestPollRoundRejectsIncompatiblePayloadAndKeepsHealthDegraded(t *testing.T) {
	fixed := time.Date(2026, 11, 17, 8, 10, 0, 0, time.UTC)
	src := &fakeSource{
		bodies: map[model.RegionID][]byte{
			"dnipro": parserFixture(t, "broken-chunk"),
		},
		errs: map[model.RegionID]error{
			"mykolaiv": apperr.ErrSourceUnavailable,
		},
		fixed: fixed,
	}
	health := newFakeHealthStore()
	sink := newFakeSink()
	poller := pollerFor(t, src, trialRegistry(t), health, sink,
		ranok.WithPollerClock(clock.NewFakeClock(fixed)),
		ranok.WithObservations(newFakeObservations()),
	)

	round := poller.Poll(context.Background())
	if !errors.Is(round.Err, apperr.ErrPayloadIncompatible) {
		t.Fatalf("round error = %v, want ErrPayloadIncompatible", round.Err)
	}
	if _, saved := sink.saved("dnipro"); saved {
		t.Fatal("an incompatible payload must not store partial schedules")
	}
	failed := health.get("dnipro")
	if !failed.Incompatible || !failed.Stale || failed.ErrorClass != "payload_incompatible" {
		t.Fatalf("incompatible health = %+v", failed)
	}
	if ranok.Healthy(failed) || ranok.DegradeReason(failed) != "incompatible" {
		t.Fatalf("degrade reason = %q, want incompatible", ranok.DegradeReason(failed))
	}
}

func TestPollRoundRecoversAfterAFailedRegion(t *testing.T) {
	fixed := time.Date(2026, 11, 17, 8, 10, 0, 0, time.UTC)
	fakeClock := clock.NewFakeClock(fixed)
	src := &fakeSource{
		bodies: map[model.RegionID][]byte{
			"mykolaiv": parserFixture(t, "mykolaiv-scheduled"),
		},
		errs:  map[model.RegionID]error{"mykolaiv": apperr.ErrSourceUnavailable},
		fixed: fixed,
	}
	health := newFakeHealthStore()
	sink := newFakeSink()
	poller := pollerFor(t, src, singleRegionRegistry(t), health, sink,
		ranok.WithPollerClock(fakeClock),
		ranok.WithObservations(newFakeObservations()),
	)

	if round := poller.Poll(context.Background()); len(round.Failures) != 1 {
		t.Fatalf("first round failures = %d, want 1", len(round.Failures))
	}
	if got := health.get("mykolaiv"); got.ConsecutiveFailures != 1 {
		t.Fatalf("failures after failure = %d, want 1", got.ConsecutiveFailures)
	}

	src.errs = nil
	fakeClock.Advance(5 * time.Minute)
	fixed = fixed.Add(5 * time.Minute)
	src.fixed = fixed
	round := poller.Poll(context.Background())
	if len(round.Failures) != 0 || len(round.Results) != 1 {
		t.Fatalf("recovery round results/failures = %d/%d, want 1/0", len(round.Results), len(round.Failures))
	}
	recovered := health.get("mykolaiv")
	if recovered.ConsecutiveFailures != 0 || !recovered.LastSuccessAt.Equal(fixed) || !ranok.Healthy(recovered) {
		t.Fatalf("recovered health = %+v, want a healthy success", recovered)
	}
}

func TestPollRoundBoundsConcurrencyAndSkipsDisabledRegions(t *testing.T) {
	fixed := time.Date(2026, 11, 17, 8, 10, 0, 0, time.UTC)
	body := parserFixture(t, "midnight-crossing")
	regions := customRegions(5)
	bodyFor := make(map[model.RegionID][]byte, len(regions))
	for _, region := range regions {
		if region.Enabled {
			bodyFor[region.ID] = body
		}
	}
	src := &fakeSource{bodies: bodyFor, delay: 20 * time.Millisecond, fixed: fixed}
	registry, err := source.NewRegionRegistry(regions)
	if err != nil {
		t.Fatalf("registry: %v", err)
	}
	poller := pollerFor(t, src, registry, newFakeHealthStore(), newFakeSink(),
		ranok.WithPollerClock(clock.NewFakeClock(fixed)),
		ranok.WithObservations(newFakeObservations()),
		ranok.WithConcurrency(2),
	)

	round := poller.Poll(context.Background())
	if len(round.Results) != 5 || len(round.Failures) != 0 {
		t.Fatalf("results/failures = %d/%d, want 5/0", len(round.Results), len(round.Failures))
	}
	if src.maxInFlight > 2 {
		t.Fatalf("max concurrent fetches = %d, want at most 2", src.maxInFlight)
	}
	if src.maxInFlight < 2 {
		t.Fatalf("max concurrent fetches = %d, want the bounded pool used", src.maxInFlight)
	}
	for _, region := range src.fetched {
		if region == "disabled" {
			t.Fatal("a disabled region must never be fetched")
		}
	}
	if got := len(src.fetched); got != 5 {
		t.Fatalf("fetches = %d, want one per enabled region", got)
	}
}

func TestDeclaredCoverageListsDisabledRegionsWithoutFailures(t *testing.T) {
	fixed := time.Date(2026, 11, 17, 8, 10, 0, 0, time.UTC)
	src := &fakeSource{
		bodies: map[model.RegionID][]byte{"mykolaiv": parserFixture(t, "mykolaiv-scheduled")},
		errs:   map[model.RegionID]error{"dnipro": apperr.ErrSourceUnavailable},
		fixed:  fixed,
	}
	poller := pollerFor(t, src, trialRegistry(t), newFakeHealthStore(), newFakeSink(),
		ranok.WithPollerClock(clock.NewFakeClock(fixed)),
		ranok.WithObservations(newFakeObservations()),
	)
	round := poller.Poll(context.Background())
	coverage := ranok.DeclaredCoverage(source.DefaultRegions(), round)
	if len(coverage) != 26 {
		t.Fatalf("coverage entries = %d, want every declared region", len(coverage))
	}

	byRegion := make(map[model.RegionID]ranok.Coverage, len(coverage))
	for _, entry := range coverage {
		byRegion[entry.Region] = entry
	}
	mykolaiv := byRegion["mykolaiv"]
	if !mykolaiv.Enabled || mykolaiv.Snapshots != 24 || mykolaiv.Scheduled != 3 ||
		mykolaiv.NoScheduledOutages != 19 || mykolaiv.Unpublished != 1 || mykolaiv.Unknown != 1 {
		t.Fatalf("mykolaiv coverage = %+v, want 24 snapshots: 3 scheduled, 19 with no scheduled outages, 1 unpublished, 1 unknown", mykolaiv)
	}
	dnipro := byRegion["dnipro"]
	if !dnipro.Enabled || dnipro.Snapshots != 0 {
		t.Fatalf("dnipro coverage = %+v, want an enabled region with no refresh", dnipro)
	}
	kyiv := byRegion["kyiv"]
	if !kyiv.Declared || kyiv.Enabled || kyiv.Snapshots != 0 {
		t.Fatalf("kyiv coverage = %+v, want declared but disabled", kyiv)
	}
}

func singleRegionRegistry(t *testing.T) *source.RegionRegistry {
	t.Helper()
	registry, err := source.NewRegionRegistry([]source.Region{{
		ID: "mykolaiv", Name: "Миколаївська область", Enabled: true,
		Operators: []source.Operator{{
			ID: "mykolaivoblenergo", Name: "Миколаївобленерго", SourceName: "Миколаївобленерго",
			Queues: []source.Queue{
				{External: "1.1", Key: "1.1"}, {External: "1.2", Key: "1.2"},
				{External: "2.1", Key: "2.1"}, {External: "2.2", Key: "2.2"},
				{External: "3.1", Key: "3.1"}, {External: "3.2", Key: "3.2"},
				{External: "4.1", Key: "4.1"}, {External: "4.2", Key: "4.2"},
				{External: "5.1", Key: "5.1"}, {External: "5.2", Key: "5.2"},
				{External: "6.1", Key: "6.1"}, {External: "6.2", Key: "6.2"},
			},
		}},
	}})
	if err != nil {
		t.Fatalf("build single region registry: %v", err)
	}
	return registry
}

func customRegions(count int) []source.Region {
	regions := make([]source.Region, 0, count+1)
	for index := range count {
		id := model.RegionID(fmt.Sprintf("region-%c", 'a'+index))
		regions = append(regions, source.Region{
			ID: id, Name: fmt.Sprintf("Region %c", 'A'+index), Enabled: true,
			Operators: []source.Operator{{
				ID: "op", Name: "Миколаївобленерго", SourceName: "Миколаївобленерго",
				Queues: []source.Queue{{External: "1.1", Key: "1.1"}},
			}},
		})
	}
	regions = append(regions, source.Region{ID: "disabled", Name: "Disabled region"})
	return regions
}
