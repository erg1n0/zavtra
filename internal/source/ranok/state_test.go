package ranok_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source/ranok"
)

type fakeObservations struct {
	mu      sync.Mutex
	entries map[ranok.ObservationKey]ranok.Observation
	saves   int
	fail    error
}

func newFakeObservations() *fakeObservations {
	return &fakeObservations{entries: make(map[ranok.ObservationKey]ranok.Observation)}
}

func (f *fakeObservations) LatestObservation(_ context.Context, key ranok.ObservationKey) (ranok.Observation, bool, error) {
	if f.fail != nil {
		return ranok.Observation{}, false, f.fail
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	observation, ok := f.entries[key]
	return observation, ok, nil
}

func (f *fakeObservations) SaveObservation(_ context.Context, observation ranok.Observation) error {
	if f.fail != nil {
		return f.fail
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.entries[observation.Key] = observation
	f.saves++
	return nil
}

func (f *fakeObservations) saveCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.saves
}

func stateSnapshot(queue model.QueueKey, label string, fetchedAt time.Time, publishedAt *time.Time) model.Snapshot {
	provenance := model.Provenance{
		Source:          "ranok",
		PayloadVersion:  "ranok-nextjs-flight-v1",
		Digest:          "digest-" + string(queue) + "-" + label,
		FetchedAt:       fetchedAt,
		FirstObservedAt: fetchedAt,
	}
	if publishedAt != nil {
		provenance.PublishedAt = *publishedAt
		provenance.HasPublishedAt = true
	}
	return model.Snapshot{
		ID:         "snap-" + string(queue) + "-" + label,
		Source:     "ranok",
		Region:     "mykolaiv",
		Operator:   "mykolaivoblenergo",
		Queue:      queue,
		DateLabel:  label,
		State:      model.StateScheduled,
		Provenance: provenance,
	}
}

func TestApplyObservationsKeepsTheFirstObservationOfUnchangedContent(t *testing.T) {
	store := newFakeObservations()
	start := time.Date(2026, 11, 17, 8, 0, 0, 0, time.UTC)
	snapshot := stateSnapshot("1.1", "2026-11-17", start, nil)

	first := mustApplyObservations(t, store, snapshot)
	if !first[0].Provenance.FirstObservedAt.Equal(start) {
		t.Fatalf("first observation = %s, want %s", first[0].Provenance.FirstObservedAt, start)
	}
	if store.saveCount() != 1 {
		t.Fatalf("saves = %d, want 1", store.saveCount())
	}

	refetched := stateSnapshot("1.1", "2026-11-17", start.Add(2*time.Hour), nil)
	second := mustApplyObservations(t, store, refetched)
	if !second[0].Provenance.FirstObservedAt.Equal(start) {
		t.Fatalf("unchanged content first observation = %s, want the original %s", second[0].Provenance.FirstObservedAt, start)
	}
	if store.saveCount() != 1 {
		t.Fatalf("saves = %d, want no rewrite for unchanged content", store.saveCount())
	}

	changed := refetched
	changed.Provenance.Digest = "digest-changed"
	third := mustApplyObservations(t, store, changed)
	if !third[0].Provenance.FirstObservedAt.Equal(changed.Provenance.FetchedAt) {
		t.Fatalf("changed content first observation = %s, want the new fetch time", third[0].Provenance.FirstObservedAt)
	}
	if store.saveCount() != 2 {
		t.Fatalf("saves = %d, want a new observation for changed content", store.saveCount())
	}
}

func TestFreshnessUsesTheSourcePublicationTime(t *testing.T) {
	published := time.Date(2026, 11, 17, 8, 0, 0, 0, time.UTC)
	snapshot := stateSnapshot("1.1", "2026-11-17", published, &published)
	thresholds := ranok.Thresholds{FetchRecency: 15 * time.Minute, MaxPublicationAge: 24 * time.Hour}

	fresh := ranok.Freshness{Now: published.Add(time.Hour), LastSuccessAt: published.Add(time.Hour), HasLastSuccess: true, Thresholds: thresholds}
	if fresh.Stale(snapshot) {
		t.Fatal("one-hour-old source publication with a fresh fetch must not be stale")
	}
	age, basis := fresh.PublicationAge(snapshot)
	if basis != ranok.AgeBasisSource || age != time.Hour {
		t.Fatalf("publication age = %s basis %q, want 1h from the source", age, basis)
	}

	old := ranok.Freshness{Now: published.Add(25 * time.Hour), LastSuccessAt: published.Add(25 * time.Hour), HasLastSuccess: true, Thresholds: thresholds}
	if !old.Stale(snapshot) {
		t.Fatal("a 25-hour-old source publication must be stale despite a fresh successful fetch")
	}
}

func TestFreshnessFallsBackToFirstObservationWhenPublicationTimeIsUnavailable(t *testing.T) {
	observed := time.Date(2026, 11, 17, 8, 0, 0, 0, time.UTC)
	store := newFakeObservations()
	snapshot := stateSnapshot("1.1", "2026-11-17", observed, nil)
	snapshot = mustApplyObservations(t, store, snapshot)[0]
	thresholds := ranok.Thresholds{FetchRecency: 15 * time.Minute, MaxPublicationAge: 24 * time.Hour}

	fresh := ranok.Freshness{Now: observed.Add(time.Hour), LastSuccessAt: observed.Add(time.Hour), HasLastSuccess: true, Thresholds: thresholds}
	age, basis := fresh.PublicationAge(snapshot)
	if basis != ranok.AgeBasisFirstObservation {
		t.Fatalf("age basis = %q, want first observation", basis)
	}
	if age != time.Hour {
		t.Fatalf("age = %s, want 1h from the first observation", age)
	}
	if snapshot.Provenance.HasPublishedAt {
		t.Fatal("a fallback age must never be recorded as a source publication time")
	}
	if fresh.Stale(snapshot) {
		t.Fatal("content observed one hour ago must not be stale")
	}

	refetchedAt := observed.Add(25 * time.Hour)
	refetched := stateSnapshot("1.1", "2026-11-17", refetchedAt, nil)
	refetched = mustApplyObservations(t, store, refetched)[0]
	late := ranok.Freshness{Now: refetchedAt, LastSuccessAt: refetchedAt, HasLastSuccess: true, Thresholds: thresholds}
	if !late.Stale(refetched) {
		t.Fatal("a refetch of unchanged content must not refresh its first-observation age")
	}
	if !refetched.Provenance.FirstObservedAt.Equal(observed) {
		t.Fatalf("first observation = %s, want the original %s", refetched.Provenance.FirstObservedAt, observed)
	}
}

func TestContentAlreadyOlderThanTheThresholdAtFirstObservationIsStale(t *testing.T) {
	fetchedAt := time.Date(2026, 11, 17, 8, 0, 0, 0, time.UTC)
	published := fetchedAt.Add(-72 * time.Hour)
	snapshot := stateSnapshot("1.1", "2026-11-17", fetchedAt, &published)
	store := newFakeObservations()
	snapshot = mustApplyObservations(t, store, snapshot)[0]

	thresholds := ranok.Thresholds{FetchRecency: 15 * time.Minute, MaxPublicationAge: 24 * time.Hour}
	freshness := ranok.Freshness{Now: fetchedAt, LastSuccessAt: fetchedAt, HasLastSuccess: true, Thresholds: thresholds}
	if !freshness.Stale(snapshot) {
		t.Fatal("a first fetch of an already-old publication must be stale, not presented as recent")
	}
	age, basis := freshness.PublicationAge(snapshot)
	if basis != ranok.AgeBasisSource || age != 72*time.Hour {
		t.Fatalf("age = %s basis %q, want the true 72h source age", age, basis)
	}
	if !snapshot.Provenance.FirstObservedAt.Equal(fetchedAt) {
		t.Fatal("first observation still records when the service first saw the digest")
	}
}

func TestFetchRecencyAloneMarksSnapshotsStale(t *testing.T) {
	now := time.Date(2026, 11, 17, 8, 0, 0, 0, time.UTC)
	published := now
	snapshot := stateSnapshot("1.1", "2026-11-17", now, &published)
	thresholds := ranok.Thresholds{FetchRecency: 15 * time.Minute, MaxPublicationAge: 24 * time.Hour}

	within := ranok.Freshness{Now: now.Add(14 * time.Minute), LastSuccessAt: now, HasLastSuccess: true, Thresholds: thresholds}
	if within.Stale(snapshot) {
		t.Fatal("a fetch 14 minutes old is within the 15-minute recency threshold")
	}
	missed := ranok.Freshness{Now: now.Add(16 * time.Minute), LastSuccessAt: now, HasLastSuccess: true, Thresholds: thresholds}
	if !missed.Stale(snapshot) {
		t.Fatal("a fetch 16 minutes old exceeds the 15-minute recency threshold")
	}
	unknown := ranok.Freshness{Now: now, Thresholds: thresholds}
	if !unknown.Stale(snapshot) {
		t.Fatal("without a recorded success no data may be presented as current")
	}
}

func TestRecoveryClearsStaleness(t *testing.T) {
	start := time.Date(2026, 11, 17, 8, 0, 0, 0, time.UTC)
	thresholds := ranok.Thresholds{FetchRecency: 15 * time.Minute, MaxPublicationAge: 24 * time.Hour}
	staleSnapshot := stateSnapshot("1.1", "2026-11-17", start, &start)
	stale := ranok.Freshness{Now: start.Add(48 * time.Hour), LastSuccessAt: start.Add(48 * time.Hour), HasLastSuccess: true, Thresholds: thresholds}
	if !stale.Stale(staleSnapshot) {
		t.Fatal("an old publication must be stale before recovery")
	}

	recoveredAt := start.Add(48 * time.Hour)
	freshPublication := recoveredAt.Add(-5 * time.Minute)
	recovered := stateSnapshot("1.1", "2026-11-17", recoveredAt, &freshPublication)
	fresh := ranok.Freshness{Now: recoveredAt, LastSuccessAt: recoveredAt, HasLastSuccess: true, Thresholds: thresholds}
	if fresh.Stale(recovered) {
		t.Fatal("a new in-threshold publication after failures must be fresh again")
	}
}

func TestApplyObservationsPropagatesStoreFailures(t *testing.T) {
	store := newFakeObservations()
	store.fail = errors.New("database busy")
	_, err := ranok.ApplyObservations(context.Background(), store, []model.Snapshot{stateSnapshot("1.1", "2026-11-17", time.Now().UTC(), nil)})
	if err == nil {
		t.Fatal("a store failure must not be silently treated as a first observation")
	}
}

func TestFreshnessRejectsFutureFirstObservation(t *testing.T) {
	now := time.Date(2026, 11, 17, 8, 0, 0, 0, time.UTC)
	snapshot := stateSnapshot("1.1", "2026-11-17", now, nil)
	snapshot.Provenance.FirstObservedAt = now.Add(10 * time.Minute)
	thresholds := ranok.Thresholds{FetchRecency: 15 * time.Minute, MaxPublicationAge: 24 * time.Hour}
	freshness := ranok.Freshness{Now: now, LastSuccessAt: now, HasLastSuccess: true, Thresholds: thresholds}

	if !freshness.Stale(snapshot) {
		t.Fatal("a first observation in the future is not credible local evidence and must be unusable")
	}
	if _, basis := freshness.PublicationAge(snapshot); basis != ranok.AgeBasisUnavailable {
		t.Fatalf("age basis = %q, want unavailable for future first observation", basis)
	}
}

func TestFreshnessTreatsFuturePageTimestampAsDiagnosticsOnly(t *testing.T) {
	now := time.Date(2026, 11, 17, 8, 0, 0, 0, time.UTC)
	future := now.Add(10 * time.Minute)
	snapshot := stateSnapshot("1.1", "2026-11-17", now, &future)
	snapshot.Provenance.HasPublishedAt = true
	thresholds := ranok.Thresholds{FetchRecency: 15 * time.Minute, MaxPublicationAge: 24 * time.Hour}
	freshness := ranok.Freshness{Now: now, LastSuccessAt: now, HasLastSuccess: true, Thresholds: thresholds}

	if freshness.Stale(snapshot) {
		t.Fatal("an implausibly future page timestamp is diagnostics only and must not make valid data unusable")
	}
	age, basis := freshness.PublicationAge(snapshot)
	if basis != ranok.AgeBasisSource || age != 0 {
		t.Fatalf("publication age = %s basis %q, want 0 from the source", age, basis)
	}
}

func TestFreshnessRejectsFutureLastSuccess(t *testing.T) {
	now := time.Date(2026, 11, 17, 8, 0, 0, 0, time.UTC)
	published := now.Add(-time.Hour)
	snapshot := stateSnapshot("1.1", "2026-11-17", now, &published)
	thresholds := ranok.Thresholds{FetchRecency: 15 * time.Minute, MaxPublicationAge: 24 * time.Hour}
	freshness := ranok.Freshness{Now: now, LastSuccessAt: now.Add(10 * time.Minute), HasLastSuccess: true, Thresholds: thresholds}

	if !freshness.Stale(snapshot) {
		t.Fatal("a last-success instant in the future is not credible fetch evidence and must be unusable")
	}
}

func TestFreshnessRejectsMissingSnapshotFetchTime(t *testing.T) {
	now := time.Date(2026, 11, 17, 8, 0, 0, 0, time.UTC)
	published := now.Add(-time.Minute)
	snapshot := stateSnapshot("1.1", "2026-11-17", now, &published)
	snapshot.Provenance.FetchedAt = time.Time{}
	snapshot.Provenance.FirstObservedAt = now.Add(-time.Hour)
	thresholds := ranok.Thresholds{FetchRecency: 15 * time.Minute, MaxPublicationAge: 24 * time.Hour}
	freshness := ranok.Freshness{Now: now, LastSuccessAt: now, HasLastSuccess: true, Thresholds: thresholds}

	if !freshness.Stale(snapshot) {
		t.Fatal("a snapshot without a local fetch instant must be unusable even when the page timestamp is recent")
	}
}

func TestFreshnessRejectsFutureSnapshotFetchTime(t *testing.T) {
	now := time.Date(2026, 11, 17, 8, 0, 0, 0, time.UTC)
	published := now.Add(-time.Minute)
	snapshot := stateSnapshot("1.1", "2026-11-17", now.Add(10*time.Minute), &published)
	thresholds := ranok.Thresholds{FetchRecency: 15 * time.Minute, MaxPublicationAge: 24 * time.Hour}
	freshness := ranok.Freshness{Now: now, LastSuccessAt: now, HasLastSuccess: true, Thresholds: thresholds}

	if !freshness.Stale(snapshot) {
		t.Fatal("a future local fetch instant must be unusable even when the page timestamp is recent")
	}
}

func TestEvaluateHealthRejectsFutureLastSuccess(t *testing.T) {
	now := time.Date(2026, 11, 17, 8, 0, 0, 0, time.UTC)
	thresholds := ranok.Thresholds{FetchRecency: 15 * time.Minute, MaxPublicationAge: 24 * time.Hour}
	health := ranok.EvaluateHealth(model.SourceHealth{LastSuccessAt: now.Add(10 * time.Minute)}, now, thresholds)

	if !health.Stale {
		t.Fatal("health must not report a future last success as current")
	}
}

func mustApplyObservations(t *testing.T, store ranok.ObservationStore, snapshots ...model.Snapshot) []model.Snapshot {
	t.Helper()
	applied, err := ranok.ApplyObservations(context.Background(), store, snapshots)
	if err != nil {
		t.Fatalf("apply observations: %v", err)
	}
	return applied
}
