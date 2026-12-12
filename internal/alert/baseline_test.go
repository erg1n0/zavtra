package alert_test

import (
	"testing"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/clock"
	"energy-mk/internal/schedule/model"
)

// newSourceHarness builds an evaluator pinned to an explicit active source and
// baseline instant, which is how the cutover wires it.
func newSourceHarness(t *testing.T, now time.Time, source model.SourceID, baseline time.Time, profile alert.Profile, snapshots ...model.Snapshot) *harness {
	t.Helper()
	byQueue := make(map[model.QueueKey][]model.Snapshot)
	for _, snapshot := range snapshots {
		byQueue[snapshot.Queue] = append(byQueue[snapshot.Queue], snapshot)
	}
	h := &harness{
		clock:     clock.NewFakeClock(now),
		profiles:  &fakeProfiles{profiles: []alert.Profile{profile}},
		schedules: &fakeSchedules{snapshots: byQueue},
		store:     newFakeStore(),
		state:     &fakeState{last: now.Add(-time.Minute), known: true},
	}
	evaluator, err := alert.New(h.clock, alert.Config{Source: source, BaselineAt: baseline}, h.profiles, h.schedules, h.store, h.state)
	if err != nil {
		t.Fatalf("new evaluator: %v", err)
	}
	h.evaluator = evaluator
	return h
}

func sourceSnapshot(id string, source model.SourceID, digest string, label string, fetched time.Time, intervals ...model.Interval) model.Snapshot {
	snapshot := scheduledSnapshot(label, fetched, intervals...)
	snapshot.ID = id
	snapshot.Source = source
	snapshot.Provenance.Source = string(source)
	snapshot.Provenance.Digest = digest
	return snapshot
}

// TestBaselineSuppressesCrossSourceChangeAndRetroactiveStart covers task 5.5:
// a differing first new-source publication must not create change or
// cancellation alerts from the previous source's schedule, and an interval
// already current at the boundary must not produce a retroactive start.
func TestBaselineSuppressesCrossSourceChangeAndRetroactiveStart(t *testing.T) {
	now := at(t, "2026-11-24", "12:05")
	label := kyivDay(t, now, 0)
	baseline := at(t, "2026-11-24", "12:00")
	profile := defaultProfile()
	profile.Source = "miyinvertor"

	previous := sourceSnapshot("ranok-1", "ranok", "ranok-digest", label, now.Add(-10*time.Minute),
		interval("ranok-iv", label, "10:00", "13:00", model.CertaintyDefinite))
	current := sourceSnapshot("miy-1", "miyinvertor", "miy-digest-1", label, now.Add(-time.Minute),
		interval("miy-iv", label, "11:00", "14:00", model.CertaintyDefinite))

	h := newSourceHarness(t, now, "miyinvertor", baseline, profile, previous, current)
	h.run(t)

	for _, kind := range []alert.Kind{alert.KindChange, alert.KindCancellation, alert.KindStart, alert.KindLateWarning, alert.KindTomorrowRevision} {
		if got := h.store.byKind(kind); len(got) != 0 {
			t.Fatalf("%s intents at the baseline = %d, want 0 (no cross-source or retroactive alert)", kind, len(got))
		}
	}

	// A later semantic revision of the active source still alerts normally.
	revised := sourceSnapshot("miy-2", "miyinvertor", "miy-digest-2", label, now.Add(2*time.Minute),
		interval("miy-iv", label, "11:00", "15:00", model.CertaintyDefinite))
	h.schedules.snapshots[testQueue] = []model.Snapshot{previous, current, revised}
	h.clock.Set(now.Add(3 * time.Minute))
	h.run(t)

	if got := h.store.byKind(alert.KindChange); len(got) != 1 {
		t.Fatalf("change intents after a post-baseline revision = %d, want 1", len(got))
	}
}

// TestBaselineFutureIntervalAlertsNormally covers the second half of task 5.5:
// an interval that starts after the boundary keeps its normal pre-warning.
func TestBaselineFutureIntervalAlertsNormally(t *testing.T) {
	now := at(t, "2026-11-24", "11:20")
	label := kyivDay(t, now, 0)
	baseline := at(t, "2026-11-24", "11:00")
	profile := defaultProfile()
	profile.Source = "miyinvertor"

	snapshot := sourceSnapshot("miy-1", "miyinvertor", "miy-digest-1", label, now,
		interval("miy-iv", label, "11:30", "12:30", model.CertaintyDefinite))

	h := newSourceHarness(t, now, "miyinvertor", baseline, profile, snapshot)
	h.run(t)

	if got := h.store.byKind(alert.KindPrewarning); len(got) != 1 {
		t.Fatalf("pre-warning intents for a post-baseline interval = %d, want 1", len(got))
	}
}

// TestSourceFilterNeverMergesPrevSourceSnapshots pins the guarantee that makes
// the baseline suppression structural: resolution and diffs only ever see the
// active source.
func TestSourceFilterNeverMergesPrevSourceSnapshots(t *testing.T) {
	now := at(t, "2026-11-24", "12:05")
	label := kyivDay(t, now, 0)
	profile := defaultProfile()
	profile.Source = "miyinvertor"

	previous := sourceSnapshot("ranok-1", "ranok", "ranok-digest", label, now.Add(-time.Minute),
		interval("ranok-iv", label, "10:00", "13:00", model.CertaintyDefinite))

	// No active-source snapshot at all: nothing may be derived from history.
	h := newSourceHarness(t, now, "miyinvertor", at(t, "2026-11-24", "12:00"), profile, previous)
	h.run(t)

	if got := len(h.store.pending()); got != 0 {
		t.Fatalf("intents from a previous-source snapshot only = %d, want 0", got)
	}
}

// TestDurableHistoryKeepsPreviousRevisionAfterSnapshotReplacement covers the
// production store: only the current snapshot row survives a revision, while
// the publication journal keeps the previous one. The change alert must come
// from the journal, not from a second snapshot row.
func TestDurableHistoryKeepsPreviousRevisionAfterSnapshotReplacement(t *testing.T) {
	now := at(t, "2026-11-24", "14:10")
	label := kyivDay(t, now, 0)
	before := interval("iv-1400", label, "14:00", "15:00", model.CertaintyDefinite)
	after := interval("iv-1400", label, "14:00", "16:00", model.CertaintyDefinite)

	// Only the newest snapshot row is retained; the previous revision exists
	// solely in the journal.
	current := sourceSnapshot("miy-2", "miyinvertor", "digest-2", label, now, after)
	h := newSourceHarness(t, now, "miyinvertor", time.Time{}, defaultProfile(), current)
	h.schedules.histories = map[string]alert.ScopeHistory{
		label: {
			BaselineSeq: 1,
			BaselineAt:  at(t, "2026-11-24", "13:00"),
			Revisions: []alert.Revision{
				{Seq: 1, Digest: "digest-1", State: model.StateScheduled, ObservedAt: at(t, "2026-11-24", "13:00"), Intervals: []model.Interval{before}},
				{Seq: 2, Digest: "digest-2", State: model.StateScheduled, ObservedAt: at(t, "2026-11-24", "14:05"), Intervals: []model.Interval{after}},
			},
		},
	}
	h.run(t)

	got := h.store.byKind(alert.KindChange)
	if len(got) != 1 {
		t.Fatalf("change intents from durable history = %d, want 1", len(got))
	}
	if facts := got[0].PlannedFacts; facts.RevisionID != "2" || facts.Basis != "publication_observed" || !facts.TriggerAt.Equal(at(t, "2026-11-24", "14:05")) {
		t.Errorf("change provenance = %+v, want journal revision 2 observed at 14:05", facts)
	}
}

// TestScopeBaselineSuppressesFirstUsableRevisionAndRetroactiveStart covers the
// per-scope baseline from scope_watermarks: the first usable journal revision
// never alerts as a change, and an interval already running at that baseline
// never produces a retroactive start or late warning.
func TestScopeBaselineSuppressesFirstUsableRevisionAndRetroactiveStart(t *testing.T) {
	now := at(t, "2026-11-24", "12:05")
	label := kyivDay(t, now, 0)
	baseline := at(t, "2026-11-24", "12:00")
	iv := interval("miy-iv", label, "11:00", "14:00", model.CertaintyDefinite)

	h := newSourceHarness(t, now, "miyinvertor", time.Time{}, defaultProfile(),
		sourceSnapshot("miy-1", "miyinvertor", "digest-1", label, now.Add(-time.Minute), iv))
	h.schedules.histories = map[string]alert.ScopeHistory{
		label: {
			BaselineSeq: 7,
			BaselineAt:  baseline,
			Revisions: []alert.Revision{
				{Seq: 7, Digest: "digest-1", State: model.StateScheduled, ObservedAt: baseline, Intervals: []model.Interval{iv}},
			},
		},
	}
	h.run(t)

	for _, kind := range []alert.Kind{alert.KindChange, alert.KindCancellation, alert.KindStart, alert.KindLateWarning} {
		if got := h.store.byKind(kind); len(got) != 0 {
			t.Fatalf("%s intents at the per-scope baseline = %d, want 0", kind, len(got))
		}
	}
}

// TestUnknownScopeBaselineSuppressesRetroactiveAlerts covers the migrated
// watermark whose original observation instant was unrecoverable: migration
// 009 leaves baseline_at empty rather than inventing one. The evaluator must
// not replay starts or restorations for intervals that began before this
// process could observe the scope, while intervals after that boundary keep
// their normal alerts.
func TestUnknownScopeBaselineSuppressesRetroactiveAlerts(t *testing.T) {
	now := at(t, "2026-11-24", "12:05")
	label := kyivDay(t, now, 0)
	running := interval("miy-iv-running", label, "9:00", "14:00", model.CertaintyDefinite)
	ended := interval("miy-iv-ended", label, "11:50", "12:00", model.CertaintyDefinite)

	h := newSourceHarness(t, now, "miyinvertor", time.Time{}, defaultProfile(),
		sourceSnapshot("miy-1", "miyinvertor", "digest-1", label, now.Add(-time.Minute), running, ended))
	// BaselineSeq is known, but the activation instant is not: the advanced
	// watermark predates migration 009.
	h.schedules.histories = map[string]alert.ScopeHistory{
		label: {
			BaselineSeq: 7,
			Revisions: []alert.Revision{
				{Seq: 7, Digest: "digest-1", State: model.StateScheduled, ObservedAt: now.Add(-3 * time.Hour), Intervals: []model.Interval{running, ended}},
			},
		},
	}
	h.run(t)

	for _, kind := range []alert.Kind{alert.KindChange, alert.KindCancellation, alert.KindStart, alert.KindLateWarning, alert.KindRestoration} {
		if got := h.store.byKind(kind); len(got) != 0 {
			t.Fatalf("%s intents for an unknown scope baseline = %d, want 0 (no retroactive alert)", kind, len(got))
		}
	}

	// The unknown baseline is anchored at the process observation boundary, not
	// at the legacy journal acceptance time: an interval that starts after it
	// still warns and starts normally.
	future := interval("miy-iv-future", label, "13:00", "14:30", model.CertaintyDefinite)
	h.schedules.snapshots[testQueue] = []model.Snapshot{
		sourceSnapshot("miy-2", "miyinvertor", "digest-2", label, now.Add(45*time.Minute), running, ended, future),
	}
	h.clock.Set(at(t, "2026-11-24", "12:50"))
	h.run(t)
	if got := h.store.byKind(alert.KindPrewarning); len(got) != 1 {
		t.Fatalf("pre-warning intents for a post-boundary interval = %d, want 1", len(got))
	}

	h.clock.Set(at(t, "2026-11-24", "13:01"))
	h.run(t)
	if got := h.store.byKind(alert.KindStart); len(got) != 1 {
		t.Fatalf("start intents for a post-boundary interval = %d, want 1", len(got))
	}
}

// TestTomorrowRevisionUsesDurableHistoryAfterSnapshotReplacement keeps the
// tomorrow revision alert working when only the newest snapshot row survives.
func TestTomorrowRevisionUsesDurableHistoryAfterSnapshotReplacement(t *testing.T) {
	now := at(t, "2026-11-24", "20:00")
	label := kyivDay(t, now, 1)
	before := interval("iv-tomorrow", label, "14:00", "15:00", model.CertaintyDefinite)
	after := interval("iv-tomorrow", label, "16:00", "17:00", model.CertaintyDefinite)

	current := sourceSnapshot("miy-tomorrow-2", "miyinvertor", "digest-tomorrow-2", label, now, after)
	h := newSourceHarness(t, now, "miyinvertor", time.Time{}, defaultProfile(), current)
	h.schedules.histories = map[string]alert.ScopeHistory{
		label: {
			BaselineSeq: 1,
			BaselineAt:  at(t, "2026-11-24", "18:00"),
			Revisions: []alert.Revision{
				{Seq: 1, Digest: "digest-tomorrow-1", State: model.StateScheduled, ObservedAt: at(t, "2026-11-24", "18:00"), Intervals: []model.Interval{before}},
				{Seq: 2, Digest: "digest-tomorrow-2", State: model.StateScheduled, ObservedAt: at(t, "2026-11-24", "19:55"), Intervals: []model.Interval{after}},
			},
		},
	}
	h.run(t)

	got := h.store.byKind(alert.KindTomorrowRevision)
	if len(got) != 1 {
		t.Fatalf("tomorrow revision intents = %d, want 1", len(got))
	}
	if facts := got[0].PlannedFacts; facts.RevisionID != "2" || facts.Basis != "publication_observed" || !facts.TriggerAt.Equal(at(t, "2026-11-24", "19:55")) {
		t.Errorf("tomorrow provenance = %+v, want journal revision 2 observed at 19:55", facts)
	}
	if got := h.store.byKind(alert.KindTomorrowPublication); len(got) != 0 {
		t.Fatalf("tomorrow publication intents = %d, want 0 for a revision", len(got))
	}
}

// TestTomorrowFirstUsableRevisionIsPublication pins that a revision before the
// baseline (here an unusable unpublished entry) never counts as the previous
// publication: the first usable revision is the publication, not a revision.
func TestTomorrowFirstUsableRevisionIsPublication(t *testing.T) {
	now := at(t, "2026-11-24", "20:00")
	label := kyivDay(t, now, 1)
	iv := interval("iv-tomorrow", label, "14:00", "15:00", model.CertaintyDefinite)

	current := sourceSnapshot("miy-tomorrow-1", "miyinvertor", "digest-tomorrow-1", label, now, iv)
	h := newSourceHarness(t, now, "miyinvertor", time.Time{}, defaultProfile(), current)
	h.schedules.histories = map[string]alert.ScopeHistory{
		label: {
			BaselineSeq: 2,
			BaselineAt:  at(t, "2026-11-24", "19:55"),
			Revisions: []alert.Revision{
				{Seq: 1, Digest: "digest-unpublished", State: model.StateUnpublished, ObservedAt: at(t, "2026-11-24", "18:00")},
				{Seq: 2, Digest: "digest-tomorrow-1", State: model.StateScheduled, ObservedAt: at(t, "2026-11-24", "19:55"), Intervals: []model.Interval{iv}},
			},
		},
	}
	h.run(t)

	if got := h.store.byKind(alert.KindTomorrowPublication); len(got) != 1 {
		t.Fatalf("tomorrow publication intents = %d, want 1", len(got))
	}
	if got := h.store.byKind(alert.KindTomorrowRevision); len(got) != 0 {
		t.Fatalf("tomorrow revision intents = %d, want 0 for a first publication", len(got))
	}
}

// TestScopeBaselineSuppressesRestorationForIntervalEndingDuringSuspension
// covers task 5.6's restoration half: when an explicit suspension resets the
// scope watermark, the recovery baseline is the instant the source became
// usable again. An interval that ended while the source was suspended must not
// produce a restoration alert after recovery, even though the process was
// running when the interval nominally ended and the relevance window is open.
func TestScopeBaselineSuppressesRestorationForIntervalEndingDuringSuspension(t *testing.T) {
	now := at(t, "2026-11-24", "14:10")
	label := kyivDay(t, now, 0)
	ended := interval("miy-iv-ended", label, "13:50", "14:00", model.CertaintyDefinite)
	recoveredAt := at(t, "2026-11-24", "14:05")

	current := sourceSnapshot("miy-2", "miyinvertor", "digest-2", label, now.Add(-time.Minute), ended)
	h := newSourceHarness(t, now, "miyinvertor", time.Time{}, defaultProfile(), current)
	h.schedules.histories = map[string]alert.ScopeHistory{
		label: {
			BaselineSeq: 2,
			BaselineAt:  recoveredAt,
			Revisions: []alert.Revision{
				{Seq: 1, State: model.StateUnknown, Stale: true, ObservedAt: at(t, "2026-11-24", "13:55")},
				{Seq: 2, Digest: "digest-2", State: model.StateScheduled, ObservedAt: recoveredAt, Intervals: []model.Interval{ended}},
			},
		},
	}
	// The default harness already recorded an evaluation just before now, i.e.
	// after the interval end; only the recovery baseline can suppress this.
	h.run(t)

	if got := h.store.byKind(alert.KindRestoration); len(got) != 0 {
		t.Fatalf("restoration intents for an interval that ended before recovery = %d, want 0", len(got))
	}
}

// TestScopeBaselineKeepsRestorationForIntervalEndingAfterRecovery keeps the
// normal case: an interval that ends after the scope's baseline still produces
// its restoration alert inside the relevance window.
func TestScopeBaselineKeepsRestorationForIntervalEndingAfterRecovery(t *testing.T) {
	now := at(t, "2026-11-24", "14:00").Add(30 * time.Second)
	label := kyivDay(t, now, 0)
	ended := interval("miy-iv-ended", label, "13:50", "14:00", model.CertaintyDefinite)
	recoveredAt := at(t, "2026-11-24", "13:00")

	current := sourceSnapshot("miy-2", "miyinvertor", "digest-2", label, now.Add(-time.Minute), ended)
	h := newSourceHarness(t, ended.End.Add(-30*time.Second), "miyinvertor", time.Time{}, defaultProfile(), current)
	h.schedules.histories = map[string]alert.ScopeHistory{
		label: {
			BaselineSeq: 1,
			BaselineAt:  recoveredAt,
			Revisions: []alert.Revision{
				{Seq: 1, Digest: "digest-1", State: model.StateScheduled, ObservedAt: recoveredAt},
				{Seq: 2, Digest: "digest-2", State: model.StateScheduled, ObservedAt: now.Add(-time.Minute), Intervals: []model.Interval{ended}},
			},
		},
	}
	h.run(t)
	h.clock.Set(now)
	h.run(t)

	if got := h.store.byKind(alert.KindRestoration); len(got) != 1 {
		t.Fatalf("restoration intents for an interval ending after recovery = %d, want 1", len(got))
	}
}
