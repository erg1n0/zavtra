package alert_test

import (
	"testing"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/schedule/model"
)

// TestPendingPrewarningRekeyedWhenTriggerMoves proves a revision that changes
// the contiguous yellow behind a pending prewarning rewrites its trigger
// provenance in place instead of letting the existing dedup key drop it. An
// earlier revised trigger never backdates the planned due instant.
func TestPendingPrewarningRekeyedWhenTriggerMoves(t *testing.T) {
	label := "2026-11-17"
	now := at(t, label, "13:45")
	red := interval("red", label, "14:00", "15:00", model.CertaintyDefinite)
	h := newHarness(t, now, defaultProfile(), scheduledSnapshot(label, now, red))
	h.run(t)

	initial := h.store.byKind(alert.KindPrewarning)
	if len(initial) != 1 || !initial[0].NotBefore.Equal(now) {
		t.Fatalf("initial prewarnings = %+v, want one due at %s", initial, now)
	}

	h.clock.Advance(time.Minute)
	// The yellow's literal +5 trigger (13:55) is later than the configured
	// lead trigger (13:45) the pending warning was planned with.
	yellow := interval("yellow", label, "13:50", "14:00", model.CertaintyPossible)
	h.schedules.snapshots[testQueue] = []model.Snapshot{scheduledSnapshot(label, h.clock.Now(), yellow, red)}
	h.run(t)

	pending := h.store.byKind(alert.KindPrewarning)
	if len(pending) != 1 {
		t.Fatalf("prewarnings after revision = %d, want 1", len(pending))
	}
	want := at(t, label, "13:55")
	if !pending[0].NotBefore.Equal(want) {
		t.Fatalf("revised not_before = %s, want %s", pending[0].NotBefore, want)
	}
	if len(h.store.rekeyed) != 1 || len(h.store.inserted) != 1 {
		t.Fatalf("rekeyed = %v, inserted = %d; want one in-place rekey and no second row",
			h.store.rekeyed, len(h.store.inserted))
	}

	// Moving the yellow trigger back before the already planned instant must
	// not backdate the warning.
	h.clock.Advance(time.Minute)
	earlier := interval("yellow", label, "13:40", "14:00", model.CertaintyPossible)
	h.schedules.snapshots[testQueue] = []model.Snapshot{scheduledSnapshot(label, h.clock.Now(), earlier, red)}
	h.run(t)

	pending = h.store.byKind(alert.KindPrewarning)
	if len(pending) != 1 || !pending[0].NotBefore.Equal(want) {
		t.Fatalf("prewarnings after earlier trigger = %+v, want unchanged due %s", pending, want)
	}
}

func TestRevisedPrewarningDuringQuietIsCancelled(t *testing.T) {
	label := "2026-11-17"
	now := at(t, label, "21:45")
	profile := defaultProfile()
	profile.Settings.Quiet = &alert.QuietWindow{StartMinute: 22 * 60, EndMinute: 8 * 60}
	profile.Settings.Lead = 10*time.Hour + 30*time.Minute
	next := "2026-11-18"
	red := interval("red", next, "08:15", "09:00", model.CertaintyDefinite)
	h := newHarness(t, now, profile, scheduledSnapshot(next, now, red))
	h.run(t)
	if got := h.store.byKind(alert.KindPrewarning); len(got) != 1 {
		t.Fatalf("initial prewarnings = %d, want 1", len(got))
	}
	h.clock.Set(at(t, next, "08:05"))
	yellow := interval("yellow", next, "07:50", "08:15", model.CertaintyPossible)
	h.schedules.snapshots[testQueue] = []model.Snapshot{scheduledSnapshot(next, h.clock.Now(), yellow, red)}
	h.run(t)
	if got := h.store.byKind(alert.KindPrewarning); len(got) != 0 {
		t.Fatalf("stale prewarnings after quiet revision = %d, want 0", len(got))
	}
}

// TestRekeyedPrewarningNeverReplaysAcceptedEvent proves a revision that would
// re-key a warning onto an event with a committed accepted decision cancels the
// stale pending row, and a later re-keyed dedup key for the same event is never
// inserted.
func TestRekeyedPrewarningNeverReplaysAcceptedEvent(t *testing.T) {
	label := "2026-11-17"
	now := at(t, label, "13:45")
	red := interval("red", label, "14:00", "15:00", model.CertaintyDefinite)
	h := newHarness(t, now, defaultProfile(), scheduledSnapshot(label, now, red))
	h.run(t)

	initial := h.store.byKind(alert.KindPrewarning)
	if len(initial) != 1 {
		t.Fatalf("initial prewarnings = %d, want 1", len(initial))
	}
	subject := initial[0].SemanticSubject
	if subject == "" {
		t.Fatal("initial prewarning has no semantic subject")
	}
	h.store.reserved = map[string]bool{string(alert.KindPrewarning) + "|" + subject: true}

	h.clock.Advance(time.Minute)
	yellow := interval("yellow", label, "13:50", "14:00", model.CertaintyPossible)
	h.schedules.snapshots[testQueue] = []model.Snapshot{scheduledSnapshot(label, h.clock.Now(), yellow, red)}
	h.run(t)

	if got := h.store.byKind(alert.KindPrewarning); len(got) != 0 {
		t.Fatalf("accepted prewarning replayed: %+v", got)
	}
	if len(h.store.cancelled) != 1 {
		t.Fatalf("cancelled = %v, want the stale pending key", h.store.cancelled)
	}

	// A source revision that re-keys the interval id keeps the same semantic
	// subject, so the new dedup key must not be inserted either.
	rekeyed := interval("red-rekeyed", label, "14:00", "15:00", model.CertaintyDefinite)
	h.clock.Set(at(t, label, "13:56"))
	h.schedules.snapshots[testQueue] = []model.Snapshot{scheduledSnapshot(label, h.clock.Now(), yellow, rekeyed)}
	h.run(t)

	for _, intent := range h.store.pending() {
		if intent.Kind == alert.KindPrewarning {
			t.Fatalf("re-keyed prewarning replayed an accepted event: %+v", intent)
		}
	}
}
