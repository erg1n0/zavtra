package status_test

import (
	"testing"

	"energy-mk/internal/schedule/model"
	"energy-mk/internal/schedule/status"
)

func definite(label string, hour, minute, endHour, endMinute int) model.Interval {
	return interval(label, hour, minute, endHour, endMinute, model.CertaintyDefinite)
}

func possible(label string, hour, minute, endHour, endMinute int) model.Interval {
	return interval(label, hour, minute, endHour, endMinute, model.CertaintyPossible)
}

func TestDiffIgnoresOrderingOnlyChanges(t *testing.T) {
	a := definite("2026-11-17", 10, 0, 12, 0)
	b := definite("2026-11-17", 14, 0, 16, 0)
	previous := snapshot("2026-11-17", model.StateScheduled, a, b)
	current := snapshot("2026-11-17", model.StateScheduled, b, a)

	if changes := status.Diff(previous, current); len(changes) != 0 {
		t.Fatalf("changes = %+v, want none for a reorder", changes)
	}
}

func TestDiffReportsShiftedIntervalAsRescheduled(t *testing.T) {
	previous := snapshot("2026-11-17", model.StateScheduled, definite("2026-11-17", 10, 0, 12, 0))
	current := snapshot("2026-11-17", model.StateScheduled, definite("2026-11-17", 11, 0, 13, 0))

	changes := status.Diff(previous, current)

	if len(changes) != 1 {
		t.Fatalf("changes = %+v, want one", changes)
	}
	got := changes[0]
	if got.Kind != status.ChangeRescheduled {
		t.Fatalf("kind = %q, want %q", got.Kind, status.ChangeRescheduled)
	}
	if got.Previous == nil || got.Interval == nil {
		t.Fatalf("previous=%v new=%v, want both", got.Previous, got.Interval)
	}
	if !got.Previous.Start.Equal(local(t, "2026-11-17", 10, 0)) || !got.Interval.Start.Equal(local(t, "2026-11-17", 11, 0)) {
		t.Fatalf("previous/new start = %v/%v, want 10:00/11:00 Kyiv", got.Previous.Start, got.Interval.Start)
	}
	if got.ID == "" {
		t.Fatalf("change id is empty")
	}
}

func TestDiffReportsAddedAndRemovedIntervals(t *testing.T) {
	base := definite("2026-11-17", 10, 0, 12, 0)
	extra := definite("2026-11-17", 14, 0, 16, 0)

	added := status.Diff(
		snapshot("2026-11-17", model.StateScheduled, base),
		snapshot("2026-11-17", model.StateScheduled, base, extra),
	)
	if len(added) != 1 || added[0].Kind != status.ChangeAdded {
		t.Fatalf("added changes = %+v, want one %q", added, status.ChangeAdded)
	}
	if added[0].Interval == nil || added[0].Previous != nil {
		t.Fatalf("added change interval=%v previous=%v, want only the new interval", added[0].Interval, added[0].Previous)
	}

	removed := status.Diff(
		snapshot("2026-11-17", model.StateScheduled, base, extra),
		snapshot("2026-11-17", model.StateScheduled, base),
	)
	if len(removed) != 1 || removed[0].Kind != status.ChangeRemoved {
		t.Fatalf("removed changes = %+v, want one %q", removed, status.ChangeRemoved)
	}
	if removed[0].Previous == nil || removed[0].Interval != nil {
		t.Fatalf("removed change previous=%v interval=%v, want only the old interval", removed[0].Previous, removed[0].Interval)
	}
}

func TestDiffTreatsCertaintyChangeAsSemanticInBothDirections(t *testing.T) {
	tests := []struct {
		name     string
		previous model.Interval
		current  model.Interval
	}{
		{name: "possible to definite", previous: possible("2026-11-17", 10, 0, 12, 0), current: definite("2026-11-17", 10, 0, 12, 0)},
		{name: "definite to possible", previous: definite("2026-11-17", 10, 0, 12, 0), current: possible("2026-11-17", 10, 0, 12, 0)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			changes := status.Diff(
				snapshot("2026-11-17", model.StateScheduled, tt.previous),
				snapshot("2026-11-17", model.StateScheduled, tt.current),
			)
			if len(changes) != 1 {
				t.Fatalf("changes = %+v, want one certainty change", changes)
			}
			got := changes[0]
			if got.Kind != status.ChangeCertainty {
				t.Fatalf("kind = %q, want %q", got.Kind, status.ChangeCertainty)
			}
			if got.Previous == nil || got.Interval == nil {
				t.Fatalf("previous=%v new=%v, want both sides", got.Previous, got.Interval)
			}
			if got.Previous.Certainty != tt.previous.Certainty || got.Interval.Certainty != tt.current.Certainty {
				t.Fatalf("certainties = %s/%s, want %s/%s", got.Previous.Certainty, got.Interval.Certainty, tt.previous.Certainty, tt.current.Certainty)
			}
		})
	}
}

func TestChangeIdentityIsStableAcrossOrdering(t *testing.T) {
	first := status.Diff(
		snapshot("2026-11-17", model.StateScheduled, definite("2026-11-17", 10, 0, 12, 0)),
		snapshot("2026-11-17", model.StateScheduled, definite("2026-11-17", 11, 0, 13, 0)),
	)
	second := status.Diff(
		snapshot("2026-11-17", model.StateScheduled, definite("2026-11-17", 10, 0, 12, 0)),
		snapshot("2026-11-17", model.StateScheduled, definite("2026-11-17", 11, 0, 13, 0)),
	)
	if len(first) != 1 || len(second) != 1 {
		t.Fatalf("changes = %d/%d, want one each", len(first), len(second))
	}
	if first[0].ID != second[0].ID {
		t.Fatalf("change ids differ for identical revisions: %q vs %q", first[0].ID, second[0].ID)
	}
}

func TestDiffIgnoresUntrustedPublications(t *testing.T) {
	previous := snapshot("2026-11-17", model.StateScheduled, definite("2026-11-17", 10, 0, 12, 0))

	stale := snapshot("2026-11-17", model.StateScheduled)
	stale.Stale = true
	unknown := snapshot("2026-11-17", model.StateUnknown)
	unpublished := snapshot("2026-11-17", model.StateUnpublished)

	for _, current := range []model.Snapshot{stale, unknown, unpublished} {
		if changes := status.Diff(previous, current); len(changes) != 0 {
			t.Fatalf("changes for %q current = %+v, want none", current.State, changes)
		}
	}
}
