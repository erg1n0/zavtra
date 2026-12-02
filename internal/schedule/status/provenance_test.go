package status_test

import (
	"testing"

	"energy-mk/internal/schedule/model"
)

func TestNowCarriesSupplyingSnapshotIdentity(t *testing.T) {
	withServerZone(t, "America/New_York")
	now := local(t, "2026-11-18", 0, 10)
	resolver := newResolver(t, now)
	previous := snapshot("2026-11-17", model.StateScheduled,
		interval("2026-11-17", 23, 0, 1, 0, model.CertaintyDefinite))
	today := snapshot("2026-11-18", model.StateScheduled,
		interval("2026-11-18", 9, 0, 11, 0, model.CertaintyDefinite))

	got := resolver.Now([]model.Snapshot{previous, today}, "1.1")

	if got.Snapshot != today.Ref() {
		t.Fatalf("NowView.Snapshot = %+v, want today's identity %+v", got.Snapshot, today.Ref())
	}
	if got.Current == nil {
		t.Fatal("current = nil, want the overnight interval from the previous day")
	}
	if got.Current.Snapshot != previous.Ref() {
		t.Fatalf("current Snapshot = %+v, want the previous-day identity %+v", got.Current.Snapshot, previous.Ref())
	}
	if got.Next == nil {
		t.Fatal("next = nil, want today's later interval")
	}
	if got.Next.Snapshot != today.Ref() {
		t.Fatalf("next Snapshot = %+v, want today's identity %+v", got.Next.Snapshot, today.Ref())
	}
}

func TestNowWithoutTodaySnapshotHasUnknownIdentity(t *testing.T) {
	withServerZone(t, "America/New_York")
	resolver := newResolver(t, local(t, "2026-11-18", 10, 0))

	got := resolver.Now(nil, "1.1")

	if got.Snapshot != (model.SnapshotRef{}) {
		t.Fatalf("NowView.Snapshot = %+v, want the zero unknown identity", got.Snapshot)
	}
	if got.Current != nil || got.Next != nil {
		t.Fatalf("current/next = %v/%v, want none without a snapshot", got.Current, got.Next)
	}
}
