package status_test

import (
	"testing"

	"energy-mk/internal/schedule/model"
	"energy-mk/internal/schedule/status"
)

// TestCurrentResolvesDefiniteCurrentFromDayResolution checks that the /now
// projection is selected from the same day resolution /day renders: a
// definite interval covering now becomes Current and no next interval is
// ever set.
func TestCurrentResolvesDefiniteCurrentFromDayResolution(t *testing.T) {
	withServerZone(t, "America/New_York")
	resolver := newResolver(t, local(t, "2026-11-17", 15, 0))

	previous := snapshot("2026-11-16", model.StateScheduled,
		interval("2026-11-16", 8, 0, 9, 0, model.CertaintyDefinite))
	today := snapshot("2026-11-17", model.StateScheduled,
		interval("2026-11-17", 14, 0, 16, 0, model.CertaintyDefinite))

	got := resolver.Current([]model.Snapshot{previous, today}, "1.1")

	if got.State != model.StateScheduled {
		t.Fatalf("state = %q, want %q", got.State, model.StateScheduled)
	}
	if got.Snapshot != today.Ref() {
		t.Fatalf("snapshot = %+v, want today's identity %+v", got.Snapshot, today.Ref())
	}
	if !got.PreviousDayCovered {
		t.Fatal("PreviousDayCovered = false, want a trustworthy previous day")
	}
	if got.ClearCovered {
		t.Fatal("ClearCovered = true, want a definite outage, not schedule coverage")
	}
	if got.Current == nil {
		t.Fatal("current = nil, want the 14:00–16:00 interval")
	}
	if got.Current.StartLocal != "14:00" || got.Current.EndLocal != "16:00" {
		t.Fatalf("current window = %s–%s, want 14:00–16:00", got.Current.StartLocal, got.Current.EndLocal)
	}
	if got.Current.Position != status.PositionCurrent {
		t.Fatalf("current position = %q, want %q", got.Current.Position, status.PositionCurrent)
	}
	if got.Current.Certainty != model.CertaintyDefinite {
		t.Fatalf("current certainty = %q, want %q", got.Current.Certainty, model.CertaintyDefinite)
	}
	if got.Current.Snapshot != today.Ref() {
		t.Fatalf("current snapshot = %+v, want today's identity", got.Current.Snapshot)
	}
	if got.PossibleCurrent != nil {
		t.Fatal("possible current = non-nil, want no possible interval")
	}
	if got.Next != nil || got.NextPossible != nil {
		t.Fatal("next fields set, want /now to never carry a next interval")
	}
}

// TestCurrentCarriesUnavailableReason checks that the operator-scoped warning
// recorded on the selected snapshot reaches the current projection, so the
// applicability-unknown gate keeps working for /now.
func TestCurrentCarriesUnavailableReason(t *testing.T) {
	withServerZone(t, "America/New_York")
	resolver := newResolver(t, local(t, "2026-11-17", 15, 0))

	today := snapshot("2026-11-17", model.StateScheduled,
		interval("2026-11-17", 14, 0, 16, 0, model.CertaintyDefinite))
	today.UnavailableReason = "schedule_may_not_apply"

	got := resolver.Current([]model.Snapshot{today}, "1.1")

	if got.UnavailableReason != "schedule_may_not_apply" {
		t.Fatalf("unavailable reason = %q, want the operator warning carried through", got.UnavailableReason)
	}
	if got.Current == nil {
		t.Fatal("current = nil, want the qualified schedule interval")
	}
}

// TestCurrentResolvesPossibleCurrentOnly checks that a possible interval
// covering now is reported separately and never as a definite current outage.
func TestCurrentResolvesPossibleCurrentOnly(t *testing.T) {
	withServerZone(t, "America/New_York")
	resolver := newResolver(t, local(t, "2026-11-17", 15, 0))

	today := snapshot("2026-11-17", model.StateScheduled,
		interval("2026-11-17", 14, 0, 16, 0, model.CertaintyPossible))

	got := resolver.Current([]model.Snapshot{today}, "1.1")

	if got.Current != nil {
		t.Fatal("current = non-nil, want no definite current outage")
	}
	if got.PossibleCurrent == nil {
		t.Fatal("possible current = nil, want the possible interval")
	}
	if got.PossibleCurrent.StartLocal != "14:00" || got.PossibleCurrent.EndLocal != "16:00" {
		t.Fatalf("possible current window = %s–%s, want 14:00–16:00", got.PossibleCurrent.StartLocal, got.PossibleCurrent.EndLocal)
	}
	if got.PossibleCurrent.Certainty != model.CertaintyPossible {
		t.Fatalf("possible certainty = %q, want %q", got.PossibleCurrent.Certainty, model.CertaintyPossible)
	}
	if got.ClearCovered {
		t.Fatal("ClearCovered = true, want a possible outage, not schedule coverage")
	}
	if got.Next != nil || got.NextPossible != nil {
		t.Fatal("next fields set, want /now to never carry a next interval")
	}
}

// TestCurrentKeepsDefiniteAndPossibleCurrentSimultaneous checks that
// overlapping definite and possible intervals both covering now are preserved
// separately instead of merging or dropping either.
func TestCurrentKeepsDefiniteAndPossibleCurrentSimultaneous(t *testing.T) {
	withServerZone(t, "America/New_York")
	resolver := newResolver(t, local(t, "2026-11-17", 15, 30))

	today := snapshot("2026-11-17", model.StateScheduled,
		interval("2026-11-17", 14, 0, 16, 0, model.CertaintyDefinite),
		interval("2026-11-17", 15, 0, 17, 0, model.CertaintyPossible))

	got := resolver.Current([]model.Snapshot{today}, "1.1")

	if got.Current == nil {
		t.Fatal("current = nil, want the definite 14:00–16:00 interval")
	}
	if got.Current.StartLocal != "14:00" || got.Current.EndLocal != "16:00" {
		t.Fatalf("current window = %s–%s, want 14:00–16:00", got.Current.StartLocal, got.Current.EndLocal)
	}
	if got.PossibleCurrent == nil {
		t.Fatal("possible current = nil, want the possible 15:00–17:00 interval preserved")
	}
	if got.PossibleCurrent.StartLocal != "15:00" || got.PossibleCurrent.EndLocal != "17:00" {
		t.Fatalf("possible current window = %s–%s, want 15:00–17:00", got.PossibleCurrent.StartLocal, got.PossibleCurrent.EndLocal)
	}
	if got.ClearCovered {
		t.Fatal("ClearCovered = true, want outages, not schedule coverage")
	}
}

// TestCurrentPowerGapClearsCoverageWithoutPreviousDay checks that a trailing
// power gap covering now reports schedule coverage on today's snapshot alone:
// no current outage, no next interval, and trusted colors without
// previous-day coverage.
func TestCurrentPowerGapClearsCoverageWithoutPreviousDay(t *testing.T) {
	withServerZone(t, "America/New_York")
	resolver := newResolver(t, local(t, "2026-11-17", 19, 55))

	today := snapshot("2026-11-17", model.StateScheduled,
		interval("2026-11-17", 10, 0, 12, 0, model.CertaintyDefinite))

	got := resolver.Current([]model.Snapshot{today}, "1.1")

	if got.State != model.StateScheduled {
		t.Fatalf("state = %q, want %q", got.State, model.StateScheduled)
	}
	if !got.ClearCovered {
		t.Fatal("ClearCovered = false, want the trailing gap to cover now")
	}
	if got.Current != nil || got.PossibleCurrent != nil {
		t.Fatal("current outage reported inside a schedule gap")
	}
	if got.Next != nil || got.NextPossible != nil {
		t.Fatal("next fields set, want /now to never carry a next interval")
	}
	if got.PreviousDayCovered {
		t.Fatal("PreviousDayCovered = true without a previous-day snapshot")
	}
	if got.Snapshot != today.Ref() {
		t.Fatalf("snapshot = %+v, want today's identity", got.Snapshot)
	}
	if trust := status.NowTrust(got, status.EmergencyNotApplicable); trust != status.TrustTrusted {
		t.Fatalf("NowTrust = %q, want trusted for a current power gap without previous-day coverage", trust)
	}
}

// TestCurrentCrossingMidnightUsesPreviousDaySnapshot checks that a current
// interval carried over from the previous Kyiv day keeps that snapshot's own
// identity while the view's snapshot stays today's.
func TestCurrentCrossingMidnightUsesPreviousDaySnapshot(t *testing.T) {
	withServerZone(t, "America/New_York")
	resolver := newResolver(t, local(t, "2026-11-18", 0, 10))

	previous := snapshot("2026-11-17", model.StateScheduled,
		interval("2026-11-17", 23, 0, 1, 0, model.CertaintyDefinite))
	today := snapshot("2026-11-18", model.StateScheduled,
		interval("2026-11-18", 9, 0, 11, 0, model.CertaintyDefinite))

	got := resolver.Current([]model.Snapshot{previous, today}, "1.1")

	if got.Current == nil {
		t.Fatal("current = nil, want the overnight interval from 2026-11-17")
	}
	if got.Current.StartLocal != "23:00" || got.Current.EndLocal != "01:00" {
		t.Fatalf("current window = %s–%s, want the whole 23:00–01:00 interval", got.Current.StartLocal, got.Current.EndLocal)
	}
	if got.Current.Snapshot != previous.Ref() {
		t.Fatalf("current snapshot = %+v, want the previous day's identity %+v", got.Current.Snapshot, previous.Ref())
	}
	if got.Snapshot != today.Ref() {
		t.Fatalf("snapshot = %+v, want today's identity", got.Snapshot)
	}
	if got.ClearCovered {
		t.Fatal("ClearCovered = true, want a current outage")
	}
}

// TestCurrentPublishedEmptyKeepsPreviousDayGate checks that a published-empty
// day reports no coverage of its own and that the trust gate still requires
// the previous Kyiv day.
func TestCurrentPublishedEmptyKeepsPreviousDayGate(t *testing.T) {
	withServerZone(t, "America/New_York")
	resolver := newResolver(t, local(t, "2026-11-17", 15, 0))

	uncovered := resolver.Current([]model.Snapshot{
		snapshot("2026-11-17", model.StateNoScheduledOutages),
	}, "1.1")

	if uncovered.State != model.StateNoScheduledOutages {
		t.Fatalf("state = %q, want %q", uncovered.State, model.StateNoScheduledOutages)
	}
	if uncovered.ClearCovered {
		t.Fatal("ClearCovered = true, want published-empty to keep its own gate")
	}
	if uncovered.Current != nil || uncovered.PossibleCurrent != nil {
		t.Fatal("current interval reported on a published-empty day")
	}
	if uncovered.Snapshot == (model.SnapshotRef{}) {
		t.Fatal("snapshot = zero, want the published-empty snapshot's identity")
	}
	if uncovered.PreviousDayCovered {
		t.Fatal("PreviousDayCovered = true without a previous-day snapshot")
	}
	if trust := status.NowTrust(uncovered, status.EmergencyNotApplicable); trust != status.TrustUnavailable {
		t.Fatalf("NowTrust = %q, want unavailable without previous-day coverage", trust)
	}

	covered := resolver.Current([]model.Snapshot{
		snapshot("2026-11-17", model.StateNoScheduledOutages),
		snapshot("2026-11-16", model.StateNoScheduledOutages),
	}, "1.1")

	if !covered.PreviousDayCovered {
		t.Fatal("PreviousDayCovered = false, want a trustworthy previous no-outage day")
	}
	if trust := status.NowTrust(covered, status.EmergencyNotApplicable); trust != status.TrustTrusted {
		t.Fatalf("NowTrust = %q, want trusted with previous-day coverage", trust)
	}
}

// TestCurrentPublishedEmptyShowsPreviousDayCrossing checks that a trusted
// previous-day interval crossing into a published-empty day stays the current
// outage: the day resolution must not turn a crossing outage into an
// all-clear, and the crossing keeps the previous day's snapshot identity.
func TestCurrentPublishedEmptyShowsPreviousDayCrossing(t *testing.T) {
	withServerZone(t, "America/New_York")
	resolver := newResolver(t, local(t, "2026-11-18", 0, 10))

	previous := snapshot("2026-11-17", model.StateScheduled,
		interval("2026-11-17", 23, 0, 1, 0, model.CertaintyDefinite))
	today := snapshot("2026-11-18", model.StateNoScheduledOutages)

	got := resolver.Current([]model.Snapshot{previous, today}, "1.1")

	if got.State != model.StateNoScheduledOutages {
		t.Fatalf("state = %q, want %q", got.State, model.StateNoScheduledOutages)
	}
	if !got.PreviousDayCovered {
		t.Fatal("PreviousDayCovered = false, want a trustworthy previous day")
	}
	if got.Snapshot != today.Ref() {
		t.Fatalf("snapshot = %+v, want today's identity %+v", got.Snapshot, today.Ref())
	}
	if got.Current == nil {
		t.Fatal("current = nil, want the crossing outage, not an all-clear")
	}
	if got.Current.StartLocal != "23:00" || got.Current.EndLocal != "01:00" {
		t.Fatalf("current window = %s–%s, want the whole 23:00–01:00 interval", got.Current.StartLocal, got.Current.EndLocal)
	}
	if got.Current.Snapshot != previous.Ref() {
		t.Fatalf("current snapshot = %+v, want the previous day's identity %+v", got.Current.Snapshot, previous.Ref())
	}
	if got.ClearCovered {
		t.Fatal("ClearCovered = true, want a current outage")
	}
	if got.Next != nil || got.NextPossible != nil {
		t.Fatal("next fields set, want /now to never carry a next interval")
	}
	if trust := status.NowTrust(got, status.EmergencyNotApplicable); trust != status.TrustTrusted {
		t.Fatalf("NowTrust = %q, want a fresh crossing outage to be trusted", trust)
	}
}

// TestDayPublishedEmptyKeepsPreviousDayCrossing checks that a published-empty
// day still shows a trusted previous-day outage crossing into it whole, with
// the trailing green complement from the day's own empty publication, while a
// published-empty day without a crossing keeps no timeline at all.
func TestDayPublishedEmptyKeepsPreviousDayCrossing(t *testing.T) {
	withServerZone(t, "America/New_York")
	resolver := newResolver(t, local(t, "2026-11-18", 0, 10))

	today := snapshot("2026-11-18", model.StateNoScheduledOutages)

	empty := resolver.Day([]model.Snapshot{today}, "1.1", "2026-11-18")
	if len(empty.Segments) != 0 {
		t.Fatalf("segments = %v, want none for a published-empty day without a crossing", dayWindows(empty.Segments))
	}

	previous := snapshot("2026-11-17", model.StateScheduled,
		interval("2026-11-17", 23, 0, 1, 0, model.CertaintyDefinite))
	got := resolver.Day([]model.Snapshot{previous, today}, "1.1", "2026-11-18")

	if got.State != model.StateNoScheduledOutages {
		t.Fatalf("state = %q, want %q", got.State, model.StateNoScheduledOutages)
	}
	if !got.PreviousDayCovered {
		t.Fatal("PreviousDayCovered = false, want a trustworthy previous day")
	}
	assertDayWindows(t, got.Segments,
		"outage 23:00–01:00",
		"power_gap 01:00–00:00")
	if got.Segments[0].Snapshot != previous.Ref() {
		t.Fatalf("crossing segment snapshot = %+v, want the previous day's identity", got.Segments[0].Snapshot)
	}
	if got.Segments[1].Snapshot != today.Ref() {
		t.Fatalf("gap segment snapshot = %+v, want today's identity", got.Segments[1].Snapshot)
	}
}

// TestCurrentNoCurrentStaysUnavailable checks the unmarked leading window: no
// segment covers now, the leading window stays unmarked without previous-day
// coverage, and the projection stays explicitly unavailable with no next
// interval.
func TestCurrentNoCurrentStaysUnavailable(t *testing.T) {
	withServerZone(t, "America/New_York")
	resolver := newResolver(t, local(t, "2026-11-17", 8, 0))

	today := snapshot("2026-11-17", model.StateScheduled,
		interval("2026-11-17", 10, 0, 12, 0, model.CertaintyDefinite))

	got := resolver.Current([]model.Snapshot{today}, "1.1")

	if got.Current != nil || got.PossibleCurrent != nil {
		t.Fatal("current reported inside the unmarked leading window")
	}
	if got.ClearCovered {
		t.Fatal("ClearCovered = true, want the leading window to stay unmarked")
	}
	if got.Next != nil || got.NextPossible != nil {
		t.Fatal("next fields set, want /now to never carry a next interval")
	}
	if trust := status.NowTrust(got, status.EmergencyNotApplicable); trust != status.TrustUnavailable {
		t.Fatalf("NowTrust = %q, want unavailable for the unmarked leading window", trust)
	}
}

// TestDayViewProjectsSnapshotAndPreviousCoverage checks that the day view
// carries today's snapshot identity and the previous-day coverage projection
// before the non-scheduled early return, so published-empty and unpublished
// days still distinguish a trustworthy previous day.
func TestDayViewProjectsSnapshotAndPreviousCoverage(t *testing.T) {
	withServerZone(t, "America/New_York")
	resolver := newResolver(t, local(t, "2026-11-17", 15, 0))

	previous := snapshot("2026-11-16", model.StateNoScheduledOutages)
	today := snapshot("2026-11-17", model.StateNoScheduledOutages)

	empty := resolver.Day([]model.Snapshot{previous, today}, "1.1", "2026-11-17")
	if empty.State != model.StateNoScheduledOutages {
		t.Fatalf("state = %q, want %q", empty.State, model.StateNoScheduledOutages)
	}
	if empty.Snapshot != today.Ref() {
		t.Fatalf("snapshot = %+v, want today's identity", empty.Snapshot)
	}
	if !empty.PreviousDayCovered {
		t.Fatal("PreviousDayCovered = false, want the projection computed before the early return")
	}

	unpublished := resolver.Day([]model.Snapshot{previous}, "1.1", "2026-11-17")
	if unpublished.State != model.StateUnpublished {
		t.Fatalf("state = %q, want %q", unpublished.State, model.StateUnpublished)
	}
	if unpublished.Snapshot != (model.SnapshotRef{}) {
		t.Fatalf("snapshot = %+v, want zero without a today snapshot", unpublished.Snapshot)
	}
	if !unpublished.PreviousDayCovered {
		t.Fatal("PreviousDayCovered = false, want the projection even when today is unpublished")
	}
}

// TestDaySegmentsCarrySupplyingSnapshot checks the segment provenance rule: a
// crossing interval shown whole keeps the previous day's snapshot identity,
// while selected-day outages and gaps carry today's.
func TestDaySegmentsCarrySupplyingSnapshot(t *testing.T) {
	withServerZone(t, "America/New_York")
	resolver := newResolver(t, local(t, "2026-11-18", 0, 10))

	previous := snapshot("2026-11-17", model.StateScheduled,
		interval("2026-11-17", 23, 0, 1, 0, model.CertaintyDefinite))
	today := snapshot("2026-11-18", model.StateScheduled,
		interval("2026-11-18", 9, 0, 11, 0, model.CertaintyDefinite))

	got := resolver.Day([]model.Snapshot{previous, today}, "1.1", "2026-11-18")

	assertDayWindows(t, got.Segments,
		"outage 23:00–01:00",
		"power_gap 01:00–09:00",
		"outage 09:00–11:00",
		"power_gap 11:00–00:00")
	if got.Segments[0].Snapshot != previous.Ref() {
		t.Fatalf("crossing segment snapshot = %+v, want the previous day's identity", got.Segments[0].Snapshot)
	}
	for index, segment := range got.Segments[1:] {
		if segment.Snapshot != today.Ref() {
			t.Fatalf("segment %d snapshot = %+v, want today's identity", index+1, segment.Snapshot)
		}
	}
}
