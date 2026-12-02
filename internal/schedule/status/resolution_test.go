package status_test

import (
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/schedule/status"
)

func newResolver(t *testing.T, now time.Time) *status.Resolver {
	t.Helper()
	resolver, err := status.New(clock.NewFakeClock(now))
	if err != nil {
		t.Fatalf("new resolver: %v", err)
	}
	return resolver
}

func TestDayViewMarksPastCurrentAndUpcoming(t *testing.T) {
	withServerZone(t, "America/New_York")
	now := local(t, "2026-11-17", 15, 0)
	resolver := newResolver(t, now)

	snap := snapshot("2026-11-17", model.StateScheduled,
		interval("2026-11-17", 18, 0, 20, 0, model.CertaintyDefinite),
		interval("2026-11-17", 10, 0, 12, 0, model.CertaintyDefinite),
		interval("2026-11-17", 14, 0, 16, 0, model.CertaintyDefinite),
	)

	got := resolver.Day([]model.Snapshot{snap}, "1.1", "2026-11-17")

	if got.State != model.StateScheduled {
		t.Fatalf("state = %q, want scheduled", got.State)
	}
	positions := []status.Position{}
	var outages []status.DaySegment
	for _, segment := range got.Segments {
		if segment.Kind != status.DaySegmentOutage {
			continue
		}
		outages = append(outages, segment)
		positions = append(positions, segment.Position)
	}
	want := []status.Position{status.PositionPast, status.PositionCurrent, status.PositionUpcoming}
	if len(positions) != len(want) {
		t.Fatalf("segments = %v, want positions %v", dayWindows(got.Segments), want)
	}
	for i := range want {
		if positions[i] != want[i] {
			t.Fatalf("positions = %v, want %v", positions, want)
		}
	}
	if outages[0].StartLocal != "10:00" || outages[2].EndLocal != "20:00" {
		t.Fatalf("unexpected 24-hour labels: %+v", outages)
	}
}

func TestNowNoCurrentButNext(t *testing.T) {
	now := local(t, "2026-11-17", 9, 0)
	resolver := newResolver(t, now)
	snap := snapshot("2026-11-17", model.StateScheduled,
		interval("2026-11-17", 10, 0, 12, 0, model.CertaintyDefinite))

	got := resolver.Now([]model.Snapshot{snap}, "1.1")

	if got.Current != nil {
		t.Fatalf("current = %v, want nil", got.Current)
	}
	if got.Next == nil || got.Next.StartLocal != "10:00" {
		t.Fatalf("next = %v, want interval starting 10:00", got.Next)
	}
}

func TestNowNoUpcomingInterval(t *testing.T) {
	now := local(t, "2026-11-17", 12, 0)
	resolver := newResolver(t, now)
	snap := snapshot("2026-11-17", model.StateScheduled,
		interval("2026-11-17", 9, 0, 11, 0, model.CertaintyDefinite))

	got := resolver.Now([]model.Snapshot{snap}, "1.1")

	if got.Current != nil || got.Next != nil || got.NextPossible != nil {
		t.Fatalf("current=%v next=%v possible_next=%v, want all nil", got.Current, got.Next, got.NextPossible)
	}
	if got.State != model.StateScheduled {
		t.Fatalf("state = %q, want scheduled", got.State)
	}
}

func TestResolvedStates(t *testing.T) {
	tests := []struct {
		name      string
		snapshots []model.Snapshot
		wantState model.PublicationState
		wantStale bool
	}{
		{
			name:      "explicitly empty published day",
			snapshots: []model.Snapshot{snapshot("2026-11-17", model.StateNoScheduledOutages)},
			wantState: model.StateNoScheduledOutages,
		},
		{
			name:      "no snapshot at all is unpublished",
			snapshots: nil,
			wantState: model.StateUnpublished,
		},
		{
			name:      "explicit unpublished publication",
			snapshots: []model.Snapshot{snapshot("2026-11-17", model.StateUnpublished)},
			wantState: model.StateUnpublished,
		},
		{
			name:      "unknown publication state",
			snapshots: []model.Snapshot{snapshot("2026-11-17", model.StateUnknown)},
			wantState: model.StateUnknown,
		},
		{
			name: "stale scheduled data forces unknown",
			snapshots: func() []model.Snapshot {
				snap := snapshot("2026-11-17", model.StateScheduled,
					interval("2026-11-17", 23, 0, 1, 0, model.CertaintyDefinite))
				snap.Stale = true
				return []model.Snapshot{snap}
			}(),
			wantState: model.StateUnknown,
			wantStale: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			now := local(t, "2026-11-17", 23, 30)
			resolver := newResolver(t, now)
			day := resolver.Day(tt.snapshots, "1.1", "2026-11-17")
			if day.State != tt.wantState || day.Stale != tt.wantStale {
				t.Fatalf("state=%q stale=%v, want state=%q stale=%v", day.State, day.Stale, tt.wantState, tt.wantStale)
			}
			if day.State != model.StateScheduled && len(day.Segments) != 0 {
				t.Fatalf("segments = %v, want none for state %q", dayWindows(day.Segments), day.State)
			}
			nowView := resolver.Now(tt.snapshots, "1.1")
			if nowView.State != tt.wantState || nowView.Stale != tt.wantStale {
				t.Fatalf("now state=%q stale=%v, want state=%q stale=%v", nowView.State, nowView.Stale, tt.wantState, tt.wantStale)
			}
			if nowView.Current != nil || nowView.Next != nil {
				t.Fatalf("now current=%v next=%v, want none for state %q", nowView.Current, nowView.Next, tt.wantState)
			}
		})
	}
}

func TestTomorrowBoundaryAtKyivMidnight(t *testing.T) {
	withServerZone(t, "Pacific/Auckland")
	fake := clock.NewFakeClock(local(t, "2026-11-17", 23, 59))
	resolver, err := status.New(fake)
	if err != nil {
		t.Fatalf("new resolver: %v", err)
	}
	today := snapshot("2026-11-17", model.StateScheduled,
		interval("2026-11-17", 23, 0, 23, 30, model.CertaintyDefinite))
	tomorrow := snapshot("2026-11-18", model.StateNoScheduledOutages)

	if got := resolver.Tomorrow([]model.Snapshot{today, tomorrow}, "1.1"); got.Label != "2026-11-18" {
		t.Fatalf("tomorrow label at 23:59 = %q, want 2026-11-18", got.Label)
	}

	fake.Advance(2 * time.Minute)

	if got := resolver.TodayLabel(); got != "2026-11-18" {
		t.Fatalf("today label after midnight = %q, want 2026-11-18", got)
	}
	if got := resolver.TomorrowLabel(); got != "2026-11-19" {
		t.Fatalf("tomorrow label after midnight = %q, want 2026-11-19", got)
	}
	if got := resolver.Tomorrow([]model.Snapshot{today, tomorrow}, "1.1"); got.State != model.StateUnpublished {
		t.Fatalf("new tomorrow state = %q, want unpublished", got.State)
	}
	if got := resolver.Day([]model.Snapshot{today, tomorrow}, "1.1", "2026-11-18"); got.State != model.StateNoScheduledOutages {
		t.Fatalf("new today state = %q, want no_scheduled_outages", got.State)
	}
}

func TestTomorrowUnpublishedWhileTodayScheduled(t *testing.T) {
	now := local(t, "2026-11-17", 12, 0)
	resolver := newResolver(t, now)
	today := snapshot("2026-11-17", model.StateScheduled,
		interval("2026-11-17", 14, 0, 16, 0, model.CertaintyDefinite))

	if got := resolver.Today([]model.Snapshot{today}, "1.1"); got.State != model.StateScheduled {
		t.Fatalf("today state = %q, want scheduled", got.State)
	}
	got := resolver.Tomorrow([]model.Snapshot{today}, "1.1")
	if got.State != model.StateUnpublished {
		t.Fatalf("tomorrow state = %q, want unpublished", got.State)
	}
	if len(got.Segments) != 0 {
		t.Fatalf("tomorrow segments = %v, want none", dayWindows(got.Segments))
	}
}

func TestDSTTransitionRendersUnambiguousLocalTimes(t *testing.T) {
	withServerZone(t, "America/Los_Angeles")
	tests := []struct {
		name     string
		label    string
		start    [2]int
		end      [2]int
		startOut string
		endOut   string
		duration time.Duration
	}{
		{
			name:     "autumn fall back",
			label:    "2026-10-25",
			start:    [2]int{1, 0},
			end:      [2]int{4, 30},
			startOut: "01:00",
			endOut:   "04:30",
			duration: 4*time.Hour + 30*time.Minute,
		},
		{
			name:     "spring forward",
			label:    "2026-03-29",
			start:    [2]int{1, 0},
			end:      [2]int{5, 0},
			startOut: "01:00",
			endOut:   "05:00",
			duration: 3 * time.Hour,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resolver := newResolver(t, local(t, tt.label, 12, 0))
			iv := interval(tt.label, tt.start[0], tt.start[1], tt.end[0], tt.end[1], model.CertaintyDefinite)
			if real := iv.End.Sub(iv.Start); real != tt.duration {
				t.Fatalf("real duration = %v, want %v", real, tt.duration)
			}
			got := resolver.Day([]model.Snapshot{snapshot(tt.label, model.StateScheduled, iv)}, "1.1", tt.label)
			var outage *status.DaySegment
			for i := range got.Segments {
				if got.Segments[i].Kind == status.DaySegmentOutage {
					outage = &got.Segments[i]
				}
			}
			if outage == nil {
				t.Fatalf("segments = %v, want one outage", dayWindows(got.Segments))
			}
			if outage.StartLocal != tt.startOut || outage.EndLocal != tt.endOut {
				t.Fatalf("rendered %s-%s, want %s-%s", outage.StartLocal, outage.EndLocal, tt.startOut, tt.endOut)
			}
		})
	}
}

func TestOffsetMismatchDoesNotShiftDayOrClock(t *testing.T) {
	withServerZone(t, "Europe/Berlin")
	resolver := newResolver(t, local(t, "2026-11-17", 15, 0))
	snap := snapshot("2026-11-17", model.StateScheduled,
		interval("2026-11-17", 14, 0, 16, 0, model.CertaintyDefinite))
	snap.Provenance.OffsetMismatch = true

	got := resolver.Day([]model.Snapshot{snap}, "1.1", "2026-11-17")

	if got.Label != "2026-11-17" {
		t.Fatalf("label = %q, want 2026-11-17", got.Label)
	}
	var outage *status.DaySegment
	for i := range got.Segments {
		if got.Segments[i].Kind == status.DaySegmentOutage {
			outage = &got.Segments[i]
		}
	}
	if outage == nil {
		t.Fatalf("segments = %v, want one outage", dayWindows(got.Segments))
	}
	segment := *outage
	if segment.StartLocal != "14:00" || segment.EndLocal != "16:00" {
		t.Fatalf("rendered %s-%s, want 14:00-16:00", segment.StartLocal, segment.EndLocal)
	}
	if segment.Position != status.PositionCurrent {
		t.Fatalf("segment position = %q, want %q", segment.Position, status.PositionCurrent)
	}
}

func TestPossibleIntervalCoveringNowIsNotACurrentOutage(t *testing.T) {
	now := local(t, "2026-11-17", 10, 30)
	resolver := newResolver(t, now)
	snap := snapshot("2026-11-17", model.StateScheduled,
		interval("2026-11-17", 10, 0, 12, 0, model.CertaintyPossible))

	got := resolver.Now([]model.Snapshot{snap}, "1.1")

	if got.State != model.StateScheduled || got.Stale {
		t.Fatalf("state=%q stale=%v, want scheduled and fresh", got.State, got.Stale)
	}
	if got.Current != nil {
		t.Fatalf("current = %v, want nil for a possible interval", got.Current)
	}
	if got.PossibleCurrent == nil {
		t.Fatalf("possible current = nil, want the possible interval")
	}
	if got.PossibleCurrent.StartLocal != "10:00" || got.PossibleCurrent.EndLocal != "12:00" {
		t.Fatalf("possible interval = %s-%s, want 10:00-12:00", got.PossibleCurrent.StartLocal, got.PossibleCurrent.EndLocal)
	}
}
