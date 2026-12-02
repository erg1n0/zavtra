package status_test

import (
	"fmt"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/schedule/status"
)

const labelLayout = "2006-01-02"

func mustLocation(t *testing.T, name string) *time.Location {
	t.Helper()
	loc, err := time.LoadLocation(name)
	if err != nil {
		t.Fatalf("load %s: %v", name, err)
	}
	return loc
}

// withServerZone pins the process local zone to a non-Kyiv zone so tests catch
// any accidental use of time.Local.
func withServerZone(t *testing.T, name string) {
	t.Helper()
	previous := time.Local
	time.Local = mustLocation(t, name)
	t.Cleanup(func() { time.Local = previous })
}

func local(t *testing.T, label string, hour, minute int) time.Time {
	t.Helper()
	loc := mustLocation(t, "Europe/Kyiv")
	day, err := time.ParseInLocation(labelLayout, label, loc)
	if err != nil {
		t.Fatalf("parse label %s: %v", label, err)
	}
	return time.Date(day.Year(), day.Month(), day.Day(), hour, minute, 0, 0, loc)
}

func interval(label string, hour, minute, endHour, endMinute int, certainty model.Certainty) model.Interval {
	loc, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		panic(err)
	}
	day, err := time.ParseInLocation(labelLayout, label, loc)
	if err != nil {
		panic(err)
	}
	start := time.Date(day.Year(), day.Month(), day.Day(), hour, minute, 0, 0, loc)
	end := time.Date(day.Year(), day.Month(), day.Day(), endHour, endMinute, 0, 0, loc)
	if !end.After(start) {
		end = end.AddDate(0, 0, 1)
	}
	return model.Interval{
		ID:        fmt.Sprintf("q/%s/%s-%s", label, start.Format(time.RFC3339), end.Format(time.RFC3339)),
		Queue:     "1.1",
		DateLabel: label,
		Start:     start,
		End:       end,
		Certainty: certainty,
	}
}

func snapshot(label string, state model.PublicationState, intervals ...model.Interval) model.Snapshot {
	fetched := time.Date(2026, 11, 17, 6, 0, 0, 0, time.UTC)
	return model.Snapshot{
		ID:        "snap-" + label,
		Source:    "ranok",
		Region:    "mykolaiv",
		Operator:  "mykolaivoblenergo",
		Queue:     "1.1",
		DateLabel: label,
		State:     state,
		Intervals: intervals,
		Provenance: model.Provenance{
			Source:          "ranok",
			PayloadVersion:  "ranok-nextjs-flight-v1",
			Digest:          "digest-" + label,
			FetchedAt:       fetched,
			FirstObservedAt: fetched,
		},
	}
}

func TestNowReportsOvernightIntervalAsCurrent(t *testing.T) {
	withServerZone(t, "America/New_York")

	now := local(t, "2026-11-18", 0, 10)
	resolver, err := status.New(clock.NewFakeClock(now))
	if err != nil {
		t.Fatalf("new resolver: %v", err)
	}

	previous := snapshot("2026-11-17", model.StateScheduled,
		interval("2026-11-17", 23, 0, 1, 0, model.CertaintyDefinite))
	today := snapshot("2026-11-18", model.StateScheduled,
		interval("2026-11-18", 9, 0, 11, 0, model.CertaintyDefinite))

	got := resolver.Now([]model.Snapshot{previous, today}, "1.1")

	if got.State != model.StateScheduled {
		t.Fatalf("state = %q, want %q", got.State, model.StateScheduled)
	}
	if got.Current == nil {
		t.Fatalf("current interval = nil, want the overnight interval from 2026-11-17")
	}
	if got.Current.StartLocal != "23:00" || got.Current.EndLocal != "01:00" {
		t.Fatalf("current interval = %s-%s, want 23:00-01:00", got.Current.StartLocal, got.Current.EndLocal)
	}
	if got.PossibleCurrent != nil {
		t.Fatalf("possible current = %v, want nil", got.PossibleCurrent)
	}
}

// The previous Kyiv day is the only other day that can still hold a current
// interval after midnight, so its trustworthiness is projected onto NowView.
func TestNowMarksTrustworthyPreviousDayAsCovered(t *testing.T) {
	withServerZone(t, "America/New_York")

	t.Run("fresh scheduled previous day", func(t *testing.T) {
		now := local(t, "2026-11-18", 10, 0)
		resolver := newResolver(t, now)
		today := snapshot("2026-11-18", model.StateNoScheduledOutages)
		previous := snapshot("2026-11-17", model.StateScheduled,
			interval("2026-11-17", 8, 0, 9, 0, model.CertaintyDefinite))

		got := resolver.Now([]model.Snapshot{previous, today}, "1.1")

		if !got.PreviousDayCovered {
			t.Fatal("previous day covered = false, want a fresh scheduled previous day to count as coverage")
		}
		if got.State != model.StateNoScheduledOutages {
			t.Fatalf("state = %q, want %q", got.State, model.StateNoScheduledOutages)
		}
		if got.Current != nil || got.PossibleCurrent != nil {
			t.Fatalf("current = %v, possible current = %v, want nothing current", got.Current, got.PossibleCurrent)
		}
	})

	t.Run("explicit no-outage previous day", func(t *testing.T) {
		now := local(t, "2026-11-18", 10, 0)
		resolver := newResolver(t, now)
		today := snapshot("2026-11-18", model.StateScheduled,
			interval("2026-11-18", 18, 0, 20, 0, model.CertaintyDefinite))
		previous := snapshot("2026-11-17", model.StateNoScheduledOutages)

		got := resolver.Now([]model.Snapshot{previous, today}, "1.1")

		if !got.PreviousDayCovered {
			t.Fatal("previous day covered = false, want an explicit no-outage publication to count as coverage")
		}
	})
}

func TestNowDoesNotCoverUntrustworthyPreviousDay(t *testing.T) {
	withServerZone(t, "America/New_York")
	now := local(t, "2026-11-18", 10, 0)
	today := snapshot("2026-11-18", model.StateNoScheduledOutages)
	past := interval("2026-11-17", 8, 0, 9, 0, model.CertaintyDefinite)

	staleScheduled := snapshot("2026-11-17", model.StateScheduled, past)
	staleScheduled.Stale = true
	staleNoOutages := snapshot("2026-11-17", model.StateNoScheduledOutages)
	staleNoOutages.Stale = true

	olderScheduled := snapshot("2026-11-17", model.StateScheduled, past)
	newerUnpublished := snapshot("2026-11-17", model.StateUnpublished)
	newerUnpublished.Provenance.FetchedAt = olderScheduled.Provenance.FetchedAt.Add(time.Hour)

	tests := []struct {
		name     string
		previous []model.Snapshot
	}{
		{name: "missing previous day"},
		{name: "stale scheduled previous day", previous: []model.Snapshot{staleScheduled}},
		{name: "stale explicit no-outage previous day", previous: []model.Snapshot{staleNoOutages}},
		{name: "explicit unpublished previous day", previous: []model.Snapshot{snapshot("2026-11-17", model.StateUnpublished)}},
		{name: "scheduled previous day without intervals", previous: []model.Snapshot{snapshot("2026-11-17", model.StateScheduled)}},
		{name: "unknown previous day", previous: []model.Snapshot{snapshot("2026-11-17", model.StateUnknown)}},
		{name: "newer unpublished supersedes older scheduled", previous: []model.Snapshot{newerUnpublished, olderScheduled}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resolver := newResolver(t, now)
			snapshots := append([]model.Snapshot{today}, tc.previous...)

			got := resolver.Now(snapshots, "1.1")

			if got.PreviousDayCovered {
				t.Fatal("previous day covered = true, want an untrustworthy previous day to stay uncovered")
			}
			if got.State != model.StateNoScheduledOutages {
				t.Fatalf("state = %q, want today's trustworthy %q", got.State, model.StateNoScheduledOutages)
			}
		})
	}
}

func TestNowProjectsPreviousCoverageBeforeTodayUnavailability(t *testing.T) {
	withServerZone(t, "America/New_York")

	staleToday := snapshot("2026-11-18", model.StateScheduled,
		interval("2026-11-18", 9, 0, 11, 0, model.CertaintyDefinite))
	staleToday.Stale = true
	unknownToday := snapshot("2026-11-18", model.StateUnknown)

	tests := []struct {
		name  string
		today []model.Snapshot
		want  model.PublicationState
	}{
		{name: "stale today", today: []model.Snapshot{staleToday}, want: model.StateUnknown},
		{name: "unknown today", today: []model.Snapshot{unknownToday}, want: model.StateUnknown},
		{name: "unpublished today", want: model.StateUnpublished},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			now := local(t, "2026-11-18", 10, 0)
			resolver := newResolver(t, now)
			previous := snapshot("2026-11-17", model.StateScheduled,
				interval("2026-11-17", 8, 0, 9, 0, model.CertaintyDefinite))
			snapshots := append(tc.today, previous)

			got := resolver.Now(snapshots, "1.1")

			if got.State != tc.want {
				t.Fatalf("state = %q, want %q", got.State, tc.want)
			}
			if !got.PreviousDayCovered {
				t.Fatal("previous day covered = false, want coverage projected before today's early return")
			}
			if got.Current != nil || got.PossibleCurrent != nil {
				t.Fatalf("current = %v, possible current = %v, want nothing current for unavailable today", got.Current, got.PossibleCurrent)
			}
		})
	}
}

func TestNowKeepsCurrentPointerOnFreshTodayWithoutPreviousCoverage(t *testing.T) {
	withServerZone(t, "America/New_York")

	tests := []struct {
		name     string
		next     model.Interval
		current  bool
		possible bool
	}{
		{
			name:    "definite current",
			next:    interval("2026-11-18", 9, 0, 11, 0, model.CertaintyDefinite),
			current: true,
		},
		{
			name:     "possible current",
			next:     interval("2026-11-18", 9, 0, 11, 0, model.CertaintyPossible),
			possible: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			now := local(t, "2026-11-18", 10, 0)
			resolver := newResolver(t, now)
			snapshots := []model.Snapshot{snapshot("2026-11-18", model.StateScheduled, tc.next)}

			got := resolver.Now(snapshots, "1.1")

			if got.State != model.StateScheduled {
				t.Fatalf("state = %q, want %q", got.State, model.StateScheduled)
			}
			if got.PreviousDayCovered {
				t.Fatal("previous day covered = true, want no coverage without a previous-day snapshot")
			}
			if tc.current && got.Current == nil {
				t.Fatal("current = nil, want the definite current interval")
			}
			if tc.possible && got.PossibleCurrent == nil {
				t.Fatal("possible current = nil, want the possible current interval")
			}
		})
	}
}

func TestNowCoversPreviousDayAcrossKyivMidnight(t *testing.T) {
	withServerZone(t, "America/New_York")
	now := local(t, "2026-11-18", 0, 10)
	resolver := newResolver(t, now)
	previous := snapshot("2026-11-17", model.StateScheduled,
		interval("2026-11-17", 23, 0, 1, 0, model.CertaintyDefinite))
	today := snapshot("2026-11-18", model.StateNoScheduledOutages)

	got := resolver.Now([]model.Snapshot{today, previous}, "1.1")

	if !got.PreviousDayCovered {
		t.Fatal("previous day covered = false, want the previous day holding the crossing interval to count as coverage")
	}
	if got.Current == nil {
		t.Fatal("current = nil, want the interval crossing Kyiv midnight")
	}
	if got.Current.StartLocal != "23:00" || got.Current.EndLocal != "01:00" {
		t.Fatalf("current interval = %s-%s, want 23:00-01:00", got.Current.StartLocal, got.Current.EndLocal)
	}
	if got.PossibleCurrent != nil {
		t.Fatalf("possible current = %v, want nil", got.PossibleCurrent)
	}
}

// dayWindow renders one segment as "kind HH:MM–HH:MM" so tests read as the
// chronological day timeline rather than as struct fields.
func dayWindow(segment status.DaySegment) string {
	return string(segment.Kind) + " " + segment.StartLocal + "–" + segment.EndLocal
}

func assertDayWindows(t *testing.T, got []status.DaySegment, want ...string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("segments = %v, want %v", dayWindows(got), want)
	}
	for index := range want {
		if window := dayWindow(got[index]); window != want[index] {
			t.Errorf("segment %d = %q, want %q", index, window, want[index])
		}
	}
}

func dayWindows(segments []status.DaySegment) []string {
	windows := make([]string, 0, len(segments))
	for _, segment := range segments {
		windows = append(windows, dayWindow(segment))
	}
	return windows
}

func countDayKind(segments []status.DaySegment, kind status.DaySegmentKind) int {
	count := 0
	for _, segment := range segments {
		if segment.Kind == kind {
			count++
		}
	}
	return count
}

func TestDayFillsLeadingInteriorAndTrailingGaps(t *testing.T) {
	withServerZone(t, "America/New_York")
	now := local(t, "2026-11-18", 13, 0)
	resolver := newResolver(t, now)
	previous := snapshot("2026-11-17", model.StateScheduled,
		interval("2026-11-17", 6, 0, 7, 0, model.CertaintyDefinite))
	today := snapshot("2026-11-18", model.StateScheduled,
		interval("2026-11-18", 6, 0, 8, 0, model.CertaintyDefinite),
		interval("2026-11-18", 12, 0, 14, 0, model.CertaintyDefinite))

	got := resolver.Day([]model.Snapshot{previous, today}, "1.1", "2026-11-18")

	if got.State != model.StateScheduled {
		t.Fatalf("state = %q, want %q", got.State, model.StateScheduled)
	}
	assertDayWindows(t, got.Segments,
		"power_gap 00:00–06:00",
		"outage 06:00–08:00",
		"power_gap 08:00–12:00",
		"outage 12:00–14:00",
		"power_gap 14:00–00:00")
}

func TestDayExcludesPossibleIntervalsFromGreenGaps(t *testing.T) {
	withServerZone(t, "America/New_York")
	resolver := newResolver(t, local(t, "2026-11-18", 9, 0))
	previous := snapshot("2026-11-17", model.StateNoScheduledOutages)
	today := snapshot("2026-11-18", model.StateScheduled,
		interval("2026-11-18", 10, 0, 12, 0, model.CertaintyPossible))

	got := resolver.Day([]model.Snapshot{previous, today}, "1.1", "2026-11-18")

	assertDayWindows(t, got.Segments,
		"power_gap 00:00–10:00",
		"outage 10:00–12:00",
		"power_gap 12:00–00:00")
	possible := got.Segments[1]
	if possible.Certainty != model.CertaintyPossible {
		t.Fatalf("outage certainty = %q, want %q", possible.Certainty, model.CertaintyPossible)
	}
}

func TestDayIncludesPreviousDayIntervalCrossingMidnightWhole(t *testing.T) {
	withServerZone(t, "America/New_York")
	resolver := newResolver(t, local(t, "2026-11-18", 12, 0))
	previous := snapshot("2026-11-17", model.StateScheduled,
		interval("2026-11-17", 23, 0, 1, 0, model.CertaintyDefinite))
	today := snapshot("2026-11-18", model.StateScheduled,
		interval("2026-11-18", 10, 0, 12, 0, model.CertaintyDefinite))

	got := resolver.Day([]model.Snapshot{previous, today}, "1.1", "2026-11-18")

	assertDayWindows(t, got.Segments,
		"outage 23:00–01:00",
		"power_gap 01:00–10:00",
		"outage 10:00–12:00",
		"power_gap 12:00–00:00")
}

func TestDayEmitsTrailingGapWithoutTrustworthyPreviousDay(t *testing.T) {
	withServerZone(t, "America/New_York")
	now := local(t, "2026-11-18", 9, 0)
	past := interval("2026-11-17", 6, 0, 7, 0, model.CertaintyDefinite)

	staleScheduled := snapshot("2026-11-17", model.StateScheduled, past)
	staleScheduled.Stale = true
	staleNoOutages := snapshot("2026-11-17", model.StateNoScheduledOutages)
	staleNoOutages.Stale = true

	tests := []struct {
		name     string
		previous []model.Snapshot
	}{
		{name: "missing previous day"},
		{name: "stale scheduled previous day", previous: []model.Snapshot{staleScheduled}},
		{name: "stale explicit no-outage previous day", previous: []model.Snapshot{staleNoOutages}},
		{name: "unpublished previous day", previous: []model.Snapshot{snapshot("2026-11-17", model.StateUnpublished)}},
		{name: "unknown previous day", previous: []model.Snapshot{snapshot("2026-11-17", model.StateUnknown)}},
		{name: "scheduled previous day without intervals", previous: []model.Snapshot{snapshot("2026-11-17", model.StateScheduled)}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resolver := newResolver(t, now)
			today := snapshot("2026-11-18", model.StateScheduled,
				interval("2026-11-18", 10, 0, 12, 0, model.CertaintyDefinite))
			snapshots := append([]model.Snapshot{today}, tc.previous...)

			got := resolver.Day(snapshots, "1.1", "2026-11-18")

			if got.State != model.StateScheduled {
				t.Fatalf("state = %q, want %q", got.State, model.StateScheduled)
			}
			assertDayWindows(t, got.Segments,
				"outage 10:00–12:00",
				"power_gap 12:00–00:00")
		})
	}
}

func TestDayKeepsGapsWhenFirstIntervalStartsAtMidnight(t *testing.T) {
	withServerZone(t, "America/New_York")
	now := local(t, "2026-11-18", 9, 0)

	tests := []struct {
		name      string
		intervals []model.Interval
		want      []string
	}{
		{
			name:      "single interval from midnight",
			intervals: []model.Interval{interval("2026-11-18", 0, 0, 6, 0, model.CertaintyDefinite)},
			want: []string{
				"outage 00:00–06:00",
				"power_gap 06:00–00:00",
			},
		},
		{
			name: "two intervals starting at midnight",
			intervals: []model.Interval{
				interval("2026-11-18", 0, 0, 2, 0, model.CertaintyDefinite),
				interval("2026-11-18", 4, 0, 6, 0, model.CertaintyDefinite),
			},
			want: []string{
				"outage 00:00–02:00",
				"power_gap 02:00–04:00",
				"outage 04:00–06:00",
				"power_gap 06:00–00:00",
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resolver := newResolver(t, now)
			today := snapshot("2026-11-18", model.StateScheduled, tc.intervals...)

			got := resolver.Day([]model.Snapshot{today}, "1.1", "2026-11-18")

			assertDayWindows(t, got.Segments, tc.want...)
			for _, segment := range got.Segments {
				if segment.StartLocal == segment.EndLocal {
					t.Fatalf("segment %q has zero width", dayWindow(segment))
				}
			}
		})
	}
}

func TestDayUntrustedPreviousKeepsOnlyTrailingGap(t *testing.T) {
	withServerZone(t, "America/New_York")
	resolver := newResolver(t, local(t, "2026-11-18", 9, 0))
	today := snapshot("2026-11-18", model.StateScheduled,
		interval("2026-11-18", 10, 0, 12, 0, model.CertaintyDefinite))

	got := resolver.Day([]model.Snapshot{today}, "1.1", "2026-11-18")

	assertDayWindows(t, got.Segments,
		"outage 10:00–12:00",
		"power_gap 12:00–00:00")
	if gaps := countDayKind(got.Segments, status.DaySegmentPowerGap); gaps != 1 {
		t.Fatalf("green gaps = %d, want exactly one trailing gap", gaps)
	}
}

func TestDayWithoutIntervalsKeepsStateAndEmitsNoGreen(t *testing.T) {
	withServerZone(t, "America/New_York")
	now := local(t, "2026-11-18", 9, 0)

	tests := []struct {
		name      string
		state     model.PublicationState
		wantState model.PublicationState
	}{
		{name: "unpublished", state: model.StateUnpublished, wantState: model.StateUnpublished},
		{name: "unknown", state: model.StateUnknown, wantState: model.StateUnknown},
		{name: "explicit no-outage", state: model.StateNoScheduledOutages, wantState: model.StateNoScheduledOutages},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resolver := newResolver(t, now)
			today := snapshot("2026-11-18", tc.state)

			got := resolver.Day([]model.Snapshot{today}, "1.1", "2026-11-18")

			if got.State != tc.wantState {
				t.Fatalf("state = %q, want %q", got.State, tc.wantState)
			}
			if len(got.Segments) != 0 {
				t.Fatalf("segments = %v, want none", dayWindows(got.Segments))
			}
		})
	}
}

func TestDayUntrustedPreviousKeepsInteriorAndTrailingGaps(t *testing.T) {
	withServerZone(t, "America/New_York")
	resolver := newResolver(t, local(t, "2026-11-18", 9, 0))
	today := snapshot("2026-11-18", model.StateScheduled,
		interval("2026-11-18", 2, 0, 6, 0, model.CertaintyDefinite),
		interval("2026-11-18", 10, 0, 12, 0, model.CertaintyDefinite))

	got := resolver.Day([]model.Snapshot{today}, "1.1", "2026-11-18")

	assertDayWindows(t, got.Segments,
		"outage 02:00–06:00",
		"power_gap 06:00–10:00",
		"outage 10:00–12:00",
		"power_gap 12:00–00:00")
	for _, window := range dayWindows(got.Segments) {
		if window == "power_gap 00:00–02:00" {
			t.Fatalf("segments = %v, want no leading green gap", dayWindows(got.Segments))
		}
	}
}

func TestDayUntrustedPreviousMergesOverlappingAdjacentAndPossibleIntervals(t *testing.T) {
	withServerZone(t, "America/New_York")
	now := local(t, "2026-11-18", 9, 0)

	tests := []struct {
		name         string
		intervals    []model.Interval
		want         []string
		wantGaps     int
		possibleOnly bool
	}{
		{
			name: "overlapping",
			intervals: []model.Interval{
				interval("2026-11-18", 8, 0, 10, 0, model.CertaintyDefinite),
				interval("2026-11-18", 9, 0, 11, 0, model.CertaintyDefinite),
			},
			want: []string{
				"outage 08:00–10:00",
				"outage 09:00–11:00",
				"power_gap 11:00–00:00",
			},
			wantGaps: 1,
		},
		{
			name: "adjacent",
			intervals: []model.Interval{
				interval("2026-11-18", 8, 0, 10, 0, model.CertaintyDefinite),
				interval("2026-11-18", 10, 0, 12, 0, model.CertaintyDefinite),
			},
			want: []string{
				"outage 08:00–10:00",
				"outage 10:00–12:00",
				"power_gap 12:00–00:00",
			},
			wantGaps: 1,
		},
		{
			name: "definite plus possible",
			intervals: []model.Interval{
				interval("2026-11-18", 8, 0, 10, 0, model.CertaintyDefinite),
				interval("2026-11-18", 10, 0, 12, 0, model.CertaintyPossible),
			},
			want: []string{
				"outage 08:00–10:00",
				"outage 10:00–12:00",
				"power_gap 12:00–00:00",
			},
			wantGaps: 1,
		},
		{
			name:         "possible only",
			intervals:    []model.Interval{interval("2026-11-18", 10, 0, 12, 0, model.CertaintyPossible)},
			want:         []string{"outage 10:00–12:00", "power_gap 12:00–00:00"},
			wantGaps:     1,
			possibleOnly: true,
		},
		{
			name:      "interval crossing the next local midnight",
			intervals: []model.Interval{interval("2026-11-18", 23, 0, 1, 0, model.CertaintyDefinite)},
			want:      []string{"outage 23:00–01:00"},
			wantGaps:  0,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resolver := newResolver(t, now)
			today := snapshot("2026-11-18", model.StateScheduled, tc.intervals...)

			got := resolver.Day([]model.Snapshot{today}, "1.1", "2026-11-18")

			assertDayWindows(t, got.Segments, tc.want...)
			if gaps := countDayKind(got.Segments, status.DaySegmentPowerGap); gaps != tc.wantGaps {
				t.Fatalf("green gaps = %d, want %d; segments = %v", gaps, tc.wantGaps, dayWindows(got.Segments))
			}
			if tc.possibleOnly && got.Segments[0].Certainty != model.CertaintyPossible {
				t.Fatalf("outage certainty = %q, want %q", got.Segments[0].Certainty, model.CertaintyPossible)
			}
		})
	}
}

func TestDayUntrustedPreviousNeverRendersOrUnionsCrossingInterval(t *testing.T) {
	withServerZone(t, "America/New_York")
	now := local(t, "2026-11-18", 9, 0)
	crossing := interval("2026-11-17", 23, 0, 1, 0, model.CertaintyDefinite)

	staleScheduled := snapshot("2026-11-17", model.StateScheduled, crossing)
	staleScheduled.Stale = true
	unpublished := snapshot("2026-11-17", model.StateUnpublished, crossing)

	tests := []struct {
		name     string
		previous model.Snapshot
	}{
		{name: "stale scheduled previous day", previous: staleScheduled},
		{name: "unpublished previous day", previous: unpublished},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resolver := newResolver(t, now)
			today := snapshot("2026-11-18", model.StateScheduled,
				interval("2026-11-18", 10, 0, 12, 0, model.CertaintyDefinite))

			got := resolver.Day([]model.Snapshot{tc.previous, today}, "1.1", "2026-11-18")

			assertDayWindows(t, got.Segments,
				"outage 10:00–12:00",
				"power_gap 12:00–00:00")
			if outages := countDayKind(got.Segments, status.DaySegmentOutage); outages != 1 {
				t.Fatalf("outage segments = %d, want 1; segments = %v", outages, dayWindows(got.Segments))
			}
			for _, window := range dayWindows(got.Segments) {
				if window == "outage 23:00–01:00" || window == "power_gap 01:00–10:00" {
					t.Fatalf("segments = %v, want no previous-day crossing interval or its gap", dayWindows(got.Segments))
				}
			}
		})
	}
}

func TestDayUntrustedPreviousOnDSTTransitionDays(t *testing.T) {
	withServerZone(t, "America/Los_Angeles")
	tests := []struct {
		name  string
		label string
	}{
		{name: "spring forward", label: "2026-03-29"},
		{name: "autumn fall back", label: "2026-10-25"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resolver := newResolver(t, local(t, tc.label, 11, 0))
			today := snapshot(tc.label, model.StateScheduled,
				interval(tc.label, 10, 0, 12, 0, model.CertaintyDefinite),
				interval(tc.label, 23, 0, 23, 30, model.CertaintyDefinite))

			got := resolver.Day([]model.Snapshot{today}, "1.1", tc.label)

			assertDayWindows(t, got.Segments,
				"outage 10:00–12:00",
				"power_gap 12:00–23:00",
				"outage 23:00–23:30",
				"power_gap 23:30–00:00")
			if last := got.Segments[len(got.Segments)-1]; last.EndLocal != "00:00" {
				t.Fatalf("trailing gap ends at %q, want the actual next local midnight 00:00", last.EndLocal)
			}
		})
	}
}

func TestDayDoesNotTurnEmptySchedulesIntoGreen(t *testing.T) {
	withServerZone(t, "America/New_York")
	now := local(t, "2026-11-18", 9, 0)
	trustedPrevious := snapshot("2026-11-17", model.StateNoScheduledOutages)

	stale := snapshot("2026-11-18", model.StateScheduled,
		interval("2026-11-18", 10, 0, 12, 0, model.CertaintyDefinite))
	stale.Stale = true

	tests := []struct {
		name      string
		snapshot  model.Snapshot
		wantState model.PublicationState
	}{
		{
			name:      "published empty day",
			snapshot:  snapshot("2026-11-18", model.StateNoScheduledOutages),
			wantState: model.StateNoScheduledOutages,
		},
		{
			name:      "scheduled day without intervals",
			snapshot:  snapshot("2026-11-18", model.StateScheduled),
			wantState: model.StateUnknown,
		},
		{
			name:      "unpublished day",
			snapshot:  snapshot("2026-11-18", model.StateUnpublished),
			wantState: model.StateUnpublished,
		},
		{
			name:      "unknown day",
			snapshot:  snapshot("2026-11-18", model.StateUnknown),
			wantState: model.StateUnknown,
		},
		{
			name:      "stale scheduled day",
			snapshot:  stale,
			wantState: model.StateUnknown,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resolver := newResolver(t, now)

			got := resolver.Day([]model.Snapshot{trustedPrevious, tc.snapshot}, "1.1", "2026-11-18")

			if got.State != tc.wantState {
				t.Fatalf("state = %q, want %q", got.State, tc.wantState)
			}
			if len(got.Segments) != 0 {
				t.Fatalf("segments = %v, want none", dayWindows(got.Segments))
			}
		})
	}
}

func TestDayMergesOverlappingAndAdjacentIntervals(t *testing.T) {
	withServerZone(t, "America/New_York")
	resolver := newResolver(t, local(t, "2026-11-18", 11, 30))
	previous := snapshot("2026-11-17", model.StateNoScheduledOutages)
	today := snapshot("2026-11-18", model.StateScheduled,
		interval("2026-11-18", 8, 0, 10, 0, model.CertaintyDefinite),
		interval("2026-11-18", 9, 0, 11, 0, model.CertaintyDefinite),
		interval("2026-11-18", 12, 0, 13, 0, model.CertaintyDefinite),
		interval("2026-11-18", 13, 0, 14, 0, model.CertaintyDefinite))

	got := resolver.Day([]model.Snapshot{previous, today}, "1.1", "2026-11-18")

	assertDayWindows(t, got.Segments,
		"power_gap 00:00–08:00",
		"outage 08:00–10:00",
		"outage 09:00–11:00",
		"power_gap 11:00–12:00",
		"outage 12:00–13:00",
		"outage 13:00–14:00",
		"power_gap 14:00–00:00")
	if gaps := countDayKind(got.Segments, status.DaySegmentPowerGap); gaps != 3 {
		t.Fatalf("green gaps = %d, want 3 with no zero-length gap between adjacent intervals", gaps)
	}
}

func TestDayUsesConsecutiveKyivMidnightsOnDSTTransitionDays(t *testing.T) {
	withServerZone(t, "America/Los_Angeles")
	tests := []struct {
		name          string
		label         string
		previousLabel string
	}{
		{name: "spring forward", label: "2026-03-29", previousLabel: "2026-03-28"},
		{name: "autumn fall back", label: "2026-10-25", previousLabel: "2026-10-24"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resolver := newResolver(t, local(t, tc.label, 11, 0))
			previous := snapshot(tc.previousLabel, model.StateNoScheduledOutages)
			today := snapshot(tc.label, model.StateScheduled,
				interval(tc.label, 10, 0, 12, 0, model.CertaintyDefinite))

			got := resolver.Day([]model.Snapshot{previous, today}, "1.1", tc.label)

			assertDayWindows(t, got.Segments,
				"power_gap 00:00–10:00",
				"outage 10:00–12:00",
				"power_gap 12:00–00:00")
		})
	}
}
