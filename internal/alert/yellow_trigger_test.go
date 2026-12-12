package alert_test

import (
	"testing"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/schedule/model"
)

func TestContiguousYellowPrewarningTrigger(t *testing.T) {
	label := "2026-11-17"
	now := at(t, label, "10:35")
	yellow := interval("yellow", label, "10:30", "11:00", model.CertaintyPossible)
	red := interval("red", label, "11:00", "12:00", model.CertaintyDefinite)
	h := newHarness(t, now, defaultProfile(), scheduledSnapshot(label, now, yellow, red))
	h.run(t)
	warnings := h.store.byKind(alert.KindPrewarning)
	if len(warnings) != 1 || !warnings[0].NotBefore.Equal(now) {
		t.Fatalf("prewarnings = %v, want one at %v", warnings, now)
	}
	if facts := warnings[0].PlannedFacts; facts.Basis != "yellow_plus_five" || !facts.TriggerAt.Equal(now) {
		t.Errorf("yellow trigger provenance = %+v", facts)
	}
}

func TestYellowTriggerBoundariesAndFallback(t *testing.T) {
	label := "2026-11-17"
	tests := []struct {
		name     string
		now      string
		yellows  [][2]string
		lead     time.Duration
		wantTime string
	}{
		{"before literal trigger", "10:34", [][2]string{{"10:30", "11:00"}}, 15 * time.Minute, ""},
		{"long yellow literal trigger", "10:35", [][2]string{{"10:30", "11:00"}}, 2 * time.Minute, "10:35"},
		{"six minute yellow", "10:59", [][2]string{{"10:54", "11:00"}}, 15 * time.Minute, "10:59"},
		{"five minute yellow", "10:59", [][2]string{{"10:55", "11:00"}}, 15 * time.Minute, ""},
		{"shorter yellow", "10:59", [][2]string{{"10:57", "11:00"}}, 15 * time.Minute, ""},
		{"noncontiguous fallback", "10:40", [][2]string{{"10:30", "10:59"}}, 20 * time.Minute, "10:40"},
		{"nonunique fallback", "10:40", [][2]string{{"10:20", "11:00"}, {"10:30", "11:00"}}, 20 * time.Minute, "10:40"},
		{"no yellow configured lead", "10:40", nil, 20 * time.Minute, "10:40"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			now := at(t, label, tt.now)
			intervals := []model.Interval{interval("red", label, "11:00", "12:00", model.CertaintyDefinite)}
			for i, span := range tt.yellows {
				iv := interval(string(rune('a'+i)), label, span[0], span[1], model.CertaintyPossible)
				intervals = append(intervals, iv)
			}
			profile := defaultProfile()
			profile.Settings.Lead = tt.lead
			h := newHarness(t, now, profile, scheduledSnapshot(label, now, intervals...))
			h.run(t)
			warnings := h.store.byKind(alert.KindPrewarning)
			if tt.wantTime == "" {
				if len(warnings) != 0 {
					t.Fatalf("unexpected prewarnings: %v", warnings)
				}
				return
			}
			want := at(t, label, tt.wantTime)
			if len(warnings) != 1 || !warnings[0].NotBefore.Equal(want) {
				t.Fatalf("prewarnings = %v, want one at %v", warnings, want)
			}
		})
	}
}

func TestYellowTriggerAcrossMidnightAndScope(t *testing.T) {
	today, tomorrow := "2026-11-17", "2026-11-18"
	now := at(t, today, "23:35")
	yellow := interval("yellow", today, "23:30", "23:59", model.CertaintyPossible)
	yellow.End = at(t, tomorrow, "00:00")
	red := interval("red", tomorrow, "00:00", "01:00", model.CertaintyDefinite)
	for _, tt := range []struct {
		name   string
		mutate func(*model.Snapshot)
		want   string
	}{
		{"same scope", func(*model.Snapshot) {}, "23:35"},
		{"stale", func(s *model.Snapshot) { s.Stale = true }, "23:45"},
		{"different source", func(s *model.Snapshot) { s.Source = "other" }, "23:45"},
		{"different region", func(s *model.Snapshot) { s.Region = "other" }, "23:45"},
		{"different operator", func(s *model.Snapshot) { s.Operator = "other" }, "23:45"},
		{"different queue", func(s *model.Snapshot) { s.Intervals[0].Queue = "other" }, "23:45"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			previous := scheduledSnapshot(today, now, yellow)
			tt.mutate(&previous)
			runAt := now
			if tt.want == "23:45" {
				runAt = at(t, today, "23:45")
			}
			h := newHarness(t, runAt, defaultProfile(), scheduledSnapshot(tomorrow, now, red), previous)
			h.run(t)
			warnings := h.store.byKind(alert.KindPrewarning)
			want := at(t, today, tt.want)
			if len(warnings) != 1 || !warnings[0].NotBefore.Equal(want) {
				t.Fatalf("prewarnings = %v, want one at %v", warnings, want)
			}
		})
	}
}
