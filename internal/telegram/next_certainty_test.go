package telegram

import (
	"strings"
	"testing"
	"time"

	"energy-mk/internal/schedule/model"
)

func TestNextEventUsesChronologicalCertainty(t *testing.T) {
	base := time.Date(2026, 11, 17, 8, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name                           string
		definiteOffset, possibleOffset time.Duration
		want, absent                   string
	}{
		{"possible first", time.Hour, 0, "наступне: 🟡 можливе 08:00–09:00", "09:00–10:00"},
		{"definite first", 0, time.Hour, "наступне: 🔴 08:00–09:00", "09:00–10:00"},
		{"definite on tie", 0, 0, "наступне: 🔴 08:00–09:00", "можливе"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := definite("08:00", "09:00")
			p := possible("08:00", "09:00")
			d.StartAt = base.Add(tc.definiteOffset)
			p.StartAt = base.Add(tc.possibleOffset)
			if tc.definiteOffset != 0 {
				d.StartLocal, d.EndLocal = "09:00", "10:00"
			}
			if tc.possibleOffset != 0 {
				p.StartLocal, p.EndLocal = "09:00", "10:00"
			}
			view := NowView{State: model.StateScheduled, PreviousDayCovered: true, Next: d, NextPossible: p}
			for name, got := range map[string]string{"now": renderNow(view), "all": queueStatusText(view)} {
				if !strings.Contains(got, tc.want) || strings.Contains(got, tc.absent) {
					t.Errorf("%s = %q, want %q and no %q", name, got, tc.want, tc.absent)
				}
			}
		})
	}
}

func TestPossibleCurrentAndHelpUseYellow(t *testing.T) {
	view := NowView{State: model.StateScheduled, PossibleCurrent: possible("08:00", "09:00")}
	for name, got := range map[string]string{"now": renderNow(view), "all": queueStatusText(view), "help": helpText()} {
		if !strings.Contains(got, "🟡") || strings.Contains(got, "🟣") {
			t.Errorf("%s = %q, want yellow and no purple", name, got)
		}
	}
	if !strings.Contains(helpText(), "🔴 наступне") || !strings.Contains(helpText(), "🟡 наступне") {
		t.Errorf("help lacks certainty-specific next markers: %s", helpText())
	}
}

func TestNextEventUsesInstantsAcrossClockRollback(t *testing.T) {
	possibleNext := possible("03:45", "04:00")
	possibleNext.StartAt = time.Date(2025, 10, 26, 0, 45, 0, 0, time.UTC)
	definiteNext := definite("03:15", "04:30")
	definiteNext.StartAt = time.Date(2025, 10, 26, 1, 15, 0, 0, time.UTC)
	view := NowView{State: model.StateScheduled, PreviousDayCovered: true, Next: definiteNext, NextPossible: possibleNext}
	for name, got := range map[string]string{"now": renderNow(view), "all": queueStatusText(view)} {
		if !strings.Contains(got, "наступне: 🟡 можливе 03:45–04:00") || strings.Contains(got, "03:15–04:30") {
			t.Errorf("%s picked wall-clock order: %q", name, got)
		}
	}
}

func TestNowSelectedNextProvenance(t *testing.T) {
	published := time.Date(2026, 11, 17, 12, 20, 0, 0, time.UTC)
	today := renderSnapshotRef("today", published)
	other := renderSnapshotRef("other", published)
	current := definite("07:00", "08:00")
	current.Snapshot = today
	definiteNext := definite("10:00", "11:00")
	definiteNext.Snapshot = today
	possibleNext := possible("09:00", "10:00")
	possibleNext.Snapshot = other
	view := NowView{State: model.StateScheduled, Current: current, Next: definiteNext, NextPossible: possibleNext}
	got := renderNow(view)
	if !strings.Contains(got, "наступне: 🟡 можливе 09:00–10:00") || strings.Contains(got, "Оновлено:") {
		t.Fatalf("mixed selected provenance = %q", got)
	}
	possibleNext.Snapshot = today
	definiteNext.Snapshot = other
	got = renderNow(view)
	if !strings.Contains(got, "Оновлено: 14:20") {
		t.Fatalf("unselected interval must not affect footer: %q", got)
	}
}
