package telegram

import (
	"strings"
	"testing"
	"time"

	"energy-mk/internal/schedule/model"
)

// /now never displays a next or later interval; /all keeps the certainty
// markers on its compact rows.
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
			if got := renderNow(view); strings.Contains(got, "наступне") {
				t.Errorf("now = %q, want no next interval", got)
			}
			got := queueStatusText(view)
			if !strings.Contains(got, tc.want) || strings.Contains(got, tc.absent) {
				t.Errorf("all = %q, want %q and no %q", got, tc.want, tc.absent)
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
	help := helpText()
	if !strings.Contains(help, "Наступний інтервал показує лише /all: 🔴 наступне відключення · 🟡 наступне можливе відключення") {
		t.Errorf("help does not scope the next markers to /all: %s", help)
	}
	if strings.Contains(help, "· 🔴 наступне") {
		t.Errorf("help still lists the next markers as a /now marker: %s", help)
	}
}

func TestNextEventUsesInstantsAcrossClockRollback(t *testing.T) {
	possibleNext := possible("03:45", "04:00")
	possibleNext.StartAt = time.Date(2025, 10, 26, 0, 45, 0, 0, time.UTC)
	definiteNext := definite("03:15", "04:30")
	definiteNext.StartAt = time.Date(2025, 10, 26, 1, 15, 0, 0, time.UTC)
	view := NowView{State: model.StateScheduled, PreviousDayCovered: true, Next: definiteNext, NextPossible: possibleNext}
	if got := renderNow(view); strings.Contains(got, "наступне") {
		t.Fatalf("now = %q, want no next interval", got)
	}
	got := queueStatusText(view)
	if !strings.Contains(got, "наступне: 🟡 можливе 03:45–04:00") || strings.Contains(got, "03:15–04:30") {
		t.Fatalf("all picked wall-clock order: %q", got)
	}
}

// TestNowSelectedCurrentProvenance pins the footer identity to the displayed
// clauses: a shared snapshot identity shows the publication time, mixed
// identities omit it. The next fields never contribute because /now never
// displays a later interval.
func TestNowSelectedCurrentProvenance(t *testing.T) {
	published := time.Date(2026, 11, 17, 12, 20, 0, 0, time.UTC)
	today := renderSnapshotRef("today", published)
	other := renderSnapshotRef("other", published)
	current := definite("07:00", "08:00")
	current.Snapshot = today
	possibleCurrent := possible("07:30", "08:30")
	possibleCurrent.Snapshot = other
	view := NowView{State: model.StateScheduled, Current: current, PossibleCurrent: possibleCurrent}
	got := renderNow(view)
	if !strings.Contains(got, "🟡 можливе відключення до 08:30") || strings.Contains(got, "Оновлено:") {
		t.Fatalf("mixed selected provenance = %q", got)
	}
	possibleCurrent.Snapshot = today
	got = renderNow(view)
	if !strings.Contains(got, "Оновлено: 14:20") {
		t.Fatalf("shared provenance must show the publication footer: %q", got)
	}
}
