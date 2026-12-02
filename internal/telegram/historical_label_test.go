package telegram

import (
	"strings"
	"testing"

	"energy-mk/internal/schedule/model"
)

// dayReplyText renders a day reply the way the sender joins its parts: the
// repeated label header precedes the dated content lines.
func dayReplyText(reply dayReply) string {
	return reply.header + "\n" + strings.Join(reply.lines, "\n")
}

// TestActiveEmergencyHistoricalScheduleStaysWarningOnly covers a retained or
// fallback-only schedule while regional emergency evidence is active: only the
// warning may appear, with no current-status color and no all-clear claim.
func TestActiveEmergencyHistoricalScheduleStaysWarningOnly(t *testing.T) {
	view := NowView{
		RegionName: "Миколаївщина",
		Queue:      "1.1",
		Label:      "2026-11-30",
		State:      model.StateScheduled,
		Trust:      TrustEmergency,
		Current:    definite("14:00", "16:00"),
	}
	text := renderNow(view)
	assertNoStatusColor(t, "active emergency /now", text)
	if !strings.Contains(text, emergencyHeadline) {
		t.Fatalf("active emergency /now = %q, want %q", text, emergencyHeadline)
	}
	if strings.Contains(text, "Відключень не заплановано") || strings.Contains(text, "Відключення за графіком") {
		t.Fatalf("active emergency /now = %q, want no schedule claim", text)
	}

	row := queueStatusText(view)
	assertNoStatusColor(t, "active emergency /all row", row)

	region := renderRegion(RegionSummary{
		RegionName: "Миколаївщина",
		Label:      "2026-11-30",
		Emergency:  true,
		Groups:     []OperatorGroup{{Queues: []NowView{view}}},
	})
	assertNoStatusColor(t, "active emergency /all", region)
	if !strings.Contains(region, emergencyHeadline) {
		t.Fatalf("active emergency /all = %q, want %q", region, emergencyHeadline)
	}
}

// TestUnknownTransitionKeepsRetainedActiveWarning covers evidence becoming
// unknown after an active episode: the retained emergency must keep precedence
// over the historical schedule.
func TestUnknownTransitionKeepsRetainedActiveWarning(t *testing.T) {
	view := NowView{
		RegionName: "Миколаївщина",
		Queue:      "1.1",
		State:      model.StateScheduled,
		Trust:      TrustEmergency,
		Current:    definite("14:00", "16:00"),
	}
	text := renderNow(view)
	assertNoStatusColor(t, "unknown transition /now", text)
	if !strings.Contains(text, emergencyHeadline) {
		t.Fatalf("unknown transition /now = %q, want %q", text, emergencyHeadline)
	}
	if strings.Contains(text, historicalLabel) {
		t.Fatalf("unknown transition /now = %q, want the retained warning, not labelled history", text)
	}
}

// TestNoPriorEmergencyShowsLabelledHistory covers unresolved evidence without a
// retained active episode: the retained schedule is labelled history, has no
// status color, and makes no all-clear claim.
func TestNoPriorEmergencyShowsLabelledHistory(t *testing.T) {
	view := NowView{
		RegionName: "Миколаївщина",
		Queue:      "1.1",
		Label:      "2026-11-30",
		State:      model.StateScheduled,
		Trust:      TrustHistorical,
		Current:    definite("14:00", "16:00"),
	}
	text := renderNow(view)
	assertNoStatusColor(t, "historical /now", text)
	if !strings.HasPrefix(text, "<b>"+historicalLabel+"</b>") {
		t.Fatalf("historical /now = %q, want %q prefix", text, historicalLabel)
	}
	if strings.Contains(text, "Відключень не заплановано") {
		t.Fatalf("historical /now = %q, want no all-clear claim", text)
	}

	row := queueStatusText(view)
	if row != historicalLabel {
		t.Fatalf("historical /all row = %q, want %q", row, historicalLabel)
	}
	assertNoStatusColor(t, "historical /all row", row)

	day := DayView{
		Queue: "1.1", Label: "2026-11-30",
		State: model.StateScheduled, Trust: TrustHistorical,
		Segments: []DaySegment{
			{Kind: DaySegmentOutage, StartLocal: "14:00", EndLocal: "16:00", Certainty: model.CertaintyDefinite},
			{Kind: DaySegmentPowerGap, StartLocal: "16:00", EndLocal: "18:00"},
		},
	}
	dayText := dayReplyText(newDayReply(day, "Черга 1.1 · 30.11.2026"))
	assertNoStatusColor(t, "historical day", dayText)
	if !strings.HasPrefix(dayText, "<b>"+historicalLabel+"</b>") {
		t.Fatalf("historical day = %q, want %q prefix", dayText, historicalLabel)
	}
	if !strings.Contains(dayText, "14:00–16:00") {
		t.Fatalf("historical day = %q, want the retained interval", dayText)
	}
	if strings.Contains(dayText, "16:00–18:00") {
		t.Fatalf("historical day = %q, want no green gap segment", dayText)
	}
	if strings.Contains(dayText, "відключень не заплановано") {
		t.Fatalf("historical day = %q, want no all-clear claim", dayText)
	}
}

// TestHistoricalClearDayMakesNoAllClearClaim pins that a retained no-outage
// day is not presented as a current all-clear.
func TestHistoricalClearDayMakesNoAllClearClaim(t *testing.T) {
	day := DayView{Queue: "1.1", Label: "2026-11-30", State: model.StateNoScheduledOutages, Trust: TrustHistorical}
	text := dayReplyText(newDayReply(day, "Черга 1.1 · 30.11.2026"))
	assertNoStatusColor(t, "historical clear day", text)
	if !strings.HasPrefix(text, "<b>"+historicalLabel+"</b>") {
		t.Fatalf("historical clear day = %q, want %q prefix", text, historicalLabel)
	}
	if strings.Contains(text, "відключень не заплановано") {
		t.Fatalf("historical clear day = %q, want no all-clear claim", text)
	}
}

// TestTerminalMidnightHistoricalDayKeepsLabel pins the day renderer for the
// accepted 23:30–00:00 segment under retained-history trust: the historical
// label leads, the interval is listed without a status color, and no
// all-clear claim is made.
func TestTerminalMidnightHistoricalDayKeepsLabel(t *testing.T) {
	day := DayView{
		Queue: "1.1", Label: "2026-11-30",
		State: model.StateScheduled, Trust: TrustHistorical,
		Segments: []DaySegment{
			{Kind: DaySegmentOutage, StartLocal: "23:30", EndLocal: "00:00", Certainty: model.CertaintyDefinite, Position: PositionCurrent},
		},
	}
	text := dayReplyText(newDayReply(day, "Черга 1.1 · 30.11.2026"))
	assertNoStatusColor(t, "historical terminal-midnight day", text)
	if !strings.HasPrefix(text, "<b>"+historicalLabel+"</b>") {
		t.Fatalf("historical terminal-midnight day = %q, want %q prefix", text, historicalLabel)
	}
	if !strings.Contains(text, "23:30–00:00") {
		t.Fatalf("historical terminal-midnight day = %q, want the retained interval", text)
	}
	if strings.Contains(text, "відключень не заплановано") {
		t.Fatalf("historical terminal-midnight day = %q, want no all-clear claim", text)
	}
}
