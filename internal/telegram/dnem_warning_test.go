package telegram

import (
	"strings"
	"testing"

	"energy-mk/internal/schedule/model"
)

func TestUnknownApplicabilityCommands(t *testing.T) {
	now := NowView{Queue: "2.4", State: model.StateScheduled, Trust: TrustApplicabilityUnknown, Current: &IntervalView{StartLocal: "10:00", EndLocal: "12:00"}}
	day := DayView{Queue: "2.4", Label: "2026-12-04", State: model.StateScheduled, Trust: TrustApplicabilityUnknown, Segments: []DaySegment{{Kind: DaySegmentOutage, StartLocal: "10:00", EndLocal: "12:00"}}}
	for name, text := range map[string]string{"now": renderNow(now), "day": strings.Join(splitDayReply(newDayReply(day, "Сьогодні")), "\n"), "all": queueStatusText(now)} {
		if !strings.Contains(text, "🟡 Стан невідомий") || !strings.Contains(text, "графік може не застосовуватися") || !strings.Contains(text, "10:00–12:00") {
			t.Errorf("%s: %q", name, text)
		}
		if name == "day" {
			if !strings.Contains(text, "• 🔴 <b>+</b> 10:00–12:00") {
				t.Errorf("%s missing published schedule row: %q", name, text)
			}
		} else if strings.Contains(text, "🔴") || strings.Contains(text, "🟢") {
			t.Errorf("%s makes current claim: %q", name, text)
		}
	}
	now.Stale = true
	if text := renderNow(now); strings.Contains(text, "🟡") || strings.Contains(text, "10:00") {
		t.Errorf("stale: %q", text)
	}
}

func TestUnknownApplicabilityDoesNotOverrideInvalidOrStaleEvidence(t *testing.T) {
	for _, tc := range []struct {
		name  string
		state model.PublicationState
		stale bool
	}{
		{"stale", model.StateScheduled, true},
		{"invalid", model.StateUnknown, false},
		{"unpublished", model.StateUnpublished, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := NowView{Queue: "2.4", State: tc.state, Stale: tc.stale, Trust: TrustApplicabilityUnknown, Current: &IntervalView{StartLocal: "10:00", EndLocal: "12:00"}}
			day := DayView{Queue: "2.4", State: tc.state, Stale: tc.stale, Trust: TrustApplicabilityUnknown, Segments: []DaySegment{{Kind: DaySegmentOutage, StartLocal: "10:00", EndLocal: "12:00"}}}
			for name, text := range map[string]string{
				"now": renderNow(now),
				"day": strings.Join(splitDayReply(newDayReply(day, "Сьогодні")), "\n"),
				"all": queueStatusText(now),
			} {
				for _, forbidden := range []string{"🟡", "🔴", "🟢", "10:00", unknownApplicabilityNotice} {
					if strings.Contains(text, forbidden) {
						t.Errorf("%s unexpectedly contains %q: %q", name, forbidden, text)
					}
				}
			}
		})
	}
}

func TestUnknownApplicabilityIsScopedAndDistinctFromPossibleOutage(t *testing.T) {
	unknown := NowView{Queue: "2.4", State: model.StateScheduled, Trust: TrustApplicabilityUnknown, PossibleCurrent: &IntervalView{StartLocal: "10:00", EndLocal: "12:00"}}
	possible := NowView{Queue: "2.4", State: model.StateScheduled, PossibleCurrent: &IntervalView{StartLocal: "10:00", EndLocal: "12:00"}}
	text := renderRegion(RegionSummary{RegionName: "Дніпро", Groups: []OperatorGroup{
		{Operator: "dnem", OperatorName: "ДнЕМ", Queues: []NowView{unknown}},
		{Operator: "tsek", OperatorName: "ЦЕК", Queues: []NowView{possible}},
	}})
	sections := strings.SplitN(text, "ЦЕК", 2)
	if len(sections) != 2 || !strings.Contains(sections[0], unknownApplicabilityNotice) ||
		strings.Contains(sections[1], unknownApplicabilityNotice) || !strings.Contains(sections[1], "🟡") {
		t.Fatalf("operator warning and possible outage not isolated: %q", text)
	}
	if !strings.Contains(sections[0], "10:00–12:00 (можливе)") {
		t.Fatalf("qualified possible interval missing: %q", sections[0])
	}
}

func TestUnknownApplicabilityDayRetainsPossibleAndDefiniteSchedule(t *testing.T) {
	view := DayView{
		State: model.StateScheduled,
		Trust: TrustApplicabilityUnknown,
		Segments: []DaySegment{
			{Kind: DaySegmentOutage, StartLocal: "10:00", EndLocal: "12:00"},
			{Kind: DaySegmentPowerGap, StartLocal: "12:00", EndLocal: "14:00"},
			{Kind: DaySegmentOutage, StartLocal: "14:00", EndLocal: "16:00", Certainty: model.CertaintyPossible},
		},
	}
	text := strings.Join(splitDayReply(newDayReply(view, "Сьогодні")), "\n")
	for _, want := range []string{
		unknownApplicabilityNotice,
		"• 🔴 <b>+</b> 10:00–12:00",
		"• 🟢 <b>+</b> 12:00–14:00",
		"• 🟡 <b>+</b> 14:00–16:00",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("day missing qualified schedule row %q: %q", want, text)
		}
	}
	if strings.Count(text, unknownApplicabilityNotice) != 1 {
		t.Errorf("day warning count = %d, want 1: %q", strings.Count(text, unknownApplicabilityNotice), text)
	}
}
