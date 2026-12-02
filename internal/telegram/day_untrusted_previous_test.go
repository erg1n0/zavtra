package telegram

import (
	"strings"
	"testing"

	"energy-mk/internal/schedule/model"
)

// untrustedPreviousView is the day timeline the shared resolver produces for a
// fresh scheduled selected day whose previous Kyiv day is not trustworthy: no
// leading green bullet, green between and after the known intervals, and
// possible windows still yellow.
func untrustedPreviousView(queue, label string) DayView {
	return DayView{
		Queue:     model.QueueKey(queue),
		Label:     label,
		State:     model.StateScheduled,
		FetchedAt: renderFetchedAt,
		Segments: []DaySegment{
			segment(DaySegmentOutage, "10:00", "12:00", model.CertaintyDefinite, PositionUpcoming),
			segment(DaySegmentPowerGap, "12:00", "14:00", model.CertaintyDefinite, PositionUpcoming),
			segment(DaySegmentOutage, "14:00", "16:00", model.CertaintyDefinite, PositionUpcoming),
			segment(DaySegmentOutage, "16:00", "18:00", model.CertaintyPossible, PositionUpcoming),
			segment(DaySegmentPowerGap, "18:00", "00:00", model.CertaintyDefinite, PositionUpcoming),
		},
	}
}

// TestDayUntrustedPreviousTimelineRendersTrailingGreenOnly pins the renderer
// half of the shared /day and /tomorrow contract: the resolver's untrusted
// previous-day timeline renders exactly one trailing green bullet, never a
// leading green bullet, keeps a possible window yellow, and repeats no legend.
func TestDayUntrustedPreviousTimelineRendersTrailingGreenOnly(t *testing.T) {
	cases := []struct {
		name    string
		render  func(DayView) []string
		queue   string
		label   string
		header  string
		bullets []string
	}{
		{
			name:   "day",
			render: todayMessages,
			queue:  "1.1",
			label:  "2026-11-23",
			header: "Черга <b>1.1</b> розклад на сьогодні (2026-11-23):",
			bullets: []string{
				"• 🔴 <b>+</b> 10:00–12:00",
				"• 🟢 <b>+</b> 12:00–14:00",
				"• 🔴 <b>+</b> 14:00–16:00",
				"• 🟡 <b>+</b> 16:00–18:00",
				"• 🟢 <b>+</b> 18:00–00:00",
			},
		},
		{
			name:   "tomorrow",
			render: tomorrowMessages,
			queue:  "1.1",
			label:  "2026-11-24",
			header: "Черга <b>1.1</b> розклад на завтра (2026-11-24):",
			bullets: []string{
				"• 🔴 <b>+</b> 10:00–12:00",
				"• 🟢 <b>+</b> 12:00–14:00",
				"• 🔴 <b>+</b> 14:00–16:00",
				"• 🟡 <b>+</b> 16:00–18:00",
				"• 🟢 <b>+</b> 18:00–00:00",
			},
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			got := singleDayMessage(t, testCase.render(untrustedPreviousView(testCase.queue, testCase.label)))
			want := testCase.header + "\n" + strings.Join(testCase.bullets, "\n") + "\n\nОновлено: 14:20"
			if got != want {
				t.Fatalf("reply:\n%s\nwant:\n%s", got, want)
			}
			if strings.Contains(got, "• 🟢 <b>+</b> 00:00") {
				t.Fatalf("reply renders a leading green bullet:\n%s", got)
			}
			if strings.Contains(got, dayLegend) {
				t.Fatalf("reply repeats the color legend:\n%s", got)
			}
			assertValidBotHTML(t, testCase.name, got)
		})
	}
}

// TestDayUntrustedPreviousNonScheduledStatesKeepExplicitSentence pins the
// renderer-owned explicit sentence for every selected-day state that carries no
// timeline, on both day commands. The resolver supplies only the state; the
// renderer owns the sentence, so it is asserted here rather than in resolver
// tests.
func TestDayUntrustedPreviousNonScheduledStatesKeepExplicitSentence(t *testing.T) {
	cases := []struct {
		name          string
		render        func(DayView) []string
		view          DayView
		want          string
		saysNoOutages bool
	}{
		{
			name:   "day unpublished",
			render: todayMessages,
			view:   DayView{Queue: "1.1", Label: "2026-11-23", State: model.StateUnpublished},
			want:   "Черга <b>1.1</b> розклад на сьогодні (2026-11-23): ще не опубліковано.",
		},
		{
			name:   "tomorrow unpublished",
			render: tomorrowMessages,
			view:   DayView{Queue: "1.1", Label: "2026-11-24", State: model.StateUnpublished},
			want:   "Черга <b>1.1</b> розклад на завтра (2026-11-24): ще не опубліковано.",
		},
		{
			name:   "day unknown",
			render: todayMessages,
			view:   DayView{Queue: "1.1", Label: "2026-11-23", State: model.StateUnknown},
			want:   "Черга <b>1.1</b> розклад на сьогодні (2026-11-23): стан розкладу невідомий.",
		},
		{
			name:   "tomorrow unknown",
			render: tomorrowMessages,
			view:   DayView{Queue: "1.1", Label: "2026-11-24", State: model.StateUnknown},
			want:   "Черга <b>1.1</b> розклад на завтра (2026-11-24): стан розкладу невідомий.",
		},
		{
			name:   "day stale",
			render: todayMessages,
			view:   DayView{Queue: "1.1", Label: "2026-11-23", State: model.StateScheduled, Stale: true},
			want:   "Черга <b>1.1</b> розклад на сьогодні (2026-11-23): стан невідомий, дані джерела застаріли.",
		},
		{
			name:   "tomorrow stale",
			render: tomorrowMessages,
			view:   DayView{Queue: "1.1", Label: "2026-11-24", State: model.StateUnknown, Stale: true},
			want:   "Черга <b>1.1</b> розклад на завтра (2026-11-24): стан невідомий, дані джерела застаріли.",
		},
		{
			name:          "day no scheduled outages",
			render:        todayMessages,
			view:          DayView{Queue: "1.1", Label: "2026-11-23", State: model.StateNoScheduledOutages},
			want:          "Черга <b>1.1</b> розклад на сьогодні (2026-11-23): відключень не заплановано.",
			saysNoOutages: true,
		},
		{
			name:          "tomorrow no scheduled outages",
			render:        tomorrowMessages,
			view:          DayView{Queue: "1.1", Label: "2026-11-24", State: model.StateNoScheduledOutages},
			want:          "Черга <b>1.1</b> розклад на завтра (2026-11-24): відключень не заплановано.",
			saysNoOutages: true,
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			got := singleDayMessage(t, testCase.render(testCase.view))
			if got != testCase.want {
				t.Fatalf("reply = %q, want %q", got, testCase.want)
			}
			if strings.Contains(got, "🟢") || strings.Contains(got, "🔴") || strings.Contains(got, "🟡") {
				t.Fatalf("unavailable day reply carries a timeline bullet: %q", got)
			}
			if !testCase.saysNoOutages && strings.Contains(got, "не заплановано") {
				t.Fatalf("unavailable day reply claims the day is empty: %q", got)
			}
			assertValidBotHTML(t, testCase.name, got)
		})
	}
}

// TestNowRenderingStaysByteIdenticalForGreenGapsScope pins one /now reply byte
// for byte: the green-gap change must not touch the current-status renderer.
func TestNowRenderingStaysByteIdenticalForGreenGapsScope(t *testing.T) {
	ref := renderSnapshotRef("2026-11-17", renderFetchedAt)
	got := renderNow(NowView{
		RegionName: "Київ",
		Queue:      "1.1",
		Label:      "17.11.2026",
		State:      model.StateScheduled,
		Snapshot:   ref,
		Current: &IntervalView{
			StartLocal: "14:00", EndLocal: "16:00",
			Certainty: model.CertaintyDefinite, Snapshot: ref,
		},
	})
	want := "<b>🔴 Відключення за графіком</b>\n" +
		"Київ · Черга <b>1.1</b>\n" +
		"17.11.2026 · <b>до 16:00</b>\n\n" +
		"Оновлено: 14:20"
	if got != want {
		t.Fatalf("renderNow:\n%s\nwant:\n%s", got, want)
	}
	assertValidBotHTML(t, "now", got)
}
