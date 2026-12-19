package telegram

import (
	"strings"
	"testing"

	"energy-mk/internal/schedule/model"
)

// TestExplicitNoOutageGreenGate pins the explicit no-outage state: a fresh
// trusted publication shows the green schedule-coverage marker on both day
// replies and the current/today status, while stale, unknown, unpublished,
// advisory, emergency, and historical views never show green.
func TestExplicitNoOutageGreenGate(t *testing.T) {
	day := DayView{
		Queue:     "1.1",
		Label:     "2026-11-23",
		State:     model.StateNoScheduledOutages,
		FetchedAt: renderFetchedAt,
	}
	for name, render := range map[string]func(DayView) []string{
		"day":      todayMessages,
		"tomorrow": tomorrowMessages,
	} {
		t.Run(name+" trusted", func(t *testing.T) {
			got := singleDayMessage(t, render(day))
			if !strings.Contains(got, "🟢 відключень не заплановано.") {
				t.Fatalf("reply = %q, want green explicit no-outage sentence", got)
			}
		})
	}

	dayCases := []struct {
		name string
		view DayView
	}{
		{"stale", DayView{Queue: "1.1", Label: "2026-11-23", State: model.StateNoScheduledOutages, Stale: true}},
		{"unknown", DayView{Queue: "1.1", Label: "2026-11-23", State: model.StateUnknown}},
		{"unpublished", DayView{Queue: "1.1", Label: "2026-11-23", State: model.StateUnpublished}},
		{"advisory", DayView{Queue: "1.1", Label: "2026-11-23", State: model.StateNoScheduledOutages, Trust: TrustApplicabilityUnknown}},
		{"suppressed", DayView{Queue: "1.1", Label: "2026-11-23", State: model.StateNoScheduledOutages, Trust: TrustSuppressed}},
		{"emergency", DayView{Queue: "1.1", Label: "2026-11-23", State: model.StateNoScheduledOutages, Trust: TrustEmergency}},
		{"historical", DayView{Queue: "1.1", Label: "2026-11-23", State: model.StateNoScheduledOutages, Trust: TrustHistorical}},
	}
	for _, tc := range dayCases {
		t.Run("day "+tc.name, func(t *testing.T) {
			got := singleDayMessage(t, todayMessages(tc.view))
			if strings.Contains(got, "🟢") {
				t.Fatalf("day reply = %q, must not show green", got)
			}
		})
	}

	freshNow := NowView{
		Queue:              "1.1",
		Label:              "2026-11-23",
		State:              model.StateNoScheduledOutages,
		PreviousDayCovered: true,
	}
	if got := renderNow(freshNow); !strings.Contains(got, "🟢 Відключень не заплановано") {
		t.Fatalf("now = %q, want green clear status", got)
	}
	if got := queueStatusText(freshNow); !strings.Contains(got, "🟢") {
		t.Fatalf("all status = %q, want green clear status", got)
	}
	nowCases := []struct {
		name string
		view NowView
	}{
		{"stale", NowView{Queue: "1.1", State: model.StateNoScheduledOutages, Stale: true, PreviousDayCovered: true}},
		{"unknown", NowView{Queue: "1.1", State: model.StateUnknown}},
		{"unpublished", NowView{Queue: "1.1", State: model.StateUnpublished}},
		{"advisory", NowView{Queue: "1.1", State: model.StateNoScheduledOutages, Trust: TrustApplicabilityUnknown, PreviousDayCovered: true}},
	}
	for _, tc := range nowCases {
		t.Run("now "+tc.name, func(t *testing.T) {
			for label, got := range map[string]string{
				"now": renderNow(tc.view),
				"all": queueStatusText(tc.view),
			} {
				if strings.Contains(got, "🟢") {
					t.Fatalf("%s = %q, must not show green", label, got)
				}
			}
		})
	}
}
