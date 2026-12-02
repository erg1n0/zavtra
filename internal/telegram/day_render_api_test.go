package telegram_test

import (
	"strings"
	"testing"
	"time"
	"unicode/utf16"

	"energy-mk/internal/schedule/model"
	"energy-mk/internal/telegram"
)

func TestDayRenderAPI(t *testing.T) {
	view := telegram.DayView{Queue: "1.1", Label: "2026-11-17", State: model.StateScheduled, FetchedAt: time.Date(2026, 11, 17, 12, 20, 0, 0, time.UTC)}
	for range 250 {
		view.Segments = append(view.Segments, telegram.DaySegment{Kind: telegram.DaySegmentOutage, StartLocal: "08:00", EndLocal: "09:00", Certainty: model.CertaintyPossible, Position: telegram.PositionUpcoming})
	}
	for _, tc := range []struct {
		name, header string
		render       func(telegram.DayView) []string
	}{
		{"today", "Черга <b>1.1</b> розклад на сьогодні (2026-11-17):", telegram.RenderTodayMessages},
		{"tomorrow", "Черга <b>1.1</b> розклад на завтра (2026-11-17):", telegram.RenderTomorrowMessages},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parts := tc.render(view)
			if len(parts) < 2 {
				t.Fatalf("expected split output, got %d parts", len(parts))
			}
			count := 0
			for i, part := range parts {
				if !strings.HasPrefix(part, tc.header+"\n") || len(utf16.Encode([]rune(part))) > 4096 {
					t.Errorf("invalid part %d: %q", i, part)
				}
				count += strings.Count(part, "• 🟡 <b>+</b> 08:00–09:00")
				if strings.Contains(part, "Оновлено:") != (i == len(parts)-1) {
					t.Errorf("footer on wrong part %d", i)
				}
			}
			if count != 250 {
				t.Errorf("got %d complete bullets, want 250", count)
			}
			unpublished := tc.render(telegram.DayView{Queue: "1.1", State: model.StateUnpublished})
			if len(unpublished) != 1 || !strings.Contains(unpublished[0], "ще не опубліковано") {
				t.Errorf("unpublished = %q", unpublished)
			}
		})
	}
}
