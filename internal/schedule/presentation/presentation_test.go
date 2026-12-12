package presentation

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
	"unicode/utf16"

	"energy-mk/internal/schedule/model"
	"energy-mk/internal/schedule/status"
)

func units(text string) int { return len(utf16.Encode([]rune(text))) }

func kyiv(t *testing.T) *time.Location {
	t.Helper()
	loc, err := time.LoadLocation(status.KyivZone)
	if err != nil {
		t.Fatalf("load %s: %v", status.KyivZone, err)
	}
	return loc
}

// screenshotDay4_1 rebuilds the resolved /day timeline of the 2026-12-05
// 19:55 Kyiv screenshot for queue 4.1: three past outage windows and the
// current 16:30–00:00 power gap, with no leading green window because the
// previous Kyiv day was not trustworthy.
func screenshotDay4_1() status.DayView {
	return status.DayView{
		Queue: "4.1",
		Label: "2026-12-05",
		State: model.StateScheduled,
		Segments: []status.DaySegment{
			{Kind: status.DaySegmentOutage, StartLocal: "13:00", EndLocal: "13:30", Certainty: model.CertaintyPossible, Position: status.PositionPast},
			{Kind: status.DaySegmentOutage, StartLocal: "13:30", EndLocal: "16:00", Certainty: model.CertaintyDefinite, Position: status.PositionPast},
			{Kind: status.DaySegmentOutage, StartLocal: "16:00", EndLocal: "16:30", Certainty: model.CertaintyPossible, Position: status.PositionPast},
			{Kind: status.DaySegmentPowerGap, StartLocal: "16:30", EndLocal: "00:00", Position: status.PositionCurrent},
		},
	}
}

func TestRowRendersScreenshotBullets(t *testing.T) {
	cases := []struct {
		name string
		seg  Segment
		want string
	}{
		{"possible past", Segment{Kind: status.DaySegmentOutage, StartLocal: "13:00", EndLocal: "13:30", Certainty: model.CertaintyPossible, Position: status.PositionPast}, "• 🟡 − 13:00–13:30"},
		{"definite past", Segment{Kind: status.DaySegmentOutage, StartLocal: "13:30", EndLocal: "16:00", Certainty: model.CertaintyDefinite, Position: status.PositionPast}, "• 🔴 − 13:30–16:00"},
		{"current gap", Segment{Kind: status.DaySegmentPowerGap, StartLocal: "16:30", EndLocal: "00:00", Position: status.PositionCurrent}, "• 🟢 • <b>16:30–00:00</b>"},
		{"current outage", Segment{Kind: status.DaySegmentOutage, StartLocal: "19:00", EndLocal: "22:30", Certainty: model.CertaintyDefinite, Position: status.PositionCurrent}, "• 🔴 • <b>19:00–22:30</b>"},
		{"upcoming gap", Segment{Kind: status.DaySegmentPowerGap, StartLocal: "22:30", EndLocal: "00:00", Position: status.PositionUpcoming}, "• 🟢 <b>+</b> 22:30–00:00"},
		{"escapes range", Segment{Kind: status.DaySegmentOutage, StartLocal: "<b>", EndLocal: "&", Certainty: model.CertaintyDefinite, Position: status.PositionUpcoming}, "• 🔴 <b>+</b> &lt;b&gt;–&amp;"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			if got := Row(testCase.seg); got != testCase.want {
				t.Fatalf("Row = %q, want %q", got, testCase.want)
			}
		})
	}
}

func TestDayHeaderRendersQueueDayAndLabel(t *testing.T) {
	if got, want := DayHeader("4.1", "сьогодні", "2026-12-05"), "Черга <b>4.1</b> розклад на сьогодні (2026-12-05)"; got != want {
		t.Fatalf("DayHeader = %q, want %q", got, want)
	}
	if got, want := DayHeader("", "завтра", "2026-12-06"), "Розклад на завтра (2026-12-06)"; got != want {
		t.Fatalf("DayHeader without queue = %q, want %q", got, want)
	}
	if got := DayHeader("", "", ""); got != "" {
		t.Fatalf("empty DayHeader = %q, want empty", got)
	}
}

func TestListedRowLabelsOnlyPossible(t *testing.T) {
	possible := Segment{Kind: status.DaySegmentOutage, StartLocal: "10:00", EndLocal: "12:00", Certainty: model.CertaintyPossible}
	definite := Segment{Kind: status.DaySegmentOutage, StartLocal: "10:00", EndLocal: "12:00", Certainty: model.CertaintyDefinite}
	if got, want := ListedRow(possible, true), "• 10:00–12:00 (можливе)"; got != want {
		t.Fatalf("ListedRow possible = %q, want %q", got, want)
	}
	if got, want := ListedRow(definite, true), "• 10:00–12:00"; got != want {
		t.Fatalf("ListedRow definite = %q, want %q", got, want)
	}
	if got, want := ListedRow(possible, false), "• 10:00–12:00"; got != want {
		t.Fatalf("ListedRow unlabelled = %q, want %q", got, want)
	}
}

// TestRenderDayScreenshotFixtureMessage pins the exact /day body the
// 2026-12-05 screenshot shows for queue 4.1, rendered through the shared
// package with the command header and publication footer as envelope inputs.
func TestRenderDayScreenshotFixtureMessage(t *testing.T) {
	timeline := RenderDay(screenshotDay4_1(), kyiv(t))
	// The day commands repeat the dated header with a trailing colon on every
	// timeline message; single-sentence states keep the bare heading.
	timeline.Header = DayHeader("4.1", "сьогодні", "2026-12-05") + ":"
	timeline.Footer = "\n\nОновлено: 19:51"
	want := "Черга <b>4.1</b> розклад на сьогодні (2026-12-05):\n" +
		"• 🟡 − 13:00–13:30\n" +
		"• 🔴 − 13:30–16:00\n" +
		"• 🟡 − 16:00–16:30\n" +
		"• 🟢 • <b>16:30–00:00</b>" +
		"\n\nОновлено: 19:51"
	if got := timeline.Message(); got != want {
		t.Fatalf("Message:\n%s\nwant:\n%s", got, want)
	}
	if len(timeline.Rows) != 4 {
		t.Fatalf("rows = %d, want 4", len(timeline.Rows))
	}
}

func TestSplitTimelineSinglePartHasNoMarker(t *testing.T) {
	timeline := Timeline{
		Headline: "<b>Заголовок</b>",
		Context:  []string{"Дніпро · Черга <b>4.1</b>"},
		Header:   "05.12.2026 · розклад:",
		Rows:     []string{"• 🔴 <b>+</b> 13:00–13:30", "• 🟢 <b>+</b> 13:30–14:00"},
		Footer:   "\n\nОновлено: 19:51",
	}
	parts, err := timeline.SplitTimeline(4096, "")
	if err != nil {
		t.Fatalf("SplitTimeline: %v", err)
	}
	if len(parts) != 1 {
		t.Fatalf("parts = %d, want 1", len(parts))
	}
	if parts[0] != timeline.Message() {
		t.Fatalf("single part %q, want %q", parts[0], timeline.Message())
	}
	if strings.Contains(parts[0], "(1/1)") {
		t.Fatalf("single part carries a marker: %q", parts[0])
	}
}

func TestSplitTimelineLabelPrefixesEveryPartAndIsReserved(t *testing.T) {
	rows := make([]string, 0, 12)
	for i := range 12 {
		rows = append(rows, fmt.Sprintf("• 🔴 <b>+</b> %02d:00–%02d:30", i+8, i+8))
	}
	timeline := Timeline{Header: "05.12.2026 · розклад:", Rows: rows, Footer: "\n\nОновлено: 19:51"}
	label := "🧪 ТЕСТОВЕ ПОВІДОМЛЕННЯ (не сповіщення)"

	plain, err := timeline.SplitTimeline(120, "")
	if err != nil {
		t.Fatalf("SplitTimeline: %v", err)
	}
	labelled, err := timeline.SplitTimeline(120, label)
	if err != nil {
		t.Fatalf("SplitTimeline labelled: %v", err)
	}
	if len(labelled) <= len(plain) {
		t.Fatalf("label did not reserve bound: %d parts, plain %d", len(labelled), len(plain))
	}
	for i, part := range labelled {
		if !strings.HasPrefix(part, label+"\n") {
			t.Fatalf("part %d misses the label prefix: %q", i, part)
		}
		if units(part) > 120 {
			t.Fatalf("part %d exceeds the bound: %d units", i, units(part))
		}
	}
}

func TestSplitTimelineMultipartKeepsEveryRowOnceInOrder(t *testing.T) {
	rows := make([]string, 0, 40)
	for i := range 40 {
		rows = append(rows, fmt.Sprintf("• 🔴 <b>+</b> %02d:00–%02d:30", i+8, i+8))
	}
	timeline := Timeline{Header: "05.12.2026 · розклад:", Rows: rows, Footer: "\n\nОновлено: 19:51"}
	parts, err := timeline.SplitTimeline(60, "")
	if err != nil {
		t.Fatalf("SplitTimeline: %v", err)
	}
	if len(parts) < 2 {
		t.Fatalf("parts = %d, want a multipart sequence", len(parts))
	}
	next := 0
	for i, part := range parts {
		if units(part) > 60 {
			t.Fatalf("part %d exceeds the bound: %d units", i, units(part))
		}
		if !strings.HasPrefix(part, timeline.Header+"\n") {
			t.Fatalf("part %d misses the repeated header: %q", i, part)
		}
		marker := partMarker(i+1, len(parts))
		if !strings.HasSuffix(strings.Split(part, "\n\n")[0], marker) {
			t.Fatalf("part %d misses marker %q: %q", i, marker, part)
		}
		if strings.Contains(part, "Оновлено:") != (i == len(parts)-1) {
			t.Fatalf("footer on wrong part %d: %q", i, part)
		}
		for _, line := range strings.Split(part, "\n") {
			if next < len(rows) && line == rows[next] {
				next++
			}
		}
	}
	if next != len(rows) {
		t.Fatalf("recovered %d of %d rows in order", next, len(rows))
	}
}

// TestSplitTimelineMarkerWidthStaysStableAcrossDigitBoundary forces a part
// count that crosses the 9 -> 10 digit boundary: with a one-digit reservation
// two rows would share a part, but the real two-digit markers push those
// parts over the bound, so the split must settle on one row per part and stay
// stable when re-split.
func TestSplitTimelineMarkerWidthStaysStableAcrossDigitBoundary(t *testing.T) {
	row := "• 🟡 <b>+</b> 08:00–09:00"
	head := "<b>H</b>"
	rows := make([]string, 0, 20)
	for range 20 {
		rows = append(rows, row)
	}
	timeline := Timeline{Headline: head, Rows: rows}
	bound := units(head) + 2*units(row) + 8 // fits two rows only under a one-digit marker

	parts, err := timeline.SplitTimeline(bound, "")
	if err != nil {
		t.Fatalf("SplitTimeline: %v", err)
	}
	if len(parts) != 20 {
		t.Fatalf("parts = %d, want 20 after the digit boundary", len(parts))
	}
	if parts[0] != head+"\n"+row+"\n(1/20)" || !strings.HasSuffix(parts[19], row+"\n(20/20)") {
		t.Fatalf("boundary markers are not the settled two-digit markers: first=%q last=%q", parts[0], parts[19])
	}
	for i, part := range parts {
		if units(part) > bound {
			t.Fatalf("part %d exceeds the bound: %d units", i, units(part))
		}
		marker := partMarker(i+1, len(parts))
		if !strings.HasSuffix(part, "\n"+marker) {
			t.Fatalf("part %d misses its marker %q: %q", i, marker, part)
		}
		if strings.Contains(part, "(1/10)") || strings.Contains(part, "(10/10)") {
			t.Fatalf("part %d kept a one-digit marker: %q", i, part)
		}
	}
}

func TestSplitTimelineFailsClosedOnSingleRow(t *testing.T) {
	timeline := Timeline{Header: "05.12.2026 · розклад:", Rows: []string{"• 🔴 <b>+</b> " + strings.Repeat("8", 5000)}}
	parts, err := timeline.SplitTimeline(4096, "")
	if !errors.Is(err, ErrTooLong) {
		t.Fatalf("err = %v, want ErrTooLong", err)
	}
	if parts != nil {
		t.Fatalf("parts = %v, want none", parts)
	}
}

func TestSplitTimelineFailsClosedOnFrame(t *testing.T) {
	timeline := Timeline{Headline: "<b>" + strings.Repeat("з", 5000) + "</b>", Rows: []string{"• 🔴 <b>+</b> 08:00–09:00"}}
	if _, err := timeline.SplitTimeline(4096, ""); !errors.Is(err, ErrTooLong) {
		t.Fatalf("err = %v, want ErrTooLong", err)
	}
}

func TestSplitTimelineEmptyRowsKeepSinglePart(t *testing.T) {
	timeline := Timeline{Header: "05.12.2026 · розклад:", Footer: "\n\nОновлено: 19:51"}
	parts, err := timeline.SplitTimeline(4096, "")
	if err != nil {
		t.Fatalf("SplitTimeline: %v", err)
	}
	if len(parts) != 1 || parts[0] != "05.12.2026 · розклад:\n\nОновлено: 19:51" {
		t.Fatalf("parts = %q", parts)
	}
}
