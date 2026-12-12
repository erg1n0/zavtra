package telegram

import (
	"strings"
	"testing"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/schedule/status"
)

// goldenFetchedAt is 2026-12-05 19:51 Europe/Kyiv, the publication time the
// screenshot footers show (Kyiv is UTC+2 in December).
var goldenFetchedAt = time.Date(2026, 12, 5, 17, 51, 0, 0, time.UTC)

// goldenSegment builds one day segment for the golden fixtures.
func goldenSegment(kind DaySegmentKind, start, end string, certainty model.Certainty, position IntervalPosition) DaySegment {
	return DaySegment{Kind: kind, StartLocal: start, EndLocal: end, Certainty: certainty, Position: position}
}

// goldenSingle asserts the reply stays one message and returns it.
func goldenSingle(t *testing.T, parts []string) string {
	t.Helper()
	if len(parts) != 1 {
		t.Fatalf("parts = %d, want 1: %q", len(parts), parts)
	}
	return parts[0]
}

// TestDayScreenshotGolden20261205 pins the /day body of the 2026-12-05 19:55
// screenshot for queue 4.1: the dated header, three past outage rows and the
// current green gap marked and bolded, no leading green row, and the
// publication footer.
func TestDayScreenshotGolden20261205(t *testing.T) {
	view := DayView{
		Queue:     "4.1",
		Label:     "2026-12-05",
		State:     model.StateScheduled,
		FetchedAt: goldenFetchedAt,
		Segments: []DaySegment{
			goldenSegment(DaySegmentOutage, "13:00", "13:30", model.CertaintyPossible, PositionPast),
			goldenSegment(DaySegmentOutage, "13:30", "16:00", model.CertaintyDefinite, PositionPast),
			goldenSegment(DaySegmentOutage, "16:00", "16:30", model.CertaintyPossible, PositionPast),
			goldenSegment(DaySegmentPowerGap, "16:30", "00:00", model.CertaintyDefinite, PositionCurrent),
		},
	}
	got := goldenSingle(t, todayMessages(view))
	want := "Черга <b>4.1</b> розклад на сьогодні (2026-12-05):\n" +
		"• 🟡 − 13:00–13:30\n" +
		"• 🔴 − 13:30–16:00\n" +
		"• 🟡 − 16:00–16:30\n" +
		"• 🟢 • <b>16:30–00:00</b>" +
		"\n\nОновлено: 19:51"
	if got != want {
		t.Fatalf("/day 4.1:\n%s\nwant:\n%s", got, want)
	}
	assertValidBotHTML(t, "day-screenshot-4-1", got)
}

// TestDayScreenshotGolden20261205Queue6_1 pins the /day body of the same
// screenshot for queue 6.1: a past definite row, a past green gap marked −,
// the current definite row marked • and bolded, and the trailing green gap
// marked +.
func TestDayScreenshotGolden20261205Queue6_1(t *testing.T) {
	view := DayView{
		Queue:     "6.1",
		Label:     "2026-12-05",
		State:     model.StateScheduled,
		FetchedAt: goldenFetchedAt,
		Segments: []DaySegment{
			goldenSegment(DaySegmentOutage, "10:00", "16:30", model.CertaintyDefinite, PositionPast),
			goldenSegment(DaySegmentPowerGap, "16:30", "19:00", model.CertaintyDefinite, PositionPast),
			goldenSegment(DaySegmentOutage, "19:00", "22:30", model.CertaintyDefinite, PositionCurrent),
			goldenSegment(DaySegmentPowerGap, "22:30", "00:00", model.CertaintyDefinite, PositionUpcoming),
		},
	}
	got := goldenSingle(t, todayMessages(view))
	want := "Черга <b>6.1</b> розклад на сьогодні (2026-12-05):\n" +
		"• 🔴 − 10:00–16:30\n" +
		"• 🟢 − 16:30–19:00\n" +
		"• 🔴 • <b>19:00–22:30</b>\n" +
		"• 🟢 <b>+</b> 22:30–00:00" +
		"\n\nОновлено: 19:51"
	if got != want {
		t.Fatalf("/day 6.1:\n%s\nwant:\n%s", got, want)
	}
	assertValidBotHTML(t, "day-screenshot-6-1", got)
}

// TestTomorrowFixture20261206 pins the /tomorrow body for queue 4.1 on
// 2026-12-06: the dated tomorrow header, coloured upcoming rows with possible
// windows yellow, and the fetch-time footer wording.
func TestTomorrowFixture20261206(t *testing.T) {
	view := DayView{
		Queue:     "4.1",
		Label:     "2026-12-06",
		State:     model.StateScheduled,
		FetchedAt: goldenFetchedAt,
		Segments: []DaySegment{
			goldenSegment(DaySegmentOutage, "17:00", "17:30", model.CertaintyPossible, PositionUpcoming),
			goldenSegment(DaySegmentOutage, "17:30", "20:00", model.CertaintyDefinite, PositionUpcoming),
			goldenSegment(DaySegmentOutage, "20:00", "20:30", model.CertaintyPossible, PositionUpcoming),
		},
	}
	got := goldenSingle(t, tomorrowMessages(view))
	want := "Черга <b>4.1</b> розклад на завтра (2026-12-06):\n" +
		"• 🟡 <b>+</b> 17:00–17:30\n" +
		"• 🔴 <b>+</b> 17:30–20:00\n" +
		"• 🟡 <b>+</b> 20:00–20:30" +
		"\n\nОновлено: 19:51"
	if got != want {
		t.Fatalf("/tomorrow 4.1:\n%s\nwant:\n%s", got, want)
	}
	assertValidBotHTML(t, "tomorrow-fixture", got)
}

// TestDayLeadingGreenRendersOnlyWithTrustworthyPreviousDay pins the renderer
// half of the leading-window rule: when the shared resolver trusts the
// previous Kyiv day it emits the leading green window and the renderer shows
// it whole; with an untrusted previous day the resolver omits it, which
// TestDayUntrustedPreviousTimelineRendersTrailingGreenOnly pins.
func TestDayLeadingGreenRendersOnlyWithTrustworthyPreviousDay(t *testing.T) {
	view := untrustedPreviousView("4.1", "2026-12-05")
	view.Segments = append(
		[]DaySegment{goldenSegment(DaySegmentPowerGap, "00:00", "13:00", model.CertaintyDefinite, PositionPast)},
		view.Segments...)
	got := goldenSingle(t, todayMessages(view))
	if !strings.Contains(got, "• 🟢 − 00:00–13:00\n") {
		t.Fatalf("leading green row missing:\n%s", got)
	}
	assertValidBotHTML(t, "day-leading-green", got)
}

// TestTomorrowEmptyStatesStayDistinct pins that a published-empty tomorrow is
// an explicit no-outages sentence while an unpublished tomorrow never claims
// one, so neither state can read as an all-clear produced from missing data.
func TestTomorrowEmptyStatesStayDistinct(t *testing.T) {
	empty := goldenSingle(t, tomorrowMessages(DayView{Queue: "4.1", Label: "2026-12-06", State: model.StateNoScheduledOutages, FetchedAt: goldenFetchedAt}))
	unpublished := goldenSingle(t, tomorrowMessages(DayView{Queue: "4.1", Label: "2026-12-06", State: model.StateUnpublished}))
	if !strings.Contains(empty, "відключень не заплановано") {
		t.Fatalf("published-empty tomorrow = %q", empty)
	}
	if strings.Contains(unpublished, "не заплановано") || strings.ContainsAny(unpublished, "🔴🟡🟢") {
		t.Fatalf("unpublished tomorrow = %q", unpublished)
	}
	assertValidBotHTML(t, "tomorrow-empty", empty)
}

// statusSegments maps the golden telegram segments onto the status view the
// publication renderer consumes, so both renderers receive the same snapshot.
func statusSegments(segments []DaySegment) []status.DaySegment {
	out := make([]status.DaySegment, 0, len(segments))
	for _, seg := range segments {
		kind := status.DaySegmentOutage
		if seg.Kind == DaySegmentPowerGap {
			kind = status.DaySegmentPowerGap
		}
		out = append(out, status.DaySegment{
			Kind: kind, StartLocal: seg.StartLocal, EndLocal: seg.EndLocal,
			Certainty: seg.Certainty, Position: status.Position(seg.Position),
		})
	}
	return out
}

// dayRows extracts the ordered coloured whole-row bullets of one message.
func dayRows(text string) []string {
	var rows []string
	for _, line := range strings.Split(text, "\n") {
		if strings.HasPrefix(line, "• ") {
			rows = append(rows, line)
		}
	}
	return rows
}

// TestTomorrowPublicationParitySameScreenshotSnapshot pins task 5.2's parity:
// the 2026-12-06 queue 4.1 snapshot renders the same full coloured rows,
// markers, and gaps through the publication alert and through /tomorrow,
// while the alert footer is the snapshot's publication time and the /tomorrow
// footer stays the fetch time, so the two clocks stay distinct.
func TestTomorrowPublicationParitySameScreenshotSnapshot(t *testing.T) {
	segments := []DaySegment{
		goldenSegment(DaySegmentOutage, "17:00", "17:30", model.CertaintyPossible, PositionUpcoming),
		goldenSegment(DaySegmentOutage, "17:30", "20:00", model.CertaintyDefinite, PositionUpcoming),
		goldenSegment(DaySegmentOutage, "20:00", "20:30", model.CertaintyPossible, PositionUpcoming),
		goldenSegment(DaySegmentPowerGap, "20:30", "00:00", model.CertaintyDefinite, PositionUpcoming),
	}
	view := DayView{Queue: "4.1", Label: "2026-12-06", State: model.StateScheduled, FetchedAt: goldenFetchedAt, Segments: segments}
	tomorrow := goldenSingle(t, tomorrowMessages(view))

	kyiv, err := time.LoadLocation(KyivZone)
	if err != nil {
		t.Fatalf("load Kyiv: %v", err)
	}
	// Published 19:45 Kyiv, fetched 19:51 Kyiv: distinct clocks on one snapshot.
	publishedAt := time.Date(2026, 12, 5, 17, 45, 0, 0, time.UTC)
	statusView := status.DayView{
		Queue: "4.1", Label: "2026-12-06", State: model.StateScheduled,
		Snapshot: model.SnapshotRef{DateLabel: "2026-12-06", Provenance: model.Provenance{PublishedAt: publishedAt, HasPublishedAt: true}},
		Segments: statusSegments(segments),
	}
	profile := alert.Profile{RegionLabel: "Миколаївщина", Queue: model.QueueKey("4.1")}
	publication := goldenSingle(t, mustRenderPublication(t, profile, statusView, kyiv))

	gotRows := dayRows(tomorrow)
	wantRows := dayRows(publication)
	if len(gotRows) == 0 || len(gotRows) != len(wantRows) {
		t.Fatalf("row parity: /tomorrow has %d rows, publication has %d:\n%s\n%s",
			len(gotRows), len(wantRows), tomorrow, publication)
	}
	for i := range wantRows {
		if gotRows[i] != wantRows[i] {
			t.Errorf("row %d parity: /tomorrow %q, publication %q", i, gotRows[i], wantRows[i])
		}
	}
	for _, window := range []string{"17:00–17:30", "17:30–20:00", "20:00–20:30", "20:30–00:00"} {
		if !strings.Contains(publication, window) {
			t.Errorf("publication lost the row %s:\n%s", window, publication)
		}
	}
	if !strings.HasSuffix(publication, "\n\nОновлено: 19:45") {
		t.Errorf("publication footer is not the publication time:\n%s", publication)
	}
	if !strings.HasSuffix(tomorrow, "\n\nОновлено: 19:51") {
		t.Errorf("/tomorrow footer is not the fetch time:\n%s", tomorrow)
	}
	if strings.Contains(publication, "19:51") || strings.Contains(tomorrow, "19:45") {
		t.Errorf("fetch and publication footers leaked into each other:\n%s\n%s", publication, tomorrow)
	}
	assertValidBotHTML(t, "tomorrow-publication-parity", publication)
}

// mustRenderPublication renders the publication alert once, failing the test
// on any render or bound error.
func mustRenderPublication(t *testing.T, profile alert.Profile, day status.DayView, kyiv *time.Location) []string {
	t.Helper()
	parts, err := alert.RenderTomorrowPublication(profile, day, kyiv)
	if err != nil {
		t.Fatalf("render publication: %v", err)
	}
	return parts
}
