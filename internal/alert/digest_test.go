package alert

import (
	"errors"
	"regexp"
	"strings"
	"testing"
	"time"
	"unicode/utf16"

	"energy-mk/internal/schedule/model"
)

func digestSnapshot(t *testing.T, label string, state model.PublicationState, intervals ...model.Interval) model.Snapshot {
	t.Helper()
	return model.Snapshot{
		ID:        "snapshot-" + label,
		Queue:     "1.1",
		DateLabel: label,
		State:     state,
		Intervals: intervals,
	}
}

func digestUnits(text string) int {
	return len(utf16.Encode([]rune(text)))
}

// digestText renders the digest and joins its parts, so row-level assertions
// read against the full timeline the parts carry.
func digestText(t *testing.T, profile Profile, today model.Snapshot, previous *model.Snapshot, now time.Time) string {
	t.Helper()
	parts, err := RenderDigest(profile, today, previous, now)
	if err != nil {
		t.Fatalf("render digest: %v", err)
	}
	return strings.Join(parts, "\n")
}

// digestHourWindows builds count contiguous one-hour windows covering the
// label's whole Kyiv day, so the resolved day has no gaps at all.
func digestHourWindows(t *testing.T, location *time.Location, label string, count int) []model.Interval {
	t.Helper()
	intervals := make([]model.Interval, 0, count)
	midnight := time.Date(2026, 11, 17, 0, 0, 0, 0, location)
	if label != "2026-11-17" {
		day, err := time.ParseInLocation("2006-01-02", label, location)
		if err != nil {
			t.Fatalf("parse label: %v", err)
		}
		midnight = time.Date(day.Year(), day.Month(), day.Day(), 0, 0, 0, 0, location)
	}
	for i := range count {
		start := midnight.Add(time.Duration(i) * time.Hour)
		intervals = append(intervals, model.Interval{
			ID:        "iv-" + label + "-" + start.Format("15"),
			DateLabel: label,
			Start:     start,
			End:       start.Add(time.Hour),
			Certainty: model.CertaintyDefinite,
		})
	}
	return intervals
}

func TestRenderDigestCopyAndRemainingRows(t *testing.T) {
	profile := renderTestProfile()
	location, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		t.Fatalf("load Kyiv: %v", err)
	}
	now := time.Date(2026, 11, 17, 14, 30, 0, 0, location)
	snapshot := digestSnapshot(t, "2026-11-17", model.StateScheduled,
		renderTestInterval(t, location, "2026-11-17", "16:00", "17:00", model.CertaintyDefinite),
		renderTestInterval(t, location, "2026-11-17", "10:00", "11:00", model.CertaintyDefinite),
		renderTestInterval(t, location, "2026-11-17", "14:00", "15:00", model.CertaintyPossible),
	)

	parts, err := RenderDigest(profile, snapshot, nil, now)
	if err != nil {
		t.Fatalf("render digest: %v", err)
	}
	if len(parts) != 1 {
		t.Fatalf("digest parts = %d, want one part for a fitting timeline", len(parts))
	}
	want := "<b>🔄 Оновлено графік відключень</b>\n" +
		"Миколаївщина · Черга <b>1.1</b>\n" +
		"17.11.2026\n" +
		"• 🟡 • <b>14:00–15:00</b>\n" +
		"• 🟢 <b>+</b> 15:00–16:00\n" +
		"• 🔴 <b>+</b> 16:00–17:00\n" +
		"• 🟢 <b>+</b> 17:00–00:00"
	if parts[0] != want {
		t.Fatalf("digest = %q, want %q", parts[0], want)
	}
	for _, forbidden := range []string{"→", "10:00", "скасовано", "та ще"} {
		if strings.Contains(parts[0], forbidden) {
			t.Errorf("digest carries %q: %q", forbidden, parts[0])
		}
	}
}

func TestRenderDigestEmptyStatesDiffer(t *testing.T) {
	profile := renderTestProfile()
	location, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		t.Fatalf("load Kyiv: %v", err)
	}
	now := time.Date(2026, 11, 17, 13, 0, 0, 0, location)

	cases := []struct {
		name     string
		snapshot model.Snapshot
		want     string
	}{
		{
			name:     "explicit no outages publication",
			snapshot: digestSnapshot(t, "2026-11-17", model.StateNoScheduledOutages),
			want:     "17.11.2026 · <b>відключень не заплановано</b>",
		},
		{
			name: "scheduled day prefers the current green coverage row",
			snapshot: digestSnapshot(t, "2026-11-17", model.StateScheduled,
				renderTestInterval(t, location, "2026-11-17", "08:00", "09:00", model.CertaintyDefinite)),
			want: "• 🟢 • <b>09:00–00:00</b>",
		},
		{
			name:     "scheduled day with every interval removed",
			snapshot: digestSnapshot(t, "2026-11-17", model.StateScheduled),
			want:     "17.11.2026 · <b>відключень, що лишилися, немає</b>",
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			text := digestText(t, profile, testCase.snapshot, nil, now)
			if !strings.Contains(text, testCase.want) {
				t.Fatalf("digest = %q, want line %q", text, testCase.want)
			}
		})
	}
}

func TestRenderDigestRefusesUnusableSnapshot(t *testing.T) {
	profile := renderTestProfile()
	now := time.Date(2026, 11, 17, 13, 0, 0, 0, time.UTC)
	location, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		t.Fatalf("load Kyiv: %v", err)
	}
	cases := []struct {
		name     string
		snapshot model.Snapshot
	}{
		{name: "stale", snapshot: func() model.Snapshot {
			snapshot := digestSnapshot(t, "2026-11-17", model.StateScheduled,
				renderTestInterval(t, location, "2026-11-17", "16:00", "17:00", model.CertaintyDefinite))
			snapshot.Stale = true
			return snapshot
		}()},
		{name: "unpublished", snapshot: digestSnapshot(t, "2026-11-17", model.StateUnpublished)},
		{name: "unknown", snapshot: digestSnapshot(t, "2026-11-17", model.StateUnknown)},
		{name: "missing date", snapshot: model.Snapshot{State: model.StateScheduled}},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			parts, err := RenderDigest(profile, testCase.snapshot, nil, now)
			if !errors.Is(err, ErrDigestUnusable) || parts != nil {
				t.Fatalf("render digest = %v, %v; want ErrDigestUnusable and no parts", parts, err)
			}
		})
	}
}

func TestRenderDigestMultipartKeepsEveryRow(t *testing.T) {
	location, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		t.Fatalf("load Kyiv: %v", err)
	}
	profile := renderTestProfile()
	profile.RegionLabel = strings.Repeat("а", 3800)
	now := time.Date(2026, 11, 17, 0, 0, 0, 0, location)
	const total = 24
	snapshot := digestSnapshot(t, "2026-11-17", model.StateScheduled, digestHourWindows(t, location, "2026-11-17", total)...)
	snapshot.Provenance = model.Provenance{
		FetchedAt:      time.Date(2026, 11, 17, 9, 45, 0, 0, time.UTC),
		PublishedAt:    time.Date(2026, 11, 17, 9, 30, 0, 0, time.UTC),
		HasPublishedAt: true,
	}

	parts, err := RenderDigest(profile, snapshot, nil, now)
	if err != nil {
		t.Fatalf("render digest: %v", err)
	}
	if len(parts) < 2 {
		t.Fatalf("digest parts = %d, want an ordered multipart sequence", len(parts))
	}
	footer := "\n\nОновлено: 11:30"
	markerPattern := regexp.MustCompile(`^\((\d+)/(\d+)\)$`)
	windowPattern := regexp.MustCompile(`(\d{2}:\d{2})–(\d{2}:\d{2})(?:</b>)?$`)
	seen := make(map[string]int, total)
	lastRangeIndex := -1
	for i, part := range parts {
		if digestUnits(part) > maxDigestUTF16 {
			t.Errorf("part %d is %d units, want at most %d", i+1, digestUnits(part), maxDigestUTF16)
		}
		if strings.Contains(part, "…") || strings.Contains(part, "та ще") {
			t.Errorf("part %d carries an omission or compact shape: %q", i+1, part)
		}
		lines := strings.Split(part, "\n")
		markerIndex := -1
		for j, line := range lines {
			if markerPattern.MatchString(line) {
				if markerIndex >= 0 {
					t.Fatalf("part %d carries two (k/N) markers", i+1)
				}
				markerIndex = j
			}
		}
		if markerIndex < 0 {
			t.Fatalf("part %d lacks a (k/N) marker; last line %q", i+1, lines[len(lines)-1])
		}
		groups := markerPattern.FindStringSubmatch(lines[markerIndex])
		if groups[1] != itoa(i+1) || groups[2] != itoa(len(parts)) {
			t.Errorf("part %d marker = %q, want (%d/%d)", i+1, lines[markerIndex], i+1, len(parts))
		}
		if i == len(parts)-1 {
			if !strings.HasSuffix(part, footer) {
				t.Errorf("final part lacks the publication footer:\n%s", part)
			}
		} else if strings.Contains(part, "Оновлено:") {
			t.Errorf("non-final part %d carries a footer:\n%s", i+1, part)
		}
		if !strings.HasPrefix(part, "<b>🔄 Оновлено графік відключень</b>\n"+profile.RegionLabel+" · Черга <b>1.1</b>\n17.11.2026\n") {
			t.Errorf("part %d lacks the repeated frame:\n%s", i+1, part)
		}
		for _, line := range lines {
			if !strings.HasPrefix(line, "• ") {
				continue
			}
			groups := windowPattern.FindStringSubmatch(line)
			if groups == nil {
				t.Fatalf("row %q lacks a range", line)
			}
			window := groups[1] + "–" + groups[2]
			seen[window]++
			order := windowOrder(window)
			if order <= lastRangeIndex {
				t.Errorf("row %q is out of chronological order (previous order %d)", window, lastRangeIndex)
			}
			lastRangeIndex = order
		}
	}
	if len(seen) != total {
		t.Fatalf("digest carries %d distinct rows, want %d: %v", len(seen), total, seen)
	}
	for window, count := range seen {
		if count != 1 {
			t.Errorf("row %q appears %d times, want exactly once", window, count)
		}
	}
}

func itoa(value int) string {
	digits := ""
	if value == 0 {
		return "0"
	}
	for value > 0 {
		digits = string(rune('0'+value%10)) + digits
		value /= 10
	}
	return digits
}

// windowOrder maps HH:MM–HH:MM onto its end-time HHMM order for chronological
// assertions; a 00:00 end sorts last as the day boundary.
func windowOrder(window string) int {
	dash := strings.Index(window, "–")
	if dash < 0 {
		return -1
	}
	var end int
	if ok, err := sscanf(window[dash+len("–"):], &end); !ok || err != nil {
		return -1
	}
	if end == 0 {
		return 24 * 100
	}
	return end
}

func sscanf(text string, out *int) (bool, error) {
	value := 0
	for _, r := range text {
		if r == ':' {
			continue
		}
		if r < '0' || r > '9' {
			return false, errors.New("not a digit")
		}
		value = value*10 + int(r-'0')
	}
	*out = value
	return true, nil
}

func TestRenderDigestErrorsWhenHeaderAloneExceedsBound(t *testing.T) {
	location, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		t.Fatalf("load Kyiv: %v", err)
	}
	profile := renderTestProfile()
	profile.RegionLabel = strings.Repeat("а", 5000)
	now := time.Date(2026, 11, 17, 13, 0, 0, 0, location)
	parts, err := RenderDigest(profile, digestSnapshot(t, "2026-11-17", model.StateScheduled, digestHourWindows(t, location, "2026-11-17", 3)...), nil, now)
	if !errors.Is(err, ErrDigestTooLong) || parts != nil {
		t.Fatalf("render digest = %v, %v; want ErrDigestTooLong and no parts", parts, err)
	}
}

func TestRenderDigestCrossingRowFromPreviousDay(t *testing.T) {
	profile := renderTestProfile()
	location, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		t.Fatalf("load Kyiv: %v", err)
	}
	now := time.Date(2026, 11, 17, 0, 30, 0, 0, location)

	today := digestSnapshot(t, "2026-11-17", model.StateScheduled,
		renderTestInterval(t, location, "2026-11-17", "14:00", "15:00", model.CertaintyDefinite))
	today.Provenance = model.Provenance{
		FetchedAt:      time.Date(2026, 11, 17, 9, 45, 0, 0, time.UTC),
		PublishedAt:    time.Date(2026, 11, 17, 9, 30, 0, 0, time.UTC),
		HasPublishedAt: true,
	}
	crossing := model.Interval{
		ID:        "iv-cross",
		DateLabel: "2026-11-16",
		Start:     time.Date(2026, 11, 16, 23, 0, 0, 0, location),
		End:       time.Date(2026, 11, 17, 1, 0, 0, 0, location),
		Certainty: model.CertaintyDefinite,
	}
	previous := digestSnapshot(t, "2026-11-16", model.StateScheduled, crossing)
	previous.Provenance = model.Provenance{
		FetchedAt:      time.Date(2026, 11, 16, 9, 45, 0, 0, time.UTC),
		PublishedAt:    time.Date(2026, 11, 16, 8, 0, 0, 0, time.UTC),
		HasPublishedAt: true,
	}

	text := digestText(t, profile, today, &previous, now)
	want := "<b>🔄 Оновлено графік відключень</b>\n" +
		"Миколаївщина · Черга <b>1.1</b>\n" +
		"17.11.2026\n" +
		"• 🔴 • <b>23:00–01:00</b>\n" +
		"• 🟢 <b>+</b> 01:00–14:00\n" +
		"• 🔴 <b>+</b> 14:00–15:00\n" +
		"• 🟢 <b>+</b> 15:00–00:00"
	if !strings.HasSuffix(text, want+"\n\nОновлено: 11:30") {
		t.Fatalf("digest = %q, want rows and footer ending with\n%s", text, want)
	}
	if strings.Count(text, "23:00–01:00") != 1 {
		t.Errorf("crossing row is not shown exactly once, whole:\n%s", text)
	}
	if !strings.HasSuffix(text, "\n\nОновлено: 11:30") || strings.Contains(text, "Оновлено: 10:00") {
		t.Errorf("footer must be today's publication time only:\n%s", text)
	}

	// A missing previous day adds no invented crossing row and no leading
	// green gap; today's own rows still render.
	without := digestText(t, profile, today, nil, now)
	if strings.Contains(without, "23:00–01:00") || strings.Contains(without, "01:00–14:00") {
		t.Errorf("missing previous day invented a crossing row or leading gap:\n%s", without)
	}
	if !strings.Contains(without, "• 🔴 <b>+</b> 14:00–15:00") || !strings.Contains(without, "• 🟢 <b>+</b> 15:00–00:00") {
		t.Errorf("today's own rows vanished without a previous day:\n%s", without)
	}

	// A stale previous day is not trustworthy either.
	stale := previous
	stale.Stale = true
	untrusted := digestText(t, profile, today, &stale, now)
	if strings.Contains(untrusted, "23:00–01:00") {
		t.Errorf("stale previous day contributed a crossing row:\n%s", untrusted)
	}
}

func TestRenderDigestIsDeterministic(t *testing.T) {
	location, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		t.Fatalf("load Kyiv: %v", err)
	}
	profile := renderTestProfile()
	profile.RegionLabel = strings.Repeat("а", 3800)
	now := time.Date(2026, 11, 17, 0, 0, 0, 0, location)
	snapshot := digestSnapshot(t, "2026-11-17", model.StateScheduled, digestHourWindows(t, location, "2026-11-17", 24)...)
	first, err := RenderDigest(profile, snapshot, nil, now)
	if err != nil {
		t.Fatalf("render digest: %v", err)
	}
	for range 5 {
		again, err := RenderDigest(profile, snapshot, nil, now)
		if err != nil {
			t.Fatalf("render digest again: %v", err)
		}
		if strings.Join(again, "\x00") != strings.Join(first, "\x00") {
			t.Fatalf("render differs:\n%q\n%q", again, first)
		}
	}
}
