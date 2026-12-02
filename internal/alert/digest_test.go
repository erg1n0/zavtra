package alert

import (
	"errors"
	"strconv"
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

func TestRenderDigestCopyAndRemainingWindows(t *testing.T) {
	profile := renderTestProfile()
	location, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		t.Fatalf("load Kyiv: %v", err)
	}
	now := time.Date(2026, 11, 17, 13, 0, 0, 0, location)
	snapshot := digestSnapshot(t, "2026-11-17", model.StateScheduled,
		renderTestInterval(t, location, "2026-11-17", "16:00", "17:00", model.CertaintyDefinite),
		renderTestInterval(t, location, "2026-11-17", "10:00", "11:00", model.CertaintyDefinite),
		renderTestInterval(t, location, "2026-11-17", "14:00", "15:00", model.CertaintyPossible),
	)

	text, err := RenderDigest(profile, snapshot, now)
	if err != nil {
		t.Fatalf("render digest: %v", err)
	}
	want := "<b>🔄 Оновлено графік відключень</b>\n" +
		"Миколаївщина · Черга <b>1.1</b>\n" +
		"17.11.2026 · <b>можливе відключення 14:00–15:00, 16:00–17:00</b>"
	if text != want {
		t.Fatalf("digest = %q, want %q", text, want)
	}
	if strings.Count(text, "\n") != 2 {
		t.Errorf("digest is not three lines: %q", text)
	}
	for _, forbidden := range []string{"→", "10:00", "скасовано"} {
		if strings.Contains(text, forbidden) {
			t.Errorf("digest carries %q: %q", forbidden, text)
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
			name: "scheduled day with nothing remaining",
			snapshot: digestSnapshot(t, "2026-11-17", model.StateScheduled,
				renderTestInterval(t, location, "2026-11-17", "08:00", "09:00", model.CertaintyDefinite)),
			want: "17.11.2026 · <b>відключень, що лишилися, немає</b>",
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			text, err := RenderDigest(profile, testCase.snapshot, now)
			if err != nil {
				t.Fatalf("render digest: %v", err)
			}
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
			if _, err := RenderDigest(profile, testCase.snapshot, now); !errors.Is(err, ErrDigestUnusable) {
				t.Fatalf("render digest error = %v, want ErrDigestUnusable", err)
			}
		})
	}
}

func digestUnits(text string) int {
	return len(utf16.Encode([]rune(text)))
}

// digestWindowSnapshot builds a scheduled snapshot with count one-hour windows
// starting every two hours from the date's midnight.
func digestWindowSnapshot(t *testing.T, location *time.Location, count int) model.Snapshot {
	t.Helper()
	const label = "2026-11-17"
	intervals := make([]model.Interval, 0, count)
	for i := range count {
		start := time.Date(2026, 11, 17, 0, 0, 0, 0, location).Add(time.Duration(i) * 2 * time.Hour)
		intervals = append(intervals, model.Interval{
			ID:        "iv-" + time.Duration(i).String(),
			DateLabel: label,
			Start:     start,
			End:       start.Add(time.Hour),
			Certainty: model.CertaintyDefinite,
		})
	}
	return digestSnapshot(t, label, model.StateScheduled, intervals...)
}

func TestRenderDigestKeepsWholeWindowsUnderBound(t *testing.T) {
	location, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		t.Fatalf("load Kyiv: %v", err)
	}
	profile := renderTestProfile()
	profile.RegionLabel = strings.Repeat("а", 3800)
	now := time.Date(2026, 11, 17, 0, 0, 0, 0, location)

	text, err := RenderDigest(profile, digestWindowSnapshot(t, location, 4), now)
	if err != nil {
		t.Fatalf("render digest: %v", err)
	}
	if digestUnits(text) > 4096 {
		t.Fatalf("digest is %d units, want at most 4096", digestUnits(text))
	}
	if strings.Contains(text, "… та ще") {
		t.Fatalf("digest omitted windows under the bound: %q", text)
	}
	for i := range 4 {
		start := time.Date(2026, 11, 17, 0, 0, 0, 0, location).Add(time.Duration(i) * 2 * time.Hour)
		window := start.Format("15:04") + "–" + start.Add(time.Hour).Format("15:04")
		if !strings.Contains(text, window) {
			t.Errorf("digest lacks %q: %q", window, text)
		}
	}
}

func TestRenderDigestOmitsWholeWindowsOverBound(t *testing.T) {
	location, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		t.Fatalf("load Kyiv: %v", err)
	}
	profile := renderTestProfile()
	profile.RegionLabel = strings.Repeat("а", 3800)
	now := time.Date(2026, 11, 17, 0, 0, 0, 0, location)
	const total = 30
	snapshot := digestWindowSnapshot(t, location, total)

	text, err := RenderDigest(profile, snapshot, now)
	if err != nil {
		t.Fatalf("render digest: %v", err)
	}
	if digestUnits(text) > 4096 {
		t.Fatalf("digest is %d units, want at most 4096", digestUnits(text))
	}
	if !strings.Contains(text, "… та ще ") || !strings.HasSuffix(text, "відключень</b>") {
		t.Fatalf("digest lacks the omission suffix: %q", text)
	}

	admitted := strings.Count(text, "–")
	if admitted == 0 || admitted >= total {
		t.Fatalf("admitted windows = %d, want between 1 and %d: %q", admitted, total-1, text)
	}
	wantOmitted := total - admitted
	omission := "… та ще " + strconv.Itoa(wantOmitted) + " відключень"
	if !strings.Contains(text, omission) {
		t.Fatalf("omitted count is not %d: %q", wantOmitted, text)
	}
	// Whole windows only: every admitted window is a chronological prefix.
	prefix := "<b>🔄 Оновлено графік відключень</b>\n" +
		profile.RegionLabel + " · Черга <b>1.1</b>\n" +
		"17.11.2026 · <b>"
	if !strings.HasPrefix(text, prefix) {
		t.Fatalf("digest prefix = %q, want %q", text, prefix)
	}
	windowPart, rest, found := strings.Cut(strings.TrimPrefix(text, prefix), omission)
	if !found {
		t.Fatalf("digest lacks the omission segment: %q", text)
	}
	if !strings.HasSuffix(windowPart, ", ") {
		t.Fatalf("admitted windows do not precede the omission suffix: %q", text)
	}
	if rest != "</b>" {
		t.Fatalf("unexpected text after the omission suffix: %q", rest)
	}
	if !strings.Contains(windowPart, "00:00–01:00") {
		t.Fatalf("first chronological window was omitted: %q", text)
	}
}

func TestRenderDigestErrorsWhenHeaderAloneExceedsBound(t *testing.T) {
	location, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		t.Fatalf("load Kyiv: %v", err)
	}
	profile := renderTestProfile()
	profile.RegionLabel = strings.Repeat("а", 5000)
	now := time.Date(2026, 11, 17, 13, 0, 0, 0, location)
	if _, err := RenderDigest(profile, digestWindowSnapshot(t, location, 3), now); !errors.Is(err, ErrDigestTooLong) {
		t.Fatalf("render digest error = %v, want ErrDigestTooLong", err)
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
	snapshot := digestWindowSnapshot(t, location, 30)
	first, err := RenderDigest(profile, snapshot, now)
	if err != nil {
		t.Fatalf("render digest: %v", err)
	}
	for range 5 {
		again, err := RenderDigest(profile, snapshot, now)
		if err != nil {
			t.Fatalf("render digest again: %v", err)
		}
		if again != first {
			t.Fatalf("render differs:\n%q\n%q", again, first)
		}
	}
}
