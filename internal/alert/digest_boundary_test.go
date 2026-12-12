package alert

import (
	"errors"
	"regexp"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/schedule/model"
	"energy-mk/internal/schedule/presentation"
)

// Task 4.4: when the repeated frame needs a two-digit (k/N) marker, the split
// must be recomputed for that wider marker. The real 24-row digest cannot reach
// exactly ten parts (the greedy splitter's achievable counts skip 10/11), so
// the observable crossing is the first two-digit (k/N) digest the growing
// region label produces: every part still fits the bound, carries its own exact
// marker, and every whole row appears once and in order.
func TestRenderDigestMarkerWidthCrossesDigitBoundary(t *testing.T) {
	location, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		t.Fatalf("load Kyiv: %v", err)
	}
	now := time.Date(2026, 11, 17, 0, 0, 0, 0, location)
	windowPattern := regexp.MustCompile(`(\d{2}:\d{2})–(\d{2}:\d{2})`)
	snapshot := digestSnapshot(t, "2026-11-17", model.StateScheduled,
		digestHourWindows(t, location, "2026-11-17", 24)...)
	snapshot.Provenance = model.Provenance{
		FetchedAt:      time.Date(2026, 11, 17, 9, 45, 0, 0, time.UTC),
		PublishedAt:    time.Date(2026, 11, 17, 9, 30, 0, 0, time.UTC),
		HasPublishedAt: true,
	}
	marker := regexp.MustCompile(`^\((\d+)/(\d+)\)$`)

	var parts, before []string
	seenBefore := make(map[string]bool)
	for length := 3600; length < maxDigestUTF16; length++ {
		profile := renderTestProfile()
		profile.RegionLabel = strings.Repeat("а", length)
		got, err := RenderDigest(profile, snapshot, nil, now)
		if err != nil {
			continue
		}
		if len(got) >= 10 {
			parts = got
			break
		}
		before = got
	}
	if parts == nil {
		t.Fatal("test premise: no region-label length produced a two-digit (k/N) digest")
	}
	// The exact crossing is the boundary between the last one-digit marker
	// shape and the first two-digit one. The split is recomputed with the
	// wider marker reserved and no row is dropped on either side.
	if len(before) == 0 || len(before) > 9 {
		t.Fatalf("crossing premise: preceding digest has %d parts, want 1..9", len(before))
	}
	for index, part := range before {
		if want := "(" + itoa(index+1) + "/" + itoa(len(before)) + ")"; !strings.Contains(part, want) {
			t.Fatalf("preceding part %d lacks one-digit %q: %q", index+1, want, part)
		}
		for _, line := range strings.Split(part, "\n") {
			if strings.HasPrefix(line, "• ") {
				seenBefore[line] = true
			}
		}
	}
	if len(seenBefore) != 24 {
		t.Fatalf("preceding digest carries %d distinct rows, want 24", len(seenBefore))
	}

	seen := make(map[string]int)
	lastIndex := -1
	for index, part := range parts {
		if units := digestUnits(part); units > maxDigestUTF16 {
			t.Errorf("part %d = %d units, want at most %d: %q", index+1, units, maxDigestUTF16, part)
		}
		if strings.Contains(part, "…") || strings.Contains(part, "та ще") {
			t.Errorf("part %d carries an omission marker: %q", index+1, part)
		}
		found := ""
		for _, line := range strings.Split(part, "\n") {
			if marker.MatchString(line) {
				if found != "" {
					t.Fatalf("part %d carries two markers: %q", index+1, part)
				}
				found = line
			}
			if !strings.HasPrefix(line, "• ") {
				continue
			}
			window := windowPattern.FindString(line)
			if window == "" {
				t.Fatalf("row %q has no window", line)
			}
			seen[line]++
			order := windowOrder(window)
			if order <= lastIndex {
				t.Errorf("row %q is out of order", line)
			}
			lastIndex = order
		}
		if want := "(" + itoa(index+1) + "/" + itoa(len(parts)) + ")"; found != want {
			t.Errorf("part %d marker = %q, want %q", index+1, found, want)
		}
	}
	if len(seen) != 24 {
		t.Fatalf("digest carries %d distinct rows, want 24: %v", len(seen), seen)
	}
	for row, count := range seen {
		if count != 1 {
			t.Errorf("row %q appears %d times, want once", row, count)
		}
	}
}

// Task 4.2/4.4: a single whole row that cannot fit is a closed failure, not
// an omission marker or a shortened row. RenderDigest cannot produce such a
// row with its real fixed-shape rows, so the shared splitter's contract is
// pinned directly at its boundary.
func TestRenderDigestSingleUnfittableRowFailsClosed(t *testing.T) {
	timeline := presentation.Timeline{
		Headline: "headline",
		Rows:     []string{"• 🔴 • <b>" + strings.Repeat("я", maxDigestUTF16) + "</b>"},
	}
	parts, err := timeline.SplitTimeline(maxDigestUTF16, "")
	if !errors.Is(err, presentation.ErrTooLong) || parts != nil {
		t.Fatalf("unfittable row = %v, %v; want ErrTooLong and no parts", parts, err)
	}
}
