package alert

import (
	"regexp"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/schedule/model"
)

// TestLabelReservedTimelineSeam pins the operator-preview seam: the exported
// labelled renderers reserve the label inside the message bound before any
// part is formed, so every part carries the label, the split stays at
// whole-row boundaries with recomputed (k/N) markers, and no row is lost.
func TestLabelReservedTimelineSeam(t *testing.T) {
	e := renderTestEvaluator(t)
	profile := renderTestProfile()
	label := "🧪 ТЕСТОВЕ ПОВІДОМЛЕННЯ (не сповіщення)"

	day := publicationDayView(t, e.kyiv)
	parts, err := RenderTomorrowPublicationLabelled(profile, day, e.kyiv, label)
	if err != nil {
		t.Fatalf("render labelled publication: %v", err)
	}
	if len(parts) != 1 {
		t.Fatalf("labelled publication parts = %d, want one fitting part", len(parts))
	}
	if !strings.HasPrefix(parts[0], label+"\n") {
		t.Errorf("labelled publication lacks the label prefix:\n%s", parts[0])
	}
	for _, window := range []string{"17:00–17:30", "17:30–20:00", "20:00–20:30", "20:30–00:00"} {
		if !strings.Contains(parts[0], window) {
			t.Errorf("labelled publication lost row %s:\n%s", window, parts[0])
		}
	}

	profile.RegionLabel = strings.Repeat("а", 3800)
	now := time.Date(2026, 11, 17, 0, 0, 0, 0, e.kyiv)
	snapshot := digestSnapshot(t, "2026-11-17", model.StateScheduled, digestHourWindows(t, e.kyiv, "2026-11-17", 24)...)
	digestParts, err := RenderDigestLabelled(profile, snapshot, nil, now, label)
	if err != nil {
		t.Fatalf("render labelled digest: %v", err)
	}
	if len(digestParts) < 2 {
		t.Fatalf("labelled digest parts = %d, want a whole-row re-split", len(digestParts))
	}
	windowPattern := regexp.MustCompile(`(\d{2}:\d{2})–(\d{2}:\d{2})(?:</b>)?$`)
	seen := make(map[string]int, 24)
	for i, part := range digestParts {
		if digestUnits(part) > maxDigestUTF16 {
			t.Errorf("labelled part %d is %d units, want at most %d", i+1, digestUnits(part), maxDigestUTF16)
		}
		if !strings.HasPrefix(part, label+"\n") {
			t.Errorf("labelled part %d lacks the label prefix:\n%s", i+1, part)
		}
		for _, line := range strings.Split(part, "\n") {
			if groups := windowPattern.FindStringSubmatch(line); groups != nil {
				seen[groups[1]+"–"+groups[2]]++
			}
		}
	}
	if len(seen) != 24 {
		t.Fatalf("labelled digest carries %d distinct rows, want 24", len(seen))
	}
	for window, count := range seen {
		if count != 1 {
			t.Errorf("row %q appears %d times, want exactly once", window, count)
		}
	}
}
