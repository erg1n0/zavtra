package alert

import (
	"testing"
	"time"
)

func TestQuietMilestonesSpringGap(t *testing.T) {
	loc, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		t.Fatal(err)
	}
	start := time.Date(2025, 3, 30, 1, 0, 0, 0, time.UTC)
	inside, pre, _ := quietMilestones(QuietWindow{StartMinute: 210, EndMinute: 300}, start.Add(-5*time.Minute), loc, 5*time.Minute, 15*time.Minute)
	if inside || pre == nil || !pre.start.Equal(start) {
		t.Fatalf("inside=%v pre=%+v, want pre-window at %s", inside, pre, start)
	}
}

func TestQuietMilestonesResolvedBoundaries(t *testing.T) {
	loc, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name       string
		window     QuietWindow
		start, end time.Time
	}{
		{"spring gap", QuietWindow{StartMinute: 210, EndMinute: 300},
			time.Date(2025, 3, 30, 1, 0, 0, 0, time.UTC), time.Date(2025, 3, 30, 2, 0, 0, 0, time.UTC)},
		{"first repeated time", QuietWindow{StartMinute: 210, EndMinute: 270},
			time.Date(2025, 10, 26, 0, 30, 0, 0, time.UTC), time.Date(2025, 10, 26, 2, 30, 0, 0, time.UTC)},
		{"overnight spring", QuietWindow{StartMinute: 23 * 60, EndMinute: 4 * 60},
			time.Date(2025, 3, 29, 21, 0, 0, 0, time.UTC), time.Date(2025, 3, 30, 1, 0, 0, 0, time.UTC)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			inside, pre, _ := quietMilestones(tc.window, tc.start.Add(-5*time.Minute), loc, 5*time.Minute, 15*time.Minute)
			if inside || pre == nil || !pre.start.Equal(tc.start) || !pre.end.Equal(tc.end) {
				t.Fatalf("pre boundary inside=%v occurrence=%+v, want %s–%s", inside, pre, tc.start, tc.end)
			}
			inside, _, _ = quietMilestones(tc.window, tc.start, loc, 5*time.Minute, 15*time.Minute)
			if !inside {
				t.Fatal("exact start must be inside")
			}
			inside, _, post := quietMilestones(tc.window, tc.end, loc, 5*time.Minute, 15*time.Minute)
			if inside || post == nil || !post.start.Equal(tc.start) || !post.end.Equal(tc.end) {
				t.Fatalf("exact end inside=%v post=%+v", inside, post)
			}
		})
	}
}
