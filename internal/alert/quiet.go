package alert

import (
	"time"

	"energy-mk/internal/alert/quiettime"
)

// quietOccurrence is one concrete quiet-hours window on the Kyiv calendar.
type quietOccurrence struct {
	start time.Time
	end   time.Time
}

// quietMilestones reports whether now is inside the quiet window and, when the
// evaluator is at a window boundary, the pre-window or post-window occurrence
// whose summary is due.
func quietMilestones(window QuietWindow, now time.Time, kyiv *time.Location, preOffset, postGrace time.Duration) (inside bool, pre, post *quietOccurrence) {
	startMinute := normalizeMinute(window.StartMinute)
	endMinute := normalizeMinute(window.EndMinute)
	if startMinute == endMinute {
		return false, nil, nil
	}

	local := now.In(kyiv)
	dayStart := time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, kyiv)

	for offset := -1; offset <= 1; offset++ {
		start, end := quiettime.Occurrence(dayStart.AddDate(0, 0, offset), startMinute, endMinute)
		if !now.Before(start) && now.Before(end) {
			return true, nil, nil
		}
		if !now.Before(start.Add(-preOffset)) && now.Before(start) {
			occurrence := quietOccurrence{start: start, end: end}
			pre = &occurrence
		}
		if !now.Before(end) && now.Before(end.Add(postGrace)) {
			occurrence := quietOccurrence{start: start, end: end}
			post = &occurrence
		}
	}
	return false, pre, post
}

// quietCatchup reports whether an event belongs to the last completed window.
func quietCatchup(window *QuietWindow, event, now time.Time, loc *time.Location) bool {
	if window == nil || event.IsZero() {
		return false
	}
	startMinute, endMinute := normalizeMinute(window.StartMinute), normalizeMinute(window.EndMinute)
	if startMinute == endMinute {
		return false
	}
	local := now.In(loc)
	for offset := 0; offset >= -2; offset-- {
		day := local.AddDate(0, 0, offset)
		start, end := quiettime.Occurrence(day, startMinute, endMinute)
		if !end.After(now) {
			return !event.Before(start) && event.Before(end)
		}
	}
	return false
}

func normalizeMinute(minute int) int {
	minute %= 24 * 60
	if minute < 0 {
		minute += 24 * 60
	}
	return minute
}
