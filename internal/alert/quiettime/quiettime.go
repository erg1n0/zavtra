// Package quiettime resolves recurring local quiet-hour boundaries.
package quiettime

import "time"

// Occurrence resolves the window beginning on date's local calendar day.
func Occurrence(date time.Time, startMinute, endMinute int) (time.Time, time.Time) {
	day := time.Date(date.Year(), date.Month(), date.Day(), 0, 0, 0, 0, date.Location())
	endDay := day
	if endMinute <= startMinute {
		endDay = day.AddDate(0, 0, 1)
	}
	return resolve(day, startMinute), resolve(endDay, endMinute)
}

func resolve(day time.Time, minute int) time.Time {
	loc := day.Location()
	wall := time.Date(day.Year(), day.Month(), day.Day(), minute/60, minute%60, 0, 0, time.UTC)
	_, before := day.Add(-24 * time.Hour).Zone()
	_, after := day.Add(48 * time.Hour).Zone()
	for {
		var earliest time.Time
		for _, offset := range [2]int{before, after} {
			candidate := wall.Add(-time.Duration(offset) * time.Second)
			local := candidate.In(loc)
			if local.Year() == wall.Year() && local.Month() == wall.Month() && local.Day() == wall.Day() &&
				local.Hour() == wall.Hour() && local.Minute() == wall.Minute() &&
				(earliest.IsZero() || candidate.Before(earliest)) {
				earliest = candidate
			}
		}
		if !earliest.IsZero() {
			return earliest.In(loc)
		}
		wall = wall.Add(time.Minute)
	}
}
