package delivery

import (
	"time"

	"energy-mk/internal/store"
)

// checkSvitloCoverage refuses a Svitlo-derived claim that touches unknown or
// clearance-only coverage. A verified definite or possible interval wholly
// inside its explicit covered partition retains its normal representation.
func checkSvitloCoverage(kind string, payload intentPayload, validation ScheduleValidation, now time.Time) error {
	if validation.SourceID != "svitlo" {
		return nil
	}
	refuse := func() error {
		return &PolicyRefusalError{
			Mode: validation.PolicyMode, Reason: validation.PolicyReason,
			Failure: ScheduleFailureQualification, Err: ErrSvitloCoverage,
		}
	}
	if validation.Coverage.Version == 0 || len(validation.Coverage.Atoms) == 0 {
		return refuse()
	}
	hasUnknown := false
	for _, atom := range validation.Coverage.Atoms {
		if atom.Kind == store.SvitloKindUnknown || atom.Kind == store.SvitloKindClearance {
			hasUnknown = true
			break
		}
	}
	if validation.StatusIcon == StatusCircleClear && hasUnknown {
		return refuse()
	}
	switch kind {
	case "restoration", "digest", "tomorrow_publication", "cancellation":
		if hasUnknown {
			return refuse()
		}
		return nil
	}
	if payload.Primary == nil {
		if hasUnknown {
			return refuse()
		}
		return nil
	}
	location := kyivSvitloLocation()
	start := payload.Primary.Start.In(location)
	end := payload.Primary.End.In(location)
	if !end.After(start) {
		return refuse()
	}
	startDate := start.Format("2006-01-02")
	endDate := end.Format("2006-01-02")
	endMinute := end.Hour()*60 + end.Minute()
	// An exclusive end at local midnight belongs to the primary date at
	// minute 1440, including 23:00-24:00 and 00:00-24:00 intervals.
	if end.Hour() == 0 && end.Minute() == 0 && end.Second() == 0 && end.Nanosecond() == 0 {
		nextMidnight := time.Date(start.Year(), start.Month(), start.Day()+1, 0, 0, 0, 0, location)
		if end.Equal(nextMidnight) {
			endDate = startDate
			endMinute = 1440
		}
	}
	if startDate != endDate {
		return refuse()
	}
	startMinute := start.Hour()*60 + start.Minute()
	if endMinute <= startMinute || endMinute > 1440 {
		return refuse()
	}
	wanted := store.SvitloKindDefinite
	if string(payload.Primary.Certainty) == "possible" {
		wanted = store.SvitloKindPossible
	}
	cursor := startMinute
	for _, atom := range validation.Coverage.Atoms {
		if atom.EndMinute <= cursor {
			continue
		}
		if atom.StartMinute > cursor || atom.Kind != wanted {
			return refuse()
		}
		if atom.EndMinute > cursor {
			cursor = atom.EndMinute
		}
		if cursor >= endMinute {
			return nil
		}
	}
	return refuse()
}

func kyivSvitloLocation() *time.Location {
	if loc, err := time.LoadLocation("Europe/Kyiv"); err == nil {
		return loc
	}
	return time.UTC
}
