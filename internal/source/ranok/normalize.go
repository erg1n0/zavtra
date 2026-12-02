package ranok

import (
	"errors"
	"fmt"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
)

// Result is one fully normalized region payload. Snapshots are ordered by
// publication, operator, day, and declared queue so a caller can persist them
// deterministically. An incompatible payload produces a zero Result.
type Result struct {
	Source           model.SourceID
	Region           model.RegionID
	StructureVersion string
	FetchedAt        time.Time
	Snapshots        []model.Snapshot
	MappingGaps      []string
	Observed         []source.ObservedQueue
}

// Normalize parses and maps one raw region payload into queue-level
// snapshots. Queue identifiers are resolved only through the verified
// registry; unmapped identifiers are reported as gaps and never guessed. The
// whole payload is rejected when it is incompatible, so a caller can never
// store a partial schedule.
func Normalize(raw source.RawPayload, registry *source.RegionRegistry) (Result, error) {
	if raw.FetchedAt.IsZero() {
		return Result{}, fmt.Errorf("%w: missing fetch time", apperr.ErrSourceUnavailable)
	}
	if registry == nil || !registry.Enabled(raw.Region) {
		return Result{}, fmt.Errorf("%w: region %s is not enabled", apperr.ErrRegionUnsupported, raw.Region)
	}
	publication, err := Parse(raw.Body)
	if err != nil {
		return Result{}, err
	}

	sourceID := raw.Source
	if sourceID == "" {
		sourceID = SourceID
	}
	result := Result{
		Source:           sourceID,
		Region:           raw.Region,
		StructureVersion: publication.StructureVersion,
		FetchedAt:        raw.FetchedAt.UTC(),
	}

	observed := make(map[string]source.ObservedQueue)
	for _, operator := range publication.Operators {
		operatorSnapshots, operatorObserved, err := normalizeOperator(sourceID, raw, operator, registry)
		if err != nil {
			return Result{}, fmt.Errorf("operator %q: %w", operator.Name, err)
		}
		result.Snapshots = append(result.Snapshots, operatorSnapshots...)
		for _, entry := range operatorObserved {
			observed[entry.OperatorName+"/"+entry.External] = entry
		}
	}
	for _, entry := range observed {
		result.Observed = append(result.Observed, entry)
	}
	result.MappingGaps = registry.MappingGaps(raw.Region, result.Observed)
	return result, nil
}

// normalizedDay is either a published day or an absent day synthesized as
// unpublished for the adjacent calendar label. The label is always literal:
// a published day keeps its own date part, and an absent day's expected label
// is calendar arithmetic on that literal label, never derived from an instant.
type normalizedDay struct {
	label          string
	offPublished   bool
	status         Status
	offsetMismatch bool
	slots          []Slot
}

func normalizeOperator(sourceID model.SourceID, raw source.RawPayload, operator Operator, registry *source.RegionRegistry) ([]model.Snapshot, []source.ObservedQueue, error) {
	observed := make([]source.ObservedQueue, 0, len(operator.Queues))
	var snapshots []model.Snapshot
	for _, external := range operator.Queues {
		observed = append(observed, source.ObservedQueue{OperatorName: operator.Name, External: external})

		schedule, ok := operator.Schedules[external]
		if !ok {
			return nil, nil, incompatible("operator %q has no schedule for declared queue %q", operator.Name, external)
		}
		days, err := normalizeQueueDays(schedule)
		if err != nil {
			return nil, nil, fmt.Errorf("operator %q queue %q: %w", operator.Name, external, err)
		}

		resolved, err := registry.ResolveQueue(raw.Region, operator.Name, external)
		if errors.Is(err, apperr.ErrUnmappedQueue) {
			continue
		}
		if err != nil {
			return nil, nil, err
		}
		for _, day := range days {
			snapshot, err := buildSnapshot(sourceID, raw, operator, resolved, day, external)
			if err != nil {
				return nil, nil, err
			}
			snapshots = append(snapshots, snapshot)
		}
	}
	return snapshots, observed, nil
}

// normalizeQueueDays turns one queue's published days into exactly two
// ordered day slots. A missing day is synthesized as unpublished for the
// adjacent literal label; no day is ever borrowed from another queue.
func normalizeQueueDays(schedule QueueSchedule) ([]normalizedDay, error) {
	days := make([]normalizedDay, 0, 2)
	if schedule.Today != nil {
		days = append(days, publishedDay(*schedule.Today))
	} else if schedule.Tomorrow != nil {
		label, err := adjacentLabel(schedule.Tomorrow.Label, -1)
		if err != nil {
			return nil, err
		}
		days = append(days, normalizedDay{label: label})
	} else {
		return nil, incompatible("queue publishes no days")
	}
	if schedule.Tomorrow != nil {
		days = append(days, publishedDay(*schedule.Tomorrow))
	} else if schedule.Today != nil {
		label, err := adjacentLabel(schedule.Today.Label, 1)
		if err != nil {
			return nil, err
		}
		days = append(days, normalizedDay{label: label})
	}
	return days, nil
}

func publishedDay(day Day) normalizedDay {
	return normalizedDay{
		label:          day.Label,
		offPublished:   true,
		status:         day.Status,
		offsetMismatch: day.OffsetMismatch,
		slots:          day.Slots,
	}
}

func buildSnapshot(sourceID model.SourceID, raw source.RawPayload, operator Operator, resolved source.ResolvedQueue, day normalizedDay, external string) (model.Snapshot, error) {
	state, intervals, err := resolveState(resolved.Queue, day, external)
	if err != nil {
		return model.Snapshot{}, err
	}

	provenance := model.Provenance{
		Source:          string(sourceID),
		PayloadVersion:  source.PayloadStructureVersion,
		Digest:          source.CanonicalDigest(resolved.Queue, day.label, state, intervals),
		FetchedAt:       raw.FetchedAt.UTC(),
		FirstObservedAt: raw.FetchedAt.UTC(),
		OffsetMismatch:  day.offsetMismatch,
	}
	if operator.HasDataAsOf {
		provenance.PublishedAt = operator.DataAsOf.UTC()
		provenance.HasPublishedAt = true
	}

	return model.Snapshot{
		ID:         fmt.Sprintf("%s/%s/%s/%s/%s", sourceID, resolved.Region, resolved.Operator, resolved.Queue, day.label),
		Source:     sourceID,
		Region:     resolved.Region,
		Operator:   resolved.Operator,
		Queue:      resolved.Queue,
		DateLabel:  day.label,
		State:      state,
		Intervals:  intervals,
		Provenance: provenance,
	}, nil
}

func resolveState(queue model.QueueKey, day normalizedDay, external string) (model.PublicationState, []model.Interval, error) {
	if !day.offPublished {
		return model.StateUnpublished, nil, nil
	}
	switch day.status {
	case StatusWaitingForSchedule:
		if len(day.slots) != 0 {
			return "", nil, incompatible("waiting-for-schedule day carries slots")
		}
		return model.StateUnpublished, nil, nil
	case StatusNoOutages:
		if len(day.slots) != 0 {
			return "", nil, incompatible("no-outage day carries slots")
		}
		return model.StateNoScheduledOutages, nil, nil
	case StatusScheduleApplies:
		slots := make([]Slot, 0, len(day.slots))
		for _, slot := range day.slots {
			if slot.ExternalQueue == external {
				slots = append(slots, slot)
			}
		}
		if len(slots) == 0 {
			return model.StateUnknown, nil, nil
		}
		intervals, err := buildIntervals(queue, day.label, slots)
		if err != nil {
			return "", nil, err
		}
		return model.StateScheduled, intervals, nil
	default:
		return "", nil, incompatible("unrecognized publication status %q", day.status)
	}
}

func buildIntervals(queue model.QueueKey, label string, slots []Slot) ([]model.Interval, error) {
	intervals := make([]model.Interval, 0, len(slots))
	for _, slot := range slots {
		start := boundary(label, slot.StartMinutes, false)
		endDay := slot.EndMinutes < slot.StartMinutes
		end := boundary(label, slot.EndMinutes, endDay)
		if !end.After(start) {
			return nil, incompatible("slot %d-%d on %s does not advance", slot.StartMinutes, slot.EndMinutes, label)
		}
		intervals = append(intervals, model.Interval{
			ID:        fmt.Sprintf("%s/%s/%d-%d", queue, label, slot.StartMinutes, slot.EndMinutes),
			Queue:     queue,
			DateLabel: label,
			Start:     start,
			End:       end,
			Certainty: slot.Certainty,
		})
	}
	return intervals, nil
}

// boundary places minutes from midnight on the labelled Kyiv calendar day.
// Wall-clock minutes are kept literally; DST normalization is the only
// adjustment Go applies.
func boundary(label string, minutes int, nextDay bool) time.Time {
	date, err := time.Parse("2006-01-02", label)
	if err != nil {
		panic("energy-mk: unvalidated date label " + label)
	}
	if nextDay {
		date = date.AddDate(0, 0, 1)
	}
	return time.Date(date.Year(), date.Month(), date.Day(), minutes/60, minutes%60, 0, 0, kyivLocation)
}

func adjacentLabel(label string, days int) (string, error) {
	date, err := time.Parse("2006-01-02", label)
	if err != nil {
		return "", incompatible("date %q is not a calendar-day label", label)
	}
	return date.AddDate(0, 0, days).Format("2006-01-02"), nil
}
