package miyinvertor

import (
	"errors"
	"fmt"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
)

// Result is one fully normalized operator payload. A suspended page produces
// unknown snapshots only; an incompatible page produces a zero Result.
type Result struct {
	Source           model.SourceID
	Region           model.RegionID
	Operator         model.OperatorID
	OperatorName     string
	StructureVersion string
	FetchedAt        time.Time
	Snapshots        []model.Snapshot
	MappingGaps      []string
	Observed         []source.ObservedQueue
	Suspended        bool
	Diagnostics      []string
}

// RejectionError is returned when an operator payload is rejected after its
// queue identifiers were observed. It carries the mapping gaps seen on the
// rejected page so ingestion health can record them even though no snapshot is
// stored. Normalize still returns a zero Result for every rejection.
type RejectionError struct {
	Err  error
	Gaps []string
}

func (e *RejectionError) Error() string {
	if e == nil || e.Err == nil {
		return "operator payload rejected"
	}
	return e.Err.Error()
}

// Unwrap reports the rejection cause so errors.Is keeps matching the apperr
// sentinel that classified the failure.
func (e *RejectionError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// MappingGapsForError returns the unmapped identifiers observed on a rejected
// operator payload, or nil when the error does not carry any. Ingestion health
// must use this accessor on the Normalize error path; the zero Result of a
// rejection never carries gaps.
func MappingGapsForError(err error) []string {
	var rejection *RejectionError
	if !errors.As(err, &rejection) || len(rejection.Gaps) == 0 {
		return nil
	}
	return append([]string(nil), rejection.Gaps...)
}

// rejected wraps a rejection with the mapping gaps observed before the defect
// was found. With no gaps the cause is returned unchanged.
func rejected(err error, gaps []string) error {
	if err == nil || len(gaps) == 0 {
		return err
	}
	return &RejectionError{Err: err, Gaps: append([]string(nil), gaps...)}
}

// Normalize parses and maps one operator page into queue-level snapshots.
// Queues are resolved only through the verified registry; extra identifiers
// become mapping gaps and are never guessed. A structural or time defect
// rejects the whole operator payload, so no partial schedule can be stored.
func Normalize(raw source.RawPayload, registry *source.RegionRegistry) (Result, error) {
	if raw.FetchedAt.IsZero() {
		return Result{}, fmt.Errorf("%w: missing fetch time", apperr.ErrSourceUnavailable)
	}
	if registry == nil || !registry.Enabled(raw.Region) {
		return Result{}, fmt.Errorf("%w: region %s is not enabled", apperr.ErrRegionUnsupported, raw.Region)
	}
	publication, err := Parse(raw.Body, raw.FetchedAt)
	if err != nil {
		return Result{}, err
	}
	pageRegion, err := RegionForPage(publication.Page)
	if err != nil {
		return Result{}, err
	}
	if pageRegion != raw.Region {
		return Result{}, incompatible("page %s belongs to region %s, not %s", publication.Page, pageRegion, raw.Region)
	}
	scope, err := ScopeForPage(publication.Page)
	if err != nil {
		return Result{}, err
	}
	operator, ok := findOperator(registry, raw.Region, scope.Operator)
	if !ok {
		return Result{}, fmt.Errorf("%w: region %s has no operator %s", apperr.ErrRegionUnsupported, raw.Region, scope.Operator)
	}

	result := Result{
		Source:           SourceID,
		Region:           raw.Region,
		Operator:         scope.Operator,
		OperatorName:     scope.OperatorName,
		StructureVersion: publication.StructureVersion,
		FetchedAt:        raw.FetchedAt.UTC(),
		Suspended:        publication.Suspended,
		Diagnostics:      append([]string(nil), publication.Diagnostics...),
	}
	if publication.HasUpdated {
		result.Diagnostics = append(result.Diagnostics, "page updated: "+publication.UpdatedRaw)
	}
	if publication.Suspended {
		result.Diagnostics = append(result.Diagnostics, "suspension: "+publication.SuspensionReason)
	}

	published := make(map[string]QueueDays, len(publication.Queues))
	for _, queue := range publication.Queues {
		published[queue.External] = queue
		result.Observed = append(result.Observed, source.ObservedQueue{
			OperatorName: scope.OperatorName,
			External:     queue.External,
		})
	}

	// Gaps are computed before structural checks. Structural completeness
	// outranks a mapping gap, but the gap observed on the same page still has
	// to reach failure health, so every rejection below carries it.
	dynamic := operator.DynamicRule != ""
	if dynamic {
		if operator.DynamicRule != source.DynamicQueueDNEMExact {
			return Result{}, incompatible("unsupported dynamic queue rule for operator %s", scope.Operator)
		}
		operator.Queues = make([]source.Queue, 0, len(publication.Queues))
		for _, queue := range publication.Queues {
			operator.Queues = append(operator.Queues, source.Queue{External: queue.External, Key: model.QueueKey(queue.External)})
		}
	} else {
		result.MappingGaps = registry.MappingGaps(raw.Region, result.Observed)
	}
	if !publication.Suspended && !dynamic {
		for _, queue := range operator.Queues {
			if _, present := published[queue.External]; !present {
				return Result{}, rejected(incompatible("operator %s is missing required queue %s", scope.Operator, queue.External), result.MappingGaps)
			}
		}
	}

	anchor := raw.FetchedAt.In(kyivLocation)
	anchorDate := time.Date(anchor.Year(), anchor.Month(), anchor.Day(), 0, 0, 0, 0, time.UTC)
	labels := [2]string{
		anchorDate.Format("2006-01-02"),
		anchorDate.AddDate(0, 0, 1).Format("2006-01-02"),
	}

	for _, queue := range operator.Queues {
		observed := published[queue.External]
		for _, day := range observed.Days {
			if day.Label != labels[0] && day.Label != labels[1] {
				return Result{}, rejected(fmt.Errorf("queue %s day %s: %w", queue.External, day.Label, incompatible("unexpected day block")), result.MappingGaps)
			}
		}
		for _, label := range labels {
			state, intervals, err := resolveDay(publication.Suspended, observed, label)
			if err != nil {
				return Result{}, rejected(fmt.Errorf("queue %s day %s: %w", queue.External, label, err), result.MappingGaps)
			}
			snapshot, err := buildSnapshot(raw, scope, queue.External, queue.Key, label, state, intervals)
			if err != nil {
				return Result{}, rejected(err, result.MappingGaps)
			}
			if publication.ApplicabilityUnknown {
				snapshot.UnavailableReason = "schedule_may_not_apply"
			}
			result.Snapshots = append(result.Snapshots, snapshot)
		}
	}
	return result, nil
}

func resolveDay(suspended bool, observed QueueDays, label string) (model.PublicationState, []model.Interval, error) {
	if suspended {
		// The source's own applicability statement suspends the whole operator
		// scope; listed windows are not planned intervals and no subset is
		// inferred.
		return model.StateUnknown, nil, nil
	}
	var day *Day
	for index := range observed.Days {
		if observed.Days[index].Label == label {
			day = &observed.Days[index]
		}
	}
	if day == nil {
		return model.StateUnknown, nil, nil
	}
	switch day.State {
	case DayUnpublished:
		return model.StateUnpublished, nil, nil
	case DayUnknown:
		return model.StateUnknown, nil, nil
	case DayNoScheduledOutages:
		return model.StateNoScheduledOutages, nil, nil
	case DayScheduled:
		intervals, err := buildIntervals(observed.External, label, day)
		if err != nil {
			return "", nil, err
		}
		if len(intervals) == 0 {
			return model.StateUnknown, nil, nil
		}
		return model.StateScheduled, intervals, nil
	default:
		return "", nil, incompatible("unrecognized day state %q", day.State)
	}
}

func buildSnapshot(raw source.RawPayload, scope OperatorScope, external string, queue model.QueueKey, label string, state model.PublicationState, intervals []model.Interval) (model.Snapshot, error) {
	provenance := model.Provenance{
		Source:          string(SourceID),
		PayloadVersion:  PayloadStructureVersion,
		Digest:          source.CanonicalDigest(queue, label, state, intervals),
		FetchedAt:       raw.FetchedAt.UTC(),
		FirstObservedAt: raw.FetchedAt.UTC(),
	}
	snapshot := model.Snapshot{
		ID:         fmt.Sprintf("%s/%s/%s/%s/%s", SourceID, raw.Region, scope.Operator, queue, label),
		Source:     SourceID,
		Region:     raw.Region,
		Operator:   scope.Operator,
		Queue:      queue,
		DateLabel:  label,
		State:      state,
		Intervals:  intervals,
		Provenance: provenance,
	}
	if err := snapshot.Validate(); err != nil {
		return model.Snapshot{}, fmt.Errorf("%w: queue %s day %s: %v", apperr.ErrPayloadIncompatible, external, label, err)
	}
	return snapshot, nil
}

func buildIntervals(external, label string, day *Day) ([]model.Interval, error) {
	intervals := make([]model.Interval, 0, len(day.Definite)+len(day.Possible))
	appendWindows := func(windows []Window, certainty model.Certainty) error {
		for _, window := range windows {
			start := boundary(label, window.StartMinutes, false)
			end := boundary(label, window.EndMinutes, window.EndMinutes == 24*60)
			if !end.After(start) {
				return incompatible("window %d-%d on %s does not advance", window.StartMinutes, window.EndMinutes, label)
			}
			intervals = append(intervals, model.Interval{
				ID:        fmt.Sprintf("%s/%s/%d-%d", external, label, window.StartMinutes, window.EndMinutes),
				Queue:     model.QueueKey(external),
				DateLabel: label,
				Start:     start,
				End:       end,
				Certainty: certainty,
			})
		}
		return nil
	}
	if err := appendWindows(day.Definite, model.CertaintyDefinite); err != nil {
		return nil, err
	}
	if err := appendWindows(day.Possible, model.CertaintyPossible); err != nil {
		return nil, err
	}
	return intervals, nil
}

// boundary places minutes from midnight on the labelled Kyiv calendar day.
// A terminal 24:00 maps to the following day's midnight.
func boundary(label string, minutes int, nextDay bool) time.Time {
	date, err := time.Parse("2006-01-02", label)
	if err != nil {
		panic("energy-mk: unvalidated date label " + label)
	}
	if minutes == 24*60 {
		minutes = 0
		nextDay = true
	}
	if nextDay {
		date = date.AddDate(0, 0, 1)
	}
	return time.Date(date.Year(), date.Month(), date.Day(), minutes/60, minutes%60, 0, 0, kyivLocation)
}

func findOperator(registry *source.RegionRegistry, region model.RegionID, operator model.OperatorID) (source.Operator, bool) {
	for _, candidate := range registry.Operators(region) {
		if candidate.ID == operator {
			return candidate, true
		}
	}
	return source.Operator{}, false
}
