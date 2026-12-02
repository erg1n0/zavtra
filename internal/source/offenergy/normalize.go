package offenergy

import (
	"fmt"
	"sort"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
)

// Normalize parses and maps one official payload into queue-level snapshots
// for the Mykolaiv operator. GPV identity comes only from the type-3 catalogue
// and the payload-local joins; GAV/SGAV rows are retained as separate
// emergency evidence and are never mapped onto a GPV queue. The caller supplies
// the selected policy role, which is recorded on the result. A structural
// defect rejects the whole payload, so no partial schedule can be stored.
func Normalize(raw source.RawPayload, registry *source.RegionRegistry, role Role) (Result, error) {
	if raw.FetchedAt.IsZero() {
		return Result{}, fmt.Errorf("%w: missing fetch time", apperr.ErrSourceUnavailable)
	}
	if !role.Valid() {
		return Result{}, fmt.Errorf("%w: role %q is not primary or fallback", apperr.ErrConflict, role)
	}
	if raw.Source != "" && raw.Source != SourceID {
		return Result{}, fmt.Errorf("%w: payload source %s is not %s", apperr.ErrPayloadIncompatible, raw.Source, SourceID)
	}
	if raw.Region != Region {
		return Result{}, fmt.Errorf("%w: region %s is not covered by the official source", apperr.ErrRegionUnsupported, raw.Region)
	}
	if registry == nil || !registry.Enabled(raw.Region) {
		return Result{}, fmt.Errorf("%w: region %s is not enabled", apperr.ErrRegionUnsupported, raw.Region)
	}
	operator, ok := findOperator(registry, raw.Region, Operator)
	if !ok {
		return Result{}, fmt.Errorf("%w: region %s has no operator %s", apperr.ErrRegionUnsupported, raw.Region, Operator)
	}

	bundle, err := ParseBundle(raw.Body, raw.FetchedAt)
	if err != nil {
		return Result{}, err
	}

	result := Result{
		Source:           SourceID,
		Region:           raw.Region,
		Operator:         operator.ID,
		OperatorName:     operator.SourceName,
		Role:             role,
		StructureVersion: PayloadVersion,
		FetchedAt:        raw.FetchedAt.UTC(),
		GAV:              bundle.GAV,
		SGAV:             bundle.SGAV,
	}
	for _, catalogue := range []Catalogue{bundle.GAV, bundle.SGAV} {
		if !catalogue.Valid {
			result.Diagnostics = append(result.Diagnostics, catalogue.Kind.Label()+": "+catalogue.Problem)
		}
	}

	rowsByName := make(map[string]QueueRow, len(bundle.GPV))
	for _, row := range bundle.GPV {
		rowsByName[row.Name] = row
		result.Observed = append(result.Observed, source.ObservedQueue{
			OperatorName: operator.SourceName,
			External:     row.Name,
		})
	}
	result.MappingGaps = registry.MappingGaps(raw.Region, result.Observed)

	externalByID := make(map[int64]string, len(bundle.GPV))
	for _, row := range bundle.GPV {
		externalByID[row.ID] = row.Name
	}
	seriesByID := make(map[int64]TimeSeriesRow, len(bundle.TimeSeries))
	for _, row := range bundle.TimeSeries {
		seriesByID[row.ID] = row
	}

	days := make([]Day, len(bundle.Days))
	copy(days, bundle.Days)
	sort.Slice(days, func(i, j int) bool { return days[i].Label < days[j].Label })

	for _, queue := range operator.Queues {
		row, present := rowsByName[queue.External]
		if !present {
			return Result{}, incompatible("type-3 catalogue is missing required queue %s", queue.External)
		}
		for _, day := range days {
			cells := cellsForQueue(day.Cells, row.ID)
			state := model.StateScheduled
			var intervals []model.Interval
			if len(cells) == 0 {
				// An empty published day is unknown, never an all-clear.
				state = model.StateUnknown
			} else {
				intervals, err = buildIntervals(queue.Key, day.Label, cells, seriesByID)
				if err != nil {
					return Result{}, err
				}
				if len(intervals) == 0 {
					state = model.StateUnknown
				}
			}
			snapshot, err := buildSnapshot(result, queue.Key, day.Label, state, intervals)
			if err != nil {
				return Result{}, err
			}
			result.Snapshots = append(result.Snapshots, snapshot)
		}
	}
	_ = externalByID
	return result, nil
}

func findOperator(registry *source.RegionRegistry, region model.RegionID, id model.OperatorID) (source.Operator, bool) {
	for _, candidate := range registry.Operators(region) {
		if candidate.ID == id {
			return candidate, true
		}
	}
	return source.Operator{}, false
}

func cellsForQueue(cells []Cell, queueID int64) []Cell {
	matched := make([]Cell, 0, len(cells))
	for _, cell := range cells {
		if cell.QueueID == queueID {
			matched = append(matched, cell)
		}
	}
	return matched
}

type window struct {
	start     int
	end       int
	certainty model.Certainty
}

func buildIntervals(queue model.QueueKey, label string, cells []Cell, series map[int64]TimeSeriesRow) ([]model.Interval, error) {
	windows := make([]window, 0, len(cells))
	for _, cell := range cells {
		row, ok := series[cell.TimeSeriesID]
		if !ok {
			return nil, incompatible("queue %s day %s references unknown time series %d", queue, label, cell.TimeSeriesID)
		}
		certainty, ok := cell.Type.Certainty()
		if !ok {
			return nil, incompatible("queue %s day %s has unverified type %q", queue, label, cell.Type)
		}
		windows = append(windows, window{start: row.StartMinute, end: row.EndMinute, certainty: certainty})
	}
	sort.Slice(windows, func(i, j int) bool {
		if windows[i].start != windows[j].start {
			return windows[i].start < windows[j].start
		}
		return windows[i].end < windows[j].end
	})

	merged := make([]window, 0, len(windows))
	for _, current := range windows {
		if len(merged) == 0 {
			merged = append(merged, current)
			continue
		}
		last := &merged[len(merged)-1]
		switch {
		case current.start > last.end:
			merged = append(merged, current)
		case current.start == last.end:
			if current.certainty == last.certainty {
				last.end = current.end
				continue
			}
			merged = append(merged, current)
		case current.start < last.end:
			if current.certainty != last.certainty {
				return nil, incompatible("queue %s day %s has overlapping %s and %s windows", queue, label, last.certainty, current.certainty)
			}
			if current.end > last.end {
				last.end = current.end
			}
		}
	}

	intervals := make([]model.Interval, 0, len(merged))
	for _, mergedWindow := range merged {
		start := boundary(label, mergedWindow.start)
		end := boundary(label, mergedWindow.end)
		interval := model.Interval{
			ID:        fmt.Sprintf("%s/%s/%d-%d", queue, label, mergedWindow.start, mergedWindow.end),
			Queue:     queue,
			DateLabel: label,
			Start:     start,
			End:       end,
			Certainty: mergedWindow.certainty,
		}
		if err := interval.Validate(); err != nil {
			return nil, fmt.Errorf("%w: queue %s day %s: %v", apperr.ErrPayloadIncompatible, queue, label, err)
		}
		intervals = append(intervals, interval)
	}
	return intervals, nil
}

// boundary places minutes from midnight on the labelled Kyiv calendar day. A
// terminal 24:00 maps to the following local midnight, which is the actual
// next midnight on 23- and 25-hour days.
func boundary(label string, minutes int) time.Time {
	date, err := time.Parse("2006-01-02", label)
	if err != nil {
		panic("energy-mk: unvalidated date label " + label)
	}
	if minutes == 24*60 {
		minutes = 0
		date = date.AddDate(0, 0, 1)
	}
	return time.Date(date.Year(), date.Month(), date.Day(), minutes/60, minutes%60, 0, 0, kyivLocation)
}

func buildSnapshot(result Result, queue model.QueueKey, label string, state model.PublicationState, intervals []model.Interval) (model.Snapshot, error) {
	provenance := model.Provenance{
		Source:          string(SourceID),
		Role:            string(result.Role),
		PayloadVersion:  PayloadVersion,
		Digest:          source.CanonicalDigest(queue, label, state, intervals),
		FetchedAt:       result.FetchedAt,
		FirstObservedAt: result.FetchedAt,
		HasPublishedAt:  false,
	}
	snapshot := model.Snapshot{
		ID:         fmt.Sprintf("%s/%s/%s/%s/%s", SourceID, result.Region, result.Operator, queue, label),
		Source:     SourceID,
		Region:     result.Region,
		Operator:   result.Operator,
		Queue:      queue,
		DateLabel:  label,
		State:      state,
		Intervals:  intervals,
		Provenance: provenance,
	}
	if err := snapshot.Validate(); err != nil {
		return model.Snapshot{}, fmt.Errorf("%w: queue %s day %s: %v", apperr.ErrPayloadIncompatible, queue, label, err)
	}
	return snapshot, nil
}
