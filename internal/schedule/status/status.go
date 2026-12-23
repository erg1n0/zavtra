// Package status resolves stored, normalized schedule snapshots into the
// schedule-derived status shown to users and consumed by alerting.
//
// All resolution is pure: the caller supplies snapshots and the resolver holds
// only an injected clock and the Europe/Kyiv location. Nothing is derived from
// measured household power, and no function mutates its inputs.
package status

import (
	"fmt"
	"sort"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/schedule/model"
)

const (
	dateLayout = "2006-01-02"
	timeLayout = "15:04"
	// KyivZone is the IANA zone used for every schedule calendar operation.
	KyivZone = "Europe/Kyiv"
)

// Position describes where an interval sits relative to the resolver's clock.
type Position string

const (
	// PositionPast marks an interval that already ended.
	PositionPast Position = "past"
	// PositionCurrent marks an interval covering the current instant.
	PositionCurrent Position = "current"
	// PositionUpcoming marks an interval that has not started yet.
	PositionUpcoming Position = "upcoming"
)

// IntervalView is one interval with its Kyiv local labels and current position.
type IntervalView struct {
	model.Interval
	// StartLocal and EndLocal render the boundaries as 24-hour Kyiv HH:MM.
	StartLocal string
	EndLocal   string
	Position   Position
	// Snapshot is the identity of the snapshot that supplied this interval;
	// the zero value means the supplying snapshot is unknown.
	Snapshot model.SnapshotRef
}

// Possible reports whether the interval is a possible, not definite, outage.
func (v IntervalView) Possible() bool { return v.Certainty == model.CertaintyPossible }

// DaySegmentKind identifies whether a day-view entry is a scheduled outage or
// the trustworthy uncovered remainder of the day.
type DaySegmentKind string

const (
	// DaySegmentOutage marks a definite or possible scheduled outage.
	DaySegmentOutage DaySegmentKind = "outage"
	// DaySegmentPowerGap marks a gap between scheduled outages. It describes
	// published schedule coverage only, never measured supply.
	DaySegmentPowerGap DaySegmentKind = "power_gap"
	// DaySegmentUnknown marks an explicit unknown or clearance-only coverage
	// period. It never represents green, definite, possible or all-clear state.
	DaySegmentUnknown DaySegmentKind = "unknown"
)

// DaySegment is one chronological entry in a resolved day view. Certainty is
// meaningful only for outage segments; a power gap carries none. Snapshot
// identifies the supplying snapshot: the selected day's snapshot for outage
// and gap segments, the previous day's snapshot for an interval that crosses
// into the selected day.
type DaySegment struct {
	Kind       DaySegmentKind
	StartLocal string
	EndLocal   string
	Certainty  model.Certainty
	Position   Position
	Snapshot   model.SnapshotRef
	// CoverageKind carries the originating explicit coverage atom kind when the
	// segment comes from unknown or clearance coverage; otherwise empty.
	CoverageKind model.CoverageKind
}

// DayView is the resolved schedule for one queue and one literal Kyiv date
// label. Segments are only present when the day resolves to scheduled.
// PreviousDayCovered reports whether the previous Kyiv day's loaded snapshot
// is trustworthy; it is projected before the state early return, so
// published-empty and unpublished days still distinguish a trustworthy
// previous day from a missing or unusable one.
type DayView struct {
	Queue             model.QueueKey
	Region            model.RegionID
	Operator          model.OperatorID
	Source            model.SourceID
	Label             string
	State             model.PublicationState
	Stale             bool
	UnavailableReason string
	// Snapshot is the identity of the selected day's snapshot; the zero value
	// means no snapshot supplied the view.
	Snapshot           model.SnapshotRef
	PreviousDayCovered bool
	// ExplicitCoverage reports that the selected snapshot carried an explicit
	// coverage partition. CoverageUnknown reports that the conclusion touches
	// unknown or clearance-only coverage, forbidding all-clear and day-level
	// summary claims.
	ExplicitCoverage bool
	CoverageUnknown  bool
	Segments         []DaySegment
}

// NowView is the resolved current and next schedule state for one queue.
// Current is a definite interval only; a possible interval covering the
// current instant is reported separately in PossibleCurrent and never as a
// current outage. PreviousDayCovered reports whether the previous Kyiv day's
// loaded snapshot is trustworthy, so an all-clear can be distinguished from a
// previous day that is missing, stale, unpublished, or unknown.
type NowView struct {
	Queue              model.QueueKey
	Region             model.RegionID
	Operator           model.OperatorID
	Source             model.SourceID
	Label              string
	State              model.PublicationState
	Stale              bool
	UnavailableReason  string
	PreviousDayCovered bool
	// Snapshot is the identity of today's snapshot; the zero value means no
	// today snapshot supplied the view.
	Snapshot        model.SnapshotRef
	// ExplicitCoverage and CoverageUnknown mirror DayView's coverage state for
	// the current-state conclusion.
	ExplicitCoverage bool
	CoverageUnknown  bool
	Current         *IntervalView
	PossibleCurrent *IntervalView
	// ClearCovered reports that a current power-gap segment covers the
	// resolver's clock: the published schedule covers now with no scheduled
	// outage. It is schedule coverage only, never measured supply.
	ClearCovered bool
	Next         *IntervalView
	NextPossible *IntervalView
}

// QueueRef names one queue and its operator for the region-wide summary.
type QueueRef struct {
	Queue    model.QueueKey
	Operator model.OperatorID
}

// OperatorGroup is the region summary section for one operator.
type OperatorGroup struct {
	Operator model.OperatorID
	Queues   []NowView
}

// RegionSummary is the region-wide status grouped by operator.
type RegionSummary struct {
	Region model.RegionID
	Label  string
	Groups []OperatorGroup
}

// Resolver resolves snapshots against one injected clock and the Europe/Kyiv
// calendar.
type Resolver struct {
	clock clock.Clock
	kyiv  *time.Location
}

// New builds a resolver for the given clock. The Kyiv location is loaded once
// so every caller shares identical calendar semantics.
func New(c clock.Clock) (*Resolver, error) {
	if c == nil {
		return nil, fmt.Errorf("status: missing clock")
	}
	loc, err := time.LoadLocation(KyivZone)
	if err != nil {
		return nil, fmt.Errorf("status: load %s: %w", KyivZone, err)
	}
	return &Resolver{clock: c, kyiv: loc}, nil
}

// NowTime reports the injected instant.
func (r *Resolver) NowTime() time.Time { return r.clock.Now() }

// DateLabel renders the Kyiv calendar date of t as YYYY-MM-DD.
func (r *Resolver) DateLabel(t time.Time) string { return t.In(r.kyiv).Format(dateLayout) }

// TodayLabel is the literal label of the current Kyiv date.
func (r *Resolver) TodayLabel() string { return r.DateLabel(r.clock.Now()) }

// TomorrowLabel is the literal label of the next Kyiv calendar date. It is
// computed by calendar arithmetic, so it stays correct across DST changes.
func (r *Resolver) TomorrowLabel() string { return r.shiftLabel(r.TodayLabel(), 1) }

// YesterdayLabel is the literal label of the previous Kyiv calendar date.
func (r *Resolver) YesterdayLabel() string { return r.shiftLabel(r.TodayLabel(), -1) }

func (r *Resolver) shiftLabel(label string, days int) string {
	day, err := time.ParseInLocation(dateLayout, label, r.kyiv)
	if err != nil {
		return label
	}
	return time.Date(day.Year(), day.Month(), day.Day()+days, 0, 0, 0, 0, r.kyiv).Format(dateLayout)
}

// Now resolves the current and next schedule state for a queue.
func (r *Resolver) Now(snapshots []model.Snapshot, queue model.QueueKey) NowView {
	label := r.TodayLabel()
	return r.nowFor(snapshots, queue, label)
}

// Today resolves the full day view for the current Kyiv date.
func (r *Resolver) Today(snapshots []model.Snapshot, queue model.QueueKey) DayView {
	return r.Day(snapshots, queue, r.TodayLabel())
}

// Tomorrow resolves the full day view for the next Kyiv date.
func (r *Resolver) Tomorrow(snapshots []model.Snapshot, queue model.QueueKey) DayView {
	return r.Day(snapshots, queue, r.TomorrowLabel())
}

// Day resolves the full day view for one literal date label. Outage segments
// come from the fresh selected-day snapshot plus any fresh previous-day
// interval that crosses the selected midnight, shown whole, and only while the
// previous day is trusted. Emitted green gaps are the complement of the known
// selected-day intervals clipped to consecutive local Kyiv midnights: interior
// and trailing gaps need only the selected published schedule, while the
// leading window is emitted only when the previous day is trustworthy. With an
// untrusted previous day the leading window stays unmarked because it starts
// before any known selected-day schedule bound and an unknown previous-day
// interval may reach into it. Green never means measured supply and never
// proves the absence of an unknown previous-day outage.
func (r *Resolver) Day(snapshots []model.Snapshot, queue model.QueueKey, label string) DayView {
	view, _ := r.resolveDay(snapshots, queue, label)
	return view
}

// Current resolves the schedule state covering the resolver's clock from the
// same day resolution as Day. It selects the current definite and possible
// segments, reports a current power gap as ClearCovered — schedule coverage
// rather than measured supply — and never sets the next fields, so /now shows
// no later interval.
func (r *Resolver) Current(snapshots []model.Snapshot, queue model.QueueKey) NowView {
	day, timeline := r.resolveDay(snapshots, queue, r.TodayLabel())
	now := NowView{
		Queue:              day.Queue,
		Region:             day.Region,
		Operator:           day.Operator,
		Source:             day.Source,
		Label:              day.Label,
		State:              day.State,
		Stale:              day.Stale,
		UnavailableReason:  day.UnavailableReason,
		PreviousDayCovered: day.PreviousDayCovered,
		ExplicitCoverage:   day.ExplicitCoverage,
		CoverageUnknown:    day.CoverageUnknown,
		Snapshot:           day.Snapshot,
	}
	for _, entry := range timeline {
		if entry.segment.Position != PositionCurrent {
			continue
		}
		switch {
		case entry.segment.Kind == DaySegmentPowerGap:
			now.ClearCovered = true
		case entry.segment.Certainty == model.CertaintyPossible:
			if now.PossibleCurrent == nil {
				converted := entry.intervalView()
				now.PossibleCurrent = &converted
			}
		default:
			if now.Current == nil {
				converted := entry.intervalView()
				now.Current = &converted
			}
		}
	}
	return now
}

// resolveDay resolves one literal date label into the day view plus its timed
// timeline, so Current can select the segment covering the resolver's clock
// from the same resolution Day renders without reparsing local labels.
func (r *Resolver) resolveDay(snapshots []model.Snapshot, queue model.QueueKey, label string) (DayView, []timedSegment) {
	now := r.clock.Now()
	snap, ok := latestFor(snapshots, queue, label)
	view := DayView{Queue: queue, Label: label}
	if ok {
		view.Region = snap.Region
		view.Operator = snap.Operator
		view.Source = snap.Source
		view.UnavailableReason = snap.UnavailableReason
		view.Snapshot = snap.Ref()
	}
	state, stale := resolvedState(snap, ok)
	cov, explicit, covValid := effectiveCoverage(snap)
	view.ExplicitCoverage = explicit
	if explicit {
		if !covValid {
			state, stale = model.StateUnknown, false
			view.CoverageUnknown = true
		} else if state == model.StateNoScheduledOutages {
			// Explicit coverage has no known all-clear atom; clearance-only
			// evidence never becomes no_scheduled_outages.
			state = model.StateUnknown
			view.CoverageUnknown = true
		} else {
			view.CoverageUnknown = cov.HasUnknownOrClearance()
		}
	}
	view.State = state
	view.Stale = stale
	if explicit && !covValid {
		return view, nil
	}

	// Coverage of the previous Kyiv day is projected before the state early
	// return so published-empty and unpublished days still distinguish a
	// trustworthy previous day from a missing or unusable one. The previous
	// day is selected only from the same source as the selected today snapshot.
	previousSnap, previousScheduled, previousTrusted := r.previousDay(func(label string) (model.Snapshot, bool) {
		return latestForSource(snapshots, queue, label, snap.Source)
	}, label)
	view.PreviousDayCovered = previousTrusted

	// A published-empty day carries no timeline of its own and keeps its
	// explicit no-outage state, but a trusted previous day can still hold an
	// interval crossing into it. Stale, unknown, and unpublished days present
	// no cached intervals at all.
	if state != model.StateScheduled && state != model.StateNoScheduledOutages {
		return view, nil
	}

	dayStart := r.midnight(label)
	dayEnd := r.midnight(r.shiftLabel(label, 1))
	var selected []model.Interval
	if state == model.StateScheduled {
		selected = overlappingIntervals(snap.Intervals, dayStart, dayEnd)
	}
	if explicit {
		selected = filterVerifiedIntervals(selected, cov, dayStart, dayEnd, r.kyiv)
	}
	var crossing []model.Interval
	if previousScheduled {
		prevCov, prevExplicit, prevValid := effectiveCoverage(previousSnap)
		prevStart := r.midnight(r.shiftLabel(label, -1))
		prevEnd := dayStart
		for _, iv := range previousSnap.Intervals {
			if !iv.Start.After(dayStart) && iv.End.After(dayStart) {
				if prevExplicit {
					if !prevValid || !intervalSupported(iv, prevCov, prevStart, prevEnd, r.kyiv) {
						continue
					}
				}
				crossing = append(crossing, iv)
			}
		}
	}

	// A published-empty day without a crossing keeps no timeline: the green
	// complement of an empty union would claim the whole day, which the
	// renderer owns as the explicit no-outage sentence instead.
	if !explicit && state != model.StateScheduled && len(crossing) == 0 {
		return view, nil
	}
	if explicit && len(selected) == 0 && len(crossing) == 0 {
		// No verified interval survives the explicit partition; fail closed to
		// unknown rather than fabricate a clear or outage claim.
		state = model.StateUnknown
		view.State = state
		view.CoverageUnknown = true
		return view, nil
	}

	timeline := outageSegments(selected, now, r.kyiv, snap.Ref())
	timeline = append(timeline, outageSegments(crossing, now, r.kyiv, previousSnap.Ref())...)
	if explicit {
		timeline = append(timeline, unknownSegments(cov, dayStart, now, r.kyiv, snap.Ref())...)
	} else {
		union := make([]model.Interval, 0, len(selected)+len(crossing))
		union = append(union, selected...)
		union = append(union, crossing...)
		timeline = append(timeline, gapSegments(union, dayStart, dayEnd, now, r.kyiv, previousTrusted, snap.Ref())...)
	}
	sortTimeline(timeline)
	view.Segments = make([]DaySegment, 0, len(timeline))
	for _, entry := range timeline {
		view.Segments = append(view.Segments, entry.segment)
	}
	return view, timeline
}

// previousDay projects the previous Kyiv day's coverage: only a trustworthy
// publication (fresh with usable intervals or an explicit no-outage day)
// counts. It also reports whether that day is scheduled, so crossing
// intervals can be collected from its snapshot.
func (r *Resolver) previousDay(selectSnapshot func(label string) (model.Snapshot, bool), label string) (previous model.Snapshot, scheduled bool, covered bool) {
	previousSnap, previousOK := selectSnapshot(r.shiftLabel(label, -1))
	previousState, _ := resolvedState(previousSnap, previousOK)
	if previousOK {
		if cov, explicit, valid := effectiveCoverage(previousSnap); explicit {
			if !valid {
				return previousSnap, false, false
			}
			if cov.HasUnknownOrClearance() {
				covered = false
			}
		}
	}
	scheduled = previousState == model.StateScheduled
	covered = scheduled || previousState == model.StateNoScheduledOutages
	if previousOK {
		if cov, explicit, valid := effectiveCoverage(previousSnap); explicit {
			if !valid || cov.HasUnknownOrClearance() || previousState == model.StateNoScheduledOutages {
				covered = false
			}
		}
	}
	return previousSnap, scheduled, covered
}

func (r *Resolver) nowFor(snapshots []model.Snapshot, queue model.QueueKey, label string) NowView {
	return r.nowSelected(func(label string) (model.Snapshot, bool) {
		return latestFor(snapshots, queue, label)
	}, queue, label)
}

// nowScoped resolves a queue whose snapshot selection is limited to one region
// and operator, as in a region-wide summary where sibling operators publish the
// same queue key.
func (r *Resolver) nowScoped(snapshots []model.Snapshot, region model.RegionID, operator model.OperatorID, queue model.QueueKey, label string) NowView {
	return r.nowSelected(func(label string) (model.Snapshot, bool) {
		return latestForScoped(snapshots, region, operator, queue, label)
	}, queue, label)
}

func (r *Resolver) nowSelected(selectSnapshot func(label string) (model.Snapshot, bool), queue model.QueueKey, label string) NowView {
	now := r.clock.Now()
	view := NowView{Queue: queue, Label: label}

	todaySnap, todayOK := selectSnapshot(label)
	if todayOK {
		view.Region = todaySnap.Region
		view.Operator = todaySnap.Operator
		view.Source = todaySnap.Source
		view.UnavailableReason = todaySnap.UnavailableReason
		view.Snapshot = todaySnap.Ref()
	}
	state, stale := resolvedState(todaySnap, todayOK)
	cov, explicit, covValid := effectiveCoverage(todaySnap)
	view.ExplicitCoverage = explicit
	if explicit {
		if !covValid {
			state, stale = model.StateUnknown, false
			view.CoverageUnknown = true
		} else if state == model.StateNoScheduledOutages {
			state = model.StateUnknown
			view.CoverageUnknown = true
		} else {
			view.CoverageUnknown = cov.HasUnknownOrClearance()
		}
	}
	view.State = state
	view.Stale = stale
	if explicit && !covValid {
		return view
	}

	// Coverage of the previous Kyiv day is projected from the same selected
	// source already loaded, so another source can never fill yesterday.
	previousSnap, previousScheduled, previousCovered := r.previousDay(func(label string) (model.Snapshot, bool) {
		return latestForSource(r.snapshotsForSelection(selectSnapshot, label), queue, label, todaySnap.Source)
	}, label)
	view.PreviousDayCovered = previousCovered

	// Unknown or stale today data means no current or upcoming schedule is
	// trustworthy; cached intervals are deliberately not presented.
	if state == model.StateUnknown {
		return view
	}

	var todayIntervals []model.Interval
	if state == model.StateScheduled {
		todayIntervals = todaySnap.Intervals
		if explicit {
			dayStart := r.midnight(label)
			dayEnd := r.midnight(r.shiftLabel(label, 1))
			todayIntervals = filterVerifiedIntervals(overlappingIntervals(todayIntervals, dayStart, dayEnd), cov, dayStart, dayEnd, r.kyiv)
		}
	}

	// An interval labelled yesterday can still be running after Kyiv midnight,
	// but only from the same selected source and verified by its coverage.
	var previousIntervals []model.Interval
	if previousScheduled {
		prevCov, prevExplicit, prevValid := effectiveCoverage(previousSnap)
		prevStart := r.midnight(r.shiftLabel(label, -1))
		prevEnd := r.midnight(label)
		for _, iv := range previousSnap.Intervals {
			if !iv.Start.After(prevEnd) && iv.End.After(prevEnd) {
				if prevExplicit {
					if !prevValid || !intervalSupported(iv, prevCov, prevStart, prevEnd, r.kyiv) {
						continue
					}
				}
				previousIntervals = append(previousIntervals, iv)
			}
		}
	}

	var currentPool []IntervalView
	if len(todayIntervals) > 0 {
		currentPool = append(currentPool, renderIntervals(todayIntervals, now, r.kyiv, todaySnap.Ref())...)
	}
	if len(previousIntervals) > 0 {
		currentPool = append(currentPool, renderIntervals(previousIntervals, now, r.kyiv, previousSnap.Ref())...)
	}

	view.Current = firstWhere(currentPool, func(v IntervalView) bool {
		return v.Position == PositionCurrent && !v.Possible()
	})
	view.PossibleCurrent = firstWhere(currentPool, func(v IntervalView) bool {
		return v.Position == PositionCurrent && v.Possible()
	})

	upcoming := renderIntervals(todayIntervals, now, r.kyiv, todaySnap.Ref())
	view.Next = earliestStarting(upcoming, now, false)
	view.NextPossible = earliestStarting(upcoming, now, true)
	if explicit && view.Current == nil && view.PossibleCurrent == nil && !view.CoverageUnknown {
		view.CoverageUnknown = true
	}
	return view
}

// RegionSummary resolves the current status of every provided queue in a
// region, grouping queues by operator. Queues without a publication are kept
// and reported with their unpublished or unknown state.
func (r *Resolver) RegionSummary(snapshots []model.Snapshot, region model.RegionID, queues []QueueRef) RegionSummary {
	label := r.TodayLabel()
	summary := RegionSummary{Region: region, Label: label}

	byOperator := make(map[model.OperatorID][]NowView)
	for _, ref := range queues {
		view := r.nowScoped(snapshots, region, ref.Operator, ref.Queue, label)
		view.Region = region
		view.Operator = ref.Operator
		byOperator[ref.Operator] = append(byOperator[ref.Operator], view)
	}

	operators := make([]string, 0, len(byOperator))
	for operator := range byOperator {
		operators = append(operators, string(operator))
	}
	sort.Strings(operators)
	for _, operator := range operators {
		key := model.OperatorID(operator)
		queues := byOperator[key]
		sort.Slice(queues, func(i, j int) bool { return queues[i].Queue < queues[j].Queue })
		summary.Groups = append(summary.Groups, OperatorGroup{Operator: key, Queues: queues})
	}
	return summary
}

// resolvedState maps a snapshot to exactly one canonical state. Missing
// publications are unpublished; stale or malformed scheduled data is unknown.
func resolvedState(snap model.Snapshot, ok bool) (model.PublicationState, bool) {
	if !ok {
		return model.StateUnpublished, false
	}
	if snap.Stale {
		return model.StateUnknown, true
	}
	if !snap.State.Valid() {
		return model.StateUnknown, false
	}
	if snap.State == model.StateScheduled && len(snap.Intervals) == 0 {
		return model.StateUnknown, false
	}
	return snap.State, false
}

// latestFor selects the newest snapshot for one queue and literal label.
func latestFor(snapshots []model.Snapshot, queue model.QueueKey, label string) (model.Snapshot, bool) {
	var best model.Snapshot
	found := false
	for _, snap := range snapshots {
		if snap.Queue != queue || snap.DateLabel != label {
			continue
		}
		if !found || newer(snap, best) {
			best = snap
			found = true
		}
	}
	return best, found
}

// latestForScoped selects the newest snapshot for one queue and literal label
// within one region and operator, so a sibling operator publishing the same
// queue key can never supply another queue's status.
func latestForScoped(snapshots []model.Snapshot, region model.RegionID, operator model.OperatorID, queue model.QueueKey, label string) (model.Snapshot, bool) {
	var best model.Snapshot
	found := false
	for _, snap := range snapshots {
		if snap.Region != region || snap.Operator != operator || snap.Queue != queue || snap.DateLabel != label {
			continue
		}
		if !found || newer(snap, best) {
			best = snap
			found = true
		}
	}
	return best, found
}

func newer(a, b model.Snapshot) bool {
	if !a.Provenance.FetchedAt.Equal(b.Provenance.FetchedAt) {
		return a.Provenance.FetchedAt.After(b.Provenance.FetchedAt)
	}
	if !a.Provenance.PublishedAt.Equal(b.Provenance.PublishedAt) {
		return a.Provenance.PublishedAt.After(b.Provenance.PublishedAt)
	}
	return a.ID > b.ID
}

// renderIntervals returns sorted interval views with Kyiv local labels and
// relative positions. Ordering follows the schedule, not the payload order.
func renderIntervals(intervals []model.Interval, now time.Time, kyiv *time.Location, ref model.SnapshotRef) []IntervalView {
	views := make([]IntervalView, 0, len(intervals))
	for _, iv := range intervals {
		views = append(views, IntervalView{
			Interval:   iv,
			StartLocal: iv.Start.In(kyiv).Format(timeLayout),
			EndLocal:   iv.End.In(kyiv).Format(timeLayout),
			Position:   positionOf(iv, now),
			Snapshot:   ref,
		})
	}
	sort.Slice(views, func(i, j int) bool {
		if !views[i].Start.Equal(views[j].Start) {
			return views[i].Start.Before(views[j].Start)
		}
		if !views[i].End.Equal(views[j].End) {
			return views[i].End.Before(views[j].End)
		}
		return views[i].Certainty < views[j].Certainty
	})
	return views
}

func positionOf(iv model.Interval, now time.Time) Position {
	return positionFor(iv.Start, iv.End, now)
}

func positionFor(start, end, now time.Time) Position {
	if now.Before(start) {
		return PositionUpcoming
	}
	if !now.Before(end) {
		return PositionPast
	}
	return PositionCurrent
}

// midnight returns the start of the literal Kyiv date label.
func (r *Resolver) midnight(label string) time.Time {
	day, err := time.ParseInLocation(dateLayout, label, r.kyiv)
	if err != nil {
		return time.Time{}
	}
	return time.Date(day.Year(), day.Month(), day.Day(), 0, 0, 0, 0, r.kyiv)
}

// overlappingIntervals keeps only intervals that overlap the half-open local
// day, so a payload anomaly cannot leak a neighbouring day into the timeline.
func overlappingIntervals(intervals []model.Interval, dayStart, dayEnd time.Time) []model.Interval {
	kept := make([]model.Interval, 0, len(intervals))
	for _, iv := range intervals {
		if iv.End.After(dayStart) && iv.Start.Before(dayEnd) {
			kept = append(kept, iv)
		}
	}
	return kept
}

// timedSegment pairs a rendered segment with its absolute boundaries so the
// full timeline can be ordered chronologically, including previous-day
// intervals that start before the selected local midnight.
type timedSegment struct {
	segment DaySegment
	start   time.Time
	end     time.Time
}

func newTimedSegment(kind DaySegmentKind, certainty model.Certainty, start, end, now time.Time, kyiv *time.Location, ref model.SnapshotRef) timedSegment {
	return timedSegment{
		segment: DaySegment{
			Kind:       kind,
			StartLocal: start.In(kyiv).Format(timeLayout),
			EndLocal:   end.In(kyiv).Format(timeLayout),
			Certainty:  certainty,
			Position:   positionFor(start, end, now),
			Snapshot:   ref,
		},
		start: start,
		end:   end,
	}
}

// intervalView renders the timed segment as an interval view with its
// absolute boundaries, local labels, and supplying snapshot.
func (t timedSegment) intervalView() IntervalView {
	return IntervalView{
		Interval: model.Interval{
			Start:     t.start,
			End:       t.end,
			Certainty: t.segment.Certainty,
		},
		StartLocal: t.segment.StartLocal,
		EndLocal:   t.segment.EndLocal,
		Position:   t.segment.Position,
		Snapshot:   t.segment.Snapshot,
	}
}

// outageSegments renders outage intervals whole, without clipping their labels.
func outageSegments(intervals []model.Interval, now time.Time, kyiv *time.Location, ref model.SnapshotRef) []timedSegment {
	segments := make([]timedSegment, 0, len(intervals))
	for _, iv := range intervals {
		segments = append(segments, newTimedSegment(DaySegmentOutage, iv.Certainty, iv.Start, iv.End, now, kyiv, ref))
	}
	return segments
}

// gapSegments derives green windows from the absolute-time union of the
// known selected-day outage intervals clipped to consecutive local Kyiv
// midnights. Adjacent or overlapping intervals merge, so they can never create
// a zero-width gap. includeLeading controls whether the complement from
// dayStart is emitted: when it is false and the union is non-empty, the cursor
// starts at the first merged occupied span, so gaps still appear after every
// known interval while the leading window stays unmarked. With an empty union
// and includeLeading false nothing is emitted. The emitted windows are the
// complement of the known selected-day schedule only; they are not measured
// supply and do not establish that an unknown previous-day interval cannot
// overlap them.
func gapSegments(intervals []model.Interval, dayStart, dayEnd time.Time, now time.Time, kyiv *time.Location, includeLeading bool, ref model.SnapshotRef) []timedSegment {
	type span struct{ start, end time.Time }
	spans := make([]span, 0, len(intervals))
	for _, iv := range intervals {
		start := iv.Start
		if start.Before(dayStart) {
			start = dayStart
		}
		end := iv.End
		if end.After(dayEnd) {
			end = dayEnd
		}
		if end.After(start) {
			spans = append(spans, span{start: start, end: end})
		}
	}
	sort.Slice(spans, func(i, j int) bool {
		if !spans[i].start.Equal(spans[j].start) {
			return spans[i].start.Before(spans[j].start)
		}
		return spans[i].end.Before(spans[j].end)
	})
	merged := spans[:0]
	for _, current := range spans {
		if len(merged) > 0 && !current.start.After(merged[len(merged)-1].end) {
			if current.end.After(merged[len(merged)-1].end) {
				merged[len(merged)-1].end = current.end
			}
			continue
		}
		merged = append(merged, current)
	}

	if !includeLeading && len(merged) == 0 {
		return nil
	}
	var gaps []timedSegment
	cursor := dayStart
	if !includeLeading {
		cursor = merged[0].start
	}
	for _, occupied := range merged {
		if occupied.start.After(cursor) {
			gaps = append(gaps, newTimedSegment(DaySegmentPowerGap, "", cursor, occupied.start, now, kyiv, ref))
		}
		if occupied.end.After(cursor) {
			cursor = occupied.end
		}
	}
	if cursor.Before(dayEnd) {
		gaps = append(gaps, newTimedSegment(DaySegmentPowerGap, "", cursor, dayEnd, now, kyiv, ref))
	}
	return gaps
}

func sortTimeline(timeline []timedSegment) {
	sort.Slice(timeline, func(i, j int) bool {
		if !timeline[i].start.Equal(timeline[j].start) {
			return timeline[i].start.Before(timeline[j].start)
		}
		if !timeline[i].end.Equal(timeline[j].end) {
			return timeline[i].end.Before(timeline[j].end)
		}
		if timeline[i].segment.Kind != timeline[j].segment.Kind {
			return timeline[i].segment.Kind < timeline[j].segment.Kind
		}
		return timeline[i].segment.Certainty < timeline[j].segment.Certainty
	})
}

func firstWhere(views []IntervalView, keep func(IntervalView) bool) *IntervalView {
	for i := range views {
		if keep(views[i]) {
			found := views[i]
			return &found
		}
	}
	return nil
}

func earliestStarting(views []IntervalView, now time.Time, possible bool) *IntervalView {
	var best *IntervalView
	for i := range views {
		view := views[i]
		if !view.Start.After(now) {
			continue
		}
		if view.Possible() != possible {
			continue
		}
		if best == nil || view.Start.Before(best.Start) {
			candidate := view
			best = &candidate
		}
	}
	return best
}

// effectiveCoverage classifies explicit coverage for one snapshot. explicit is
// true for Svitlo snapshots and any snapshot carrying a coverage partition;
// valid is false when required coverage is missing or malformed.
func effectiveCoverage(snap model.Snapshot) (cov *model.Coverage, explicit bool, valid bool) {
	if snap.Source == model.SourceID("svitlo") {
		if snap.Coverage == nil || snap.Coverage.Validate() != nil {
			return nil, true, false
		}
		return snap.Coverage, true, true
	}
	if snap.Coverage != nil {
		if snap.Coverage.Validate() != nil {
			return nil, true, false
		}
		return snap.Coverage, true, true
	}
	return nil, false, true
}

func latestForSource(snapshots []model.Snapshot, queue model.QueueKey, label string, source model.SourceID) (model.Snapshot, bool) {
	if source == "" {
		return latestFor(snapshots, queue, label)
	}
	var best model.Snapshot
	found := false
	for _, snap := range snapshots {
		if snap.Queue != queue || snap.DateLabel != label || snap.Source != source {
			continue
		}
		if !found || newer(snap, best) {
			best, found = snap, true
		}
	}
	return best, found
}

// snapshotsForSelection returns the already-loaded snapshots for a label from
// a selection function, then the same source restriction is applied by the
// caller. This keeps previous-day selection on the selected source only.
func (r *Resolver) snapshotsForSelection(selectSnapshot func(label string) (model.Snapshot, bool), label string) []model.Snapshot {
	if snap, ok := selectSnapshot(label); ok {
		return []model.Snapshot{snap}
	}
	return nil
}

func localMinute(dayStart, t time.Time, kyiv *time.Location) (int, bool) {
	if dayStart.IsZero() {
		return 0, false
	}
	start := dayStart.In(kyiv)
	next := time.Date(start.Year(), start.Month(), start.Day()+1, 0, 0, 0, 0, kyiv)
	at := t.In(kyiv)
	if at.Before(start) {
		return 0, false
	}
	if !at.Before(next) {
		if at.Equal(next) {
			return 1440, true
		}
		return 0, false
	}
	return at.Hour()*60 + at.Minute(), true
}

func intervalSupported(iv model.Interval, cov *model.Coverage, dayStart, dayEnd time.Time, kyiv *time.Location) bool {
	if cov == nil {
		return false
	}
	start, ok := localMinute(dayStart, iv.Start, kyiv)
	if !ok {
		if iv.Start.Before(dayStart) {
			start = 0
		} else {
			return false
		}
	}
	end, ok := localMinute(dayStart, iv.End, kyiv)
	if !ok {
		if !iv.End.Before(dayEnd) {
			end = 1440
		} else {
			return false
		}
	}
	if !iv.End.After(dayStart) || !iv.Start.Before(dayEnd) {
		return false
	}
	if start < 0 {
		start = 0
	}
	if end > 1440 {
		end = 1440
	}
	return cov.SupportsInterval(iv.Certainty, start, end)
}

func filterVerifiedIntervals(intervals []model.Interval, cov *model.Coverage, dayStart, dayEnd time.Time, kyiv *time.Location) []model.Interval {
	kept := make([]model.Interval, 0, len(intervals))
	for _, iv := range intervals {
		if intervalSupported(iv, cov, dayStart, dayEnd, kyiv) {
			kept = append(kept, iv)
		}
	}
	return kept
}

func unknownSegments(cov *model.Coverage, dayStart time.Time, now time.Time, kyiv *time.Location, ref model.SnapshotRef) []timedSegment {
	if cov == nil {
		return nil
	}
	segments := make([]timedSegment, 0)
	base := dayStart.In(kyiv)
	atMinute := func(minute int) time.Time {
		return time.Date(base.Year(), base.Month(), base.Day(), 0, minute, 0, 0, kyiv)
	}
	for _, atom := range cov.Atoms {
		if atom.Kind != model.CoverageUnknown && atom.Kind != model.CoverageClearance {
			continue
		}
		seg := newTimedSegment(DaySegmentUnknown, "", atMinute(atom.StartMinute), atMinute(atom.EndMinute), now, kyiv, ref)
		seg.segment.CoverageKind = atom.Kind
		segments = append(segments, seg)
	}
	return segments
}
