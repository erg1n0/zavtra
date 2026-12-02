package status

import (
	"sort"
	"strings"
	"time"

	"energy-mk/internal/schedule/model"
)

// ChangeKind classifies one semantic schedule revision.
type ChangeKind string

const (
	// ChangeAdded marks an interval present in the new publication only.
	ChangeAdded ChangeKind = "added"
	// ChangeRemoved marks an interval missing from the new publication.
	ChangeRemoved ChangeKind = "removed"
	// ChangeRescheduled marks an interval whose boundaries moved.
	ChangeRescheduled ChangeKind = "rescheduled"
	// ChangeCertainty marks an interval whose certainty changed without its
	// boundaries moving.
	ChangeCertainty ChangeKind = "certainty"
)

// Change is one semantic difference between two publications of the same
// queue and literal date. Its ID is deterministic for the revision content so
// downstream notifications can use it as a deduplication key. Ordering-only
// differences never produce a Change.
type Change struct {
	ID        string
	Kind      ChangeKind
	Queue     model.QueueKey
	DateLabel string
	// Previous is the old interval for removed, rescheduled, and certainty
	// changes.
	Previous *model.Interval
	// Interval is the new interval for added, rescheduled, and certainty
	// changes.
	Interval *model.Interval
}

// Diff compares two publications for the same queue and date and reports
// semantic changes. Unpublished, unknown, or stale current data yields no
// changes because no revision can be trusted from it. Ordering is ignored.
func Diff(previous, current model.Snapshot) []Change {
	if previous.Queue != current.Queue || previous.DateLabel != current.DateLabel {
		return nil
	}
	if previous.Stale || current.Stale {
		return nil
	}
	switch current.State {
	case model.StateScheduled:
	case model.StateNoScheduledOutages:
		// An explicit empty publication cancels everything previously planned.
	default:
		return nil
	}
	if current.State == model.StateScheduled && len(current.Intervals) == 0 {
		return nil
	}

	var oldIntervals []model.Interval
	if previous.State == model.StateScheduled {
		oldIntervals = previous.Intervals
	}

	queue := current.Queue
	label := current.DateLabel

	oldByKey := make(map[string]model.Interval, len(oldIntervals))
	for _, iv := range oldIntervals {
		key := intervalKey(iv)
		if _, exists := oldByKey[key]; !exists {
			oldByKey[key] = iv
		}
	}
	newByKey := make(map[string]model.Interval, len(current.Intervals))
	for _, iv := range current.Intervals {
		key := intervalKey(iv)
		if _, exists := newByKey[key]; !exists {
			newByKey[key] = iv
		}
	}

	keys := make([]string, 0, len(oldByKey)+len(newByKey))
	for key := range oldByKey {
		keys = append(keys, key)
	}
	for key := range newByKey {
		if _, exists := oldByKey[key]; !exists {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)

	var changes []Change
	var oldOnly, newOnly []model.Interval
	for _, key := range keys {
		oldIV, inOld := oldByKey[key]
		newIV, inNew := newByKey[key]
		switch {
		case inOld && inNew:
			if oldIV.Certainty == newIV.Certainty {
				continue
			}
			prev := oldIV
			next := newIV
			changes = append(changes, Change{
				ID:        changeIdentity(ChangeCertainty, queue, label, &prev, &next),
				Kind:      ChangeCertainty,
				Queue:     queue,
				DateLabel: label,
				Previous:  &prev,
				Interval:  &next,
			})
		case inOld:
			oldOnly = append(oldOnly, oldIV)
		default:
			newOnly = append(newOnly, newIV)
		}
	}

	sortIntervals(oldOnly)
	sortIntervals(newOnly)

	// Remaining intervals pair positionally into rescheduled changes; the
	// surplus on either side is an addition or a removal.
	paired := len(oldOnly)
	if len(newOnly) < paired {
		paired = len(newOnly)
	}
	for i := range paired {
		prev := oldOnly[i]
		next := newOnly[i]
		changes = append(changes, Change{
			ID:        changeIdentity(ChangeRescheduled, queue, label, &prev, &next),
			Kind:      ChangeRescheduled,
			Queue:     queue,
			DateLabel: label,
			Previous:  &prev,
			Interval:  &next,
		})
	}
	for _, oldIV := range oldOnly[paired:] {
		prev := oldIV
		changes = append(changes, Change{
			ID:        changeIdentity(ChangeRemoved, queue, label, &prev, nil),
			Kind:      ChangeRemoved,
			Queue:     queue,
			DateLabel: label,
			Previous:  &prev,
		})
	}
	for _, newIV := range newOnly[paired:] {
		next := newIV
		changes = append(changes, Change{
			ID:        changeIdentity(ChangeAdded, queue, label, nil, &next),
			Kind:      ChangeAdded,
			Queue:     queue,
			DateLabel: label,
			Interval:  &next,
		})
	}

	sort.Slice(changes, func(i, j int) bool {
		left, right := changeStart(changes[i]), changeStart(changes[j])
		if !left.Equal(right) {
			return left.Before(right)
		}
		return changes[i].ID < changes[j].ID
	})
	return changes
}

func intervalKey(iv model.Interval) string {
	return strings.Join([]string{
		string(iv.Queue),
		iv.DateLabel,
		iv.Start.UTC().Format(time.RFC3339Nano),
		iv.End.UTC().Format(time.RFC3339Nano),
	}, "|")
}

func sortIntervals(intervals []model.Interval) {
	sort.Slice(intervals, func(i, j int) bool {
		if !intervals[i].Start.Equal(intervals[j].Start) {
			return intervals[i].Start.Before(intervals[j].Start)
		}
		if !intervals[i].End.Equal(intervals[j].End) {
			return intervals[i].End.Before(intervals[j].End)
		}
		return intervals[i].Certainty < intervals[j].Certainty
	})
}

// changeIdentity builds a deterministic key from the semantic content of a
// change. It never includes snapshot IDs, fetch times, or the caller's
// ordering, so recomputing the same revision yields the same identity.
func changeIdentity(kind ChangeKind, queue model.QueueKey, label string, previous, next *model.Interval) string {
	parts := []string{string(kind), string(queue), label}
	appendInterval := func(iv *model.Interval) {
		if iv == nil {
			parts = append(parts, "-", "-", "-")
			return
		}
		parts = append(parts,
			iv.Start.UTC().Format(time.RFC3339Nano),
			iv.End.UTC().Format(time.RFC3339Nano),
			string(iv.Certainty),
		)
	}
	appendInterval(previous)
	appendInterval(next)
	return "chg:" + strings.Join(parts, "|")
}

func changeStart(change Change) time.Time {
	if change.Interval != nil {
		return change.Interval.Start
	}
	if change.Previous != nil {
		return change.Previous.Start
	}
	return time.Time{}
}
