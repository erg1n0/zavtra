package alert

import (
	"sort"
	"time"

	"energy-mk/internal/schedule/model"
)

// snapshotIndex selects the newest publications per literal date label. It
// never merges different sources or dates.
type snapshotIndex struct {
	byLabel map[string][]model.Snapshot
}

func newSnapshotIndex(snapshots []model.Snapshot) *snapshotIndex {
	index := &snapshotIndex{byLabel: make(map[string][]model.Snapshot)}
	for _, snapshot := range snapshots {
		index.byLabel[snapshot.DateLabel] = append(index.byLabel[snapshot.DateLabel], snapshot)
	}
	for label := range index.byLabel {
		list := index.byLabel[label]
		sort.SliceStable(list, func(i, j int) bool {
			return snapshotNewer(list[i], list[j])
		})
		index.byLabel[label] = list
	}
	return index
}

func snapshotNewer(a, b model.Snapshot) bool {
	if !a.Provenance.FetchedAt.Equal(b.Provenance.FetchedAt) {
		return a.Provenance.FetchedAt.After(b.Provenance.FetchedAt)
	}
	if !a.Provenance.PublishedAt.Equal(b.Provenance.PublishedAt) {
		return a.Provenance.PublishedAt.After(b.Provenance.PublishedAt)
	}
	return a.ID > b.ID
}

// latest returns the newest snapshot for a label.
func (i *snapshotIndex) latest(label string) (model.Snapshot, bool) {
	list := i.byLabel[label]
	if len(list) == 0 {
		return model.Snapshot{}, false
	}
	return list[0], true
}

// previous returns the publication immediately before the latest one.
func (i *snapshotIndex) previous(label string) (model.Snapshot, bool) {
	list := i.byLabel[label]
	if len(list) < 2 {
		return model.Snapshot{}, false
	}
	return list[1], true
}

// stateForLabel reports the publication state governing an intent scoped to
// the label and whether that data is current.
func (i *snapshotIndex) stateForLabel(label string) (model.PublicationState, bool) {
	snapshot, ok := i.latest(label)
	if !ok {
		return model.StateUnpublished, true
	}
	if snapshot.Stale {
		return model.StateUnknown, false
	}
	if !snapshot.State.Valid() {
		return model.StateUnknown, false
	}
	return snapshot.State, snapshot.State != model.StateUnknown
}

// observedInterval is an interval from the latest fresh publication of its
// label, together with the publication it came from.
type observedInterval struct {
	interval model.Interval
	snapshot model.Snapshot
}

// observed collects every interval from the latest fresh, published snapshot of
// the yesterday, today, and tomorrow labels.
func (i *snapshotIndex) observed(kyiv *time.Location, today string) map[string]observedInterval {
	labels := []string{
		shiftLabel(today, -1, kyiv),
		today,
		shiftLabel(today, 1, kyiv),
	}
	out := make(map[string]observedInterval)
	for _, label := range labels {
		snapshot, ok := i.latest(label)
		if !ok || !freshData(snapshot) || snapshot.State != model.StateScheduled {
			continue
		}
		for _, interval := range snapshot.Intervals {
			if _, exists := out[interval.ID]; exists {
				continue
			}
			out[interval.ID] = observedInterval{interval: interval, snapshot: snapshot}
		}
	}
	return out
}

// sortedIntervalIDs returns observed interval identities in schedule order.
func sortedIntervalIDs(observed map[string]observedInterval) []string {
	ids := make([]string, 0, len(observed))
	for id := range observed {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(a, b int) bool {
		left := observed[ids[a]].interval
		right := observed[ids[b]].interval
		if !left.Start.Equal(right.Start) {
			return left.Start.Before(right.Start)
		}
		if !left.End.Equal(right.End) {
			return left.End.Before(right.End)
		}
		return ids[a] < ids[b]
	})
	return ids
}

// freshData reports whether the snapshot is current, published, and usable for
// notifications.
func freshData(snapshot model.Snapshot) bool {
	if snapshot.Stale {
		return false
	}
	return snapshot.State == model.StateScheduled || snapshot.State == model.StateNoScheduledOutages
}

// isPublished reports whether the snapshot carries a publication, regardless of
// its age.
func isPublished(snapshot model.Snapshot) bool {
	return snapshot.State == model.StateScheduled || snapshot.State == model.StateNoScheduledOutages
}

// dateLabel renders the literal Kyiv calendar date of t.
func dateLabel(t time.Time, kyiv *time.Location) string {
	return t.In(kyiv).Format("2006-01-02")
}

// shiftLabel moves a literal YYYY-MM-DD label by a calendar-day count.
func shiftLabel(label string, days int, kyiv *time.Location) string {
	day, err := time.ParseInLocation("2006-01-02", label, kyiv)
	if err != nil {
		return label
	}
	return time.Date(day.Year(), day.Month(), day.Day()+days, 0, 0, 0, 0, kyiv).Format("2006-01-02")
}
