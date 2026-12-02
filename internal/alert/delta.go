package alert

import (
	"sort"

	"energy-mk/internal/schedule/model"
	"energy-mk/internal/schedule/status"
)

// WindowEdit is one semantic schedule edit produced by the exact, batch-local
// window delta. It never uses positional pairing: a Previous and Current pair
// only when they are the same range (a certainty change) or when they share an
// unambiguous start or end boundary (a moved window).
type WindowEdit struct {
	// Kind is added, removed, rescheduled (moved), or certainty.
	Kind status.ChangeKind
	// Previous is the window in the older revision. It is nil for an
	// addition.
	Previous *model.Interval
	// Current is the window in the newer revision. It is nil for a removal.
	Current *model.Interval
}

// windowRange keys exact matching by wall-clock instants, not by time.Time
// struct identity, which also carries location pointers and monotonic data.
type windowRange struct {
	start int64
	end   int64
}

func rangeOf(iv model.Interval) windowRange {
	return windowRange{start: iv.Start.UnixNano(), end: iv.End.UnixNano()}
}

// DiffWindows compares two window sets of the same full scope stream using
// exact (start, end) matching and certainty comparison. Identical tuples
// produce no edit. Same-range certainty differences produce one certainty
// edit. A leftover removal pairs with a leftover addition only through a
// mutually unique shared start or end boundary; all other leftovers stay
// standalone. The result is deterministic and chronological.
func DiffWindows(previous, current []model.Interval) []WindowEdit {
	prev := sortedWindows(previous)
	cur := sortedWindows(current)

	usedPrev := make([]bool, len(prev))
	usedCur := make([]bool, len(cur))

	byRange := make(map[windowRange][]int, len(cur))
	for i, iv := range cur {
		key := rangeOf(iv)
		byRange[key] = append(byRange[key], i)
	}

	edits := make([]WindowEdit, 0, len(prev)+len(cur))
	for pi, old := range prev {
		list := byRange[rangeOf(old)]
		matched := -1
		for _, ci := range list {
			if !usedCur[ci] {
				matched = ci
				break
			}
		}
		if matched < 0 {
			continue
		}
		usedPrev[pi] = true
		usedCur[matched] = true
		if cur[matched].Certainty != old.Certainty {
			edits = append(edits, WindowEdit{
				Kind:     status.ChangeCertainty,
				Previous: windowCopy(old),
				Current:  windowCopy(cur[matched]),
			})
		}
	}

	remainingPrev := indicesOf(usedPrev)
	remainingCur := indicesOf(usedCur)

	// Count boundary candidates in both directions; only a mutually unique
	// pair is unambiguous.
	prevCandidates := make([][]int, len(prev))
	curCandidates := make([][]int, len(cur))
	for _, pi := range remainingPrev {
		for _, ci := range remainingCur {
			if sharesBoundary(prev[pi], cur[ci]) {
				prevCandidates[pi] = append(prevCandidates[pi], ci)
				curCandidates[ci] = append(curCandidates[ci], pi)
			}
		}
	}
	for _, pi := range remainingPrev {
		if usedPrev[pi] || len(prevCandidates[pi]) != 1 {
			continue
		}
		ci := prevCandidates[pi][0]
		if usedCur[ci] || len(curCandidates[ci]) != 1 {
			continue
		}
		usedPrev[pi] = true
		usedCur[ci] = true
		edits = append(edits, WindowEdit{
			Kind:     status.ChangeRescheduled,
			Previous: windowCopy(prev[pi]),
			Current:  windowCopy(cur[ci]),
		})
	}

	for _, pi := range remainingPrev {
		if usedPrev[pi] {
			continue
		}
		edits = append(edits, WindowEdit{Kind: status.ChangeRemoved, Previous: windowCopy(prev[pi])})
	}
	for _, ci := range remainingCur {
		if usedCur[ci] {
			continue
		}
		edits = append(edits, WindowEdit{Kind: status.ChangeAdded, Current: windowCopy(cur[ci])})
	}

	sort.Slice(edits, func(i, j int) bool {
		left := editWindow(edits[i])
		right := editWindow(edits[j])
		if !left.Start.Equal(right.Start) {
			return left.Start.Before(right.Start)
		}
		if !left.End.Equal(right.End) {
			return left.End.Before(right.End)
		}
		return edits[i].Kind < edits[j].Kind
	})
	return edits
}

func sharesBoundary(a, b model.Interval) bool {
	return a.Start.Equal(b.Start) || a.End.Equal(b.End)
}

func editWindow(edit WindowEdit) model.Interval {
	if edit.Current != nil {
		return *edit.Current
	}
	return *edit.Previous
}

func sortedWindows(windows []model.Interval) []model.Interval {
	sorted := append([]model.Interval(nil), windows...)
	sort.Slice(sorted, func(i, j int) bool {
		if !sorted[i].Start.Equal(sorted[j].Start) {
			return sorted[i].Start.Before(sorted[j].Start)
		}
		if !sorted[i].End.Equal(sorted[j].End) {
			return sorted[i].End.Before(sorted[j].End)
		}
		return sorted[i].Certainty < sorted[j].Certainty
	})
	return sorted
}

func indicesOf(used []bool) []int {
	out := make([]int, 0, len(used))
	for i, skip := range used {
		if !skip {
			out = append(out, i)
		}
	}
	return out
}

func windowCopy(iv model.Interval) *model.Interval {
	copied := iv
	return &copied
}
