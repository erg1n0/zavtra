package model

import "fmt"

// CoverageKind classifies one explicit coverage partition atom. Only definite
// and possible atoms are verified outage windows; unknown and clearance atoms
// never establish an all-clear, green status or power-state claim.
type CoverageKind string

const (
	CoverageDefinite  CoverageKind = "definite"
	CoveragePossible  CoverageKind = "possible"
	CoverageUnknown   CoverageKind = "unknown"
	CoverageClearance CoverageKind = "clearance"
)

// CoverageAtom is one maximal ordered interval in local Kyiv wall-clock minutes
// [StartMinute, EndMinute) within one local day [0, 1440).
type CoverageAtom struct {
	Kind        CoverageKind
	StartMinute int
	EndMinute   int
}

// Coverage is a validated, digest-identified explicit day partition. Its zero
// value is invalid; a nil *Coverage on a snapshot means legacy implicit
// coverage, while a Svitlo snapshot requires a valid explicit partition.
type Coverage struct {
	Version int
	Digest  string
	Atoms   []CoverageAtom
}

// Validate checks the complete ordered partition and its atom bounds.
func (c Coverage) Validate() error {
	if len(c.Atoms) < 1 || len(c.Atoms) > 288 {
		return fmt.Errorf("coverage requires 1..288 atoms")
	}
	previous := 0
	for index, atom := range c.Atoms {
		switch atom.Kind {
		case CoverageDefinite, CoveragePossible, CoverageUnknown, CoverageClearance:
		default:
			return fmt.Errorf("coverage atom %d has unknown kind", index)
		}
		if atom.StartMinute < 0 || atom.StartMinute >= 1440 || atom.EndMinute <= atom.StartMinute || atom.EndMinute > 1440 {
			return fmt.Errorf("coverage atom %d has invalid bounds", index)
		}
		if atom.StartMinute != previous {
			return fmt.Errorf("coverage atom %d leaves a gap or overlaps", index)
		}
		previous = atom.EndMinute
	}
	if previous != 1440 {
		return fmt.Errorf("coverage does not end at 24:00")
	}
	return nil
}

// Valid reports whether the coverage is a complete valid partition.
func (c *Coverage) Valid() bool {
	if c == nil {
		return false
	}
	return c.Validate() == nil
}

// HasUnknownOrClearance reports whether any atom is unknown or clearance-only,
// which forbids all-clear, green, complete-day coverage and day-level summary
// claims for the day.
func (c *Coverage) HasUnknownOrClearance() bool {
	if c == nil {
		return true
	}
	for _, atom := range c.Atoms {
		if atom.Kind == CoverageUnknown || atom.Kind == CoverageClearance {
			return true
		}
	}
	return false
}

// FullyCovered reports whether every atom is a verified definite or possible
// outage window (no unknown or clearance atom).
func (c *Coverage) FullyCovered() bool {
	return c != nil && c.Validate() == nil && !c.HasUnknownOrClearance()
}

// SupportsInterval reports whether the interval [startMinute,endMinute) is
// wholly inside coverage atoms of the matching certainty kind. Adjacent
// matching atoms are treated as one covered span.
func (c *Coverage) SupportsInterval(certainty Certainty, startMinute, endMinute int) bool {
	if c == nil || c.Validate() != nil || endMinute <= startMinute || startMinute < 0 || endMinute > 1440 {
		return false
	}
	want := CoverageKind(certainty)
	if want != CoverageDefinite && want != CoveragePossible {
		return false
	}
	cursor := startMinute
	for _, atom := range c.Atoms {
		if atom.EndMinute <= cursor {
			continue
		}
		if atom.StartMinute > cursor {
			return false
		}
		if atom.Kind != want {
			return false
		}
		if atom.EndMinute > cursor {
			cursor = atom.EndMinute
		}
		if cursor >= endMinute {
			return true
		}
	}
	return cursor >= endMinute
}

// UnknownAt reports whether minute falls inside an unknown or clearance atom.
func (c *Coverage) UnknownAt(minute int) bool {
	if c == nil || c.Validate() != nil || minute < 0 || minute >= 1440 {
		return true
	}
	for _, atom := range c.Atoms {
		if minute >= atom.StartMinute && minute < atom.EndMinute {
			return atom.Kind == CoverageUnknown || atom.Kind == CoverageClearance
		}
	}
	return true
}
