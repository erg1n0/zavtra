package offenergy

import (
	"fmt"
	"time"

	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
)

// QueueRow is one payload-local catalogue row. The numeric ID is a join key
// for that fetch only and is never treated as a stable identity.
type QueueRow struct {
	ID   int64
	Name string
	// Enabled is meaningful only for the GAV/SGAV catalogues. It is true when
	// the payload carried exact numeric enabled 1.
	Enabled bool
}

// TimeSeriesRow is one observed half-hour row, expressed as minutes from local
// midnight of the labelled day. EndMinute may be 1440 (terminal 24:00).
type TimeSeriesRow struct {
	ID          int64
	StartMinute int
	EndMinute   int
}

// CellType is one observed schedule marker for a single schedule cell.
type CellType string

const (
	// CellOFF is a definite planned outage cell.
	CellOFF CellType = "OFF"
	// CellProbablyOFF is a possible outage cell.
	CellProbablyOFF CellType = "PROBABLY_OFF"
	// CellPossibleOutage is a possible outage cell published by the official
	// schedule endpoint alongside PROBABLY_OFF.
	CellPossibleOutage CellType = "POSSIBLE_OUTAGE"
	// CellSureOFF is a definite outage for that single scheduled cell only. It
	// never implies a suspension, emergency, or region-wide state.
	CellSureOFF CellType = "SURE_OFF"
)

// Certainty maps a validated cell marker to canonical interval certainty.
func (t CellType) Certainty() (model.Certainty, bool) {
	switch t {
	case CellOFF, CellSureOFF:
		return model.CertaintyDefinite, true
	case CellProbablyOFF, CellPossibleOutage:
		return model.CertaintyPossible, true
	default:
		return "", false
	}
}

// Cell joins one schedule day's queue and time-series IDs.
type Cell struct {
	QueueID      int64
	TimeSeriesID int64
	Type         CellType
}

// Day is one published local schedule day after UTC-to-Europe/Kyiv
// conversion. From is the local midnight instant and To the local 23:59
// instant recorded by the payload. Cells are payload-local joins.
type Day struct {
	Label    string
	From     time.Time
	To       time.Time
	Duration time.Duration
	Cells    []Cell
}

// Catalogue is one validated GAV or SGAV observation. Valid is false whenever
// the endpoint was missing or the payload was malformed; such evidence is
// unknown and never a clear.
type Catalogue struct {
	Kind            CatalogueKind
	Valid           bool
	Problem         string
	Rows            []QueueRow
	Digest          string
	FetchedAt       time.Time
	FirstObservedAt time.Time
}

// Bundle is the typed combination of the five endpoint payloads for one fetch.
type Bundle struct {
	GPV        []QueueRow
	TimeSeries []TimeSeriesRow
	Days       []Day
	GAV        Catalogue
	SGAV       Catalogue
	FetchedAt  time.Time
}

// Result is one fully normalized official payload for the Mykolaiv operator.
type Result struct {
	Source           model.SourceID
	Region           model.RegionID
	Operator         model.OperatorID
	OperatorName     string
	Role             Role
	StructureVersion string
	FetchedAt        time.Time
	Snapshots        []model.Snapshot
	GAV              Catalogue
	SGAV             Catalogue
	Observed         []source.ObservedQueue
	MappingGaps      []string
	Diagnostics      []string
}

// EvidenceState is the per-catalogue or combined emergency evidence state.
type EvidenceState string

const (
	// EvidenceActive is at least one validated active row in a fresh, valid
	// catalogue.
	EvidenceActive EvidenceState = "active"
	// EvidenceClear is both catalogues fresh, valid, and fully inactive.
	EvidenceClear EvidenceState = "clear"
	// EvidenceUnknown fails closed: missing, stale, malformed, duplicate, or
	// unclassified evidence never clears a known emergency.
	EvidenceUnknown EvidenceState = "unknown"
)

// EmergencyEvidence is the combined GAV/SGAV verdict for one fetch. Digest is
// the evidence digest over both catalogues, or empty when evidence is unknown.
type EmergencyEvidence struct {
	State     EvidenceState
	Digest    string
	Reason    string
	GAVState  EvidenceState
	SGAVState EvidenceState
}

// DayObservation identifies one normalized queue/day publication without the
// model snapshot, for health and diagnostics.
type DayObservation struct {
	Queue     model.QueueKey
	DateLabel string
	State     model.PublicationState
	Digest    string
}

func (d Day) String() string {
	return fmt.Sprintf("%s/%s", d.Label, d.Duration)
}
