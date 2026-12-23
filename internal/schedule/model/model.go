// Package model defines the canonical, source-independent schedule types.
// Values are advisorily derived from published schedules, never from measured
// household power.
package model

import (
	"fmt"
	"time"
)

// SourceID identifies a schedule source plugin.
type SourceID string

// RegionID identifies a declared region from the registry.
type RegionID string

// OperatorID identifies the distribution-system operator within a region.
type OperatorID string

// QueueKey is the service's internal queue identity for a region and operator.
type QueueKey string

// PublicationState describes what a source published for one queue and date.
type PublicationState string

// Canonical publication states. Staleness is a separate attribute that forces
// unknown at resolution time.
const (
	StateScheduled          PublicationState = "scheduled"
	StateNoScheduledOutages PublicationState = "no_scheduled_outages"
	StateUnpublished        PublicationState = "unpublished"
	StateUnknown            PublicationState = "unknown"
)

// Valid reports whether the state is one of the canonical values.
func (s PublicationState) Valid() bool {
	switch s {
	case StateScheduled, StateNoScheduledOutages, StateUnpublished, StateUnknown:
		return true
	default:
		return false
	}
}

// Certainty states how strongly the source asserted an interval.
type Certainty string

const (
	// CertaintyDefinite marks a published, definite outage interval.
	CertaintyDefinite Certainty = "definite"
	// CertaintyPossible marks a tentative interval, rendered as a possible
	// outage and excluded from outage alerts.
	CertaintyPossible Certainty = "possible"
)

// Valid reports whether the certainty is one of the canonical values.
func (c Certainty) Valid() bool {
	return c == CertaintyDefinite || c == CertaintyPossible
}

// Interval is one published outage interval for a queue and calendar day.
type Interval struct {
	// ID is the stable identity derived from queue, literal date label, and
	// boundaries. Certainty is deliberately excluded.
	ID        string
	Queue     QueueKey
	DateLabel string // source's literal YYYY-MM-DD label
	Start     time.Time
	End       time.Time
	Certainty Certainty
}

// Validate checks the interval's canonical invariants.
func (i Interval) Validate() error {
	if i.ID == "" {
		return fmt.Errorf("missing interval id")
	}
	if i.Queue == "" {
		return fmt.Errorf("missing queue")
	}
	if i.DateLabel == "" {
		return fmt.Errorf("missing date label")
	}
	if i.Start.IsZero() {
		return fmt.Errorf("missing start")
	}
	if i.End.IsZero() {
		return fmt.Errorf("missing end")
	}
	if !i.End.After(i.Start) {
		return fmt.Errorf("interval end must be after start")
	}
	if !i.Certainty.Valid() {
		return fmt.Errorf("unknown interval certainty %q", i.Certainty)
	}
	return nil
}

// Provenance records where a snapshot came from and how old it is.
type Provenance struct {
	Source          string
	Role            string
	PayloadVersion  string
	Digest          string
	FetchedAt       time.Time
	FirstObservedAt time.Time
	PublishedAt     time.Time
	HasPublishedAt  bool
	OffsetMismatch  bool
}

// Validate checks the provenance consistency rules.
func (p Provenance) Validate() error {
	if p.Source == "" {
		return fmt.Errorf("missing provenance source")
	}
	if p.PayloadVersion == "" {
		return fmt.Errorf("missing payload version")
	}
	if p.Digest == "" {
		return fmt.Errorf("missing payload digest")
	}
	if p.FetchedAt.IsZero() {
		return fmt.Errorf("missing fetch time")
	}
	if p.FirstObservedAt.IsZero() {
		return fmt.Errorf("missing first observation time")
	}
	if p.HasPublishedAt && p.PublishedAt.IsZero() {
		return fmt.Errorf("publication time marked available but missing")
	}
	if !p.HasPublishedAt && !p.PublishedAt.IsZero() {
		return fmt.Errorf("publication time present but marked unavailable")
	}
	return nil
}

// Snapshot is one source publication for a queue and literal date label.
type Snapshot struct {
	ID         string
	Source     SourceID
	Region     RegionID
	Operator   OperatorID
	Queue      QueueKey
	DateLabel  string
	State      PublicationState
	Intervals  []Interval
	Provenance Provenance
	Stale      bool
	// UnavailableReason records why a snapshot is unusable even when its
	// publication state alone cannot say, for example an explicit emergency
	// suspension.
	UnavailableReason string
	// Coverage is the explicit day partition for reserved fallback evidence.
	// Nil means legacy implicit coverage; a Svitlo snapshot requires a valid
	// explicit partition and must not be resolved by substitution.
	Coverage *Coverage
}
// Validate checks the snapshot's canonical invariants, including that
// intervals belong to the snapshot's queue and date label and that only a
// scheduled publication carries intervals.
func (s Snapshot) Validate() error {
	if s.ID == "" {
		return fmt.Errorf("missing snapshot id")
	}
	if s.Source == "" {
		return fmt.Errorf("missing source")
	}
	if s.Region == "" {
		return fmt.Errorf("missing region")
	}
	if s.Operator == "" {
		return fmt.Errorf("missing operator")
	}
	if s.Queue == "" {
		return fmt.Errorf("missing queue")
	}
	if !s.State.Valid() {
		return fmt.Errorf("unknown publication state %q", s.State)
	}
	if s.State == StateScheduled {
		if len(s.Intervals) == 0 {
			return fmt.Errorf("scheduled snapshot has no intervals")
		}
	} else if len(s.Intervals) != 0 {
		return fmt.Errorf("snapshot state %s must not carry intervals", s.State)
	}
	if err := s.Provenance.Validate(); err != nil {
		return err
	}
	if s.Source == "svitlo" {
		if s.Coverage == nil {
			return fmt.Errorf("svitlo snapshot requires explicit coverage")
		}
		if err := s.Coverage.Validate(); err != nil {
			return fmt.Errorf("svitlo snapshot coverage: %w", err)
		}
	} else if s.Coverage != nil {
		if err := s.Coverage.Validate(); err != nil {
			return fmt.Errorf("snapshot coverage: %w", err)
		}
	}
	for index, interval := range s.Intervals {
		if err := interval.Validate(); err != nil {
			return fmt.Errorf("interval %d: %w", index, err)
		}
		if interval.Queue != s.Queue {
			return fmt.Errorf("interval %d queue %s does not match snapshot queue %s", index, interval.Queue, s.Queue)
		}
		if interval.DateLabel != s.DateLabel {
			return fmt.Errorf("interval %d date label %s does not match snapshot date label %s", index, interval.DateLabel, s.DateLabel)
		}
	}
	return nil
}

// SourceHealth is the per-source, per-region ingestion state shown to
// administrators.
type SourceHealth struct {
	Source              SourceID
	Region              RegionID
	Operator            OperatorID
	Role                string
	LastSuccessAt       time.Time
	ConsecutiveFailures int
	ErrorClass          string
	PayloadVersion      string
	Declared            bool
	Enabled             bool
	MappingGaps         []string
	Stale               bool
	Incompatible        bool
	IncompatibleCount   int
	UnavailableReason   string
	FallbackReason      string
	EmergencyState      string
	GAVState            string
	SGAVState           string
	GAVFetchedAt        time.Time
	GAVFirstObservedAt  time.Time
	SGAVFetchedAt       time.Time
	SGAVFirstObservedAt time.Time
}

// Validate checks the health record's invariants.
func (h SourceHealth) Validate() error {
	if h.Source == "" {
		return fmt.Errorf("missing source")
	}
	if h.Region == "" {
		return fmt.Errorf("missing region")
	}
	if h.ConsecutiveFailures < 0 {
		return fmt.Errorf("consecutive failures must not be negative")
	}
	return nil
}
