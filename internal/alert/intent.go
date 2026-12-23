// Package alert turns resolved schedule state into deduplicated notification
// intents. It never sends messages and never derives alerts from unpublished,
// unknown, or stale data.
//
// An evaluator run reads the active profiles, the latest schedule snapshots and
// the pending intents, then writes intents for the current minute. Dedup keys
// are deterministic, so a restart or a repeated evaluation can never enqueue
// the same notification twice.
package alert

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/identity"
	"energy-mk/internal/schedule/model"
)

// Kind identifies the notification an intent represents.
type Kind string

const (
	// KindPrewarning warns about an upcoming definite interval at the
	// profile's lead time.
	KindPrewarning Kind = "prewarning"
	// KindLateWarning combines a missed pre-warning and the outage start when
	// the lead time could no longer be honoured.
	KindLateWarning Kind = "late_warning"
	// KindStart reports that a scheduled interval has started.
	KindStart Kind = "start"
	// KindChange reports a semantic schedule revision.
	KindChange Kind = "change"
	// KindDigest reports the single fixed-window batched schedule digest.
	KindDigest Kind = "digest"
	// KindCancellation reports that a planned interval was removed before it
	// started.
	KindCancellation Kind = "cancellation"
	// KindRestoration reports that a scheduled interval ended. It never claims
	// verified physical restoration.
	KindRestoration Kind = "restoration"
	// KindTomorrowPublication reports the first publication of tomorrow's
	// schedule.
	KindTomorrowPublication Kind = "tomorrow_publication"
	// KindTomorrowRevision reports a change to tomorrow's published schedule.
	KindTomorrowRevision Kind = "tomorrow_revision"
	// KindQuietPrewindow is the retired pre-window summary kind, retained so
	// persisted legacy work still decodes and is identified for retirement. No
	// current producer emits it.
	KindQuietPrewindow Kind = "quiet_prewindow"
	// KindQuietPostwindow is the summary sent when quiet hours end.
	KindQuietPostwindow Kind = "quiet_postwindow"
	// KindResumeSummary is a historical kind retained so a resume summary
	// queued before the pause model was retired still decodes and expires. No
	// current producer emits it, and no resume time or summary is scheduled.
	KindResumeSummary Kind = "resume_summary"
	// KindEmergencyWarning is the single regional warning emitted once per
	// active emergency episode. It is derived from catalogue evidence, never
	// from schedule data, and claims no GPV, suspension, or measured power.
	KindEmergencyWarning Kind = "emergency_warning"
)

// Valid reports whether the kind is one of the canonical values.
func (k Kind) Valid() bool {
	switch k {
	case KindPrewarning, KindLateWarning, KindStart, KindChange, KindCancellation,
		KindRestoration, KindTomorrowPublication, KindTomorrowRevision,
		KindQuietPrewindow, KindQuietPostwindow, KindResumeSummary, KindDigest,
		KindEmergencyWarning:
		return true
	default:
		return false
	}
}

// ScheduleDerived reports whether the intent was derived from schedule data and
// must therefore be revalidated for freshness at dispatch time.
func (k Kind) ScheduleDerived() bool {
	switch k {
	case KindPrewarning, KindLateWarning, KindStart, KindChange, KindCancellation,
		KindRestoration, KindTomorrowPublication, KindTomorrowRevision,
		KindQuietPrewindow, KindQuietPostwindow, KindDigest:
		return true
	default:
		return false
	}
}

// Individual reports whether the intent is an individual outage notification
// that quiet hours and manual pause suppress.
func (k Kind) Individual() bool {
	switch k {
	case KindPrewarning, KindLateWarning, KindStart, KindChange, KindCancellation,
		KindRestoration, KindTomorrowPublication, KindTomorrowRevision:
		return true
	default:
		return false
	}
}

// State is the delivery lifecycle state of an intent.
type State string

const (
	StatePending   State = "pending"
	StateCancelled State = "cancelled"
	StateSent      State = "sent"
	StateExpired   State = "expired"
)

// Payload is the structured, serialized content of an intent. Delivery
// revalidates freshness using the governing snapshot and renders Text.
type Payload struct {
	Kind      Kind             `json:"kind"`
	ProfileID string           `json:"profile_id"`
	Queue     model.QueueKey   `json:"queue"`
	Region    model.RegionID   `json:"region"`
	Operator  model.OperatorID `json:"operator"`
	Source    model.SourceID   `json:"source"`

	// DateLabel is the literal source date label the intent derives from.
	DateLabel      string `json:"date_label,omitempty"`
	SnapshotDigest string `json:"snapshot_digest,omitempty"`
	// TriggerBasis and TriggerAt are evaluation facts, not rendered content.
	TriggerBasis string    `json:"-"`
	TriggerAt    time.Time `json:"-"`
	RevisionID   string    `json:"-"`
	PartIndex    int       `json:"-"`
	PartCount    int       `json:"-"`

	// Primary is the interval an individual alert describes.
	Primary *Item `json:"primary,omitempty"`
	// Previous is the prior version of the interval for change alerts.
	Previous *Item `json:"previous,omitempty"`
	// Current, Next and their possible counterparts describe a summary's
	// current and next schedule state.
	Current         *Item `json:"current,omitempty"`
	PossibleCurrent *Item `json:"possible_current,omitempty"`
	Next            *Item `json:"next,omitempty"`
	PossibleNext    *Item `json:"possible_next,omitempty"`
	// Intervals lists the intervals of a day or quiet-window summary.
	Intervals []Item `json:"intervals,omitempty"`

	Change        string          `json:"change,omitempty"`
	CertaintyFrom model.Certainty `json:"certainty_from,omitempty"`
	CertaintyTo   model.Certainty `json:"certainty_to,omitempty"`
	Changes       []ChangeNote    `json:"changes,omitempty"`

	// State is the resolved publication state for summary intents, so the
	// text never presents unpublished data as an all-clear.
	State model.PublicationState `json:"state,omitempty"`
	Stale bool                   `json:"stale,omitempty"`

	// QuietWindowStart and QuietWindowEnd bound the quiet-hours window a
	// summary describes.
	QuietWindowStart time.Time `json:"quiet_window_start,omitempty"`
	QuietWindowEnd   time.Time `json:"quiet_window_end,omitempty"`

	// EmergencyEpisode is the validated episode identity of a regional
	// emergency warning. It is empty for every schedule-derived intent.
	EmergencyEpisode string `json:"emergency_episode,omitempty"`
	// Emergency marks a warning eligible for the existing emergency-bypass
	// delivery gate.
	Emergency bool `json:"emergency,omitempty"`

	// Text is the final user-facing message body.
	Text string `json:"text"`
}

// Item is one interval rendered into a payload.
type Item struct {
	ID         string          `json:"id,omitempty"`
	Start      time.Time       `json:"start"`
	End        time.Time       `json:"end"`
	StartLocal string          `json:"start_local"`
	EndLocal   string          `json:"end_local"`
	Certainty  model.Certainty `json:"certainty"`
}

// Possible reports whether the item is a possible, not definite, outage.
func (i Item) Possible() bool { return i.Certainty == model.CertaintyPossible }

// ChangeNote is one semantic change listed in a summary payload.
type ChangeNote struct {
	Kind       string          `json:"kind"`
	DateLabel  string          `json:"date_label,omitempty"`
	Start      time.Time       `json:"start"`
	End        time.Time       `json:"end"`
	StartLocal string          `json:"start_local"`
	EndLocal   string          `json:"end_local"`
	Certainty  model.Certainty `json:"certainty,omitempty"`
}

// PlannedFacts records the immutable evaluator view behind an intent.
type PlannedFacts struct {
	PlannedAt                             time.Time
	Source, Region, Operator, Queue, Date string
	Trigger, Basis                        string
	TriggerAt, EventStartAt, EventEndAt   time.Time
	RevisionID                            string
	PartIndex, PartCount                  int
}

// Intent is one persisted notification request.
type Intent struct {
	ID           string
	DedupKey     string
	UserID       identity.UserID
	ProfileID    string
	Kind         Kind
	Payload      []byte
	PayloadHash  string
	State        State
	NotBefore    time.Time
	ExpiresAt    time.Time
	CreatedAt    time.Time
	UpdatedAt    time.Time
	PlannedFacts PlannedFacts

	// Source is the publication source that produced the intent. It is empty
	// for legacy and non-schedule intents.
	Source model.SourceID
	// SourceEpoch is the activation epoch current at insertion. Dispatch may
	// start only while it still matches the durable activation epoch.
	SourceEpoch int64
	// SemanticSubject is the source-neutral event identity used by the
	// cross-source gate. It is derived from normalized fields, never an
	// adapter interval id.
	SemanticSubject string
	// Presentation carries evaluation-time policy provenance that app
	// preparation embeds in the stored presentation evidence. It is not part
	// of the semantic payload JSON and stays zero for legacy/trusted intents.
	Presentation PresentationEvidence
}

// Decode unmarshals the structured payload.
func (i Intent) Decode() (Payload, error) {
	var payload Payload
	if len(i.Payload) == 0 {
		return payload, fmt.Errorf("alert: intent %s has no payload", i.DedupKey)
	}
	if err := json.Unmarshal(i.Payload, &payload); err != nil {
		return payload, fmt.Errorf("alert: decode intent %s payload: %w", i.DedupKey, err)
	}
	return payload, nil
}

// Expired reports whether the intent must not be delivered at now.
func (i Intent) Expired(now time.Time) bool {
	return !now.Before(i.ExpiresAt)
}

// Due reports whether the intent may be dispatched at now.
func (i Intent) Due(now time.Time) bool {
	return !now.Before(i.NotBefore) && now.Before(i.ExpiresAt)
}

// Validate checks the intent's invariants.
func (i Intent) Validate() error {
	if i.DedupKey == "" {
		return fmt.Errorf("missing dedup key")
	}
	if i.ID == "" {
		return fmt.Errorf("missing intent id")
	}
	if i.UserID == 0 {
		return fmt.Errorf("missing user id")
	}
	if i.ProfileID == "" {
		return fmt.Errorf("missing profile id")
	}
	if !i.Kind.Valid() {
		return fmt.Errorf("unknown intent kind %q", i.Kind)
	}
	if i.State == "" {
		return fmt.Errorf("missing intent state")
	}
	if i.NotBefore.IsZero() || i.ExpiresAt.IsZero() {
		return fmt.Errorf("missing intent time bounds")
	}
	if i.ExpiresAt.Before(i.NotBefore) {
		return fmt.Errorf("intent expires before it is due")
	}
	if len(i.Payload) == 0 {
		return fmt.Errorf("missing payload")
	}
	if i.PayloadHash == "" {
		return fmt.Errorf("missing payload hash")
	}
	return nil
}

// Revalidate reports whether a schedule-derived intent may still be dispatched
// against the current schedule state. state is the resolved publication state
// governing the intent's scope and fresh reports whether that data is current.
// It returns nil for non-schedule intents.
func (i Intent) Revalidate(now time.Time, state model.PublicationState, fresh bool) error {
	if i.Expired(now) {
		return apperr.ErrExpiredIntent
	}
	if !i.Kind.ScheduleDerived() {
		return nil
	}
	if !fresh || state == model.StateUnknown {
		return apperr.ErrUnknownSchedule
	}
	if state == model.StateUnpublished {
		return apperr.ErrNotPublished
	}
	payload, err := i.Decode()
	if err != nil {
		return err
	}
	if payload.Primary != nil && i.Kind != KindRestoration && !payload.Primary.End.After(now) {
		return apperr.ErrExpiredIntent
	}
	return nil
}

// newIntent builds a validated intent with a deterministic identity, due time,
// expiry, and payload hash.
func newIntent(profile Profile, kind Kind, key string, payload Payload, notBefore, expiresAt, now time.Time) (Intent, error) {
	payload.Kind = kind
	payload.ProfileID = profile.ID
	if payload.Region == "" {
		payload.Region = profile.Region
	}
	if payload.Operator == "" {
		payload.Operator = profile.Operator
	}
	if payload.Queue == "" && kind != KindEmergencyWarning {
		payload.Queue = profile.Queue
	}
	if payload.Source == "" {
		payload.Source = profile.Source
	}
	basis := payload.TriggerBasis
	triggerAt := payload.TriggerAt
	if basis == "" {
		switch kind {
		case KindPrewarning:
			basis = "configured_lead"
		case KindLateWarning, KindStart:
			basis = "interval_start"
		case KindRestoration:
			basis = "interval_end"
		case KindChange, KindCancellation, KindTomorrowPublication, KindTomorrowRevision:
			basis = "publication_observed"
		case KindDigest:
			basis = "batch_deadline"
		case KindQuietPrewindow, KindQuietPostwindow:
			basis = "quiet_boundary"
		case KindResumeSummary:
			basis = "resume_observed"
		case KindEmergencyWarning:
			basis = "emergency_observed"
		default:
			return Intent{}, fmt.Errorf("alert: unknown intent kind")
		}
	}
	if triggerAt.IsZero() {
		triggerAt = notBefore
		if payload.Primary != nil {
			switch basis {
			case "interval_start":
				triggerAt = payload.Primary.Start
			case "interval_end":
				triggerAt = payload.Primary.End
			}
		}
	}
	facts := PlannedFacts{PlannedAt: now, Source: string(payload.Source), Region: string(payload.Region),
		Operator: string(payload.Operator), Queue: string(payload.Queue), Date: payload.DateLabel,
		Trigger: string(kind), Basis: basis, TriggerAt: triggerAt, RevisionID: payload.RevisionID,
		PartIndex: payload.PartIndex, PartCount: payload.PartCount}
	if payload.Primary != nil {
		facts.EventStartAt, facts.EventEndAt = payload.Primary.Start, payload.Primary.End
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return Intent{}, fmt.Errorf("alert: encode intent payload: %w", err)
	}
	sum := sha256.Sum256(encoded)
	subject, err := EventSubject(kind, payload)
	if err != nil {
		return Intent{}, fmt.Errorf("alert: build semantic subject: %w", err)
	}
	intent := Intent{
		ID:              key,
		DedupKey:        key,
		UserID:          profile.UserID,
		ProfileID:       profile.ID,
		Kind:            kind,
		Payload:         encoded,
		PayloadHash:     hex.EncodeToString(sum[:]),
		State:           StatePending,
		NotBefore:       notBefore,
		ExpiresAt:       expiresAt,
		CreatedAt:       now,
		UpdatedAt:       now,
		Source:          payload.Source,
		PlannedFacts:    facts,
		SemanticSubject: subject,
	}
	if err := intent.Validate(); err != nil {
		return Intent{}, fmt.Errorf("alert: invalid intent: %w", err)
	}
	return intent, nil
}

// legacyKeySource is the previous publication source. Its persisted keys are
// frozen at the pre-switch format so accepted and uncertain history stays
// at-most-once; every other source is keyed by source and operator so two
// operators published by one source can never share an identity.
const legacyKeySource model.SourceID = "ranok"

// keyScope renders the profile part of a deduplication key.
func keyScope(profile Profile) string {
	if profile.Source == "" || profile.Source == legacyKeySource {
		return fmt.Sprintf("%s|%s", profile.ID, profile.Source)
	}
	return fmt.Sprintf("%s|%s|%s", profile.ID, profile.Source, profile.Operator)
}

func prewarningKey(profile Profile, intervalID string) string {
	return fmt.Sprintf("pw|%s|%s", keyScope(profile), intervalID)
}

func lateWarningKey(profile Profile, intervalID string) string {
	return fmt.Sprintf("late|%s|%s", keyScope(profile), intervalID)
}

func startKey(profile Profile, intervalID string) string {
	return fmt.Sprintf("start|%s|%s", keyScope(profile), intervalID)
}

func changeKey(profile Profile, changeID string) string {
	return fmt.Sprintf("chg|%s|%s", keyScope(profile), changeID)
}

func cancellationKey(profile Profile, intervalID string) string {
	return fmt.Sprintf("cancel|%s|%s", keyScope(profile), intervalID)
}

func restorationKey(profile Profile, intervalID string) string {
	return fmt.Sprintf("rest|%s|%s", keyScope(profile), intervalID)
}

func tomorrowPublicationKey(profile Profile, label string) string {
	return fmt.Sprintf("tompub|%s|%s", keyScope(profile), label)
}

func tomorrowRevisionKey(profile Profile, label, digest string) string {
	return fmt.Sprintf("tomrev|%s|%s|%s", keyScope(profile), label, digest)
}

func quietPrewindowKey(profile Profile, windowStart time.Time) string {
	return fmt.Sprintf("dndpre|%s|%d", keyScope(profile), windowStart.Unix())
}

func quietPostwindowKey(profile Profile, windowEnd time.Time) string {
	return fmt.Sprintf("dndpost|%s|%d", keyScope(profile), windowEnd.Unix())
}
