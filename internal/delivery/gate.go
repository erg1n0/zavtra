package delivery

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/alert/quiettime"
	"energy-mk/internal/identity"
	"energy-mk/internal/schedule/presentation"
	"energy-mk/internal/schedule/status"
	"energy-mk/internal/store"
)

// QuietAction declares how an intent behaves when quiet hours or a manual
// pause are active at dispatch time.
type QuietAction string

const (
	// QuietSuppress drops the intent; individual alerts behave this way.
	QuietSuppress QuietAction = "suppress"
	// QuietDefer holds an intent until the quiet window or timed pause ends,
	// unless its relevance expires first. Normal announcements may defer.
	QuietDefer QuietAction = "defer"
)

// Valid reports whether the action is one of the canonical values.
func (q QuietAction) Valid() bool { return q == QuietSuppress || q == QuietDefer }

// QuietWindow is a recurring local-time window expressed as minutes after
// local midnight. Windows that cross midnight are valid.
type QuietWindow struct {
	StartMinute int
	EndMinute   int
}

// Valid reports whether the window has in-range, distinct boundaries.
func (q QuietWindow) Valid() bool {
	const dayMinutes = 24 * 60
	if q.StartMinute < 0 || q.StartMinute >= dayMinutes {
		return false
	}
	if q.EndMinute < 0 || q.EndMinute >= dayMinutes {
		return false
	}
	return q.StartMinute != q.EndMinute
}

// Occurrence resolves the window beginning on date's local calendar day.
func (q QuietWindow) Occurrence(date time.Time) (time.Time, time.Time) {
	if !q.Valid() {
		return time.Time{}, time.Time{}
	}
	return quiettime.Occurrence(date, q.StartMinute, q.EndMinute)
}

// Contains reports whether t falls in the resolved half-open occurrence.
func (q QuietWindow) Contains(t time.Time) bool {
	if !q.Valid() {
		return false
	}
	for _, day := range [2]time.Time{t, t.AddDate(0, 0, -1)} {
		start, end := q.Occurrence(day)
		if !t.Before(start) && t.Before(end) {
			return true
		}
	}
	return false
}

// EndAfter returns the end of the occurrence containing now.
func (q QuietWindow) EndAfter(now time.Time) time.Time {
	if !q.Valid() {
		return now
	}
	for _, day := range [2]time.Time{now, now.AddDate(0, 0, -1)} {
		start, end := q.Occurrence(day)
		if !now.Before(start) && now.Before(end) {
			return end
		}
	}
	_, end := q.Occurrence(now)
	if !end.After(now) {
		_, end = q.Occurrence(now.AddDate(0, 0, 1))
	}
	return end
}

// Recipient is the delivery-relevant snapshot of one user and active profile,
// read at dispatch time. It is a point-in-time view, not a stored record.
type Recipient struct {
	UserID               identity.UserID
	ChatID               identity.ChatID
	Found                bool
	Blocked              bool
	DeletionRequested    bool
	NotificationsEnabled bool
	QuietHours           *QuietWindow
	EmergencyBypass      bool
}

// PauseActiveAt reports whether silence suppresses notifications. Silence is
// indefinite: profiles.notifications_enabled=0 with no stored resume instant.
func (r Recipient) PauseActiveAt() bool {
	return !r.NotificationsEnabled
}

// RecipientState reads the current recipient and profile state used for
// delivery-time gating. The profile slice implements it; delivery never reads
// profile tables directly.
type RecipientState interface {
	// Recipient returns the current state for one user. A non-empty profileID
	// resolves the profile that owns the intent or delivery, so every gate
	// decision comes from that profile. An empty profileID is a member-level
	// announcement: silence aggregates every active profile, while quiet hours
	// and emergency bypass come from the shared settings of an active profile.
	// A missing user or owning profile is reported with Found=false, not as an
	// error.
	Recipient(ctx context.Context, userID identity.UserID, profileID string) (Recipient, error)
	// RecipientTx reads the same state through the live send-start
	// transaction, so pause, quiet, emergency, deletion and block state cannot
	// change between the final gate and the intent transition.
	RecipientTx(ctx context.Context, tx *sql.Tx, userID identity.UserID, profileID string) (Recipient, error)
	// MarkBlocked records that Telegram permanently rejected messages for the
	// user. The profile is retained; /start clears the flag.
	MarkBlocked(ctx context.Context, userID identity.UserID) error
}

// ScheduleValidity revalidates schedule-derived intents at dispatch time. The
// alert slice implements it.
type ScheduleValidity interface {
	// ScheduleUsable reports whether the data backing profileID is still fresh
	// and the intent remains relevant. A false result cancels the intent.
	ScheduleUsable(ctx context.Context, profileID string) (bool, error)
}

// ScheduleFailure is the actionable category of unusable schedule evidence.
// It is stable in logs and result values; message text never carries it.
type ScheduleFailure string

const (
	// ScheduleFailureNone means the evidence is usable and exactly fresh.
	ScheduleFailureNone ScheduleFailure = ""
	// ScheduleFailureUnusable covers missing, untrusted or unresolvable evidence.
	ScheduleFailureUnusable ScheduleFailure = "unusable_schedule"
	// ScheduleFailureIncompatible covers invalid or unclassifiable source data.
	ScheduleFailureIncompatible ScheduleFailure = "incompatible_source"
	// ScheduleFailureUnknownApplicability covers a recognized warning state.
	ScheduleFailureUnknownApplicability ScheduleFailure = "unknown_applicability"
	// ScheduleFailureMissingFetch means no validated fetch instant is available.
	ScheduleFailureMissingFetch ScheduleFailure = "missing_fetch"
	// ScheduleFailureFutureFetch means the fetch instant is after the decision.
	ScheduleFailureFutureFetch ScheduleFailure = "future_fetch"
	// ScheduleFailureStaleFetch means the fetch is five minutes old or older.
	ScheduleFailureStaleFetch ScheduleFailure = "stale_fetch"
	// ScheduleFailureScopeMismatch means the evidence describes another scope.
	ScheduleFailureScopeMismatch ScheduleFailure = "scope_mismatch"
	// ScheduleFailureSourceEpochChanged means activation moved past the intent.
	ScheduleFailureSourceEpochChanged ScheduleFailure = "source_epoch_changed"
	// ScheduleFailureValidationError means the validation read itself failed.
	ScheduleFailureValidationError ScheduleFailure = "validation_error"
	// ScheduleFailureRefreshUnavailable means no bounded refresh completed.
	ScheduleFailureRefreshUnavailable ScheduleFailure = "refresh_unavailable"
	// ScheduleFailureRefreshConflict means another owner held the refresh lease.
	ScheduleFailureRefreshConflict ScheduleFailure = "refresh_conflict"
	// ScheduleFailureLeaseLost means the refresh lost its fenced lease.
	ScheduleFailureLeaseLost ScheduleFailure = "refresh_lease_lost"
	// ScheduleFailureCancelled means work was cancelled while refreshing.
	ScheduleFailureCancelled ScheduleFailure = "cancelled"
	// ScheduleFailureQualification is a deterministic policy refusal mapped to
	// the existing bounded applicability-unknown catalogue code.
	ScheduleFailureQualification ScheduleFailure = "applicability_unknown"
	// ScheduleFailureEmergency reports active or retained-active emergency
	// evidence winning over schedule delivery.
	ScheduleFailureEmergency ScheduleFailure = "emergency_active"
)

// Final schedule-derived sends are strictly younger than this limit.
const scheduleFreshnessLimit = 5 * time.Minute

// Current-status circles accepted for attempt-local replacement.
const (
	StatusCircleDefinite = "🔴"
	StatusCirclePossible = "🟡"
	StatusCircleClear    = "🟢"
)

// ScheduleValidation is the selected schedule evidence for one exact profile.
// Usable excludes incompatible, unavailable and unknown applicability states.
type ScheduleValidation struct {
	ProfileID, SourceID, RegionID, OperatorID, QueueKey string
	FetchedAt                                           time.Time
	Usable                                              bool
	Reason                                              ScheduleFailure
	StatusIcon                                          string
	PolicyMode                                          status.Mode
	PolicyReason                                        status.QualificationReason
	QualificationFrame                                  string
	// Coverage carries the explicit Svitlo day partition for the validated
	// publication. It is empty for every other source and for legacy snapshots.
	Coverage  store.SvitloCoverage
	DateLabel string
}

// Decision returns the structured live applicability/presentation decision.
// An absent legacy PolicyMode is the pre-policy trusted value; malformed policy
// fields are evaluation failures and remain errors, never an unavailable or
// qualified business value.
func (v ScheduleValidation) Decision() (status.Decision, error) {
	mode, reason, frame := v.PolicyMode, v.PolicyReason, v.QualificationFrame
	if mode == "" {
		if reason != "" && reason != status.QualificationNone || frame != "" {
			return status.Decision{}, fmt.Errorf("delivery: policy fields without mode")
		}
		return status.Decision{Mode: status.ModeTrusted, Reason: status.QualificationNone}, nil
	}
	switch mode {
	case status.ModeQualified:
		switch reason {
		case status.QualificationUnresolvedRegionalEvidence, status.QualificationApplicabilityAdvisory:
		default:
			return status.Decision{}, fmt.Errorf("delivery: unapproved qualification reason")
		}
		if frame != presentation.QualificationFrameID {
			return status.Decision{}, fmt.Errorf("delivery: incompatible qualification frame")
		}
		return status.Decision{Mode: mode, Reason: reason}, nil
	case status.ModeTrusted, status.ModeHistorical, status.ModeEmergency, status.ModeUnavailable:
		if reason != "" && reason != status.QualificationNone || frame != "" {
			return status.Decision{}, fmt.Errorf("delivery: non-qualified decision carries qualification fields")
		}
		if reason == "" {
			reason = status.QualificationNone
		}
		return status.Decision{Mode: mode, Reason: reason}, nil
	default:
		return status.Decision{}, fmt.Errorf("delivery: unknown policy mode")
	}
}

// ValidStatusCircle reports whether circle is an approved current-status icon.
func ValidStatusCircle(circle string) bool {
	return circle == StatusCircleDefinite || circle == StatusCirclePossible || circle == StatusCircleClear
}

// FailureFor reports the first condition that makes this evidence unusable for
// the final send-start decision. None means it is strictly fresh and exact.
// A future fetch instant is rejected; an instant equal to now is accepted.
func (v ScheduleValidation) FailureFor(profileID, sourceID string, now time.Time) ScheduleFailure {
	if !v.Usable {
		if v.Reason != "" {
			return v.Reason
		}
		return ScheduleFailureUnusable
	}
	if v.ProfileID != profileID || v.SourceID != sourceID ||
		v.RegionID == "" || v.OperatorID == "" || v.QueueKey == "" {
		return ScheduleFailureScopeMismatch
	}
	if v.FetchedAt.IsZero() {
		return ScheduleFailureMissingFetch
	}
	if v.FetchedAt.After(now) {
		return ScheduleFailureFutureFetch
	}
	if now.Sub(v.FetchedAt) >= scheduleFreshnessLimit {
		return ScheduleFailureStaleFetch
	}
	return ScheduleFailureNone
}

// FreshFor requires both exact identity and a strictly less than five-minute age.
func (v ScheduleValidation) FreshFor(profileID, sourceID string, now time.Time) bool {
	return v.FailureFor(profileID, sourceID, now) == ScheduleFailureNone
}

// StrictScheduleValidity supplies transaction-consistent schedule evidence and
// an externally fenced refresh. RefreshSchedule must coalesce by source scope.
type StrictScheduleValidity interface {
	ValidateSchedule(context.Context, *sql.Tx, string, string, time.Time) (ScheduleValidation, error)
	RefreshSchedule(context.Context, string, string) error
}

// DateScheduleValidity optionally re-decides exact intent-date evidence. The
// legacy StrictScheduleValidity method remains the fallback for callers and
// test doubles that do not know an intent date.
type DateScheduleValidity interface {
	ValidateScheduleDate(context.Context, *sql.Tx, string, string, string, time.Time) (ScheduleValidation, error)
}

// ApproachingScheduleRequest is the persisted semantic identity of one
// approaching warning as decoded by delivery.
type ApproachingScheduleRequest struct {
	DateLabel, Region, Operator, Queue string
	Primary                            *alert.Item
}

// ApproachingValidity optionally proves inside the caller's send-start
// transaction that an approaching warning still describes the authoritative
// fresh interval in scope. A false result suppresses without transport.
type ApproachingValidity interface {
	ValidateApproaching(context.Context, *sql.Tx, string, string, ApproachingScheduleRequest, time.Time) (bool, error)
}

// AttemptStatusRenderer replaces only the prewarning or restoration event icon
// in an attempt-local copy of the frozen text. It must leave every other
// headline and all persisted text untouched.
type AttemptStatusRenderer func(kind, text, circle string) (string, bool)

// TransactionalRecipientState reads the recipient through the send-start tx.
type TransactionalRecipientState interface {
	RecipientTx(context.Context, *sql.Tx, identity.UserID, string) (Recipient, error)
}

// Action is the delivery-time gating decision.
type Action string

const (
	// ActionSend allows the attempt.
	ActionSend Action = "send"
	// ActionSuppress drops the intent without sending.
	ActionSuppress Action = "suppress"
	// ActionDefer holds the intent until Until.
	ActionDefer Action = "defer"
	// ActionBlock marks the recipient blocked; the profile is kept.
	ActionBlock Action = "block"
	// ActionCancel cancels the intent.
	ActionCancel Action = "cancel"
	// ActionExpire expires the intent before any send.
	ActionExpire Action = "expire"
)

// DispatchRules are the intent attributes needed to gate delivery.
type DispatchRules struct {
	ExpiresAt time.Time
	Quiet     QuietAction
	Emergency bool
}

// Verdict is the result of delivery-time gating.
type Verdict struct {
	Action Action
	Reason string
	Until  time.Time
}

// Decide evaluates quiet hours, manual pause, emergency bypass, recipient
// state, and relevance expiry at delivery time. scheduleUsable is only
// consulted by the caller before a send; it is not part of this pure decision.
func Decide(now time.Time, rules DispatchRules, recipient Recipient, location *time.Location) Verdict {
	if !rules.ExpiresAt.IsZero() && !now.Before(rules.ExpiresAt) {
		return Verdict{Action: ActionExpire, Reason: "expired"}
	}
	if !recipient.Found {
		return Verdict{Action: ActionCancel, Reason: "recipient_missing"}
	}
	if recipient.DeletionRequested {
		return Verdict{Action: ActionCancel, Reason: "deletion_requested"}
	}
	if recipient.Blocked {
		return Verdict{Action: ActionBlock, Reason: "recipient_blocked"}
	}

	quiet := rules.Quiet
	if quiet == "" {
		quiet = QuietSuppress
	}
	paused := recipient.PauseActiveAt()
	windowActive := false
	if recipient.QuietHours != nil && recipient.QuietHours.Valid() {
		local := now
		if location != nil {
			local = now.In(location)
		}
		windowActive = recipient.QuietHours.Contains(local)
	}
	if !paused && !windowActive {
		return Verdict{Action: ActionSend, Reason: "allowed"}
	}
	if rules.Emergency && recipient.EmergencyBypass {
		return Verdict{Action: ActionSend, Reason: "emergency_bypass"}
	}
	if quiet != QuietDefer {
		if paused {
			return Verdict{Action: ActionSuppress, Reason: "manual_pause"}
		}
		return Verdict{Action: ActionSuppress, Reason: "quiet_hours"}
	}

	until := time.Time{}
	if paused {
		return Verdict{Action: ActionSuppress, Reason: "manual_pause_indefinite"}
	}
	if windowActive {
		base := now
		if location != nil {
			base = now.In(location)
		}
		end := recipient.QuietHours.EndAfter(base)
		if end.After(until) {
			until = end
		}
	}
	if !rules.ExpiresAt.IsZero() && !until.Before(rules.ExpiresAt) {
		return Verdict{Action: ActionExpire, Reason: "expired_before_window_end"}
	}
	return Verdict{Action: ActionDefer, Reason: "quiet_hours", Until: until}
}
