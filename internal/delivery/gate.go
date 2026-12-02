package delivery

import (
	"context"
	"time"

	"energy-mk/internal/alert/quiettime"
	"energy-mk/internal/identity"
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
