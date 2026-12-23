// Package profile owns active notification profiles per Telegram user and
// the onboarding state that leads to them.
//
// The profile stores only operational metadata: Telegram identifiers, region,
// operator, queue, verified localities, alert settings, quiet hours, manual
// pause, and timestamps. Phone numbers, contacts, message history, and images
// are never stored; a Telegram photo is kept only as an opaque file reference.
//
// Persistence uses the existing SQL schema. A profile row can only exist for a
// completed region/operator/queue selection because those columns are
// non-null, so an in-progress selection is kept as a small draft in the
// settings key/value table under the prefix "profile_setup:" and removed as
// soon as a selection is activated. A profile is silenced (indefinitely) by
// notifications_enabled=0 with no resume time; silence never expires and is
// cleared only by the member. Timed pauses no longer exist.
package profile

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/identity"
	"energy-mk/internal/schedule/model"
)

// Alert settings for one profile. Every toggle is independent.
type Alerts struct {
	PreWarning          bool `json:"prewarning"`
	Start               bool `json:"start"`
	Change              bool `json:"change"`
	Cancellation        bool `json:"cancellation"`
	Restoration         bool `json:"restoration"`
	TomorrowPublication bool `json:"tomorrow_publication"`
	TomorrowRevision    bool `json:"tomorrow_revision"`
}

// DefaultAlerts returns the approved release defaults: start, change,
// cancellation, restoration, and tomorrow alerts enabled.
func DefaultAlerts() Alerts {
	return Alerts{
		PreWarning:          true,
		Start:               true,
		Change:              true,
		Cancellation:        true,
		Restoration:         true,
		TomorrowPublication: true,
		TomorrowRevision:    true,
	}
}

// QuietHours is a recurring local-time window in Europe/Kyiv. Start and End are
// minutes after local midnight and may be equal-free overnight windows such as
// 23:00–07:00.
type QuietHours struct {
	StartMinute int `json:"start_minute"`
	EndMinute   int `json:"end_minute"`
}

// Valid reports whether the window has in-range boundaries and a non-zero
// duration. Windows that cross midnight are valid.
func (q QuietHours) Valid() bool {
	if q.StartMinute < 0 || q.StartMinute >= minutesPerDay {
		return false
	}
	if q.EndMinute < 0 || q.EndMinute >= minutesPerDay {
		return false
	}
	return q.StartMinute != q.EndMinute
}

// String renders the window as HH:MM–HH:MM.
func (q QuietHours) String() string {
	return fmt.Sprintf("%s–%s", formatMinute(q.StartMinute), formatMinute(q.EndMinute))
}

// Contains reports whether local time t falls inside the window. t must carry
// the Europe/Kyiv location.
func (q QuietHours) Contains(t time.Time) bool {
	if !q.Valid() {
		return false
	}
	minute := t.Hour()*60 + t.Minute()
	if q.StartMinute < q.EndMinute {
		return minute >= q.StartMinute && minute < q.EndMinute
	}
	return minute >= q.StartMinute || minute < q.EndMinute
}

// ParseQuietHours builds a window from "HH:MM" clock strings.
func ParseQuietHours(start, end string) (QuietHours, error) {
	startMinute, err := parseClock(start)
	if err != nil {
		return QuietHours{}, &apperr.ValidationError{Field: "quiet_hours_start", Err: err}
	}
	endMinute, err := parseClock(end)
	if err != nil {
		return QuietHours{}, &apperr.ValidationError{Field: "quiet_hours_end", Err: err}
	}
	window := QuietHours{StartMinute: startMinute, EndMinute: endMinute}
	if !window.Valid() {
		return QuietHours{}, &apperr.ValidationError{Field: "quiet_hours", Err: fmt.Errorf("window must have distinct boundaries within a day")}
	}
	return window, nil
}

func parseClock(value string) (int, error) {
	parsed, err := time.Parse("15:04", strings.TrimSpace(value))
	if err != nil {
		return 0, fmt.Errorf("want HH:MM")
	}
	return parsed.Hour()*60 + parsed.Minute(), nil
}

func formatMinute(minute int) string {
	return fmt.Sprintf("%02d:%02d", minute/60, minute%60)
}

const minutesPerDay = 24 * 60

// Pause is the legacy name for a profile's indefinite silence state. Active is
// the profile's silence flag; silence has no duration, so no resume instant is
// stored or read.
type Pause struct {
	Active bool `json:"active"`
}

// ActiveAt reports whether the profile is silent at instant t. Silence never
// expires on its own.
func (p Pause) ActiveAt(time.Time) bool { return p.Active }

// User is the stored Telegram identity and the metadata allowed for support.
type User struct {
	ID                identity.UserID `json:"user_id"`
	ChatID            identity.ChatID `json:"chat_id"`
	Username          string          `json:"username,omitempty"`
	DisplayName       string          `json:"display_name,omitempty"`
	LanguageCode      string          `json:"language_code,omitempty"`
	PhotoFileRef      string          `json:"photo_file_ref,omitempty"`
	Blocked           bool            `json:"blocked"`
	DeletionRequested bool            `json:"deletion_requested"`
	CreatedAt         time.Time       `json:"created_at"`
	UpdatedAt         time.Time       `json:"updated_at"`
}

// Contact is the Telegram-provided identity used when a user first appears. It
// deliberately has no phone or contact fields.
type Contact struct {
	UserID       identity.UserID
	ChatID       identity.ChatID
	Username     string
	DisplayName  string
	LanguageCode string
	PhotoFileRef string
}

// Name identifies a fixed profile slot.
type Name string

const (
	Home   Name = "home"
	Work   Name = "work"
	Family Name = "family"
)

// DisplayLabel returns the member-facing fixed-slot label.
func (name Name) DisplayLabel() string {
	switch name {
	case Home:
		return "Home"
	case Work:
		return "Work"
	case Family:
		return "Family"
	}
	return string(name)
}

// Profile is one active notification profile.
type Profile struct {
	ID                string           `json:"id"`
	Name              Name             `json:"name"`
	UserID            identity.UserID  `json:"user_id"`
	ChatID            identity.ChatID  `json:"chat_id"`
	Region            model.RegionID   `json:"region"`
	Operator          model.OperatorID `json:"operator"`
	Queue             model.QueueKey   `json:"queue"`
	Localities        []string         `json:"localities,omitempty"`
	LeadMinutes       int              `json:"lead_minutes"`
	Alerts            Alerts           `json:"alerts"`
	EmergencyBypass   bool             `json:"emergency_bypass"`
	QuietHours        *QuietHours      `json:"quiet_hours,omitempty"`
	Pause             Pause            `json:"pause"`
	DeletionRequested bool             `json:"deletion_requested"`
	CreatedAt         time.Time        `json:"created_at"`
	UpdatedAt         time.Time        `json:"updated_at"`
}

// Scope describes the schedule selection that alert evaluation must follow.
type Scope struct {
	Region   model.RegionID
	Operator model.OperatorID
	Queue    model.QueueKey
}

// Scope returns the profile's schedule scope.
func (p Profile) Scope() Scope {
	return Scope{Region: p.Region, Operator: p.Operator, Queue: p.Queue}
}

// Draft is an in-progress onboarding selection. It never counts as an active
// profile and carries no alert settings.
type Draft struct {
	Region   model.RegionID   `json:"region,omitempty"`
	Operator model.OperatorID `json:"operator,omitempty"`
	// Create marks an add of a free fixed slot so the commit never turns into
	// an edit of a profile another session created in the meantime.
	Create    bool      `json:"create,omitempty"`
	UpdatedAt time.Time `json:"updated_at"`
}

// RegionOption is a region enabled for the active source.
type RegionOption struct {
	ID   model.RegionID
	Name string
}

// OperatorOption is an operator of a selected region.
type OperatorOption struct {
	ID   model.OperatorID
	Name string
}

// QueueOption is a verified, source-derived queue choice.
type QueueOption struct {
	Key  model.QueueKey
	Name string
}

// LocalityOption is one entry of a verified per-region locality list.
type LocalityOption struct {
	ID   string
	Name string
}

// Step is the next onboarding step for a user.
type Step string

// Onboarding steps. StepComplete means an active profile exists.
const (
	StepNew      Step = "new"
	StepRegion   Step = "choose_region"
	StepOperator Step = "choose_operator"
	StepQueue    Step = "choose_queue"
	StepComplete Step = "complete"
)

// OnboardingView is the state shown to the user by /start and /config.
type OnboardingView struct {
	Step            Step
	User            User
	Profile         *Profile
	Draft           Draft
	Regions         []RegionOption
	Operators       []OperatorOption
	Queues          []QueueOption
	Localities      []LocalityOption
	LookupSupported bool
}

// ActiveProfile reports whether the view carries a complete profile.
func (v OnboardingView) ActiveProfile() bool { return v.Profile != nil }

func sortLocalities(values []string) []string {
	if len(values) == 0 {
		return nil
	}
	out := append([]string(nil), values...)
	sort.Strings(out)
	return out
}
