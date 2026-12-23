// Package telegram implements the Telegram Bot API surface: long polling with
// a durable inbox, the Ukrainian command registry, and the rendering of
// schedule-derived status for bot users.
//
// The package depends on narrow local interfaces for the profile, status, and
// notification-control services. Concrete services are adapted by the
// composition root, so nothing here imports those packages and every command
// can be tested through its public behaviour with fakes.
package telegram

import (
	"context"
	"time"

	"energy-mk/internal/identity"
	"energy-mk/internal/schedule/model"
)

// Scope is the schedule selection a status view is resolved for.
type Scope struct {
	Region   model.RegionID
	Operator model.OperatorID
	Queue    model.QueueKey
}

// Complete reports whether the scope can resolve a single queue.
func (s Scope) Complete() bool {
	return s.Region != "" && s.Queue != ""
}

// Option is a selectable region, operator, or queue with its display name.
type Option struct {
	ID   string
	Name string
}

// AlertToggles are the independent notification switches of one profile.
type AlertToggles struct {
	PreWarning          bool
	Start               bool
	Change              bool
	Cancellation        bool
	Restoration         bool
	TomorrowPublication bool
	TomorrowRevision    bool
}

// QuietWindow is a recurring quiet-hours window in local Kyiv minutes after
// midnight. It is independent of each profile's silence state.
type QuietWindow struct {
	StartMinute int
	EndMinute   int
}

// MenuProfile is one fixed-slot profile with its configured scope and silence
// state. Configured is false for a free slot that can still be set up, and the
// name fields are presentation data taken from the validated catalog.
type MenuProfile struct {
	Name         string
	Configured   bool
	Region       string
	Operator     string
	Queue        string
	RegionName   string
	OperatorName string
	QueueName    string
	Silent       bool
}

// ProfileView is the Telegram-facing profile and onboarding state. It carries
// presentation data only: identifiers and names for the options the user may
// choose, never internal persistence details.
type ProfileView struct {
	Step              string
	Configured        bool
	Region            model.RegionID
	Operator          model.OperatorID
	Queue             model.QueueKey
	Localities        []string
	LeadMinutes       int
	Alerts            AlertToggles
	QuietHours        *QuietWindow
	Paused            bool
	EmergencyBypass   bool
	DeletionRequested bool
	Profiles          []MenuProfile
	Slots             []MenuProfile
	Regions           []Option
	Operators         []Option
	Queues            []Option
	LocalityOptions   []Option
}

// Scope returns the profile's schedule scope.
func (v ProfileView) Scope() Scope {
	return Scope{Region: v.Region, Operator: v.Operator, Queue: v.Queue}
}

// Contact is the Telegram identity supplied when a user first appears.
type Contact struct {
	UserID       identity.UserID
	ChatID       identity.ChatID
	Username     string
	DisplayName  string
	LanguageCode string
}

// DeletionStatus reports the outcome of a deletion request.
type DeletionStatus struct {
	Requested bool
}

// ScheduleProfile is one active profile as the schedule commands see it: the
// fixed slot name in canonical form ("home", "work", "family"), the profile's
// own schedule scope, and its silence state. Handlers label blocks with
// menuProfileDisplay and decide silence filtering themselves.
type ScheduleProfile struct {
	Name   string
	Scope  Scope
	Silent bool
	// Unavailable is true when current policy no longer offers this profile's
	// exact region, operator and queue. Reports then answer with explicit
	// /profiles guidance instead of a schedule, without changing the profile
	// or selecting a replacement scope.
	Unavailable bool
}

// ScheduleProfiles lists a member's active profiles in fixed slot order
// (home, work, family), each with its own scope and silence state. It never
// falls back to a single profile: a member with no configured profiles gets
// an empty list. The profile service supplies the implementation.
type ScheduleProfiles interface {
	ActiveProfiles(ctx context.Context, userID identity.UserID) ([]ScheduleProfile, error)
}

// Profiles owns onboarding, the active profiles, and their settings. The
// profile service supplies the implementation.
type Profiles interface {
	ScheduleProfiles
	Start(ctx context.Context, contact Contact) (ProfileView, error)
	View(ctx context.Context, userID identity.UserID) (ProfileView, error)
	SelectRegion(ctx context.Context, userID identity.UserID, region model.RegionID) (ProfileView, error)
	SelectOperator(ctx context.Context, userID identity.UserID, operator model.OperatorID) (ProfileView, error)
	SelectQueue(ctx context.Context, userID identity.UserID, queue model.QueueKey) (ProfileView, error)
	SetAlerts(ctx context.Context, userID identity.UserID, alerts AlertToggles) (ProfileView, error)
	SetLeadMinutes(ctx context.Context, userID identity.UserID, minutes int) (ProfileView, error)
	SetQuietHours(ctx context.Context, userID identity.UserID, window *QuietWindow) (ProfileView, error)
	SetEmergencyBypass(ctx context.Context, userID identity.UserID, enabled bool) (ProfileView, error)
	RequestDeletion(ctx context.Context, userID identity.UserID) (DeletionStatus, error)
}

// IntervalPosition is the interval's relation to the current instant.
type IntervalPosition string

const (
	PositionPast     IntervalPosition = "past"
	PositionCurrent  IntervalPosition = "current"
	PositionUpcoming IntervalPosition = "upcoming"
)

// IntervalView is one schedule interval with its Kyiv local labels, certainty,
// position, and the identity of the snapshot that supplied it. The zero
// Snapshot means the supplying snapshot is unknown.
type IntervalView struct {
	// StartAt is the absolute start instant, used to order events across clock changes.
	StartAt    time.Time
	StartLocal string
	EndLocal   string
	Certainty  model.Certainty
	Position   IntervalPosition
	Snapshot   model.SnapshotRef
}

// Possible reports whether the interval is a possible, not definite, outage.
func (v IntervalView) Possible() bool { return v.Certainty == model.CertaintyPossible }

// StatusTrust is the single trust decision applied before a view may render a
// current-status color. The zero value keeps the view's source-local decision;
// the status service sets an explicit value wherever emergency evidence or
// unresolved data must suppress colors.
type StatusTrust string

const (
	// TrustTrusted permits the view's own schedule colors.
	TrustTrusted StatusTrust = ""
	// TrustEmergency permits only the regional emergency warning.
	TrustEmergency StatusTrust = "emergency"
	// TrustHistorical marks a retained or fallback-only schedule shown as
	// labelled history, without current-status colors or an all-clear claim.
	TrustHistorical StatusTrust = "historical"
	// TrustSuppressed permits no current schedule color.
	TrustSuppressed StatusTrust = "suppressed"
	// TrustApplicabilityUnknown preserves the published schedule as qualified
	// information while withholding a current applicability claim.
	TrustApplicabilityUnknown StatusTrust = "applicability_unknown"
)

// NowView is the resolved current and next schedule state for one queue.
// Current is a definite interval only; PossibleCurrent is reported separately
// and never as a current outage. PreviousDayCovered carries whether the
// previous Kyiv day has trustworthy coverage, so a missing day is never
// presented as an all-clear. RegionName is the publishable catalog name and
// Snapshot is the identity of today's snapshot; the zero Snapshot means no
// today snapshot supplied the view.
type NowView struct {
	Region             model.RegionID
	RegionName         string
	Operator           model.OperatorID
	Queue              model.QueueKey
	Source             model.SourceID
	Label              string
	State              model.PublicationState
	Stale              bool
	PreviousDayCovered bool
	// ClearCovered reports that the shared day resolution marks a current
	// power gap: published schedule coverage of now, never measured supply.
	ClearCovered    bool
	// ExplicitCoverage and CoverageUnknown propagate explicit coverage so
	// unknown or clearance-only periods never render as green or all-clear.
	ExplicitCoverage bool
	CoverageUnknown  bool
	Snapshot        model.SnapshotRef
	Trust           StatusTrust
	Current         *IntervalView
	PossibleCurrent *IntervalView
	Next            *IntervalView
	NextPossible    *IntervalView
}

// DaySegmentKind identifies whether a day-view entry is a scheduled outage or
// the trustworthy uncovered remainder of the day.
type DaySegmentKind string

const (
	// DaySegmentOutage marks a definite or possible scheduled outage.
	DaySegmentOutage DaySegmentKind = "outage"
	// DaySegmentPowerGap marks a gap between scheduled outages. It describes
	// published schedule coverage only, never measured supply.
	DaySegmentPowerGap DaySegmentKind = "power_gap"
	// DaySegmentUnknown marks unknown or clearance-only explicit coverage.
	DaySegmentUnknown DaySegmentKind = "unknown"
)

// DaySegment is one chronological entry in a resolved day view. Certainty is
// meaningful only for outage segments; a power gap carries none.
type DaySegment struct {
	Kind       DaySegmentKind
	StartLocal string
	EndLocal   string
	Certainty  model.Certainty
	Position   IntervalPosition
}

// DayView is the resolved schedule for one queue and one literal date label.
type DayView struct {
	Region    model.RegionID
	Operator  model.OperatorID
	Queue     model.QueueKey
	Source    model.SourceID
	Label     string
	State     model.PublicationState
	Stale     bool
	Trust     StatusTrust
	FetchedAt time.Time
	// ExplicitCoverage and CoverageUnknown mirror the resolved coverage state.
	ExplicitCoverage bool
	CoverageUnknown  bool
	Segments         []DaySegment
}

// OperatorGroup is the region summary section for one operator. OperatorName
// is the publishable catalog name and may be empty when the catalog row is
// missing; the renderer then uses a neutral label and never the identity.
type OperatorGroup struct {
	Operator     model.OperatorID
	OperatorName string
	Queues       []NowView
}

// RegionSummary is the region-wide queue status grouped by operator.
// RegionName is the publishable catalog name and may be empty when the catalog
// row is missing; the renderer then uses a neutral label.
type RegionSummary struct {
	Region     model.RegionID
	RegionName string
	Label      string
	Source     model.SourceID
	FetchedAt  time.Time
	Emergency  bool
	Groups     []OperatorGroup
}

// Status resolves schedule-derived views. The status service supplies the
// implementation.
type Status interface {
	Now(ctx context.Context, scope Scope) (NowView, error)
	Day(ctx context.Context, scope Scope) (DayView, error)
	Tomorrow(ctx context.Context, scope Scope) (DayView, error)
	Region(ctx context.Context, region model.RegionID) (RegionSummary, error)
}

// RefreshProgress optionally reports whether a refresh covering the scope is
// genuinely running. The status service may implement it; when it does, /now
// shows progress instead of a current-status claim.
type RefreshProgress interface {
	RefreshInProgress(scope Scope) bool
}

// Sender delivers one Ukrainian HTML message to a chat.
type Sender interface {
	SendMessage(ctx context.Context, chatID identity.ChatID, text string) error
}
