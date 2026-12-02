package admin

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/identity"
	"energy-mk/internal/schedule/model"
)

// LoginPath is the console's unauthenticated entry point. Navigations are
// redirected here; the authentication slice owns that page.
const LoginPath = "/admin/login"

// Session is the authenticated administrator the console renders and audits.
type Session struct {
	AdminUserID string
	Username    string
	CSRFToken   string
}

// Authenticator validates the console session and its CSRF token. It is a local
// interface so the console does not depend on the authentication package's
// internals; cmd wires the concrete adapter.
type Authenticator interface {
	// Authenticate returns the administrator session presented by r. A missing,
	// unknown, expired, or revoked session is an error.
	Authenticate(ctx context.Context, r *http.Request) (Session, error)
	// VerifyCSRF compares the presented token with the session's token.
	VerifyCSRF(session Session, presented string) error
}

// RegionCoverage is one declared region and its enablement plus the verified
// operator/queue mappings used to compose announcement audiences. Disabled
// regions are declared but never polled.
type RegionCoverage struct {
	ID        model.RegionID
	Name      string
	Enabled   bool
	Operators []OperatorCoverage
}

// OperatorCoverage is one operator and its verified queue identifiers.
type OperatorCoverage struct {
	ID     model.OperatorID
	Name   string
	Queues []string
}

// HealthSnapshot is the source state the console displays. ActiveByRegion maps
// a declared region to its durably activated ingestion stream; an absent key
// means the region selection is unknown. Sources carries per-source/per-operator
// ingestion state, including historical rows from inactive sources. Regions
// carries all declared regions.
type HealthSnapshot struct {
	// ActiveByRegion resolves each region's durable source; absent key is unknown.
	ActiveByRegion map[model.RegionID]model.SourceID
	Sources        []model.SourceHealth
	Regions        []RegionCoverage
}

// SourceHealthProvider exposes ingestion health and declared coverage.
type SourceHealthProvider interface {
	Health(ctx context.Context) (HealthSnapshot, error)
}

// AnnouncementDraft is authored announcement content and targeting.
type AnnouncementDraft struct {
	Body        string
	Audience    string // "all", "region:<id>", "operator:<region>:<id>", "queue:<region>:<operator>:<queue>"
	Emergency   bool
	ScheduledAt *time.Time
	ExpiresAt   *time.Time
}

// Announcement is one announcement with dispatch counts.
type Announcement struct {
	ID              string
	Body            string
	Audience        string
	AudienceCount   int
	Emergency       bool
	State           string // draft | scheduled | dispatching | completed | cancelled
	ScheduledAt     *time.Time
	ExpiresAt       *time.Time
	PreviewRecorded bool
	CreatedAt       time.Time
	UpdatedAt       time.Time
	Total           int
	Sent            int
	Failed          int
	Uncertain       int
	Pending         int
}

// AnnouncementPreview is the rendered delivery text plus its resolved audience.
type AnnouncementPreview struct {
	Text       string
	Audience   string
	Recipients int
}

// AnnouncementService owns announcement persistence, preview, scheduling, and
// fan-out. Every mutating call records its own audit entry.
type AnnouncementService interface {
	List(ctx context.Context) ([]Announcement, error)
	Get(ctx context.Context, id string) (Announcement, error)
	Create(ctx context.Context, draft AnnouncementDraft) (Announcement, error)
	Update(ctx context.Context, id string, draft AnnouncementDraft) (Announcement, error)
	Preview(ctx context.Context, id string) (AnnouncementPreview, error)
	Schedule(ctx context.Context, id string, at time.Time) (Announcement, error)
	Cancel(ctx context.Context, id string) (Announcement, error)
	Duplicate(ctx context.Context, id string) (Announcement, error)
	// FindActiveMatch reports an identical active announcement, which requires
	// explicit confirmation before another is created.
	FindActiveMatch(ctx context.Context, draft AnnouncementDraft) (Announcement, bool, error)
}

// SupportMatch is one user lookup result.
type SupportMatch struct {
	UserID      identity.UserID
	Username    string
	DisplayName string
}

// SupportUser is the stored identity metadata allowed in the support view. It
// deliberately has no phone, contact, or message-history fields.
type SupportUser struct {
	ID                identity.UserID
	ChatID            identity.ChatID
	Username          string
	DisplayName       string
	LanguageCode      string
	HasPhoto          bool
	PhotoFileRef      string
	Blocked           bool
	DeletionRequested bool
	CreatedAt         time.Time
	UpdatedAt         time.Time
}

// SupportProfile is one named profile's settings as shown to support. Name is
// the fixed slot label. Silence has no duration, so there is no resume instant.
type SupportProfile struct {
	Name            string
	Region          string
	Operator        string
	Queue           string
	Localities      []string
	LeadMinutes     int
	Alerts          []string
	EmergencyBypass bool
	QuietHours      string
	Silenced        bool
	CreatedAt       time.Time
	UpdatedAt       time.Time
}

// SupportView combines a user's operational metadata with every named profile.
type SupportView struct {
	User     SupportUser
	Profiles []SupportProfile
}

// Photo is the on-demand Telegram profile photo bytes. It is streamed, never
// persisted.
type Photo struct {
	Data        []byte
	ContentType string
}

// SupportService resolves users for support and audits every access with an
// opaque subject reference. Photo fetches the Telegram photo reference through
// the Telegram client on demand.
type SupportService interface {
	// Search audits every disclosed subject before returning any match. An
	// audit failure must fail the whole lookup without returning data.
	Search(ctx context.Context, actor, query string) ([]SupportMatch, error)
	View(ctx context.Context, userID identity.UserID) (SupportView, error)
	Photo(ctx context.Context, fileRef string) (Photo, error)
	// AuditAccess records the administrator's access without copying
	// user-identifying values into the audit log.
	AuditAccess(ctx context.Context, actor string, userID identity.UserID) error
}

// DeletionRequest is a pending data-deletion request.
type DeletionRequest struct {
	ID          string
	UserID      identity.UserID
	RequestedAt time.Time
	State       string
}

// DeletionCompletion reports the outcome of an administrator completion.
type DeletionCompletion struct {
	UserID           identity.UserID
	ConfirmationSent bool
	// ConfirmationError is a display-safe summary when the single confirmation
	// could not be sent. Deletion still completed.
	ConfirmationError string
}

// DeletionService lists and completes deletion requests. Completion records its
// own audit entry and removes the audit subject mapping.
type DeletionService interface {
	// Pending audits every subject disclosed in the queue before returning it.
	// An audit failure must fail the whole listing without returning data.
	Pending(ctx context.Context, actor string) ([]DeletionRequest, error)
	Complete(ctx context.Context, actor string, userID identity.UserID) (DeletionCompletion, error)
}

// RetentionSettings are the administrator-controlled retention values in days.
type RetentionSettings struct {
	DeliveryDays  int
	AggregateDays int
	MinGroup      int
}

// Retention bounds. A change outside them is rejected and the previous value is
// kept.
const (
	MinRetentionDays          = 1
	MaxRetentionDays          = 3650
	MinAggregateRetentionDays = 30
	MaxAggregateRetentionDays = 3650
	MinGroupFloor             = 2
	MinGroupCeiling           = 100
)

// RetentionService reads and writes retention settings. Saving records its own
// audit entry and applies to the next purge.
type RetentionService interface {
	Settings(ctx context.Context) (RetentionSettings, error)
	SaveSettings(ctx context.Context, actor string, settings RetentionSettings) error
}

// RegionStat is an anonymized per-region profile count.
type RegionStat struct {
	Region   string
	Profiles int
}

// AnalyticsReport is anonymized aggregate activity. It has no per-user data.
type AnalyticsReport struct {
	ActiveProfiles int
	// AlertUsers and DeliveryUsers are distinct people behind AlertsSent and
	// Deliveries. Suppression uses these counts, never the delivery volume.
	AlertUsers     int
	AlertsSent     int
	DeliveryUsers  int
	Deliveries     int
	Delivered      int
	SourceFailures int
	Regions        []RegionStat
	MinGroup       int
}

// AnalyticsProvider derives anonymized aggregates only.
type AnalyticsProvider interface {
	Analytics(ctx context.Context) (AnalyticsReport, error)
}

// AuditEntry is one append-only audit row. SubjectRef is opaque and never
// resolved to a person by the console.
type AuditEntry struct {
	ID         string
	Actor      string
	Action     string
	Outcome    string
	SubjectRef string
	CreatedAt  time.Time
}

// AuditFilter narrows the read-only audit view. Zero fields do not filter.
type AuditFilter struct {
	Actor  string
	Action string
	From   *time.Time
	To     *time.Time
}

// AuditLog reads audit entries. It offers no update or delete operation.
type AuditLog interface {
	Query(ctx context.Context, filter AuditFilter) ([]AuditEntry, error)
}

// Options wires the console's collaborators. Every collaborator except Logger is
// required: the console fails rather than silently serving an incomplete view.
// Logger is optional and defaults to slog.Default.
type Options struct {
	Auth          Authenticator
	Health        SourceHealthProvider
	Announcements AnnouncementService
	Support       SupportService
	Deletions     DeletionService
	Retention     RetentionService
	Analytics     AnalyticsProvider
	Audit         AuditLog
	// Refresh and RefreshAudit are optional as a pair. The console exposes the
	// immediate-refresh action only when both are wired; it never starts a
	// privileged refresh without recording its audit entry.
	Refresh      RefreshService
	RefreshAudit RefreshAudit
	Clock        clock.Clock
	// Logger receives sanitized operational diagnostics; it defaults to
	// slog.Default when omitted.
	Logger *slog.Logger
}
