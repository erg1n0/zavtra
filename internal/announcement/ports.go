package announcement

import (
	"context"
	"time"

	"energy-mk/internal/delivery"
	"energy-mk/internal/identity"
)

// Repository persists announcements and reusable templates. Implementations
// translate database failures to apperr values at this boundary. FindActive
// only considers announcements in an active state (scheduled or dispatching)
// with identical content hash and audience selector.
type Repository interface {
	InsertAnnouncement(ctx context.Context, announcement Announcement) error
	UpdateAnnouncement(ctx context.Context, announcement Announcement) error
	Announcement(ctx context.Context, id string) (Announcement, error)
	ListAnnouncements(ctx context.Context) ([]Announcement, error)
	FindActiveAnnouncement(ctx context.Context, contentHash string, audience Audience) (Announcement, bool, error)

	InsertTemplate(ctx context.Context, template Template) error
	UpdateTemplate(ctx context.Context, template Template) error
	// DeleteTemplate atomically soft-deletes an active template and appends its audit event.
	DeleteTemplate(ctx context.Context, id, actor string, at time.Time) error
	Template(ctx context.Context, id string) (Template, error)
	ListTemplates(ctx context.Context) ([]Template, error)
}

// Directory provides candidate active profiles for audience resolution. It is
// read at preview time and again at dispatch time; the service applies the
// selector and excludes deleted, blocked, and inactive profiles, so a user who
// changed state before dispatch is not selected from stale data.
type Directory interface {
	Members(ctx context.Context, audience Audience) ([]Member, error)
}

// DispatchRequest is one announcement fan-out. Recipients have already been
// resolved and filtered by the announcement service. Text is the rendered
// delivery text that was previewed.
type DispatchRequest struct {
	AnnouncementID string
	Recipients     []identity.UserID
	Text           string
	ContentHash    string
	Priority       Priority
	Emergency      bool
	Quiet          delivery.QuietAction
	ScheduledAt    time.Time
	ExpiresAt      time.Time
}

// DispatchReport summarises one idempotent enqueue or resume pass.
type DispatchReport struct {
	Enqueued int
	Existing int
	Skipped  int
}

// Progress is the per-recipient ledger state for one announcement.
type Progress struct {
	Total     int
	Pending   int
	Delivered int
	Uncertain int
	Failed    int
	Skipped   int
	Blocked   int
	Cancelled int
}

// Remaining reports recipients without a terminal outcome.
func (p Progress) Remaining() int { return p.Pending }

// Dispatcher owns the per-recipient dispatch ledger and outbox. Implementations
// guarantee at most one ledger row per announcement and recipient, never
// resend to a recipient whose outcome is uncertain, and make resume and cancel
// idempotent. Resume must not add recipients that were not already enqueued.
type Dispatcher interface {
	Enqueue(ctx context.Context, request DispatchRequest) (DispatchReport, error)
	Resume(ctx context.Context, announcementID string) (DispatchReport, error)
	Cancel(ctx context.Context, announcementID string) (int, error)
	Progress(ctx context.Context, announcementID string) (Progress, error)
}

// AuditEntry is one append-only announcement audit event. It deliberately
// carries selectors and counts instead of recipient identities, and never
// stores a user identifier.
type AuditEntry struct {
	Actor               string
	Action              string
	Outcome             string
	SubjectRef          string
	ContentHash         string
	PreviousContentHash string
	Audience            Audience
	AudienceCount       int
	Delivered           int
	Failed              int
	Skipped             int
	Cancelled           int
	At                  time.Time
}

// AuditSink appends announcement audit events. Implementations must never
// update or delete existing entries.
type AuditSink interface {
	Append(ctx context.Context, entry AuditEntry) error
}

// Canonical audit actions.
const (
	AuditActionCreate   = "announcement.create"
	AuditActionEdit     = "announcement.edit"
	AuditActionPreview  = "announcement.preview"
	AuditActionSchedule = "announcement.schedule"
	AuditActionCancel   = "announcement.cancel"
	AuditActionDispatch = "announcement.dispatch"
)

// AuditActorSystem is the actor recorded for automatic dispatch and terminal
// outcomes.
const AuditActorSystem = "system"
