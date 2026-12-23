package announcement

import (
	"context"
	"fmt"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/clock"
	"energy-mk/internal/delivery"
	"energy-mk/internal/identity"
)

// Service composes, previews, schedules, dispatches, and audits
// announcements. All persistence, audience lookup, fan-out, and auditing go
// through narrow ports so the same behaviour is exercised without production
// collaborators.
type Service struct {
	renderer   Renderer
	repo       Repository
	directory  Directory
	dispatcher Dispatcher
	audit      AuditSink
	now        clock.Clock
	location   *time.Location
}

// Options configures a Service. Repository, Directory, Dispatcher, and Audit
// are required.
type Options struct {
	Clock      clock.Clock
	Renderer   Renderer
	Repository Repository
	Directory  Directory
	Dispatcher Dispatcher
	Audit      AuditSink
	// Location is the scheduling time zone. It defaults to Europe/Kyiv.
	Location *time.Location
}

// New returns an announcement service.
func New(opts Options) (*Service, error) {
	if opts.Repository == nil {
		return nil, fmt.Errorf("announcement: repository is required")
	}
	if opts.Directory == nil {
		return nil, fmt.Errorf("announcement: directory is required")
	}
	if opts.Dispatcher == nil {
		return nil, fmt.Errorf("announcement: dispatcher is required")
	}
	if opts.Audit == nil {
		return nil, fmt.Errorf("announcement: audit sink is required")
	}
	now := opts.Clock
	if now == nil {
		now = clock.SystemClock{}
	}
	renderer := opts.Renderer
	if renderer == nil {
		renderer = HTMLRenderer{}
	}
	location := opts.Location
	if location == nil {
		loaded, err := time.LoadLocation("Europe/Kyiv")
		if err != nil {
			return nil, fmt.Errorf("load scheduling location: %w", err)
		}
		location = loaded
	}
	return &Service{
		renderer:   renderer,
		repo:       opts.Repository,
		directory:  opts.Directory,
		dispatcher: opts.Dispatcher,
		audit:      opts.Audit,
		now:        now,
		location:   location,
	}, nil
}

// Location is the scheduling time zone used for quiet-hour interpretation and
// audit timestamps.
func (s *Service) Location() *time.Location { return s.location }

// List returns every announcement.
func (s *Service) List(ctx context.Context) ([]Announcement, error) {
	return s.repo.ListAnnouncements(ctx)
}

// Get returns one announcement.
func (s *Service) Get(ctx context.Context, id string) (Announcement, error) {
	if id == "" {
		return Announcement{}, &apperr.ValidationError{Field: "id", Err: fmt.Errorf("id is required")}
	}
	return s.repo.Announcement(ctx, id)
}

// CreateOptions controls duplicate handling on creation.
type CreateOptions struct {
	// ConfirmDuplicate records that the administrator explicitly confirmed
	// creating content and audience identical to an active announcement.
	ConfirmDuplicate bool
}

// Create validates and stores a draft. Identical active content and audience
// require explicit confirmation.
func (s *Service) Create(ctx context.Context, actor string, draft Draft, opts CreateOptions) (Announcement, error) {
	if actor == "" {
		return Announcement{}, &apperr.ValidationError{Field: "actor", Err: fmt.Errorf("actor is required")}
	}
	rendered, err := s.validateDraft(draft)
	if err != nil {
		return Announcement{}, err
	}
	hash := ContentHash(rendered)
	existing, found, err := s.repo.FindActiveAnnouncement(ctx, hash, draft.Audience)
	if err != nil {
		return Announcement{}, fmt.Errorf("find duplicate announcement: %w", err)
	}
	if found && !opts.ConfirmDuplicate {
		return Announcement{}, fmt.Errorf("%w: an identical active announcement %s requires confirmation", apperr.ErrConflict, existing.ID)
	}
	now := s.now.Now().UTC()
	announcement := Announcement{
		ID:          NewID(),
		Body:        draft.Body,
		ContentHash: hash,
		Priority:    draft.Priority,
		Audience:    draft.Audience,
		State:       StateDraft,
		ScheduledAt: cloneTime(draft.ScheduledAt),
		ExpiresAt:   cloneTime(draft.ExpiresAt),
		CreatedBy:   actor,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	if err := s.repo.InsertAnnouncement(ctx, announcement); err != nil {
		return Announcement{}, fmt.Errorf("create announcement: %w", err)
	}
	if err := s.appendAudit(ctx, AuditEntry{
		Actor:       actor,
		Action:      AuditActionCreate,
		Outcome:     "created",
		SubjectRef:  announcement.ID,
		ContentHash: announcement.ContentHash,
		Audience:    announcement.Audience,
		At:          now,
	}); err != nil {
		return announcement, err
	}
	return announcement, nil
}

// FindActiveMatch reports an active announcement with the same content hash and
// audience. The console uses it to require explicit duplicate confirmation.
func (s *Service) FindActiveMatch(ctx context.Context, draft Draft) (Announcement, bool, error) {
	rendered, err := s.validateDraft(draft)
	if err != nil {
		return Announcement{}, false, err
	}
	return s.repo.FindActiveAnnouncement(ctx, ContentHash(rendered), draft.Audience)
}

// Update replaces an editable draft or scheduled announcement. Content is
// immutable once dispatch starts. A content or audience change invalidates the
// recorded preview and, when the announcement was scheduled, returns it to
// draft so it cannot dispatch unreviewed.
func (s *Service) Update(ctx context.Context, actor, id string, draft Draft) (Announcement, error) {
	if actor == "" {
		return Announcement{}, &apperr.ValidationError{Field: "actor", Err: fmt.Errorf("actor is required")}
	}
	announcement, err := s.Get(ctx, id)
	if err != nil {
		return Announcement{}, err
	}
	if announcement.State != StateDraft && announcement.State != StateScheduled {
		return Announcement{}, fmt.Errorf("%w: announcement content is immutable after dispatch starts", apperr.ErrConflict)
	}
	rendered, err := s.validateDraft(draft)
	if err != nil {
		return Announcement{}, err
	}
	previous := announcement.ContentHash
	hash := ContentHash(rendered)
	contentChanged := hash != previous || announcement.Audience != draft.Audience

	now := s.now.Now().UTC()
	announcement.Body = draft.Body
	announcement.Priority = draft.Priority
	announcement.Audience = draft.Audience
	announcement.ScheduledAt = cloneTime(draft.ScheduledAt)
	announcement.ExpiresAt = cloneTime(draft.ExpiresAt)
	announcement.ContentHash = hash
	announcement.UpdatedAt = now
	if contentChanged {
		announcement.PreviewedAt = nil
		if announcement.State == StateScheduled {
			announcement.State = StateDraft
		}
	}
	if announcement.State == StateScheduled && announcement.ScheduledAt == nil {
		announcement.State = StateDraft
	}
	if err := s.repo.UpdateAnnouncement(ctx, announcement); err != nil {
		return Announcement{}, fmt.Errorf("update announcement: %w", err)
	}
	if err := s.appendAudit(ctx, AuditEntry{
		Actor:               actor,
		Action:              AuditActionEdit,
		Outcome:             "updated",
		SubjectRef:          announcement.ID,
		ContentHash:         announcement.ContentHash,
		PreviousContentHash: previous,
		Audience:            announcement.Audience,
		At:                  now,
	}); err != nil {
		return announcement, err
	}
	return announcement, nil
}

// Preview renders the announcement through the delivery renderer, records the
// preview, and returns the exact text and resolved audience display. Scheduling
// without a recorded preview is rejected.
func (s *Service) Preview(ctx context.Context, actor, id string) (Preview, error) {
	if actor == "" {
		return Preview{}, &apperr.ValidationError{Field: "actor", Err: fmt.Errorf("actor is required")}
	}
	announcement, err := s.Get(ctx, id)
	if err != nil {
		return Preview{}, err
	}
	if announcement.State != StateDraft && announcement.State != StateScheduled {
		return Preview{}, fmt.Errorf("%w: announcement cannot be previewed in state %s", apperr.ErrConflict, announcement.State)
	}
	rendered, err := s.renderer.Render(announcement.Body)
	if err != nil {
		return Preview{}, err
	}
	recipients, err := s.resolveAudience(ctx, announcement.Audience)
	if err != nil {
		return Preview{}, err
	}
	now := s.now.Now().UTC()
	announcement.PreviewedAt = &now
	announcement.ContentHash = ContentHash(rendered)
	announcement.UpdatedAt = now
	if err := s.repo.UpdateAnnouncement(ctx, announcement); err != nil {
		return Preview{}, fmt.Errorf("record preview: %w", err)
	}
	if err := s.appendAudit(ctx, AuditEntry{
		Actor:         actor,
		Action:        AuditActionPreview,
		Outcome:       "previewed",
		SubjectRef:    announcement.ID,
		ContentHash:   announcement.ContentHash,
		Audience:      announcement.Audience,
		AudienceCount: len(recipients),
		At:            now,
	}); err != nil {
		return Preview{}, err
	}
	return Preview{
		Text:       rendered.Text,
		Length:     rendered.Length,
		Audience:   announcement.Audience.String(),
		Recipients: len(recipients),
	}, nil
}

// Schedule sets the absolute dispatch instant. The instant is displayed and
// interpreted in Europe/Kyiv by the console; storage is UTC. A recorded preview
// for the current content is mandatory.
func (s *Service) Schedule(ctx context.Context, actor, id string, at time.Time) (Announcement, error) {
	if actor == "" {
		return Announcement{}, &apperr.ValidationError{Field: "actor", Err: fmt.Errorf("actor is required")}
	}
	announcement, err := s.Get(ctx, id)
	if err != nil {
		return Announcement{}, err
	}
	if announcement.State != StateDraft && announcement.State != StateScheduled {
		return Announcement{}, fmt.Errorf("%w: announcement cannot be scheduled in state %s", apperr.ErrConflict, announcement.State)
	}
	if at.IsZero() {
		return Announcement{}, &apperr.ValidationError{Field: "scheduled_at", Err: fmt.Errorf("scheduled time is required")}
	}
	now := s.now.Now().UTC()
	at = at.UTC()
	if at.Before(now) {
		return Announcement{}, &apperr.ValidationError{Field: "scheduled_at", Err: fmt.Errorf("must not be in the past")}
	}
	if announcement.ExpiresAt != nil && !announcement.ExpiresAt.After(at) {
		return Announcement{}, &apperr.ValidationError{Field: "expires_at", Err: fmt.Errorf("must be after the scheduled time")}
	}
	rendered, err := s.renderer.Render(announcement.Body)
	if err != nil {
		return Announcement{}, err
	}
	if announcement.PreviewedAt == nil || announcement.ContentHash != ContentHash(rendered) {
		return Announcement{}, &apperr.ValidationError{Field: "preview", Err: fmt.Errorf("a preview is required before scheduling")}
	}
	announcement.ScheduledAt = cloneTime(&at)
	announcement.State = StateScheduled
	announcement.UpdatedAt = now
	if err := s.repo.UpdateAnnouncement(ctx, announcement); err != nil {
		return Announcement{}, fmt.Errorf("schedule announcement: %w", err)
	}
	if err := s.appendAudit(ctx, AuditEntry{
		Actor:       actor,
		Action:      AuditActionSchedule,
		Outcome:     "scheduled",
		SubjectRef:  announcement.ID,
		ContentHash: announcement.ContentHash,
		Audience:    announcement.Audience,
		At:          now,
	}); err != nil {
		return announcement, err
	}
	return announcement, nil
}

// Cancel stops a draft or scheduled announcement before dispatch starts.
func (s *Service) Cancel(ctx context.Context, actor, id string) (Announcement, error) {
	if actor == "" {
		return Announcement{}, &apperr.ValidationError{Field: "actor", Err: fmt.Errorf("actor is required")}
	}
	announcement, err := s.Get(ctx, id)
	if err != nil {
		return Announcement{}, err
	}
	if announcement.State == StateDispatching || announcement.DispatchStartedAt != nil {
		return Announcement{}, fmt.Errorf("%w: dispatch has started", apperr.ErrConflict)
	}
	if announcement.State == StateCompleted || announcement.State == StateCancelled {
		return Announcement{}, fmt.Errorf("%w: announcement is already terminal", apperr.ErrConflict)
	}
	cancelledIntent := 0
	if announcement.State == StateScheduled {
		cancelledIntent, err = s.dispatcher.Cancel(ctx, announcement.ID)
		if err != nil {
			return Announcement{}, fmt.Errorf("cancel announcement intents: %w", err)
		}
	}
	now := s.now.Now().UTC()
	announcement.State = StateCancelled
	announcement.UpdatedAt = now
	if err := s.repo.UpdateAnnouncement(ctx, announcement); err != nil {
		return Announcement{}, fmt.Errorf("cancel announcement: %w", err)
	}
	if err := s.appendAudit(ctx, AuditEntry{
		Actor:       actor,
		Action:      AuditActionCancel,
		Outcome:     "cancelled",
		SubjectRef:  announcement.ID,
		ContentHash: announcement.ContentHash,
		Audience:    announcement.Audience,
		Cancelled:   cancelledIntent,
		At:          now,
	}); err != nil {
		return announcement, err
	}
	return announcement, nil
}

// DispatchResult reports one idempotent dispatch pass.
type DispatchResult struct {
	Announcement Announcement
	Recipients   int
	Report       DispatchReport
}

// Dispatch starts or resumes fan-out for a due announcement. A restart while
// dispatching resumes the existing ledger instead of re-resolving the audience,
// so nobody receives a second copy and nobody added after the start is included.
func (s *Service) Dispatch(ctx context.Context, id string) (DispatchResult, error) {
	announcement, err := s.Get(ctx, id)
	if err != nil {
		return DispatchResult{}, err
	}
	now := s.now.Now().UTC()
	switch announcement.State {
	case StateDispatching:
		if announcement.ExpiresAt != nil && !now.Before(*announcement.ExpiresAt) {
			return s.expireDispatch(ctx, announcement, now)
		}
		report, err := s.dispatcher.Resume(ctx, announcement.ID)
		if err != nil {
			return DispatchResult{Announcement: announcement}, fmt.Errorf("resume announcement dispatch: %w", err)
		}
		return DispatchResult{Announcement: announcement, Report: report}, nil
	case StateScheduled:
	default:
		return DispatchResult{}, fmt.Errorf("%w: announcement is not scheduled", apperr.ErrConflict)
	}
	if announcement.ScheduledAt == nil {
		return DispatchResult{}, fmt.Errorf("%w: announcement has no scheduled time", apperr.ErrConflict)
	}
	if announcement.ExpiresAt != nil && !now.Before(*announcement.ExpiresAt) {
		return s.expireDispatch(ctx, announcement, now)
	}
	if now.Before(*announcement.ScheduledAt) {
		return DispatchResult{}, fmt.Errorf("%w: announcement is not due", apperr.ErrConflict)
	}
	rendered, err := s.renderer.Render(announcement.Body)
	if err != nil {
		return DispatchResult{}, err
	}
	if announcement.PreviewedAt == nil || announcement.ContentHash != ContentHash(rendered) {
		return DispatchResult{}, &apperr.ValidationError{Field: "preview", Err: fmt.Errorf("a preview is required before dispatch")}
	}
	recipients, err := s.resolveAudience(ctx, announcement.Audience)
	if err != nil {
		return DispatchResult{}, err
	}
	if len(recipients) == 0 {
		announcement.State = StateCompleted
		announcement.UpdatedAt = now
		if err := s.repo.UpdateAnnouncement(ctx, announcement); err != nil {
			return DispatchResult{}, fmt.Errorf("complete empty announcement: %w", err)
		}
		if err := s.appendAudit(ctx, AuditEntry{
			Actor:       AuditActorSystem,
			Action:      AuditActionDispatch,
			Outcome:     "no_recipients",
			SubjectRef:  announcement.ID,
			ContentHash: announcement.ContentHash,
			Audience:    announcement.Audience,
			At:          now,
		}); err != nil {
			return DispatchResult{Announcement: announcement}, err
		}
		return DispatchResult{Announcement: announcement}, nil
	}

	announcement.State = StateDispatching
	announcement.DispatchStartedAt = &now
	announcement.UpdatedAt = now
	if err := s.repo.UpdateAnnouncement(ctx, announcement); err != nil {
		return DispatchResult{}, fmt.Errorf("start announcement dispatch: %w", err)
	}
	if err := s.appendAudit(ctx, AuditEntry{
		Actor:         AuditActorSystem,
		Action:        AuditActionDispatch,
		Outcome:       "started",
		SubjectRef:    announcement.ID,
		ContentHash:   announcement.ContentHash,
		Audience:      announcement.Audience,
		AudienceCount: len(recipients),
		At:            now,
	}); err != nil {
		return DispatchResult{Announcement: announcement, Recipients: len(recipients)}, err
	}

	request := DispatchRequest{
		AnnouncementID: announcement.ID,
		Recipients:     recipients,
		Text:           rendered.Text,
		ContentHash:    announcement.ContentHash,
		Priority:       announcement.Priority,
		Emergency:      announcement.Priority == PriorityEmergency,
		Quiet:          delivery.QuietDefer,
		ScheduledAt:    *announcement.ScheduledAt,
	}
	if announcement.ExpiresAt != nil {
		request.ExpiresAt = *announcement.ExpiresAt
	}
	report, err := s.dispatcher.Enqueue(ctx, request)
	if err != nil {
		return DispatchResult{Announcement: announcement, Recipients: len(recipients)}, fmt.Errorf("enqueue announcement dispatch: %w", err)
	}
	return DispatchResult{Announcement: announcement, Recipients: len(recipients), Report: report}, nil
}

func (s *Service) expireDispatch(ctx context.Context, announcement Announcement, now time.Time) (DispatchResult, error) {
	cancelled, err := s.dispatcher.Cancel(ctx, announcement.ID)
	if err != nil {
		return DispatchResult{Announcement: announcement}, fmt.Errorf("cancel expired announcement: %w", err)
	}
	announcement.State = StateCompleted
	announcement.UpdatedAt = now
	if err := s.repo.UpdateAnnouncement(ctx, announcement); err != nil {
		return DispatchResult{}, fmt.Errorf("complete expired announcement: %w", err)
	}
	if err := s.appendAudit(ctx, AuditEntry{
		Actor:       AuditActorSystem,
		Action:      AuditActionDispatch,
		Outcome:     "expired",
		SubjectRef:  announcement.ID,
		ContentHash: announcement.ContentHash,
		Audience:    announcement.Audience,
		Cancelled:   cancelled,
		At:          now,
	}); err != nil {
		return DispatchResult{Announcement: announcement}, err
	}
	return DispatchResult{Announcement: announcement}, nil
}

// Finalize completes a dispatching announcement once every recipient has a
// terminal outcome. Unsent intents of an announcement that expired mid-dispatch
// are cancelled and counted. A recipient whose outcome is uncertain is counted
// as failed for the audit trail and is never resent.
func (s *Service) Finalize(ctx context.Context, id string) (Announcement, error) {
	announcement, err := s.Get(ctx, id)
	if err != nil {
		return Announcement{}, err
	}
	if announcement.State == StateCompleted || announcement.State == StateCancelled {
		return announcement, nil
	}
	if announcement.State != StateDispatching {
		return Announcement{}, fmt.Errorf("%w: announcement dispatch has not started", apperr.ErrConflict)
	}
	now := s.now.Now().UTC()
	progress, err := s.dispatcher.Progress(ctx, announcement.ID)
	if err != nil {
		return Announcement{}, fmt.Errorf("read announcement progress: %w", err)
	}
	expired := false
	if progress.Remaining() > 0 {
		if announcement.ExpiresAt == nil || now.Before(*announcement.ExpiresAt) {
			return Announcement{}, fmt.Errorf("%w: announcement dispatch is still in progress", apperr.ErrConflict)
		}
		if _, err := s.dispatcher.Cancel(ctx, announcement.ID); err != nil {
			return Announcement{}, fmt.Errorf("cancel expired announcement dispatch: %w", err)
		}
		expired = true
		progress, err = s.dispatcher.Progress(ctx, announcement.ID)
		if err != nil {
			return Announcement{}, fmt.Errorf("read announcement progress after expiry: %w", err)
		}
	}
	announcement.State = StateCompleted
	announcement.UpdatedAt = now
	if err := s.repo.UpdateAnnouncement(ctx, announcement); err != nil {
		return Announcement{}, fmt.Errorf("finalize announcement: %w", err)
	}
	outcome := "completed"
	failed := progress.Failed
	switch {
	case expired:
		outcome = "expired"
	case progress.Uncertain > 0:
		outcome = "completed_uncertain"
	}
	failed += progress.Uncertain
	if err := s.appendAudit(ctx, AuditEntry{
		Actor:       AuditActorSystem,
		Action:      AuditActionDispatch,
		Outcome:     outcome,
		SubjectRef:  announcement.ID,
		ContentHash: announcement.ContentHash,
		Audience:    announcement.Audience,
		Delivered:   progress.Delivered,
		Failed:      failed,
		Skipped:     progress.Skipped + progress.Blocked,
		Cancelled:   progress.Cancelled,
		At:          now,
	}); err != nil {
		return announcement, err
	}
	return announcement, nil
}

// Progress returns recipient ledger counts for an announcement. Announcements
// that have not started dispatch report zero counts.
func (s *Service) Progress(ctx context.Context, id string) (Progress, error) {
	announcement, err := s.Get(ctx, id)
	if err != nil {
		return Progress{}, err
	}
	switch announcement.State {
	case StateDispatching, StateCompleted, StateCancelled:
		return s.dispatcher.Progress(ctx, announcement.ID)
	default:
		return Progress{}, nil
	}
}

// CountAudience returns the number of currently matching eligible recipients,
// used by the console before scheduling.
func (s *Service) CountAudience(ctx context.Context, audience Audience) (int, error) {
	if err := audience.Validate(); err != nil {
		return 0, err
	}
	recipients, err := s.resolveAudience(ctx, audience)
	if err != nil {
		return 0, err
	}
	return len(recipients), nil
}

func (s *Service) resolveAudience(ctx context.Context, audience Audience) ([]identity.UserID, error) {
	if err := audience.Validate(); err != nil {
		return nil, err
	}
	members, err := s.directory.Members(ctx, audience)
	if err != nil {
		return nil, fmt.Errorf("resolve audience: %w", err)
	}
	return selectMembers(members, audience), nil
}

// DispatchRules are the delivery-time gating rules for this announcement.
// Normal announcements defer during quiet hours or a manual pause; emergency
// announcements defer only for users who did not opt in to bypass. Expiry is
// enforced by the delivery gate as well as by Dispatch and Finalize.
func (a Announcement) DispatchRules() delivery.DispatchRules {
	rules := delivery.DispatchRules{
		Quiet:     delivery.QuietDefer,
		Emergency: a.Priority == PriorityEmergency,
	}
	if a.ExpiresAt != nil {
		rules.ExpiresAt = *a.ExpiresAt
	}
	return rules
}

// CreateTemplate stores reusable content after validating restricted
// formatting.
func (s *Service) CreateTemplate(ctx context.Context, name, body string) (Template, error) {
	name, body, err := s.validateTemplate(name, body)
	if err != nil {
		return Template{}, err
	}
	now := s.now.Now().UTC()
	template := Template{ID: NewID(), Name: name, Body: body, CreatedAt: now, UpdatedAt: now}
	if err := s.repo.InsertTemplate(ctx, template); err != nil {
		return Template{}, fmt.Errorf("create announcement template: %w", err)
	}
	return template, nil
}

// UpdateTemplate replaces a reusable template after revalidating it.
func (s *Service) UpdateTemplate(ctx context.Context, id, name, body string) (Template, error) {
	template, err := s.Template(ctx, id)
	if err != nil {
		return Template{}, err
	}
	name, body, err = s.validateTemplate(name, body)
	if err != nil {
		return Template{}, err
	}
	template.Name = name
	template.Body = body
	template.UpdatedAt = s.now.Now().UTC()
	if err := s.repo.UpdateTemplate(ctx, template); err != nil {
		return Template{}, fmt.Errorf("update announcement template: %w", err)
	}
	return template, nil
}

// DeleteTemplate deletes an active template and records the actor atomically.
func (s *Service) DeleteTemplate(ctx context.Context, id, actor string) error {
	if id == "" {
		return &apperr.ValidationError{Field: "id", Err: fmt.Errorf("id is required")}
	}
	if actor == "" {
		return &apperr.ValidationError{Field: "actor", Err: fmt.Errorf("actor is required")}
	}
	if err := s.repo.DeleteTemplate(ctx, id, actor, s.now.Now().UTC()); err != nil {
		return fmt.Errorf("delete announcement template: %w", err)
	}
	return nil
}

// Template returns one reusable template.
func (s *Service) Template(ctx context.Context, id string) (Template, error) {
	if id == "" {
		return Template{}, &apperr.ValidationError{Field: "id", Err: fmt.Errorf("id is required")}
	}
	return s.repo.Template(ctx, id)
}

// Templates returns every reusable template.
func (s *Service) Templates(ctx context.Context) ([]Template, error) {
	return s.repo.ListTemplates(ctx)
}

// DraftFromTemplate fills {{placeholder}} markers and returns editable draft
// content. Priority and audience remain for the administrator to choose.
func (s *Service) DraftFromTemplate(ctx context.Context, templateID string, values map[string]string) (Draft, error) {
	template, err := s.Template(ctx, templateID)
	if err != nil {
		return Draft{}, err
	}
	body, err := fillTemplate(s.renderer, template.Body, values)
	if err != nil {
		return Draft{}, err
	}
	return Draft{Body: body}, nil
}

func (s *Service) appendAudit(ctx context.Context, entry AuditEntry) error {
	if entry.At.IsZero() {
		entry.At = s.now.Now().UTC()
	}
	if err := s.audit.Append(ctx, entry); err != nil {
		return fmt.Errorf("append announcement audit: %w", err)
	}
	return nil
}

func cloneTime(value *time.Time) *time.Time {
	if value == nil {
		return nil
	}
	cloned := value.UTC()
	return &cloned
}
