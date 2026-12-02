package announcement_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/announcement"
	"energy-mk/internal/apperr"
	"energy-mk/internal/identity"
)

type fixedClock struct{ now time.Time }

func (c *fixedClock) Now() time.Time { return c.now }

func (c *fixedClock) advance(d time.Duration) { c.now = c.now.Add(d) }

func kyiv(t *testing.T) *time.Location {
	t.Helper()
	location, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		t.Fatalf("load Europe/Kyiv: %v", err)
	}
	return location
}

type fakeRepo struct {
	mu            sync.Mutex
	announcements map[string]announcement.Announcement
	templates     map[string]announcement.Template
	templateOrder []string
}

func newFakeRepo() *fakeRepo {
	return &fakeRepo{
		announcements: map[string]announcement.Announcement{},
		templates:     map[string]announcement.Template{},
	}
}

func (r *fakeRepo) InsertAnnouncement(_ context.Context, value announcement.Announcement) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.announcements[value.ID]; exists {
		return apperr.ErrConflict
	}
	r.announcements[value.ID] = value
	return nil
}

func (r *fakeRepo) UpdateAnnouncement(_ context.Context, value announcement.Announcement) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.announcements[value.ID]; !exists {
		return apperr.ErrNotFound
	}
	r.announcements[value.ID] = value
	return nil
}

func (r *fakeRepo) Announcement(_ context.Context, id string) (announcement.Announcement, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	value, exists := r.announcements[id]
	if !exists {
		return announcement.Announcement{}, apperr.ErrNotFound
	}
	return value, nil
}

func (r *fakeRepo) ListAnnouncements(context.Context) ([]announcement.Announcement, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	items := make([]announcement.Announcement, 0, len(r.announcements))
	for _, value := range r.announcements {
		items = append(items, value)
	}
	return items, nil
}

func (r *fakeRepo) FindActiveAnnouncement(_ context.Context, contentHash string, audience announcement.Audience) (announcement.Announcement, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, value := range r.announcements {
		if value.State.Active() && value.ContentHash == contentHash && value.Audience == audience {
			return value, true, nil
		}
	}
	return announcement.Announcement{}, false, nil
}

func (r *fakeRepo) InsertTemplate(_ context.Context, value announcement.Template) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, existing := range r.templates {
		if existing.Name == value.Name {
			return apperr.ErrConflict
		}
	}
	r.templates[value.ID] = value
	r.templateOrder = append(r.templateOrder, value.ID)
	return nil
}

func (r *fakeRepo) UpdateTemplate(_ context.Context, value announcement.Template) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.templates[value.ID]; !exists {
		return apperr.ErrNotFound
	}
	r.templates[value.ID] = value
	return nil
}

func (r *fakeRepo) Template(_ context.Context, id string) (announcement.Template, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	value, exists := r.templates[id]
	if !exists {
		return announcement.Template{}, apperr.ErrNotFound
	}
	return value, nil
}

func (r *fakeRepo) ListTemplates(context.Context) ([]announcement.Template, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	items := make([]announcement.Template, 0, len(r.templateOrder))
	for _, id := range r.templateOrder {
		items = append(items, r.templates[id])
	}
	return items, nil
}

func (r *fakeRepo) put(value announcement.Announcement) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.announcements[value.ID] = value
}

type fakeDirectory struct {
	members []announcement.Member
}

func (d *fakeDirectory) Members(context.Context, announcement.Audience) ([]announcement.Member, error) {
	return append([]announcement.Member(nil), d.members...), nil
}

type fakeDispatcher struct {
	requests []announcement.DispatchRequest
	ledger   map[string]map[identity.UserID]string
	enqueued int
	resumes  int
}

func newFakeDispatcher() *fakeDispatcher {
	return &fakeDispatcher{ledger: map[string]map[identity.UserID]string{}}
}

func (d *fakeDispatcher) Enqueue(_ context.Context, request announcement.DispatchRequest) (announcement.DispatchReport, error) {
	d.requests = append(d.requests, request)
	if d.ledger[request.AnnouncementID] == nil {
		d.ledger[request.AnnouncementID] = map[identity.UserID]string{}
	}
	var report announcement.DispatchReport
	for _, user := range request.Recipients {
		if _, exists := d.ledger[request.AnnouncementID][user]; exists {
			report.Existing++
			continue
		}
		d.ledger[request.AnnouncementID][user] = "pending"
		report.Enqueued++
		d.enqueued++
	}
	return report, nil
}

func (d *fakeDispatcher) Resume(_ context.Context, announcementID string) (announcement.DispatchReport, error) {
	d.resumes++
	var report announcement.DispatchReport
	for range d.ledger[announcementID] {
		report.Existing++
	}
	return report, nil
}

func (d *fakeDispatcher) Cancel(_ context.Context, announcementID string) (int, error) {
	cancelled := 0
	for user, state := range d.ledger[announcementID] {
		if state == "pending" {
			d.ledger[announcementID][user] = "cancelled"
			cancelled++
		}
	}
	return cancelled, nil
}

func (d *fakeDispatcher) Progress(_ context.Context, announcementID string) (announcement.Progress, error) {
	var progress announcement.Progress
	for _, state := range d.ledger[announcementID] {
		progress.Total++
		switch state {
		case "pending":
			progress.Pending++
		case "delivered":
			progress.Delivered++
		case "uncertain":
			progress.Uncertain++
		case "failed":
			progress.Failed++
		case "skipped":
			progress.Skipped++
		case "blocked":
			progress.Blocked++
		case "cancelled":
			progress.Cancelled++
		}
	}
	return progress, nil
}

func (d *fakeDispatcher) mark(announcementID string, user identity.UserID, state string) {
	d.ledger[announcementID][user] = state
}

func (d *fakeDispatcher) recipients(announcementID string) int {
	return len(d.ledger[announcementID])
}

type fakeAudit struct {
	entries []announcement.AuditEntry
}

func (a *fakeAudit) Append(_ context.Context, entry announcement.AuditEntry) error {
	a.entries = append(a.entries, entry)
	return nil
}

type harness struct {
	service    *announcement.Service
	repo       *fakeRepo
	directory  *fakeDirectory
	dispatcher *fakeDispatcher
	audit      *fakeAudit
	clock      *fixedClock
	location   *time.Location
}

func newHarness(t *testing.T, members ...announcement.Member) *harness {
	t.Helper()
	location := kyiv(t)
	fixed := &fixedClock{now: time.Date(2026, time.November, 17, 12, 0, 0, 0, location)}
	repo := newFakeRepo()
	directory := &fakeDirectory{members: members}
	dispatcher := newFakeDispatcher()
	audit := &fakeAudit{}
	service, err := announcement.New(announcement.Options{
		Clock:      fixed,
		Repository: repo,
		Directory:  directory,
		Dispatcher: dispatcher,
		Audit:      audit,
		Location:   location,
	})
	if err != nil {
		t.Fatalf("new service: %v", err)
	}
	return &harness{
		service: service, repo: repo, directory: directory,
		dispatcher: dispatcher, audit: audit, clock: fixed, location: location,
	}
}

func (h *harness) createAndPreview(t *testing.T, draft announcement.Draft) announcement.Announcement {
	t.Helper()
	created, err := h.service.Create(context.Background(), "admin-1", draft, announcement.CreateOptions{})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := h.service.Preview(context.Background(), "admin-1", created.ID); err != nil {
		t.Fatalf("preview: %v", err)
	}
	return created
}

func (h *harness) schedule(t *testing.T, id string, at time.Time) announcement.Announcement {
	t.Helper()
	scheduled, err := h.service.Schedule(context.Background(), "admin-1", id, at)
	if err != nil {
		t.Fatalf("schedule: %v", err)
	}
	return scheduled
}

func (h *harness) dispatch(t *testing.T, id string) announcement.DispatchResult {
	t.Helper()
	result, err := h.service.Dispatch(context.Background(), id)
	if err != nil {
		t.Fatalf("dispatch: %v", err)
	}
	return result
}
