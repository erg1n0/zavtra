package admin_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"energy-mk/internal/admin"
	"energy-mk/internal/clock"
	"energy-mk/internal/identity"
	"energy-mk/internal/schedule/model"
)

const (
	testPasswordSession = "good-session"
	testCSRF            = "csrf-token"
	testActor           = "operator"
)

var testNow = time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC)

type fakeAuth struct {
	sessions map[string]admin.Session
}

func newFakeAuth() *fakeAuth {
	return &fakeAuth{sessions: map[string]admin.Session{
		testPasswordSession: {AdminUserID: "admin-1", Username: testActor, CSRFToken: testCSRF},
	}}
}

func (f *fakeAuth) Authenticate(_ context.Context, r *http.Request) (admin.Session, error) {
	cookie, err := r.Cookie("admin_session")
	if err != nil {
		return admin.Session{}, errors.New("no session")
	}
	session, ok := f.sessions[cookie.Value]
	if !ok {
		return admin.Session{}, errors.New("unknown session")
	}
	return session, nil
}

func (f *fakeAuth) VerifyCSRF(session admin.Session, presented string) error {
	if presented == "" || presented != session.CSRFToken {
		return errors.New("invalid csrf token")
	}
	return nil
}

type fakeHealth struct {
	snapshot admin.HealthSnapshot
	err      error
}

func (f *fakeHealth) Health(context.Context) (admin.HealthSnapshot, error) {
	if f.err != nil {
		return admin.HealthSnapshot{}, f.err
	}
	return f.snapshot, nil
}

type fakeAnnouncements struct {
	mu      sync.Mutex
	items   []admin.Announcement
	nextID  int
	preview admin.AnnouncementPreview
	match   *admin.Announcement
	calls   []string
	err     error
}

func newFakeAnnouncements() *fakeAnnouncements {
	return &fakeAnnouncements{nextID: 2, items: []admin.Announcement{{
		ID:            "a1",
		Body:          "Планове відключення 14:00–16:00",
		Audience:      "region:mykolaiv",
		AudienceCount: 12,
		State:         "scheduled",
		ScheduledAt:   new(testNow.Add(time.Hour)),
		CreatedAt:     testNow.Add(-2 * time.Hour),
		UpdatedAt:     testNow.Add(-time.Hour),
		Total:         12,
		Sent:          4,
		Failed:        1,
		Uncertain:     1,
		Pending:       6,
	}}}
}

func (f *fakeAnnouncements) record(call string) {
	f.calls = append(f.calls, call)
}

func (f *fakeAnnouncements) Calls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.calls...)
}

func (f *fakeAnnouncements) List(context.Context) ([]admin.Announcement, error) {
	if f.err != nil {
		return nil, f.err
	}
	return append([]admin.Announcement(nil), f.items...), nil
}

func (f *fakeAnnouncements) Get(_ context.Context, id string) (admin.Announcement, error) {
	for _, item := range f.items {
		if item.ID == id {
			return item, nil
		}
	}
	return admin.Announcement{}, fmt.Errorf("announcement %s: %w", id, errNotFound{})
}

func (f *fakeAnnouncements) Create(_ context.Context, draft admin.AnnouncementDraft) (admin.Announcement, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("create")
	item := admin.Announcement{ID: fmt.Sprintf("a%d", f.nextID), Body: draft.Body, Audience: draft.Audience,
		Emergency: draft.Emergency, State: "draft", ScheduledAt: draft.ScheduledAt, ExpiresAt: draft.ExpiresAt,
		CreatedAt: testNow, UpdatedAt: testNow}
	f.nextID++
	f.items = append(f.items, item)
	return item, nil
}

func (f *fakeAnnouncements) Update(_ context.Context, id string, draft admin.AnnouncementDraft) (admin.Announcement, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("update")
	for index, item := range f.items {
		if item.ID == id {
			item.Body, item.Audience, item.Emergency = draft.Body, draft.Audience, draft.Emergency
			item.ScheduledAt, item.ExpiresAt = draft.ScheduledAt, draft.ExpiresAt
			item.UpdatedAt = testNow
			f.items[index] = item
			return item, nil
		}
	}
	return admin.Announcement{}, errNotFound{}
}

func (f *fakeAnnouncements) Preview(_ context.Context, id string) (admin.AnnouncementPreview, error) {
	f.record("preview")
	item, err := f.Get(context.Background(), id)
	if err != nil {
		return admin.AnnouncementPreview{}, err
	}
	return admin.AnnouncementPreview{Text: item.Body, Audience: item.Audience, Recipients: item.AudienceCount}, nil
}

func (f *fakeAnnouncements) Schedule(_ context.Context, id string, at time.Time) (admin.Announcement, error) {
	f.record("schedule")
	for index, item := range f.items {
		if item.ID == id {
			item.State = "scheduled"
			item.ScheduledAt = &at
			f.items[index] = item
			return item, nil
		}
	}
	return admin.Announcement{}, errNotFound{}
}

func (f *fakeAnnouncements) Cancel(_ context.Context, id string) (admin.Announcement, error) {
	f.record("cancel")
	for index, item := range f.items {
		if item.ID == id {
			item.State = "cancelled"
			f.items[index] = item
			return item, nil
		}
	}
	return admin.Announcement{}, errNotFound{}
}

func (f *fakeAnnouncements) Duplicate(_ context.Context, id string) (admin.Announcement, error) {
	f.record("duplicate")
	item, err := f.Get(context.Background(), id)
	if err != nil {
		return admin.Announcement{}, err
	}
	item.ID = fmt.Sprintf("a%d", f.nextID)
	f.nextID++
	item.State = "draft"
	item.CreatedAt = testNow
	item.UpdatedAt = testNow
	f.items = append(f.items, item)
	return item, nil
}

type errNotFound struct{}

func (errNotFound) Error() string { return "not found" }
func (errNotFound) Is(target error) bool {
	return target != nil && target.Error() == "not found"
}

func (f *fakeAnnouncements) FindActiveMatch(context.Context, admin.AnnouncementDraft) (admin.Announcement, bool, error) {
	if f.match != nil {
		return *f.match, true, nil
	}
	return admin.Announcement{}, false, nil
}

type fakeSupport struct {
	view       admin.SupportView
	matches    []admin.SupportMatch
	photo      admin.Photo
	photoCalls int
	audits     []string
	searches   []string
	auditErr   error
	lookupErr  error
	photoErr   error
	persisted  bool
}

func (f *fakeSupport) Search(_ context.Context, actor, query string) ([]admin.SupportMatch, error) {
	f.searches = append(f.searches, actor+":"+query)
	if f.lookupErr != nil {
		return nil, f.lookupErr
	}
	var found []admin.SupportMatch
	for _, match := range f.matches {
		if strings.Contains(fmt.Sprint(match.UserID), query) || strings.Contains(match.Username, query) {
			found = append(found, match)
		}
	}
	return found, nil
}

func (f *fakeSupport) View(_ context.Context, userID identity.UserID) (admin.SupportView, error) {
	if f.lookupErr != nil {
		return admin.SupportView{}, f.lookupErr
	}
	if f.view.User.ID != userID {
		return admin.SupportView{}, errNotFound{}
	}
	return f.view, nil
}

func (f *fakeSupport) Photo(_ context.Context, _ string) (admin.Photo, error) {
	f.photoCalls++
	if f.photoErr != nil {
		return admin.Photo{}, f.photoErr
	}
	return f.photo, nil
}

func (f *fakeSupport) AuditAccess(_ context.Context, actor string, userID identity.UserID) error {
	if f.auditErr != nil {
		return f.auditErr
	}
	f.audits = append(f.audits, fmt.Sprintf("%s:%d", actor, userID))
	return nil
}

type fakeDeletions struct {
	requests   []admin.DeletionRequest
	completed  []identity.UserID
	pendingBy  []string
	completion admin.DeletionCompletion
	err        error
}

func (f *fakeDeletions) Pending(_ context.Context, actor string) ([]admin.DeletionRequest, error) {
	f.pendingBy = append(f.pendingBy, actor)
	if f.err != nil {
		return nil, f.err
	}
	return append([]admin.DeletionRequest(nil), f.requests...), nil
}

func (f *fakeDeletions) Complete(_ context.Context, actor string, userID identity.UserID) (admin.DeletionCompletion, error) {
	if f.err != nil {
		return admin.DeletionCompletion{}, f.err
	}
	f.completed = append(f.completed, userID)
	report := f.completion
	report.UserID = userID
	return report, nil
}

type fakeRetention struct {
	settings admin.RetentionSettings
	saved    []admin.RetentionSettings
	err      error
}

func (f *fakeRetention) Settings(context.Context) (admin.RetentionSettings, error) {
	if f.err != nil {
		return admin.RetentionSettings{}, f.err
	}
	return f.settings, nil
}

func (f *fakeRetention) SaveSettings(_ context.Context, _ string, settings admin.RetentionSettings) error {
	if f.err != nil {
		return f.err
	}
	f.settings = settings
	f.saved = append(f.saved, settings)
	return nil
}

type fakeAnalytics struct {
	report admin.AnalyticsReport
	err    error
}

func (f *fakeAnalytics) Analytics(context.Context) (admin.AnalyticsReport, error) {
	if f.err != nil {
		return admin.AnalyticsReport{}, f.err
	}
	return f.report, nil
}

type fakeAudit struct {
	entries []admin.AuditEntry
	filters []admin.AuditFilter
	err     error
}

func (f *fakeAudit) Query(_ context.Context, filter admin.AuditFilter) ([]admin.AuditEntry, error) {
	f.filters = append(f.filters, filter)
	if f.err != nil {
		return nil, f.err
	}
	entries := append([]admin.AuditEntry(nil), f.entries...)
	sort.SliceStable(entries, func(i, j int) bool { return entries[i].CreatedAt.After(entries[j].CreatedAt) })
	return entries, nil
}

type testEnv struct {
	server        *admin.Server
	auth          *fakeAuth
	health        *fakeHealth
	announcements *fakeAnnouncements
	support       *fakeSupport
	deletions     *fakeDeletions
	retention     *fakeRetention
	analytics     *fakeAnalytics
	audit         *fakeAudit
	refresh       *fakeRefresh
	refreshAudit  *fakeRefreshAudit
}

func newTestEnv(t interface {
	Helper()
	Fatalf(string, ...any)
}) *testEnv {
	t.Helper()
	return newTestEnvWithLogger(t, nil)
}

func newTestEnvWithLogger(t interface {
	Helper()
	Fatalf(string, ...any)
}, logger *slog.Logger) *testEnv {
	t.Helper()
	env := &testEnv{
		auth:          newFakeAuth(),
		health:        &fakeHealth{snapshot: sampleHealth()},
		announcements: newFakeAnnouncements(),
		support: &fakeSupport{
			matches: []admin.SupportMatch{{UserID: 1, Username: "olena", DisplayName: "Олена"}},
			view:    admin.SupportView{User: sampleSupportUser(), Profiles: sampleSupportProfiles()},
			photo:   admin.Photo{Data: []byte{0xff, 0xd8, 0xff, 0x00}, ContentType: "image/jpeg"},
		},
		deletions: &fakeDeletions{
			requests:   []admin.DeletionRequest{{ID: "d1", UserID: 7, RequestedAt: testNow.Add(-time.Hour), State: "pending"}},
			completion: admin.DeletionCompletion{ConfirmationSent: true},
		},
		retention: &fakeRetention{settings: admin.RetentionSettings{DeliveryDays: 180, AggregateDays: 730, MinGroup: 5}},
		analytics: &fakeAnalytics{report: admin.AnalyticsReport{
			ActiveProfiles: 12, AlertUsers: 7, AlertsSent: 40, DeliveryUsers: 12, Deliveries: 100, Delivered: 96, SourceFailures: 2,
			Regions:  []admin.RegionStat{{Region: "mykolaiv", Profiles: 8}, {Region: "dnipro", Profiles: 4}},
			MinGroup: 5,
		}},
		audit: &fakeAudit{entries: []admin.AuditEntry{
			{ID: "e1", Actor: "operator", Action: "announcement.create", Outcome: "created", CreatedAt: testNow.Add(-time.Hour)},
			{ID: "e2", Actor: "operator", Action: "user.support.view", Outcome: "allowed", SubjectRef: "opaque-ref", CreatedAt: testNow},
		}},
		refresh:      newFakeRefresh(),
		refreshAudit: &fakeRefreshAudit{},
	}
	server, err := admin.New(admin.Options{
		Auth:          env.auth,
		Health:        env.health,
		Announcements: env.announcements,
		Support:       env.support,
		Deletions:     env.deletions,
		Retention:     env.retention,
		Analytics:     env.analytics,
		Audit:         env.audit,
		Refresh:       env.refresh,
		RefreshAudit:  env.refreshAudit,
		Clock:         clock.NewFakeClock(testNow),
		Logger:        logger,
	})
	if err != nil {
		t.Fatalf("new admin server: %v", err)
	}
	env.server = server
	return env
}

func sampleHealth() admin.HealthSnapshot {
	snapshot := admin.HealthSnapshot{
		Regions: []admin.RegionCoverage{
			{ID: "mykolaiv", Name: "Миколаївська область", Enabled: true, Operators: []admin.OperatorCoverage{{
				ID: "mykolaivoblenergo", Name: "Миколаївобленерго", Queues: []string{"1.1", "1.2"},
			}}},
			{ID: "dnipro", Name: "Дніпропетровська область", Enabled: true, Operators: []admin.OperatorCoverage{
				{ID: "dnem", Name: "ДнЕМ (ДТЕК)", Queues: []string{"1.1"}},
				{ID: "tsek", Name: "ЦЕК", Queues: []string{"1.1"}},
			}},
			{ID: "lviv", Name: "Львівська область"},
		},
		ActiveByRegion: map[model.RegionID]model.SourceID{
			"mykolaiv": "ranok",
			"dnipro":   "ranok",
		},
		Sources: []model.SourceHealth{
			{Source: "ranok", Region: "mykolaiv", LastSuccessAt: testNow.Add(-2 * time.Minute), PayloadVersion: "v1",
				Declared: true, Enabled: true},
			{Source: "ranok", Region: "dnipro", LastSuccessAt: testNow.Add(-30 * time.Minute), PayloadVersion: "v1",
				Declared: true, Enabled: true, Stale: true, ConsecutiveFailures: 3, ErrorClass: "timeout",
				MappingGaps: []string{"ДнЕМ (ДТЕК)/7.9"}},
			{Source: "ranok", Region: "lviv", Declared: true, Enabled: false, Stale: true, ConsecutiveFailures: 2, ErrorClass: "timeout"},
		},
	}
	return snapshot
}

func sampleSupportUser() admin.SupportUser {
	return admin.SupportUser{
		ID: 1, ChatID: 1001, Username: "olena", DisplayName: "Олена", LanguageCode: "uk",
		HasPhoto: true, PhotoFileRef: "photo-ref-1", CreatedAt: testNow.Add(-48 * time.Hour), UpdatedAt: testNow,
	}
}

func sampleSupportProfiles() []admin.SupportProfile {
	return []admin.SupportProfile{
		{
			Name: "home", Region: "mykolaiv", Operator: "mykolaivoblenergo", Queue: "1.1",
			Localities: []string{"Миколаїв"}, LeadMinutes: 15, Alerts: []string{"початок", "зміна"},
			QuietHours: "23:00–07:00", CreatedAt: testNow.Add(-40 * time.Hour), UpdatedAt: testNow,
		},
		{
			Name: "work", Region: "dnipro", Operator: "dnem", Queue: "1.1", Silenced: true,
			LeadMinutes: 30, Alerts: []string{"початок"}, CreatedAt: testNow.Add(-20 * time.Hour), UpdatedAt: testNow,
		},
	}
}

func newRequest(t interface {
	Helper()
	Fatalf(string, ...any)
}, method, path string, body *strings.Reader) *http.Request {
	t.Helper()
	var request *http.Request
	if body == nil {
		request = httptest.NewRequest(method, path, nil)
	} else {
		request = httptest.NewRequest(method, path, body)
		request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	}
	return request
}

func serve(env *testEnv, request *http.Request) *httptest.ResponseRecorder {
	recorder := httptest.NewRecorder()
	env.server.ServeHTTP(recorder, request)
	return recorder
}

func (e *testEnv) get(t interface {
	Helper()
	Fatalf(string, ...any)
}, path string) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequest(http.MethodGet, path, nil)
	request.AddCookie(&http.Cookie{Name: "admin_session", Value: testPasswordSession})
	recorder := httptest.NewRecorder()
	e.server.ServeHTTP(recorder, request)
	return recorder
}

func (e *testEnv) post(t interface {
	Helper()
	Fatalf(string, ...any)
}, path string, form url.Values, withCSRF bool) *httptest.ResponseRecorder {
	t.Helper()
	if withCSRF {
		form.Set("csrf_token", testCSRF)
	}
	request := httptest.NewRequest(http.MethodPost, path, strings.NewReader(form.Encode()))
	request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	request.AddCookie(&http.Cookie{Name: "admin_session", Value: testPasswordSession})
	recorder := httptest.NewRecorder()
	e.server.ServeHTTP(recorder, request)
	return recorder
}

func requireStatus(t interface {
	Helper()
	Fatalf(string, ...any)
}, recorder *httptest.ResponseRecorder, want int) {
	t.Helper()
	if recorder.Code != want {
		t.Fatalf("status = %d, want %d; body:\n%s", recorder.Code, want, recorder.Body.String())
	}
}

func requireContains(t interface {
	Helper()
	Fatalf(string, ...any)
}, body, want string) {
	t.Helper()
	if !strings.Contains(body, want) {
		t.Fatalf("body does not contain %q:\n%s", want, body)
	}
}

func requireAbsent(t interface {
	Helper()
	Fatalf(string, ...any)
}, body, forbidden string) {
	t.Helper()
	if strings.Contains(body, forbidden) {
		t.Fatalf("body unexpectedly contains %q:\n%s", forbidden, body)
	}
}
