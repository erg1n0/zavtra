package app

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/admin"
	"energy-mk/internal/auth"
	"energy-mk/internal/clock"
	"energy-mk/internal/config"
	"energy-mk/internal/identity"
	"energy-mk/internal/store"
)

type consoleFixture struct {
	t       *testing.T
	handler http.Handler
	db      *sql.DB
	auth    *auth.Service
	clock   *clock.FakeClock
	secret  string
	logs    *bytes.Buffer
	cookie  *http.Cookie
	csrf    string
}

func newConsoleFixture(t *testing.T) *consoleFixture {
	return newConsoleFixtureWithRefresh(t, nil)
}

func newConsoleFixtureWithRefresh(t *testing.T, refresh admin.RefreshService) *consoleFixture {
	t.Helper()
	cfg := config.Config{
		DBPath:             filepath.Join(t.TempDir(), "console.db"),
		TelegramBotToken:   "123:test-token",
		SessionKey:         "test-session-key-with-sufficient-entropy",
		TOTPEncryptionKey:  "test-totp-encryption-key-32-bytes",
		AdminTransport:     config.AdminTransportLoopback,
		DeliveryRetention:  180 * 24 * time.Hour,
		AggregateRetention: 730 * 24 * time.Hour,
		MinAggregateGroup:  5,
	}
	db, err := store.Open(context.Background(), cfg.DBPath)
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	now := clock.NewFakeClock(time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC))
	service, err := auth.New(auth.Config{
		DB:                db,
		Clock:             now,
		SessionKey:        []byte(cfg.SessionKey),
		TOTPEncryptionKey: []byte(cfg.TOTPEncryptionKey),
	})
	if err != nil {
		t.Fatalf("build auth service: %v", err)
	}
	enrollment, err := service.Provision(context.Background(), "operator", []byte("a-strong-password-123"))
	if err != nil {
		t.Fatalf("provision administrator: %v", err)
	}

	var logs bytes.Buffer
	deps := ConsoleDeps{
		Config: cfg,
		DB:     db,
		Clock:  now,
		Logger: slog.New(slog.NewJSONHandler(&logs, nil)),
	}
	if refresh != nil {
		deps.Refresh = refresh
		deps.RefreshAudit = &consoleRefreshAudit{db: db}
	}
	handler, err := NewConsole(context.Background(), deps)
	if err != nil {
		t.Fatalf("build console: %v", err)
	}
	return &consoleFixture{t: t, handler: handler, db: db, auth: service, clock: now, secret: enrollment.TOTPSecret, logs: &logs}
}

func (f *consoleFixture) do(method, target string, form url.Values, remote string) *httptest.ResponseRecorder {
	f.t.Helper()
	var body *strings.Reader
	if form != nil {
		body = strings.NewReader(form.Encode())
	} else {
		body = strings.NewReader("")
	}
	request := httptest.NewRequest(method, target, body)
	request.RemoteAddr = remote
	if form != nil {
		request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	}
	if f.cookie != nil {
		request.AddCookie(f.cookie)
	}
	if f.csrf != "" && method != http.MethodGet {
		request.Header.Set("X-CSRF-Token", f.csrf)
	}
	recorder := httptest.NewRecorder()
	f.handler.ServeHTTP(recorder, request)
	return recorder
}

func (f *consoleFixture) login() {
	f.t.Helper()
	code, err := auth.TOTPCodeAt(f.secret, f.clock.Now())
	if err != nil {
		f.t.Fatalf("generate totp code: %v", err)
	}
	recorder := f.do(http.MethodPost, "/admin/login", url.Values{
		"username": {"operator"},
		"password": {"a-strong-password-123"},
		"totp":     {code},
	}, "127.0.0.1:40000")
	if recorder.Code != http.StatusOK && recorder.Code != http.StatusSeeOther {
		f.t.Fatalf("login status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	for _, cookie := range recorder.Result().Cookies() {
		if cookie.Name == auth.SessionCookieName {
			f.cookie = cookie
		}
	}
	if f.cookie == nil {
		f.t.Fatalf("login did not set a session cookie")
	}
	session, err := f.auth.ValidateSession(context.Background(), f.cookie.Value)
	if err != nil {
		f.t.Fatalf("validate issued session: %v", err)
	}
	f.csrf = session.CSRFToken
}

func TestConsoleUnauthenticatedRedirects(t *testing.T) {
	fixture := newConsoleFixture(t)
	recorder := fixture.do(http.MethodGet, "/admin/", nil, "127.0.0.1:40000")
	if recorder.Code != http.StatusSeeOther {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusSeeOther)
	}
	if location := recorder.Header().Get("Location"); location != "/admin/login" {
		t.Fatalf("location = %q", location)
	}
	if strings.Contains(recorder.Body.String(), "Панель") {
		t.Fatal("unauthenticated response disclosed the dashboard")
	}
}

func TestConsoleRejectsRemotePlaintext(t *testing.T) {
	fixture := newConsoleFixture(t)
	recorder := fixture.do(http.MethodGet, "/admin/login", nil, "203.0.113.9:5555")
	if recorder.Code != http.StatusMisdirectedRequest {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusMisdirectedRequest)
	}
}

// loginAttempt is the externally visible result of one login submission.
type loginAttempt struct {
	status  int
	body    string
	session bool
}

func (f *consoleFixture) submitLogin(username, password, totp, recovery string) loginAttempt {
	f.t.Helper()
	recorder := f.do(http.MethodPost, "/admin/login", url.Values{
		"username": {username},
		"password": {password},
		"totp":     {totp},
		"recovery": {recovery},
	}, "127.0.0.1:40000")
	attempt := loginAttempt{status: recorder.Code, body: recorder.Body.String()}
	for _, cookie := range recorder.Result().Cookies() {
		if cookie.Name == auth.SessionCookieName {
			attempt.session = true
		}
	}
	return attempt
}

func TestConsoleLoginRejectionsAreUniform(t *testing.T) {
	const (
		password  = "a-strong-password-123"
		wrongPass = "wrong-password-value"
		badHash   = "not-a-phc-hash"
		recovery  = "11111111-2222-3333-4444-555555555555"
	)
	codeFor := func(f *consoleFixture) string {
		code, err := auth.TOTPCodeAt(f.secret, f.clock.Now())
		if err != nil {
			t.Fatalf("generate totp code: %v", err)
		}
		return code
	}

	// Baseline: an unknown account. Every other rejection must match it.
	unknown := newConsoleFixture(t)
	unknownCode := codeFor(unknown)
	baseline := unknown.submitLogin("nobody", wrongPass, unknownCode, "")
	if baseline.status != http.StatusUnauthorized {
		t.Fatalf("unknown account status = %d, want %d", baseline.status, http.StatusUnauthorized)
	}
	if !strings.Contains(baseline.body, "Невірні облікові дані.") {
		t.Fatalf("unknown account body = %q, want the generic rejection", baseline.body)
	}
	if baseline.session {
		t.Fatal("unknown account received a session cookie")
	}
	same := func(name string, got loginAttempt) {
		t.Helper()
		if got.status != baseline.status || got.body != baseline.body {
			t.Fatalf("%s response differs from an unknown account: %d %q vs %d %q",
				name, got.status, got.body, baseline.status, baseline.body)
		}
		if got.session {
			t.Fatalf("%s received a session cookie", name)
		}
	}

	// The unknown account crosses its lockout threshold without any visible
	// change: the threshold attempt and every later one stay generic.
	for attempt := 2; attempt <= auth.DefaultLockoutThreshold+1; attempt++ {
		got := unknown.submitLogin("nobody", wrongPass, unknownCode, "")
		if got.status != baseline.status || got.body != baseline.body || got.session {
			t.Fatalf("unknown attempt %d = %+v, baseline %+v", attempt, got, baseline)
		}
	}

	wrong := newConsoleFixture(t)
	same("wrong password", wrong.submitLogin("operator", wrongPass, codeFor(wrong), ""))

	malformed := newConsoleFixture(t)
	malformedCode := codeFor(malformed)
	if _, err := malformed.db.Exec(`UPDATE admin_users SET password_hash = ?`, badHash); err != nil {
		t.Fatalf("corrupt password hash: %v", err)
	}
	same("malformed stored hash", malformed.submitLogin("operator", password, malformedCode, recovery))

	logs := malformed.logs.String()
	if !strings.Contains(logs, authInternalErrorEvent) {
		t.Fatalf("internal failure diagnostic missing from logs: %q", logs)
	}
	for _, leaked := range []string{
		"operator", password, badHash, malformedCode, recovery,
		"verify password", "password hash",
	} {
		if strings.Contains(logs, leaked) {
			t.Fatalf("internal failure diagnostic leaked %q: %q", leaked, logs)
		}
	}

	// A known account reaches lockout at the threshold and then keeps
	// rendering the same generic rejection.
	locked := newConsoleFixture(t)
	lockedCode := codeFor(locked)
	var transition loginAttempt
	for attempt := 1; attempt <= auth.DefaultLockoutThreshold; attempt++ {
		transition = locked.submitLogin("operator", wrongPass, lockedCode, "")
	}
	same("threshold transition", transition)
	same("locked account", locked.submitLogin("operator", password, lockedCode, ""))
}

func TestConsoleLoginAndPages(t *testing.T) {
	fixture := newConsoleFixture(t)
	fixture.login()

	for _, path := range []string{
		"/admin/", "/admin/sources", "/admin/announcements", "/admin/announcements/new",
		"/admin/support", "/admin/deletions", "/admin/retention", "/admin/analytics", "/admin/audit",
	} {
		recorder := fixture.do(http.MethodGet, path, nil, "127.0.0.1:40000")
		if recorder.Code != http.StatusOK {
			t.Errorf("GET %s status = %d, body = %s", path, recorder.Code, recorder.Body.String())
		}
	}
	if recorder := fixture.do(http.MethodGet, "/", nil, "127.0.0.1:40000"); recorder.Code != http.StatusSeeOther ||
		recorder.Header().Get("Location") != "/admin/" {
		t.Fatalf("root redirect = %d %q", recorder.Code, recorder.Header().Get("Location"))
	}
}

func TestConsoleSourcesHealthShowsActiveOperatorsAndSuspension(t *testing.T) {
	fixture := newConsoleFixture(t)
	statements := []string{
		`INSERT INTO regions(id,name) VALUES ('mykolaiv','Миколаївська область'),('dnipro','Дніпропетровська область')`,
		`INSERT INTO source_activation(id,source_id,activated_at,epoch) VALUES (1,'miyinvertor','2026-11-23T00:00:00Z',1)`,
		`INSERT INTO source_health(source_id,region_id,operator_id,last_success_at,consecutive_failures,error_class,
 payload_version,declared,enabled,mapping_gaps,stale,incompatible,incompatible_count,unavailable_reason) VALUES
 ('miyinvertor','dnipro','dnem','2026-11-17T11:59:00Z',0,'','v2',1,1,'[]',0,0,0,''),
 ('miyinvertor','dnipro','tsek','2026-11-17T11:00:00Z',2,'timeout','v2',1,1,'["tsek/7.9"]',1,1,3,''),
 ('miyinvertor','mykolaiv','mykolaivoblenergo','2026-11-17T11:59:00Z',0,'','v2',1,1,'[]',1,0,0,'suspended'),
 ('ranok','mykolaiv','mykolaivoblenergo','2026-11-17T09:00:00Z',5,'timeout','v1',1,1,'[]',1,0,0,'')`,
	}
	for _, statement := range statements {
		if _, err := fixture.db.Exec(statement); err != nil {
			t.Fatalf("seed console health: %v", err)
		}
	}
	fixture.login()
	recorder := fixture.do(http.MethodGet, "/admin/sources", nil, "127.0.0.1:40000")
	if recorder.Code != http.StatusOK {
		t.Fatalf("sources status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	body := recorder.Body.String()
	for _, want := range []string{"Активне джерело визначається окремо для кожного регіону", "ДнЕМ (ДТЕК)", "ЦЕК", "призупинено", "історія", "suspended", "tsek/7.9"} {
		if !strings.Contains(body, want) {
			t.Errorf("sources page missing %q", want)
		}
	}
	if strings.Contains(body, "Активне джерело: <strong>") {
		t.Error("sources page still renders a single global active source")
	}
	if !strings.Contains(body, ">3<") {
		t.Errorf("sources page missing incompatible count 3")
	}
}

func TestConsoleHealthRoundTripsRoleAndCatalogueEvidence(t *testing.T) {
	fixture := newConsoleFixture(t)
	statements := []string{
		`INSERT INTO regions(id,name) VALUES ('mykolaiv','Миколаївська область')`,
		`INSERT INTO source_activation(id,source_id,activated_at,epoch) VALUES (1,'official','2026-11-23T00:00:00Z',1)`,
		`INSERT INTO source_health(source_id,region_id,operator_id,last_success_at,consecutive_failures,error_class,
 payload_version,declared,enabled,mapping_gaps,stale,incompatible,incompatible_count,unavailable_reason,
 source_role,fallback_reason,emergency_state,gav_state,sgav_state,
 gav_fetched_at,gav_first_observed_at,sgav_fetched_at,sgav_first_observed_at) VALUES
 ('official','mykolaiv','mykolaivoblenergo','2026-11-17T11:58:00Z',1,'timeout','v2',1,1,'["q/7.9"]',1,1,2,'unclassified_emergency',
  'fallback','primary official unusable: source_unavailable','unknown','unknown','clear',
  '2026-11-17T11:40:00Z','2026-11-17T10:00:00Z','2026-11-17T11:45:00Z','2026-11-17T10:30:00Z')`,
	}
	for _, statement := range statements {
		if _, err := fixture.db.Exec(statement); err != nil {
			t.Fatalf("seed console health: %v", err)
		}
	}
	ctx := context.Background()
	snapshot, err := (&consoleHealth{db: fixture.db}).Health(ctx)
	if err != nil {
		t.Fatalf("read console health: %v", err)
	}
	if got := snapshot.ActiveByRegion["mykolaiv"]; got != "official" {
		t.Errorf("active source for mykolaiv = %q, want official", got)
	}
	if len(snapshot.Sources) != 1 {
		t.Fatalf("health rows = %d, want 1", len(snapshot.Sources))
	}
	health := snapshot.Sources[0]
	if health.Role != "fallback" {
		t.Errorf("role = %q, want fallback", health.Role)
	}
	if health.FallbackReason != "primary official unusable: source_unavailable" {
		t.Errorf("fallback reason = %q", health.FallbackReason)
	}
	if health.EmergencyState != "unknown" || health.GAVState != "unknown" || health.SGAVState != "clear" {
		t.Errorf("catalogue states = %q/%q/%q, want unknown/unknown/clear",
			health.EmergencyState, health.GAVState, health.SGAVState)
	}
	if !health.GAVFetchedAt.Equal(time.Date(2026, 11, 17, 11, 40, 0, 0, time.UTC)) ||
		!health.GAVFirstObservedAt.Equal(time.Date(2026, 11, 17, 10, 0, 0, 0, time.UTC)) ||
		!health.SGAVFetchedAt.Equal(time.Date(2026, 11, 17, 11, 45, 0, 0, time.UTC)) ||
		!health.SGAVFirstObservedAt.Equal(time.Date(2026, 11, 17, 10, 30, 0, 0, time.UTC)) {
		t.Errorf("catalogue times = %v/%v/%v/%v", health.GAVFetchedAt, health.GAVFirstObservedAt,
			health.SGAVFetchedAt, health.SGAVFirstObservedAt)
	}

	fixture.login()
	recorder := fixture.do(http.MethodGet, "/admin/sources", nil, "127.0.0.1:40000")
	if recorder.Code != http.StatusOK {
		t.Fatalf("sources status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	body := recorder.Body.String()
	for _, want := range []string{"fallback", "primary official unusable: source_unavailable",
		"unclassified_emergency", "unknown", "clear", "q/7.9"} {
		if !strings.Contains(body, want) {
			t.Errorf("sources page missing %q", want)
		}
	}
}

func TestConsoleHealthResolvesRegionalActivations(t *testing.T) {
	fixture := newConsoleFixture(t)
	statements := []string{
		`INSERT INTO regions(id,name) VALUES ('mykolaiv','Миколаївська область'),('dnipro','Дніпропетровська область')`,
		`INSERT INTO source_activation(id,region_id,source_id,activated_at,epoch) VALUES
(1,'','miyinvertor','2026-11-23T00:00:00Z',1),
(2,'mykolaiv','official','2026-11-23T01:00:00Z',2),
(3,'dnipro','miyinvertor','2026-11-23T02:00:00Z',2)`,
		`INSERT INTO source_health(source_id,region_id,operator_id,last_success_at,consecutive_failures,error_class,
payload_version,declared,enabled,mapping_gaps,stale,incompatible,incompatible_count,unavailable_reason) VALUES
('official','mykolaiv','mykolaivoblenergo','2026-11-17T11:59:00Z',0,'','v2',1,1,'[]',0,0,0,''),
('miyinvertor','dnipro','dnem','2026-11-17T11:59:00Z',0,'','v2',1,1,'[]',0,0,0,'')`,
	}
	for _, statement := range statements {
		if _, err := fixture.db.Exec(statement); err != nil {
			t.Fatalf("seed console health: %v", err)
		}
	}
	snapshot, err := (&consoleHealth{db: fixture.db}).Health(context.Background())
	if err != nil {
		t.Fatalf("read console health: %v", err)
	}
	if got := snapshot.ActiveByRegion["mykolaiv"]; got != "official" {
		t.Errorf("active source for mykolaiv = %q, want official", got)
	}
	if got := snapshot.ActiveByRegion["dnipro"]; got != "miyinvertor" {
		t.Errorf("active source for dnipro = %q, want miyinvertor", got)
	}
	if got := snapshot.ActiveByRegion["lviv"]; got != "miyinvertor" {
		t.Errorf("legacy fallback for lviv = %q, want miyinvertor", got)
	}
}

func TestConsoleHealthWithoutActivationRowsLeavesSelectionUnknown(t *testing.T) {
	fixture := newConsoleFixture(t)
	if _, err := fixture.db.Exec(`INSERT INTO regions(id,name) VALUES ('mykolaiv','Миколаївська область')`); err != nil {
		t.Fatalf("seed region: %v", err)
	}
	snapshot, err := (&consoleHealth{db: fixture.db}).Health(context.Background())
	if err != nil {
		t.Fatalf("read console health without activation rows: %v", err)
	}
	if _, ok := snapshot.ActiveByRegion["mykolaiv"]; ok {
		t.Errorf("active source for mykolaiv = %q, want absent key", snapshot.ActiveByRegion["mykolaiv"])
	}
	if len(snapshot.ActiveByRegion) != 0 {
		t.Errorf("active selections = %v, want no entries", snapshot.ActiveByRegion)
	}
}

func TestConsoleHealthReadFailureReturnsZeroSnapshot(t *testing.T) {
	fixture := newConsoleFixture(t)
	if err := fixture.db.Close(); err != nil {
		t.Fatalf("close database: %v", err)
	}
	snapshot, err := (&consoleHealth{db: fixture.db}).Health(context.Background())
	if err == nil {
		t.Fatal("Health on a closed database returned no error")
	}
	if snapshot.ActiveByRegion != nil || len(snapshot.Sources) != 0 || len(snapshot.Regions) != 0 {
		t.Errorf("Health returned a partial snapshot: %+v", snapshot)
	}
}

type failingRegionActivationQuerier struct{ err error }

func (q failingRegionActivationQuerier) QueryContext(context.Context, string, ...any) (*sql.Rows, error) {
	return nil, q.err
}

func TestLoadRegionActivationQueryErrorPreservesCause(t *testing.T) {
	sentinel := errors.New("sentinel activation read failure")
	_, err := loadRegionActivation(context.Background(), failingRegionActivationQuerier{err: sentinel})
	if !errors.Is(err, sentinel) {
		t.Fatalf("loadRegionActivation error = %v, want errors.Is match for the internal cause", err)
	}
}

func TestConsoleRejectsMissingCSRF(t *testing.T) {
	fixture := newConsoleFixture(t)
	fixture.login()

	withoutToken := fixture.do(http.MethodPost, "/admin/retention", url.Values{
		"delivery_days": {"90"}, "aggregate_days": {"400"}, "min_group": {"5"},
	}, "127.0.0.1:40000")
	// do() attaches the known token, so issue the request manually.
	request := httptest.NewRequest(http.MethodPost, "/admin/retention",
		strings.NewReader("delivery_days=90&aggregate_days=400&min_group=5"))
	request.RemoteAddr = "127.0.0.1:40000"
	request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	request.AddCookie(fixture.cookie)
	recorder := httptest.NewRecorder()
	fixture.handler.ServeHTTP(recorder, request)
	if recorder.Code != http.StatusForbidden {
		t.Fatalf("missing csrf status = %d, want %d", recorder.Code, http.StatusForbidden)
	}
	_ = withoutToken
}

func TestConsoleAnnouncementLifecycleReachable(t *testing.T) {
	fixture := newConsoleFixture(t)
	fixture.login()

	recorder := fixture.do(http.MethodPost, "/admin/announcements", url.Values{
		"body": {"Тестове оголошення"}, "audience": {"all"},
	}, "127.0.0.1:40000")
	if recorder.Code != http.StatusSeeOther {
		t.Fatalf("create status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	location := recorder.Header().Get("Location")
	if !strings.HasPrefix(location, "/admin/announcements/") {
		t.Fatalf("location = %q", location)
	}
	if recorder := fixture.do(http.MethodGet, location, nil, "127.0.0.1:40000"); recorder.Code != http.StatusOK {
		t.Fatalf("detail status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	if recorder := fixture.do(http.MethodPost, location+"/preview", url.Values{}, "127.0.0.1:40000"); recorder.Code != http.StatusOK {
		t.Fatalf("preview status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	at := fixture.clock.Now().Add(2 * time.Hour).In(time.FixedZone("EET", 2*60*60)).Format("2006-01-02T15:04")
	if recorder := fixture.do(http.MethodPost, location+"/schedule", url.Values{
		"scheduled_at": {at}, "confirm": {"yes"},
	}, "127.0.0.1:40000"); recorder.Code != http.StatusSeeOther && recorder.Code != http.StatusOK {
		t.Fatalf("schedule status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
}

func TestConsoleSupportAuditHasNoUserIdentifiers(t *testing.T) {
	fixture := newConsoleFixture(t)
	fixture.login()

	ctx := context.Background()
	now := formatTime(fixture.clock.Now())
	_, err := fixture.db.ExecContext(ctx, `
INSERT INTO users(id,chat_id,username,display_name,language_code,created_at,updated_at)
VALUES (?,?,?,?,?,?,?)`, 4242, 777000, "private-person", "Олена Тестова", "uk", now, now)
	if err != nil {
		t.Fatalf("insert user: %v", err)
	}
	recorder := fixture.do(http.MethodGet, "/admin/support/4242", nil, "127.0.0.1:40000")
	if recorder.Code != http.StatusOK {
		t.Fatalf("support view status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	if !strings.Contains(recorder.Body.String(), "Олена Тестова") {
		t.Fatal("support view did not render the user")
	}

	rows, err := fixture.db.QueryContext(ctx, `SELECT actor, action, outcome, COALESCE(subject_ref,'') FROM audit_log`)
	if err != nil {
		t.Fatalf("read audit log: %v", err)
	}
	defer rows.Close()
	found := false
	for rows.Next() {
		var actor, action, outcome, subject string
		if err := rows.Scan(&actor, &action, &outcome, &subject); err != nil {
			t.Fatalf("scan audit: %v", err)
		}
		if action == "user.support.view" {
			found = true
		}
		for _, value := range []string{actor, action, outcome, subject} {
			for _, forbidden := range []string{"private-person", "Олена Тестова", "777000", "4242"} {
				if strings.Contains(value, forbidden) {
					t.Fatalf("audit entry %q contains user identifier %q", value, forbidden)
				}
			}
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate audit: %v", err)
	}
	if !found {
		t.Fatal("support view did not record an audit entry")
	}
	_ = identity.UserID(0)
}

func TestConsoleSupportViewEnumeratesEveryNamedProfile(t *testing.T) {
	fixture := newConsoleFixture(t)
	fixture.login()

	ctx := context.Background()
	now := formatTime(fixture.clock.Now())
	for _, statement := range []string{
		`INSERT INTO regions(id,name) VALUES ('mykolaiv','Миколаївська область'),('dnipro','Дніпропетровська область')`,
		`INSERT INTO operators(id,region_id,name) VALUES ('mykolaivoblenergo','mykolaiv','Миколаївобленерго'),('dnem','dnipro','ДнЕМ')`,
		`INSERT INTO queues(region_id,operator_id,queue_key,name) VALUES ('mykolaiv','mykolaivoblenergo','1.1','1.1'),('dnipro','dnem','2.2','2.2')`,
	} {
		if _, err := fixture.db.Exec(statement); err != nil {
			t.Fatalf("seed catalog: %v", err)
		}
	}
	for id, name := range map[int64]string{5151: "Особа Профілі", 5152: "Інша Особа"} {
		if _, err := fixture.db.ExecContext(ctx, `
INSERT INTO users(id,chat_id,username,display_name,language_code,created_at,updated_at)
VALUES (?,?,?,?,?,?,?)`, id, 777000+id, "", name, "uk", now, now); err != nil {
			t.Fatalf("insert user: %v", err)
		}
	}
	// Work is inserted before Home to prove rendering follows the fixed slot
	// order, not insertion or storage order.
	for _, statement := range []struct {
		id, profile, region, operator, queue string
		silenced                             int
		paused                               sql.NullString
	}{
		{"p-work", "work", "dnipro", "dnem", "2.2", 1, sql.NullString{}},
		{"p-home", "home", "mykolaiv", "mykolaivoblenergo", "1.1", 0, sql.NullString{String: "2099-01-01T00:00:00Z", Valid: true}},
	} {
		if _, err := fixture.db.ExecContext(ctx, `
INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,profile_name,notifications_enabled,paused_until,created_at,updated_at)
VALUES (?,?,?,?,?,?,?,?,?,?)`, statement.id, 5151, statement.region, statement.operator,
			statement.queue, statement.profile, statement.silenced, statement.paused, now, now); err != nil {
			t.Fatalf("insert profile: %v", err)
		}
	}
	if _, err := fixture.db.ExecContext(ctx, `
INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,profile_name,created_at,updated_at)
VALUES ('p-other','5152','dnipro','dnem','2.2','family',?,?)`, now, now); err != nil {
		t.Fatalf("insert unrelated profile: %v", err)
	}

	recorder := fixture.do(http.MethodGet, "/admin/support/5151", nil, "127.0.0.1:40000")
	if recorder.Code != http.StatusOK {
		t.Fatalf("support view status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	body := recorder.Body.String()
	homeAt := strings.Index(body, ">Home<")
	workAt := strings.Index(body, ">Work<")
	if homeAt < 0 || workAt < 0 || homeAt > workAt {
		t.Fatalf("profile order/slots missing (home %d, work %d):\n%s", homeAt, workAt, body)
	}
	for _, want := range []string{"mykolaivoblenergo", "dnem", "Тиша</th><td>так<", "Тиша</th><td>ні<"} {
		if !strings.Contains(body, want) {
			t.Fatalf("support view missing %q:\n%s", want, body)
		}
	}
	for _, forbidden := range []string{"Family", "2099", "Пауза"} {
		if strings.Contains(body, forbidden) {
			t.Fatalf("support view leaked %q:\n%s", forbidden, body)
		}
	}
}

func TestConsoleLogoutRequiresSessionBoundCSRF(t *testing.T) {
	fixture := newConsoleFixture(t)
	fixture.login()
	cookie := fixture.cookie

	logout := func(token string) *httptest.ResponseRecorder {
		form := url.Values{}
		if token != "" {
			form.Set("csrf_token", token)
		}
		request := httptest.NewRequest(http.MethodPost, "/admin/logout", strings.NewReader(form.Encode()))
		request.RemoteAddr = "127.0.0.1:40000"
		request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		request.AddCookie(cookie)
		recorder := httptest.NewRecorder()
		fixture.handler.ServeHTTP(recorder, request)
		return recorder
	}

	if recorder := logout(""); recorder.Code != http.StatusForbidden {
		t.Fatalf("missing csrf logout status = %d, want %d", recorder.Code, http.StatusForbidden)
	}
	if recorder := logout("not-the-session-token"); recorder.Code != http.StatusForbidden {
		t.Fatalf("invalid csrf logout status = %d, want %d", recorder.Code, http.StatusForbidden)
	}
	if _, err := fixture.auth.ValidateSession(context.Background(), cookie.Value); err != nil {
		t.Fatalf("rejected logout revoked the session: %v", err)
	}
	if recorder := logout(fixture.csrf); recorder.Code != http.StatusSeeOther {
		t.Fatalf("valid logout status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	if _, err := fixture.auth.ValidateSession(context.Background(), cookie.Value); err == nil {
		t.Fatal("valid logout did not revoke the session")
	}
}

func TestConsoleSupportSearchAuditsEveryDisclosedSubject(t *testing.T) {
	fixture := newConsoleFixture(t)
	fixture.login()

	ctx := context.Background()
	now := formatTime(fixture.clock.Now())
	for id, name := range map[int64]string{101: "Пошук Один", 102: "Пошук Два"} {
		if _, err := fixture.db.ExecContext(ctx, `
INSERT INTO users(id,chat_id,username,display_name,language_code,created_at,updated_at)
VALUES (?,?,?,?,?,?,?)`, id, 900000+id, "", name, "uk", now, now); err != nil {
			t.Fatalf("insert user: %v", err)
		}
	}
	recorder := fixture.do(http.MethodGet, "/admin/support?q="+url.QueryEscape("Пошук"), nil, "127.0.0.1:40000")
	if recorder.Code != http.StatusOK {
		t.Fatalf("support search status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	for _, name := range []string{"Пошук Один", "Пошук Два"} {
		if !strings.Contains(recorder.Body.String(), name) {
			t.Fatalf("support search did not render %q", name)
		}
	}
	audits := readAudits(t, fixture, "user.support.search")
	if len(audits) != 2 {
		t.Fatalf("support search audit rows = %d, want 2", len(audits))
	}
	for _, audit := range audits {
		if audit.actor != "operator" {
			t.Fatalf("audit actor = %q", audit.actor)
		}
		if audit.subject == "" {
			t.Fatal("support search audit row has no subject reference")
		}
		audit.requireNoIdentifiers(t, "Пошук", "101", "102", "900101", "900102")
	}
}

func TestConsoleDeletionQueueAuditsEverySubject(t *testing.T) {
	fixture := newConsoleFixture(t)
	fixture.login()

	ctx := context.Background()
	now := formatTime(fixture.clock.Now())
	for id, requestID := range map[int64]string{201: "del-201", 202: "del-202"} {
		if _, err := fixture.db.ExecContext(ctx, `
INSERT INTO users(id,chat_id,username,display_name,language_code,created_at,updated_at)
VALUES (?,?,?,?,?,?,?)`, id, 900000+id, "", "Особа", "uk", now, now); err != nil {
			t.Fatalf("insert user: %v", err)
		}
		if _, err := fixture.db.ExecContext(ctx, `
INSERT INTO deletion_requests(id,user_id,requested_at,state) VALUES (?,?,?,'pending')`,
			requestID, id, now); err != nil {
			t.Fatalf("insert deletion request: %v", err)
		}
	}
	recorder := fixture.do(http.MethodGet, "/admin/deletions", nil, "127.0.0.1:40000")
	if recorder.Code != http.StatusOK {
		t.Fatalf("deletion queue status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	audits := readAudits(t, fixture, "user.deletion.list")
	if len(audits) != 2 {
		t.Fatalf("deletion queue audit rows = %d, want 2", len(audits))
	}
	for _, audit := range audits {
		if audit.actor != "operator" {
			t.Fatalf("audit actor = %q", audit.actor)
		}
		if audit.subject == "" {
			t.Fatal("deletion queue audit row has no subject reference")
		}
		audit.requireNoIdentifiers(t, "201", "202", "del-201", "del-202", "900201", "900202", "Особа")
	}
}

type auditRow struct {
	actor, action, outcome, subject string
}

func readAudits(t *testing.T, fixture *consoleFixture, action string) []auditRow {
	t.Helper()
	rows, err := fixture.db.QueryContext(context.Background(), `
SELECT actor, action, outcome, COALESCE(subject_ref,'') FROM audit_log WHERE action = ?`, action)
	if err != nil {
		t.Fatalf("read audit log: %v", err)
	}
	defer rows.Close()
	var out []auditRow
	for rows.Next() {
		var entry auditRow
		if err := rows.Scan(&entry.actor, &entry.action, &entry.outcome, &entry.subject); err != nil {
			t.Fatalf("scan audit: %v", err)
		}
		out = append(out, entry)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate audit: %v", err)
	}
	return out
}

func (a auditRow) requireNoIdentifiers(t *testing.T, forbidden ...string) {
	t.Helper()
	for _, value := range []string{a.actor, a.action, a.outcome, a.subject} {
		for _, marker := range forbidden {
			if strings.Contains(value, marker) {
				t.Fatalf("audit value %q contains identifier %q", value, marker)
			}
		}
	}
}
