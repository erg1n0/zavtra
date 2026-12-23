package app

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"energy-mk/internal/identity"
	"energy-mk/internal/profile"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/store"
)

type readOnlyProfileDBRecorder struct {
	inner      profile.DB
	execCalls  int
	beginCalls int
	queryCalls int
	rowCalls   int
}

func (r *readOnlyProfileDBRecorder) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	r.execCalls++
	return r.inner.ExecContext(ctx, query, args...)
}

func (r *readOnlyProfileDBRecorder) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	r.queryCalls++
	return r.inner.QueryContext(ctx, query, args...)
}

func (r *readOnlyProfileDBRecorder) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	r.rowCalls++
	return r.inner.QueryRowContext(ctx, query, args...)
}

func (r *readOnlyProfileDBRecorder) BeginTx(ctx context.Context, opts *sql.TxOptions) (*sql.Tx, error) {
	r.beginCalls++
	return r.inner.BeginTx(ctx, opts)
}

func databasePathForTest(t *testing.T, db *sql.DB) string {
	t.Helper()
	var path string
	if err := db.QueryRow(`SELECT file FROM pragma_database_list WHERE name = 'main'`).Scan(&path); err != nil {
		t.Fatalf("read database path: %v", err)
	}
	return path
}

func openReadOnlyServiceForTest(t *testing.T, db *sql.DB, opts profile.Options) (*profile.Service, *store.ReadOnlyDB, *readOnlyProfileDBRecorder) {
	t.Helper()
	ro, err := store.OpenReadOnly(context.Background(), databasePathForTest(t, db))
	if err != nil {
		t.Fatalf("open read-only database: %v", err)
	}
	t.Cleanup(func() { _ = ro.Close() })
	recorder := &readOnlyProfileDBRecorder{inner: ro.Conn}
	service, err := profile.New(recorder, opts)
	if err != nil {
		t.Fatalf("new read-only profile service: %v", err)
	}
	return service, ro, recorder
}

// TestTelegramProfileReadsUseReadOnlyConnection proves configured profile
// View and ActiveProfiles answer through the read-only handle while the single
// writable connection is held, and perform no write or transaction attempt on
// the read-only connection.
func TestTelegramProfileReadsUseReadOnlyConnection(t *testing.T) {
	f := newInteractiveCommandFixture(t)
	const userID = identity.UserID(5710)
	f.seedConfiguredUser(int64(userID))

	opts := profile.Options{Clock: f.now, Source: "miyinvertor"}
	writable, err := profile.New(f.db, opts)
	if err != nil {
		t.Fatalf("writable profile service: %v", err)
	}
	readOnly, ro, recorder := openReadOnlyServiceForTest(t, f.db, opts)
	adapter := &telegramProfiles{service: writable, readOnlyService: readOnly}

	tx, err := f.db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatalf("hold writer: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	view, err := adapter.View(ctx, userID)
	if err != nil {
		t.Fatalf("View while writer held: %v", err)
	}
	if !view.Configured || view.Region != "mykolaiv" || view.Queue != "1.1" {
		t.Fatalf("View = %+v, want the configured Home profile", view)
	}
	profiles, err := adapter.ActiveProfiles(ctx, userID)
	if err != nil {
		t.Fatalf("ActiveProfiles while writer held: %v", err)
	}
	if len(profiles) != 1 || profiles[0].Name != "home" || profiles[0].Unavailable {
		t.Fatalf("ActiveProfiles = %+v, want one available home profile", profiles)
	}
	if recorder.execCalls != 0 || recorder.beginCalls != 0 {
		t.Fatalf("read-only profile path attempted writes: exec=%d begin=%d", recorder.execCalls, recorder.beginCalls)
	}
	if recorder.queryCalls == 0 && recorder.rowCalls == 0 {
		t.Fatal("adapter did not read through the read-only profile service")
	}
	if err := ro.Check(ctx); err != nil {
		t.Fatalf("read-only connection check: %v", err)
	}
}

// TestTelegramProfileWorkFamilyOnlyViewUsesReadOnlyPath proves an active member
// with only Work/Family profiles and no write-required Home draft branch does
// not wait on the writer.
func TestTelegramProfileWorkFamilyOnlyViewUsesReadOnlyPath(t *testing.T) {
	f := newInteractiveCommandFixture(t)
	const userID = identity.UserID(5711)

	opts := profile.Options{Clock: f.now, Source: "miyinvertor"}
	writable, err := profile.New(f.db, opts)
	if err != nil {
		t.Fatalf("writable profile service: %v", err)
	}
	ctx := context.Background()
	if _, err := writable.Start(ctx, profile.Contact{UserID: userID, ChatID: identity.ChatID(userID), DisplayName: "Тест"}); err != nil {
		t.Fatalf("start user: %v", err)
	}
	for _, setup := range []struct {
		name  profile.Name
		queue string
	}{{profile.Work, "1.1"}, {profile.Family, "1.2"}} {
		if _, err := writable.CreateNamedProfile(ctx, userID, setup.name, profile.Scope{
			Region: "mykolaiv", Operator: "mykolaivoblenergo", Queue: model.QueueKey(setup.queue),
		}); err != nil {
			t.Fatalf("create %s profile: %v", setup.name, err)
		}
	}

	readOnly, ro, recorder := openReadOnlyServiceForTest(t, f.db, opts)
	adapter := &telegramProfiles{service: writable, readOnlyService: readOnly}

	tx, err := f.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("hold writer: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	bound, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	view, err := adapter.View(bound, userID)
	if err != nil {
		t.Fatalf("View while writer held: %v", err)
	}
	if view.Configured || view.Step != string(profile.StepNew) {
		t.Fatalf("View = %+v, want unconfigured new-step view", view)
	}
	profiles, err := adapter.ActiveProfiles(bound, userID)
	if err != nil {
		t.Fatalf("ActiveProfiles while writer held: %v", err)
	}
	if len(profiles) != 2 || profiles[0].Name != "work" || profiles[1].Name != "family" {
		t.Fatalf("ActiveProfiles = %+v, want work/family only", profiles)
	}
	if recorder.execCalls != 0 || recorder.beginCalls != 0 {
		t.Fatalf("read-only profile path attempted writes: exec=%d begin=%d", recorder.execCalls, recorder.beginCalls)
	}
	if err := ro.Check(bound); err != nil {
		t.Fatalf("read-only connection check: %v", err)
	}
}

// TestTelegramProfileDraftRepairFallsBackToWritableService proves a read-only
// view reporting writeRequired routes only that repair branch through the
// writable service and still performs no write on the read-only connection.
func TestTelegramProfileDraftRepairFallsBackToWritableService(t *testing.T) {
	f := newInteractiveCommandFixture(t)
	const userID = identity.UserID(5712)
	opts := profile.Options{Clock: f.now, Source: "miyinvertor"}
	writable, err := profile.New(f.db, opts)
	if err != nil {
		t.Fatalf("writable profile service: %v", err)
	}
	ctx := context.Background()
	if _, err := writable.Start(ctx, profile.Contact{UserID: userID, ChatID: identity.ChatID(userID), DisplayName: "Тест"}); err != nil {
		t.Fatalf("start user: %v", err)
	}
	const draftKey = "profile_setup:5712"
	if _, err := f.db.ExecContext(ctx, `
INSERT INTO settings(key,value,updated_at) VALUES (?,?,?)`,
		draftKey, `{"region":"disabled-region"}`, formatTime(f.now.Now())); err != nil {
		t.Fatalf("seed disabled-region draft: %v", err)
	}

	readOnly, ro, recorder := openReadOnlyServiceForTest(t, f.db, opts)
	adapter := &telegramProfiles{service: writable, readOnlyService: readOnly}

	view, err := adapter.View(ctx, userID)
	if err != nil {
		t.Fatalf("View: %v", err)
	}
	if view.Step != string(profile.StepNew) || view.Region != "" {
		t.Fatalf("View = %+v, want repaired new-step view with empty draft", view)
	}
	if recorder.execCalls != 0 || recorder.beginCalls != 0 {
		t.Fatalf("read-only service performed a write before fallback: exec=%d begin=%d", recorder.execCalls, recorder.beginCalls)
	}
	var remaining int
	if err := f.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM settings WHERE key=?`, draftKey).Scan(&remaining); err != nil {
		t.Fatalf("count draft rows: %v", err)
	}
	if remaining != 0 {
		t.Fatalf("draft rows = %d, want writable fallback to have repaired the draft", remaining)
	}
	if err := ro.Check(ctx); err != nil {
		t.Fatalf("read-only connection check: %v", err)
	}
}
