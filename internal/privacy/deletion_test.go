package privacy_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/clock"
	"energy-mk/internal/identity"
	"energy-mk/internal/privacy"
	"energy-mk/internal/profile"
	"energy-mk/internal/store"
)

type fakeSender struct {
	calls   int
	chatID  identity.ChatID
	message string
	err     error
}

func (f *fakeSender) Send(_ context.Context, chatID identity.ChatID, text string) error {
	f.calls++
	f.chatID = chatID
	f.message = text
	return f.err
}

type fixture struct {
	db     *sql.DB
	clock  *clock.FakeClock
	sender *fakeSender
	svc    *privacy.Service
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	db, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "privacy.db"))
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	seed := []string{
		`INSERT INTO regions(id,name,enabled) VALUES ('mk','Миколаївщина',1)`,
		`INSERT INTO operators(id,region_id,name) VALUES ('mk-op','mk','Оператор')`,
		`INSERT INTO queues(region_id,operator_id,queue_key,name) VALUES ('mk','mk-op','1.1','Черга 1.1')`,
		`INSERT INTO admin_users(id,username,password_hash,totp_secret_encrypted,created_at,updated_at)
		 VALUES ('admin1','admin','hash',X'00','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')`,
	}
	for _, statement := range seed {
		if _, err := db.Exec(statement); err != nil {
			t.Fatalf("seed schema: %v", err)
		}
	}
	fake := clock.NewFakeClock(time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC))
	sender := &fakeSender{}
	svc, err := privacy.New(db, privacy.Options{Clock: fake, Confirmation: sender})
	if err != nil {
		t.Fatalf("new service: %v", err)
	}
	return &fixture{db: db, clock: fake, sender: sender, svc: svc}
}

func (f *fixture) addUser(t *testing.T, id int64) {
	t.Helper()
	now := f.clock.Now().UTC().Format(time.RFC3339)
	statements := []struct {
		query string
		args  []any
	}{
		{`INSERT INTO users(id,chat_id,username,display_name,photo_file_id,created_at,updated_at)
		  VALUES (?,?,?,?,?,?,?)`, []any{id, id * 100, fmt.Sprintf("user%d", id), fmt.Sprintf("Name %d", id), fmt.Sprintf("photo-%d", id), now, now}},
		{`INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,created_at,updated_at)
		  VALUES (?,?,'mk','mk-op','1.1',?,?)`, []any{fmt.Sprintf("profile-%d", id), id, now, now}},
		{`INSERT INTO intents(id,dedup_key,user_id,profile_id,kind,payload,not_before,expires_at,created_at,updated_at)
		  VALUES (?,?,?,?, 'prewarning','{}',?,?,?,?)`, []any{fmt.Sprintf("intent-%d", id), fmt.Sprintf("key-%d", id), id, fmt.Sprintf("profile-%d", id), now, now, now, now}},
		{`INSERT INTO deliveries(id,intent_id,user_id,chat_id,state,created_at,updated_at)
		  VALUES (?,?,?,?, 'pending',?,?)`, []any{fmt.Sprintf("delivery-%d", id), fmt.Sprintf("intent-%d", id), id, id * 100, now, now}},
		{`INSERT INTO delivery_attempts(id,delivery_id,attempt,started_at,outcome)
		  VALUES (?,?,1,?, 'pending')`, []any{fmt.Sprintf("attempt-%d", id), fmt.Sprintf("delivery-%d", id), now}},
	}
	for _, statement := range statements {
		if _, err := f.db.Exec(statement.query, statement.args...); err != nil {
			t.Fatalf("seed user %d: %v", id, err)
		}
	}
}

func (f *fixture) addAnnouncementRecipient(t *testing.T, userID int64) {
	t.Helper()
	now := f.clock.Now().UTC().Format(time.RFC3339)
	if _, err := f.db.Exec(`INSERT OR IGNORE INTO announcements(id,body,audience,created_by,created_at,updated_at)
		VALUES ('ann1','text','all','admin1',?,?)`, now, now); err != nil {
		t.Fatalf("seed announcement: %v", err)
	}
	if _, err := f.db.Exec(`INSERT INTO announcement_recipients(announcement_id,user_id,updated_at)
		VALUES ('ann1',?,?)`, userID, now); err != nil {
		t.Fatalf("seed recipient: %v", err)
	}
}

func (f *fixture) count(t *testing.T, query string, args ...any) int {
	t.Helper()
	var n int
	if err := f.db.QueryRow(query, args...).Scan(&n); err != nil {
		t.Fatalf("count %q: %v", query, err)
	}
	return n
}

func TestRequestDeletionStopsNotificationsAndBlocksProfile(t *testing.T) {
	f := newFixture(t)
	f.addUser(t, 7)

	request, err := f.svc.RequestDeletion(context.Background(), identity.UserID(7))
	if err != nil {
		t.Fatalf("request deletion: %v", err)
	}
	if request.State != "pending" || request.ID == "" {
		t.Fatalf("unexpected request: %+v", request)
	}
	if !request.RequestedAt.Equal(f.clock.Now().Truncate(time.Second)) {
		t.Errorf("requested at = %v, want %v", request.RequestedAt, f.clock.Now())
	}
	if err := f.svc.EnsureUsable(context.Background(), identity.UserID(7)); !errors.Is(err, privacy.ErrDeletionPending) {
		t.Fatalf("EnsureUsable = %v, want ErrDeletionPending", err)
	}
	for _, check := range []struct {
		query string
		want  int
	}{
		{`SELECT deletion_requested FROM users WHERE id=7`, 1},
		{`SELECT deletion_requested FROM profiles WHERE user_id=7`, 1},
		{`SELECT COUNT(*) FROM deletion_requests WHERE user_id=7 AND state='pending'`, 1},
		{`SELECT COUNT(*) FROM intents WHERE user_id=7 AND state='cancelled'`, 1},
		{`SELECT COUNT(*) FROM deliveries WHERE user_id=7 AND state='cancelled'`, 1},
	} {
		if got := f.count(t, check.query); got != check.want {
			t.Errorf("%q = %d, want %d", check.query, got, check.want)
		}
	}

	again, err := f.svc.RequestDeletion(context.Background(), identity.UserID(7))
	if err != nil {
		t.Fatalf("repeat request: %v", err)
	}
	if again.ID != request.ID {
		t.Errorf("repeat request created a second row: %q vs %q", again.ID, request.ID)
	}
	if got := f.count(t, `SELECT COUNT(*) FROM deletion_requests WHERE user_id=7`); got != 1 {
		t.Errorf("deletion request rows = %d, want 1", got)
	}
}

func TestCompleteDeletionRemovesUserDataKeepsAuditAndConfirms(t *testing.T) {
	f := newFixture(t)
	f.addUser(t, 7)
	f.addUser(t, 8)
	f.addAnnouncementRecipient(t, 7)
	f.addAnnouncementRecipient(t, 8)
	if _, err := f.svc.RequestDeletion(context.Background(), identity.UserID(7)); err != nil {
		t.Fatalf("request deletion: %v", err)
	}
	if err := f.svc.AuditSupportAccess(context.Background(), "admin1", identity.UserID(7)); err != nil {
		t.Fatalf("audit support access: %v", err)
	}
	var subjectRef, priorAction, priorCreatedAt string
	if err := f.db.QueryRow(`SELECT subject_ref, action, created_at FROM audit_log WHERE action='user.support.view'`).
		Scan(&subjectRef, &priorAction, &priorCreatedAt); err != nil {
		t.Fatalf("read prior audit: %v", err)
	}

	report, err := f.svc.CompleteDeletion(context.Background(), "admin1", identity.UserID(7))
	if err != nil {
		t.Fatalf("complete deletion: %v", err)
	}
	if !report.ConfirmationSent || report.ConfirmationError != nil {
		t.Fatalf("confirmation report = %+v", report)
	}
	if f.sender.calls != 1 || f.sender.chatID != identity.ChatID(700) || f.sender.message == "" {
		t.Fatalf("confirmation sender calls=%d chat=%d message=%q", f.sender.calls, f.sender.chatID, f.sender.message)
	}

	for _, query := range []string{
		`SELECT COUNT(*) FROM users WHERE id=7`,
		`SELECT COUNT(*) FROM profiles WHERE user_id=7`,
		`SELECT COUNT(*) FROM intents WHERE user_id=7`,
		`SELECT COUNT(*) FROM deliveries WHERE user_id=7`,
		`SELECT COUNT(*) FROM delivery_attempts WHERE delivery_id='attempt-7'`,
		`SELECT COUNT(*) FROM announcement_recipients WHERE user_id=7`,
		`SELECT COUNT(*) FROM deletion_requests WHERE user_id=7`,
		`SELECT COUNT(*) FROM audit_subject_map WHERE user_id=7`,
		`SELECT COUNT(*) FROM transient_confirmations`,
		`SELECT COUNT(*) FROM settings WHERE key='profile_setup:7'`,
	} {
		if got := f.count(t, query); got != 0 {
			t.Errorf("%q = %d, want 0", query, got)
		}
	}

	// The other user's linked rows survive.
	for _, query := range []string{
		`SELECT COUNT(*) FROM users WHERE id=8`,
		`SELECT COUNT(*) FROM profiles WHERE user_id=8`,
		`SELECT COUNT(*) FROM deliveries WHERE user_id=8`,
		`SELECT COUNT(*) FROM announcement_recipients WHERE user_id=8`,
	} {
		if got := f.count(t, query); got != 1 {
			t.Errorf("other user %q = %d, want 1", query, got)
		}
	}

	// Existing audit rows are unchanged and no longer resolve to a person.
	var afterAction, afterCreatedAt string
	var afterSubject sql.NullString
	if err := f.db.QueryRow(`SELECT action, created_at, subject_ref FROM audit_log WHERE action='user.support.view'`).
		Scan(&afterAction, &afterCreatedAt, &afterSubject); err != nil {
		t.Fatalf("read surviving audit: %v", err)
	}
	if afterAction != priorAction || afterCreatedAt != priorCreatedAt || afterSubject.String != subjectRef {
		t.Fatalf("audit row changed: before=%q/%q/%q after=%q/%q/%q",
			priorAction, priorCreatedAt, subjectRef, afterAction, afterCreatedAt, afterSubject.String)
	}
	if got := f.count(t, `SELECT COUNT(*) FROM audit_subject_map WHERE subject_ref=?`, subjectRef); got != 0 {
		t.Errorf("subject mapping survived deletion")
	}
	for _, column := range []string{"actor", "action", "outcome", "subject_ref"} {
		var value sql.NullString
		if err := f.db.QueryRow(`SELECT ` + column + ` FROM audit_log WHERE action='user.deletion.complete'`).Scan(&value); err != nil {
			t.Fatalf("read completion audit %s: %v", column, err)
		}
		for _, forbidden := range []string{"700", "user7", "Name 7", "photo-7"} {
			if value.Valid && value.String != "" && strings.Contains(value.String, forbidden) {
				t.Errorf("audit %s contains user identifier %q: %q", column, forbidden, value.String)
			}
		}
	}
	if got := f.count(t, `SELECT COUNT(*) FROM audit_log WHERE action='user.deletion.confirm' AND outcome='sent'`); got != 1 {
		t.Errorf("confirmation audit entries = %d, want 1", got)
	}

	// A returning user is treated as new: the old row and profile are gone.
	profiles, err := profile.New(f.db, profile.Options{Clock: f.clock, Source: "ranok"})
	if err != nil {
		t.Fatalf("new profile service: %v", err)
	}
	user, err := profiles.EnsureUser(context.Background(), profile.Contact{
		UserID: 7, ChatID: 700, Username: "new", DisplayName: "New", PhotoFileRef: "new-photo",
	})
	if err != nil {
		t.Fatalf("fresh start: %v", err)
	}
	if user.DeletionRequested {
		t.Error("fresh user is still deletion-requested")
	}
	if got := f.count(t, `SELECT COUNT(*) FROM profiles WHERE user_id=7`); got != 0 {
		t.Errorf("fresh start inherited %d profiles", got)
	}
	if got := f.count(t, `SELECT COUNT(*) FROM deletion_requests WHERE user_id=7`); got != 0 {
		t.Errorf("fresh start inherited a deletion request")
	}
}

func TestCompleteDeletionConfirmationFailureDoesNotRollBack(t *testing.T) {
	f := newFixture(t)
	f.addUser(t, 7)
	if _, err := f.svc.RequestDeletion(context.Background(), identity.UserID(7)); err != nil {
		t.Fatalf("request deletion: %v", err)
	}
	f.sender.err = errors.New("telegram unavailable")

	report, err := f.svc.CompleteDeletion(context.Background(), "admin1", identity.UserID(7))
	if err != nil {
		t.Fatalf("complete deletion should succeed despite confirmation failure: %v", err)
	}
	if report.ConfirmationSent || report.ConfirmationError == nil {
		t.Fatalf("confirmation report = %+v", report)
	}
	if f.sender.calls != 1 {
		t.Fatalf("confirmation attempts = %d, want 1", f.sender.calls)
	}
	if got := f.count(t, `SELECT COUNT(*) FROM users WHERE id=7`); got != 0 {
		t.Error("deletion rolled back after confirmation failure")
	}
	if got := f.count(t, `SELECT COUNT(*) FROM transient_confirmations`); got != 0 {
		t.Error("transient destination survived a failed attempt")
	}
	if got := f.count(t, `SELECT COUNT(*) FROM audit_log WHERE action='user.deletion.confirm' AND outcome='failed'`); got != 1 {
		t.Errorf("failed confirmation is not reported in the audit log")
	}
}

// cancelingSender cancels the administrator's request context from inside the
// send, the worst case for post-commit cleanup.
type cancelingSender struct {
	calls    int
	cancel   context.CancelFunc
	err      error
	liveCtx  bool
	deadline bool
}

func (s *cancelingSender) Send(ctx context.Context, _ identity.ChatID, _ string) error {
	s.calls++
	_, s.deadline = ctx.Deadline()
	s.cancel()
	s.liveCtx = ctx.Err() == nil
	return s.err
}

func TestCompleteDeletionRedactsSubjectInboxPayloads(t *testing.T) {
	f := newFixture(t)
	f.addUser(t, 7)
	f.addUser(t, 8)
	now := f.clock.Now().UTC().Format(time.RFC3339)
	insertWithTimestamps := func(updateID int64, payload string, processedAt, failedAt sql.NullString) {
		t.Helper()
		if _, err := f.db.Exec(`
INSERT INTO inbox_updates(update_id,payload,received_at,processed_at,failed_at)
VALUES (?,?,?,?,?)`,
			updateID, payload, now, processedAt, failedAt); err != nil {
			t.Fatalf("seed inbox update %d: %v", updateID, err)
		}
	}
	subjectPayload := func(updateID int64) string {
		return fmt.Sprintf(`{"update_id":%d,"message":{"message_id":1,"from":{"id":7,"first_name":"Name 7","username":"user7","language_code":"uk"},"chat":{"id":700,"type":"private"},"date":1700000000,"text":"секретний текст"}}`, updateID)
	}
	insertWithTimestamps(100, subjectPayload(100), sql.NullString{}, sql.NullString{})
	insertWithTimestamps(101, `{"update_id":101,"message":{"message_id":2,"from":{"id":8,"first_name":"Name 8","username":"user8"},"chat":{"id":800,"type":"private"},"date":1700000000,"text":"інший користувач"}}`, sql.NullString{}, sql.NullString{})
	insertWithTimestamps(102, subjectPayload(102), sql.NullString{String: now, Valid: true}, sql.NullString{})
	insertWithTimestamps(103, subjectPayload(103), sql.NullString{String: now, Valid: true}, sql.NullString{String: now, Valid: true})

	if _, err := f.svc.RequestDeletion(context.Background(), identity.UserID(7)); err != nil {
		t.Fatalf("request deletion: %v", err)
	}
	if err := f.svc.AuditSupportAccess(context.Background(), "admin1", identity.UserID(7)); err != nil {
		t.Fatalf("audit support access: %v", err)
	}
	var priorActor, priorAction, priorOutcome, priorCreatedAt string
	if err := f.db.QueryRow(`SELECT actor, action, outcome, created_at FROM audit_log WHERE action='user.support.view'`).
		Scan(&priorActor, &priorAction, &priorOutcome, &priorCreatedAt); err != nil {
		t.Fatalf("read prior audit: %v", err)
	}
	auditBefore := f.count(t, `SELECT COUNT(*) FROM audit_log`)

	if _, err := f.svc.CompleteDeletion(context.Background(), "admin1", identity.UserID(7)); err != nil {
		t.Fatalf("complete deletion: %v", err)
	}

	for _, updateID := range []int64{100, 102, 103} {
		var payload string
		if err := f.db.QueryRow(`SELECT payload FROM inbox_updates WHERE update_id=?`, updateID).Scan(&payload); err != nil {
			t.Fatalf("read redacted update %d: %v", updateID, err)
		}
		for _, forbidden := range []string{"Name 7", "user7", "700", "секретний текст", "first_name", "username", "chat"} {
			if strings.Contains(payload, forbidden) {
				t.Errorf("update %d payload retains %q: %s", updateID, forbidden, payload)
			}
		}
		if !strings.Contains(payload, fmt.Sprintf(`"update_id":%d`, updateID)) {
			t.Errorf("update %d payload lost its non-identifying update id: %s", updateID, payload)
		}
	}

	// Redaction must not fabricate or clear processing timestamps.
	var processedAt, failedAt sql.NullString
	if err := f.db.QueryRow(`SELECT processed_at, failed_at FROM inbox_updates WHERE update_id=102`).Scan(&processedAt, &failedAt); err != nil {
		t.Fatalf("read timestamps: %v", err)
	}
	if processedAt.String != now || failedAt.Valid {
		t.Errorf("processed row timestamps = %+v/%+v, want %q/NULL", processedAt, failedAt, now)
	}
	if err := f.db.QueryRow(`SELECT processed_at, failed_at FROM inbox_updates WHERE update_id=103`).Scan(&processedAt, &failedAt); err != nil {
		t.Fatalf("read failed timestamps: %v", err)
	}
	if processedAt.String != now || failedAt.String != now {
		t.Errorf("failed row timestamps = %+v/%+v, want %q/%q", processedAt, failedAt, now, now)
	}

	// Another subject's pending update is untouched.
	var otherPayload string
	if err := f.db.QueryRow(`SELECT payload FROM inbox_updates WHERE update_id=101`).Scan(&otherPayload); err != nil {
		t.Fatalf("read other payload: %v", err)
	}
	if !strings.Contains(otherPayload, "інший користувач") || !strings.Contains(otherPayload, "user8") {
		t.Errorf("unrelated payload changed: %s", otherPayload)
	}

	// Existing audit rows are neither rewritten nor removed by redaction.
	var afterActor, afterAction, afterOutcome, afterCreatedAt string
	if err := f.db.QueryRow(`SELECT actor, action, outcome, created_at FROM audit_log WHERE action='user.support.view'`).
		Scan(&afterActor, &afterAction, &afterOutcome, &afterCreatedAt); err != nil {
		t.Fatalf("read surviving audit: %v", err)
	}
	if afterActor != priorActor || afterAction != priorAction || afterOutcome != priorOutcome || afterCreatedAt != priorCreatedAt {
		t.Error("inbox redaction rewrote an existing audit row")
	}
	if got := f.count(t, `SELECT COUNT(*) FROM audit_log`); got != auditBefore+2 {
		t.Errorf("audit rows = %d, want %d (deletion and confirmation only)", got, auditBefore+2)
	}

	// A returning user reusing the same Telegram ID must not inherit the old
	// payload; only payloads present at completion are redacted.
	if _, err := f.db.Exec(`DELETE FROM inbox_updates WHERE update_id IN (101,102,103)`); err != nil {
		t.Fatalf("clear unrelated rows: %v", err)
	}
	f.addUser(t, 7)
	newPayload := `{"update_id":104,"message":{"message_id":9,"from":{"id":7,"first_name":"New 7","username":"new7"},"chat":{"id":700,"type":"private"},"date":1700000001,"text":"новий користувач"}}`
	insertWithTimestamps(104, newPayload, sql.NullString{}, sql.NullString{})
	var oldPayload, freshPayload string
	if err := f.db.QueryRow(`SELECT payload FROM inbox_updates WHERE update_id=100`).Scan(&oldPayload); err != nil {
		t.Fatalf("read old payload after reuse: %v", err)
	}
	if err := f.db.QueryRow(`SELECT payload FROM inbox_updates WHERE update_id=104`).Scan(&freshPayload); err != nil {
		t.Fatalf("read fresh payload: %v", err)
	}
	if strings.Contains(oldPayload, "Name 7") || strings.Contains(oldPayload, "user7") {
		t.Errorf("reused user id inherited an unredacted payload: %s", oldPayload)
	}
	if freshPayload != newPayload {
		t.Errorf("fresh payload for reused user was altered: %s", freshPayload)
	}
}

func TestCompleteDeletionCompletesCleanupWhenRequestIsCanceled(t *testing.T) {
	for _, tc := range []struct {
		name string
		send error
	}{
		{name: "sender succeeds after canceling request", send: nil},
		{name: "sender reports cancellation", send: context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.addUser(t, 7)
			if _, err := f.svc.RequestDeletion(context.Background(), identity.UserID(7)); err != nil {
				t.Fatalf("request deletion: %v", err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			sender := &cancelingSender{cancel: cancel, err: tc.send}
			svc, err := privacy.New(f.db, privacy.Options{Clock: f.clock, Confirmation: sender})
			if err != nil {
				t.Fatalf("new service: %v", err)
			}

			report, err := svc.CompleteDeletion(ctx, "admin1", identity.UserID(7))
			if err != nil {
				t.Fatalf("complete deletion returned an error after confirmation: %v", err)
			}
			if sender.calls != 1 {
				t.Fatalf("confirmation attempts = %d, want exactly 1", sender.calls)
			}
			if !sender.liveCtx || !sender.deadline {
				t.Errorf("confirmation context not independent and bounded: live=%v deadline=%v", sender.liveCtx, sender.deadline)
			}
			if got := f.count(t, `SELECT COUNT(*) FROM users WHERE id=7`); got != 0 {
				t.Error("deletion rolled back after canceled request context")
			}
			if got := f.count(t, `SELECT COUNT(*) FROM transient_confirmations`); got != 0 {
				t.Error("transient destination survived a canceled request context")
			}
			wantOutcome := "sent"
			if tc.send != nil {
				wantOutcome = "failed"
			}
			if got := f.count(t, `SELECT COUNT(*) FROM audit_log WHERE action='user.deletion.confirm' AND outcome=?`, wantOutcome); got != 1 {
				t.Errorf("confirmation audit %q = %d, want 1", wantOutcome, got)
			}
			if tc.send != nil {
				if report.ConfirmationSent || report.ConfirmationError == nil {
					t.Errorf("confirmation report = %+v, want a recorded failure", report)
				}
			} else if !report.ConfirmationSent || report.ConfirmationError != nil {
				t.Errorf("confirmation report = %+v, want success", report)
			}
		})
	}
}

func TestCompleteDeletionRequiresPendingRequest(t *testing.T) {
	f := newFixture(t)
	f.addUser(t, 7)

	if _, err := f.svc.CompleteDeletion(context.Background(), "admin1", identity.UserID(7)); !errors.Is(err, apperr.ErrNotFound) {
		t.Fatalf("CompleteDeletion = %v, want ErrNotFound", err)
	}
	if got := f.count(t, `SELECT COUNT(*) FROM users WHERE id=7`); got != 1 {
		t.Error("user removed without a deletion request")
	}
}
