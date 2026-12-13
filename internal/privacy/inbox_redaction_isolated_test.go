package privacy_test

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/identity"
	"energy-mk/internal/privacy"
)

// This fixture deliberately creates only the tables CompleteDeletion uses. It
// never opens an application store or runs migrations or request-time cleanup.
func directInboxDeletionDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("turso", filepath.Join(t.TempDir(), "inbox-redaction.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	db.SetMaxOpenConns(1)
	for _, ddl := range []string{
		`CREATE TABLE users(id INTEGER PRIMARY KEY, chat_id INTEGER)`,
		`CREATE TABLE deletion_requests(user_id INTEGER PRIMARY KEY, state TEXT)`,
		`CREATE TABLE audit_subject_map(subject_ref TEXT PRIMARY KEY, user_id INTEGER UNIQUE)`,
		`CREATE TABLE audit_log(id TEXT PRIMARY KEY, actor TEXT, action TEXT, outcome TEXT, subject_ref TEXT, created_at TEXT)`,
		`CREATE TABLE deliveries(id TEXT PRIMARY KEY, user_id INTEGER)`,
		`CREATE TABLE delivery_attempts(delivery_id TEXT)`,
		`CREATE TABLE announcement_recipients(user_id INTEGER)`,
		`CREATE TABLE intents(user_id INTEGER)`,
		`CREATE TABLE notification_suppressions(user_id INTEGER)`,
		`CREATE TABLE profile_policy_history(user_id INTEGER)`,
		`CREATE TABLE profiles(user_id INTEGER)`,
		`CREATE TABLE settings(key TEXT)`,
		`CREATE TABLE transient_confirmations(chat_id INTEGER PRIMARY KEY, user_id INTEGER, expires_at TEXT)`,
		`CREATE TABLE inbox_updates(update_id INTEGER PRIMARY KEY, payload TEXT, received_at TEXT, processed_at TEXT, failed_at TEXT, failure_reason TEXT)`,
		`INSERT INTO users VALUES (7,700),(8,800)`,
		`INSERT INTO deletion_requests VALUES (7,'requested')`,
		`INSERT INTO audit_subject_map VALUES ('subject-seven',7),('subject-eight',8)`,
		`INSERT INTO audit_log VALUES ('prior','admin','user.support.view','viewed','subject-seven','2026-12-10T01:02:03Z')`,
	} {
		if _, err := db.Exec(ddl); err != nil {
			t.Fatal(err)
		}
	}
	return db
}

func TestCompleteDeletionRedactsMessageAndCallbackInboxWithoutMigrations(t *testing.T) {
	db := directInboxDeletionDB(t)
	type row struct {
		id                        int
		payload                   string
		processed, failed, reason sql.NullString
	}
	var seeded []row
	id := 100
	for _, subject := range []int{7, 8} {
		for _, shape := range []string{"message", "callback_query"} {
			for _, state := range []string{"pending", "processed", "failed"} {
				r := row{id: id}
				if shape == "message" {
					r.payload = fmt.Sprintf(`{"update_id":%d,"message":{"from":{"id":%d},"chat":{"id":%d},"text":"synthetic private text"}}`, id, subject, subject*100)
				} else {
					r.payload = fmt.Sprintf(`{"update_id":%d,"callback_query":{"id":"synthetic-callback","from":{"id":%d},"data":"synthetic-private-data","message":{"chat":{"id":%d}}}}`, id, subject, subject*100)
				}
				if state != "pending" {
					r.processed = sql.NullString{String: "2026-12-10T02:03:04Z", Valid: true}
				}
				if state == "failed" {
					r.failed = sql.NullString{String: "2026-12-10T03:04:05Z", Valid: true}
					r.reason = sql.NullString{String: "handler_failed", Valid: true}
				}
				seeded = append(seeded, r)
				id++
			}
		}
	}
	// Already-redacted updates must remain replay-inert and byte-for-byte intact.
	seeded = append(seeded, row{id: 200, payload: `{"update_id":200}`})
	for _, r := range seeded {
		if _, err := db.Exec(`INSERT INTO inbox_updates VALUES (?,?,?,?,?,?)`, r.id, r.payload, "2026-12-10T01:00:00Z", r.processed, r.failed, r.reason); err != nil {
			t.Fatal(err)
		}
	}
	svc, err := privacy.New(db, privacy.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.CompleteDeletion(context.Background(), "admin", identity.UserID(7)); err != nil {
		t.Fatal(err)
	}
	for _, before := range seeded {
		var payload, received string
		var processed, failed, reason sql.NullString
		if err := db.QueryRow(`SELECT payload,received_at,processed_at,failed_at,failure_reason FROM inbox_updates WHERE update_id=?`, before.id).Scan(&payload, &received, &processed, &failed, &reason); err != nil {
			t.Fatal(err)
		}
		want := before.payload
		if before.id >= 100 && before.id < 106 {
			want = fmt.Sprintf(`{"update_id":%d}`, before.id)
		}
		if payload != want {
			t.Errorf("update %d payload was not correctly redacted/preserved", before.id)
		}
		if received != "2026-12-10T01:00:00Z" || processed != before.processed || failed != before.failed || reason != before.reason {
			t.Errorf("update %d non-payload metadata changed", before.id)
		}
	}
	var actor, action, outcome, subject, created string
	if err := db.QueryRow(`SELECT actor,action,outcome,subject_ref,created_at FROM audit_log WHERE id='prior'`).Scan(&actor, &action, &outcome, &subject, &created); err != nil {
		t.Fatal(err)
	}
	if actor != "admin" || action != "user.support.view" || outcome != "viewed" || subject != "subject-seven" || created != "2026-12-10T01:02:03Z" {
		t.Error("existing audit row changed")
	}
	var otherUser, otherMapping, auditCount int
	if err := db.QueryRow(`SELECT (SELECT COUNT(*) FROM users WHERE id=8 AND chat_id=800),(SELECT COUNT(*) FROM audit_subject_map WHERE user_id=8 AND subject_ref='subject-eight'),(SELECT COUNT(*) FROM audit_log)`).Scan(&otherUser, &otherMapping, &auditCount); err != nil {
		t.Fatal(err)
	}
	if otherUser != 1 || otherMapping != 1 || auditCount != 3 {
		t.Error("unrelated subject or audit history changed")
	}
}

type deletionDispatchGate struct {
	sync.Mutex
	waiting  chan struct{}
	released chan struct{}
	resume   chan struct{}
}

func (g *deletionDispatchGate) Lock() {
	close(g.waiting)
	g.Mutex.Lock()
}

func (g *deletionDispatchGate) Unlock() {
	g.Mutex.Unlock()
	close(g.released)
	<-g.resume
}

func (g *deletionDispatchGate) Send(context.Context, identity.ChatID, string) error {
	select {
	case <-g.released:
		return nil
	default:
		return fmt.Errorf("confirmation sent while dispatch locked")
	}
}

func TestCompleteDeletionSerializesWithDispatchThroughTransaction(t *testing.T) {
	for _, outcome := range []string{"commit", "rollback"} {
		t.Run(outcome, func(t *testing.T) {
			db := directInboxDeletionDB(t)
			if _, err := db.Exec(`INSERT INTO inbox_updates(update_id,payload) VALUES(1,'{"update_id":1,"callback_query":{"from":{"id":7}}}')`); err != nil {
				t.Fatal(err)
			}
			if outcome == "rollback" {
				if _, err := db.Exec(`CREATE TRIGGER fail_delete BEFORE DELETE ON users BEGIN SELECT RAISE(ABORT,'delete failed'); END`); err != nil {
					t.Fatal(err)
				}
			}
			gate := &deletionDispatchGate{waiting: make(chan struct{}), released: make(chan struct{}), resume: make(chan struct{})}
			resume := sync.OnceFunc(func() { close(gate.resume) })
			defer resume()
			svc, err := privacy.New(db, privacy.Options{DispatchLock: gate, Confirmation: gate})
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			gate.Mutex.Lock() // An inbox handler has already begun dispatch.
			type result struct {
				report privacy.Completion
				err    error
			}
			done := make(chan result, 1)
			go func() {
				report, err := svc.CompleteDeletion(ctx, "admin", 7)
				done <- result{report, err}
			}()
			select {
			case <-gate.waiting:
			case <-done:
				gate.Mutex.Unlock()
				t.Fatal("completion bypassed active dispatch")
			case <-ctx.Done():
				gate.Mutex.Unlock()
				t.Fatal(ctx.Err())
			}
			// A single-connection pool also detects transaction-before-lock
			// ordering, which could deadlock an active handler needing the DB.
			const state = `SELECT (SELECT count(*) FROM users WHERE id=7),payload FROM inbox_updates WHERE update_id=1`
			var users int
			var original string
			err = db.QueryRowContext(ctx, state).Scan(&users, &original)
			gate.Mutex.Unlock()
			if err != nil || users != 1 || original == `{"update_id":1}` {
				t.Fatalf("unexpected state before dispatch finished: users=%d err=%v", users, err)
			}
			select {
			case <-gate.released:
			case <-ctx.Done():
				t.Fatal("dispatch not released")
			}
			var payload string
			if err := db.QueryRowContext(ctx, state).Scan(&users, &payload); err != nil {
				t.Fatal(err)
			}
			resume()
			select {
			case got := <-done:
				if outcome == "rollback" {
					if got.err == nil || users != 1 || payload != original {
						t.Fatal("failed deletion did not roll back before dispatch resumed")
					}
				} else if got.err != nil || !got.report.ConfirmationSent || users != 0 || payload != `{"update_id":1}` {
					t.Fatalf("deletion or unlocked confirmation failed: err=%v confirmation=%v", got.err, got.report.ConfirmationError)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		})
	}
}
