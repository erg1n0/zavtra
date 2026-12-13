package delivery

import (
	"context"
	"database/sql"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"energy-mk/internal/clock"
)

// A later chunk failure must not undo the durable suppression gate or replay
// any already-terminal acceptance while cleanup resumes in a new outbox.
func TestBlockedCleanupResumesHeldAndPendingAfterRestart(t *testing.T) {
	db, err := sql.Open("turso", filepath.Join(t.TempDir(), "blocked.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	for _, q := range []string{
		`CREATE TABLE users(id INTEGER PRIMARY KEY,blocked INTEGER,updated_at TEXT)`,
		`INSERT INTO users(id,blocked) VALUES(7,0)`,
		`CREATE TABLE notification_reason_catalogue(code TEXT,description_version INTEGER,description TEXT)`,
		`INSERT INTO notification_reason_catalogue VALUES('recipient_blocked',1,'Recipient blocked')`,
		`CREATE TABLE intents(id TEXT PRIMARY KEY,dedup_key TEXT,profile_id TEXT,kind TEXT,payload TEXT,not_before TEXT DEFAULT '2026-01-01T00:00:00Z',expires_at TEXT DEFAULT '2027-01-01T00:00:00Z',source_id TEXT,source_epoch INTEGER,created_at TEXT,state TEXT,send_started_at TEXT,updated_at TEXT)`,
		`CREATE TABLE deliveries(id TEXT PRIMARY KEY,intent_id TEXT,user_id INTEGER,chat_id INTEGER,state TEXT,diagnostic_version INTEGER,terminal_at TEXT,terminal_reason_code TEXT,terminal_description_version INTEGER,terminal_attempt INTEGER,retry_disposition TEXT,claimed_by TEXT,claimed_until TEXT,next_attempt_at TEXT,telegram_message_id INTEGER,sent_at TEXT,updated_at TEXT)`,
		`CREATE TABLE announcement_recipients(intent_id TEXT,user_id INTEGER,state TEXT,updated_at TEXT)`,
		`WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n<201) INSERT INTO intents(id,dedup_key,kind,payload,source_epoch,state) SELECT printf('%03d',n),printf('key-%03d',n),'start','{}',0,CASE WHEN n=201 THEN 'held' ELSE 'pending' END FROM seq`,
		`INSERT INTO deliveries(id,intent_id,user_id,chat_id,state) SELECT id,id,7,7,'pending' FROM intents`,
		`INSERT INTO intents(id,state,send_started_at) VALUES('origin','sending','now')`,
		`INSERT INTO deliveries(id,intent_id,user_id,state,claimed_by) VALUES('origin','origin',7,'in_flight','worker')`,
		`INSERT INTO intents(id,state) VALUES('accepted','sent'),('ambiguous','uncertain')`,
		`INSERT INTO deliveries(id,intent_id,user_id,state) VALUES('accepted','accepted',7,'sent'),('ambiguous','ambiguous',7,'uncertain')`,
		`CREATE TRIGGER fail_second_chunk BEFORE UPDATE ON deliveries WHEN NEW.state='blocked' AND (SELECT count(*) FROM deliveries WHERE state='blocked')>=101 BEGIN SELECT RAISE(ABORT,'injected'); END`,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	now := clock.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	first := &Outbox{db: db, clock: now, log: slog.New(slog.DiscardHandler)}
	if err := first.finishBlocked(context.Background(), claimed{DeliveryID: "origin", IntentID: "origin", UserID: 7, ClaimToken: "worker", Key: "origin"}, 0, ClassRecipientBlocked); err == nil {
		t.Fatal("cleanup failure was not returned")
	}
	var recipientBlocked int
	if err := db.QueryRow(`SELECT blocked FROM users WHERE id=7`).Scan(&recipientBlocked); err != nil || recipientBlocked != 1 {
		t.Fatalf("durable recipient block=%d err=%v", recipientBlocked, err)
	}
	var blocked, remaining int
	if err := db.QueryRow(`SELECT (SELECT count(*) FROM deliveries WHERE state='blocked'),(SELECT count(*) FROM deliveries WHERE state='pending')`).Scan(&blocked, &remaining); err != nil || blocked != 101 || remaining != 101 {
		t.Fatalf("first chunk=%d remaining=%d err=%v", blocked, remaining, err)
	}
	if _, ok, err := first.claim(context.Background()); err != nil || ok {
		t.Fatalf("blocked work claimable=%v err=%v", ok, err)
	}
	if err := first.ReengageRecipient(context.Background(), 7); err == nil {
		t.Fatal("reengagement succeeded despite failed cleanup")
	}
	if err := db.QueryRow(`SELECT blocked FROM users WHERE id=7`).Scan(&recipientBlocked); err != nil || recipientBlocked != 1 {
		t.Fatalf("recipient block after failed reengagement=%d err=%v", recipientBlocked, err)
	}
	if _, err := db.Exec(`DROP TRIGGER fail_second_chunk`); err != nil {
		t.Fatal(err)
	}
	restarted := &Outbox{db: db, clock: now, log: slog.New(slog.DiscardHandler)}
	if err := restarted.ReengageRecipient(context.Background(), 7); err != nil {
		t.Fatal(err)
	}
	if err := restarted.ReengageRecipient(context.Background(), 7); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT count(*) FROM deliveries d JOIN intents i ON i.id=d.intent_id WHERE d.state='blocked' AND i.state='blocked' AND d.terminal_reason_code='recipient_blocked'`).Scan(&blocked); err != nil || blocked != 202 {
		t.Fatalf("blocked deliveries=%d err=%v", blocked, err)
	}
	var preserved int
	if err := db.QueryRow(`SELECT count(*) FROM deliveries WHERE (id='accepted' AND state='sent') OR (id='ambiguous' AND state='uncertain')`).Scan(&preserved); err != nil || preserved != 2 {
		t.Fatalf("terminal outcomes preserved=%d err=%v", preserved, err)
	}
	for _, q := range []string{
		`INSERT INTO intents(id,dedup_key,kind,payload,source_epoch,state) VALUES('new','new','start','{}',0,'pending')`,
		`INSERT INTO deliveries(id,intent_id,user_id,chat_id,state) VALUES('new','new',7,7,'pending')`,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	if err := restarted.cleanupBlockedRecipient(context.Background(), 7, now.Now()); err != nil {
		t.Fatal(err)
	}
	var state string
	if err := db.QueryRow(`SELECT state FROM deliveries WHERE id='new'`).Scan(&state); err != nil || state != "pending" {
		t.Fatalf("post-reengagement delivery state=%s err=%v", state, err)
	}
	if item, ok, err := restarted.claim(context.Background()); err != nil || !ok || item.DeliveryID != "new" {
		t.Fatalf("post-reengagement claim=%q ok=%v err=%v", item.DeliveryID, ok, err)
	}
}
