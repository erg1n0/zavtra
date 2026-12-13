package delivery_test

import (
	"context"
	"database/sql"
	"log/slog"
	"path/filepath"
	"testing"

	"energy-mk/internal/delivery"
)

// A failure at the second transaction must leave the first 100 settlements
// committed, and the next cancellation must resume without changing outcomes.
func TestFanoutCancelResumesAfterFirstHundred(t *testing.T) {
	db, err := sql.Open("turso", filepath.Join(t.TempDir(), "fanout.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	for _, q := range []string{
		`CREATE TABLE notification_reason_catalogue(code TEXT,description_version INTEGER,description TEXT)`,
		`INSERT INTO notification_reason_catalogue VALUES('announcement_cancelled',1,'Announcement cancelled')`,
		`CREATE TABLE intents(id TEXT PRIMARY KEY,state TEXT,send_started_at TEXT,updated_at TEXT)`,
		`CREATE TABLE deliveries(id TEXT PRIMARY KEY,intent_id TEXT,state TEXT,diagnostic_version INTEGER,terminal_at TEXT,terminal_reason_code TEXT,terminal_description_version INTEGER,terminal_attempt INTEGER,retry_disposition TEXT,claimed_by TEXT,claimed_until TEXT,next_attempt_at TEXT,telegram_message_id INTEGER,sent_at TEXT,updated_at TEXT)`,
		`CREATE TABLE announcement_recipients(announcement_id TEXT,intent_id TEXT,state TEXT,updated_at TEXT)`,
		`WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n<201) INSERT INTO intents(id,state) SELECT printf('%03d',n),'pending' FROM seq`,
		`INSERT INTO deliveries(id,intent_id,state) SELECT id,id,'pending' FROM intents`,
		`INSERT INTO announcement_recipients(announcement_id,intent_id,state) SELECT 'a',id,'pending' FROM intents`,
		`CREATE TRIGGER fail_second_chunk BEFORE UPDATE ON deliveries WHEN NEW.state='cancelled' AND (SELECT count(*) FROM deliveries WHERE state='cancelled')>=100 BEGIN SELECT RAISE(ABORT,'injected'); END`,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	fanout, err := delivery.NewFanout(db, delivery.FanoutOptions{Recipients: newFakeRecipients(), Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	count, err := fanout.Cancel(context.Background(), "a")
	if err == nil || count != 100 {
		t.Fatalf("first cancellation count=%d err=%v", count, err)
	}
	if _, err := db.Exec(`DROP TRIGGER fail_second_chunk`); err != nil {
		t.Fatal(err)
	}
	count, err = fanout.Cancel(context.Background(), "a")
	if err != nil || count != 101 {
		t.Fatalf("resumed cancellation count=%d err=%v", count, err)
	}
	var cancelled int
	if err := db.QueryRow(`SELECT count(*) FROM deliveries d JOIN intents i ON i.id=d.intent_id JOIN announcement_recipients a ON a.intent_id=i.id WHERE d.state='cancelled' AND d.terminal_reason_code='announcement_cancelled' AND i.state='cancelled' AND a.state='cancelled'`).Scan(&cancelled); err != nil || cancelled != 201 {
		t.Fatalf("persisted cancellations=%d err=%v", cancelled, err)
	}
}
