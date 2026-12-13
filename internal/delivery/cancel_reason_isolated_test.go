package delivery_test

import (
	"context"
	"database/sql"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/delivery"
)

func TestCancellationReasonPersistsAfterRestart(t *testing.T) {
	db, err := sql.Open("turso", filepath.Join(t.TempDir(), "cancel.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	for _, q := range []string{
		`CREATE TABLE intents(id TEXT PRIMARY KEY,dedup_key TEXT,kind TEXT,state TEXT,send_started_at TEXT,blocking_intent_id TEXT,updated_at TEXT)`,
		`CREATE TABLE deliveries(id TEXT PRIMARY KEY,intent_id TEXT,state TEXT,diagnostic_version INTEGER,terminal_at TEXT,terminal_reason_code TEXT,terminal_description_version INTEGER,retry_disposition TEXT,claimed_by TEXT,claimed_until TEXT,next_attempt_at TEXT,updated_at TEXT)`,
		`CREATE TABLE announcement_recipients(intent_id TEXT,state TEXT,updated_at TEXT)`,
		`INSERT INTO intents(id,dedup_key,kind,state) VALUES('i','scheduled','start','pending')`,
		`INSERT INTO deliveries(id,intent_id,state) VALUES('d','i','pending')`,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := clock.NewFakeClock(now)
	sender := &fakeSender{}
	options := delivery.Options{Clock: clk, Sender: sender, Recipients: newFakeRecipients(1), Logger: slog.New(slog.DiscardHandler), Pacer: unlimitedPacer{}}
	if _, err := delivery.NewOutbox(db, options); err != nil {
		t.Fatal(err)
	}
	clk.Advance(time.Hour)
	restarted, err := delivery.NewOutbox(db, options)
	if err != nil {
		t.Fatal(err)
	}
	changed, err := restarted.Cancel(context.Background(), "scheduled")
	if err != nil || !changed {
		t.Fatalf("cancel=%v err=%v", changed, err)
	}
	var state, reason, retry string
	if err := db.QueryRow(`SELECT state,terminal_reason_code,retry_disposition FROM deliveries WHERE id='d'`).Scan(&state, &reason, &retry); err != nil {
		t.Fatal(err)
	}
	if state != "cancelled" || reason != "cancelled_at_dispatch" || retry != "not_retryable_before_send" {
		t.Fatalf("persisted cancellation=%s/%s/%s", state, reason, retry)
	}
	if sender.sentCount() != 0 {
		t.Fatal("cancelled delivery reached transport")
	}
}
