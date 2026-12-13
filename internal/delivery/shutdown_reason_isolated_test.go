package delivery_test

import (
	"context"
	"database/sql"
	"log/slog"
	"path/filepath"
	"testing"

	"energy-mk/internal/delivery"
)

func TestShutdownCancellationReasonsPersistWithoutMigrations(t *testing.T) {
	db, err := sql.Open("turso", filepath.Join(t.TempDir(), "shutdown.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	for _, q := range []string{
		`CREATE TABLE intents(id TEXT PRIMARY KEY,dedup_key TEXT,kind TEXT,state TEXT,send_started_at TEXT,blocking_intent_id TEXT,updated_at TEXT)`,
		`CREATE TABLE deliveries(id TEXT PRIMARY KEY,intent_id TEXT,state TEXT,diagnostic_version INTEGER,terminal_at TEXT,terminal_reason_code TEXT,terminal_description_version INTEGER,retry_disposition TEXT,claimed_by TEXT,claimed_until TEXT,updated_at TEXT)`,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	group := "digest-group|shutdown-test"
	for i := range 2 {
		id := string(rune('a' + i))
		if _, err := db.Exec(`INSERT INTO intents(id,dedup_key,kind,state) VALUES(?,?, 'digest','pending')`, id, frozenKey(group, 2, i)); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`INSERT INTO deliveries(id,intent_id,state) VALUES(?,?,'pending')`, id, id); err != nil {
			t.Fatal(err)
		}
	}
	outbox, err := delivery.NewOutbox(db, delivery.Options{Sender: &fakeSender{}, Recipients: newFakeRecipients(1), Logger: slog.New(slog.DiscardHandler), Pacer: unlimitedPacer{}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := outbox.CancelShutdownContinuations(ctx); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := db.QueryRow(`SELECT count(*) FROM deliveries WHERE state='cancelled' AND terminal_reason_code='shutdown' AND retry_disposition='not_retryable_before_send'`).Scan(&count); err != nil || count != 2 {
		t.Fatalf("persisted shutdown cancellations=%d err=%v", count, err)
	}
}
