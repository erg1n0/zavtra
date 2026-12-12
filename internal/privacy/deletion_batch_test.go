package privacy_test

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/delivery"
	"energy-mk/internal/identity"
	"energy-mk/internal/privacy"
	"energy-mk/internal/store"
)

func TestRequestDeletionBatchesAndRecordsOnlyEligibleDeliveries(t *testing.T) {
	f := newFixture(t)
	f.addUser(t, 7)
	now := f.clock.Now().UTC().Format(time.RFC3339Nano)
	if _, err := f.db.Exec(`UPDATE intents SET send_started_at=? WHERE id='intent-7'`, now); err != nil {
		t.Fatal(err)
	}
	const additional = 101
	for n := 0; n < additional; n++ {
		intentID := fmt.Sprintf("intent-batch-%03d", n)
		deliveryID := fmt.Sprintf("delivery-batch-%03d", n)
		if _, err := f.db.Exec(`INSERT INTO intents(id,dedup_key,user_id,profile_id,kind,payload,not_before,expires_at,created_at,updated_at)
VALUES(?,?,7,'profile-7','prewarning','{}',?,?,?,?)`, intentID, "key-"+intentID, now, now, now, now); err != nil {
			t.Fatal(err)
		}
		if _, err := f.db.Exec(`INSERT INTO deliveries(id,intent_id,user_id,chat_id,state,created_at,updated_at)
VALUES(?,?,7,700,'pending',?,?)`, deliveryID, intentID, now, now); err != nil {
			t.Fatal(err)
		}
	}
	// These terminal outcomes are never deletion cancellations.
	if _, err := f.db.Exec(`UPDATE deliveries SET state='uncertain' WHERE id='delivery-batch-000'`); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.Exec(`UPDATE intents SET state='uncertain' WHERE id='intent-batch-000'`); err != nil {
		t.Fatal(err)
	}

	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	svc, err := privacy.New(f.db, privacy.Options{Clock: f.clock, Logger: logger,
		// Production wires the app's redacting handler; this test proves the
		// per-row emission contract itself.
		EmitDecision: func(ctx context.Context, db *sql.DB, changes []store.TerminalChange, kind string) {
			delivery.EmitCommittedDecisions(ctx, logger, db, changes, kind, 0, delivery.ClassPermanent, "")
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.RequestDeletion(context.Background(), identity.UserID(7)); err != nil {
		t.Fatalf("request deletion: %v", err)
	}
	if got := f.count(t, `SELECT COUNT(*) FROM deliveries WHERE user_id=7 AND state='cancelled'`); got != additional-1 {
		t.Fatalf("cancelled deliveries = %d, want %d", got, additional-1)
	}
	if got := f.count(t, `SELECT COUNT(*) FROM deliveries WHERE id='delivery-7' AND state='pending'`); got != 1 {
		t.Fatal("send-started delivery was canceled")
	}
	if got := f.count(t, `SELECT COUNT(*) FROM deliveries WHERE id='delivery-batch-000' AND state='uncertain'`); got != 1 {
		t.Fatal("uncertain delivery was changed")
	}
	if got := f.count(t, `SELECT COUNT(*) FROM deliveries WHERE user_id=7 AND state='cancelled' AND terminal_reason_code='deletion_requested' AND diagnostic_version=1`); got != additional-1 {
		t.Fatalf("diagnostic cancellations = %d, want %d", got, additional-1)
	}
	if got := strings.Count(logs.String(), "delivery terminal cancellation"); got != additional-1 {
		t.Fatalf("cancellation records = %d, want %d", got, additional-1)
	}
}
