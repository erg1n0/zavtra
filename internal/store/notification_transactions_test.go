package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"
)

func terminalFixture(t *testing.T, n int) (*sql.DB, time.Time) {
	t.Helper()
	ctx := context.Background()
	db, err := Open(ctx, filepath.Join(t.TempDir(), "terminal.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	if _, err = db.Exec(`INSERT INTO users(id,chat_id,created_at,updated_at) VALUES(1,2,'now','now')`); err != nil {
		t.Fatal(err)
	}
	for j := range n {
		id := fmt.Sprint(j)
		err = WithTx(ctx, db, func(tx *sql.Tx) error {
			_, e := InsertPlannedIntentTx(ctx, tx, id, FrozenIntent{IntentID: "i" + id, DeliveryID: "d" + id, UserID: 1, ChatID: 2, Kind: "announcement", Payload: "{}", NotBefore: now.Format(time.RFC3339), ExpiresAt: now.Add(time.Hour).Format(time.RFC3339), CreatedAt: now.Format(time.RFC3339)}, PlannedFacts{PlannedAt: now, Trigger: TriggerAnnouncementDispatch, Basis: BasisDispatchNow, TriggerAt: now})
			return e
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	return db, now
}

func TestTerminalTransactionMetadataFailureRollsBack(t *testing.T) {
	db, now := terminalFixture(t, 1)
	_, err := db.Exec(`CREATE TRIGGER reject_terminal BEFORE UPDATE OF terminal_reason_code ON deliveries BEGIN SELECT RAISE(ABORT,'injected metadata fault'); END`)
	if err != nil {
		t.Fatal(err)
	}
	got, err := SettleNotifications(context.Background(), db, []TerminalTransition{{DeliveryID: "d0", FromState: "pending", State: "cancelled", Reason: "notifications_disabled", Retry: "not_retryable_before_send", At: now}}, nil)
	if err == nil || len(got) != 0 {
		t.Fatalf("result %v error %v", got, err)
	}
	var state string
	if err = db.QueryRow(`SELECT state FROM intents WHERE id='i0'`).Scan(&state); err != nil || state != "pending" {
		t.Fatalf("intent %s %v", state, err)
	}
}

func TestTerminalTransactionLostClaimAndBoundedActualResults(t *testing.T) {
	db, now := terminalFixture(t, 3)
	if _, err := db.Exec(`UPDATE deliveries SET state='in_flight',claimed_by='owner' WHERE id='d0'`); err != nil {
		t.Fatal(err)
	}
	calls := 0
	effect := func(ctx context.Context, tx *sql.Tx, row TerminalChange) error { calls++; return nil }
	changes := []TerminalTransition{{DeliveryID: "d0", FromState: "in_flight", ClaimToken: "lost", State: "uncertain", Reason: "restart_unknown", Retry: "no_retry_possible_acceptance", At: now}, {DeliveryID: "d1", FromState: "pending", State: "cancelled", Reason: "notifications_disabled", Retry: "not_retryable_before_send", At: now}}
	got, err := SettleNotifications(context.Background(), db, changes, effect)
	if err != nil || len(got) != 1 || got[0].DeliveryID != "d1" || calls != 1 {
		t.Fatalf("changes %v calls %d error %v", got, calls, err)
	}
	got, err = SettleNotifications(context.Background(), db, changes, effect)
	if err != nil || len(got) != 0 || calls != 1 {
		t.Fatalf("duplicate %v calls %d error %v", got, calls, err)
	}
	_, err = SettleNotifications(context.Background(), db, make([]TerminalTransition, 101), nil)
	if err == nil {
		t.Fatal("oversized transaction accepted")
	}
	injected := errors.New("batch failure")
	got, err = SettleNotifications(context.Background(), db, []TerminalTransition{{DeliveryID: "d2", FromState: "pending", State: "cancelled", Reason: "notifications_disabled", Retry: "not_retryable_before_send", At: now}}, func(context.Context, *sql.Tx, TerminalChange) error { return injected })
	if !errors.Is(err, injected) || len(got) != 0 {
		t.Fatalf("effect rollback %v %v", got, err)
	}
	var state string
	if err = db.QueryRow(`SELECT state FROM deliveries WHERE id='d2'`).Scan(&state); err != nil || state != "pending" {
		t.Fatalf("rollback state %s %v", state, err)
	}
}

func TestAttemptTransactionClaimAndClosure(t *testing.T) {
	db, now := terminalFixture(t, 1)
	ctx := context.Background()
	if _, err := db.Exec(`UPDATE deliveries SET state='in_flight',claimed_by='owner' WHERE id='d0'; INSERT INTO delivery_attempts(id,delivery_id,attempt,started_at,outcome) VALUES('a','d0',1,'now','in_flight')`); err != nil {
		t.Fatal(err)
	}
	facts := AttemptClosure{Number: 1, Outcome: "undelivered", Facts: AttemptFacts{Stage: "response", Class: "api_rejection", Transmission: "response_received", Retry: "retry_scheduled", APIStatus: 429}}
	record := func(token string) (bool, error) {
		var changed bool
		err := WithTx(ctx, db, func(tx *sql.Tx) error {
			var err error
			changed, err = RecordNotificationAttemptTx(ctx, tx, "d0", token, facts, now, now.Add(time.Minute))
			return err
		})
		return changed, err
	}
	if changed, err := record("lost"); err != nil || changed {
		t.Fatalf("lost claim %v %v", changed, err)
	}
	if changed, err := record("owner"); err != nil || !changed {
		t.Fatalf("record %v %v", changed, err)
	}
	if changed, err := record("owner"); err != nil || changed {
		t.Fatalf("duplicate %v %v", changed, err)
	}
	var state, claim string
	if err := db.QueryRow(`SELECT state,claimed_by FROM deliveries WHERE id='d0'`).Scan(&state, &claim); err != nil || state != "in_flight" || claim != "owner" {
		t.Fatalf("protected %s %s %v", state, claim, err)
	}
}
