package delivery

import (
	"bytes"
	"context"
	"database/sql"
	"log/slog"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/logging"
)

// retrySourceFixture seeds a delivery whose durable send-start committed under
// the given source epoch while the activation record already names a different
// epoch, exactly the state left when a worker claims and starts after the
// cutover's recovery selection but before its activation transaction commits and
// bumps the epoch. A new-source duplicate is held behind that send.
func retrySourceFixture(t *testing.T, intentSource string, intentEpoch int64) (*Outbox, *sql.DB, time.Time) {
	t.Helper()
	outbox, db, now := activationFixture(t)
	stamp := now.Format(time.RFC3339)
	if _, err := db.Exec(`
INSERT INTO source_activation(id,source_id,activated_at,epoch) VALUES (1,'miyinvertor',?,2)`, stamp); err != nil {
		t.Fatalf("record activation: %v", err)
	}
	insertTransitionIntent(t, db, now, transitionIntent{
		id: "i1", key: "old-1", state: "sending", source: intentSource, epoch: intentEpoch,
		claimedBy: "delivery-worker",
	})
	if _, err := db.Exec(`UPDATE intents SET send_started_at=? WHERE id='i1'`, stamp); err != nil {
		t.Fatalf("record send start: %v", err)
	}
	if _, err := db.Exec(`
INSERT INTO delivery_attempts(id,delivery_id,attempt,started_at,outcome)
VALUES ('attempt-1','delivery-i1',1,?,'in_flight')`, stamp); err != nil {
		t.Fatalf("insert in-flight attempt: %v", err)
	}
	insertHeldDuplicate(t, db, now, "i1")
	if _, err := db.Exec(`UPDATE intents SET source_id='miyinvertor', source_epoch=2 WHERE id='i-held'`); err != nil {
		t.Fatalf("mark held duplicate as current-source work: %v", err)
	}
	return outbox, db, now
}

// TestRetryAfterSourceActivationSettlesStaleSource covers the reviewer finding:
// a previous-source send whose durable send-start committed before the
// activation transaction, but whose claim was taken after recovery's selection,
// returns a provably undelivered error afterwards. The retry transaction must
// not requeue work that can no longer pass the send-start gate, because the
// duplicate held behind it would stay blocked until a stale retry became due.
// The retry is settled cancelled instead and the held duplicate is released.
func TestRetryAfterSourceActivationSettlesStaleSource(t *testing.T) {
	outbox, db, _ := retrySourceFixture(t, "ranok", 1)

	item := claimed{DeliveryID: "delivery-i1", IntentID: "i1", Key: "old-1", ClaimToken: "delivery-worker"}
	state, err := outbox.finishRetry(context.Background(), item, 1, ClassRateLimited, 0, 30*time.Second)
	if err != nil {
		t.Fatalf("settle stale retry: %v", err)
	}
	if state != "cancelled" {
		t.Fatalf("retry state = %q, want cancelled for a superseded source epoch", state)
	}

	intent, deliveryState := recoveryState(t, db, "old-1")
	if intent != "cancelled" || deliveryState != "cancelled" {
		t.Fatalf("states = %s/%s, want cancelled/cancelled", intent, deliveryState)
	}
	_, started := intentStateOf(t, db, "i1")
	if started.Valid {
		t.Fatalf("send_started_at = %q, want cleared for a settled undelivered attempt", started.String)
	}
	var outcome string
	var finished sql.NullString
	if err := db.QueryRow(`SELECT outcome, finished_at FROM delivery_attempts WHERE id='attempt-1'`).
		Scan(&outcome, &finished); err != nil {
		t.Fatalf("read attempt: %v", err)
	}
	if outcome != "undelivered" || !finished.Valid {
		t.Fatalf("attempt = %q finished=%v, want the closed undelivered attempt", outcome, finished.Valid)
	}
	var reason, retry string
	var terminalAttempt, version int
	if err := db.QueryRow(`SELECT terminal_reason_code,retry_disposition,terminal_attempt,diagnostic_version FROM deliveries WHERE id='delivery-i1'`).Scan(&reason, &retry, &terminalAttempt, &version); err != nil {
		t.Fatal(err)
	}
	if reason != "source_epoch_changed" || retry != "no_retry_known_failure" || terminalAttempt != 1 || version != 1 {
		t.Fatalf("stale retry facts = %s/%s/%d/%d", reason, retry, terminalAttempt, version)
	}
	var claimedBy sql.NullString
	var next sql.NullString
	if err := db.QueryRow(`SELECT claimed_by, next_attempt_at FROM deliveries WHERE id='delivery-i1'`).
		Scan(&claimedBy, &next); err != nil {
		t.Fatalf("read delivery: %v", err)
	}
	if claimedBy.Valid || next.Valid {
		t.Fatalf("delivery claim=%v next_attempt_at=%v, want both cleared", claimedBy.Valid, next.Valid)
	}
	if held, blocking := recoveryHeld(t, db); held != "pending" || blocking.Valid {
		t.Fatalf("held duplicate = %q blocking=%v, want released pending work", held, blocking.Valid)
	}
	if intentState, deliveryState := recoveryState(t, db, "held-new"); intentState != "pending" || deliveryState != "pending" {
		t.Fatalf("held rows = %s/%s, want pending/pending", intentState, deliveryState)
	}

	// A settled row is no longer dispatchable for this user.
	if _, err := outbox.ProcessOnce(context.Background()); err != nil {
		t.Fatalf("process after settlement: %v", err)
	}
}

// TestStaleSourceRetryForwardsCancellationNotSkip pins the record that matches
// the committed outcome: a stale-source retry settles the delivery cancelled,
// so it forwards one cancellation record and never a terminal-skip record.
func TestStaleSourceRetryForwardsCancellationNotSkip(t *testing.T) {
	outbox, _, _ := retrySourceFixture(t, "ranok", 1)
	var logs bytes.Buffer
	outbox.log = slog.New(slog.NewTextHandler(&logs, nil))

	item := claimed{DeliveryID: "delivery-i1", IntentID: "i1", Key: "old-1", ClaimToken: "delivery-worker"}
	if _, err := outbox.finishRetry(context.Background(), item, 1, ClassRateLimited, 0, 30*time.Second); err != nil {
		t.Fatalf("settle stale retry: %v", err)
	}

	logged := strings.TrimSpace(logs.String())
	if got := strings.Count(logged, logging.MsgDeliveryCancellation); got != 1 {
		t.Fatalf("cancellation entries = %d, want 1:\n%s", got, logged)
	}
	if strings.Contains(logged, logging.MsgDeliveryTerminalSkip) {
		t.Fatalf("stale-source settlement emitted a terminal skip:\n%s", logged)
	}
	for _, required := range []string{
		"attempt=1", "delivery_state=cancelled", "reason=source_epoch_changed",
	} {
		if !strings.Contains(logged, required) {
			t.Fatalf("cancellation record missing %q:\n%s", required, logged)
		}
	}
}

// TestRetryAtCurrentEpochRemainsPending is the control: the same transaction
// still schedules an ordinary same-source retry and leaves the duplicate held
// behind the still-open attempt.
func TestRetryAtCurrentEpochRemainsPending(t *testing.T) {
	outbox, db, _ := retrySourceFixture(t, "miyinvertor", 2)

	item := claimed{DeliveryID: "delivery-i1", IntentID: "i1", Key: "old-1", ClaimToken: "delivery-worker"}
	state, err := outbox.finishRetry(context.Background(), item, 1, ClassRateLimited, 0, 30*time.Second)
	if err != nil {
		t.Fatalf("commit retry: %v", err)
	}
	if state != "pending" {
		t.Fatalf("retry state = %q, want pending at the current epoch", state)
	}
	intent, deliveryState := recoveryState(t, db, "old-1")
	if intent != "pending" || deliveryState != "pending" {
		t.Fatalf("states = %s/%s, want pending/pending", intent, deliveryState)
	}
	if _, started := intentStateOf(t, db, "i1"); started.Valid {
		t.Fatalf("send_started_at = %q, want cleared so the retry re-authorises", started.String)
	}
	var next sql.NullString
	if err := db.QueryRow(`SELECT next_attempt_at FROM deliveries WHERE id='delivery-i1'`).Scan(&next); err != nil {
		t.Fatalf("read next_attempt_at: %v", err)
	}
	if !next.Valid || next.String == "" {
		t.Fatal("next_attempt_at was not scheduled for the retry")
	}
	if held, blocking := recoveryHeld(t, db); held != "held" || !blocking.Valid || blocking.String != "i1" {
		t.Fatalf("held duplicate = %q blocking=%v, want held behind the pending retry", held, blocking.Valid)
	}
}

// TestRetryAfterLostClaimKeepsSettledOutcome keeps the claim-lost contract: a
// retry transaction that finds the claim already settled reports the recorded
// outcome and leaves the delivery, its states, and its held duplicate untouched,
// even when the intent's epoch is also stale.
func TestRetryAfterLostClaimKeepsSettledOutcome(t *testing.T) {
	outbox, db, _ := retrySourceFixture(t, "ranok", 1)
	if _, err := db.Exec(`
UPDATE deliveries SET state='uncertain', claimed_by=NULL, claimed_until=NULL WHERE id='delivery-i1'`); err != nil {
		t.Fatalf("settle delivery as recovery would: %v", err)
	}
	if _, err := db.Exec(`UPDATE intents SET state='uncertain' WHERE id='i1'`); err != nil {
		t.Fatalf("settle intent as recovery would: %v", err)
	}

	item := claimed{DeliveryID: "delivery-i1", IntentID: "i1", Key: "old-1", ClaimToken: "delivery-worker"}
	state, err := outbox.finishRetry(context.Background(), item, 1, ClassRateLimited, 0, 30*time.Second)
	if err != nil {
		t.Fatalf("finish retry after lost claim: %v", err)
	}
	if state != "uncertain" {
		t.Fatalf("retry state = %q, want the recorded uncertain outcome", state)
	}
	if intent, deliveryState := recoveryState(t, db, "old-1"); intent != "uncertain" || deliveryState != "uncertain" {
		t.Fatalf("states = %s/%s, want the recorded uncertain outcome untouched", intent, deliveryState)
	}
	if held, blocking := recoveryHeld(t, db); held != "held" || !blocking.Valid || blocking.String != "i1" {
		t.Fatalf("held duplicate = %q blocking=%v, want it untouched", held, blocking.Valid)
	}
}
