package delivery_test

import (
	"context"
	"testing"
	"time"

	"energy-mk/internal/identity"
)

// TestRestartBetweenLegacyRecoveryAndActivation covers task 6.2's cutover
// durability boundary: a process commits the legacy in-flight recovery and then
// dies before the activation transaction. The next process must not recover the
// already-terminal attempts a second time, must still activate, and must keep
// every recorded outcome. A third process finds the activation current and does
// nothing.
func TestRestartBetweenLegacyRecoveryAndActivation(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
	f.enqueue(t, "legacy-inflight", 7, nil)
	f.enqueue(t, "old-pending", 7, nil)

	// The legacy protocol claimed before contacting Telegram: processing
	// intent, in-flight delivery, no send-start marker.
	if _, err := f.db.Exec(`
UPDATE intents SET state='processing', source_id='', source_epoch=0, send_started_at=NULL
WHERE dedup_key='legacy-inflight'`); err != nil {
		t.Fatalf("mark legacy intent: %v", err)
	}
	if _, err := f.db.Exec(`
UPDATE deliveries SET state='in_flight', claimed_by='legacy-worker', claimed_until=?
WHERE intent_id=(SELECT id FROM intents WHERE dedup_key='legacy-inflight')`,
		f.clock.Now().Add(time.Minute).Format(time.RFC3339)); err != nil {
		t.Fatalf("mark legacy delivery: %v", err)
	}
	if _, err := f.db.Exec(`UPDATE intents SET source_id='ranok', source_epoch=0 WHERE dedup_key='old-pending'`); err != nil {
		t.Fatalf("mark previous-source intent: %v", err)
	}
	futureCandidate(t, f, "held-behind-legacy", 7)
	holdIntentBehind(t, f.db, "held-behind-legacy", "legacy-inflight")

	// First process: recovery commits, then it stops before activation.
	first := f.restart(t)
	recovered, err := first.Recover(context.Background())
	if err != nil {
		t.Fatalf("first recovery: %v", err)
	}
	if recovered != 1 {
		t.Fatalf("first recovery = %d, want 1", recovered)
	}
	var activationCount int
	if err := f.db.QueryRow(`SELECT COUNT(*) FROM source_activation`).Scan(&activationCount); err != nil {
		t.Fatalf("count activation rows: %v", err)
	}
	if activationCount != 0 {
		t.Fatalf("activation rows after recovery = %d, want 0 (crash before activation)", activationCount)
	}
	if intent, deliveryState := deliveryState(t, f.db, "legacy-inflight"); intent != "uncertain" || deliveryState != "uncertain" {
		t.Fatalf("legacy rows = %s/%s, want uncertain/uncertain", intent, deliveryState)
	}
	if intent, deliveryState := deliveryState(t, f.db, "old-pending"); intent != "pending" || deliveryState != "pending" {
		t.Fatalf("old-pending rows = %s/%s, want still pending before activation", intent, deliveryState)
	}
	// The recovery transaction is the one that resolves a held duplicate.
	if state, _ := heldPointer(t, f.db, "held-behind-legacy"); state != "skipped" {
		t.Fatalf("held candidate after recovery = %q, want skipped", state)
	}

	// Second process: the cutover reruns its own recovery, which must find
	// nothing left to recover, then activates.
	second := f.restart(t)
	result, err := second.ActivateSource(context.Background(), "miyinvertor")
	if err != nil {
		t.Fatalf("activation after restart: %v", err)
	}
	if !result.Changed || result.Recovered != 0 || result.Cancelled != 1 {
		t.Fatalf("activation result = %+v, want changed, zero recovered, one cancellation", result)
	}
	if result.Epoch != 1 {
		t.Fatalf("activation epoch = %d, want 1", result.Epoch)
	}

	var source string
	var epoch int64
	if err := f.db.QueryRow(`SELECT source_id, epoch FROM source_activation WHERE id=1`).Scan(&source, &epoch); err != nil {
		t.Fatalf("read activation: %v", err)
	}
	if source != "miyinvertor" || epoch != 1 {
		t.Fatalf("activation = %s epoch %d, want miyinvertor epoch 1", source, epoch)
	}
	if intent, deliveryState := deliveryState(t, f.db, "legacy-inflight"); intent != "uncertain" || deliveryState != "uncertain" {
		t.Fatalf("legacy rows after activation = %s/%s, want uncertain/uncertain", intent, deliveryState)
	}
	if intent, deliveryState := deliveryState(t, f.db, "old-pending"); intent != "cancelled" || deliveryState != "cancelled" {
		t.Fatalf("old-pending rows after activation = %s/%s, want cancelled/cancelled", intent, deliveryState)
	}
	if state, _ := heldPointer(t, f.db, "held-behind-legacy"); state != "skipped" {
		t.Fatalf("held candidate after activation = %q, want skipped", state)
	}
	// Recovery ran exactly once: one closed attempt row, never duplicated.
	var attempts, open int
	if err := f.db.QueryRow(`
SELECT COUNT(*), COALESCE(SUM(CASE WHEN finished_at IS NULL OR outcome <> 'uncertain' THEN 1 ELSE 0 END),0)
FROM delivery_attempts WHERE delivery_id=(
 SELECT id FROM deliveries WHERE intent_id=(SELECT id FROM intents WHERE dedup_key='legacy-inflight'))`).
		Scan(&attempts, &open); err != nil {
		t.Fatalf("read recovery attempts: %v", err)
	}
	if attempts != 1 || open != 0 {
		t.Fatalf("recovery attempts = %d (non-terminal %d), want one closed uncertain attempt", attempts, open)
	}
	mustProcess(t, second)
	if f.sender.sentCount() != 0 {
		t.Fatalf("sender calls after the switch = %d, want none", f.sender.sentCount())
	}

	// Third process: activation is current, the whole cutover is a no-op.
	third := f.restart(t)
	again, err := third.ActivateSource(context.Background(), "miyinvertor")
	if err != nil {
		t.Fatalf("rerun activation: %v", err)
	}
	if again.Changed || again.Recovered != 0 || again.Cancelled != 0 {
		t.Fatalf("rerun result = %+v, want an idempotent no-op", again)
	}
}
