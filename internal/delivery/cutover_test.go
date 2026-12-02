package delivery_test

import (
	"context"
	"testing"
	"time"

	"energy-mk/internal/identity"
)

// TestActivateSourceRecoversLegacyBeforeCancelling covers task 5.1's delivery
// half: a pre-migration claimed attempt (in_flight delivery plus processing
// intent with no send-start marker) becomes terminal uncertain before the
// activation transaction cancels previous-source pending work, and a restart
// that reruns the cutover is a no-op.
func TestActivateSourceRecoversLegacyBeforeCancelling(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
	f.enqueue(t, "legacy-inflight", 7, nil)
	f.enqueue(t, "old-pending", 7, nil)

	// The legacy protocol claimed the rows before contacting Telegram.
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

	result, err := f.outbox.ActivateSource(context.Background(), "miyinvertor")
	if err != nil {
		t.Fatalf("activate: %v", err)
	}
	if !result.Changed || result.Recovered != 1 || result.Cancelled != 1 {
		t.Fatalf("activation result = %+v, want changed with one recovered legacy attempt and one cancellation", result)
	}
	if intent, deliveryState := deliveryState(t, f.db, "legacy-inflight"); intent != "uncertain" || deliveryState != "uncertain" {
		t.Fatalf("legacy rows = %s/%s, want uncertain/uncertain before any cancellation", intent, deliveryState)
	}
	if intent, deliveryState := deliveryState(t, f.db, "old-pending"); intent != "cancelled" || deliveryState != "cancelled" {
		t.Fatalf("pending rows = %s/%s, want cancelled/cancelled", intent, deliveryState)
	}
	mustProcess(t, f.outbox)
	if f.sender.sentCount() != 0 {
		t.Fatalf("sender calls = %d, want none", f.sender.sentCount())
	}

	// Restart and rerun: the activation is already current, so nothing is
	// recovered or cancelled twice and terminal rows keep their outcomes.
	restarted := f.restart(t)
	again, err := restarted.ActivateSource(context.Background(), "miyinvertor")
	if err != nil {
		t.Fatalf("rerun activation: %v", err)
	}
	if again.Changed || again.Recovered != 0 || again.Cancelled != 0 {
		t.Fatalf("rerun result = %+v, want an idempotent no-op", again)
	}
	if intent, deliveryState := deliveryState(t, f.db, "legacy-inflight"); intent != "uncertain" || deliveryState != "uncertain" {
		t.Fatalf("legacy rows after rerun = %s/%s, want uncertain/uncertain", intent, deliveryState)
	}
	if intent, deliveryState := deliveryState(t, f.db, "old-pending"); intent != "cancelled" || deliveryState != "cancelled" {
		t.Fatalf("pending rows after rerun = %s/%s, want cancelled/cancelled", intent, deliveryState)
	}
}

// TestAcceptedSendIsNotResentAfterSwitch covers task 5.4: a previous-source
// message already accepted keeps its key and is never delivered again.
func TestAcceptedSendIsNotResentAfterSwitch(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
	f.enqueue(t, "accepted-before-switch", 7, nil)
	if _, err := f.db.Exec(`INSERT INTO source_activation(id,source_id,activated_at,epoch) VALUES (1,'ranok',?,1)`, testStamp(t, f)); err != nil {
		t.Fatalf("record previous activation: %v", err)
	}
	if _, err := f.db.Exec(`UPDATE intents SET source_id='ranok', source_epoch=1 WHERE dedup_key='accepted-before-switch'`); err != nil {
		t.Fatalf("mark previous-source intent: %v", err)
	}
	mustProcess(t, f.outbox)
	if f.sender.sentCount() != 1 {
		t.Fatalf("sender calls = %d, want exactly one accepted send", f.sender.sentCount())
	}

	result, err := f.outbox.ActivateSource(context.Background(), "miyinvertor")
	if err != nil {
		t.Fatalf("activate: %v", err)
	}
	if result.Cancelled != 0 {
		t.Fatalf("activation cancelled = %d, want 0 for an accepted message", result.Cancelled)
	}
	var key string
	if err := f.db.QueryRow(`SELECT dedup_key FROM intents WHERE dedup_key='accepted-before-switch'`).Scan(&key); err != nil {
		t.Fatalf("read accepted key: %v", err)
	}
	if key != "accepted-before-switch" {
		t.Fatalf("accepted key = %q, want it unchanged", key)
	}

	restarted := f.restart(t)
	mustProcess(t, restarted)
	if f.sender.sentCount() != 1 {
		t.Fatalf("sender calls after the switch and restart = %d, want 1 (no resend)", f.sender.sentCount())
	}
}

// TestHeldIntentIsNotDispatchable covers the held state of task 5.3: a
// duplicate waiting behind a started-unresolved send is excluded from claims.
func TestHeldIntentIsNotDispatchable(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
	f.enqueue(t, "blocker-open", 7, nil)
	f.enqueue(t, "held-candidate", 7, nil)
	if _, err := f.db.Exec(`UPDATE intents SET state='sending', send_started_at=? WHERE dedup_key='blocker-open'`, testStamp(t, f)); err != nil {
		t.Fatalf("mark started blocker: %v", err)
	}
	holdIntentBehind(t, f.db, "held-candidate", "blocker-open")

	mustProcess(t, f.outbox)
	if f.sender.sentCount() != 0 {
		t.Fatalf("sender calls = %d, want none while the held blocker is unresolved", f.sender.sentCount())
	}
	if state, blocking := heldPointer(t, f.db, "held-candidate"); state != "held" || !blocking.Valid {
		t.Fatalf("held candidate = %q blocking=%v, want held with a blocker reference", state, blocking.Valid)
	}
}
