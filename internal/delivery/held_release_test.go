package delivery_test

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"energy-mk/internal/delivery"
	"energy-mk/internal/identity"
)

// futureCandidate enqueues a held duplicate that will not become due during the
// test window, so a release can be observed before any dispatch.
func futureCandidate(t *testing.T, f *fixture, key string, user identity.UserID) {
	t.Helper()
	f.enqueue(t, key, user, func(request *delivery.EnqueueRequest) {
		request.NotBefore = f.clock.Now().Add(2 * time.Hour)
		request.ExpiresAt = request.NotBefore.Add(2 * time.Hour)
	})
}

// holdIntentBehind persists exactly the row the cross-source semantic gate
// writes: a non-dispatchable held candidate pointing at the blocking intent.
func holdIntentBehind(t *testing.T, db *sql.DB, key, blockerKey string) {
	t.Helper()
	result, err := db.Exec(`
UPDATE intents SET state='held', blocking_intent_id=(SELECT id FROM intents WHERE dedup_key=?)
WHERE dedup_key=? AND state='pending'`, blockerKey, key)
	if err != nil {
		t.Fatalf("hold intent %s behind %s: %v", key, blockerKey, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		t.Fatalf("count held intent %s: %v", key, err)
	}
	if affected != 1 {
		t.Fatalf("held rows for %s = %d, want 1", key, affected)
	}
}

func heldPointer(t *testing.T, db *sql.DB, key string) (state string, blocking sql.NullString) {
	t.Helper()
	if err := db.QueryRow(`SELECT state, blocking_intent_id FROM intents WHERE dedup_key=?`, key).
		Scan(&state, &blocking); err != nil {
		t.Fatalf("read intent %s: %v", key, err)
	}
	return state, blocking
}

func TestCancelReleasesHeldCandidate(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
	f.enqueue(t, "blocker-cancel", 7, nil)
	futureCandidate(t, f, "candidate-cancel", 7)
	holdIntentBehind(t, f.db, "candidate-cancel", "blocker-cancel")

	cancelled, err := f.outbox.Cancel(context.Background(), "blocker-cancel")
	if err != nil {
		t.Fatalf("cancel blocker: %v", err)
	}
	if !cancelled {
		t.Fatal("blocker was not cancelled")
	}
	state, blocking := heldPointer(t, f.db, "candidate-cancel")
	if state != "pending" {
		t.Fatalf("held candidate state = %q, want pending after a provably unsent blocker", state)
	}
	if blocking.Valid {
		t.Fatalf("held candidate still points at blocker %q", blocking.String)
	}
	if intent, deliveryState := deliveryState(t, f.db, "candidate-cancel"); intent != "pending" || deliveryState != "pending" {
		t.Fatalf("candidate rows = %s/%s, want pending/pending", intent, deliveryState)
	}

	// The released candidate dispatches normally once it becomes due.
	f.clock.Set(f.clock.Now().Add(2 * time.Hour))
	mustProcess(t, f.outbox)
	if f.sender.sentCount() != 1 {
		t.Fatalf("sender calls = %d, want only the released candidate", f.sender.sentCount())
	}
	if intent, deliveryState := deliveryState(t, f.db, "candidate-cancel"); intent != "sent" || deliveryState != "sent" {
		t.Fatalf("candidate after release = %s/%s, want sent/sent", intent, deliveryState)
	}
}

func TestSkippedBlockerReleasesHeldCandidate(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
	// A digest key with no wired batch hook is skipped before any send, which
	// is a provably unsent terminal outcome for the blocker.
	f.enqueue(t, "batch:1", 7, func(request *delivery.EnqueueRequest) {
		request.Kind = "digest"
		request.Text = "digest body"
	})
	futureCandidate(t, f, "candidate-skip", 7)
	holdIntentBehind(t, f.db, "candidate-skip", "batch:1")

	batch := mustProcess(t, f.outbox)
	if batch.Suppressed != 1 {
		t.Fatalf("suppressed = %d, want 1", batch.Suppressed)
	}
	if intent, deliveryState := deliveryState(t, f.db, "batch:1"); intent != "skipped" || deliveryState != "skipped" {
		t.Fatalf("blocker rows = %s/%s, want skipped/skipped", intent, deliveryState)
	}
	state, blocking := heldPointer(t, f.db, "candidate-skip")
	if state != "pending" {
		t.Fatalf("held candidate state = %q, want pending after a skipped blocker", state)
	}
	if blocking.Valid {
		t.Fatalf("held candidate still points at blocker %q", blocking.String)
	}
}

func TestHeldSuppressionPersistsPredecessorReason(t *testing.T) {
	for _, tc := range []struct {
		name, reason string
		sendErr      error
	}{
		{name: "accepted", reason: "predecessor_terminal"},
		{name: "uncertain", reason: "predecessor_uncertain", sendErr: delivery.Ambiguous(context.DeadlineExceeded)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
			if tc.sendErr != nil {
				f.sender.behaviour = []func() (delivery.SendResult, error){
					func() (delivery.SendResult, error) { return delivery.SendResult{}, tc.sendErr },
				}
			}
			f.enqueue(t, "held-blocker", 7, nil)
			futureCandidate(t, f, "held-candidate", 7)
			holdIntentBehind(t, f.db, "held-candidate", "held-blocker")
			mustProcess(t, f.outbox)
			var intent, state, reason, retry string
			var version int
			err := f.db.QueryRow(`SELECT i.state,d.state,COALESCE(d.terminal_reason_code,''),d.diagnostic_version,COALESCE(d.retry_disposition,'')
FROM intents i JOIN deliveries d ON d.intent_id=i.id WHERE i.dedup_key='held-candidate'`).
				Scan(&intent, &state, &reason, &version, &retry)
			if err != nil {
				t.Fatal(err)
			}
			if intent != "skipped" || state != "skipped" || reason != tc.reason || version != 1 || retry != "not_retryable_before_send" {
				t.Fatalf("held decision = %s/%s/%s/%d/%s", intent, state, reason, version, retry)
			}
		})
	}
}

func TestHeldReleaseDoesNotCreateTerminalFacts(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
	f.enqueue(t, "release-blocker", 7, nil)
	futureCandidate(t, f, "release-candidate", 7)
	holdIntentBehind(t, f.db, "release-candidate", "release-blocker")
	if ok, err := f.outbox.Cancel(context.Background(), "release-blocker"); err != nil || !ok {
		t.Fatalf("cancel blocker: ok=%v err=%v", ok, err)
	}
	var state string
	var reason, terminalAt sql.NullString
	if err := f.db.QueryRow(`SELECT d.state,d.terminal_reason_code,d.terminal_at
FROM deliveries d JOIN intents i ON i.id=d.intent_id WHERE i.dedup_key='release-candidate'`).
		Scan(&state, &reason, &terminalAt); err != nil {
		t.Fatal(err)
	}
	if state != "pending" || reason.Valid || terminalAt.Valid {
		t.Fatalf("released delivery = %s reason=%v terminal=%v", state, reason, terminalAt)
	}
}

func TestHeldDigestSuppressionClosesCanonicalBatch(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
	seedBatchProfile(t, f.db, 7)
	stamp := f.clock.Now().UTC().Format(time.RFC3339)
	if _, err := f.db.Exec(`INSERT INTO change_batches(id,profile_id,region,operator,queue,date_label,source,state,baseline_seq,baseline_windows,first_edit_at,deadline)
VALUES (1,'p','mk','obl','1.1','2026-11-23','ranok','reserved',1,'[]',?,?)`, stamp, stamp); err != nil {
		t.Fatal(err)
	}
	f.enqueue(t, "digest-blocker", 7, nil)
	f.enqueue(t, "batch:1", 7, func(request *delivery.EnqueueRequest) {
		request.ProfileID = "p"
		request.Kind = "digest"
		request.NotBefore = f.clock.Now().Add(time.Hour)
		request.ExpiresAt = request.NotBefore.Add(time.Hour)
	})
	holdIntentBehind(t, f.db, "batch:1", "digest-blocker")
	mustProcess(t, f.outbox)
	var state, reason string
	if err := f.db.QueryRow(`SELECT state,COALESCE(close_reason,'') FROM change_batches WHERE id=1`).Scan(&state, &reason); err != nil {
		t.Fatal(err)
	}
	if state != "closed" || reason != "skipped" {
		t.Fatalf("held digest batch = %s/%s, want closed/skipped", state, reason)
	}
}

func TestHeldDigestClosureFailureRollsBackSuppression(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
	seedBatchProfile(t, f.db, 7)
	stamp := f.clock.Now().UTC().Format(time.RFC3339)
	if _, err := f.db.Exec(`INSERT INTO change_batches(id,profile_id,region,operator,queue,date_label,source,state,baseline_seq,baseline_windows,first_edit_at,deadline)
VALUES (1,'p','mk','obl','1.1','2026-11-23','ranok','reserved',1,'[]',?,?)`, stamp, stamp); err != nil {
		t.Fatal(err)
	}
	f.enqueue(t, "rollback-blocker", 7, nil)
	f.enqueue(t, "batch:1", 7, func(request *delivery.EnqueueRequest) {
		request.ProfileID = "p"
		request.Kind = "digest"
		request.NotBefore = f.clock.Now().Add(time.Hour)
		request.ExpiresAt = request.NotBefore.Add(time.Hour)
	})
	holdIntentBehind(t, f.db, "batch:1", "rollback-blocker")
	if _, err := f.db.Exec(`CREATE TRIGGER reject_batch_close BEFORE UPDATE OF state ON change_batches
WHEN NEW.state='closed' BEGIN SELECT RAISE(ABORT,'injected failure'); END`); err != nil {
		t.Fatal(err)
	}
	if _, err := f.outbox.ProcessOnce(context.Background()); err == nil {
		t.Fatal("batch closure failure must fail settlement")
	}
	state, blocking := heldPointer(t, f.db, "batch:1")
	intent, deliveryState := deliveryState(t, f.db, "batch:1")
	if state != "held" || !blocking.Valid || intent != "held" || deliveryState != "pending" {
		t.Fatalf("rolled-back held intent = %s/%s/%s blocking=%v", state, intent, deliveryState, blocking)
	}
	var batch string
	if err := f.db.QueryRow(`SELECT state FROM change_batches WHERE id=1`).Scan(&batch); err != nil || batch != "reserved" {
		t.Fatalf("batch after rollback = %q err=%v", batch, err)
	}
}
