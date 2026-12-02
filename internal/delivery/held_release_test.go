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
