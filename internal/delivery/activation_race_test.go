package delivery_test

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/delivery"
	"energy-mk/internal/identity"
)

func testStamp(t *testing.T, f *fixture) string {
	t.Helper()
	return f.clock.Now().UTC().Format(time.RFC3339)
}

func TestCommittedActivationBlocksLaterSendStart(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
	f.enqueue(t, "previous-source", 7, nil)
	if _, err := f.db.Exec(`UPDATE intents SET source_id='ranok', source_epoch=0 WHERE dedup_key='previous-source'`); err != nil {
		t.Fatalf("mark previous-source intent: %v", err)
	}
	if _, err := f.db.Exec(`INSERT INTO source_activation(id,source_id,activated_at,epoch) VALUES (1,'miyinvertor',?,1)`, testStamp(t, f)); err != nil {
		t.Fatalf("record activation: %v", err)
	}

	// The bounded activation reconciliation may settle the stale delivery
	// before a claim (Processed 0) or dispatch may claim and lose the epoch
	// guard (Processed 1). Either way nothing is sent.
	batch := mustProcess(t, f.outbox)
	if batch.Sent != 0 || batch.Processed > 1 {
		t.Fatalf("batch = %+v, want at most one processed and zero sent", batch)
	}
	if f.sender.sentCount() != 0 {
		t.Fatalf("sender calls = %d, want none after a superseded activation epoch", f.sender.sentCount())
	}
	intent, deliveryState := deliveryState(t, f.db, "previous-source")
	if intent != "cancelled" || deliveryState != "cancelled" {
		t.Fatalf("rows = %s/%s, want cancelled/cancelled", intent, deliveryState)
	}
	var started sql.NullString
	if err := f.db.QueryRow(`SELECT send_started_at FROM intents WHERE dedup_key='previous-source'`).Scan(&started); err != nil {
		t.Fatalf("read send_started_at: %v", err)
	}
	if started.Valid {
		t.Fatalf("send_started_at = %q, want unset when the transition lost the race", started.String)
	}
}

func TestSendStartBeforeActivationKeepsAcceptedSend(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
	f.enqueue(t, "started-send", 7, nil)
	if _, err := f.db.Exec(`INSERT INTO source_activation(id,source_id,activated_at,epoch) VALUES (1,'ranok',?,1)`, testStamp(t, f)); err != nil {
		t.Fatalf("record previous activation: %v", err)
	}
	if _, err := f.db.Exec(`UPDATE intents SET source_id='ranok', source_epoch=1 WHERE dedup_key='started-send'`); err != nil {
		t.Fatalf("mark previous-source intent: %v", err)
	}
	entered := make(chan struct{})
	release := make(chan struct{})
	f.sender.onSend = func() {
		close(entered)
		<-release
	}

	done := make(chan error, 1)
	go func() {
		_, err := f.outbox.ProcessOnce(context.Background())
		done <- err
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("worker never reached the transport call")
	}

	// The send-start transition has committed; activation now runs while the
	// transport call is in progress and must not recall it.
	result, err := f.outbox.ActivateSource(context.Background(), "miyinvertor")
	if err != nil {
		t.Fatalf("activate: %v", err)
	}
	if !result.Changed {
		t.Fatal("activation did not run")
	}
	if result.Cancelled != 0 {
		t.Fatalf("activation cancelled = %d, want 0 for a started send", result.Cancelled)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatalf("process once: %v", err)
	}

	if f.sender.sentCount() != 1 {
		t.Fatalf("sender calls = %d, want exactly one accepted send", f.sender.sentCount())
	}
	intent, deliveryState := deliveryState(t, f.db, "started-send")
	if intent != "sent" || deliveryState != "sent" {
		t.Fatalf("rows = %s/%s, want sent/sent with no cancellation claim", intent, deliveryState)
	}
	var started sql.NullString
	if err := f.db.QueryRow(`SELECT send_started_at FROM intents WHERE dedup_key='started-send'`).Scan(&started); err != nil {
		t.Fatalf("read send_started_at: %v", err)
	}
	if !started.Valid {
		t.Fatal("send_started_at lost after a started send")
	}
}

func TestActivationCancelsOnlyUnstartedPreviousSourceWork(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
	f.enqueue(t, "unstarted", 7, nil)
	if _, err := f.db.Exec(`UPDATE intents SET source_id='ranok', source_epoch=0 WHERE dedup_key='unstarted'`); err != nil {
		t.Fatalf("mark previous-source intent: %v", err)
	}
	result, err := f.outbox.ActivateSource(context.Background(), "miyinvertor")
	if err != nil {
		t.Fatalf("activate: %v", err)
	}
	if !result.Changed || result.Cancelled != 1 {
		t.Fatalf("activation result = %+v, want changed with one cancellation", result)
	}
	mustProcess(t, f.outbox)
	if f.sender.sentCount() != 0 {
		t.Fatalf("sender calls = %d, want none", f.sender.sentCount())
	}
	if intent, deliveryState := deliveryState(t, f.db, "unstarted"); intent != "cancelled" || deliveryState != "cancelled" {
		t.Fatalf("rows = %s/%s, want cancelled/cancelled", intent, deliveryState)
	}
}

func TestRestartAfterSendStartBecomesUncertainAndSuppressesHeld(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
	f.enqueue(t, "crashed-sending", 7, nil)
	futureCandidate(t, f, "held-behind-crash", 7)
	holdIntentBehind(t, f.db, "held-behind-crash", "crashed-sending")

	now := testStamp(t, f)
	if _, err := f.db.Exec(`UPDATE intents SET state='sending', send_started_at=? WHERE dedup_key='crashed-sending'`, now); err != nil {
		t.Fatalf("simulate committed send start: %v", err)
	}
	if _, err := f.db.Exec(`
UPDATE deliveries SET state='in_flight', claimed_by='crashed', claimed_until=?
WHERE intent_id=(SELECT id FROM intents WHERE dedup_key='crashed-sending')`, now); err != nil {
		t.Fatalf("simulate crashed claim: %v", err)
	}
	if _, err := f.db.Exec(`
INSERT INTO delivery_attempts(id,delivery_id,attempt,started_at,outcome)
VALUES ('attempt-crash',(SELECT id FROM deliveries WHERE intent_id=(SELECT id FROM intents WHERE dedup_key='crashed-sending')),1,?,'in_flight')`, now); err != nil {
		t.Fatalf("simulate interrupted attempt: %v", err)
	}

	restarted := f.restart(t)
	recovered, err := restarted.Recover(context.Background())
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	if recovered != 1 {
		t.Fatalf("recovered = %d, want 1", recovered)
	}
	if intent, deliveryState := deliveryState(t, f.db, "crashed-sending"); intent != "uncertain" || deliveryState != "uncertain" {
		t.Fatalf("crashed rows = %s/%s, want uncertain/uncertain", intent, deliveryState)
	}
	var outcome string
	var finished sql.NullString
	if err := f.db.QueryRow(`SELECT outcome, finished_at FROM delivery_attempts WHERE id='attempt-crash'`).Scan(&outcome, &finished); err != nil {
		t.Fatalf("read attempt: %v", err)
	}
	if outcome != "uncertain" || !finished.Valid {
		t.Fatalf("attempt = %q finished=%v, want closed uncertain", outcome, finished.Valid)
	}
	if state, _ := heldPointer(t, f.db, "held-behind-crash"); state != "skipped" {
		t.Fatalf("held candidate state = %q, want skipped after an uncertain blocker", state)
	}
	mustProcess(t, restarted)
	if f.sender.sentCount() != 0 {
		t.Fatalf("sender calls = %d, want none after recovery", f.sender.sentCount())
	}
}

func TestHeldCandidateSuppressedWhenBlockerAccepted(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
	f.enqueue(t, "accepted-blocker", 7, nil)
	futureCandidate(t, f, "held-accepted", 7)
	holdIntentBehind(t, f.db, "held-accepted", "accepted-blocker")

	mustProcess(t, f.outbox)
	if f.sender.sentCount() != 1 {
		t.Fatalf("sender calls = %d, want only the blocker", f.sender.sentCount())
	}
	if intent, deliveryState := deliveryState(t, f.db, "held-accepted"); intent != "skipped" || deliveryState != "skipped" {
		t.Fatalf("held rows = %s/%s, want skipped/skipped", intent, deliveryState)
	}
}

func TestHeldCandidateSuppressedWhenBlockerUncertain(t *testing.T) {
	f := newFixture(t, fixtureOptions{
		users: []identity.UserID{7},
		behaviour: []func() (delivery.SendResult, error){
			func() (delivery.SendResult, error) {
				return delivery.SendResult{}, delivery.Ambiguous(errors.New("reset"))
			},
		},
	})
	f.enqueue(t, "uncertain-blocker", 7, nil)
	futureCandidate(t, f, "held-uncertain", 7)
	holdIntentBehind(t, f.db, "held-uncertain", "uncertain-blocker")

	mustProcess(t, f.outbox)
	if intent, deliveryState := deliveryState(t, f.db, "held-uncertain"); intent != "skipped" || deliveryState != "skipped" {
		t.Fatalf("held rows = %s/%s, want skipped/skipped", intent, deliveryState)
	}
}

func TestHeldCandidateReleasedWhenBlockerFailed(t *testing.T) {
	f := newFixture(t, fixtureOptions{
		users: []identity.UserID{7},
		behaviour: []func() (delivery.SendResult, error){
			func() (delivery.SendResult, error) {
				return delivery.SendResult{}, delivery.Permanent(errors.New("bad request"))
			},
		},
	})
	f.enqueue(t, "failed-blocker", 7, nil)
	futureCandidate(t, f, "held-failed", 7)
	holdIntentBehind(t, f.db, "held-failed", "failed-blocker")

	mustProcess(t, f.outbox)
	if intent, _ := deliveryState(t, f.db, "failed-blocker"); intent != "failed" {
		t.Fatalf("blocker state = %q, want failed", intent)
	}
	if state, blocking := heldPointer(t, f.db, "held-failed"); state != "pending" || blocking.Valid {
		t.Fatalf("held candidate = %q blocking=%v, want a released pending row", state, blocking.Valid)
	}
}

func TestHeldCandidateReleasedWhenBlockerExpired(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
	f.enqueue(t, "expired-blocker", 7, func(request *delivery.EnqueueRequest) {
		request.ExpiresAt = f.clock.Now().Add(time.Hour)
	})
	futureCandidate(t, f, "held-expired", 7)
	holdIntentBehind(t, f.db, "held-expired", "expired-blocker")

	f.clock.Set(f.clock.Now().Add(90 * time.Minute))
	mustProcess(t, f.outbox)
	if intent, _ := deliveryState(t, f.db, "expired-blocker"); intent != "expired" {
		t.Fatalf("blocker state = %q, want expired", intent)
	}
	if state, blocking := heldPointer(t, f.db, "held-expired"); state != "pending" || blocking.Valid {
		t.Fatalf("held candidate = %q blocking=%v, want a released pending row", state, blocking.Valid)
	}
}

func TestHeldCandidateReleasedWhenBlockerBlocked(t *testing.T) {
	f := newFixture(t, fixtureOptions{
		users: []identity.UserID{7},
		behaviour: []func() (delivery.SendResult, error){
			func() (delivery.SendResult, error) {
				return delivery.SendResult{}, delivery.RecipientBlocked(errors.New("bot blocked"))
			},
		},
	})
	f.enqueue(t, "blocked-blocker", 7, nil)
	futureCandidate(t, f, "held-blocked", 7)
	holdIntentBehind(t, f.db, "held-blocked", "blocked-blocker")

	mustProcess(t, f.outbox)
	if intent, _ := deliveryState(t, f.db, "blocked-blocker"); intent != "blocked" {
		t.Fatalf("blocker state = %q, want blocked", intent)
	}
	if state, blocking := heldPointer(t, f.db, "held-blocked"); state != "pending" || blocking.Valid {
		t.Fatalf("held candidate = %q blocking=%v, want a released pending row", state, blocking.Valid)
	}
}

func TestTwoWorkersClaimOnePendingIntentOnce(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
	f.enqueue(t, "single-claim", 7, nil)
	second := f.restart(t)

	start := make(chan struct{})
	var wait sync.WaitGroup
	for _, outbox := range []*delivery.Outbox{f.outbox, second} {
		wait.Add(1)
		go func(outbox *delivery.Outbox) {
			defer wait.Done()
			<-start
			if _, err := outbox.ProcessOnce(context.Background()); err != nil {
				t.Errorf("process once: %v", err)
			}
		}(outbox)
	}
	close(start)
	wait.Wait()

	if f.sender.sentCount() != 1 {
		t.Fatalf("sender calls = %d, want exactly one for one pending intent", f.sender.sentCount())
	}
	if intent, deliveryState := deliveryState(t, f.db, "single-claim"); intent != "sent" || deliveryState != "sent" {
		t.Fatalf("rows = %s/%s, want sent/sent", intent, deliveryState)
	}
}
