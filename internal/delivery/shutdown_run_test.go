package delivery_test

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/delivery"
	"energy-mk/internal/identity"
	"energy-mk/internal/store"
)

// runOutboxWith builds an outbox whose workers poll slowly enough that a test
// can observe the pass boundary and cancel while a worker is idle in its poll
// wait. One worker and a batch size of one make each pass deterministic.
func runOutboxWith(t *testing.T, db *sql.DB, clk clock.Clock, sender delivery.Sender) *delivery.Outbox {
	t.Helper()
	outbox, err := delivery.NewOutbox(db, delivery.Options{
		Clock:      clk,
		Sender:     sender,
		Recipients: newFakeRecipients(identity.UserID(81)),
		Digests:    &fakeDigestFreshness{},
		Logger:     slog.New(slog.DiscardHandler),
		Config: delivery.Config{
			Workers:      1,
			BatchSize:    1,
			PollInterval: time.Hour,
			Location:     kyivTime(t, "2026-11-17 12:00").Location(),
		},
		Pacer: unlimitedPacer{},
	})
	if err != nil {
		t.Fatalf("new outbox: %v", err)
	}
	return outbox
}

// waitForIntentState blocks until the intent reaches want. Callers use it to
// synchronise on a completed pass instead of sleeping.
func waitForIntentState(t *testing.T, db *sql.DB, id, want string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		var state string
		err := db.QueryRow(`SELECT state FROM intents WHERE id=?`, id).Scan(&state)
		if err == nil && state == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("intent %s state = %q (%v), want %q", id, state, err, want)
		}
		time.Sleep(time.Millisecond)
	}
}

// TestRunShutdownBetweenPassesCancelsUnclaimedContinuations verifies that a
// Run shutdown while every worker is idle between passes still cancels the
// unclaimed continuation parts of an ordered frozen group. The accepted prefix
// stays sent, and a restarted outbox sends nothing more.
func TestRunShutdownBetweenPassesCancelsUnclaimedContinuations(t *testing.T) {
	user := identity.UserID(81)
	now := kyivTime(t, "2026-11-17 12:00")
	expires := now.Add(2 * time.Hour)
	group := "digest-group|run-shutdown"
	db := testDB(t)
	seedUser(t, db, user)
	seedBatchProfile(t, db, user)
	parts := []store.FrozenIntent{
		frozenPart("rs-1", "digest", identityPayload("row 2", digestIdentityFields), group, user, now, expires),
		frozenPart("rs-2", "digest", identityPayload("row 3", digestIdentityFields), group, user, now, expires),
		frozenPart("rs-3", "digest", identityPayload("row 4", digestIdentityFields), group, user, now, expires),
	}
	if _, dup, err := store.InsertFrozenIntents(context.Background(), db, group, parts, nil); err != nil || dup {
		t.Fatalf("insert frozen parts: dup=%v err=%v", dup, err)
	}

	sender := &fakeSender{}
	outbox := runOutboxWith(t, db, clock.NewFakeClock(now), sender)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	if _, dup, err := store.InsertFrozenIntents(context.Background(), db, "quiet-group|run-shutdown", []store.FrozenIntent{
		frozenPart("rq-1", "quiet_prewindow", `{"text":"q0","quiet":"suppress"}`, "quiet-group|run-shutdown", user, now.Add(time.Hour), expires),
		frozenPart("rq-2", "quiet_prewindow", `{"text":"q1","quiet":"suppress"}`, "quiet-group|run-shutdown", user, now.Add(time.Hour), expires),
	}, nil); err != nil || dup {
		t.Fatalf("insert quiet parts: dup=%v err=%v", dup, err)
	}

	go func() { done <- outbox.Run(ctx) }()

	// The first pass accepts part 1 and returns; with a one-hour poll the
	// worker cannot start part 2 before the test cancels it.
	waitForIntentState(t, db, "rs-1-i", "sent")
	if sender.sentCount() != 1 {
		t.Fatalf("sent %d parts before shutdown, want only the accepted prefix", sender.sentCount())
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("run shutdown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("run did not stop after cancellation")
	}

	if state := rowState(t, db, "intents", "rs-1-i"); state != "sent" {
		t.Fatalf("accepted prefix = %q, want sent", state)
	}
	for _, id := range []string{"rs-2-i", "rs-3-i"} {
		if state := rowState(t, db, "intents", id); state != "cancelled" {
			t.Fatalf("unclaimed continuation %s = %q, want cancelled", id, state)
		}
	}
	for _, id := range []string{"rs-2-d", "rs-3-d"} {
		if state := rowState(t, db, "deliveries", id); state != "cancelled" {
			t.Fatalf("unclaimed continuation delivery %s = %q, want cancelled", id, state)
		}
		var reason string
		if err := db.QueryRow(`SELECT COALESCE(terminal_reason_code,'') FROM deliveries WHERE id=?`, id).Scan(&reason); err != nil {
			t.Fatal(err)
		}
		if reason != "shutdown" {
			t.Fatalf("shutdown continuation %s reason = %q", id, reason)
		}
	}
	for _, id := range []string{"rq-1-i", "rq-2-i"} {
		if state := rowState(t, db, "intents", id); state != "pending" {
			t.Fatalf("quiet part %s = %q, want pending", id, state)
		}
	}

	restartedSender := &fakeSender{}
	restarted := runOutboxWith(t, db, clock.NewFakeClock(now), restartedSender)
	if _, err := restarted.ProcessOnce(context.Background()); err != nil {
		t.Fatalf("restarted pass: %v", err)
	}
	if restartedSender.sentCount() != 0 {
		t.Fatalf("restart sent unclaimed continuations: %d sends", restartedSender.sentCount())
	}
}

// TestRunShutdownCleanupFailureIsReturned verifies that a failed shutdown
// cleanup is propagated even though the shutdown context ended with
// context.Canceled, and that the failed transaction leaves the continuation
// parts untouched.
func TestRunShutdownCleanupFailureIsReturned(t *testing.T) {
	user := identity.UserID(81)
	now := kyivTime(t, "2026-11-17 12:00")
	expires := now.Add(2 * time.Hour)
	group := "digest-group|run-cleanup-error"
	db := testDB(t)
	seedUser(t, db, user)
	seedBatchProfile(t, db, user)
	parts := []store.FrozenIntent{
		frozenPart("rc-1", "digest", identityPayload("row 2", digestIdentityFields), group, user, now, expires),
		frozenPart("rc-2", "digest", identityPayload("row 3", digestIdentityFields), group, user, now, expires),
		frozenPart("rc-3", "digest", identityPayload("row 4", digestIdentityFields), group, user, now, expires),
	}
	if _, dup, err := store.InsertFrozenIntents(context.Background(), db, group, parts, nil); err != nil || dup {
		t.Fatalf("insert frozen parts: dup=%v err=%v", dup, err)
	}

	sender := &fakeSender{}
	outbox := runOutboxWith(t, db, clock.NewFakeClock(now), sender)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- outbox.Run(ctx) }()

	waitForIntentState(t, db, "rc-1-i", "sent")
	if _, err := db.Exec(`CREATE TRIGGER fail_shutdown_cleanup BEFORE UPDATE ON intents
		WHEN OLD.id='rc-2-i' BEGIN SELECT RAISE(ABORT,'blocked'); END;`); err != nil {
		t.Fatalf("create cleanup failure trigger: %v", err)
	}
	cancel()
	var runErr error
	select {
	case runErr = <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("run did not stop after cancellation")
	}
	if runErr == nil {
		t.Fatal("run returned nil after shutdown cleanup failed")
	}
	if errors.Is(runErr, context.Canceled) {
		t.Fatalf("cleanup failure reported as clean shutdown: %v", runErr)
	}
	if state := rowState(t, db, "intents", "rc-1-i"); state != "sent" {
		t.Fatalf("accepted prefix = %q, want sent", state)
	}
	for _, id := range []string{"rc-2-i", "rc-3-i"} {
		if state := rowState(t, db, "intents", id); state != "pending" {
			t.Fatalf("continuation %s after failed cleanup = %q, want pending", id, state)
		}
	}
}
