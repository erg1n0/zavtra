package app

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"
	"time"

	"energy-mk/internal/delivery"
	"energy-mk/internal/identity"
	"energy-mk/internal/store"
)

// waitIntentState blocks until the intent reaches want, so a shutdown test
// synchronises on the accepted prefix instead of sleeping.
func waitIntentState(t *testing.T, db *sql.DB, id, want string) {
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
func shutdownPart(id, kind, payload, group string, notBefore, expires time.Time) store.FrozenIntent {
	stamp := notBefore.UTC().Format(time.RFC3339)
	return store.FrozenIntent{
		IntentID: id + "-i", DeliveryID: id + "-d",
		UserID: 4242, ChatID: 777000, ProfileID: "profile-4242", Kind: kind, Payload: payload,
		NotBefore: stamp, ExpiresAt: expires.UTC().Format(time.RFC3339), CreatedAt: stamp,
	}
}

func appRowState(t *testing.T, db *sql.DB, table, id string) string {
	t.Helper()
	var state string
	if err := db.QueryRow(`SELECT state FROM `+table+` WHERE id=?`, id).Scan(&state); err != nil {
		t.Fatalf("read %s %s: %v", table, id, err)
	}
	return state
}

func digestShutdownPart(t *testing.T, id, group, text string, notBefore, expires time.Time) store.FrozenIntent {
	t.Helper()
	stamp := notBefore.UTC().Format(time.RFC3339)
	return store.FrozenIntent{
		IntentID: id + "-i", DeliveryID: id + "-d",
		UserID: 4242, ChatID: 777000, ProfileID: "profile-4242",
		Kind: "digest", SourceID: "miyinvertor", SourceEpoch: 1,
		Payload: fmt.Sprintf(`{"text":%q,"region":"mykolaiv","operator":"mykolaivoblenergo",`+
			`"queue":"1.1","date_label":"2026-11-24","frozen_root":"batch:root-%s","source":"miyinvertor"}`, text, id),
		NotBefore: stamp, ExpiresAt: expires.UTC().Format(time.RFC3339), CreatedAt: stamp,
	}
}

func publicationShutdownPart(t *testing.T, id, group, text string, notBefore, expires time.Time) store.FrozenIntent {
	t.Helper()
	stamp := notBefore.UTC().Format(time.RFC3339)
	return store.FrozenIntent{
		IntentID: id + "-i", DeliveryID: id + "-d",
		UserID: 4242, ChatID: 777000, ProfileID: "profile-4242",
		Kind: "tomorrow_publication", SourceID: "miyinvertor", SourceEpoch: 1,
		Payload: fmt.Sprintf(`{"text":%q,"region":"mykolaiv","operator":"mykolaivoblenergo",`+
			`"queue":"1.1","date_label":"2026-11-24","snapshot_digest":"pub-digest","source":"miyinvertor"}`, text),
		NotBefore: stamp, ExpiresAt: expires.UTC().Format(time.RFC3339), CreatedAt: stamp,
	}
}

// TestRunDeliveryShutdownCancelsDigestContinuations verifies the production
// Pipeline.RunDelivery path, not Outbox.Run: a shutdown while the loop is idle
// between ticks cancels unclaimed digest continuations, keeps the accepted
// prefix, leaves quiet and unrelated intents untouched, and a restart sends
// nothing more.
func TestRunDeliveryShutdownCancelsDigestContinuations(t *testing.T) {
	f := newPipelineFixture(t)
	ctx := context.Background()
	now := f.now.Now()
	expires := now.Add(3 * time.Hour)
	root := digestShutdownPart(t, "sd-1", "digest-group|sd", "digest root", now, expires)
	tail := digestShutdownPart(t, "sd-2", "digest-group|sd", "digest tail", now.Add(time.Hour), expires)
	last := digestShutdownPart(t, "sd-3", "digest-group|sd", "digest last", now.Add(2*time.Hour), expires)
	if _, dup, err := store.InsertFrozenIntents(ctx, f.db, "digest-group|sd", []store.FrozenIntent{root, tail, last}, nil); err != nil || dup {
		t.Fatalf("insert digest group: dup=%v err=%v", dup, err)
	}
	quiet := []store.FrozenIntent{
		shutdownPart("sq-1", "quiet_prewindow", `{"text":"quiet 1","quiet":"suppress"}`, "quiet-group|sd", now.Add(time.Hour), expires),
		shutdownPart("sq-2", "quiet_prewindow", `{"text":"quiet 2","quiet":"suppress"}`, "quiet-group|sd", now.Add(time.Hour), expires),
	}
	if _, dup, err := store.InsertFrozenIntents(ctx, f.db, "quiet-group|sd", quiet, nil); err != nil || dup {
		t.Fatalf("insert quiet group: dup=%v err=%v", dup, err)
	}
	unrelated, err := f.pipe.outbox.Enqueue(ctx, delivery.EnqueueRequest{
		Key: "unrelated-sd", UserID: identity.UserID(4242), ChatID: 777000,
		ProfileID: "profile-4242", Kind: "alert", Text: "unrelated",
		NotBefore: now.Add(time.Hour), ExpiresAt: expires,
	})
	if err != nil {
		t.Fatalf("enqueue unrelated intent: %v", err)
	}
	if unrelated.Duplicate || unrelated.IntentID == "" {
		t.Fatalf("enqueue unrelated intent = %+v, want a new intent", unrelated)
	}

	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- f.pipe.RunDelivery(runCtx) }()
	waitIntentState(t, f.db, "sd-1-i", "sent")
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("clean shutdown = %v, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("RunDelivery did not stop after cancellation")
	}

	if state := appRowState(t, f.db, "intents", "sd-1-i"); state != "sent" {
		t.Fatalf("accepted prefix = %q, want sent", state)
	}
	for _, id := range []string{"sd-2-i", "sd-3-i", "sd-2-d", "sd-3-d"} {
		table := "intents"
		if id[len(id)-1] == 'd' {
			table = "deliveries"
		}
		if state := appRowState(t, f.db, table, id); state != "cancelled" {
			t.Fatalf("%s %s = %q, want cancelled", table, id, state)
		}
	}
	for _, id := range []string{"sq-1-i", "sq-2-i", unrelated.IntentID} {
		if state := appRowState(t, f.db, "intents", id); state != "pending" {
			t.Fatalf("isolated intent %s = %q, want pending", id, state)
		}
	}

	if err := f.pipe.Deliver(ctx); err != nil {
		t.Fatalf("restart delivery pass: %v", err)
	}
	if got := len(f.fake.sent()); got != 1 {
		t.Fatalf("restart sent %d messages, want only the preserved prefix", got)
	}
}

// TestRunDeliveryShutdownCancelsPublicationContinuations covers the second
// ordered frozen kind; the accepted publication prefix stays sent and its
// unclaimed continuation is cancelled by the same production shutdown path.
func TestRunDeliveryShutdownCancelsPublicationContinuations(t *testing.T) {
	f := newPipelineFixture(t)
	ctx := context.Background()
	now := f.now.Now()
	expires := now.Add(3 * time.Hour)
	stamp := now.UTC().Format(time.RFC3339)
	if _, err := f.db.ExecContext(ctx, `INSERT INTO source_health(source_id,region_id,operator_id,last_success_at,declared,enabled)
VALUES ('miyinvertor','mykolaiv','mykolaivoblenergo',?,1,1)`, stamp); err != nil {
		t.Fatalf("seed source health: %v", err)
	}
	if _, err := f.db.ExecContext(ctx, `INSERT INTO snapshots(id,source_id,region_id,operator_id,queue_key,date_label,
publication_state,fetched_at,has_published_at,first_observed_at,payload_version,canonical_digest,stale)
VALUES ('pub-snapshot','miyinvertor','mykolaiv','mykolaivoblenergo','1.1','2026-11-24',?,?,0,?,'test','pub-digest',0)`,
		"scheduled", stamp, stamp); err != nil {
		t.Fatalf("seed authoritative snapshot: %v", err)
	}
	root := publicationShutdownPart(t, "sp-1", "tompub-group|sp", "publication root", now, expires)
	tail := publicationShutdownPart(t, "sp-2", "tompub-group|sp", "publication tail", now.Add(time.Hour), expires)
	if _, dup, err := store.InsertFrozenIntents(ctx, f.db, "tompub-group|sp", []store.FrozenIntent{root, tail}, nil); err != nil || dup {
		t.Fatalf("insert publication group: dup=%v err=%v", dup, err)
	}

	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- f.pipe.RunDelivery(runCtx) }()
	waitIntentState(t, f.db, "sp-1-i", "sent")
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("clean shutdown = %v, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("RunDelivery did not stop after cancellation")
	}
	if state := appRowState(t, f.db, "intents", "sp-1-i"); state != "sent" {
		t.Fatalf("accepted publication prefix = %q, want sent", state)
	}
	if state := appRowState(t, f.db, "intents", "sp-2-i"); state != "cancelled" {
		t.Fatalf("unclaimed publication continuation = %q, want cancelled", state)
	}
}

// TestRunDeliveryShutdownCleanupFailurePropagates verifies that a failed
// bounded cleanup is returned even for a cancelled shutdown context, is not
// reported as a clean cancellation, and leaves the prefix and continuations in
// their durable states.
func TestRunDeliveryShutdownCleanupFailurePropagates(t *testing.T) {
	f := newPipelineFixture(t)
	ctx := context.Background()
	now := f.now.Now()
	expires := now.Add(3 * time.Hour)
	root := digestShutdownPart(t, "sc-1", "digest-group|sc", "digest root", now, expires)
	tail := digestShutdownPart(t, "sc-2", "digest-group|sc", "digest tail", now.Add(time.Hour), expires)
	last := digestShutdownPart(t, "sc-3", "digest-group|sc", "digest last", now.Add(2*time.Hour), expires)
	if _, dup, err := store.InsertFrozenIntents(ctx, f.db, "digest-group|sc", []store.FrozenIntent{root, tail, last}, nil); err != nil || dup {
		t.Fatalf("insert digest group: dup=%v err=%v", dup, err)
	}

	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- f.pipe.RunDelivery(runCtx) }()
	waitIntentState(t, f.db, "sc-1-i", "sent")
	if _, err := f.db.ExecContext(ctx, `CREATE TRIGGER fail_run_shutdown_cleanup BEFORE UPDATE ON intents
WHEN OLD.id='sc-2-i' BEGIN SELECT RAISE(ABORT,'blocked'); END;`); err != nil {
		t.Fatalf("create cleanup failure trigger: %v", err)
	}
	cancel()
	var runErr error
	select {
	case runErr = <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("RunDelivery did not stop after cancellation")
	}
	if runErr == nil {
		t.Fatal("RunDelivery returned nil after shutdown cleanup failed")
	}
	if errors.Is(runErr, context.Canceled) {
		t.Fatalf("cleanup failure reported as clean shutdown: %v", runErr)
	}
	if state := appRowState(t, f.db, "intents", "sc-1-i"); state != "sent" {
		t.Fatalf("accepted prefix = %q, want sent", state)
	}
	for _, id := range []string{"sc-2-i", "sc-3-i"} {
		if state := appRowState(t, f.db, "intents", id); state != "pending" {
			t.Fatalf("continuation %s after failed cleanup = %q, want pending", id, state)
		}
	}
}
