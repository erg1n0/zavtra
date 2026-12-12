package delivery

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/identity"
	"energy-mk/internal/store"
)

type activationSender struct{}

func (activationSender) Send(context.Context, SendRequest) (SendResult, error) {
	return SendResult{}, nil
}

type activationRecipients struct{}

func (activationRecipients) Recipient(_ context.Context, userID identity.UserID, _ string) (Recipient, error) {
	return Recipient{UserID: userID, ChatID: identity.ChatID(userID), Found: true, NotificationsEnabled: true}, nil
}

func (activationRecipients) RecipientTx(_ context.Context, _ *sql.Tx, userID identity.UserID, _ string) (Recipient, error) {
	return Recipient{UserID: userID, ChatID: identity.ChatID(userID), Found: true, NotificationsEnabled: true}, nil
}

func (activationRecipients) MarkBlocked(context.Context, identity.UserID) error { return nil }

// activationFixture builds an outbox with the default owner name and a real
// migrated database so the durable transition can be exercised directly.
func activationFixture(t *testing.T) (*Outbox, *sql.DB, time.Time) {
	t.Helper()
	db, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "activation.db"))
	if err != nil {
		t.Fatalf("open test database: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	now := time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)
	outbox, err := NewOutbox(db, Options{
		Clock:      clock.NewFakeClock(now),
		Sender:     activationSender{},
		Recipients: activationRecipients{},
	})
	if err != nil {
		t.Fatalf("new outbox: %v", err)
	}
	if _, err := db.Exec(`
INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (7,7,?,?)`,
		now.Format(time.RFC3339), now.Format(time.RFC3339)); err != nil {
		t.Fatalf("seed user: %v", err)
	}
	return outbox, db, now
}

type transitionIntent struct {
	id        string
	key       string
	state     string
	source    string
	epoch     int64
	claimedBy string
}

// insertTransitionIntent seeds the exact rows a claimed dispatch holds just
// before the durable send-start transition.
func insertTransitionIntent(t *testing.T, db *sql.DB, now time.Time, intent transitionIntent) {
	t.Helper()
	stamp := now.Format(time.RFC3339)
	expires := now.Add(time.Hour).Format(time.RFC3339)
	if _, err := db.Exec(`
INSERT INTO intents(id,dedup_key,user_id,profile_id,kind,payload,payload_hash,state,
 not_before,expires_at,created_at,updated_at,source_id,source_epoch)
VALUES (?,?,7,NULL,'start','{"text":"body"}','hash',?,?,?,?,?,?,?)`,
		intent.id, intent.key, intent.state, stamp, expires, stamp, stamp, intent.source, intent.epoch); err != nil {
		t.Fatalf("insert intent %s: %v", intent.key, err)
	}
	if _, err := db.Exec(`
INSERT INTO deliveries(id,intent_id,user_id,chat_id,state,claimed_by,claimed_until,created_at,updated_at)
VALUES (?,?,7,7,'in_flight',?,?,?,?)`,
		"delivery-"+intent.id, intent.id, intent.claimedBy, stamp, stamp, stamp); err != nil {
		t.Fatalf("insert delivery %s: %v", intent.key, err)
	}
}

func intentStateOf(t *testing.T, db *sql.DB, id string) (state string, sendStartedAt sql.NullString) {
	t.Helper()
	if err := db.QueryRow(`SELECT state, send_started_at FROM intents WHERE id=?`, id).Scan(&state, &sendStartedAt); err != nil {
		t.Fatalf("read intent %s: %v", id, err)
	}
	return state, sendStartedAt
}

// TestSendStartRequiresLiveClaim covers the second half of the activation
// interleaving: an intent that activation cancelled after it was claimed must
// not be able to start a send, legacy provenance included.
func TestSendStartRequiresLiveClaim(t *testing.T) {
	outbox, db, now := activationFixture(t)
	insertTransitionIntent(t, db, now, transitionIntent{
		id: "i1", key: "old-1", state: "processing", claimedBy: "delivery-worker",
	})
	// ActivateSource cancels unstarted previous-source intents inside its
	// transaction; reproduce that durable state, then attempt the transition.
	if _, err := db.Exec(`UPDATE intents SET state='cancelled' WHERE id='i1'`); err != nil {
		t.Fatalf("cancel intent: %v", err)
	}
	started, err := outbox.commitSendStart(context.Background(), claimed{
		IntentID: "i1", DeliveryID: "delivery-i1", Key: "old-1", Kind: "start", ClaimToken: "delivery-worker",
	})
	if err != nil {
		t.Fatalf("commit send start: %v", err)
	}
	if started.Allowed {
		t.Fatal("send start committed for an intent activation already cancelled")
	}
	if state, _ := intentStateOf(t, db, "i1"); state == "sending" {
		t.Fatalf("intent state = %s, want it not to become sending", state)
	}
}

// TestSendStartRefusesPreviousEpoch checks the epoch guard for a claimed intent
// whose source was replaced while it was held by a worker.
func TestSendStartRefusesPreviousEpoch(t *testing.T) {
	outbox, db, now := activationFixture(t)
	if _, err := db.Exec(`INSERT INTO source_activation(id,source_id,activated_at,epoch) VALUES (1,'miyinvertor',?,2)`,
		now.Format(time.RFC3339)); err != nil {
		t.Fatalf("record activation: %v", err)
	}
	insertTransitionIntent(t, db, now, transitionIntent{
		id: "i2", key: "old-2", state: "processing", source: "ranok", epoch: 1, claimedBy: "delivery-worker",
	})
	started, err := outbox.commitSendStart(context.Background(), claimed{
		IntentID: "i2", DeliveryID: "delivery-i2", Key: "old-2", Kind: "start", SourceID: "ranok", SourceEpoch: 1,
		ClaimToken: "delivery-worker",
	})
	if err != nil {
		t.Fatalf("commit send start: %v", err)
	}
	if started.Allowed {
		t.Fatal("send start committed for an intent of a superseded activation epoch")
	}
}

// TestSendStartCommitsForCurrentEpochAndClaim is the positive transition: a
// live claim whose activation epoch is current becomes durably sending.
func TestSendStartCommitsForCurrentEpochAndClaim(t *testing.T) {
	outbox, db, now := activationFixture(t)
	if _, err := db.Exec(`INSERT INTO source_activation(id,source_id,activated_at,epoch) VALUES (1,'miyinvertor',?,2)`,
		now.Format(time.RFC3339)); err != nil {
		t.Fatalf("record activation: %v", err)
	}
	insertTransitionIntent(t, db, now, transitionIntent{
		id: "i3", key: "new-3", state: "processing", source: "miyinvertor", epoch: 2, claimedBy: "delivery-worker",
	})
	started, err := outbox.commitSendStart(context.Background(), claimed{
		IntentID: "i3", DeliveryID: "delivery-i3", Key: "new-3", Kind: "start", SourceID: "miyinvertor", SourceEpoch: 2,
		ClaimToken: "delivery-worker",
	})
	if err != nil {
		t.Fatalf("commit send start: %v", err)
	}
	if !started.Allowed {
		t.Fatal("send start did not commit for a live claim at the current epoch")
	}
	state, sendStartedAt := intentStateOf(t, db, "i3")
	if state != "sending" {
		t.Fatalf("intent state = %s, want sending", state)
	}
	if !sendStartedAt.Valid || sendStartedAt.String == "" {
		t.Fatal("send_started_at was not recorded")
	}
}

// TestSendStartRefusesClaimOwnedByAnotherWorker stops two workers sending one
// intent: only the worker that still holds the delivery claim may start.
func TestSendStartRefusesClaimOwnedByAnotherWorker(t *testing.T) {
	outbox, db, now := activationFixture(t)
	insertTransitionIntent(t, db, now, transitionIntent{
		id: "i4", key: "new-4", state: "processing", source: "miyinvertor", epoch: 0, claimedBy: "other-worker",
	})
	started, err := outbox.commitSendStart(context.Background(), claimed{
		IntentID: "i4", DeliveryID: "delivery-i4", Key: "new-4", Kind: "start", SourceID: "miyinvertor",
		ClaimToken: "delivery-worker",
	})
	if !errors.Is(err, errClaimLost) {
		t.Fatalf("commit send start error = %v, want errClaimLost", err)
	}
	if started.Allowed {
		t.Fatal("send start committed for a delivery claimed by another worker")
	}
}

func TestActivationPersistsCancellationReasonAndProtectsSendStart(t *testing.T) {
	outbox, db, now := activationFixture(t)
	stamp := now.Format(time.RFC3339)
	if _, err := db.Exec(`INSERT INTO source_activation(id,source_id,activated_at,epoch) VALUES (1,'old',?,1)`, stamp); err != nil {
		t.Fatal(err)
	}
	insertTransitionIntent(t, db, now, transitionIntent{id: "cancel", key: "cancel", state: "pending", source: "old", epoch: 1})
	insertTransitionIntent(t, db, now, transitionIntent{id: "protected", key: "protected", state: "sending", source: "old", epoch: 1})
	if _, err := db.Exec(`UPDATE deliveries SET state='pending',claimed_by=NULL,claimed_until=NULL`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`UPDATE intents SET send_started_at=? WHERE id='protected'`, stamp); err != nil {
		t.Fatal(err)
	}
	if _, err := outbox.ActivateSource(context.Background(), "new"); err != nil {
		t.Fatalf("activate source: %v", err)
	}
	var state, reason, retry string
	if err := db.QueryRow(`SELECT state,COALESCE(terminal_reason_code,''),COALESCE(retry_disposition,'') FROM deliveries WHERE id='delivery-cancel'`).Scan(&state, &reason, &retry); err != nil {
		t.Fatal(err)
	}
	if state != "cancelled" || reason != "activation_changed" || retry != "not_retryable_before_send" {
		t.Fatalf("cancelled delivery = %s/%s/%s", state, reason, retry)
	}
	if state, started := intentStateOf(t, db, "protected"); state != "sending" || !started.Valid {
		t.Fatalf("protected intent = %s started=%v", state, started.Valid)
	}
	if err := db.QueryRow(`SELECT state FROM deliveries WHERE id='delivery-protected'`).Scan(&state); err != nil || state != "pending" {
		t.Fatalf("protected delivery = %s, err=%v", state, err)
	}
}

func TestActivationCancelsClaimedUnstartedDeliveryAtomically(t *testing.T) {
	outbox, db, now := activationFixture(t)
	stamp := now.Format(time.RFC3339)
	if _, err := db.Exec(`INSERT INTO source_activation(id,source_id,activated_at,epoch) VALUES (1,'old',?,1)`, stamp); err != nil {
		t.Fatal(err)
	}
	insertTransitionIntent(t, db, now, transitionIntent{id: "claimed", key: "claimed", state: "processing", source: "old", epoch: 1, claimedBy: "worker"})
	if _, err := db.Exec(`UPDATE deliveries SET state='pending',claimed_by=NULL,claimed_until=NULL WHERE id='delivery-claimed'`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TRIGGER claim_during_activation AFTER UPDATE OF source_id ON source_activation BEGIN
 UPDATE deliveries SET state='in_flight',claimed_by='worker' WHERE id='delivery-claimed';
 END`); err != nil {
		t.Fatal(err)
	}
	if _, err := outbox.ActivateSource(context.Background(), "new"); err != nil {
		t.Fatal(err)
	}
	var state, reason string
	if err := db.QueryRow(`SELECT state,COALESCE(terminal_reason_code,'') FROM deliveries WHERE id='delivery-claimed'`).Scan(&state, &reason); err != nil {
		t.Fatal(err)
	}
	if state != "in_flight" || reason != "" {
		t.Fatalf("claimed delivery = %s/%s", state, reason)
	}
	if state, _ := intentStateOf(t, db, "claimed"); state != "processing" {
		t.Fatalf("intent = %s", state)
	}
	decision, err := outbox.commitSendStart(context.Background(), claimed{
		IntentID: "claimed", DeliveryID: "delivery-claimed", Key: "claimed", Kind: "start", ClaimToken: "worker",
	})
	if err != nil || decision.Allowed {
		t.Fatalf("old-source send start allowed=%v err=%v", decision.Allowed, err)
	}
}

func TestActivationReconcilesLaterChunkFailure(t *testing.T) {
	outbox, db, now := activationFixture(t)
	var logs bytes.Buffer
	outbox.log = slog.New(slog.NewTextHandler(&logs, nil))
	stamp := now.Format(time.RFC3339)
	if _, err := db.Exec(`INSERT INTO source_activation(id,source_id,activated_at,epoch) VALUES (1,'old',?,1)`, stamp); err != nil {
		t.Fatal(err)
	}
	for i := range 205 {
		id := fmt.Sprintf("activation-%03d", i)
		insertTransitionIntent(t, db, now, transitionIntent{id: id, key: id, state: "pending", source: "old", epoch: 1})
	}
	if _, err := db.Exec(`UPDATE deliveries SET state='pending',claimed_by=NULL,claimed_until=NULL`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TRIGGER fail_activation_chunk BEFORE UPDATE ON deliveries
WHEN OLD.id='delivery-activation-150' AND NEW.state='cancelled' BEGIN SELECT RAISE(ABORT, 'injected'); END`); err != nil {
		t.Fatal(err)
	}
	if _, err := outbox.ActivateSource(context.Background(), "new"); err == nil {
		t.Fatal("expected later chunk failure")
	}
	var n int
	if err := db.QueryRow(`SELECT COUNT(*) FROM deliveries WHERE state='cancelled'`).Scan(&n); err != nil || n != 100 {
		t.Fatalf("committed cancellations=%d err=%v", n, err)
	}
	if _, err := db.Exec(`DROP TRIGGER fail_activation_chunk`); err != nil {
		t.Fatal(err)
	}
	if _, err := outbox.ProcessOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM deliveries WHERE state='cancelled' AND terminal_reason_code='activation_changed'`).Scan(&n); err != nil || n != 205 {
		t.Fatalf("reconciled cancellations=%d err=%v", n, err)
	}
	if got := strings.Count(logs.String(), "reason_code=activation_changed"); got != 205 {
		t.Fatalf("decision records=%d, want 205", got)
	}
	if _, err := outbox.ProcessOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := strings.Count(logs.String(), "reason_code=activation_changed"); got != 205 {
		t.Fatalf("duplicate decision records: got %d", got)
	}
}

func TestActivationCancelsStaleHeldAndDeliveryless(t *testing.T) {
	o, db, now := activationFixture(t)
	stamp := now.Format(time.RFC3339)
	if _, err := db.Exec(`INSERT INTO source_activation(id,source_id,activated_at,epoch) VALUES (1,'new',?,2)`, stamp); err != nil {
		t.Fatal(err)
	}
	for _, row := range []transitionIntent{
		{id: "blocker", key: "blocker", state: "pending", source: "old", epoch: 1},
		{id: "held", key: "held", state: "held", source: "new", epoch: 1},
		{id: "orphan", key: "orphan", state: "pending", source: "old", epoch: 1},
		{id: "valid-held", key: "valid-held", state: "held", source: "new", epoch: 2},
	} {
		insertTransitionIntent(t, db, now, row)
	}
	if _, err := db.Exec(`UPDATE deliveries SET state='pending',claimed_by=NULL,claimed_until=NULL`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`DELETE FROM deliveries WHERE intent_id='orphan'`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`UPDATE intents SET blocking_intent_id='blocker' WHERE id IN ('held','valid-held')`); err != nil {
		t.Fatal(err)
	}
	if _, err := o.reconcileActivation(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"blocker", "held", "orphan"} {
		if state, _ := intentStateOf(t, db, id); state != "cancelled" {
			t.Errorf("%s state=%s", id, state)
		}
	}
	if state, _ := intentStateOf(t, db, "valid-held"); state != "pending" {
		t.Errorf("current held state=%s, want pending", state)
	}
	var reason string
	if err := db.QueryRow(`SELECT terminal_reason_code FROM deliveries WHERE intent_id='held'`).Scan(&reason); err != nil || reason != "source_epoch_changed" {
		t.Fatalf("held reason=%q err=%v", reason, err)
	}
}

func TestHeldSuppressionPersistsReason(t *testing.T) {
	outbox, db, now := activationFixture(t)
	insertTransitionIntent(t, db, now, transitionIntent{id: "blocker", key: "blocker", state: "sending", source: "old", epoch: 1})
	insertTransitionIntent(t, db, now, transitionIntent{id: "held", key: "held", state: "held", source: "new", epoch: 2})
	if _, err := db.Exec(`UPDATE intents SET blocking_intent_id='blocker' WHERE id='held'`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`UPDATE deliveries SET state='pending',claimed_by=NULL,claimed_until=NULL WHERE id='delivery-held'`); err != nil {
		t.Fatal(err)
	}
	if err := outbox.withTx(context.Background(), func(tx *sql.Tx) error {
		_, err := outbox.resolveHeldIntents(context.Background(), tx, "blocker", "uncertain")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	var state, reason string
	if err := db.QueryRow(`SELECT state,COALESCE(terminal_reason_code,'') FROM deliveries WHERE id='delivery-held'`).Scan(&state, &reason); err != nil {
		t.Fatal(err)
	}
	if state != "skipped" || reason != "predecessor_uncertain" {
		t.Fatalf("held delivery = %s/%s", state, reason)
	}
}

func TestHeldSuppressionReconcilesBoundedChunksAndProtectsSendStart(t *testing.T) {
	o, db, now := activationFixture(t)
	var logs bytes.Buffer
	o.log = slog.New(slog.NewTextHandler(&logs, nil))
	insertTransitionIntent(t, db, now, transitionIntent{id: "accepted", key: "accepted", state: "sent"})
	for i := range 205 {
		id := fmt.Sprintf("held-%03d", i)
		insertTransitionIntent(t, db, now, transitionIntent{id: id, key: id, state: "held"})
	}
	insertTransitionIntent(t, db, now, transitionIntent{id: "protected", key: "protected", state: "held"})
	if _, err := db.Exec(`UPDATE intents SET blocking_intent_id='accepted' WHERE state='held';
UPDATE intents SET send_started_at='2026-11-23T12:00:00Z' WHERE id='protected';
UPDATE deliveries SET state='pending',claimed_by=NULL,claimed_until=NULL WHERE intent_id IN (SELECT id FROM intents WHERE state='held');
CREATE TRIGGER stop_held_second_chunk BEFORE UPDATE OF state ON deliveries
WHEN NEW.state='skipped' AND (SELECT count(*) FROM deliveries WHERE state='skipped') >= 100
BEGIN SELECT RAISE(ABORT,'injected failure'); END`); err != nil {
		t.Fatal(err)
	}
	if err := o.reconcileHeldIntents(context.Background()); err == nil {
		t.Fatal("expected second chunk failure")
	}
	var count int
	if err := db.QueryRow(`SELECT count(*) FROM deliveries WHERE state='skipped' AND terminal_reason_code='predecessor_terminal'`).Scan(&count); err != nil || count != 100 {
		t.Fatalf("first chunk=%d err=%v", count, err)
	}
	if got := strings.Count(logs.String(), "reason_code=predecessor_terminal"); got != 100 {
		t.Fatalf("first chunk logs=%d", got)
	}
	if _, err := db.Exec(`DROP TRIGGER stop_held_second_chunk`); err != nil {
		t.Fatal(err)
	}
	if err := o.reconcileHeldIntents(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := o.reconcileHeldIntents(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := strings.Count(logs.String(), "reason_code=predecessor_terminal"); got != 205 {
		t.Fatalf("committed logs=%d, want 205", got)
	}
	var state string
	if err := db.QueryRow(`SELECT state FROM deliveries WHERE id='delivery-protected'`).Scan(&state); err != nil || state != "pending" {
		t.Fatalf("protected delivery=%s err=%v", state, err)
	}
}
