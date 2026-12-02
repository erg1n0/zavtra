package delivery

import (
	"context"
	"database/sql"
	"path/filepath"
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
	id       string
	key      string
	state    string
	source   string
	epoch    int64
	claimedBy string
}

// insertTransitionIntent seeds the exact rows a claimed dispatch holds just
// before the durable send-start transition.
func insertTransitionIntent(t *testing.T, db *sql.DB, now time.Time, intent transitionIntent) {
	t.Helper()
	stamp := now.Format(time.RFC3339)
	if _, err := db.Exec(`
INSERT INTO intents(id,dedup_key,user_id,profile_id,kind,payload,payload_hash,state,
 not_before,expires_at,created_at,updated_at,source_id,source_epoch)
VALUES (?,?,7,NULL,'start','{"text":"body"}','hash',?,?,?,?,?,?,?)`,
		intent.id, intent.key, intent.state, stamp, stamp, stamp, stamp, intent.source, intent.epoch); err != nil {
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
		IntentID: "i1", DeliveryID: "delivery-i1", Key: "old-1", ClaimToken: "delivery-worker",
	})
	if err != nil {
		t.Fatalf("commit send start: %v", err)
	}
	if started {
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
		IntentID: "i2", DeliveryID: "delivery-i2", Key: "old-2", SourceID: "ranok", SourceEpoch: 1,
		ClaimToken: "delivery-worker",
	})
	if err != nil {
		t.Fatalf("commit send start: %v", err)
	}
	if started {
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
		IntentID: "i3", DeliveryID: "delivery-i3", Key: "new-3", SourceID: "miyinvertor", SourceEpoch: 2,
		ClaimToken: "delivery-worker",
	})
	if err != nil {
		t.Fatalf("commit send start: %v", err)
	}
	if !started {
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
		IntentID: "i4", DeliveryID: "delivery-i4", Key: "new-4", SourceID: "miyinvertor",
		ClaimToken: "delivery-worker",
	})
	if err != nil {
		t.Fatalf("commit send start: %v", err)
	}
	if started {
		t.Fatal("send start committed for a delivery claimed by another worker")
	}
}
