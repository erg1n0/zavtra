package delivery

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"energy-mk/internal/identity"
	"energy-mk/internal/store"
)

var errBatchUnsupported = fmt.Errorf("delivery: batch transaction requires database/sql transactions")

// BatchRequest describes one claimed fixed-window digest at its final pre-send
// check. It never carries message text: the hook renders the digest from the
// latest authoritative usable snapshot at that instant.
type BatchRequest struct {
	BatchID   int64
	IntentKey string
	ProfileID string
	UserID    identity.UserID
	ChatID    identity.ChatID
	ExpiresAt time.Time
	Now       time.Time
}

// BatchPrepare is the final pre-send decision for one digest attempt. Text is
// used only for this attempt and is never persisted back onto the intent.
// Suppress cancels the attempt without sending and closes the generation.
//
// For an oversized digest the hook also returns the frozen continuation parts
// (rows 2..N in order) and their Group. finishSent persists them through
// store.InsertFrozenIntentsTx inside the same terminal transaction that marks
// the root intent sent, so a tail row exists only if part 1 was durably
// accepted. Tail is nil for a one-part digest, and Group is then empty.
type BatchPrepare struct {
	Text     string
	Tail     []store.FrozenIntent
	Group    string
	Suppress bool
	Reason   string
}

// BatchHook owns the digest pre-send transaction and generation closure. It is
// implemented in the app layer, so the delivery package never imports the
// alert or schedule packages. Prepare runs inside the outbox transaction that
// asserts the in-flight claim, rechecks scope and toggles, consumes journal
// revisions, extends the reservation, and consumes held events; returning an
// error rolls the whole transaction back and the attempt is retried.
type BatchHook interface {
	Prepare(ctx context.Context, tx *sql.Tx, request BatchRequest) (BatchPrepare, error)
	// Terminal closes the generation of a batch intent after any terminal
	// delivery outcome. A second close is a no-op.
	Terminal(ctx context.Context, tx *sql.Tx, batchID int64, outcome string) error
}

// batchIdentity resolves the digest generation bound to an intent. The digest
// dedup key is the canonical identity; an explicit payload batch_id is accepted
// for forward compatibility.
func batchIdentity(item claimed) (int64, bool) {
	if item.Payload.BatchID > 0 {
		return item.Payload.BatchID, true
	}
	return store.GenerationBatchID(item.Key)
}

// prepareBatch runs the hook inside one transaction that first re-asserts the
// claim this worker still holds. A cancelled, requeued, or same-worker
// reclaimed claim suppresses the attempt without replaying it later and
// without invoking the mutating hook.
func (o *Outbox) prepareBatch(ctx context.Context, item claimed, batchID int64) (BatchPrepare, error) {
	var prepared BatchPrepare
	err := o.withTx(ctx, func(tx *sql.Tx) error {
		if tx == nil {
			return errBatchUnsupported
		}
		// The guarded write acquires the claim recheck in this transaction.
		// State alone is insufficient: a same-worker reclaim keeps the state
		// and the owner while replacing the claim identity.
		update, err := tx.ExecContext(ctx, `
UPDATE deliveries SET claimed_until=claimed_until
WHERE id=? AND state='in_flight' AND claimed_by=?
 AND EXISTS (SELECT 1 FROM intents WHERE id=? AND state='processing')`,
			item.DeliveryID, item.ClaimToken, item.IntentID)
		if err != nil {
			return fmt.Errorf("assert batch claim: %w", store.Translate(err))
		}
		affected, err := update.RowsAffected()
		if err != nil {
			return fmt.Errorf("count asserted batch claim: %w", err)
		}
		if affected == 0 {
			prepared = BatchPrepare{Suppress: true, Reason: "cancelled_at_dispatch"}
			return nil
		}
		prepared, err = o.batch.Prepare(ctx, tx, BatchRequest{
			BatchID:   batchID,
			IntentKey: item.Key,
			ProfileID: item.ProfileID,
			UserID:    item.UserID,
			ChatID:    item.ChatID,
			ExpiresAt: item.ExpiresAt,
			Now:       o.now(),
		})
		return err
	})
	return prepared, err
}

// closeBatch closes the generation of a batch intent inside the caller's
// transaction. Non-batch intents and an unwired hook are no-ops.
func (o *Outbox) closeBatch(ctx context.Context, tx *sql.Tx, item claimed, outcome string) error {
	if o.batch == nil {
		return nil
	}
	batchID, ok := batchIdentity(item)
	if !ok {
		return nil
	}
	return o.batch.Terminal(ctx, tx, batchID, outcome)
}

// closeBatchKey closes the generation bound to a digest dedup key inside the
// caller's transaction. Non-batch intents and an unwired hook are no-ops.
func (o *Outbox) closeBatchKey(ctx context.Context, tx *sql.Tx, key, outcome string) error {
	if o.batch == nil {
		return nil
	}
	batchID, ok := store.GenerationBatchID(key)
	if !ok {
		return nil
	}
	return o.batch.Terminal(ctx, tx, batchID, outcome)
}
