package delivery

import (
	"context"
	"database/sql"
	"testing"
	"time"
)

// interruptedFixture seeds one live in-flight attempt claimed by this worker
// and a held duplicate waiting behind it, then returns the exact interrupted
// selection Recover would make for that attempt.
func interruptedFixture(t *testing.T) (*Outbox, *sql.DB, time.Time, interrupted) {
	t.Helper()
	outbox, db, now := activationFixture(t)
	insertTransitionIntent(t, db, now, transitionIntent{
		id: "i1", key: "old-1", state: "processing", claimedBy: "delivery-worker",
	})
	stamp := now.Format(time.RFC3339)
	if _, err := db.Exec(`
INSERT INTO delivery_attempts(id,delivery_id,attempt,started_at,outcome)
VALUES ('attempt-1','delivery-i1',1,?,'in_flight')`, stamp); err != nil {
		t.Fatalf("insert in-flight attempt: %v", err)
	}
	insertHeldDuplicate(t, db, now, "i1")
	found, err := outbox.selectInterrupted(context.Background())
	if err != nil {
		t.Fatalf("select interrupted attempt: %v", err)
	}
	if len(found) != 1 {
		t.Fatalf("interrupted selections = %d, want 1", len(found))
	}
	return outbox, db, now, found[0]
}
func TestRecoveryRecordsRestartUnknownFacts(t *testing.T) {
	outbox, db, now, entry := interruptedFixture(t)
	attempt, err := outbox.recoverInterrupted(context.Background(), entry, now)
	if err != nil || attempt != 1 {
		t.Fatalf("recovery = %d, %v", attempt, err)
	}
	var version, descriptionVersion, terminalAttempt int
	var reason, retry string
	if err := db.QueryRow(`SELECT diagnostic_version, terminal_reason_code, terminal_description_version, terminal_attempt, retry_disposition FROM deliveries WHERE id=?`, entry.deliveryID).
		Scan(&version, &reason, &descriptionVersion, &terminalAttempt, &retry); err != nil {
		t.Fatalf("read recovery facts: %v", err)
	}
	if version != 1 || reason != "restart_unknown" || descriptionVersion != 1 || terminalAttempt != 1 || retry != "no_retry_possible_acceptance" {
		t.Fatalf("recovery facts = %d/%s/%d/%d/%s", version, reason, descriptionVersion, terminalAttempt, retry)
	}
}

// insertHeldDuplicate seeds a new-source intent held behind a blocking intent.
func insertHeldDuplicate(t *testing.T, db *sql.DB, now time.Time, blockingID string) {
	t.Helper()
	stamp := now.Format(time.RFC3339)
	if _, err := db.Exec(`
INSERT INTO intents(id,dedup_key,user_id,profile_id,kind,payload,payload_hash,state,
 not_before,expires_at,created_at,updated_at,source_id,source_epoch,blocking_intent_id)
VALUES ('i-held','held-new',7,NULL,'start','{"text":"held"}','hash','held',?,?,?,?,'miyinvertor',1,?)`,
		stamp, stamp, stamp, stamp, blockingID); err != nil {
		t.Fatalf("insert held duplicate: %v", err)
	}
	if _, err := db.Exec(`
INSERT INTO deliveries(id,intent_id,user_id,chat_id,state,created_at,updated_at)
VALUES ('delivery-i-held','i-held',7,7,'pending',?,?)`, stamp, stamp); err != nil {
		t.Fatalf("insert held duplicate delivery: %v", err)
	}
}

// TestRecoveryLeavesRetryCommittedAfterSelection covers the selection -> retry
// -> recovery interleaving: Recover selects a delivery as in flight, the live
// worker then proves its attempt undelivered and commits a retry, and recovery
// runs its transaction against the stale selection. The provably undelivered
// retry must stand, and the duplicate held behind it must not be suppressed as
// uncertain.
func TestRecoveryLeavesRetryCommittedAfterSelection(t *testing.T) {
	outbox, db, now, entry := interruptedFixture(t)

	item := claimed{DeliveryID: entry.deliveryID, IntentID: entry.intentID, Key: entry.key, ClaimToken: entry.claimedBy}
	state, err := outbox.finishRetry(context.Background(), item, 1, ClassRateLimited, 0, 30*time.Second)
	if err != nil {
		t.Fatalf("commit retry: %v", err)
	}
	if state != "pending" {
		t.Fatalf("retry state = %q, want pending", state)
	}

	if _, err := outbox.recoverInterrupted(context.Background(), entry, now); err != nil {
		t.Fatalf("recover stale selection: %v", err)
	}

	intent, deliveryState := recoveryState(t, db, "old-1")
	if intent != "pending" || deliveryState != "pending" {
		t.Fatalf("states = %s/%s, want the provably undelivered retry preserved", intent, deliveryState)
	}
	var outcome string
	var finished sql.NullString
	if err := db.QueryRow(`SELECT outcome, finished_at FROM delivery_attempts WHERE id='attempt-1'`).
		Scan(&outcome, &finished); err != nil {
		t.Fatalf("read attempt: %v", err)
	}
	if outcome != "undelivered" || !finished.Valid {
		t.Fatalf("attempt = %q finished=%v, want the closed undelivered attempt", outcome, finished.Valid)
	}
	held, blocking := recoveryHeld(t, db)
	if held != "held" || !blocking.Valid || blocking.String != "i1" {
		t.Fatalf("held duplicate = %q blocking=%v, want held behind the pending retry", held, blocking)
	}
}

// TestRecoveryLeavesReclaimedDelivery covers the claim half of the recheck: if
// the retry was committed and a different worker reclaimed the delivery before
// recovery's transaction, recovery must not settle the new live claim.
func TestRecoveryLeavesReclaimedDelivery(t *testing.T) {
	outbox, db, now, entry := interruptedFixture(t)

	item := claimed{DeliveryID: entry.deliveryID, IntentID: entry.intentID, Key: entry.key, ClaimToken: entry.claimedBy}
	if _, err := outbox.finishRetry(context.Background(), item, 1, ClassRateLimited, 0, 30*time.Second); err != nil {
		t.Fatalf("commit retry: %v", err)
	}
	stamp := now.Format(time.RFC3339)
	if _, err := db.Exec(`
UPDATE deliveries SET state='in_flight', claimed_by='other-worker', claimed_until=? WHERE id='delivery-i1'`,
		stamp); err != nil {
		t.Fatalf("simulate reclaim: %v", err)
	}
	if _, err := db.Exec(`
INSERT INTO delivery_attempts(id,delivery_id,attempt,started_at,outcome)
VALUES ('attempt-2','delivery-i1',2,?,'in_flight')`, stamp); err != nil {
		t.Fatalf("insert reclaimed attempt: %v", err)
	}

	if _, err := outbox.recoverInterrupted(context.Background(), entry, now); err != nil {
		t.Fatalf("recover stale selection: %v", err)
	}

	var deliveryState, claimedBy string
	if err := db.QueryRow(`SELECT state, COALESCE(claimed_by,'') FROM deliveries WHERE id='delivery-i1'`).
		Scan(&deliveryState, &claimedBy); err != nil {
		t.Fatalf("read delivery: %v", err)
	}
	if deliveryState != "in_flight" || claimedBy != "other-worker" {
		t.Fatalf("delivery = %s/%s, want the new live claim untouched", deliveryState, claimedBy)
	}
	var outcome string
	var finished sql.NullString
	if err := db.QueryRow(`SELECT outcome, finished_at FROM delivery_attempts WHERE id='attempt-2'`).
		Scan(&outcome, &finished); err != nil {
		t.Fatalf("read reclaimed attempt: %v", err)
	}
	if outcome != "in_flight" || finished.Valid {
		t.Fatalf("attempt = %q finished=%v, want the reclaimed attempt still open", outcome, finished.Valid)
	}
}

// TestRecoveryLeavesSameOwnerReclaim covers the ABA race in claim identity:
// recovery selects an interrupted attempt, the same worker proves it
// undelivered and reclaims the delivery, and recovery then runs its transaction
// against the stale selection. Ownership alone cannot distinguish the two
// claims, so the reclaim carries a fresh per-claim token; the stale selection
// must not settle the new claim, close its open attempt, or suppress the held
// duplicate. A fresh selection of the new claim is the control and does settle.
func TestRecoveryLeavesSameOwnerReclaim(t *testing.T) {
	outbox, db, now, entry := interruptedFixture(t)
	ctx := context.Background()

	// The live worker proves its attempt undelivered and commits a retry.
	item := claimed{DeliveryID: entry.deliveryID, IntentID: entry.intentID, Key: entry.key, ClaimToken: entry.claimedBy}
	state, err := outbox.finishRetry(ctx, item, 1, ClassRateLimited, 0, 0)
	if err != nil {
		t.Fatalf("commit retry: %v", err)
	}
	if state != "pending" {
		t.Fatalf("retry state = %q, want pending", state)
	}

	// The same worker reclaims the delivery at the same fixed clock.
	reclaimed, ok, err := outbox.claim(ctx)
	if err != nil {
		t.Fatalf("reclaim delivery: %v", err)
	}
	if !ok {
		t.Fatal("same worker did not reclaim the retried delivery")
	}
	if reclaimed.DeliveryID != entry.deliveryID {
		t.Fatalf("reclaimed delivery = %s, want %s", reclaimed.DeliveryID, entry.deliveryID)
	}
	var newToken string
	if err := db.QueryRow(`SELECT COALESCE(claimed_by,'') FROM deliveries WHERE id=?`, entry.deliveryID).Scan(&newToken); err != nil {
		t.Fatalf("read reclaimed claim: %v", err)
	}
	if _, err := outbox.startAttempt(ctx, reclaimed, now, 2); err != nil {
		t.Fatalf("record reclaimed attempt: %v", err)
	}

	// Recovery runs its transaction against the stale selection.
	settled, err := outbox.recoverInterrupted(ctx, entry, now)
	if err != nil {
		t.Fatalf("recover stale selection: %v", err)
	}
	if settled != 0 {
		t.Fatalf("recovered attempt = %d, want the stale selection not to settle", settled)
	}
	if newToken == "" || newToken == entry.claimedBy {
		t.Fatalf("reclaimed claim token = %q, want a fresh token distinct from %q", newToken, entry.claimedBy)
	}
	if deliveryState, claimedBy := recoveryDelivery(t, db, entry.deliveryID); deliveryState != "in_flight" || claimedBy != newToken {
		t.Fatalf("delivery = %s/%s, want the new live claim untouched", deliveryState, claimedBy)
	}
	if outcome, finished := recoveryAttemptAt(t, db, entry.deliveryID, 2); outcome != "in_flight" || finished.Valid {
		t.Fatalf("attempt = %q finished=%v, want the reclaimed attempt still open", outcome, finished.Valid)
	}
	if intent, _ := recoveryState(t, db, "old-1"); intent != "processing" {
		t.Fatalf("intent = %q, want it still processing", intent)
	}
	if held, blocking := recoveryHeld(t, db); held != "held" || !blocking.Valid || blocking.String != "i1" {
		t.Fatalf("held duplicate = %q blocking=%v, want held behind the live claim", held, blocking.Valid)
	}

	// Control: a fresh selection of the current claim is settled.
	found, err := outbox.selectInterrupted(ctx)
	if err != nil {
		t.Fatalf("select current claim: %v", err)
	}
	if len(found) != 1 || found[0].claimedBy != newToken {
		t.Fatalf("selections = %d token=%q, want the current claim", len(found), newToken)
	}
	settled, err = outbox.recoverInterrupted(ctx, found[0], now)
	if err != nil {
		t.Fatalf("recover current claim: %v", err)
	}
	if settled != 2 {
		t.Fatalf("recovered attempt = %d, want the current claim settled", settled)
	}
	if deliveryState, claimedBy := recoveryDelivery(t, db, entry.deliveryID); deliveryState != "uncertain" || claimedBy != "" {
		t.Fatalf("delivery = %s/%s, want the current claim settled uncertain", deliveryState, claimedBy)
	}
	if outcome, finished := recoveryAttemptAt(t, db, entry.deliveryID, 2); outcome != "uncertain" || !finished.Valid {
		t.Fatalf("attempt = %q finished=%v, want the current attempt closed uncertain", outcome, finished.Valid)
	}
	if held, _ := recoveryHeld(t, db); held != "skipped" {
		t.Fatalf("held duplicate = %q, want it suppressed behind the uncertain send", held)
	}
}

func recoveryState(t *testing.T, db *sql.DB, key string) (intent, deliveryState string) {
	t.Helper()
	if err := db.QueryRow(`
SELECT i.state, d.state FROM intents i JOIN deliveries d ON d.intent_id = i.id WHERE i.dedup_key=?`, key).
		Scan(&intent, &deliveryState); err != nil {
		t.Fatalf("read states for %s: %v", key, err)
	}
	return intent, deliveryState
}

func recoveryHeld(t *testing.T, db *sql.DB) (state string, blocking sql.NullString) {
	t.Helper()
	if err := db.QueryRow(`SELECT state, blocking_intent_id FROM intents WHERE id='i-held'`).
		Scan(&state, &blocking); err != nil {
		t.Fatalf("read held duplicate: %v", err)
	}
	return state, blocking
}

func recoveryDelivery(t *testing.T, db *sql.DB, id string) (state, claimedBy string) {
	t.Helper()
	if err := db.QueryRow(`SELECT state, COALESCE(claimed_by,'') FROM deliveries WHERE id=?`, id).
		Scan(&state, &claimedBy); err != nil {
		t.Fatalf("read delivery %s: %v", id, err)
	}
	return state, claimedBy
}

func recoveryAttemptAt(t *testing.T, db *sql.DB, deliveryID string, attempt int) (outcome string, finished sql.NullString) {
	t.Helper()
	if err := db.QueryRow(`SELECT outcome, finished_at FROM delivery_attempts WHERE delivery_id=? AND attempt=?`, deliveryID, attempt).
		Scan(&outcome, &finished); err != nil {
		t.Fatalf("read attempt %d of delivery %s: %v", attempt, deliveryID, err)
	}
	return outcome, finished
}

func TestShutdownDoesNotCancelProtectedSendStart(t *testing.T) {
	outbox, db, now, entry := interruptedFixture(t)
	if _, err := db.Exec(`UPDATE intents SET state='sending',send_started_at=? WHERE id=?`, now.Format(time.RFC3339), entry.intentID); err != nil {
		t.Fatal(err)
	}
	item := claimed{DeliveryID: entry.deliveryID, IntentID: entry.intentID, Key: entry.key, ClaimToken: entry.claimedBy}
	if err := outbox.releaseUnsent(context.Background(), item, 1, "cancelled"); err == nil {
		t.Fatal("shutdown settled a protected send-start")
	}
	if state, started := intentStateOf(t, db, entry.intentID); state != "sending" || !started.Valid {
		t.Fatalf("intent = %s started=%v", state, started.Valid)
	}
	if state, _ := recoveryDelivery(t, db, entry.deliveryID); state != "in_flight" {
		t.Fatalf("delivery = %s, want in_flight", state)
	}
}

func TestRecoveryRecordsUnknownAttemptAndNoRetry(t *testing.T) {
	outbox, db, now, entry := interruptedFixture(t)
	if n, err := outbox.recoverInterrupted(context.Background(), entry, now); err != nil || n != 1 {
		t.Fatalf("recover = %d, %v", n, err)
	}
	var reason, retry, transmission string
	var attempt int
	if err := db.QueryRow(`SELECT terminal_reason_code,retry_disposition,terminal_attempt FROM deliveries WHERE id=?`, entry.deliveryID).Scan(&reason, &retry, &attempt); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT transmission_knowledge FROM delivery_attempts WHERE delivery_id=? AND attempt=1`, entry.deliveryID).Scan(&transmission); err != nil {
		t.Fatal(err)
	}
	if reason != "restart_unknown" || retry != "no_retry_possible_acceptance" || attempt != 1 || transmission != "restart_unknown" {
		t.Fatalf("recovery facts = %s/%s/%d/%s", reason, retry, attempt, transmission)
	}
}
