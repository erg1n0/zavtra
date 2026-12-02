package app

import (
	"context"
	"fmt"
	"testing"

	"energy-mk/internal/delivery"
)

// TestRevivedFailedIntentCannotExceedRetryBudget spans the full path from a
// failed intent whose attempt budget is spent, through the content-revision
// revival that reuses the key, to an actual outbox dispatch pass.
//
// The documented contract is that re-presenting a key can never restart the
// retry budget (storeAlertIntent) and that retries stay within the configured
// bounds (notification-delivery: "Retry bounds for undelivered attempts").
// A failed intent that already recorded MaxAttempts transport calls therefore
// holds no remaining budget: reviving it with changed content must not cause
// another transport call, and the attempt ledger must stay unchanged.
func TestRevivedFailedIntentCannotExceedRetryBudget(t *testing.T) {
	const maxAttempts = 5
	f := newGateFixture(t)
	f.activate("miyinvertor", 5)
	const (
		key     = "spent-budget-key"
		subject = "start-1.1-2026-11-23T09:30"
	)
	f.seedIntent(key, "miyinvertor", subject, "failed", true, "")
	f.exec(`UPDATE deliveries SET state='failed' WHERE intent_id=?`, key)
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		f.exec(`INSERT INTO delivery_attempts(id,delivery_id,attempt,started_at,finished_at,outcome,error_class)
VALUES (?,?,?,?,?,'rejected','permanent')`,
			fmt.Sprintf("attempt-%d", attempt), "delivery-"+key, attempt, gateStamp, gateStamp)
	}

	// A changed payload is a content revision, so the key revives. The
	// revival keeps the single intent identity and the attempt ledger.
	revision := gateCandidate(key, "miyinvertor", subject)
	revision.Payload = []byte(`{"kind":"start","profile_id":"` + gateProfileID + `","text":"revised"}`)
	revision.PayloadHash = "revised-hash"
	created, err := f.intents().Insert(context.Background(), revision)
	if err != nil {
		t.Fatalf("insert content revision: %v", err)
	}
	if !created {
		t.Fatal("content revision did not revive the failed key")
	}
	if state, _, _, _ := f.intentState(key); state != "pending" {
		t.Fatalf("revived intent state = %q, want pending", state)
	}
	if got := f.count(`SELECT COUNT(*) FROM delivery_attempts WHERE delivery_id=?`, "delivery-"+key); got != maxAttempts {
		t.Fatalf("attempt rows after revival = %d, want the spent budget preserved at %d", got, maxAttempts)
	}

	// Dispatch the revived intent. Its budget is already spent, so the outbox
	// must not call the transport again.
	sender := &countingSender{}
	outbox, err := delivery.NewOutbox(f.db, delivery.Options{
		Clock:      f.now,
		Sender:     sender,
		Recipients: alwaysRecipient{},
		Config:     delivery.Config{MaxAttempts: maxAttempts},
		Pacer:      immediatePacer{},
		Jitter:     func() float64 { return 0.5 },
	})
	if err != nil {
		t.Fatalf("new outbox: %v", err)
	}
	if _, err := outbox.ProcessOnce(context.Background()); err != nil {
		t.Fatalf("dispatch revived intent: %v", err)
	}

	if got := sender.count(); got != 0 {
		t.Errorf("transport calls after spent retry budget = %d, want 0", got)
	}
	if got := f.count(`SELECT COUNT(*) FROM delivery_attempts WHERE delivery_id=?`, "delivery-"+key); got != maxAttempts {
		t.Fatalf("attempt rows after dispatch = %d, want the spent budget preserved at %d", got, maxAttempts)
	}
	if got := f.count(`SELECT COALESCE(MAX(attempt),0) FROM delivery_attempts WHERE delivery_id=?`, "delivery-"+key); got != maxAttempts {
		t.Fatalf("max recorded attempt = %d, want %d", got, maxAttempts)
	}
}
