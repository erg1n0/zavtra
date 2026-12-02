package app

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/profile"
	"energy-mk/internal/store"
)

// A lead change reschedules only pending pre-warnings. A digest tied to a fixed
// batch deadline keeps its not_before, so changing the warning lead never moves
// an already-fixed digest deadline.
func TestLeadChangeDoesNotMovePendingDigestNotBefore(t *testing.T) {
	f := newIntentFixture(t, nil)
	deadline := intentTestNow.Add(20 * time.Minute)
	digestKey := "batch:1"
	f.insertIntent(t, storedIntent{
		id: "digest-1", dedupKey: digestKey, profileID: f.profileID,
		kind: string(alert.KindDigest), payload: map[string]string{"kind": "digest"},
		state: string(alert.StatePending), notBefore: deadline, expiresAt: deadline.Add(time.Hour),
	})
	f.insertDelivery(t, "delivery-digest", "digest-1", 42, "pending")

	start := intentTestNow.Add(time.Hour)
	f.insertIntent(t, storedIntent{
		id: "pw-active", dedupKey: "pw|" + f.profileID + "|iv-1", profileID: f.profileID,
		kind: string(alert.KindPrewarning), payload: prewarningPayload(f.profileID, start, start.Add(time.Hour)),
		state: string(alert.StatePending), notBefore: intentTestNow.Add(45 * time.Minute), expiresAt: start.Add(time.Hour),
	})
	f.insertDelivery(t, "delivery-pw-active", "pw-active", 42, "pending")

	ctx := context.Background()
	if err := store.WithTx(ctx, f.db, func(tx *sql.Tx) error {
		_, err := f.service.WithTx(tx).ApplyInteractive(ctx, 42, profile.InteractiveChange{
			Kind:        profile.InteractiveLead,
			LeadMinutes: 30,
		})
		return err
	}); err != nil {
		t.Fatalf("apply lead change: %v", err)
	}

	want := deadline.UTC().Format(time.RFC3339)
	if got := f.intentNotBefore(t, "digest-1"); got != want {
		t.Fatalf("digest not_before = %q, want unchanged fixed deadline %q", got, want)
	}
	if got := f.intentState(t, "digest-1"); got != string(alert.StatePending) {
		t.Fatalf("digest state = %q, want pending", got)
	}
	if got := f.deliveryState(t, "delivery-digest"); got != "pending" {
		t.Fatalf("digest delivery state = %q, want pending", got)
	}
	if got := f.intentNotBefore(t, "pw-active"); got != intentTestNow.Add(30*time.Minute).UTC().Format(time.RFC3339) {
		t.Fatalf("prewarning not_before = %q, want the lead change to apply", got)
	}
}
