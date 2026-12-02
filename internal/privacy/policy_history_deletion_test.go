package privacy_test

import (
	"context"
	"testing"

	"energy-mk/internal/identity"
)

// A deletion transaction removes the user's persisted policy history along
// with every other user-linked row.
func TestCompleteDeletionRemovesPolicyHistory(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	f.addUser(t, 7)
	if _, err := f.svc.RequestDeletion(ctx, identity.UserID(7)); err != nil {
		t.Fatalf("request deletion: %v", err)
	}
	now := f.clock.Now().UTC().Format("2006-01-02T15:04:05Z07:00")
	if _, err := f.db.Exec(`
INSERT INTO profile_policy_history(user_id, kind, effective_from, effective_to, payload, captured_at)
VALUES (7, 'quiet', ?, '2026-11-17T13:00:00Z', '{"start_minute":null,"end_minute":null}', ?)`, now, now); err != nil {
		t.Fatalf("seed policy history: %v", err)
	}
	if got := f.count(t, `SELECT COUNT(*) FROM profile_policy_history WHERE user_id=7`); got != 1 {
		t.Fatalf("seeded policy rows = %d, want 1", got)
	}
	if _, err := f.svc.CompleteDeletion(ctx, "admin1", identity.UserID(7)); err != nil {
		t.Fatalf("complete deletion: %v", err)
	}
	if got := f.count(t, `SELECT COUNT(*) FROM profile_policy_history WHERE user_id=7`); got != 0 {
		t.Errorf("policy rows after deletion = %d, want 0", got)
	}
}
