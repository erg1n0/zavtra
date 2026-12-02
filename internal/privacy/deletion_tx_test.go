package privacy_test

import (
	"context"
	"database/sql"
	"testing"

	"energy-mk/internal/identity"
)

// A transaction-bound privacy service must record and expose the request only
// after the transaction commits, so a Telegram deletion and the menu removal
// that accompanies it can share one atomic commit.
func TestRequestDeletionHonoursBoundTransaction(t *testing.T) {
	f := newFixture(t)
	f.addUser(t, 7)
	ctx := context.Background()

	tx, err := f.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin transaction: %v", err)
	}
	if _, err := f.svc.WithTx(tx).RequestDeletion(ctx, identity.UserID(7)); err != nil {
		t.Fatalf("request deletion in transaction: %v", err)
	}
	// store.Open pins the pool to a single connection, so querying f.db while the
	// transaction holds that connection would deadlock. Inspect the transaction-local
	// state through the bound transaction and prove it is invisible after rollback.
	if got := countTx(t, tx, `SELECT COUNT(*) FROM deletion_requests WHERE user_id = 7`); got != 1 {
		t.Fatalf("transaction-local deletion requests = %d, want 1", got)
	}
	if got := countTx(t, tx, `SELECT COUNT(*) FROM users WHERE id = 7 AND deletion_requested = 1`); got != 1 {
		t.Fatalf("transaction-local user flag = %d, want 1", got)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("rollback: %v", err)
	}
	if got := f.count(t, `SELECT COUNT(*) FROM deletion_requests WHERE user_id = 7`); got != 0 {
		t.Fatalf("rolled-back deletion requests = %d, want 0", got)
	}
	if got := f.count(t, `SELECT COUNT(*) FROM users WHERE id = 7 AND deletion_requested = 1`); got != 0 {
		t.Fatalf("rolled-back user flag = %d, want 0", got)
	}

	tx, err = f.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin transaction: %v", err)
	}
	request, err := f.svc.WithTx(tx).RequestDeletion(ctx, identity.UserID(7))
	if err != nil {
		t.Fatalf("request deletion in transaction: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}
	pending, err := f.svc.PendingDeletions(ctx)
	if err != nil {
		t.Fatalf("list pending deletions: %v", err)
	}
	if len(pending) != 1 || pending[0].ID != request.ID || pending[0].UserID != identity.UserID(7) {
		t.Fatalf("pending deletions = %+v, want the committed request", pending)
	}
	if got := f.count(t, `SELECT COUNT(*) FROM users WHERE id = 7 AND deletion_requested = 1`); got != 1 {
		t.Fatalf("user flag not committed")
	}
	if got := f.count(t, `SELECT COUNT(*) FROM profiles WHERE user_id = 7 AND deletion_requested = 1`); got != 1 {
		t.Fatalf("profile flag not committed")
	}
	if got := f.count(t, `SELECT COUNT(*) FROM deletion_requests WHERE user_id = 7`); got != 1 {
		t.Fatalf("deletion request rows after commit = %d, want 1", got)
	}
}

func countTx(t *testing.T, tx *sql.Tx, query string, args ...any) int {
	t.Helper()
	var n int
	if err := tx.QueryRow(query, args...).Scan(&n); err != nil {
		t.Fatalf("count in transaction %q: %v", query, err)
	}
	return n
}
