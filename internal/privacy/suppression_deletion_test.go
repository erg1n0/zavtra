package privacy_test

import (
	"context"
	"fmt"
	"testing"

	"energy-mk/internal/identity"
)

func seedSuppression(t *testing.T, f *fixture, userID int64) {
	t.Helper()
	if _, err := f.db.Exec(`INSERT INTO notification_suppressions
 (id,user_id,profile_id,kind,boundary_kind,target_date,trigger_slot,source_id,region_id,operator_id,queue_key,source_epoch,reason_code,decided_at,expires_at)
 VALUES (?,?,?,'quiet_prewindow','pre','2026-11-18','2026-11-17T20:00:00Z','official','mk','mk-op','1.1',1,'snapshot_absent','2026-11-17T12:00:00Z','2027-05-16T12:00:00Z')`,
		fmt.Sprintf("%032x", userID), userID, fmt.Sprintf("profile-%d", userID)); err != nil {
		t.Fatalf("seed suppression: %v", err)
	}
}

// A deletion request removes existing private diagnostics in the same commit as
// the admission flags. Rolling back must restore both linkage and accounting.
func TestRequestDeletionRemovesSuppressionsAtomically(t *testing.T) {
	f := newFixture(t)
	f.addUser(t, 7)
	f.addUser(t, 8)
	seedSuppression(t, f, 7)
	seedSuppression(t, f, 8)
	svc, logs := newLoggingService(t, f)
	ctx := context.Background()
	tx, err := f.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := svc.WithTx(tx).RequestDeletion(ctx, identity.UserID(7)); err != nil {
		t.Fatal(err)
	}
	if got := countTx(t, tx, `SELECT COUNT(*) FROM notification_suppressions WHERE user_id=7`); got != 0 {
		t.Errorf("transaction-local suppressions = %d, want 0", got)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if got := f.count(t, `SELECT COUNT(*) FROM notification_suppressions WHERE user_id=7`); got != 1 {
		t.Fatalf("rollback lost suppression: %d", got)
	}
	if got := f.count(t, `SELECT row_count FROM notification_suppression_totals`); got != 2 {
		t.Fatalf("rollback changed accounting: %d", got)
	}
	if _, err := svc.RequestDeletion(ctx, identity.UserID(7)); err != nil {
		t.Fatal(err)
	}
	assertSuppressionDeletion(t, f)
	if logs.Len() != 0 {
		t.Fatal("privacy deletion emitted operational diagnostics")
	}
}

// Completion must also handle requests recorded by an older binary, which did
// not erase suppressions at request time.
func TestCompleteDeletionRemovesLegacySuppressionsAtomically(t *testing.T) {
	f := newFixture(t)
	f.addUser(t, 7)
	f.addUser(t, 8)
	seedSuppression(t, f, 7)
	seedSuppression(t, f, 8)
	if _, err := f.db.Exec(`INSERT INTO deletion_requests(id,user_id,requested_at,state)
VALUES ('legacy-request',7,'2026-11-17T12:00:00Z','pending')`); err != nil {
		t.Fatal(err)
	}
	svc, logs := newLoggingService(t, f)
	if _, err := f.db.Exec(`CREATE TRIGGER reject_user_deletion BEFORE DELETE ON users
WHEN OLD.id=7 BEGIN SELECT RAISE(ABORT,'injected deletion failure'); END`); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.CompleteDeletion(context.Background(), "admin1", identity.UserID(7)); err == nil {
		t.Fatal("completion succeeded despite injected failure")
	}
	for _, table := range []string{"users", "profiles", "notification_suppressions", "intents", "deliveries"} {
		column := "user_id"
		if table == "users" {
			column = "id"
		}
		if got := f.count(t, "SELECT COUNT(*) FROM "+table+" WHERE "+column+"=7"); got != 1 {
			t.Errorf("failed completion changed %s: %d", table, got)
		}
	}
	if got := f.count(t, `SELECT row_count FROM notification_suppression_totals`); got != 2 {
		t.Fatalf("failed completion changed accounting: %d", got)
	}
	if f.sender.calls != 0 {
		t.Fatal("failed deletion sent confirmation")
	}
	if _, err := f.db.Exec(`DROP TRIGGER reject_user_deletion`); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.CompleteDeletion(context.Background(), "admin1", identity.UserID(7)); err != nil {
		t.Fatal(err)
	}
	assertSuppressionDeletion(t, f)
	if logs.Len() != 0 {
		t.Fatal("privacy completion emitted operational diagnostics")
	}
}

func assertSuppressionDeletion(t *testing.T, f *fixture) {
	t.Helper()
	for _, table := range []string{"notification_suppressions", "notification_suppression_profile_counts", "notification_suppression_day_counts"} {
		column, value := "profile_id", any("profile-7")
		if table == "notification_suppressions" {
			column, value = "user_id", int64(7)
		}
		if got := f.count(t, "SELECT COUNT(*) FROM "+table+" WHERE "+column+"=?", value); got != 0 {
			t.Errorf("%s retained private linkage: %d", table, got)
		}
	}
	if got := f.count(t, `SELECT COUNT(*) FROM notification_suppressions WHERE user_id=8`); got != 1 {
		t.Errorf("unrelated suppression count = %d", got)
	}
	if got := f.count(t, `SELECT row_count FROM notification_suppression_totals`); got != 1 {
		t.Errorf("global accounting = %d, want 1", got)
	}
}
