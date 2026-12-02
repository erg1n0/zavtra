package delivery_test

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"energy-mk/internal/delivery"
	"energy-mk/internal/identity"
)

func TestRetentionPurgesOldRecordsAndDerivesAggregates(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7, 8}})
	f.enqueue(t, "old-sent", 7, nil)
	f.enqueue(t, "fresh-kept", 8, nil)
	mustProcess(t, f.outbox)

	// Age only the first delivery beyond the default retention period.
	old := f.clock.Now().Add(-181 * 24 * time.Hour).UTC().Format(time.RFC3339)
	if _, err := f.db.Exec(`UPDATE intents SET created_at=? WHERE dedup_key='old-sent'`, old); err != nil {
		t.Fatalf("age intent: %v", err)
	}
	if _, err := f.db.Exec(`UPDATE deliveries SET updated_at=? WHERE intent_id=(SELECT id FROM intents WHERE dedup_key='old-sent')`, old); err != nil {
		t.Fatalf("age delivery: %v", err)
	}

	retention, err := delivery.NewRetention(f.db, f.clock)
	if err != nil {
		t.Fatalf("new retention: %v", err)
	}
	report, err := retention.Purge(context.Background(), delivery.DefaultRetentionPolicy())
	if err != nil {
		t.Fatalf("purge: %v", err)
	}
	if report.DeliveriesRemoved != 1 {
		t.Fatalf("removed = %d, want 1", report.DeliveriesRemoved)
	}
	var remaining int
	if err := f.db.QueryRow(`SELECT COUNT(*) FROM intents WHERE dedup_key='old-sent'`).Scan(&remaining); err != nil {
		t.Fatalf("count old intent: %v", err)
	}
	if remaining != 0 {
		t.Fatalf("old intent still present")
	}
	if err := f.db.QueryRow(`SELECT COUNT(*) FROM intents WHERE dedup_key='fresh-kept'`).Scan(&remaining); err != nil {
		t.Fatalf("count fresh intent: %v", err)
	}
	if remaining != 1 {
		t.Fatal("fresh delivery record was purged")
	}
	var count int
	if err := f.db.QueryRow(`SELECT count FROM aggregates WHERE metric='sent'`).Scan(&count); err != nil {
		t.Fatalf("read aggregate: %v", err)
	}
	if count != 1 {
		t.Fatalf("aggregate count = %d, want 1", count)
	}

	// Aggregates expire 24 months (730 days) after they are derived. Drop the
	// remaining delivery first so later passes cannot derive a new aggregate
	// from it and extend the boundary under test.
	if _, err := f.db.Exec(`DELETE FROM intents`); err != nil {
		t.Fatalf("clear remaining records: %v", err)
	}
	f.clock.Advance(729 * 24 * time.Hour)
	if _, err := retention.Purge(context.Background(), delivery.DefaultRetentionPolicy()); err != nil {
		t.Fatalf("purge at 729 days: %v", err)
	}
	if got := aggregateCount(t, f.db); got != 1 {
		t.Fatalf("aggregates at 729 days = %d, want 1", got)
	}
	f.clock.Advance(2 * 24 * time.Hour)
	expiredReport, err := retention.Purge(context.Background(), delivery.DefaultRetentionPolicy())
	if err != nil {
		t.Fatalf("purge after 24 months: %v", err)
	}
	if expiredReport.AggregatesRemoved != 1 {
		t.Fatalf("removed aggregates = %d, want 1", expiredReport.AggregatesRemoved)
	}
	if got := aggregateCount(t, f.db); got != 0 {
		t.Fatalf("aggregates after 24 months = %d, want 0", got)
	}

	// A configured aggregate retention governs aggregates derived after the
	// policy takes effect.
	f.enqueue(t, "short-lived", 7, nil)
	mustProcess(t, f.outbox)
	aged := f.clock.Now().Add(-181 * 24 * time.Hour).UTC().Format(time.RFC3339)
	if _, err := f.db.Exec(`UPDATE intents SET created_at=? WHERE dedup_key='short-lived'`, aged); err != nil {
		t.Fatalf("age short-lived intent: %v", err)
	}
	if _, err := f.db.Exec(`UPDATE deliveries SET updated_at=? WHERE intent_id=(SELECT id FROM intents WHERE dedup_key='short-lived')`, aged); err != nil {
		t.Fatalf("age short-lived delivery: %v", err)
	}
	shortPolicy := delivery.RetentionPolicy{
		DeliveryRetention:  180 * 24 * time.Hour,
		AggregateRetention: 24 * time.Hour,
	}
	if _, err := retention.Purge(context.Background(), shortPolicy); err != nil {
		t.Fatalf("purge under short policy: %v", err)
	}
	if got := aggregateCount(t, f.db); got != 1 {
		t.Fatalf("aggregates under short policy = %d, want 1", got)
	}
	f.clock.Advance(25 * time.Hour)
	shortReport, err := retention.Purge(context.Background(), shortPolicy)
	if err != nil {
		t.Fatalf("purge past short retention: %v", err)
	}
	if shortReport.AggregatesRemoved != 1 {
		t.Fatalf("removed short-lived aggregates = %d, want 1", shortReport.AggregatesRemoved)
	}
	if got := aggregateCount(t, f.db); got != 0 {
		t.Fatalf("aggregates after short retention = %d, want 0", got)
	}
}

func aggregateCount(t *testing.T, db *sql.DB) int {
	t.Helper()
	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM aggregates`).Scan(&count); err != nil {
		t.Fatalf("count aggregates: %v", err)
	}
	return count
}

func TestRetentionRespectsCompletedDeletion(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{8}})
	f.enqueue(t, "deleted-user", 8, nil)
	mustProcess(t, f.outbox)
	if _, err := f.db.Exec(`UPDATE users SET deletion_requested=1 WHERE id=8`); err != nil {
		t.Fatalf("mark deletion: %v", err)
	}
	retention, err := delivery.NewRetention(f.db, f.clock)
	if err != nil {
		t.Fatalf("new retention: %v", err)
	}
	report, err := retention.Purge(context.Background(), delivery.DefaultRetentionPolicy())
	if err != nil {
		t.Fatalf("purge: %v", err)
	}
	if report.DeletedUsersPurged != 1 {
		t.Fatalf("deleted user records = %d, want 1", report.DeletedUsersPurged)
	}
	var count int
	if err := f.db.QueryRow(`SELECT COUNT(*) FROM intents WHERE dedup_key='deleted-user'`).Scan(&count); err != nil {
		t.Fatalf("count: %v", err)
	}
	if count != 0 {
		t.Fatal("fresh record of a deleted user survived retention")
	}
}
