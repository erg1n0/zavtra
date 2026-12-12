package store

import (
	"context"
	"fmt"
	"testing"
	"time"
)

func TestNotificationCleanupQualifiesEachCohortBucketAndProtectsClaims(t *testing.T) {
	db, now := terminalFixture(t, 9)
	for user := 2; user <= 4; user++ {
		if _, err := db.Exec(`INSERT INTO users(id,chat_id,created_at,updated_at) VALUES(?,?,'now','now')`, user, 100+user); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Exec(`UPDATE deliveries SET diagnostic_version=0,state='sent',updated_at='2020-01-01T00:00:00Z'; UPDATE intents SET state='sent',updated_at='2020-01-01T00:00:00Z'; UPDATE deliveries SET user_id=2 WHERE id='d1'; UPDATE deliveries SET state='failed' WHERE id IN ('d2','d3','d4'); UPDATE deliveries SET state='in_flight',claimed_by='owner' WHERE id='d5'; UPDATE intents SET state='held' WHERE id='i6'; UPDATE deliveries SET claimed_by='owner' WHERE id='d7'; UPDATE users SET deletion_requested=1 WHERE id=4; UPDATE intents SET user_id=4 WHERE id='i8'; UPDATE deliveries SET user_id=4 WHERE id='d8'`); err != nil {
		t.Fatal(err)
	}
	p := NotificationCleanupPolicy{Now: now, Cutoff: now.Add(-time.Hour), AggregateExpiresAt: now.Add(time.Hour), MinGroup: 2}
	got, err := CleanupNotificationHistory(context.Background(), db, p)
	if err != nil {
		t.Fatal(err)
	}
	if got.RootsRemoved != 5 || got.AggregatesCreated != 1 {
		t.Fatalf("cleanup %+v", got)
	}
	a, err := ReadQualifiedNotificationAggregates(context.Background(), db, 2)
	if err != nil || len(a) != 1 {
		t.Fatalf("aggregates %v error %v", a, err)
	}
	if a[0].Metric != "sent" || a[0].Count != 2 || a[0].AnonymityFloor != 2 || a[0].AggregationVersion != 1 {
		t.Fatalf("aggregate %+v", a[0])
	}
	// A later single-person cohort must not qualify by adding to an earlier one.
	if _, err = db.Exec(`UPDATE deliveries SET claimed_by=NULL WHERE id='d7'`); err != nil {
		t.Fatal(err)
	}
	if _, err = CleanupNotificationHistory(context.Background(), db, p); err != nil {
		t.Fatal(err)
	}
	a, err = ReadQualifiedNotificationAggregates(context.Background(), db, 2)
	if err != nil || len(a) != 1 || a[0].Count != 2 {
		t.Fatalf("cross cohort combination %v %v", a, err)
	}
	for _, id := range []string{"i5", "i6", "i8"} {
		var n int
		if err = db.QueryRow(`SELECT count(*) FROM intents WHERE id=?`, id).Scan(&n); err != nil || n != 1 {
			t.Fatalf("protected %s count %d error %v", id, n, err)
		}
	}
}

func TestNotificationCleanupRootCohortBoundAndRollback(t *testing.T) {
	db, now := terminalFixture(t, 110)
	if _, err := db.Exec(`UPDATE deliveries SET diagnostic_version=0,state='sent',updated_at='2020-01-01T00:00:00Z'; UPDATE intents SET state='sent',updated_at='2020-01-01T00:00:00Z'`); err != nil {
		t.Fatal(err)
	}
	p := NotificationCleanupPolicy{Now: now, Cutoff: now.Add(-time.Hour), AggregateExpiresAt: now.Add(time.Hour), MinGroup: 2}
	if _, err := db.Exec(`CREATE TRIGGER reject_cleanup BEFORE DELETE ON intents BEGIN SELECT RAISE(ABORT,'injected'); END`); err != nil {
		t.Fatal(err)
	}
	if _, err := CleanupNotificationHistory(context.Background(), db, p); err == nil {
		t.Fatal("expected rollback")
	}
	var n int
	if err := db.QueryRow(`SELECT count(*) FROM deliveries`).Scan(&n); err != nil || n != 110 {
		t.Fatalf("rollback count %d: %v", n, err)
	}
	if _, err := db.Exec(`DROP TRIGGER reject_cleanup`); err != nil {
		t.Fatal(err)
	}
	got, err := CleanupNotificationHistory(context.Background(), db, p)
	if err != nil {
		t.Fatal(err)
	}
	if got.RootsRemoved > 100 || got.RootsRemoved == 0 || got.Mutations > 256 {
		t.Fatal(fmt.Sprintf("unbounded cohort %+v", got))
	}
}

func TestNotificationCleanupProtectsRecentTerminalDelivery(t *testing.T) {
	db, now := terminalFixture(t, 1)
	if _, err := db.Exec(`UPDATE deliveries SET diagnostic_version=0,state='sent'; UPDATE intents SET state='sent',updated_at='2020-01-01T00:00:00Z'`); err != nil {
		t.Fatal(err)
	}
	got, err := CleanupNotificationHistory(context.Background(), db, NotificationCleanupPolicy{Now: now, Cutoff: now.Add(-time.Hour), AggregateExpiresAt: now.Add(time.Hour), MinGroup: 2})
	if err != nil {
		t.Fatal(err)
	}
	if got.RootsRemoved != 0 {
		t.Fatalf("recent terminal delivery purged: %+v", got)
	}
}
