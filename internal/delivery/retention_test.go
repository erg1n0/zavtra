package delivery_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"energy-mk/internal/delivery"
	"energy-mk/internal/identity"
	"energy-mk/internal/store"
)

func TestRetentionPurgesOldRecordsAndDerivesQualifiedAggregates(t *testing.T) {
	users := []identity.UserID{1, 2, 3, 4, 5, 6}
	f := newFixture(t, fixtureOptions{users: users})
	for _, user := range users {
		f.enqueue(t, fmt.Sprintf("retention-%d", user), user, nil)
		mustProcess(t, f.outbox)
	}
	f.enqueue(t, "retention-repeat", 1, nil)
	mustProcess(t, f.outbox)
	old := f.clock.Now().Add(-181 * 24 * time.Hour).UTC().Format(time.RFC3339)
	if _, err := f.db.Exec(`UPDATE deliveries SET updated_at=?,terminal_at=? WHERE user_id<=5`, old, old); err != nil {
		t.Fatal(err)
	}
	retention, err := delivery.NewRetention(f.db, f.clock)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := retention.Purge(context.Background(), delivery.DefaultRetentionPolicy()); err != nil {
		t.Fatal(err)
	}
	var remaining int
	if err := f.db.QueryRow(`SELECT COUNT(*) FROM deliveries WHERE user_id<=5`).Scan(&remaining); err != nil {
		t.Fatal(err)
	}
	if remaining != 0 {
		t.Fatalf("old deliveries remaining = %d", remaining)
	}
	if err := f.db.QueryRow(`SELECT COUNT(*) FROM deliveries WHERE user_id=6`).Scan(&remaining); err != nil {
		t.Fatal(err)
	}
	if remaining != 1 {
		t.Fatal("fresh delivery was purged")
	}
	aggregates, err := store.ReadQualifiedNotificationAggregates(context.Background(), f.db, 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(aggregates) != 1 || aggregates[0].Count != 6 || aggregates[0].AnonymityFloor != 5 {
		t.Fatalf("qualified aggregates = %+v, want six events with floor five", aggregates)
	}
	hidden, err := store.ReadQualifiedNotificationAggregates(context.Background(), f.db, 6)
	if err != nil {
		t.Fatal(err)
	}
	if len(hidden) != 0 {
		t.Fatalf("aggregate visible above its floor: %+v", hidden)
	}
	f.clock.Advance(731 * 24 * time.Hour)
	if _, err := retention.Purge(context.Background(), delivery.DefaultRetentionPolicy()); err != nil {
		t.Fatal(err)
	}
	aggregates, err = store.ReadQualifiedNotificationAggregates(context.Background(), f.db, 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(aggregates) != 0 {
		t.Fatalf("expired aggregates remain: %+v", aggregates)
	}
}

func TestRetentionDoesNotReleaseRepeatedSingleUser(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
	for _, key := range []string{"single-one", "single-two"} {
		f.enqueue(t, key, 7, nil)
		mustProcess(t, f.outbox)
	}
	old := f.clock.Now().Add(-181 * 24 * time.Hour).UTC().Format(time.RFC3339)
	if _, err := f.db.Exec(`UPDATE deliveries SET updated_at=?, terminal_at=?`, old, old); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.Exec(`UPDATE intents SET created_at=?`, old); err != nil {
		t.Fatal(err)
	}
	retention, err := delivery.NewRetention(f.db, f.clock)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := retention.Purge(context.Background(), delivery.DefaultRetentionPolicy()); err != nil {
		t.Fatal(err)
	}
	aggregates, err := store.ReadQualifiedNotificationAggregates(context.Background(), f.db, 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(aggregates) != 0 {
		t.Fatalf("single user released aggregate rows: %+v", aggregates)
	}
}

func TestRetentionLeavesDeletionRequestedRecordsForPrivacyCompletion(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{8}})
	f.enqueue(t, "deleted-user", 8, nil)
	mustProcess(t, f.outbox)
	old := f.clock.Now().Add(-181 * 24 * time.Hour).UTC().Format(time.RFC3339)
	if _, err := f.db.Exec(`UPDATE deliveries SET updated_at=?,terminal_at=?`, old, old); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.Exec(`UPDATE users SET deletion_requested=1 WHERE id=8`); err != nil {
		t.Fatal(err)
	}
	retention, err := delivery.NewRetention(f.db, f.clock)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := retention.Purge(context.Background(), delivery.DefaultRetentionPolicy()); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := f.db.QueryRow(`SELECT COUNT(*) FROM intents WHERE dedup_key='deleted-user'`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatal("retention bypassed atomic deletion completion")
	}
}
