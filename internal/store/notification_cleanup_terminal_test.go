package store

import (
	"context"
	"testing"
	"time"
)

func TestNotificationCleanupUsesTerminalAgeAndEventCount(t *testing.T) {
	db, now := terminalFixture(t, 3)
	if _, err := db.Exec(`INSERT INTO users(id,chat_id,created_at,updated_at) VALUES(2,20,'now','now'); UPDATE deliveries SET diagnostic_version=0,state='sent',terminal_at='2020-01-01T00:00:00Z'; UPDATE intents SET state='sent'; UPDATE deliveries SET user_id=2 WHERE id='d2'`); err != nil {
		t.Fatal(err)
	}
	got, err := CleanupNotificationHistory(context.Background(), db, NotificationCleanupPolicy{Now: now, Cutoff: now.Add(-time.Hour), AggregateExpiresAt: now.Add(time.Hour), MinGroup: 2})
	if err != nil {
		t.Fatal(err)
	}
	if got.RootsRemoved != 3 {
		t.Fatalf("terminal age ignored: %+v", got)
	}
	a, err := ReadQualifiedNotificationAggregates(context.Background(), db, 2)
	if err != nil || len(a) != 1 {
		t.Fatalf("aggregate %v %v", a, err)
	}
	if a[0].Count != 3 || a[0].AnonymityFloor != 2 || a[0].Period != "2020-01" {
		t.Fatalf("event count or distinct floor incorrect: %+v", a[0])
	}
}
