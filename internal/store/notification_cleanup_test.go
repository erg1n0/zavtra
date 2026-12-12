package store

import (
	"context"
	"fmt"
	"testing"
	"time"
)

func TestNotificationCleanupBoundsFanoutAndDefersContribution(t *testing.T) {
	db, now := terminalFixture(t, 1)
	if _, err := db.Exec(`UPDATE deliveries SET diagnostic_version=0,state='sent',updated_at='2020-01-01T00:00:00Z'; UPDATE intents SET state='sent',updated_at='2020-01-01T00:00:00Z'`); err != nil {
		t.Fatal(err)
	}
	for n := range 600 {
		if _, err := db.Exec(`INSERT INTO delivery_attempts(id,delivery_id,attempt,started_at,outcome) VALUES(?,'d0',?,'old','sent')`, fmt.Sprint(n), n+1); err != nil {
			t.Fatal(err)
		}
	}
	p := NotificationCleanupPolicy{Now: now, Cutoff: now.Add(-time.Hour), AggregateExpiresAt: now.Add(time.Hour), MinGroup: 2}
	for pass := range 3 {
		got, err := CleanupNotificationHistory(context.Background(), db, p)
		if err != nil {
			t.Fatal(err)
		}
		if got.Mutations > 256 {
			t.Fatalf("mutation budget exceeded: %+v", got)
		}
		if pass < 2 && got.RootsRemoved != 0 {
			t.Fatalf("root removed before leaves: %+v", got)
		}
	}
	var roots int
	if err := db.QueryRow(`SELECT count(*) FROM intents`).Scan(&roots); err != nil || roots != 0 {
		t.Fatalf("roots %d error %v", roots, err)
	}
	rows, err := ReadQualifiedNotificationAggregates(context.Background(), db, 2)
	if err != nil || len(rows) != 0 {
		t.Fatalf("single contributor disclosed: %v %v", rows, err)
	}
}
