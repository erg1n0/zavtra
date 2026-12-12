package profile_test

import (
	"context"
	"reflect"
	"testing"
	"time"

	"energy-mk/internal/profile"
	"energy-mk/internal/store"
)

func TestDNEMQueueOptionsUseCurrentPublication(t *testing.T) {
	ctx := context.Background()
	svc, db := newService(t, profile.Options{Source: "miyinvertor"})
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	err = store.ReplaceDNEMPublication(ctx, tx, store.DNEMPublication{Source: "miyinvertor", Region: "dnipro", Operator: "dnem", Digest: "one", FetchedAt: time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC), QueueIDs: []string{"1.1", "9.7"}})
	if err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	tx, err = db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	err = store.ReplaceDNEMPublication(ctx, tx, store.DNEMPublication{Source: "miyinvertor", Region: "dnipro", Operator: "dnem", Digest: "two", FetchedAt: time.Date(2026, 11, 17, 12, 1, 0, 0, time.UTC), QueueIDs: []string{"9.7", "2.5"}})
	if err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	options, err := svc.Queues(ctx, "dnipro", "dnem")
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, option := range options {
		got = append(got, string(option.Key))
	}
	if !reflect.DeepEqual(got, []string{"2.5", "9.7"}) {
		t.Fatalf("queue choices = %v", got)
	}
}
