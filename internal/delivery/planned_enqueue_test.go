package delivery_test

import (
	"context"
	"testing"
	"time"

	"energy-mk/internal/delivery"
	"energy-mk/internal/identity"
	"energy-mk/internal/store"
)

func TestEnqueuePersistsImmutablePlannedFacts(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
	now := f.clock.Now()
	facts := store.PlannedFacts{PlannedAt: now, Source: "source-a", Region: "region-a", Operator: "operator-a", Queue: "6.1", Date: "2026-11-17", Trigger: "start", Basis: "interval_start", TriggerAt: now, RevisionID: "revision-a"}
	request := delivery.EnqueueRequest{Key: "planned-one", UserID: 7, ChatID: 7, Kind: "start", Text: "body", ExpiresAt: now.Add(time.Hour), PlannedFacts: &facts}
	first, err := f.outbox.Enqueue(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	facts.Source = "source-b"
	facts.RevisionID = "revision-b"
	second, err := f.outbox.Enqueue(context.Background(), request)
	if err != nil || !second.Duplicate || second.IntentID != first.IntentID {
		t.Fatalf("duplicate = %+v, %v", second, err)
	}
	var source, revision string
	var version, deliveries, audits int
	err = f.db.QueryRow(`SELECT i.schedule_source,i.revision_id,i.diagnostic_version,(SELECT count(*) FROM deliveries WHERE intent_id=i.id),(SELECT count(*) FROM audit_log WHERE action='delivery_duplicate') FROM intents i WHERE i.id=?`, first.IntentID).Scan(&source, &revision, &version, &deliveries, &audits)
	if err != nil {
		t.Fatal(err)
	}
	if source != "source-a" || revision != "revision-a" || version != 1 || deliveries != 1 || audits != 0 {
		t.Fatalf("persisted source=%s revision=%s version=%d deliveries=%d audits=%d", source, revision, version, deliveries, audits)
	}
}

func TestPlannedEnqueueFailureCannotSend(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
	now := f.clock.Now()
	facts := store.PlannedFacts{PlannedAt: now, Source: "source-a", Region: "region-a", Operator: "operator-a", Queue: "6.1", Date: "2026-11-17", Trigger: "start", Basis: "interval_start", TriggerAt: now}
	request := delivery.EnqueueRequest{Key: "failed-plan", UserID: 7, ChatID: 7, Kind: "start", Text: "body", ExpiresAt: now.Add(time.Hour), PlannedFacts: &facts}
	if _, err := f.db.Exec(`CREATE TRIGGER fail_plan_delivery BEFORE INSERT ON deliveries BEGIN SELECT RAISE(ABORT,'injected'); END`); err != nil {
		t.Fatal(err)
	}
	result, err := f.outbox.Enqueue(context.Background(), request)
	if err == nil || result.IntentID != "" {
		t.Fatalf("enqueue result=%+v err=%v", result, err)
	}
	var count int
	if err := f.db.QueryRow(`SELECT count(*) FROM intents WHERE dedup_key='failed-plan'`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("uncommitted intents=%d", count)
	}
	mustProcess(t, f.outbox)
	if f.sender.sentCount() != 0 {
		t.Fatal("sent a rolled-back plan")
	}
}
