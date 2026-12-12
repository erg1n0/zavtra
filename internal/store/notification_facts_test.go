package store

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"
)

func TestPlannedIntentDedupPreservesFacts(t *testing.T) {
	ctx := context.Background()
	db, err := Open(ctx, filepath.Join(t.TempDir(), "facts.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.ExecContext(ctx, `INSERT INTO users(id,chat_id,created_at,updated_at) VALUES(1,2,'now','now')`); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	part := FrozenIntent{IntentID: "i", DeliveryID: "d", UserID: 1, ChatID: 2, Kind: "announcement", Payload: "{}", NotBefore: now.Format(time.RFC3339), ExpiresAt: now.Add(time.Hour).Format(time.RFC3339), CreatedAt: now.Format(time.RFC3339)}
	facts := PlannedFacts{PlannedAt: now, Trigger: TriggerAnnouncementDispatch, Basis: BasisDispatchNow, TriggerAt: now}
	insert := func(p FrozenIntent, f PlannedFacts) (bool, error) {
		tx, e := db.BeginTx(ctx, nil)
		if e != nil {
			return false, e
		}
		duplicate, e := InsertPlannedIntentTx(ctx, tx, "dedup", p, f)
		if e != nil {
			return false, errors.Join(e, tx.Rollback())
		}
		return duplicate, tx.Commit()
	}
	if dup, e := insert(part, facts); e != nil || dup {
		t.Fatalf("insert: %v %v", dup, e)
	}
	facts.TriggerAt = now.Add(time.Minute)
	part.IntentID = "other"
	part.DeliveryID = "other"
	if dup, e := insert(part, facts); e != nil || !dup {
		t.Fatalf("duplicate: %v %v", dup, e)
	}
	var got string
	if e := db.QueryRow(`SELECT trigger_at FROM intents WHERE id='i'`).Scan(&got); e != nil || got != now.Format(time.RFC3339Nano) {
		t.Fatalf("immutable trigger: %q %v", got, e)
	}
}

func TestDiagnosticMappingsRejectUnsafeFacts(t *testing.T) {
	for _, run := range []func() error{
		func() error { return ReasonCode("private arbitrary description").Validate() },
		func() error { return TransportStage("future").Validate() },
		func() error { return TransmissionKnowledge("accepted").Validate() },
		func() error { return RetryDisposition("retry_everything").Validate() },
		func() error { return TransportClass("private-error").Validate() },
		func() error {
			return (AttemptFacts{Stage: "transport", Class: "timeout", Transmission: "acceptance_unknown", Retry: "no_retry_possible_acceptance", HTTPStatus: 600}).Validate()
		},
		func() error {
			return (PlannedFacts{Trigger: "unknown", Basis: "dispatch_now", PlannedAt: time.Now(), TriggerAt: time.Now()}).Validate()
		},
	} {
		var defect *DecisionMappingError
		if err := run(); !errors.As(err, &defect) {
			t.Fatalf("expected mapping defect, got %v", err)
		}
	}
	if err := (AttemptFacts{Stage: "response", Class: "http_response", Transmission: "response_received", Retry: "no_retry_known_failure", HTTPStatus: 429, APIStatus: 429}).Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestPlannedFactBounds(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	good := PlannedFacts{PlannedAt: now, Trigger: "prewarning", Basis: "configured_lead", TriggerAt: now, Source: "official", Region: "mykolaiv", Operator: "moe", Queue: "1.1", Date: "2026-12-10", RevisionID: "123"}
	for _, mutate := range []func(*PlannedFacts){
		func(f *PlannedFacts) { f.Queue = "arbitrary description" },
		func(f *PlannedFacts) { f.RevisionID = "private\ntext" },
		func(f *PlannedFacts) { f.Date = "2026-02-30" },
		func(f *PlannedFacts) { f.PartIndex = 2; f.PartCount = 1 },
		func(f *PlannedFacts) { f.PartCount = 1 },
		func(f *PlannedFacts) { f.EventStartAt = now; f.EventEndAt = now.Add(-time.Minute) },
		func(f *PlannedFacts) { f.Trigger = "announcement_dispatch" },
		func(f *PlannedFacts) { f.PlannedAt = time.Time{} },
	} {
		f := good
		mutate(&f)
		var defect *DecisionMappingError
		if err := f.Validate(); !errors.As(err, &defect) {
			t.Fatalf("invalid facts admitted: %+v %v", f, err)
		}
	}
	if err := good.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestReasonCatalogueMapping(t *testing.T) {
	ctx := context.Background()
	db, err := Open(ctx, filepath.Join(t.TempDir(), "catalogue.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	description, version, err := ReasonDescription(ctx, tx, "restart_unknown")
	if err != nil || version != 1 || description != "Process stopped after send start; acceptance cannot be established, so this notification will not be retried." {
		t.Fatalf("reason: %q %d %v", description, version, err)
	}
	if _, _, err := ReasonDescription(ctx, tx, "arbitrary description"); err == nil {
		t.Fatal("arbitrary reason admitted")
	}
}
