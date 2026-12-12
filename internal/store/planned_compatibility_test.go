package store

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"
)

func TestEmergencyPlannedIntentWithoutSchedule(t *testing.T) {
	ctx := context.Background()
	db, err := Open(ctx, filepath.Join(t.TempDir(), "emergency.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.ExecContext(ctx, `INSERT INTO users(id,chat_id,created_at,updated_at) VALUES(1,2,'now','now')`); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	err = WithTx(ctx, db, func(tx *sql.Tx) error {
		_, e := InsertPlannedIntentTx(ctx, tx, "emergency", FrozenIntent{IntentID: "e", DeliveryID: "ed", UserID: 1, ChatID: 2, Kind: "emergency_warning", Payload: "{}", CreatedAt: "now", NotBefore: "now", ExpiresAt: "later"}, PlannedFacts{PlannedAt: now, Trigger: "emergency_warning", Basis: "emergency_observed", TriggerAt: now})
		return e
	})
	if err != nil {
		t.Fatal(err)
	}
	var source sql.NullString
	var trigger string
	if err = db.QueryRow(`SELECT schedule_source,trigger_code FROM intents WHERE id='e'`).Scan(&source, &trigger); err != nil {
		t.Fatal(err)
	}
	if source.Valid || trigger != "emergency_warning" {
		t.Fatalf("scope=%v trigger=%s", source, trigger)
	}
}

func TestPlannedHeldFrozenFactsAreAtomicAndImmutable(t *testing.T) {
	ctx := context.Background()
	db, err := Open(ctx, filepath.Join(t.TempDir(), "held.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.ExecContext(ctx, `INSERT INTO users(id,chat_id,created_at,updated_at) VALUES(1,2,'now','now')`); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	facts := PlannedFacts{PlannedAt: now, Trigger: TriggerAnnouncementDispatch, Basis: BasisDispatchNow, TriggerAt: now, PartIndex: 1, PartCount: 2}
	parts := []FrozenIntent{
		{IntentID: "a", DeliveryID: "ad", UserID: 1, ChatID: 2, Kind: "announcement", Payload: "{}", CreatedAt: "now", NotBefore: "now", ExpiresAt: "later", PlannedFacts: &facts},
		{IntentID: "b", DeliveryID: "bd", UserID: 1, ChatID: 2, Kind: "announcement", Payload: "{}", CreatedAt: "now", NotBefore: "now", ExpiresAt: "later"},
	}
	second := facts
	second.PartIndex = 2
	parts[1].PlannedFacts = &second
	decide := func(context.Context, *sql.Tx) (FrozenSetState, error) {
		return FrozenSetState{State: "held", BlockingIntentID: "blocker"}, nil
	}
	if _, err = InsertFrozenIntentsDecided(ctx, db, "held", parts, decide, nil); err != nil {
		t.Fatal(err)
	}
	var state, blocker, trigger string
	var index int
	if err = db.QueryRow(`SELECT state,blocking_intent_id,trigger_at,part_index FROM intents WHERE id='b'`).Scan(&state, &blocker, &trigger, &index); err != nil {
		t.Fatal(err)
	}
	if state != "held" || blocker != "blocker" || trigger != now.Format(time.RFC3339Nano) || index != 2 {
		t.Fatalf("persisted %s %s %s %d", state, blocker, trigger, index)
	}
	facts.TriggerAt = now.Add(time.Hour)
	result, err := InsertFrozenIntentsDecided(ctx, db, "held", parts, func(context.Context, *sql.Tx) (FrozenSetState, error) {
		t.Fatal("duplicate decision")
		return FrozenSetState{}, nil
	}, nil)
	if err != nil || !result.Duplicate {
		t.Fatalf("duplicate %+v %v", result, err)
	}
	if err = db.QueryRow(`SELECT trigger_at FROM intents WHERE id='a'`).Scan(&trigger); err != nil || trigger != now.Format(time.RFC3339Nano) {
		t.Fatalf("mutated %s %v", trigger, err)
	}
	// A late invalid part must roll back earlier rows and their diagnostics.
	parts[0].IntentID = "c"
	parts[0].DeliveryID = "cd"
	parts[1].IntentID = "d"
	parts[1].DeliveryID = "dd"
	second.Trigger = "invalid"
	if _, err = InsertFrozenIntentsDecided(ctx, db, "invalid", parts, decide, nil); err == nil {
		t.Fatal("accepted invalid facts")
	}
	var count int
	if err = db.QueryRow(`SELECT count(*) FROM intents WHERE id IN ('c','d')`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("partial insert %d %v", count, err)
	}
}

func TestDirectPlannedHeldState(t *testing.T) {
	ctx := context.Background()
	db, err := Open(ctx, filepath.Join(t.TempDir(), "direct.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.Exec(`INSERT INTO users(id,chat_id,created_at,updated_at) VALUES(1,2,'now','now')`); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	p := FrozenIntent{IntentID: "held", DeliveryID: "delivery", UserID: 1, ChatID: 2, Kind: "announcement", Payload: "{}", NotBefore: "now", ExpiresAt: "later", CreatedAt: "now", State: "held", BlockingIntentID: "blocker"}
	f := PlannedFacts{PlannedAt: now, Trigger: TriggerAnnouncementDispatch, Basis: BasisDispatchNow, TriggerAt: now}
	if err = WithTx(ctx, db, func(tx *sql.Tx) error { _, e := InsertPlannedIntentTx(ctx, tx, "held", p, f); return e }); err != nil {
		t.Fatal(err)
	}
	var state, blocker string
	if err = db.QueryRow(`SELECT state,blocking_intent_id FROM intents WHERE id='held'`).Scan(&state, &blocker); err != nil || state != "held" || blocker != "blocker" {
		t.Fatalf("%s %s %v", state, blocker, err)
	}
}
