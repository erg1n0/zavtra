package store_test

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"

	"energy-mk/internal/store"
)

func TestFrozenHeldLegacyAndGuard(t *testing.T) {
	ctx := context.Background()
	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "isolated.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.ExecContext(ctx, `INSERT INTO users(id,chat_id,created_at,updated_at) VALUES(1,2,'now','now')`); err != nil {
		t.Fatal(err)
	}
	part := store.FrozenIntent{IntentID: "blocker", DeliveryID: "blockerd", UserID: 1, ChatID: 2, Kind: "start", Payload: "{}", NotBefore: "now", ExpiresAt: "later", CreatedAt: "now"}
	if _, _, err = store.InsertFrozenIntents(ctx, db, "blocker", []store.FrozenIntent{part}, nil); err != nil {
		t.Fatal(err)
	}
	part.IntentID = "held"
	part.DeliveryID = "heldd"
	decide := func(context.Context, *sql.Tx) (store.FrozenSetState, error) {
		return store.FrozenSetState{State: "held", BlockingIntentID: "blocker"}, nil
	}
	stop := errors.New("guard failed")
	if _, err = store.InsertFrozenIntentsDecided(ctx, db, "tompub-group|p|s|o|day", []store.FrozenIntent{part}, decide, func(context.Context, *sql.Tx) error { return stop }); !errors.Is(err, stop) {
		t.Fatal(err)
	}
	if _, found, err := store.LoadFrozenIntents(ctx, db, "tompub-group|p|s|o|day"); err != nil || found {
		t.Fatalf("guard persisted: %v %v", found, err)
	}
	if _, err = store.InsertFrozenIntentsDecided(ctx, db, "tompub-group|p|s|o|day", []store.FrozenIntent{part}, decide, nil); err != nil {
		t.Fatal(err)
	}
	var state, blocker string
	if err = db.QueryRowContext(ctx, `SELECT state,blocking_intent_id FROM intents WHERE id='held'`).Scan(&state, &blocker); err != nil {
		t.Fatal(err)
	}
	if state != "held" || blocker != "blocker" {
		t.Fatalf("%s %s", state, blocker)
	}
	if _, err = db.ExecContext(ctx, `UPDATE intents SET dedup_key='tompub|p|s|o|legacy' WHERE id='blocker'`); err != nil {
		t.Fatal(err)
	}
	result, err := store.InsertFrozenIntentsDecided(ctx, db, "tompub-group|p|s|o|legacy", []store.FrozenIntent{part}, func(context.Context, *sql.Tx) (store.FrozenSetState, error) {
		t.Fatal("decision before legacy check")
		return store.FrozenSetState{}, nil
	}, nil)
	if err != nil || !result.Duplicate || result.Suppressed {
		t.Fatalf("legacy: %+v %v", result, err)
	}
}
