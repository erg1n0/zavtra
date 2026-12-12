package store_test

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"

	"energy-mk/internal/store"
)

func TestFrozenTransactionAndDecision(t *testing.T) {
	ctx := context.Background()
	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "isolated.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.ExecContext(ctx, `INSERT INTO users(id,chat_id,created_at,updated_at) VALUES(1,2,'now','now')`); err != nil {
		t.Fatal(err)
	}
	parts := []store.FrozenIntent{{IntentID: "i", DeliveryID: "d", UserID: 1, ChatID: 2, Kind: "start", Payload: "{}", NotBefore: "now", ExpiresAt: "later", CreatedAt: "now"}}
	stop := errors.New("abort terminal write")
	err = store.WithTx(ctx, db, func(tx *sql.Tx) error {
		_, _, err := store.InsertFrozenIntentsTx(ctx, tx, "digest-group|one", parts, nil)
		if err != nil {
			return err
		}
		return stop
	})
	if !errors.Is(err, stop) {
		t.Fatal(err)
	}
	if _, found, err := store.LoadFrozenIntents(ctx, db, "digest-group|one"); err != nil || found {
		t.Fatalf("rollback: %v %v", found, err)
	}
	guarded := false
	result, err := store.InsertFrozenIntentsDecided(ctx, db, "tompub-group|p|s|o|day", parts, func(context.Context, *sql.Tx) (store.FrozenSetState, error) {
		return store.FrozenSetState{Suppress: true}, nil
	}, func(context.Context, *sql.Tx) error { guarded = true; return nil })
	if err != nil || !result.Suppressed || guarded {
		t.Fatalf("suppression: %+v %v guard=%v", result, err, guarded)
	}
	result, err = store.InsertFrozenIntentsDecided(ctx, db, "tompub-group|p|s|o|day", parts, nil, nil)
	if err != nil || result.Duplicate || len(result.Parts) != 1 {
		t.Fatalf("insert: %+v %v", result, err)
	}
	result, err = store.InsertFrozenIntentsDecided(ctx, db, "tompub-group|p|s|o|day", parts, func(context.Context, *sql.Tx) (store.FrozenSetState, error) { return store.FrozenSetState{}, stop }, nil)
	if err != nil || !result.Duplicate {
		t.Fatalf("duplicate: %+v %v", result, err)
	}
}

func TestFrozenGroupOfKey(t *testing.T) {
	group, ok := store.FrozenGroupOfKey("frozen:6469676573742d67726f75707c31:0000000002:0000000001")
	if !ok || group != "digest-group|1" {
		t.Fatalf("%q %v", group, ok)
	}
	for _, key := range []string{"batch:1", "frozen:zz:0000000002:0000000001", "frozen:61:2:1", "frozen:61:0000000001:0000000001", "frozen::0000000001:0000000000"} {
		if _, ok := store.FrozenGroupOfKey(key); ok {
			t.Fatalf("accepted %q", key)
		}
	}
}
