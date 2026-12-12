package store_test

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"

	"energy-mk/internal/store"
)

func TestFrozenIntentsFirstCompleteSetWins(t *testing.T) {
	ctx := context.Background()
	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "isolated.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.ExecContext(ctx, `INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (1,2,'now','now')`); err != nil {
		t.Fatal(err)
	}
	parts := []store.FrozenIntent{
		{IntentID: "i1", DeliveryID: "d1", UserID: 1, ChatID: 2, Kind: "start", Payload: `{"text":"first"}`, NotBefore: "now", ExpiresAt: "later", CreatedAt: "now"},
		{IntentID: "i2", DeliveryID: "d2", UserID: 1, ChatID: 2, Kind: "start", Payload: `{"text":"second"}`, NotBefore: "now", ExpiresAt: "later", CreatedAt: "now"},
	}
	got, duplicate, err := store.InsertFrozenIntents(ctx, db, "boundary", parts, nil)
	if err != nil || duplicate || len(got) != 2 {
		t.Fatalf("first insert: got %v duplicate %v error %v", got, duplicate, err)
	}
	changed := []store.FrozenIntent{{IntentID: "other", DeliveryID: "other", UserID: 1, ChatID: 2, Kind: "start", Payload: `{"text":"changed"}`, NotBefore: "now", ExpiresAt: "later", CreatedAt: "now"}}
	got, duplicate, err = store.InsertFrozenIntents(ctx, db, "boundary", changed, nil)
	if err != nil || !duplicate || len(got) != 2 || got[0].Payload != parts[0].Payload || got[1].Payload != parts[1].Payload {
		t.Fatalf("duplicate: got %v duplicate %v error %v", got, duplicate, err)
	}
}

func TestFrozenIntentsPreservesSourceMetadata(t *testing.T) {
	ctx := context.Background()
	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "isolated.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.ExecContext(ctx, `INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (1,2,'now','now')`); err != nil {
		t.Fatal(err)
	}
	part := store.FrozenIntent{IntentID: "i", DeliveryID: "d", UserID: 1, ChatID: 2, Kind: "start", Payload: "{}", NotBefore: "now", ExpiresAt: "later", CreatedAt: "now", SourceID: "ranok", SourceEpoch: 3, SemanticSubject: "subject", ProvenanceOrigin: "payload"}
	if _, _, err := store.InsertFrozenIntents(ctx, db, "metadata", []store.FrozenIntent{part}, nil); err != nil {
		t.Fatal(err)
	}
	got, duplicate, err := store.InsertFrozenIntents(ctx, db, "metadata", []store.FrozenIntent{part}, nil)
	if err != nil || !duplicate || len(got) != 1 || got[0].SourceID != "ranok" || got[0].SourceEpoch != 3 || got[0].SemanticSubject != "subject" || got[0].ProvenanceOrigin != "payload" {
		t.Fatalf("metadata: %+v duplicate %v error %v", got, duplicate, err)
	}
}

func TestFrozenIntentsRollsBackFailedPart(t *testing.T) {
	ctx := context.Background()
	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "isolated.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.ExecContext(ctx, `INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (1,2,'now','now')`); err != nil {
		t.Fatal(err)
	}
	parts := []store.FrozenIntent{
		{IntentID: "i1", DeliveryID: "d", UserID: 1, ChatID: 2, Kind: "start", Payload: "{}", NotBefore: "now", ExpiresAt: "later", CreatedAt: "now"},
		{IntentID: "i2", DeliveryID: "d", UserID: 1, ChatID: 2, Kind: "start", Payload: "{}", NotBefore: "now", ExpiresAt: "later", CreatedAt: "now"},
	}
	if _, _, err := store.InsertFrozenIntents(ctx, db, "rollback", parts, nil); err == nil {
		t.Fatal("duplicate delivery id succeeded")
	}
	parts[1].DeliveryID = "d2"
	got, duplicate, err := store.InsertFrozenIntents(ctx, db, "rollback", parts, nil)
	if err != nil || duplicate || len(got) != 2 {
		t.Fatalf("retry after rollback: got %v duplicate %v error %v", got, duplicate, err)
	}
}

func TestFrozenIntentsGuardAndIncompleteSet(t *testing.T) {
	ctx := context.Background()
	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "isolated.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.ExecContext(ctx, `INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (1,2,'now','now')`); err != nil {
		t.Fatal(err)
	}
	parts := []store.FrozenIntent{
		{IntentID: "i1", DeliveryID: "d1", UserID: 1, ChatID: 2, Kind: "start", Payload: "{}", NotBefore: "now", ExpiresAt: "later", CreatedAt: "now"},
		{IntentID: "i2", DeliveryID: "d2", UserID: 1, ChatID: 2, Kind: "start", Payload: "{}", NotBefore: "now", ExpiresAt: "later", CreatedAt: "now"},
	}
	rejected := errors.New("guard rejected")
	guard := func(_ context.Context, tx *sql.Tx) error {
		if _, err := tx.Exec(`UPDATE users SET display_name='changed' WHERE id=1`); err != nil {
			return err
		}
		return rejected
	}
	if _, _, err := store.InsertFrozenIntents(ctx, db, "guard", parts, guard); !errors.Is(err, rejected) {
		t.Fatalf("guard error: %v", err)
	}
	var name string
	if err := db.QueryRow(`SELECT display_name FROM users WHERE id=1`).Scan(&name); err != nil || name != "" {
		t.Fatalf("guard rollback: %q %v", name, err)
	}
	if _, duplicate, err := store.InsertFrozenIntents(ctx, db, "guard", parts, nil); err != nil || duplicate {
		t.Fatalf("insert: duplicate %v error %v", duplicate, err)
	}
	if _, duplicate, err := store.InsertFrozenIntents(ctx, db, "guard", parts, guard); err != nil || !duplicate {
		t.Fatalf("duplicate guard: duplicate %v error %v", duplicate, err)
	}
	if _, err := db.Exec(`DELETE FROM intents WHERE id='i2'`); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.InsertFrozenIntents(ctx, db, "guard", parts, nil); !errors.Is(err, store.ErrIncompleteFrozenIntents) {
		t.Fatalf("incomplete set: %v", err)
	}
}

func TestLoadFrozenIntents(t *testing.T) {
	ctx := context.Background()
	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "isolated.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.ExecContext(ctx, `INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (1,2,'now','now')`); err != nil {
		t.Fatal(err)
	}
	got, found, err := store.LoadFrozenIntents(ctx, db, "boundary")
	if err != nil || found || len(got) != 0 {
		t.Fatalf("absent: got %v found %v error %v", got, found, err)
	}
	parts := []store.FrozenIntent{
		{IntentID: "z", DeliveryID: "dz", UserID: 1, ChatID: 2, Kind: "start", Payload: "{\"text\":\"first\\n☀\"}", PayloadHash: "hash1", NotBefore: "now", ExpiresAt: "later", CreatedAt: "now", SourceID: "source", SourceEpoch: 2, SemanticSubject: "subject", ProvenanceOrigin: "payload"},
		{IntentID: "a", DeliveryID: "da", UserID: 1, ChatID: 2, Kind: "start", Payload: "{\"text\":\"second\"}", PayloadHash: "hash2", NotBefore: "now", ExpiresAt: "later", CreatedAt: "now", ProvenanceOrigin: "payload"},
	}
	if _, _, err := store.InsertFrozenIntents(ctx, db, "boundary", parts, nil); err != nil {
		t.Fatal(err)
	}
	got, found, err = store.LoadFrozenIntents(ctx, db, "boundary")
	if err != nil || !found || len(got) != 2 || got[0] != parts[0] || got[1] != parts[1] {
		t.Fatalf("complete: got %+v found %v error %v", got, found, err)
	}
	if _, err := db.ExecContext(ctx, `DELETE FROM deliveries WHERE id='da'`); err != nil {
		t.Fatal(err)
	}
	got, found, err = store.LoadFrozenIntents(ctx, db, "boundary")
	if !errors.Is(err, store.ErrIncompleteFrozenIntents) || found || got != nil {
		t.Fatalf("missing delivery: got %v found %v error %v", got, found, err)
	}
	if _, err := db.ExecContext(ctx, `DELETE FROM intents WHERE id='a'`); err != nil {
		t.Fatal(err)
	}
	got, found, err = store.LoadFrozenIntents(ctx, db, "boundary")
	if !errors.Is(err, store.ErrIncompleteFrozenIntents) || found || got != nil {
		t.Fatalf("missing part: got %v found %v error %v", got, found, err)
	}
}
