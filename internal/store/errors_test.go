package store_test

import (
	"database/sql"
	"errors"
	"fmt"
	"testing"

	"energy-mk/internal/store"
)

func TestTranslateClassifiesMissingRowsAndConstraints(t *testing.T) {
	missing := store.Translate(fmt.Errorf("lookup: %w", sql.ErrNoRows))
	var nf *store.NotFound
	if !store.IsNotFound(missing) || !errors.As(missing, &nf) || !errors.Is(missing, sql.ErrNoRows) {
		t.Fatalf("missing row = %v", missing)
	}
	db := openSchema(t)
	seedUser(t, db)
	_, err := db.Exec(`INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (2,123,'now','now')`)
	if err == nil {
		t.Fatal("duplicate accepted")
	}
	var conflict *store.Conflict
	translated := store.Translate(err)
	if !errors.As(translated, &conflict) || store.IsNotFound(translated) || !errors.Is(translated, err) {
		t.Fatalf("constraint = %v", translated)
	}
	other := errors.New("other")
	if store.Translate(other) != other || store.Translate(nil) != nil || store.IsNotFound(other) {
		t.Fatal("unexpected translation")
	}
}
