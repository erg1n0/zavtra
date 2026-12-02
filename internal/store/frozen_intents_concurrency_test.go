package store_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/store"
	tursogo "turso.tech/database/tursogo"
)

func TestInsertFrozenIntentsConcurrentFirstCompleteSetWins(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "isolated.db")
	db1, err := store.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer db1.Close()
	if _, err := db1.ExecContext(ctx, `INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (1,2,'now','now')`); err != nil {
		t.Fatal(err)
	}
	db2, err := store.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()

	candidates := [][]store.FrozenIntent{
		{
			{IntentID: "a1", DeliveryID: "ad1", UserID: 1, ChatID: 2, Kind: "start", Payload: `{"text":"a1"}`, NotBefore: "now", ExpiresAt: "later", CreatedAt: "now", ProvenanceOrigin: "payload"},
			{IntentID: "a2", DeliveryID: "ad2", UserID: 1, ChatID: 2, Kind: "start", Payload: `{"text":"a2"}`, NotBefore: "now", ExpiresAt: "later", CreatedAt: "now", ProvenanceOrigin: "payload"},
		},
		{
			{IntentID: "b1", DeliveryID: "bd1", UserID: 1, ChatID: 2, Kind: "start", Payload: `{"text":"b1"}`, NotBefore: "now", ExpiresAt: "later", CreatedAt: "now", ProvenanceOrigin: "payload"},
			{IntentID: "b2", DeliveryID: "bd2", UserID: 1, ChatID: 2, Kind: "start", Payload: `{"text":"b2"}`, NotBefore: "now", ExpiresAt: "later", CreatedAt: "now", ProvenanceOrigin: "payload"},
			{IntentID: "b3", DeliveryID: "bd3", UserID: 1, ChatID: 2, Kind: "start", Payload: `{"text":"b3"}`, NotBefore: "now", ExpiresAt: "later", CreatedAt: "now", ProvenanceOrigin: "payload"},
		},
	}
	type outcome struct {
		index     int
		parts     []store.FrozenIntent
		duplicate bool
		err       error
	}
	results := make(chan outcome, 2)
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	for i, db := range []*sql.DB{db1, db2} {
		go func(i int, db *sql.DB) {
			firstGuard := true
			guard := func(ctx context.Context, _ *sql.Tx) error {
				if firstGuard {
					firstGuard = false
					entered <- struct{}{}
					select {
					case <-release:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				return nil
			}
			for {
				parts, duplicate, err := store.InsertFrozenIntents(ctx, db, "concurrent-boundary", candidates[i], guard)
				// Turso reports a stale write snapshot as a generic error rather
				// than ErrTursoBusy; it explicitly requires transaction retry.
				retryable := errors.Is(err, tursogo.ErrTursoBusy) ||
					(errors.Is(err, tursogo.ErrTursoGeneric) && strings.Contains(err.Error(), "database snapshot is stale, rollback and retry the transaction"))
				if !retryable {
					results <- outcome{i, parts, duplicate, err}
					return
				}
				select {
				case <-ctx.Done():
					results <- outcome{index: i, err: fmt.Errorf("retrying database lock: %w", ctx.Err())}
					return
				case <-time.After(time.Millisecond):
				}
			}
		}(i, db)
	}
	for range 2 {
		select {
		case <-entered:
		case <-ctx.Done():
			close(release)
			t.Fatal("writers did not both reach the insertion guard:", ctx.Err())
		}
	}
	close(release)
	first, second := <-results, <-results
	if first.err != nil || second.err != nil {
		t.Fatalf("concurrent insertions: %v; %v", first.err, second.err)
	}
	if first.duplicate == second.duplicate {
		t.Fatalf("expected exactly one new set: %+v; %+v", first, second)
	}
	winner := first
	if winner.duplicate {
		winner = second
	}
	want := candidates[winner.index]
	if !reflect.DeepEqual(first.parts, want) || !reflect.DeepEqual(second.parts, want) {
		t.Fatalf("writers returned different or incomplete sets: first=%+v second=%+v want=%+v", first.parts, second.parts, want)
	}
	got, found, err := store.LoadFrozenIntents(ctx, db1, "concurrent-boundary")
	if err != nil || !found || !reflect.DeepEqual(got, want) {
		t.Fatalf("durable set: got=%+v found=%v err=%v want=%+v", got, found, err, want)
	}
}
