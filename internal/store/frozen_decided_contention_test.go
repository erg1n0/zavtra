package store_test

import (
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/store"
	tursogo "turso.tech/database/tursogo"
)

// A writer that loses the insertion transaction to a concurrent writer must
// retry the whole decided insertion: the duplicate checks and decide hook run
// again on the retried transaction, so a decision that changed while the lock
// was held is the one that is persisted.
func TestDecidedFreezeRetriesDecisionAfterLockContention(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "isolated.db")
	holder, err := store.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer holder.Close()
	freezeDB, err := store.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer freezeDB.Close()
	if _, err = holder.ExecContext(ctx, `INSERT INTO users(id,chat_id,created_at,updated_at) VALUES(1,2,'now','now')`); err != nil {
		t.Fatal(err)
	}
	if _, err = holder.ExecContext(ctx, `CREATE TABLE decision_state(id INTEGER PRIMARY KEY, state TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err = holder.ExecContext(ctx, `INSERT INTO decision_state(id,state) VALUES(1,'pending')`); err != nil {
		t.Fatal(err)
	}
	holderPart := store.FrozenIntent{IntentID: "holder-i", DeliveryID: "holder-d", UserID: 1, ChatID: 2,
		Kind: "start", Payload: `{"text":"holder"}`, NotBefore: "now", ExpiresAt: "later", CreatedAt: "now"}
	var frozenParts []store.FrozenIntent
	for index, text := range []string{"row 1", "row 2", "row 3"} {
		frozenParts = append(frozenParts, store.FrozenIntent{
			IntentID: fmt.Sprintf("retry-%d-i", index), DeliveryID: fmt.Sprintf("retry-%d-d", index),
			UserID: 1, ChatID: 2, Kind: "start", Payload: `{"text":"` + text + `"}`,
			NotBefore: "now", ExpiresAt: "later", CreatedAt: "now",
		})
	}
	holderLocked := make(chan struct{})
	decided := make(chan struct{})
	heldCommitted := make(chan struct{})
	holderDone := make(chan error, 1)
	go func() {
		_, err := store.InsertFrozenIntentsDecided(ctx, holder, "lock-holder", []store.FrozenIntent{holderPart}, nil,
			func(ctx context.Context, tx *sql.Tx) error {
				// Establish the writer before the competing transaction reads.
				if _, err := tx.ExecContext(ctx, `UPDATE decision_state SET state='pending' WHERE id=1`); err != nil {
					return err
				}
				close(holderLocked)
				select {
				case <-decided:
				case <-ctx.Done():
					return ctx.Err()
				}
				_, err := tx.ExecContext(ctx, `UPDATE decision_state SET state='held' WHERE id=1`)
				return err
			})
		close(heldCommitted)
		holderDone <- err
	}()
	select {
	case <-holderLocked:
	case err := <-holderDone:
		t.Fatalf("holder failed before acquiring write lock: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	var mu sync.Mutex
	decisions := 0
	retries := 0
	freezeDone := make(chan error, 1)
	var result store.FrozenInsertResult
	go func() {
		for attempts := 0; ; attempts++ {
			result, err = store.InsertFrozenIntentsDecided(ctx, freezeDB, "lock-target", frozenParts,
				func(ctx context.Context, tx *sql.Tx) (store.FrozenSetState, error) {
					mu.Lock()
					decisions++
					first := decisions == 1
					mu.Unlock()
					if first {
						close(decided)
						return store.FrozenSetState{State: "pending"}, nil
					}
					select {
					case <-heldCommitted:
					case <-ctx.Done():
						return store.FrozenSetState{}, ctx.Err()
					}
					var state string
					if err := tx.QueryRowContext(ctx, `SELECT state FROM decision_state WHERE id=1`).Scan(&state); err != nil {
						return store.FrozenSetState{}, err
					}
					if state == "held" {
						return store.FrozenSetState{State: "held", BlockingIntentID: "blocker-i"}, nil
					}
					return store.FrozenSetState{State: "pending"}, nil
				}, nil)
			retryable := errors.Is(err, tursogo.ErrTursoBusy) ||
				(errors.Is(err, tursogo.ErrTursoGeneric) && strings.Contains(err.Error(), "database snapshot is stale")) ||
				(err != nil && (strings.Contains(err.Error(), "database is locked") || strings.Contains(err.Error(), "database table is locked")))
			if !retryable || attempts == 7 {
				freezeDone <- err
				return
			}
			retries++
			select {
			case <-ctx.Done():
				freezeDone <- ctx.Err()
				return
			case <-time.After(time.Millisecond):
			}
		}
	}()
	if err := <-holderDone; err != nil {
		t.Fatalf("concurrent holder: %v", err)
	}
	if err := <-freezeDone; err != nil {
		t.Fatalf("decided freeze: %v", err)
	}
	mu.Lock()
	gotDecisions := decisions
	mu.Unlock()
	if gotDecisions < 2 {
		t.Fatalf("decide ran %d times, want a retry after the lock error", gotDecisions)
	}
	if retries == 0 {
		t.Fatal("freeze succeeded without retrying lock contention")
	}
	if len(result.Parts) != len(frozenParts) || result.Duplicate || result.Suppressed {
		t.Fatalf("retry result: %+v", result)
	}
	prefix := "frozen:" + hex.EncodeToString([]byte("lock-target")) + ":"
	rows, err := holder.QueryContext(ctx, `SELECT state, COALESCE(blocking_intent_id,'') FROM intents WHERE dedup_key >= ? AND dedup_key < ? ORDER BY dedup_key`, prefix, prefix+"~")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	seen := 0
	for rows.Next() {
		var state, blocker string
		if err := rows.Scan(&state, &blocker); err != nil {
			t.Fatal(err)
		}
		if state != "held" || blocker != "blocker-i" {
			t.Fatalf("retried decision persisted %q behind %q, want held behind blocker-i", state, blocker)
		}
		seen++
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if seen != len(frozenParts) {
		t.Fatalf("persisted %d frozen parts, want %d", seen, len(frozenParts))
	}
}
