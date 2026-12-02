package store_test

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/store"
)

func TestFencedCommitRejectsStaleGeneration(t *testing.T) {
	ctx := context.Background()
	db := openSchema(t)
	acquire := func() store.Lease {
		t.Helper()
		var lease store.Lease
		if err := store.WithTx(ctx, db, func(tx *sql.Tx) error {
			got, ok, err := store.AcquireLease(ctx, tx, "source_poll", "worker", time.Minute)
			if err != nil {
				return err
			}
			if !ok {
				t.Fatal("lease was not acquired")
			}
			lease = got
			return nil
		}); err != nil {
			t.Fatalf("acquire lease: %v", err)
		}
		return lease
	}
	release := func(lease store.Lease) {
		t.Helper()
		if err := store.WithTx(ctx, db, func(tx *sql.Tx) error {
			_, err := store.ReleaseLease(ctx, tx, lease)
			return err
		}); err != nil {
			t.Fatalf("release lease: %v", err)
		}
	}
	insertSetting := func(ctx context.Context, tx *sql.Tx, key string) error {
		_, err := tx.ExecContext(ctx,
			`INSERT INTO settings(key, value, updated_at) VALUES(?, 'v', '2026-01-01T00:00:00Z')`, key)
		return err
	}

	stale := acquire()
	release(stale)
	live := acquire()
	if live.Generation <= stale.Generation {
		t.Fatalf("generation %d did not advance past stale %d", live.Generation, stale.Generation)
	}

	err := store.WithTx(store.WithLease(ctx, stale), db, func(tx *sql.Tx) error {
		return insertSetting(ctx, tx, "stale")
	})
	if !errors.Is(err, apperr.ErrLeaseLost) {
		t.Fatalf("stale commit error = %v, want ErrLeaseLost", err)
	}
	var count int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM settings WHERE key = 'stale'`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatal("stale generation committed a write")
	}

	if err := store.WithTx(store.WithLease(ctx, live), db, func(tx *sql.Tx) error {
		return insertSetting(ctx, tx, "live")
	}); err != nil {
		t.Fatalf("current generation commit: %v", err)
	}
}

func TestLeaseGenerationAdvancesAndOldGenerationCannotRenew(t *testing.T) {
	ctx := context.Background()
	db := openSchema(t)
	var first store.Lease
	if err := store.WithTx(ctx, db, func(tx *sql.Tx) error {
		lease, ok, err := store.AcquireLease(ctx, tx, "source_poll", "one", time.Minute)
		if err != nil || !ok {
			return err
		}
		first = lease
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.WithTx(ctx, db, func(tx *sql.Tx) error {
		_, err := store.ReleaseLease(ctx, tx, first)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	var second store.Lease
	if err := store.WithTx(ctx, db, func(tx *sql.Tx) error {
		lease, ok, err := store.AcquireLease(ctx, tx, "source_poll", "two", time.Minute)
		if err != nil || !ok {
			return err
		}
		second = lease
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if second.Generation != first.Generation+1 {
		t.Fatalf("generation = %d, want %d", second.Generation, first.Generation+1)
	}
	err := store.WithTx(ctx, db, func(tx *sql.Tx) error {
		ok, err := store.RenewLease(ctx, tx, first, time.Minute)
		if ok {
			t.Error("stale generation renewed the lease")
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}
