package store_test

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"energy-mk/internal/store"
)

func TestLeaseHasOneUnexpiredHolder(t *testing.T) {
	db := openSchema(t)
	ctx := context.Background()
	run := func(fn func(*sql.Tx) error) {
		t.Helper()
		if err := store.WithTx(ctx, db, fn); err != nil {
			t.Fatal(err)
		}
	}
	acquire := func(owner string, want bool) {
		t.Helper()
		run(func(tx *sql.Tx) error {
			got, err := store.Acquire(ctx, tx, "poll", owner, time.Minute)
			if got != want {
				t.Errorf("acquire %s = %v, want %v", owner, got, want)
			}
			return err
		})
	}
	acquire("one", true)
	acquire("two", false)
	acquire("one", false)
	run(func(tx *sql.Tx) error {
		got, err := store.Renew(ctx, tx, "poll", "two", time.Minute)
		if got {
			t.Error("non-owner renewed")
		}
		return err
	})
	run(func(tx *sql.Tx) error {
		got, err := store.Renew(ctx, tx, "poll", "one", time.Minute)
		if !got {
			t.Error("owner could not renew")
		}
		return err
	})
	run(func(tx *sql.Tx) error { return store.Release(ctx, tx, "poll", "two") })
	acquire("two", false)
	execSQL(t, db, `UPDATE scheduler_leases SET expires_at='2000-01-01T00:00:00Z'`)
	run(func(tx *sql.Tx) error {
		got, err := store.Renew(ctx, tx, "poll", "one", time.Minute)
		if got {
			t.Error("expired lease renewed")
		}
		return err
	})
	acquire("two", true)
	run(func(tx *sql.Tx) error { return store.Release(ctx, tx, "poll", "one") })
	acquire("three", false)
	run(func(tx *sql.Tx) error { return store.Release(ctx, tx, "poll", "two") })
	acquire("three", true)
	run(func(tx *sql.Tx) error {
		if _, err := store.Acquire(ctx, tx, "invalid", "one", 0); err == nil {
			t.Error("zero ttl accepted")
		}
		return nil
	})
}
