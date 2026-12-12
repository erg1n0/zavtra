package delivery

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"energy-mk/internal/store"
)

func regionChange(t *testing.T, result ActivationResult, region string) RegionChange {
	t.Helper()
	for _, change := range result.Regions {
		if change.Region == region {
			return change
		}
	}
	t.Fatalf("activation result has no transition for %q: %+v", region, result.Regions)
	return RegionChange{}
}

// TestActivateRegionsAttributesInterveningCommit proves the transaction's own
// re-read decides attribution: a second writer's committed source is the
// previous value, never the source this caller resolved earlier.
func TestActivateRegionsAttributesInterveningCommit(t *testing.T) {
	outbox, db, _ := activationFixture(t)
	ctx := context.Background()
	if _, err := outbox.ActivateRegions(ctx, "miyinvertor", []RegionActivation{
		{Region: "dnipro", Source: "miyinvertor"},
		{Region: "mykolaiv", Source: "miyinvertor"},
	}); err != nil {
		t.Fatalf("seed activation: %v", err)
	}
	// A second connection commits an intervening change to mykolaiv.
	var epoch int64
	if err := db.QueryRow(`SELECT epoch FROM source_activation WHERE region_id='mykolaiv'`).Scan(&epoch); err != nil {
		t.Fatalf("read seed epoch: %v", err)
	}
	if _, err := db.Exec(`UPDATE source_activation SET source_id='official', epoch=? WHERE region_id='mykolaiv'`, epoch+1); err != nil {
		t.Fatalf("intervening activation: %v", err)
	}

	result, err := outbox.ActivateRegions(ctx, "miyinvertor", []RegionActivation{
		{Region: "dnipro", Source: "miyinvertor"},
		{Region: "mykolaiv", Source: "ranok"},
	})
	if err != nil {
		t.Fatalf("activate regions: %v", err)
	}
	changed := regionChange(t, result, "mykolaiv")
	if !changed.Changed || changed.Previous != "official" || changed.Source != "ranok" {
		t.Fatalf("mykolaiv transition = %+v, want official->ranok changed", changed)
	}
	if changed.Epoch <= epoch+1 {
		t.Fatalf("mykolaiv epoch = %d, want an advance past %d", changed.Epoch, epoch+1)
	}
	stable := regionChange(t, result, "dnipro")
	if stable.Changed || stable.Previous != "miyinvertor" || stable.Source != "miyinvertor" {
		t.Fatalf("dnipro transition = %+v, want an unchanged same-source entry", stable)
	}
}

// TestActivateRegionsSameTargetIsNotATransition proves a same-target
// activation reports no change, advances no epoch, and emits no transition.
func TestActivateRegionsSameTargetIsNotATransition(t *testing.T) {
	outbox, db, _ := activationFixture(t)
	ctx := context.Background()
	if _, err := outbox.ActivateRegions(ctx, "miyinvertor", []RegionActivation{
		{Region: "mykolaiv", Source: "miyinvertor"},
	}); err != nil {
		t.Fatalf("seed activation: %v", err)
	}
	var epoch int64
	if err := db.QueryRow(`SELECT epoch FROM source_activation WHERE region_id='mykolaiv'`).Scan(&epoch); err != nil {
		t.Fatalf("read seed epoch: %v", err)
	}

	result, err := outbox.ActivateRegions(ctx, "miyinvertor", []RegionActivation{
		{Region: "mykolaiv", Source: "miyinvertor"},
	})
	if err != nil {
		t.Fatalf("activate same target: %v", err)
	}
	if result.Changed || len(result.Regions) != 0 {
		t.Fatalf("same-target result = %+v, want no change and no transitions", result)
	}
	var after int64
	if err := db.QueryRow(`SELECT epoch FROM source_activation WHERE region_id='mykolaiv'`).Scan(&after); err != nil {
		t.Fatalf("read epoch after no-op: %v", err)
	}
	if after != epoch {
		t.Fatalf("epoch advanced from %d to %d on a same-target activation", epoch, after)
	}
}

// TestActivateRegionsRollbackLeavesNoTransition proves a failed statement after
// the activation write rolls back the write and the committed transition.
func TestActivateRegionsRollbackLeavesNoTransition(t *testing.T) {
	outbox, db, _ := activationFixture(t)
	ctx := context.Background()
	if _, err := outbox.ActivateRegions(ctx, "miyinvertor", []RegionActivation{
		{Region: "mykolaiv", Source: "miyinvertor"},
	}); err != nil {
		t.Fatalf("seed activation: %v", err)
	}
	if _, err := db.Exec(`CREATE TRIGGER activation_fail AFTER UPDATE ON source_activation
WHEN NEW.region_id = 'mykolaiv' BEGIN SELECT RAISE(ABORT, 'injected activation failure'); END`); err != nil {
		t.Fatalf("create failure trigger: %v", err)
	}

	result, err := outbox.ActivateRegions(ctx, "miyinvertor", []RegionActivation{
		{Region: "mykolaiv", Source: "official"},
	})
	if err == nil {
		t.Fatal("activation succeeded despite the injected failure")
	}
	if len(result.Regions) != 0 {
		t.Fatalf("rolled-back activation reported transitions: %+v", result.Regions)
	}
	var sourceID string
	if err := db.QueryRow(`SELECT source_id FROM source_activation WHERE region_id='mykolaiv'`).Scan(&sourceID); err != nil {
		t.Fatalf("read rolled-back activation: %v", err)
	}
	if sourceID != "miyinvertor" {
		t.Fatalf("durable source after rollback = %q, want miyinvertor", sourceID)
	}
}

// TestActivateRegionsCommitErrorLeavesNoTransition proves an ambiguous commit
// outcome never yields a committed per-region transition.
func TestActivateRegionsCommitErrorLeavesNoTransition(t *testing.T) {
	outbox, db, _ := activationFixture(t)
	ctx := context.Background()

	acquire := func() store.Lease {
		t.Helper()
		var lease store.Lease
		if err := store.WithTx(ctx, db, func(tx *sql.Tx) error {
			got, ok, err := store.AcquireLease(ctx, tx, "activation_test", "worker", time.Minute)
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
	stale := acquire()
	if err := store.WithTx(ctx, db, func(tx *sql.Tx) error {
		_, err := store.ReleaseLease(ctx, tx, stale)
		return err
	}); err != nil {
		t.Fatalf("release stale lease: %v", err)
	}
	_ = acquire()

	result, err := outbox.ActivateRegions(store.WithLease(ctx, stale), "miyinvertor", []RegionActivation{
		{Region: "mykolaiv", Source: "official"},
	})
	if err == nil {
		t.Fatal("activation committed under a stale lease")
	}
	if len(result.Regions) != 0 {
		t.Fatalf("failed commit reported transitions: %+v", result.Regions)
	}
	if got := countActivationRows(t, db); got != 0 {
		t.Fatalf("activation rows after failed commit = %d, want 0", got)
	}
}

func countActivationRows(t *testing.T, db *sql.DB) int {
	t.Helper()
	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM source_activation`).Scan(&count); err != nil {
		t.Fatalf("count activation rows: %v", err)
	}
	return count
}
