package app

import (
	"context"
	"errors"
	"testing"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/store"
)

func TestRoundCommitStoresSnapshotsAndHealthAtomically(t *testing.T) {
	f := newPipelineFixture(t)
	ctx := context.Background()
	db := f.db
	now := f.now.Now()

	commit := &roundCommitStore{db: db}
	snapshot := miySnapshot("round-commit-snapshot", "round-commit-digest", now,
		miyInterval("round-commit-interval", now.Add(-30*time.Minute), now.Add(30*time.Minute)))
	health := model.SourceHealth{
		Source: "miyinvertor", Region: "mykolaiv", Operator: "mykolaivoblenergo",
		LastSuccessAt: now, PayloadVersion: "test", Declared: true, Enabled: true,
	}

	if _, err := db.ExecContext(ctx, `CREATE TRIGGER round_fail_health
BEFORE INSERT ON source_health
WHEN NEW.source_id='miyinvertor' BEGIN SELECT RAISE(ABORT,'forced health failure'); END`); err != nil {
		t.Fatalf("create failing trigger: %v", err)
	}

	err := commit.SaveOperatorRound(ctx, []model.Snapshot{snapshot}, health)
	if err == nil {
		t.Fatal("health write failure did not fail the round commit")
	}
	if got := countRows(t, db, `SELECT COUNT(*) FROM snapshots WHERE id='round-commit-snapshot'`); got != 0 {
		t.Fatalf("snapshots survived failed health write = %d, want 0", got)
	}
	if got := countRows(t, db, `SELECT COUNT(*) FROM source_health WHERE source_id='miyinvertor' AND region_id='mykolaiv' AND operator_id='mykolaivoblenergo'`); got != 0 {
		t.Fatalf("health survived failed round commit = %d, want 0", got)
	}

	if _, err := db.ExecContext(ctx, `DROP TRIGGER round_fail_health`); err != nil {
		t.Fatalf("drop failing trigger: %v", err)
	}
	if err := commit.SaveOperatorRound(ctx, []model.Snapshot{snapshot}, health); err != nil {
		t.Fatalf("round commit after removing failure: %v", err)
	}
	if got := countRows(t, db, `SELECT COUNT(*) FROM snapshots WHERE id='round-commit-snapshot'`); got != 1 {
		t.Fatalf("committed snapshots = %d, want 1", got)
	}
	if got := countRows(t, db, `SELECT COUNT(*) FROM source_health WHERE source_id='miyinvertor' AND region_id='mykolaiv' AND operator_id='mykolaivoblenergo'`); got != 1 {
		t.Fatalf("committed health rows = %d, want 1", got)
	}
}

func TestRoundCommitRejectsStaleGeneration(t *testing.T) {
	f := newPipelineFixture(t)
	ctx := context.Background()
	db := f.db
	now := f.now.Now()

	lease, acquired, err := (storeLeaseBackend{db: db}).Acquire(ctx, "source_poll", "round-commit-owner", time.Minute)
	if err != nil || !acquired {
		t.Fatalf("acquire lease: acquired=%v err=%v", acquired, err)
	}
	fenced := store.WithLease(ctx, lease)
	if _, err := db.ExecContext(ctx, `UPDATE scheduler_leases SET generation=generation+1 WHERE name=? AND owner=?`,
		lease.Name, lease.Owner); err != nil {
		t.Fatalf("advance lease generation: %v", err)
	}

	commit := &roundCommitStore{db: db}
	snapshot := miySnapshot("stale-round-snapshot", "stale-round-digest", now,
		miyInterval("stale-round-interval", now.Add(-time.Minute), now.Add(time.Minute)))
	health := model.SourceHealth{
		Source: "miyinvertor", Region: "mykolaiv", Operator: "mykolaivoblenergo",
		LastSuccessAt: now, PayloadVersion: "test", Declared: true, Enabled: true,
	}
	err = commit.SaveOperatorRound(fenced, []model.Snapshot{snapshot}, health)
	if !errors.Is(err, apperr.ErrLeaseLost) {
		t.Fatalf("stale-generation commit error = %v, want ErrLeaseLost", err)
	}
	if got := apperr.Class(err); got != "lease_lost" {
		t.Fatalf("stale-generation error class = %s, want lease_lost", got)
	}
	if got := countRows(t, db, `SELECT COUNT(*) FROM snapshots WHERE id='stale-round-snapshot'`); got != 0 {
		t.Fatalf("stale round snapshots = %d, want 0", got)
	}
	if got := countRows(t, db, `SELECT COUNT(*) FROM source_health WHERE source_id='miyinvertor' AND region_id='mykolaiv' AND operator_id='mykolaivoblenergo'`); got != 0 {
		t.Fatalf("stale round health rows = %d, want 0", got)
	}
}

func TestRoundCommitUsesFreshClockForLeaseExpiry(t *testing.T) {
	f := newPipelineFixture(t)
	ctx := context.Background()
	db := f.db
	now := f.now.Now()

	lease, acquired, err := (storeLeaseBackend{db: db}).Acquire(ctx, "source_poll", "fresh-owner", time.Minute)
	if err != nil || !acquired {
		t.Fatalf("acquire lease: acquired=%v err=%v", acquired, err)
	}
	fenced := store.WithLease(ctx, lease)
	commit := &roundCommitStore{db: db}
	snapshot := miySnapshot("fresh-round-snapshot", "fresh-round-digest", now,
		miyInterval("fresh-round-interval", now.Add(-time.Minute), now.Add(time.Minute)))
	health := model.SourceHealth{
		Source: "miyinvertor", Region: "mykolaiv", Operator: "mykolaivoblenergo",
		LastSuccessAt: now, PayloadVersion: "test", Declared: true, Enabled: true,
	}
	if err := commit.SaveOperatorRound(fenced, []model.Snapshot{snapshot}, health); err != nil {
		t.Fatalf("fresh-generation commit: %v", err)
	}
	if got := countRows(t, db, `SELECT COUNT(*) FROM snapshots WHERE id='fresh-round-snapshot'`); got != 1 {
		t.Fatalf("fresh round snapshots = %d, want 1", got)
	}
}
