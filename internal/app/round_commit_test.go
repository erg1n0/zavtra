package app

import (
	"context"
	"errors"
	"testing"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/logging"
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

	_, err := commit.SaveOperatorRound(ctx, []model.Snapshot{snapshot}, health)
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
	if _, err := commit.SaveOperatorRound(ctx, []model.Snapshot{snapshot}, health); err != nil {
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
	_, err = commit.SaveOperatorRound(fenced, []model.Snapshot{snapshot}, health)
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
	if _, err := commit.SaveOperatorRound(fenced, []model.Snapshot{snapshot}, health); err != nil {
		t.Fatalf("fresh-generation commit: %v", err)
	}
	if got := countRows(t, db, `SELECT COUNT(*) FROM snapshots WHERE id='fresh-round-snapshot'`); got != 1 {
		t.Fatalf("fresh round snapshots = %d, want 1", got)
	}
}

// TestRoundCommitReportsContentChange proves the committed change flag comes
// from the replaced rows' prior digests inside the existing transaction: a
// first write and a changed digest are changes, an identical rewrite and a
// health-only write are not, and a failed commit reports no change.
func TestRoundCommitReportsContentChange(t *testing.T) {
	f := newPipelineFixture(t)
	ctx := context.Background()
	db := f.db
	now := f.now.Now()
	commit := &roundCommitStore{db: db}
	health := model.SourceHealth{
		Source: "miyinvertor", Region: "mykolaiv", Operator: "mykolaivoblenergo",
		LastSuccessAt: now, PayloadVersion: "test", Declared: true, Enabled: true,
	}
	snapshot := func(digest string) model.Snapshot {
		return miySnapshot("change-round-snapshot", digest, now,
			miyInterval("change-round-interval", now.Add(-time.Minute), now.Add(time.Minute)))
	}

	changed, err := commit.SaveOperatorRound(ctx, []model.Snapshot{snapshot("digest-a")}, health)
	if err != nil {
		t.Fatalf("first commit: %v", err)
	}
	if !changed {
		t.Fatal("first commit reported no content change, want changed")
	}

	changed, err = commit.SaveOperatorRound(ctx, []model.Snapshot{snapshot("digest-a")}, health)
	if err != nil {
		t.Fatalf("repeat commit: %v", err)
	}
	if changed {
		t.Fatal("identical rewrite reported a content change, want unchanged")
	}

	changed, err = commit.SaveOperatorRound(ctx, []model.Snapshot{snapshot("digest-b")}, health)
	if err != nil {
		t.Fatalf("changed commit: %v", err)
	}
	if !changed {
		t.Fatal("changed digest reported no content change, want changed")
	}

	changed, err = commit.SaveOperatorRound(ctx, nil, health)
	if err != nil {
		t.Fatalf("health-only commit: %v", err)
	}
	if changed {
		t.Fatal("health-only commit reported a content change, want unchanged")
	}

	if _, err := db.ExecContext(ctx, `CREATE TRIGGER round_change_fail_health
BEFORE INSERT ON source_health
WHEN NEW.source_id='miyinvertor' BEGIN SELECT RAISE(ABORT,'forced health failure'); END`); err != nil {
		t.Fatalf("create failing trigger: %v", err)
	}
	defer func() {
		if _, err := db.ExecContext(ctx, `DROP TRIGGER round_change_fail_health`); err != nil {
			t.Errorf("drop failing trigger: %v", err)
		}
	}()

	changed, err = commit.SaveOperatorRound(ctx, []model.Snapshot{snapshot("digest-c")}, health)
	if err == nil {
		t.Fatal("failed commit returned no error")
	}
	if changed {
		t.Fatal("failed commit reported a content change, want false")
	}
	if got := countRows(t, db, `SELECT COUNT(*) FROM snapshots WHERE id='change-round-snapshot' AND canonical_digest='digest-b'`); got != 1 {
		t.Fatalf("durable snapshot after failed commit = %d rows with digest-b, want the prior revision", got)
	}
}

// TestRoundCommitContentChangeEmitsOneInfoAfterCommit proves a real committed
// content change writes exactly one info record scoped to its operator, and
// that an unchanged refresh with health writes adds no record.
func TestRoundCommitContentChangeEmitsOneInfoAfterCommit(t *testing.T) {
	f := newReliabilityFixture(t)
	log, buf := newPollCaptureLogger()
	f.poller.logger = log
	ctx := context.Background()

	round := f.poller.Poll(ctx)
	if round.Err != nil {
		t.Fatalf("first poll error = %v", round.Err)
	}
	if len(round.Results) == 0 {
		t.Fatal("first poll committed no operator result")
	}

	records := recordsForMessage(t, buf, logging.MsgContentChanged)
	if len(records) != len(round.Results) {
		t.Fatalf("content-change records = %d, want one per committed operator result (%d): %v",
			len(records), len(round.Results), records)
	}
	perOperator := map[string]int{}
	for _, record := range records {
		if record["level"] != "INFO" {
			t.Fatalf("content-change level = %v, want INFO", record["level"])
		}
		if record["component"] != "poller" || record["stage"] != "commit" {
			t.Fatalf("content-change scope = %v/%v, want poller/commit", record["component"], record["stage"])
		}
		for _, key := range []string{"source", "region", "operator", "role"} {
			if value, _ := record[key].(string); value == "" {
				t.Fatalf("content-change record missing %s: %v", key, record)
			}
		}
		operator, _ := record["operator"].(string)
		perOperator[operator]++
	}
	for _, result := range round.Results {
		if got := perOperator[string(result.Operator)]; got != 1 {
			t.Fatalf("content-change records for %s = %d, want exactly 1", result.Operator, got)
		}
	}

	// The same payload against the same clock is an unchanged refresh: it
	// still commits health, but writes no further content-change record.
	round = f.poller.Poll(ctx)
	if round.Err != nil {
		t.Fatalf("second poll error = %v", round.Err)
	}
	if got := len(recordsForMessage(t, buf, logging.MsgContentChanged)); got != len(records) {
		t.Fatalf("content-change records after unchanged refresh = %d, want the original %d", got, len(records))
	}
}
