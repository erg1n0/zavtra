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

func TestRoundCommitSemanticRevisionIdentity(t *testing.T) {
	f := newPipelineFixture(t)
	ctx := context.Background()
	now := f.now.Now()
	commit := &roundCommitStore{db: f.db}
	snapshot := miySnapshot("identity-snapshot", "same-digest", now, miyInterval("identity-interval", now.Add(-time.Minute), now.Add(time.Minute)))
	health := model.SourceHealth{Source: "miyinvertor", Region: "mykolaiv", Operator: "mykolaivoblenergo", LastSuccessAt: now, PayloadVersion: "test", Declared: true, Enabled: true}
	changed, revisions, err := commit.SaveOperatorRoundWithRevisions(ctx, []model.Snapshot{snapshot}, health)
	if err != nil || !changed || len(revisions) != 1 || !revisions[0].Appended || revisions[0].Seq <= 0 {
		t.Fatalf("first commit: changed=%v revisions=%+v err=%v", changed, revisions, err)
	}
	first := revisions[0].Seq
	changed, revisions, err = commit.SaveOperatorRoundWithRevisions(ctx, []model.Snapshot{snapshot}, health)
	if err != nil || changed || len(revisions) != 1 || revisions[0].Appended || revisions[0].Seq != first {
		t.Fatalf("unchanged commit: changed=%v revisions=%+v err=%v", changed, revisions, err)
	}
	snapshot.UnavailableReason = "schedule_may_not_apply"
	changed, revisions, err = commit.SaveOperatorRoundWithRevisions(ctx, []model.Snapshot{snapshot}, health)
	if err != nil || changed || len(revisions) != 1 || !revisions[0].Appended || revisions[0].Seq == first {
		t.Fatalf("warning commit: changed=%v revisions=%+v err=%v", changed, revisions, err)
	}
	if _, err := f.db.ExecContext(ctx, `CREATE TRIGGER revision_fail_health BEFORE INSERT ON source_health BEGIN SELECT RAISE(ABORT,'forced failure'); END`); err != nil {
		t.Fatal(err)
	}
	snapshot.UnavailableReason = ""
	changed, revisions, err = commit.SaveOperatorRoundWithRevisions(ctx, []model.Snapshot{snapshot}, health)
	if err == nil || changed || len(revisions) != 0 {
		t.Fatalf("failed commit exposed identities: changed=%v revisions=%+v err=%v", changed, revisions, err)
	}
}

func TestRoundCommitStaleFenceExposesNoRevision(t *testing.T) {
	f := newPipelineFixture(t)
	ctx := context.Background()
	lease, acquired, err := (storeLeaseBackend{db: f.db}).Acquire(ctx, "source_poll", "revision-owner", time.Minute)
	if err != nil || !acquired {
		t.Fatalf("acquire lease: %v %v", acquired, err)
	}
	if _, err := f.db.ExecContext(ctx, `UPDATE scheduler_leases SET generation=generation+1 WHERE name=? AND owner=?`, lease.Name, lease.Owner); err != nil {
		t.Fatal(err)
	}
	now := f.now.Now()
	snapshot := miySnapshot("fenced-identity", "digest", now, miyInterval("fenced-interval", now.Add(-time.Minute), now.Add(time.Minute)))
	health := model.SourceHealth{Source: "miyinvertor", Region: "mykolaiv", Operator: "mykolaivoblenergo", LastSuccessAt: now, PayloadVersion: "test", Declared: true, Enabled: true}
	changed, revisions, err := (&roundCommitStore{db: f.db}).SaveOperatorRoundWithRevisions(store.WithLease(ctx, lease), []model.Snapshot{snapshot}, health)
	if !errors.Is(err, apperr.ErrLeaseLost) || changed || len(revisions) != 0 {
		t.Fatalf("fenced commit: changed=%v revisions=%+v err=%v", changed, revisions, err)
	}
}
