package app

import (
	"context"
	"errors"
	"testing"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
	"energy-mk/internal/source/ranok"
	"energy-mk/internal/store"
)

// TestLoadSnapshotsRecomputesStalenessAtRead proves that schedule inputs stop
// being usable once fetch recency elapses, even when no poll has rewritten the
// snapshots or the health row since the last success.
func TestLoadSnapshotsRecomputesStalenessAtRead(t *testing.T) {
	f := newPipelineFixture(t)
	ctx := context.Background()
	if err := f.pipe.PollRound(ctx); err != nil {
		t.Fatalf("poll round: %v", err)
	}

	fresh, err := f.pipe.loadSnapshots(ctx, "mykolaiv", "mykolaivoblenergo", "1.1")
	if err != nil {
		t.Fatalf("load fresh snapshots: %v", err)
	}
	if len(fresh) == 0 {
		t.Fatal("poll stored no mykolaiv snapshots")
	}
	for _, snapshot := range fresh {
		if snapshot.Stale {
			t.Fatalf("snapshot %s is stale immediately after a successful fetch", snapshot.ID)
		}
	}

	// Advance past the configured fetch recency without polling again. The
	// stored snapshot and health rows still say "fresh"; only a read-time
	// recompute can protect the schedule gates.
	f.now.Advance(16 * time.Minute)
	if got := countRows(t, f.db, `SELECT COUNT(*) FROM snapshots WHERE stale = 1`); got != 0 {
		t.Fatalf("stored stale snapshots = %d before read, want 0", got)
	}
	if got := countRows(t, f.db, `SELECT COUNT(*) FROM source_health WHERE stale = 1`); got != 0 {
		t.Fatalf("stored stale health rows = %d before read, want 0", got)
	}

	expired, err := f.pipe.loadSnapshots(ctx, "mykolaiv", "mykolaivoblenergo", "1.1")
	if err != nil {
		t.Fatalf("load expired snapshots: %v", err)
	}
	if len(expired) != len(fresh) {
		t.Fatalf("expired snapshots = %d, want %d", len(expired), len(fresh))
	}
	for _, snapshot := range expired {
		if !snapshot.Stale {
			t.Fatalf("snapshot %s stayed fresh past fetch recency", snapshot.ID)
		}
	}
}

// TestRejectedPayloadMakesPriorOperatorSnapshotsUnusable proves the operator
// isolation rule on a whole-payload rejection of an operator whose queue
// coverage is fixed: the rejected operator's earlier snapshots are still
// stored, but app freshness must not keep serving them as usable after the
// source stopped producing a parseable page. The sibling ДнЕМ operator, whose
// catalogue is dynamic, and the other region keep their fresh data.
func TestRejectedPayloadMakesPriorOperatorSnapshotsUnusable(t *testing.T) {
	f := newPipelineFixture(t)
	ctx := context.Background()
	if err := f.pipe.PollRound(ctx); err != nil {
		t.Fatalf("initial poll round: %v", err)
	}

	prior, err := f.pipe.loadSnapshots(ctx, "dnipro", "tsek", "")
	if err != nil {
		t.Fatalf("load prior tsek snapshots: %v", err)
	}
	if len(prior) == 0 {
		t.Fatal("initial poll stored no tsek snapshots")
	}
	for _, snapshot := range prior {
		if snapshot.Stale {
			t.Fatalf("tsek snapshot %s is stale after its successful fetch", snapshot.ID)
		}
	}

	f.fake.mu.Lock()
	f.fake.pages["dnipro-cek"] = rejectedTsekPageWithUnmappedQueue(t)
	f.fake.mu.Unlock()
	if err := f.pipe.PollRound(ctx); !errors.Is(err, apperr.ErrPayloadIncompatible) {
		t.Fatalf("rejection poll round error = %v, want payload incompatible", err)
	}

	rejected, err := f.pipe.loadSnapshots(ctx, "dnipro", "tsek", "")
	if err != nil {
		t.Fatalf("load rejected tsek snapshots: %v", err)
	}
	if len(rejected) != len(prior) {
		t.Fatalf("rejected tsek snapshots = %d, want the retained %d", len(rejected), len(prior))
	}
	for _, snapshot := range rejected {
		if !snapshot.Stale {
			t.Fatalf("tsek snapshot %s stayed usable after its payload was rejected", snapshot.ID)
		}
	}

	healthy, err := f.pipe.loadSnapshots(ctx, "dnipro", "dnem", "")
	if err != nil {
		t.Fatalf("load dnem snapshots: %v", err)
	}
	if len(healthy) == 0 {
		t.Fatal("dnem lost its snapshots to a tsek rejection")
	}
	for _, snapshot := range healthy {
		if snapshot.Stale {
			t.Fatalf("dnem snapshot %s was degraded by the tsek rejection", snapshot.ID)
		}
	}

	other, err := f.pipe.loadSnapshots(ctx, "mykolaiv", "mykolaivoblenergo", "1.1")
	if err != nil {
		t.Fatalf("load mykolaiv snapshots: %v", err)
	}
	if len(other) == 0 {
		t.Fatal("mykolaiv lost its snapshots to a tsek rejection")
	}
	for _, snapshot := range other {
		if snapshot.Stale {
			t.Fatalf("mykolaiv snapshot %s was degraded by a dnipro rejection", snapshot.ID)
		}
	}
}

// TestBatchFreshnessRejectsPriorSuccessAfterPayloadRejection proves the same
// fail-closed rule at the pre-send batch gate: a recent last success must not
// authorize a digest of snapshots the source has since rejected, while the
// sibling operator's own success still does. The rejection targets the ЦЕК
// page, whose queue coverage is still fixed; the ДнЕМ catalogue is dynamic.
func TestBatchFreshnessRejectsPriorSuccessAfterPayloadRejection(t *testing.T) {
	f := newPipelineFixture(t)
	ctx := context.Background()
	if err := f.pipe.PollRound(ctx); err != nil {
		t.Fatalf("initial poll round: %v", err)
	}
	dnemScope := store.BatchScope{
		ProfileID: "profile-4242",
		Source:    "miyinvertor",
		Region:    "dnipro",
		Operator:  "dnem",
		Queue:     "1.1",
		DateLabel: "2026-11-23",
	}
	tsekScope := dnemScope
	tsekScope.Operator = "tsek"

	freshnessAt := func(scope store.BatchScope) ranok.Freshness {
		t.Helper()
		tx, err := f.db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("begin transaction: %v", err)
		}
		defer func() { _ = tx.Rollback() }()
		freshness, _, err := batchFreshnessTx(ctx, tx, scope, f.now.Now().UTC(), f.pipe.thresholds)
		if err != nil {
			t.Fatalf("batch freshness for %s: %v", scope.Operator, err)
		}
		return freshness
	}

	if verdict := freshnessAt(dnemScope); !verdict.HasLastSuccess {
		t.Fatal("dnem batch freshness has no last success after a successful poll")
	}
	if verdict := freshnessAt(tsekScope); !verdict.HasLastSuccess {
		t.Fatal("tsek batch freshness has no last success after a successful poll")
	}

	f.fake.mu.Lock()
	f.fake.pages["dnipro-cek"] = rejectedTsekPageWithUnmappedQueue(t)
	f.fake.mu.Unlock()
	if err := f.pipe.PollRound(ctx); !errors.Is(err, apperr.ErrPayloadIncompatible) {
		t.Fatalf("rejection poll round error = %v, want payload incompatible", err)
	}

	if verdict := freshnessAt(tsekScope); verdict.HasLastSuccess {
		t.Fatal("rejected tsek still reports a usable last success to the batch gate")
	}
	if verdict := freshnessAt(dnemScope); !verdict.HasLastSuccess {
		t.Fatal("dnem lost its usable last success to the tsek rejection")
	}

}

// TestFutureLastSuccessIsUnusableAtRead proves a future-dated local fetch
// instant cannot authorize schedule data: the read-time freshness recompute
// treats the whole operator scope as unusable until a credible fetch lands.
func TestFutureLastSuccessIsUnusableAtRead(t *testing.T) {
	f := newPipelineFixture(t)
	ctx := context.Background()
	if err := f.pipe.PollRound(ctx); err != nil {
		t.Fatalf("poll round: %v", err)
	}
	future := formatTime(f.now.Now().UTC().Add(time.Hour))
	if _, err := f.db.ExecContext(ctx, `
UPDATE source_health SET last_success_at=? WHERE source_id=? AND region_id=? AND operator_id=?`,
		future, "miyinvertor", "mykolaiv", "mykolaivoblenergo"); err != nil {
		t.Fatalf("seed future last success: %v", err)
	}

	snapshots, err := f.pipe.loadSnapshots(ctx, "mykolaiv", "mykolaivoblenergo", "1.1")
	if err != nil {
		t.Fatalf("load snapshots: %v", err)
	}
	if len(snapshots) == 0 {
		t.Fatal("expected stored mykolaiv snapshots")
	}
	for _, snapshot := range snapshots {
		if !snapshot.Stale {
			t.Fatalf("snapshot %s stayed usable from a future last-success instant", snapshot.ID)
		}
	}
}

// TestFutureSnapshotFetchTimeIsUnusableAtRead proves a snapshot's own future
// local fetch instant cannot authorize schedule data, even when the operator's
// recorded last success is recent.
func TestFutureSnapshotFetchTimeIsUnusableAtRead(t *testing.T) {
	f := newPipelineFixture(t)
	ctx := context.Background()
	if err := f.pipe.PollRound(ctx); err != nil {
		t.Fatalf("poll round: %v", err)
	}
	future := formatTime(f.now.Now().UTC().Add(time.Hour))
	if _, err := f.db.ExecContext(ctx, `
UPDATE snapshots SET fetched_at=? WHERE source_id=? AND region_id=? AND operator_id=?`,
		future, "miyinvertor", "mykolaiv", "mykolaivoblenergo"); err != nil {
		t.Fatalf("seed future snapshot fetch time: %v", err)
	}

	snapshots, err := f.pipe.loadSnapshots(ctx, "mykolaiv", "mykolaivoblenergo", "1.1")
	if err != nil {
		t.Fatalf("load snapshots: %v", err)
	}
	if len(snapshots) == 0 {
		t.Fatal("expected stored mykolaiv snapshots")
	}
	for _, snapshot := range snapshots {
		if !snapshot.Stale {
			t.Fatalf("snapshot %s stayed usable from a future local fetch instant", snapshot.ID)
		}
	}
}

// TestMissingSnapshotFetchTimeIsUnusableAtRead proves a snapshot without a
// credible local fetch instant is unavailable rather than trusted because its
// first observation or page timestamp looks recent.
func TestMissingSnapshotFetchTimeIsUnusableAtRead(t *testing.T) {
	f := newPipelineFixture(t)
	ctx := context.Background()
	if err := f.pipe.PollRound(ctx); err != nil {
		t.Fatalf("poll round: %v", err)
	}
	if _, err := f.db.ExecContext(ctx, `
UPDATE snapshots SET fetched_at='' WHERE source_id=? AND region_id=? AND operator_id=?`,
		"miyinvertor", "mykolaiv", "mykolaivoblenergo"); err != nil {
		t.Fatalf("seed missing snapshot fetch time: %v", err)
	}

	snapshots, err := f.pipe.loadSnapshots(ctx, "mykolaiv", "mykolaivoblenergo", "1.1")
	if err != nil {
		t.Fatalf("load snapshots: %v", err)
	}
	if len(snapshots) == 0 {
		t.Fatal("expected stored mykolaiv snapshots")
	}
	for _, snapshot := range snapshots {
		if !snapshot.Stale {
			t.Fatalf("snapshot %s stayed usable without a local fetch instant", snapshot.ID)
		}
	}
}

// TestFutureFirstObservationIsUnusableAtRead proves a future-dated first
// observation is rejected as evidence rather than clamped to zero age.
func TestFutureFirstObservationIsUnusableAtRead(t *testing.T) {
	f := newPipelineFixture(t)
	ctx := context.Background()
	if err := f.pipe.PollRound(ctx); err != nil {
		t.Fatalf("poll round: %v", err)
	}
	future := formatTime(f.now.Now().UTC().Add(time.Hour))
	if _, err := f.db.ExecContext(ctx, `
UPDATE snapshots SET first_observed_at=? WHERE source_id=? AND region_id=? AND operator_id=?`,
		future, "miyinvertor", "mykolaiv", "mykolaivoblenergo"); err != nil {
		t.Fatalf("seed future first observation: %v", err)
	}

	snapshots, err := f.pipe.loadSnapshots(ctx, "mykolaiv", "mykolaivoblenergo", "1.1")
	if err != nil {
		t.Fatalf("load snapshots: %v", err)
	}
	if len(snapshots) == 0 {
		t.Fatal("expected stored mykolaiv snapshots")
	}
	for _, snapshot := range snapshots {
		if !snapshot.Stale {
			t.Fatalf("snapshot %s stayed usable from a future first-observation instant", snapshot.ID)
		}
	}
}

// TestOperatorFailureHealthRejectsFutureLastSuccess covers the failure-path
// health recompute, which must not clamp a future last success to fresh.
func TestOperatorFailureHealthRejectsFutureLastSuccess(t *testing.T) {
	now := time.Date(2026, 11, 23, 5, 20, 0, 0, time.UTC)
	health := operatorFailureHealth(
		model.SourceHealth{LastSuccessAt: now.Add(time.Hour)},
		"miyinvertor",
		source.Region{ID: "mykolaiv", Enabled: true},
		"mykolaivoblenergo",
		errors.New("fetch failed"),
		now,
		ranok.Thresholds{FetchRecency: 15 * time.Minute, MaxPublicationAge: 24 * time.Hour},
	)
	if !health.Stale {
		t.Fatal("operator failure health clamped a future last success to fresh")
	}
}
