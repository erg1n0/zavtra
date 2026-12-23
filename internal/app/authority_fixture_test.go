package app

import (
	"context"
	"database/sql"
	"net/http"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/store"
)

// newUnselectedPipelineFixture builds the real pipeline and catalogue with no
// initial operator selection, so tests can stage their own exact authority
// without colliding with a default seed scope.
func newUnselectedPipelineFixture(t *testing.T) *pipelineFixture {
	t.Helper()
	cfg := pipelineConfig(t)
	db := openTestDB(t, cfg)
	now := clock.NewFakeClock(time.Date(2026, 11, 23, 5, 20, 0, 0, time.UTC))
	seedDayBoundaryClearEmergency(t, db, now.Now())
	fake := &fakeTransport{t: t, pages: miyinvertorFixtures(t)}
	pipe, err := NewPipeline(context.Background(), PipelineDeps{
		Config:     cfg,
		DB:         db,
		Clock:      now,
		HTTPClient: &http.Client{Transport: fake},
	})
	if err != nil {
		t.Fatalf("build unselected pipeline: %v", err)
	}
	return &pipelineFixture{t: t, db: db, now: now, fake: fake, pipe: pipe}
}

// commitFixtureAuthority installs a real confirmed operator observation with a
// previous-day publication so routine fixtures do not collide with the current
// queue/day snapshots that behaviour tests stage themselves.
func commitFixtureAuthority(t *testing.T, db *sql.DB, now time.Time, region, operator, sourceID, observationID string) {
	t.Helper()
	ctx := context.Background()
	if err := store.ReconcileRegionalCatalogue(ctx, db, nil); err != nil {
		t.Fatalf("reconcile catalogue for %s: %v", region, err)
	}
	policy, err := store.ReadRegionalPolicy(ctx, db, region)
	if err != nil {
		t.Fatalf("read policy for %s: %v", region, err)
	}
	var generation int64
	endpointID, role := "", ""
	for _, op := range policy.Operators {
		if op.OperatorID != operator {
			continue
		}
		generation = op.Generation
		for i, route := range op.Routes {
			if route.SourceID == sourceID {
				endpointID = route.EndpointID
				if i == 0 {
					role = "primary"
				} else {
					role = "fallback"
				}
				break
			}
		}
	}
	if endpointID == "" || generation == 0 {
		t.Fatalf("no approved route for %s/%s/%s", region, operator, sourceID)
	}
	lease, acquired, err := (storeLeaseBackend{db: db}).Acquire(ctx, "source_poll", "fixture-authority-"+observationID, time.Minute)
	if err != nil || !acquired {
		t.Fatalf("acquire authority lease: acquired=%v err=%v", acquired, err)
	}
	fenced := store.WithLease(ctx, lease)
	defer func() { _, _ = (storeLeaseBackend{db: db}).Release(context.Background(), lease) }()
	dateLabel := "2026-11-20"
	// The snapshot identity follows the owned scope, not the observation:
	// successive commits to the same operator view refresh one snapshot
	// instead of colliding on a second ID for the same queue/day tuple.
	// Observation identity stays per-call so each commit installs a distinct
	// current operator observation with its own observed_at.
	snapshotID := "fixture-" + region + "-" + operator + "-" + sourceID
	snapshot := model.Snapshot{
		ID: snapshotID, Source: model.SourceID(sourceID),
		Region: model.RegionID(region), Operator: model.OperatorID(operator),
		Queue: "1.1", DateLabel: dateLabel, State: model.StateScheduled,
		Intervals: []model.Interval{{ID: "fixture-" + observationID + "-i", Queue: "1.1", DateLabel: dateLabel,
			Start: now.Add(-time.Minute), End: now.Add(time.Minute), Certainty: model.CertaintyDefinite}},
		Provenance: model.Provenance{Source: sourceID, PayloadVersion: "test", Digest: "fixture-" + observationID,
			FetchedAt: now, FirstObservedAt: now},
	}
	health := model.SourceHealth{Source: model.SourceID(sourceID), Region: model.RegionID(region),
		Operator: model.OperatorID(operator), LastSuccessAt: now, PayloadVersion: "test", Declared: true, Enabled: true}
	_, revisions, err := (&roundCommitStore{db: db}).SaveOperatorRoundWithRevisions(fenced, []model.Snapshot{snapshot}, health)
	if err != nil || len(revisions) != 1 {
		t.Fatalf("stage fixture publication: revisions=%v err=%v", revisions, err)
	}
	if _, err := store.CommitOperatorObservation(fenced, db, store.CommitOperatorObservationInput{
		RegionID: region, OperatorID: operator, Generation: generation, Lease: lease,
		SourceID: sourceID, EndpointID: endpointID, Role: role, ObservationID: observationID,
		ObservedAt: now, Publications: revisions,
	}); err != nil {
		t.Fatalf("commit fixture observation: %v", err)
	}
}
