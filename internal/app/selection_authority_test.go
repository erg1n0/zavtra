package app

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"energy-mk/internal/schedule/model"
	"energy-mk/internal/store"
)

// commitTestSelection stages one publication and commits it through the fenced
// operator authority API. Startup never writes activation, so a test that needs
// a prior selection must create it from a real, confirmed observation.
func commitTestSelection(t *testing.T, db *sql.DB, now time.Time, region, operator, sourceID, observationID string) {
	t.Helper()
	dateLabel := now.UTC().Format("2006-01-02")
	snapshot := testSelectionSnapshot(sourceID, region, operator,
		fmt.Sprintf("seed-%s-%s-%s-1.1-%s", sourceID, region, operator, dateLabel),
		"seed-digest-"+observationID, dateLabel, now)
	commitTestSnapshots(t, db, now, region, operator, sourceID, observationID, []model.Snapshot{snapshot})
}

// commitTestSnapshots stages the given snapshots and commits them through one
// fenced operator observation, so current-authority readers project them.
func commitTestSnapshots(t *testing.T, db *sql.DB, now time.Time, region, operator, sourceID, observationID string, snapshots []model.Snapshot) {
	t.Helper()
	ctx := context.Background()
	policy, err := store.ReadRegionalPolicy(ctx, db, region)
	if err != nil {
		t.Fatalf("read policy for %s: %v", region, err)
	}
	var op *store.OperatorRegionalPolicy
	for i := range policy.Operators {
		if policy.Operators[i].OperatorID == operator {
			op = &policy.Operators[i]
			break
		}
	}
	if op == nil || len(op.Routes) == 0 {
		t.Fatalf("no approved route for %s/%s", region, operator)
	}
	endpointID, role := "", ""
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
	if endpointID == "" {
		t.Fatalf("source %s is not an approved route for %s/%s", sourceID, region, operator)
	}
	lease, acquired, err := (storeLeaseBackend{db: db}).Acquire(ctx, "source_poll", "test-selection-"+region, time.Minute)
	if err != nil || !acquired {
		t.Fatalf("acquire selection lease: acquired=%v err=%v", acquired, err)
	}
	fenced := store.WithLease(ctx, lease)
	health := model.SourceHealth{Source: model.SourceID(sourceID), Region: model.RegionID(region), Operator: model.OperatorID(operator),
		LastSuccessAt: now, PayloadVersion: "test", Declared: true, Enabled: true}
	_, revisions, err := (&roundCommitStore{db: db}).SaveOperatorRoundWithRevisions(fenced, snapshots, health)
	if err != nil || len(revisions) == 0 {
		t.Fatalf("stage selection publication: revisions=%v err=%v", revisions, err)
	}
	defer func() { _, _ = (storeLeaseBackend{db: db}).Release(ctx, lease) }()
	if _, err := store.CommitOperatorObservation(fenced, db, store.CommitOperatorObservationInput{
		RegionID: region, OperatorID: operator, Generation: op.Generation, Lease: lease,
		SourceID: sourceID, EndpointID: endpointID, Role: role,
		ObservationID: observationID, ObservedAt: now, Publications: revisions,
	}); err != nil {
		t.Fatalf("commit selection observation: %v", err)
	}
}

func testSelectionSnapshot(sourceID, region, operator, id, digest, dateLabel string, now time.Time) model.Snapshot {
	return model.Snapshot{
		ID: id, Source: model.SourceID(sourceID), Region: model.RegionID(region),
		Operator: model.OperatorID(operator), Queue: "1.1", DateLabel: dateLabel,
		State: model.StateScheduled,
		Intervals: []model.Interval{{ID: id + "-i", Queue: "1.1", DateLabel: dateLabel,
			Start: now.Add(-time.Minute), End: now.Add(time.Minute), Certainty: model.CertaintyDefinite}},
		Provenance: model.Provenance{Source: sourceID, PayloadVersion: "test", Digest: digest,
			FetchedAt: now, FirstObservedAt: now},
	}
}

// adoptTestSelections runs a hand-built round through the same fenced authority
// path as a real poll: stage exact publication revisions under a fresh lease,
// then commit the operator observations.
func adoptTestSelections(t *testing.T, f *pipelineFixture, round OperatorPollRound) error {
	return adoptTestSelectionsCtx(t, f, context.Background(), round)
}

func adoptTestSelectionsCtx(t *testing.T, f *pipelineFixture, ctx context.Context, round OperatorPollRound) error {
	t.Helper()
	lease, acquired, err := (storeLeaseBackend{db: f.db}).Acquire(context.WithoutCancel(ctx), "source_poll", "test-adopt-"+fmt.Sprint(len(round.Results))+"-"+t.Name(), time.Minute)
	if err != nil || !acquired {
		t.Fatalf("acquire adoption lease: acquired=%v err=%v", acquired, err)
	}
	defer func() { _, _ = (storeLeaseBackend{db: f.db}).Release(context.Background(), lease) }()
	fenced := context.WithValue(store.WithLease(ctx, lease), refreshLeaseContextKey{}, lease)
	for i := range round.Results {
		result := &round.Results[i]
		if result.Health.Source == "" || result.Health.Region == "" || result.Health.Operator == "" {
			result.Health = model.SourceHealth{Source: result.Source, Region: result.Region, Operator: result.Operator,
				LastSuccessAt: f.now.Now(), PayloadVersion: "test", Declared: true, Enabled: true}
		}
		if len(result.Revisions) == 0 && len(result.Snapshots) > 0 {
			_, revisions, err := (&roundCommitStore{db: f.db}).SaveOperatorRoundWithRevisions(fenced, result.Snapshots, result.Health)
			if err != nil {
				return fmt.Errorf("stage adoption publication: %w", err)
			}
			result.Revisions = revisions
		}
		if result.Generation == 0 || result.EndpointID == "" {
			policy, err := store.ReadRegionalPolicy(ctx, f.db, string(result.Region))
			if err != nil {
				return err
			}
			for _, op := range policy.Operators {
				if op.OperatorID != string(result.Operator) {
					continue
				}
				result.Generation = op.Generation
				for _, route := range op.Routes {
					if route.SourceID == string(result.Source) {
						result.EndpointID = route.EndpointID
						break
					}
				}
			}
		}
	}
	return f.pipe.adoptPollSelections(fenced, round)
}

// leasedTestContext supplies the refresh lease that production poll rounds
// receive from the refresh service, so direct round tests exercise the same
// fenced commit path.
func leasedTestContext(t *testing.T, db *sql.DB) context.Context {
	t.Helper()
	lease, acquired, err := (storeLeaseBackend{db: db}).Acquire(context.Background(), "source_poll", "test-round", time.Minute)
	if err != nil || !acquired {
		t.Fatalf("acquire round lease: acquired=%v err=%v", acquired, err)
	}
	return context.WithValue(store.WithLease(context.Background(), lease), refreshLeaseContextKey{}, lease)
}

// seedTestExactPolicy installs the minimal reviewed policy rows needed for a
// synthetic test scope to commit confirmed operator observations through the
// production fenced helpers. It does not fabricate activation or authority.
func seedTestExactPolicy(t *testing.T, db *sql.DB, sourceID, region, operator, endpoint, externalID, queueKey string) {
	t.Helper()
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := db.Exec(q, args...); err != nil {
			t.Fatalf("seed exact policy %q: %v", q, err)
		}
	}
	exec(`INSERT OR IGNORE INTO regional_policy_revision(region_id,revision) VALUES (?,1)`, region)
	exec(`INSERT OR IGNORE INTO operator_policy(region_id,operator_id,generation) VALUES (?,?,1)`, region, operator)
	exec(`INSERT OR IGNORE INTO approved_regional_routes(source_id,region_id,operator_id,endpoint_id) VALUES (?,?,?,?)`, sourceID, region, operator, endpoint)
	exec(`INSERT OR IGNORE INTO approved_regional_bindings(source_id,region_id,operator_id,endpoint_id,external_id,queue_key) VALUES (?,?,?,?,?,?)`, sourceID, region, operator, endpoint, externalID, queueKey)
	exec(`INSERT OR IGNORE INTO operator_route_order(region_id,operator_id,source_id,endpoint_id,rank) VALUES (?,?,?,?,1)`, region, operator, sourceID, endpoint)
}
