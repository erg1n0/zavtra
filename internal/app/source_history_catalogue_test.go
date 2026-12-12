package app

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
	"energy-mk/internal/source/offenergy"
	"energy-mk/internal/store"
)

var errCatalogueScheduleUnavailable = errors.New("schedule unavailable")

type catalogueHistorySource struct {
	invalid bool
	partial bool
	now     time.Time
}

func (s catalogueHistorySource) ID() model.SourceID                { return offenergy.SourceID }
func (s catalogueHistorySource) Capabilities() []source.Capability { return nil }
func historyRequest(ctx context.Context, endpoint string) {
	r, id := source.BeginHistoryAttempt(ctx, "official", "mykolaiv", endpoint)
	if r != nil {
		_ = r.Finish(ctx, id, source.AttemptFacts{Succeeded: true, Status: 200, Class: "ok"})
	}
}
func (s catalogueHistorySource) Fetch(ctx context.Context, _ source.FetchRequest) ([]source.OperatorFetch, error) {
	for _, endpoint := range []string{"gpv", "gav", "sgav"} {
		historyRequest(ctx, endpoint)
	}
	err := errCatalogueScheduleUnavailable
	if s.partial {
		digest := "gav-digest"
		if s.invalid {
			digest = ""
		}
		err = &offenergy.PartialBundleError{GAV: offenergy.Catalogue{Kind: offenergy.CatalogueGAV, Valid: true, Digest: digest, FetchedAt: s.now}, Err: err}
	}
	return []source.OperatorFetch{{Operator: offenergy.Operator, Err: err}}, nil
}
func (s catalogueHistorySource) FetchEvidence(ctx context.Context) (offenergy.Catalogue, offenergy.Catalogue, error) {
	historyRequest(ctx, "gav")
	historyRequest(ctx, "sgav")
	return offenergy.Catalogue{}, offenergy.Catalogue{}, nil
}
func TestPollCatalogueHistoryTracksConsumedAttempts(t *testing.T) {
	for _, partial := range []bool{false, true} {
		t.Run(map[bool]string{false: "independent", true: "partial"}[partial], func(t *testing.T) {
			ctx := context.Background()
			cfg := pipelineConfig(t)
			db := openTestDB(t, cfg)
			now := time.Now().UTC()
			p := miyinvertorPoller{historyDB: db, clock: clock.NewFakeClock(now), health: &fakeOperatorHealth{byOp: map[model.OperatorID]model.SourceHealth{}}, emergency: &emergencyEvidenceRecorder{db: db}}
			selection := source.OperatorSelection{Source: catalogueHistorySource{partial: partial, now: now}, Capability: source.Capability{Region: offenergy.Region, Kind: source.CapabilitySchedules}, Role: source.OperatorRolePrimary}
			_, _, pollErr := p.pollSelection(ctx, source.Region{ID: offenergy.Region}, selection, "")
			if !errors.Is(pollErr, errCatalogueScheduleUnavailable) {
				t.Fatalf("unexpected poll error: %v", pollErr)
			}
			var group, parse, commit string
			var changed sql.NullBool
			var sealed, expected, links, others int
			err := db.QueryRowContext(ctx, `SELECT r.fetch_group_id,r.parse_outcome,r.commit_outcome,r.changed,a.sealed,a.expected_results,(SELECT count(*) FROM source_result_attempts l JOIN source_attempts x ON x.attempt_id=l.attempt_id WHERE l.result_id=r.result_id AND x.endpoint_id IN ('gav','sgav')),(SELECT count(*) FROM source_result_attempts l JOIN source_attempts x ON x.attempt_id=l.attempt_id WHERE l.result_id=r.result_id AND x.endpoint_id NOT IN ('gav','sgav')) FROM source_results r JOIN source_attempts a ON a.attempt_id=r.coordinator_id WHERE r.parse_outcome='catalogue_only'`).Scan(&group, &parse, &commit, &changed, &sealed, &expected, &links, &others)
			if err != nil {
				t.Fatalf("catalogue result: %v", err)
			}
			wantExpected := 1
			if partial {
				wantExpected = 2
			}
			if commit != "confirmed" || changed.Valid || sealed != 1 || expected != wantExpected || links != 2 || others != 0 {
				t.Fatalf("outcome=%s/%s changed=%v sealed=%d expected=%d links=%d others=%d", parse, commit, changed, sealed, expected, links, others)
			}
			var scheduleGroup string
			if err := db.QueryRowContext(ctx, `SELECT fetch_group_id FROM source_results WHERE parse_outcome='failed'`).Scan(&scheduleGroup); err != nil {
				t.Fatal(err)
			}
			if (group == scheduleGroup) != partial {
				t.Fatalf("catalogue group matches schedule: %v, partial=%v", group == scheduleGroup, partial)
			}
			outcome, err := store.SourceHistoryGroupOutcome(ctx, db, scheduleGroup)
			if err != nil || outcome != "failed" {
				t.Fatalf("schedule group outcome=%q err=%v", outcome, err)
			}
			if !partial {
				outcome, err = store.SourceHistoryGroupOutcome(ctx, db, group)
				if err != nil || outcome != "accepted" {
					t.Fatalf("catalogue group outcome=%q err=%v", outcome, err)
				}
			}
		})
	}
}

func TestPollPartialCatalogueHistoryCommitFailureRemainsUnknown(t *testing.T) {
	ctx := context.Background()
	cfg := pipelineConfig(t)
	db := openTestDB(t, cfg)
	now := time.Now().UTC()
	p := miyinvertorPoller{historyDB: db, clock: clock.NewFakeClock(now), health: &fakeOperatorHealth{byOp: map[model.OperatorID]model.SourceHealth{}}, emergency: &emergencyEvidenceRecorder{db: db}}
	selection := source.OperatorSelection{Source: catalogueHistorySource{partial: true, invalid: true, now: now}, Capability: source.Capability{Region: offenergy.Region, Kind: source.CapabilitySchedules}, Role: source.OperatorRolePrimary}
	_, _, pollErr := p.pollSelection(ctx, source.Region{ID: offenergy.Region}, selection, "")
	if !errors.Is(pollErr, errCatalogueScheduleUnavailable) {
		t.Fatalf("schedule failure not preserved: %v", pollErr)
	}
	var group, commit string
	var changed sql.NullBool
	if err := db.QueryRowContext(ctx, `SELECT fetch_group_id,commit_outcome,changed FROM source_results WHERE parse_outcome='catalogue_only'`).Scan(&group, &commit, &changed); err != nil {
		t.Fatal(err)
	}
	if commit != "unknown" || changed.Valid {
		t.Fatalf("catalogue commit=%q changed=%v", commit, changed)
	}
	outcome, err := store.SourceHistoryGroupOutcome(ctx, db, group)
	if err != nil || outcome != "unknown" {
		t.Fatalf("group outcome=%q err=%v", outcome, err)
	}
}
