package app

import (
	"context"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/source"
	"energy-mk/internal/source/offenergy"
	"energy-mk/internal/source/ranok"
)

// advancingEvidenceSource stamps the catalogues with an instant strictly later
// than the one the caller captured before the fetch, mirroring the real client
// which sets FetchedAt during the request.
type advancingEvidenceSource struct {
	*reliabilitySource
	clock     *clock.FakeClock
	advance   time.Duration
	fetchedAt time.Time
}

func (s *advancingEvidenceSource) FetchEvidence(context.Context) (offenergy.Catalogue, offenergy.Catalogue, error) {
	s.clock.Advance(s.advance)
	at := s.clock.Now().UTC()
	s.fetchedAt = at
	gav := offenergy.Catalogue{
		Kind:      offenergy.CatalogueGAV,
		Valid:     true,
		Rows:      []offenergy.QueueRow{{ID: 1, Name: "queue-1", Enabled: true}},
		Digest:    "gav-active",
		FetchedAt: at,
	}
	sgav := offenergy.Catalogue{
		Kind:      offenergy.CatalogueSGAV,
		Valid:     true,
		Rows:      []offenergy.QueueRow{{ID: 1, Name: "queue-1", Enabled: false}},
		Digest:    "sgav-clear",
		FetchedAt: at,
	}
	return gav, sgav, nil
}

// TestIndependentCatalogueEvidenceUsesPostFetchInstant reproduces the real
// clock ordering: pollOperator captures its instant before FetchEvidence, so
// the catalogues' FetchedAt is later than that instant. The independent path
// must still record the active emergency and both catalogue observations
// instead of rejecting the fresh catalogues as future-dated.
func TestIndependentCatalogueEvidenceUsesPostFetchInstant(t *testing.T) {
	ctx := context.Background()
	cfg := pipelineConfig(t)
	db := openTestDB(t, cfg)
	clk := clock.NewFakeClock(time.Date(2026, 12, 3, 9, 0, 0, 0, time.UTC))
	// captured is the instant pollOperator takes before the fetch runs.
	captured := clk.Now().UTC()
	evidence := &advancingEvidenceSource{
		reliabilitySource: &reliabilitySource{id: offenergy.SourceID},
		clock:             clk,
		advance:           2 * time.Second,
	}
	poller := &miyinvertorPoller{
		clock:      clk,
		catalogues: &catalogueObservationRowStore{db: db},
		emergency:  &emergencyEvidenceRecorder{db: db},
		thresholds: ranok.Thresholds{FetchRecency: 15 * time.Minute, MaxPublicationAge: 24 * time.Hour},
		source:     offenergy.SourceID,
	}
	selection := source.OperatorSelection{Source: evidence, Role: source.OperatorRolePrimary}
	cause := &offenergy.PartialBundleError{}

	if err := poller.joinIndependentCatalogueEvidence(ctx, selection, evidenceTestRegion(), offenergy.Operator, captured, cause); err != cause {
		t.Fatalf("join independent evidence error = %v, want original cause %v", err, cause)
	}
	if !evidence.fetchedAt.After(captured) {
		t.Fatalf("catalogue fetch instant %s is not after the captured instant %s", evidence.fetchedAt, captured)
	}

	var state string
	if err := db.QueryRowContext(ctx, `
SELECT state FROM emergency_episodes
WHERE source_id=? AND region_id=? AND operator_id=?`,
		string(offenergy.SourceID), string(offenergy.Region), string(offenergy.Operator)).Scan(&state); err != nil {
		t.Fatalf("read durable episode: %v", err)
	}
	if state != "active" {
		t.Fatalf("durable episode state = %q, want active", state)
	}

	var count int
	if err := db.QueryRowContext(ctx, `
SELECT COUNT(*) FROM snapshot_observations
WHERE source_id=? AND region_id=? AND operator_id=? AND queue_key IN (?,?)`,
		string(offenergy.SourceID), string(offenergy.Region), string(offenergy.Operator),
		offenergy.CatalogueGAV.Label(), offenergy.CatalogueSGAV.Label()).Scan(&count); err != nil {
		t.Fatalf("count catalogue observations: %v", err)
	}
	if count != 2 {
		t.Fatalf("catalogue observation rows = %d, want both GAV and SGAV", count)
	}
}
