package app

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/clock"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source/offenergy"
	"energy-mk/internal/store"
)

// mykolaivEmergencyOperator pins the official evidence scope. Evidence is
// recorded by the poller under official/mykolaiv/mykolaivoblenergo, never
// under the composite policy value.
const mykolaivEmergencyOperator model.OperatorID = offenergy.Operator

// emergencyEvidenceSource reads the effective Mykolaiv episode from the
// emergency store and expires a clear by catalogue fetch recency. A missing or
// stale clear is unknown, never clear, so an interrupted poll can neither
// fabricate a warning nor release a known emergency.
type emergencyEvidenceSource struct {
	reader       store.EmergencyEpisodeReader
	clock        clock.Clock
	fetchRecency time.Duration
}

func newEmergencyEvidenceSource(reader store.EmergencyEpisodeReader, c clock.Clock, fetchRecency time.Duration) *emergencyEvidenceSource {
	return &emergencyEvidenceSource{reader: reader, clock: c, fetchRecency: fetchRecency}
}

// EmergencyEvidence implements alert.EmergencySource for the evaluator.
func (s *emergencyEvidenceSource) EmergencyEvidence(ctx context.Context, profile alert.Profile) (alert.EmergencyEvidence, error) {
	return s.forScope(ctx, profile.Region)
}

// forScope returns the effective evidence for one region. Only Mykolaiv has an
// official GAV/SGAV feed; every other region reports unknown, and callers must
// not treat that as a blocking emergency for their own source-local rules.
func (s *emergencyEvidenceSource) forScope(ctx context.Context, region model.RegionID) (alert.EmergencyEvidence, error) {
	return s.forScopeReader(ctx, s.reader, region)
}

// forScopeReader reads the effective evidence through the caller's own query
// surface. The final digest pre-send check runs inside the outbox transaction
// and must pass that transaction: the pool has a single connection, so reading
// the same episode through the pool there would wait on itself.
func (s *emergencyEvidenceSource) forScopeReader(ctx context.Context, reader store.EmergencyEpisodeReader, region model.RegionID) (alert.EmergencyEvidence, error) {
	unknown := alert.EmergencyEvidence{State: alert.EmergencyUnknown}
	if region != alert.MykolaivRegion {
		return unknown, nil
	}
	episode, found, err := store.LoadEmergencyEpisode(ctx, reader,
		offenergy.SourceID, model.RegionID(alert.MykolaivRegion), mykolaivEmergencyOperator)
	if err != nil {
		return alert.EmergencyEvidence{}, fmt.Errorf("app: load emergency evidence: %w", err)
	}
	if !found || episode.UpdatedAt.IsZero() {
		return unknown, nil
	}

	switch episode.State {
	case store.EmergencyActive:
		if episode.EpisodeID == "" {
			return unknown, nil
		}
		// A confirmed active emergency is retained until a verified clear;
		// an expired observation cannot downgrade it to unknown.
		return alert.EmergencyEvidence{State: alert.EmergencyActive, EpisodeID: episode.EpisodeID}, nil
	case store.EmergencyClear:
		current, err := s.clearCatalogueCurrent(ctx, reader, region, episode.EvidenceDigest)
		if err != nil {
			return alert.EmergencyEvidence{}, err
		}
		if !current {
			return unknown, nil
		}
		return alert.EmergencyEvidence{State: alert.EmergencyClear}, nil
	default:
		return unknown, nil
	}
}

// clearCatalogueCurrent reports whether both catalogues in the clear evidence
// were fetched within the fetch-recency bound. Recency comes from the durable
// last observation of each exact digest; a missing, never-observed, zero,
// future, or older instant is not current and never clears. Lookups are tied
// to the episode's own evidence digest, so an older recurring combination
// cannot borrow a newer one.
func (s *emergencyEvidenceSource) clearCatalogueCurrent(ctx context.Context, reader store.EmergencyEpisodeReader, region model.RegionID, evidenceDigest string) (bool, error) {
	if s.fetchRecency <= 0 {
		return false, nil
	}
	query := `
SELECT gav_digest, sgav_digest FROM emergency_evidence
WHERE source_id=? AND region_id=? AND operator_id=? AND state='clear'`
	args := []any{string(offenergy.SourceID), string(region), string(mykolaivEmergencyOperator)}
	if evidenceDigest != "" {
		query += ` AND evidence_digest=?`
		args = append(args, evidenceDigest)
	}
	query += ` ORDER BY seq DESC LIMIT 1`
	var gavDigest, sgavDigest string
	err := reader.QueryRowContext(ctx, query, args...).Scan(&gavDigest, &sgavDigest)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("app: load clear emergency evidence: %w", err)
	}
	now := s.clock.Now().UTC()
	for _, catalogue := range []struct{ kind, digest string }{
		{kind: offenergy.CatalogueGAV.Label(), digest: gavDigest},
		{kind: offenergy.CatalogueSGAV.Label(), digest: sgavDigest},
	} {
		observed, found, err := s.catalogueLastObserved(ctx, reader, region, catalogue.kind, catalogue.digest)
		if err != nil {
			return false, err
		}
		if !found || observed.IsZero() || observed.After(now) || now.Sub(observed) > s.fetchRecency {
			return false, nil
		}
	}
	return true, nil
}

func (s *emergencyEvidenceSource) catalogueLastObserved(ctx context.Context, reader store.EmergencyEpisodeReader, region model.RegionID, kind, digest string) (time.Time, bool, error) {
	var observed sql.NullString
	err := reader.QueryRowContext(ctx, `
SELECT MAX(last_observed_at) FROM snapshot_observations
WHERE source_id=? AND region_id=? AND operator_id=? AND queue_key=? AND digest=?`,
		string(offenergy.SourceID), string(region), string(mykolaivEmergencyOperator), kind, digest).Scan(&observed)
	if err != nil {
		return time.Time{}, false, fmt.Errorf("app: load catalogue last observation: %w", err)
	}
	if !observed.Valid {
		return time.Time{}, false, nil
	}
	return parseTime(observed.String), true, nil
}
