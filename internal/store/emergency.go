package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"energy-mk/internal/schedule/model"
)

// EmergencyState is the effective regional emergency evidence state.
type EmergencyState string

const (
	EmergencyActive  EmergencyState = "active"
	EmergencyClear   EmergencyState = "clear"
	EmergencyUnknown EmergencyState = "unknown"
)

// Valid reports whether s is one of the canonical states.
func (s EmergencyState) Valid() bool {
	return s == EmergencyActive || s == EmergencyClear || s == EmergencyUnknown
}

// EmergencyCatalogue is one validated GAV or SGAV catalogue observation.
// Digest is the source adapter's canonical digest over (catalogue type, name,
// exact enabled value); numeric ids are never part of it.
type EmergencyCatalogue struct {
	State  EmergencyState
	Digest string
}

// EmergencyEvidence is one validated regional catalogue observation. Region is
// the coarse region id such as mykolaiv and Operator the catalog operator id.
type EmergencyEvidence struct {
	Source     model.SourceID
	Region     model.RegionID
	Operator   model.OperatorID
	GAV        EmergencyCatalogue
	SGAV       EmergencyCatalogue
	ObservedAt time.Time
}

// EmergencyEpisode is the effective episode state after recording one
// observation. EpisodeID is stable for the whole active episode and changes
// only after a verified clear followed by a new active observation.
type EmergencyEpisode struct {
	State          EmergencyState
	EpisodeID      string
	EvidenceDigest string
	ActiveSince    time.Time
	ClearedAt      time.Time
	NewEpisode     bool
	Version        int64
	FirstObserved  time.Time
	// UpdatedAt is when the episode row was last advanced by an observation.
	// Readers use it to expire evidence that has not been refreshed.
	UpdatedAt time.Time
}

// EmergencyEpisodeReader is the minimal query surface shared by *sql.DB and
// *sql.Tx.
type EmergencyEpisodeReader interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// LoadEmergencyEpisode reads the effective episode for one evidence scope. A
// missing row reports found=false; callers must treat that as unknown and fail
// closed rather than as clear.
func LoadEmergencyEpisode(ctx context.Context, q EmergencyEpisodeReader, source model.SourceID, region model.RegionID, operator model.OperatorID) (EmergencyEpisode, bool, error) {
	var (
		episode                           EmergencyEpisode
		state, episodeID, digest, updated string
		activeSince, clearedAt            sql.NullString
		version                           int64
	)
	err := q.QueryRowContext(ctx, `
SELECT state, episode_id, evidence_digest, active_since, cleared_at, version, updated_at
FROM emergency_episodes WHERE source_id=? AND region_id=? AND operator_id=?`,
		string(source), string(region), string(operator)).
		Scan(&state, &episodeID, &digest, &activeSince, &clearedAt, &version, &updated)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return EmergencyEpisode{}, false, nil
	case err != nil:
		return EmergencyEpisode{}, false, fmt.Errorf("read emergency episode: %w", Translate(err))
	}
	episode = EmergencyEpisode{
		State:          EmergencyState(state),
		EpisodeID:      episodeID,
		EvidenceDigest: digest,
		ActiveSince:    parseEmergencyTime(activeSince),
		ClearedAt:      parseEmergencyTime(clearedAt),
		Version:        version,
		UpdatedAt:      parseEmergencyTime(sql.NullString{String: updated, Valid: updated != ""}),
	}
	return episode, true, nil
}

// deriveEmergencyState applies the fail-closed rule: one active catalogue wins,
// clear requires both catalogues clear, and anything else is unknown.
func deriveEmergencyState(gav, sgav EmergencyCatalogue) EmergencyState {
	if gav.State == EmergencyActive || sgav.State == EmergencyActive {
		return EmergencyActive
	}
	if gav.State == EmergencyClear && sgav.State == EmergencyClear {
		return EmergencyClear
	}
	return EmergencyUnknown
}

// evidenceDigest is the canonical identity of one catalogue observation.
func (e EmergencyEvidence) evidenceDigest() string {
	h := sha256.New()
	for _, part := range []string{
		string(e.Source), string(e.Region), string(e.Operator),
		string(e.GAV.State), e.GAV.Digest,
		string(e.SGAV.State), e.SGAV.Digest,
	} {
		h.Write([]byte(part))
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))
}

// episodeID derives a deterministic episode identity. Including the episode
// start makes a repeated identical active observation after a verified clear a
// new episode, so its warning can never reuse the finished episode's key.
func episodeID(evidenceDigest string, activeSince time.Time) string {
	sum := sha256.Sum256([]byte(evidenceDigest + "\x00" + activeSince.UTC().Format(time.RFC3339Nano)))
	return hex.EncodeToString(sum[:])
}

func (e EmergencyEvidence) validate() error {
	if e.Source == "" || e.Region == "" || e.Operator == "" {
		return fmt.Errorf("emergency evidence: source, region and operator required")
	}
	if e.ObservedAt.IsZero() {
		return fmt.Errorf("emergency evidence: observation time required")
	}
	for _, catalogue := range []EmergencyCatalogue{e.GAV, e.SGAV} {
		if !catalogue.State.Valid() {
			return fmt.Errorf("emergency evidence: invalid catalogue state %q", catalogue.State)
		}
		if catalogue.Digest == "" {
			return fmt.Errorf("emergency evidence: catalogue digest required")
		}
	}
	return nil
}

// CatalogueObservation identifies a successful fetch of one catalogue digest.
type CatalogueObservation struct {
	Source     model.SourceID
	Role       string
	Region     model.RegionID
	Operator   model.OperatorID
	Kind       string
	Digest     string
	ObservedAt time.Time
}

// RecordCatalogueEvidence atomically refreshes catalogue observations and their
// emergency transition, including the caller's context lease fence at commit.
func RecordCatalogueEvidence(ctx context.Context, db *sql.DB, observations []CatalogueObservation, evidence EmergencyEvidence) (EmergencyEpisode, error) {
	var result EmergencyEpisode
	err := WithTx(ctx, db, func(tx *sql.Tx) error {
		var err error
		result, err = RecordCatalogueEvidenceTx(ctx, tx, observations, evidence)
		return err
	})
	if err != nil {
		return EmergencyEpisode{}, err
	}
	return result, nil
}

// RecordCatalogueEvidenceTx records observations and their emergency transition
// in the caller's transaction. The caller owns commit, rollback, and fencing.
func RecordCatalogueEvidenceTx(ctx context.Context, tx *sql.Tx, observations []CatalogueObservation, evidence EmergencyEvidence) (EmergencyEpisode, error) {
	if err := evidence.validate(); err != nil {
		return EmergencyEpisode{}, err
	}
	if err := RecordCatalogueObservationsTx(ctx, tx, observations); err != nil {
		return EmergencyEpisode{}, err
	}
	return recordEmergencyEvidenceTx(ctx, tx, evidence)
}

// RecordCatalogueObservationsTx records catalogue identities and recency without
// changing emergency evidence. The caller owns commit and rollback.
func RecordCatalogueObservationsTx(ctx context.Context, tx *sql.Tx, observations []CatalogueObservation) error {
	for _, observation := range observations {
		if observation.Source == "" || observation.Role == "" || observation.Region == "" || observation.Operator == "" || observation.Kind == "" || observation.Digest == "" || observation.ObservedAt.IsZero() {
			return fmt.Errorf("catalogue observation: identity and observation time required")
		}
	}
	for _, observation := range observations {
		at := formatEmergencyTime(observation.ObservedAt)
		if _, err := tx.ExecContext(ctx, `
INSERT INTO snapshot_observations(source_id,region_id,operator_id,queue_key,date_label,digest,first_observed_at,last_observed_at)
VALUES (?,?,?,?,?,?,?,?)
ON CONFLICT(source_id,region_id,operator_id,queue_key,date_label,digest) DO UPDATE SET
last_observed_at = CASE WHEN snapshot_observations.last_observed_at IS NULL
OR julianday(excluded.last_observed_at) > julianday(snapshot_observations.last_observed_at)
THEN excluded.last_observed_at ELSE snapshot_observations.last_observed_at END`,
			string(observation.Source), string(observation.Region), string(observation.Operator),
			observation.Kind, observation.Role, observation.Digest, at, at); err != nil {
			return fmt.Errorf("record catalogue observation: %w", Translate(err))
		}
	}
	return nil
}

// RecordEmergencyEvidence appends one evidence version and applies the
// transitions that retain a known active episode until both catalogues are
// fresh, valid, and exactly clear. The caller supplies an already validated
// catalogue state; unknown is the fail-closed input for missing, stale,
// malformed, or unclassified evidence.
func RecordEmergencyEvidence(ctx context.Context, db *sql.DB, evidence EmergencyEvidence) (EmergencyEpisode, error) {
	if err := evidence.validate(); err != nil {
		return EmergencyEpisode{}, err
	}
	var result EmergencyEpisode
	err := WithTx(ctx, db, func(tx *sql.Tx) error {
		var err error
		result, err = recordEmergencyEvidenceTx(ctx, tx, evidence)
		return err
	})
	if err != nil {
		return EmergencyEpisode{}, err
	}
	return result, nil
}

func recordEmergencyEvidenceTx(ctx context.Context, tx *sql.Tx, evidence EmergencyEvidence) (EmergencyEpisode, error) {
	derived := deriveEmergencyState(evidence.GAV, evidence.SGAV)
	digest := evidence.evidenceDigest()
	observedAt := evidence.ObservedAt.UTC()
	recordedAt := time.Now().UTC()

	var result EmergencyEpisode
	err := func() error {
		if _, err := tx.ExecContext(ctx, `
INSERT INTO emergency_evidence(source_id,region_id,operator_id,state,gav_state,sgav_state,gav_digest,sgav_digest,evidence_digest,observed_at,first_observed_at,recorded_at)
VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
ON CONFLICT(source_id,region_id,operator_id,evidence_digest) DO NOTHING`,
			string(evidence.Source), string(evidence.Region), string(evidence.Operator),
			string(derived), string(evidence.GAV.State), string(evidence.SGAV.State),
			evidence.GAV.Digest, evidence.SGAV.Digest, digest,
			formatEmergencyTime(observedAt), formatEmergencyTime(observedAt), formatEmergencyTime(recordedAt)); err != nil {
			return fmt.Errorf("record emergency evidence: %w", Translate(err))
		}
		var firstObserved string
		if err := tx.QueryRowContext(ctx, `
SELECT first_observed_at FROM emergency_evidence
WHERE source_id=? AND region_id=? AND operator_id=? AND evidence_digest=?`,
			string(evidence.Source), string(evidence.Region), string(evidence.Operator), digest).Scan(&firstObserved); err != nil {
			return fmt.Errorf("read emergency evidence: %w", Translate(err))
		}

		prior := EmergencyEpisode{State: EmergencyUnknown}
		var priorState, priorEpisode, priorDigest string
		var activeSince, clearedAt sql.NullString
		var version int64
		err := tx.QueryRowContext(ctx, `
SELECT state, episode_id, evidence_digest, active_since, cleared_at, version
FROM emergency_episodes WHERE source_id=? AND region_id=? AND operator_id=?`,
			string(evidence.Source), string(evidence.Region), string(evidence.Operator)).
			Scan(&priorState, &priorEpisode, &priorDigest, &activeSince, &clearedAt, &version)
		switch {
		case errors.Is(err, sql.ErrNoRows):
		case err != nil:
			return fmt.Errorf("read emergency episode: %w", Translate(err))
		default:
			prior = EmergencyEpisode{
				State:          EmergencyState(priorState),
				EpisodeID:      priorEpisode,
				EvidenceDigest: priorDigest,
				ActiveSince:    parseEmergencyTime(activeSince),
				ClearedAt:      parseEmergencyTime(clearedAt),
				Version:        version,
			}
		}

		next := EmergencyEpisode{
			State:          prior.State,
			EpisodeID:      prior.EpisodeID,
			EvidenceDigest: prior.EvidenceDigest,
			ActiveSince:    prior.ActiveSince,
			ClearedAt:      prior.ClearedAt,
			Version:        prior.Version + 1,
			FirstObserved:  parseEmergencyTime(sql.NullString{String: firstObserved, Valid: true}),
			UpdatedAt:      recordedAt,
		}
		switch derived {
		case EmergencyActive:
			if prior.State != EmergencyActive {
				next.NewEpisode = true
				next.ActiveSince = observedAt
				next.EpisodeID = episodeID(digest, observedAt)
				next.EvidenceDigest = digest
			}
			next.State = EmergencyActive
			next.ClearedAt = time.Time{}
		case EmergencyClear:
			next.State = EmergencyClear
			next.EpisodeID = ""
			next.EvidenceDigest = digest
			next.ActiveSince = time.Time{}
			next.ClearedAt = observedAt
		default:
			// Unknown fails closed. A known active episode is retained; with no
			// prior active episode the state stays unresolved and no warning is
			// fabricated from the unknown observation.
			if prior.State == EmergencyActive {
				next.State = EmergencyActive
			} else {
				next.State = EmergencyUnknown
				next.EpisodeID = ""
				next.EvidenceDigest = ""
				next.ActiveSince = time.Time{}
			}
		}

		if _, err := tx.ExecContext(ctx, `
INSERT INTO emergency_episodes(source_id,region_id,operator_id,state,episode_id,evidence_digest,active_since,cleared_at,version,updated_at)
VALUES (?,?,?,?,?,?,?,?,?,?)
ON CONFLICT(source_id,region_id,operator_id) DO UPDATE SET
 state=excluded.state, episode_id=excluded.episode_id, evidence_digest=excluded.evidence_digest,
 active_since=excluded.active_since, cleared_at=excluded.cleared_at,
 version=excluded.version, updated_at=excluded.updated_at`,
			string(evidence.Source), string(evidence.Region), string(evidence.Operator),
			string(next.State), next.EpisodeID, next.EvidenceDigest,
			nullEmergencyTime(next.ActiveSince), nullEmergencyTime(next.ClearedAt),
			next.Version, formatEmergencyTime(recordedAt)); err != nil {
			return fmt.Errorf("record emergency episode: %w", Translate(err))
		}
		result = next
		return nil
	}()
	if err != nil {
		return EmergencyEpisode{}, err
	}
	return result, nil
}

func formatEmergencyTime(t time.Time) string {
	return t.UTC().Format(time.RFC3339Nano)
}

func parseEmergencyTime(value sql.NullString) time.Time {
	if !value.Valid || value.String == "" {
		return time.Time{}
	}
	parsed, err := time.Parse(time.RFC3339Nano, value.String)
	if err != nil {
		return time.Time{}
	}
	return parsed.UTC()
}

func nullEmergencyTime(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return formatEmergencyTime(t)
}
