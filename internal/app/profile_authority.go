package app

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"energy-mk/internal/schedule/model"
	"energy-mk/internal/store"
)

// errProfileAuthorityUnavailable is returned when a profile has no currently
// confirmed, sealed and generation-matched operator observation. Callers must
// fail closed; there is no regional or global fallback.
var errProfileAuthorityUnavailable = errors.New("profile authority unavailable")

type profileAuthority struct {
	Region     model.RegionID
	Operator   model.OperatorID
	Source     model.SourceID
	Epoch      int64
	Generation int64
}

// readProfileAuthority resolves the exact current authority of one profile
// through the caller's reader, so the value belongs to the same transaction as
// the decision it authorizes. current_operator_observation already excludes
// disabled, stale, unsealed and generation-mismatched activations.
func readProfileAuthority(ctx context.Context, reader appSQLReader, profileID string) (profileAuthority, error) {
	var region, operator, selected string
	var epoch, generation int64
	err := reader.QueryRowContext(ctx, `
SELECT p.region_id, p.operator_id, o.source_id, o.epoch, o.generation
FROM profiles p JOIN current_operator_observation o
 ON (o.region_id,o.operator_id)=(p.region_id,p.operator_id)
WHERE p.id=? AND p.active=1`, profileID).Scan(&region, &operator, &selected, &epoch, &generation)
	if errors.Is(err, sql.ErrNoRows) {
		allowed, grantGeneration := svitloReadGateFromContext(ctx)
		if !allowed || grantGeneration <= 0 {
			return profileAuthority{}, errProfileAuthorityUnavailable
		}
		err = reader.QueryRowContext(ctx, `
SELECT p.region_id, p.operator_id, s.source_id, a.epoch, a.operator_generation
FROM profiles p JOIN current_schedule_selection s
 ON (s.region_id,s.operator_id)=(p.region_id,p.operator_id) AND s.selection_kind='reserved_fallback'
JOIN svitlo_activation a ON a.region_id=s.region_id AND a.operator_id=s.operator_id
 AND a.observation_id=s.observation_id AND a.endpoint_id=s.endpoint_id AND a.grant_generation=s.grant_generation
WHERE p.id=? AND p.active=1 AND s.grant_generation=?
ORDER BY s.journal_seq DESC LIMIT 1`, profileID, grantGeneration).Scan(&region, &operator, &selected, &epoch, &generation)
		if errors.Is(err, sql.ErrNoRows) {
			return profileAuthority{}, errProfileAuthorityUnavailable
		}
	}
	if err != nil {
		return profileAuthority{}, fmt.Errorf("app: read profile operator authority: %w", store.Translate(err))
	}
	return profileAuthority{Region: model.RegionID(region), Operator: model.OperatorID(operator),
		Source: model.SourceID(selected), Epoch: epoch, Generation: generation}, nil
}

// profileAuthorityEpoch returns the exact epoch only when the intent's source
// is the currently confirmed source of its profile. Source-neutral work has no
// operator epoch and stays at zero.
func profileAuthorityEpoch(ctx context.Context, reader appSQLReader, profileID, sourceID string) (int64, error) {
	if sourceID == "" {
		return 0, nil
	}
	authority, err := readProfileAuthority(ctx, reader, profileID)
	if err != nil {
		return 0, err
	}
	if authority.Source != model.SourceID(sourceID) {
		return 0, fmt.Errorf("app: profile %s source %s is not the current authority", profileID, sourceID)
	}
	return authority.Epoch, nil
}

// currentRegionSource is the console's truthful current-source projection. It
// omits a region unless every configured operator confirms the same source;
// missing, disabled, stale or mixed authority is never displayed as active.
func currentRegionSource(ctx context.Context, reader appSQLReader, region model.RegionID) (model.SourceID, error) {
	rows, err := reader.QueryContext(ctx, `
SELECT p.operator_id FROM operator_policy p JOIN regions r ON r.id=p.region_id
WHERE p.region_id=? AND r.enabled=1 ORDER BY p.operator_id`, string(region))
	if err != nil {
		return "", fmt.Errorf("app: list region operators: %w", store.Translate(err))
	}
	var operators []string
	for rows.Next() {
		var operator string
		if err := rows.Scan(&operator); err != nil {
			rows.Close()
			return "", fmt.Errorf("app: scan region operator: %w", err)
		}
		operators = append(operators, operator)
	}
	err = errors.Join(rows.Err(), rows.Close())
	if err != nil {
		return "", fmt.Errorf("app: list region operators: %w", store.Translate(err))
	}
	var selected model.SourceID
	for _, operator := range operators {
		var sourceID string
		err := reader.QueryRowContext(ctx, `
SELECT source_id FROM current_operator_observation WHERE region_id=? AND operator_id=?`, string(region), operator).Scan(&sourceID)
		if errors.Is(err, sql.ErrNoRows) {
			return "", nil
		}
		if err != nil {
			return "", fmt.Errorf("app: read region operator authority: %w", store.Translate(err))
		}
		if selected == "" {
			selected = model.SourceID(sourceID)
		} else if selected != model.SourceID(sourceID) {
			return "", nil
		}
	}
	return selected, nil
}
