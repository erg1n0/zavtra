package app

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source/ranok"
	"energy-mk/internal/store"
)

// svitloScopeThresholds applies the Svitlo selection ceiling strictly below
// 30 minutes while preserving the configured publication-age bound.
func svitloScopeThresholds(thresholds ranok.Thresholds) ranok.Thresholds {
	thresholds.FetchRecency = svitloCacheMaxAge - time.Nanosecond
	return thresholds
}

// svitloHealthFreshness derives freshness only from exact, current-generation
// Svitlo scope health. Missing, stale, failed, mismatched or expired scope
// health yields no last success and therefore is never usable.
func svitloHealthFreshness(ctx context.Context, reader appSQLReader, region, operator string, now time.Time, thresholds ranok.Thresholds) (ranok.Freshness, int, error) {
	freshness := ranok.Freshness{Now: now, Thresholds: svitloScopeThresholds(thresholds)}
	var lastSuccess sql.NullString
	var incompatible, stale, failures int
	var expiresText string
	err := reader.QueryRowContext(ctx, `
SELECT h.last_success_at,h.incompatible,h.stale,h.consecutive_failures,g.expires_at
FROM svitlo_scope_health h
JOIN svitlo_authorization_head ah ON ah.id=1 AND ah.generation=h.grant_generation
JOIN svitlo_authorization_generations g ON g.generation=ah.generation
JOIN regional_policy_revision rv ON rv.region_id=h.region_id AND rv.revision=h.policy_revision
JOIN operator_policy op ON op.region_id=h.region_id AND op.operator_id=h.operator_id AND op.generation=h.operator_generation
JOIN svitlo_route_scopes sc ON sc.generation=h.grant_generation AND sc.region_id=h.region_id
 AND sc.operator_id=h.operator_id AND sc.endpoint_id=h.endpoint_id
WHERE h.region_id=? AND h.operator_id=?
ORDER BY h.updated_at DESC LIMIT 1`, region, operator).
		Scan(&lastSuccess, &incompatible, &stale, &failures, &expiresText)
	if errors.Is(err, sql.ErrNoRows) {
		return freshness, 0, nil
	}
	if err != nil {
		return freshness, 0, fmt.Errorf("app: read svitlo scope health: %w", store.Translate(err))
	}
	expires := parseTime(expiresText)
	if stale != 0 || incompatible != 0 || failures > 0 || expires.IsZero() || !now.Before(expires) {
		return freshness, incompatible, nil
	}
	if lastSuccess.Valid && lastSuccess.String != "" {
		if at := parseTime(lastSuccess.String); !at.IsZero() {
			freshness.LastSuccessAt = at
			freshness.HasLastSuccess = true
		}
	}
	return freshness, incompatible, nil
}

// previewFreshness computes the preview freshness verdict for one source from
// the single-statement health rows. Svitlo uses its scope health, strict fetch
// ceiling, grant expiry and failure/stale flags; other providers are unchanged.
func previewFreshness(health []previewHealthJSON, source string, now time.Time, thresholds ranok.Thresholds) ranok.Freshness {
	if source == "svitlo" {
		freshness := ranok.Freshness{Now: now, Thresholds: svitloScopeThresholds(thresholds)}
		for _, h := range health {
			if h.Source != "svitlo" {
				continue
			}
			expires := parseTime(h.ExpiresAt)
			if h.Stale != 0 || h.Incompatible != 0 || h.Failures > 0 || expires.IsZero() || !now.Before(expires) {
				return freshness
			}
			if h.LastSuccess != nil {
				if at := parseTime(*h.LastSuccess); !at.IsZero() {
					freshness.LastSuccessAt = at
					freshness.HasLastSuccess = true
				}
			}
			return freshness
		}
		return freshness
	}
	for _, h := range health {
		if h.Source != source {
			continue
		}
		verdict := ranokFreshness{incompatible: h.Incompatible}
		if h.LastSuccess != nil {
			verdict.lastSuccess = sql.NullString{String: *h.LastSuccess, Valid: true}
		}
		return freshnessForHealth(now, thresholds, verdict)
	}
	return ranok.Freshness{Now: now, Thresholds: thresholds}
}

var _ = model.StateUnknown
