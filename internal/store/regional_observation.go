package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"fmt"
	"time"
)

// RegionalObservation summarizes committed ingestion health for every enabled
// operator scope in one consistent policy snapshot. A zero MinimumSuccess
// means at least one enabled operator lacks qualifying evidence, or no
// operators are enabled. PolicyFingerprint is a stable SHA-256 hex digest of
// the sorted enabled-operator policy and selection snapshot; it is always a
// valid 64-character lowercase digest, including for an empty scope set.
type RegionalObservation struct {
	EnabledOperators  int
	MinimumSuccess    time.Time
	PolicyFingerprint string
}

type regionalObservationRoute struct {
	rank             int64
	source, endpoint string
}

type regionalObservationOperator struct {
	region, operator          string
	revision, generation      int64
	activationPresent         bool
	selectedSource            string
	selectedEndpoint          string
	selectedEpoch             int64
	activationGeneration      int64
	routes                    []regionalObservationRoute
	qualified                 bool
	observedAt                time.Time
}

// ReadRegionalObservation reads one database snapshot without modifying it.
// Every operator policy within an enabled region that has at least one live
// ordered route is expected, even when its current authority or committed
// evidence is missing. A success qualifies only when the exact current
// selected source, endpoint, generation and epoch observation has healthy,
// enabled, non-stale, compatible, zero-failure source health and its observed
// time is strictly after boundary and no later than sampledAt. Disabled
// regions and operators without a live ordered route (offline-only providers)
// are excluded. The read is capped at two seconds, or the caller's earlier
// deadline. The caller must pass the application-owned database handle.
func ReadRegionalObservation(ctx context.Context, db *sql.DB, boundary, sampledAt time.Time) (RegionalObservation, error) {
	if boundary.IsZero() || sampledAt.IsZero() || sampledAt.Before(boundary) {
		return RegionalObservation{}, fmt.Errorf("invalid regional observation interval")
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	rows, err := db.QueryContext(ctx, `SELECT p.region_id, p.operator_id, v.revision, p.generation,
 ro.rank, ro.source_id, ro.endpoint_id,
 CASE WHEN a.region_id IS NULL THEN 0 ELSE 1 END,
 COALESCE(a.source_id,''), COALESCE(a.endpoint_id,''),
 COALESCE(a.epoch,0), COALESCE(a.generation,0),
 o.observed_at
FROM operator_policy p
JOIN regions r ON r.id = p.region_id AND r.enabled = 1
LEFT JOIN regional_policy_revision v ON v.region_id = p.region_id
JOIN operator_route_order ro ON (ro.region_id,ro.operator_id) = (p.region_id,p.operator_id)
LEFT JOIN operator_activation a ON (a.region_id,a.operator_id) = (p.region_id,p.operator_id)
LEFT JOIN current_operator_observation c ON (c.region_id,c.operator_id) = (p.region_id,p.operator_id)
LEFT JOIN source_health h ON (h.region_id,h.operator_id,h.source_id) = (c.region_id,c.operator_id,c.source_id)
 AND h.enabled = 1 AND h.stale = 0 AND h.incompatible = 0 AND h.consecutive_failures = 0
 AND h.last_success_at IS NOT NULL
LEFT JOIN operator_observations o ON h.source_id IS NOT NULL
 AND (o.id,o.region_id,o.operator_id,o.source_id,o.endpoint_id,o.generation,o.epoch) =
     (c.observation_id,c.region_id,c.operator_id,c.source_id,c.endpoint_id,c.generation,c.epoch)
ORDER BY p.region_id, p.operator_id, ro.rank, ro.source_id, ro.endpoint_id`)
	if err != nil {
		return RegionalObservation{}, fmt.Errorf("read regional observation: %w", err)
	}
	defer rows.Close()
	fingerprint := sha256.New()
	writeField := func(parts ...string) {
		for _, part := range parts {
			fmt.Fprintf(fingerprint, "%d:%s", len(part), part)
		}
	}
	writeField("regional-observation-v1")
	var result RegionalObservation
	var current *regionalObservationOperator
	complete := true
	finish := func(op *regionalObservationOperator) {
		if op == nil {
			return
		}
		result.EnabledOperators++
		writeField("operator", op.region, op.operator, fmt.Sprint(op.revision), fmt.Sprint(op.generation), fmt.Sprint(op.activationPresent))
		if op.activationPresent {
			writeField("activation", op.selectedSource, op.selectedEndpoint, fmt.Sprint(op.selectedEpoch), fmt.Sprint(op.activationGeneration))
		}
		for _, route := range op.routes {
			writeField("route", fmt.Sprint(route.rank), route.source, route.endpoint)
		}
		if !op.qualified {
			complete = false
			return
		}
		if result.MinimumSuccess.IsZero() || op.observedAt.Before(result.MinimumSuccess) {
			result.MinimumSuccess = op.observedAt
		}
	}
	for rows.Next() {
		var region, operator string
		var revision sql.NullInt64
		var generation, rank, epoch, activationGeneration int64
		var routeSource, routeEndpoint string
		var activation int
		var selectedSource, selectedEndpoint string
		var observedRaw sql.NullString
		if err := rows.Scan(&region, &operator, &revision, &generation, &rank, &routeSource, &routeEndpoint,
			&activation, &selectedSource, &selectedEndpoint, &epoch, &activationGeneration, &observedRaw); err != nil {
			return RegionalObservation{}, fmt.Errorf("scan regional observation: %w", err)
		}
		if current == nil || current.region != region || current.operator != operator {
			finish(current)
			current = &regionalObservationOperator{
				region:               region,
				operator:             operator,
				revision:             revision.Int64,
				generation:           generation,
				activationPresent:    activation != 0,
				selectedSource:       selectedSource,
				selectedEndpoint:     selectedEndpoint,
				selectedEpoch:        epoch,
				activationGeneration: activationGeneration,
			}
		}
		current.routes = append(current.routes, regionalObservationRoute{rank: rank, source: routeSource, endpoint: routeEndpoint})
		if observedRaw.Valid {
			at, err := time.Parse(time.RFC3339Nano, observedRaw.String)
			if err == nil {
				at = at.UTC()
				if at.After(boundary) && !at.After(sampledAt) {
					if !current.qualified || at.Before(current.observedAt) {
						current.observedAt = at
					}
					current.qualified = true
				}
			}
		}
	}
	if err := rows.Err(); err != nil {
		return RegionalObservation{}, fmt.Errorf("read regional observation rows: %w", err)
	}
	finish(current)
	if !complete {
		result.MinimumSuccess = time.Time{}
	}
	result.PolicyFingerprint = fmt.Sprintf("%x", fingerprint.Sum(nil))
	return result, nil
}
