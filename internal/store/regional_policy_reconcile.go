package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"energy-mk/internal/source"
)

// RegionalPolicySettingKey holds the single completed reconciliation marker.
const RegionalPolicySettingKey = "regional_policy_catalogue_reconciled"

const regionalCatalogueVerifiedAt = "2026-11-17T00:00:00Z"

// ErrRegionalPolicy identifies tampered, drifted or incompatible persisted
// regional policy. Startup must stop before readiness or workers.
var ErrRegionalPolicy = errors.New("regional policy incompatible or drifted")

type reconcileRegion struct {
	ID        string
	Name      string
	Supported bool
	Enabled   bool
	Operators []reconcileOperator
}

type reconcileOperator struct {
	ID        string
	Name      string
	Queues    []reconcileQueue
	Routes    []reconcileRoute
	Bindings  []reconcileBinding
	Schedule  []reconcileRoute
	Emergency []string
}

type reconcileQueue struct{ External, Key string }
type reconcileRoute struct{ Source, Endpoint string }
type reconcileBinding struct{ Source, Endpoint, External, Key string }

type reconcilePlan struct {
	Regions   []reconcileRegion
	Routes    []reconcileRoute
	Bindings  []reconcileBinding
	Digest    string
	ByRegion  map[string]reconcileRegion
	RouteSet  map[reconcileRoute]struct{}
	BindSet   map[reconcileBinding]struct{}
	PolicyOps map[[2]string]reconcileOperator
}

func routeKey(sourceID, endpoint string) reconcileRoute {
	return reconcileRoute{Source: sourceID, Endpoint: endpoint}
}

func buildReconcilePlan(catalogue *source.Catalogue) (*reconcilePlan, error) {
	if catalogue == nil {
		var err error
		catalogue, err = source.EmbeddedCatalogue()
		if err != nil {
			return nil, err
		}
	}
	plan := &reconcilePlan{
		ByRegion:  make(map[string]reconcileRegion),
		RouteSet:  make(map[reconcileRoute]struct{}),
		BindSet:   make(map[reconcileBinding]struct{}),
		PolicyOps: make(map[[2]string]reconcileOperator),
	}
	seenRoutes := make(map[reconcileRoute]struct{})
	for _, region := range catalogue.Regions {
		rr := reconcileRegion{ID: string(region.ID), Name: region.Name, Supported: region.Supported, Enabled: region.Enabled}
		for _, operator := range region.Operators {
			op := reconcileOperator{ID: string(operator.ID), Name: operator.Name}
			bySourceEndpoint := make(map[string]string)
			for _, queue := range operator.Queues {
				op.Queues = append(op.Queues, reconcileQueue{External: queue.External, Key: string(queue.Key)})
			}
			for _, binding := range operator.Bindings {
				sourceID := string(binding.Source)
				if sourceID == string(source.ProviderOfficial) {
					for _, endpoint := range []string{"gpv", "time_series", "active", "gav", "sgav"} {
						route := reconcileRoute{Source: sourceID, Endpoint: endpoint}
						if _, ok := seenRoutes[route]; !ok {
							seenRoutes[route] = struct{}{}
							plan.Routes = append(plan.Routes, route)
						}
						op.Routes = append(op.Routes, route)
					}
					bySourceEndpoint[sourceID] = "gpv"
					for _, queue := range operator.Queues {
						b := reconcileBinding{Source: sourceID, Endpoint: "gpv", External: queue.External, Key: string(queue.Key)}
						op.Bindings = append(op.Bindings, b)
					}
					continue
				}
				route := reconcileRoute{Source: sourceID, Endpoint: binding.Slug}
				if _, ok := seenRoutes[route]; !ok {
					seenRoutes[route] = struct{}{}
					plan.Routes = append(plan.Routes, route)
				}
				op.Routes = append(op.Routes, route)
				bySourceEndpoint[sourceID] = binding.Slug
				for _, queue := range operator.Queues {
					b := reconcileBinding{Source: sourceID, Endpoint: binding.Slug, External: queue.External, Key: string(queue.Key)}
					op.Bindings = append(op.Bindings, b)
				}
			}
			for _, provider := range operator.ScheduleProviders {
				endpoint, ok := bySourceEndpoint[string(provider)]
				if !ok {
					return nil, fmt.Errorf("%w: operator %s/%s schedule provider %s is unbound", ErrRegionalPolicy, region.ID, operator.ID, provider)
				}
				op.Schedule = append(op.Schedule, reconcileRoute{Source: string(provider), Endpoint: endpoint})
			}
			if len(op.Schedule) == 0 {
				return nil, fmt.Errorf("%w: operator %s/%s has no schedule provider", ErrRegionalPolicy, region.ID, operator.ID)
			}
			for _, authority := range operator.EmergencyAuthorities {
				op.Emergency = append(op.Emergency, string(authority))
			}
			rr.Operators = append(rr.Operators, op)
			plan.PolicyOps[[2]string{rr.ID, op.ID}] = op
		}
		plan.Regions = append(plan.Regions, rr)
		plan.ByRegion[rr.ID] = rr
	}
	for _, region := range plan.Regions {
		for _, op := range region.Operators {
			for _, b := range op.Bindings {
				rb := reconcileBinding{Source: b.Source, Endpoint: b.Endpoint, External: b.External, Key: b.Key}
				route := reconcileRoute{Source: b.Source, Endpoint: b.Endpoint}
				if _, ok := plan.RouteSet[route]; !ok {
					plan.RouteSet[route] = struct{}{}
				}
				if _, ok := plan.BindSet[rb]; !ok {
					plan.BindSet[rb] = struct{}{}
					plan.Bindings = append(plan.Bindings, rb)
				}
			}
		}
	}
	plan.Digest = catalogDigest(plan)
	return plan, nil
}

func catalogDigest(plan *reconcilePlan) string {
	h := sha256.New()
	write := func(parts ...string) {
		for _, part := range parts {
			fmt.Fprintf(h, "%d:%s", len(part), part)
		}
	}
	write("catalogue-v1")
	for _, region := range plan.Regions {
		write("region", region.ID, fmt.Sprint(region.Supported), fmt.Sprint(region.Enabled))
		for _, op := range region.Operators {
			write("operator", op.ID)
			for _, q := range op.Queues {
				write("queue", q.External, q.Key)
			}
			for _, route := range op.Routes {
				write("route", route.Source, route.Endpoint)
			}
			for _, schedule := range op.Schedule {
				write("schedule", schedule.Source, schedule.Endpoint)
			}
			for _, authority := range op.Emergency {
				write("emergency", authority)
			}
			for _, b := range op.Bindings {
				write("binding", b.Source, b.Endpoint, b.External, b.Key)
			}
		}
	}
	return fmt.Sprintf("%x", h.Sum(nil))
}

// ReconcileRegionalCatalogue validates the trusted embedded catalogue and
// initializes regional policy defaults exactly once. Later boots verify the
// persisted policy without overwriting administrator decisions.
func ReconcileRegionalCatalogue(ctx context.Context, db *sql.DB, catalogue *source.Catalogue, opts ...Option) (err error) {
	if db == nil {
		return fmt.Errorf("%w: required database", ErrRegionalPolicy)
	}
	plan, err := buildReconcilePlan(catalogue)
	if err != nil {
		return err
	}
	log := newOptions(opts).logger
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin regional policy reconciliation: %w", err)
	}
	defer func() {
		rollbackErr := rollback(tx)
		if err != nil {
			if rollbackErr != nil {
				err = errors.Join(err, rollbackErr)
			}
			emitStorageFault(log, "migrate", "reconcile", "internal")
		}
	}()
	if err := embeddedChainMustCurrent(ctx, tx); err != nil {
		return err
	}
	marker, markerFound, err := readRegionalPolicyMarker(ctx, tx)
	if err != nil {
		return err
	}
	if markerFound {
		if marker != plan.Digest {
			return fmt.Errorf("%w: persisted catalogue digest differs", ErrRegionalPolicy)
		}
		if err := validateReconciledPolicy(ctx, tx, plan); err != nil {
			return err
		}
	} else {
		if err := reconcileFirstAdoption(ctx, tx, plan); err != nil {
			return err
		}
		if err := validateReconciledPolicy(ctx, tx, plan); err != nil {
			return err
		}
	}
	if err := expandLegacyActivations(ctx, tx); err != nil {
		return err
	}
	if err := checkForeignKeys(ctx, tx); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return errors.Join(ErrUncertainCommit, fmt.Errorf("commit regional policy reconciliation: %w", err))
	}
	return nil
}

// expandLegacyActivations runs once after policy validation. A regional legacy
// row takes precedence even when its source is not an applicable route.
func expandLegacyActivations(ctx context.Context, tx *sql.Tx) error {
	const marker = "legacy_operator_activation_expanded_v1"
	var value string
	err := tx.QueryRowContext(ctx, `SELECT value FROM settings WHERE key=?`, marker).Scan(&value)
	if err == nil {
		if value != "complete" {
			return fmt.Errorf("%w: invalid activation expansion marker", ErrRegionalPolicy)
		}
		return nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("read activation expansion marker: %w", err)
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO operator_activation(region_id,operator_id,source_id,endpoint_id,epoch,generation,observation_id)
		SELECT p.region_id,p.operator_id,r.source_id,r.endpoint_id,a.epoch,p.generation,NULL
		FROM operator_policy p
		JOIN source_activation a ON a.region_id=CASE WHEN EXISTS
		 (SELECT 1 FROM source_activation regional WHERE regional.region_id=p.region_id)
		 THEN p.region_id ELSE '' END
		JOIN operator_route_order r ON (r.region_id,r.operator_id,r.source_id)=(p.region_id,p.operator_id,a.source_id)
		WHERE NOT EXISTS (SELECT 1 FROM operator_activation existing
		 WHERE (existing.region_id,existing.operator_id)=(p.region_id,p.operator_id))`)
	if err != nil {
		return fmt.Errorf("expand legacy activations: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO settings(key,value,updated_at) VALUES(?,?,?)`, marker, "complete", time.Now().UTC().Format(time.RFC3339Nano)); err != nil {
		return fmt.Errorf("record activation expansion: %w", err)
	}
	return nil
}

func embeddedChainMustCurrent(ctx context.Context, tx *sql.Tx) error {
	c, err := embeddedChain()
	if err != nil {
		return err
	}
	rows, err := tx.QueryContext(ctx, `SELECT position,version,sha256 FROM schema_migrations ORDER BY position`)
	if err != nil {
		return errors.Join(ErrLedger, err)
	}
	defer rows.Close()
	n := 0
	for rows.Next() {
		var position int
		var name, digest string
		if err := rows.Scan(&position, &name, &digest); err != nil {
			return errors.Join(ErrLedger, err)
		}
		if n >= len(c) || position != n+1 || name != c[n].name || digest != c[n].digest {
			return ErrLedger
		}
		n++
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if n != len(c) {
		return ErrLedger
	}
	return nil
}

func readRegionalPolicyMarker(ctx context.Context, q queryer) (string, bool, error) {
	var value string
	err := q.QueryRowContext(ctx, `SELECT value FROM settings WHERE key=?`, RegionalPolicySettingKey).Scan(&value)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("read regional policy marker: %w", err)
	}
	return value, true, nil
}

func ensurePolicyTablesEmpty(ctx context.Context, tx *sql.Tx) error {
	for _, table := range []string{"regional_policy_revision", "operator_policy", "operator_route_order", "regional_policy_audit", "operator_observations", "operator_observation_publications", "operator_activation"} {
		var count int
		if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM `+table).Scan(&count); err != nil {
			return fmt.Errorf("read %s: %w", table, err)
		}
		if count != 0 {
			return fmt.Errorf("%w: %s is not empty before initial reconciliation", ErrRegionalPolicy, table)
		}
	}
	return nil
}

func validatePersistedCatalogueSubset(ctx context.Context, tx *sql.Tx, plan *reconcilePlan) error {
	rows, err := tx.QueryContext(ctx, `SELECT id,enabled FROM regions`)
	if err != nil {
		return fmt.Errorf("read persisted regions: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var enabled int
		if err := rows.Scan(&id, &enabled); err != nil {
			return err
		}
		region, ok := plan.ByRegion[id]
		if !ok {
			return fmt.Errorf("%w: unknown persisted region", ErrRegionalPolicy)
		}
		if !region.Supported && enabled == 1 {
			return fmt.Errorf("%w: unsupported region is enabled", ErrRegionalPolicy)
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}

	opRows, err := tx.QueryContext(ctx, `SELECT region_id,id FROM operators`)
	if err != nil {
		return fmt.Errorf("read persisted operators: %w", err)
	}
	defer opRows.Close()
	for opRows.Next() {
		var regionID, operatorID string
		if err := opRows.Scan(&regionID, &operatorID); err != nil {
			return err
		}
		if _, ok := plan.ByRegion[regionID]; !ok {
			return fmt.Errorf("%w: unknown persisted operator region", ErrRegionalPolicy)
		}
		if !planHasOperator(plan, regionID, operatorID) {
			return fmt.Errorf("%w: unknown persisted operator", ErrRegionalPolicy)
		}
	}
	if err := opRows.Err(); err != nil {
		return err
	}
	if err := opRows.Close(); err != nil {
		return err
	}

	queueRows, err := tx.QueryContext(ctx, `SELECT region_id,operator_id,queue_key FROM queues`)
	if err != nil {
		return fmt.Errorf("read persisted queues: %w", err)
	}
	defer queueRows.Close()
	for queueRows.Next() {
		var regionID, operatorID, key string
		if err := queueRows.Scan(&regionID, &operatorID, &key); err != nil {
			return err
		}
		if _, ok := plan.ByRegion[regionID]; !ok {
			return fmt.Errorf("%w: unknown persisted queue region", ErrRegionalPolicy)
		}
		if !planHasOperator(plan, regionID, operatorID) {
			return fmt.Errorf("%w: unknown persisted queue operator", ErrRegionalPolicy)
		}
		if !planHasQueue(plan, regionID, operatorID, key) {
			return fmt.Errorf("%w: unknown persisted queue key", ErrRegionalPolicy)
		}
	}
	if err := queueRows.Err(); err != nil {
		return err
	}
	if err := queueRows.Close(); err != nil {
		return err
	}
	if err := validatePersistedQueueMappings(ctx, tx, plan); err != nil {
		return err
	}
	return validateApprovedRelationsSubset(ctx, tx, plan)
}

func planHasOperator(plan *reconcilePlan, regionID, operatorID string) bool {
	region, ok := plan.ByRegion[regionID]
	if !ok {
		return false
	}
	for _, op := range region.Operators {
		if op.ID == operatorID {
			return true
		}
	}
	return false
}

func planHasQueue(plan *reconcilePlan, regionID, operatorID, key string) bool {
	region, ok := plan.ByRegion[regionID]
	if !ok {
		return false
	}
	for _, op := range region.Operators {
		if op.ID != operatorID {
			continue
		}
		for _, q := range op.Queues {
			if q.Key == key {
				return true
			}
		}
		if regionID == "dnipro" && operatorID == "dnem" && validDynamicDNEMQueue(key) {
			return true
		}
		return false
	}
	return false
}

func validDynamicDNEMQueue(key string) bool {
	if len(key) == 0 || len(key) > 32 {
		return false
	}
	dot := strings.IndexByte(key, '.')
	if dot <= 0 || dot >= len(key)-1 || strings.IndexByte(key[dot+1:], '.') >= 0 {
		return false
	}
	for index := range len(key) {
		if key[index] == '.' {
			continue
		}
		if key[index] < '0' || key[index] > '9' {
			return false
		}
	}
	return true
}

func validatePersistedQueueMappings(ctx context.Context, tx *sql.Tx, plan *reconcilePlan) error {
	type mapping struct{ Source, Region, Operator, External, Key string }
	rows, err := tx.QueryContext(ctx, `SELECT source_id,region_id,operator_id,external_id,queue_key FROM queue_mappings`)
	if err != nil {
		return fmt.Errorf("read persisted queue mappings: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var m mapping
		if err := rows.Scan(&m.Source, &m.Region, &m.Operator, &m.External, &m.Key); err != nil {
			return err
		}
		approved := reconcileBinding{Source: m.Source, Endpoint: endpointForMapping(m.Source, m.Region, m.Operator, plan), External: m.External, Key: m.Key}
		if _, ok := plan.BindSet[approved]; ok {
			continue
		}
		if m.Source == "miyinvertor" && m.Region == "dnipro" && m.Operator == "dnem" && m.External == m.Key && validDynamicDNEMQueue(m.Key) {
			continue
		}
		return errors.Join(ErrRegionalPolicy, ErrUnapprovedPersistedQueueBinding)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read persisted queue mappings: %w", err)
	}
	return nil
}

func endpointForMapping(sourceID, regionID, operatorID string, plan *reconcilePlan) string {
	if sourceID == "official" {
		return "gpv"
	}
	region, ok := plan.ByRegion[regionID]
	if !ok {
		return ""
	}
	for _, op := range region.Operators {
		if op.ID != operatorID {
			continue
		}
		for _, route := range op.Routes {
			if route.Source == sourceID {
				return route.Endpoint
			}
		}
	}
	return ""
}

func validateApprovedRelationsSubset(ctx context.Context, tx *sql.Tx, plan *reconcilePlan) error {
	rows, err := tx.QueryContext(ctx, `SELECT source_id,region_id,operator_id,endpoint_id FROM approved_regional_routes`)
	if err != nil {
		return fmt.Errorf("read approved routes: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var sourceID, regionID, operatorID, endpoint string
		if err := rows.Scan(&sourceID, &regionID, &operatorID, &endpoint); err != nil {
			return err
		}
		route := reconcileRoute{Source: sourceID, Endpoint: endpoint}
		if !planHasRoute(plan, regionID, operatorID, route) {
			return fmt.Errorf("%w: unapproved persisted route", ErrRegionalPolicy)
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	bindRows, err := tx.QueryContext(ctx, `SELECT source_id,region_id,operator_id,endpoint_id,external_id,queue_key FROM approved_regional_bindings`)
	if err != nil {
		return fmt.Errorf("read approved bindings: %w", err)
	}
	defer bindRows.Close()
	for bindRows.Next() {
		var b reconcileBinding
		var regionID, operatorID string
		if err := bindRows.Scan(&b.Source, &regionID, &operatorID, &b.Endpoint, &b.External, &b.Key); err != nil {
			return err
		}
		if !planHasBinding(plan, regionID, operatorID, b) {
			return fmt.Errorf("%w: unapproved persisted binding", ErrRegionalPolicy)
		}
	}
	if err := bindRows.Err(); err != nil {
		return err
	}
	return bindRows.Close()
}

func planHasRoute(plan *reconcilePlan, regionID, operatorID string, route reconcileRoute) bool {
	region, ok := plan.ByRegion[regionID]
	if !ok {
		return false
	}
	for _, op := range region.Operators {
		if op.ID != operatorID {
			continue
		}
		for _, r := range op.Routes {
			if r == route {
				return true
			}
		}
	}
	return false
}

func planHasBinding(plan *reconcilePlan, regionID, operatorID string, binding reconcileBinding) bool {
	region, ok := plan.ByRegion[regionID]
	if !ok {
		return false
	}
	for _, op := range region.Operators {
		if op.ID != operatorID {
			continue
		}
		for _, b := range op.Bindings {
			if b == binding {
				return true
			}
		}
	}
	return false
}

func reconcileFirstAdoption(ctx context.Context, tx *sql.Tx, plan *reconcilePlan) error {
	if err := ensurePolicyTablesEmpty(ctx, tx); err != nil {
		return err
	}
	if err := validatePersistedCatalogueSubset(ctx, tx, plan); err != nil {
		return err
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	previousEnabled := make(map[string]int, len(plan.Regions))
	for _, region := range plan.Regions {
		var enabled int
		err := tx.QueryRowContext(ctx, `SELECT enabled FROM regions WHERE id=?`, region.ID).Scan(&enabled)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("read previous region state: %w", err)
		}
		previousEnabled[region.ID] = enabled
		if _, err := tx.ExecContext(ctx, `INSERT INTO regions(id,name,enabled) VALUES(?,?,?) ON CONFLICT(id) DO NOTHING`, region.ID, region.Name, boolInt(region.Enabled)); err != nil {
			return fmt.Errorf("seed region: %w", err)
		}
		// Defaults apply once on first adoption, including an existing disabled Odesa row.
		if _, err := tx.ExecContext(ctx, `UPDATE regions SET enabled=? WHERE id=?`, boolInt(region.Enabled), region.ID); err != nil {
			return fmt.Errorf("apply region default: %w", err)
		}
		for _, op := range region.Operators {
			if _, err := tx.ExecContext(ctx, `INSERT INTO operators(id,region_id,name) VALUES(?,?,?) ON CONFLICT(region_id,id) DO NOTHING`, op.ID, region.ID, op.Name); err != nil {
				return fmt.Errorf("seed operator: %w", err)
			}
			for _, queue := range op.Queues {
				if _, err := tx.ExecContext(ctx, `INSERT INTO queues(region_id,operator_id,queue_key,name) VALUES(?,?,?,?) ON CONFLICT(region_id,operator_id,queue_key) DO NOTHING`, region.ID, op.ID, queue.Key, queue.Key); err != nil {
					return fmt.Errorf("seed queue: %w", err)
				}
			}
		}
	}
	for _, route := range plan.Routes {
		regionID, operatorID := routeOwner(plan, route)
		if regionID == "" {
			continue
		}
		if _, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO approved_regional_routes(source_id,region_id,operator_id,endpoint_id) VALUES(?,?,?,?)`, route.Source, regionID, operatorID, route.Endpoint); err != nil {
			return fmt.Errorf("install approved route: %w", err)
		}
	}
	for _, binding := range plan.Bindings {
		regionID, operatorID := bindingOwner(plan, binding)
		if regionID == "" {
			continue
		}
		if _, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO approved_regional_bindings(source_id,region_id,operator_id,endpoint_id,external_id,queue_key) VALUES(?,?,?,?,?,?)`, binding.Source, regionID, operatorID, binding.Endpoint, binding.External, binding.Key); err != nil {
			return fmt.Errorf("install approved binding: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO queue_mappings(source_id,region_id,operator_id,external_id,queue_key,verified_at) VALUES(?,?,?,?,?,?) ON CONFLICT(source_id,region_id,operator_id,external_id) DO UPDATE SET verified_at=COALESCE(queue_mappings.verified_at, excluded.verified_at) WHERE queue_mappings.queue_key=excluded.queue_key`, binding.Source, regionID, operatorID, binding.External, binding.Key, regionalCatalogueVerifiedAt); err != nil {
			return fmt.Errorf("seed queue mapping: %w", err)
		}
	}
	for _, region := range plan.Regions {
		if len(region.Operators) == 0 {
			continue
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO regional_policy_revision(region_id,revision) VALUES(?,1)`, region.ID); err != nil {
			return fmt.Errorf("initialize policy revision: %w", err)
		}
		orderPayload := make([]map[string]any, 0, len(region.Operators))
		for _, op := range region.Operators {
			if _, err := tx.ExecContext(ctx, `INSERT INTO operator_policy(region_id,operator_id,generation) VALUES(?,?,1)`, region.ID, op.ID); err != nil {
				return fmt.Errorf("initialize operator policy: %w", err)
			}
			routes := make([]string, 0, len(op.Schedule))
			for index, schedule := range op.Schedule {
				if _, err := tx.ExecContext(ctx, `INSERT INTO operator_route_order(region_id,operator_id,source_id,endpoint_id,rank) VALUES(?,?,?,?,?)`, region.ID, op.ID, schedule.Source, schedule.Endpoint, index+1); err != nil {
					return fmt.Errorf("initialize operator route order: %w", err)
				}
				routes = append(routes, schedule.Source+":"+schedule.Endpoint)
			}
			orderPayload = append(orderPayload, map[string]any{"operator": op.ID, "routes": routes})
		}
		newOrder, err := json.Marshal(orderPayload)
		if err != nil {
			return err
		}
		auditID := "catalogue-" + region.ID + "-1"
		if _, err := tx.ExecContext(ctx, `INSERT INTO regional_policy_audit(id,actor,region_id,revision,previous_enabled,new_enabled,previous_order,new_order,created_at,outcome) VALUES(?,?,?,?,?,?,?,?,?,?)`,
			auditID, "system:catalogue", region.ID, 1, previousEnabled[region.ID], boolInt(region.Enabled), "[]", string(newOrder), now, "success"); err != nil {
			return fmt.Errorf("record policy initialization audit: %w", err)
		}
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO settings(key,value,updated_at) VALUES(?,?,?)`, RegionalPolicySettingKey, plan.Digest, now); err != nil {
		return fmt.Errorf("record regional policy reconciliation: %w", err)
	}
	return nil
}

func routeOwner(plan *reconcilePlan, route reconcileRoute) (string, string) {
	for _, region := range plan.Regions {
		for _, op := range region.Operators {
			for _, r := range op.Routes {
				if r == route {
					return region.ID, op.ID
				}
			}
		}
	}
	return "", ""
}

func bindingOwner(plan *reconcilePlan, binding reconcileBinding) (string, string) {
	for _, region := range plan.Regions {
		for _, op := range region.Operators {
			for _, b := range op.Bindings {
				if b == binding {
					return region.ID, op.ID
				}
			}
		}
	}
	return "", ""
}

func boolInt(value bool) int {
	if value {
		return 1
	}
	return 0
}

func checkForeignKeys(ctx context.Context, tx *sql.Tx) error {
	rows, err := tx.QueryContext(ctx, `PRAGMA foreign_key_check`)
	if err != nil {
		return fmt.Errorf("check foreign keys: %w", err)
	}
	defer rows.Close()
	if rows.Next() {
		return fmt.Errorf("%w: foreign key violation", ErrRegionalPolicy)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	return rows.Close()
}

// validateReconciledPolicy verifies every persisted regional policy relation
// without changing it. It is used both after first adoption and on every later
// boot before readiness.
func validateReconciledPolicy(ctx context.Context, tx *sql.Tx, plan *reconcilePlan) error {
	// Regions, operators, queues and approved relations must be complete.
	rows, err := tx.QueryContext(ctx, `SELECT id,enabled FROM regions`)
	if err != nil {
		return err
	}
	seenRegions := make(map[string]int)
	for rows.Next() {
		var id string
		var enabled int
		if err := rows.Scan(&id, &enabled); err != nil {
			rows.Close()
			return err
		}
		region, ok := plan.ByRegion[id]
		if !ok {
			rows.Close()
			return fmt.Errorf("%w: unknown persisted region", ErrRegionalPolicy)
		}
		if enabled != 0 && enabled != 1 {
			rows.Close()
			return fmt.Errorf("%w: invalid region enabled state", ErrRegionalPolicy)
		}
		if !region.Supported && enabled == 1 {
			rows.Close()
			return fmt.Errorf("%w: unsupported region is enabled", ErrRegionalPolicy)
		}
		seenRegions[id] = enabled
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	if len(seenRegions) != len(plan.Regions) {
		return fmt.Errorf("%w: persisted region catalogue is incomplete", ErrRegionalPolicy)
	}
	enabledRegions := 0
	for _, enabled := range seenRegions {
		if enabled == 1 {
			enabledRegions++
		}
	}
	if enabledRegions == 0 {
		return fmt.Errorf("%w: no enabled region remains", ErrRegionalPolicy)
	}
	// Persisted catalogue identities must match the trusted catalogue exactly,
	// allowing only the verified dynamic DNEM queue keys.
	opRows, err := tx.QueryContext(ctx, `SELECT region_id,id FROM operators`)
	if err != nil {
		return err
	}
	for opRows.Next() {
		var regionID, operatorID string
		if err := opRows.Scan(&regionID, &operatorID); err != nil {
			opRows.Close()
			return err
		}
		if !planHasOperator(plan, regionID, operatorID) {
			opRows.Close()
			return fmt.Errorf("%w: unexpected persisted operator", ErrRegionalPolicy)
		}
	}
	if err := opRows.Err(); err != nil {
		opRows.Close()
		return err
	}
	if err := opRows.Close(); err != nil {
		return err
	}
	queueRows, err := tx.QueryContext(ctx, `SELECT region_id,operator_id,queue_key FROM queues`)
	if err != nil {
		return err
	}
	for queueRows.Next() {
		var regionID, operatorID, key string
		if err := queueRows.Scan(&regionID, &operatorID, &key); err != nil {
			queueRows.Close()
			return err
		}
		if !planHasQueue(plan, regionID, operatorID, key) {
			queueRows.Close()
			return fmt.Errorf("%w: unexpected persisted queue", ErrRegionalPolicy)
		}
	}
	if err := queueRows.Err(); err != nil {
		queueRows.Close()
		return err
	}
	if err := queueRows.Close(); err != nil {
		return err
	}
	// Presence of operators and queues.
	for _, region := range plan.Regions {
		for _, op := range region.Operators {
			var count int
			if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM operators WHERE region_id=? AND id=?`, region.ID, op.ID).Scan(&count); err != nil {
				return err
			}
			if count != 1 {
				return fmt.Errorf("%w: expected operator missing", ErrRegionalPolicy)
			}
			for _, queue := range op.Queues {
				if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM queues WHERE region_id=? AND operator_id=? AND queue_key=?`, region.ID, op.ID, queue.Key).Scan(&count); err != nil {
					return err
				}
				if count != 1 {
					return fmt.Errorf("%w: expected queue missing", ErrRegionalPolicy)
				}
			}
		}
	}
	// Approved routes and bindings must equal the trusted catalogue exactly.
	if err := validateApprovedExact(ctx, tx, plan); err != nil {
		return err
	}
	if err := validatePolicySettings(ctx, tx, plan, seenRegions); err != nil {
		return err
	}
	if err := validateQueueMappingsComplete(ctx, tx, plan); err != nil {
		return err
	}
	return nil
}

func validateApprovedExact(ctx context.Context, tx *sql.Tx, plan *reconcilePlan) error {
	rows, err := tx.QueryContext(ctx, `SELECT source_id,region_id,operator_id,endpoint_id FROM approved_regional_routes`)
	if err != nil {
		return err
	}
	seenRoutes := 0
	for rows.Next() {
		var sourceID, regionID, operatorID, endpoint string
		if err := rows.Scan(&sourceID, &regionID, &operatorID, &endpoint); err != nil {
			rows.Close()
			return err
		}
		if !planHasRoute(plan, regionID, operatorID, reconcileRoute{Source: sourceID, Endpoint: endpoint}) {
			rows.Close()
			return fmt.Errorf("%w: unapproved persisted route", ErrRegionalPolicy)
		}
		seenRoutes++
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	wantRoutes := 0
	for _, region := range plan.Regions {
		for _, op := range region.Operators {
			wantRoutes += len(op.Routes)
		}
	}
	if seenRoutes != wantRoutes {
		return fmt.Errorf("%w: persisted route set is incomplete", ErrRegionalPolicy)
	}
	bindRows, err := tx.QueryContext(ctx, `SELECT source_id,region_id,operator_id,endpoint_id,external_id,queue_key FROM approved_regional_bindings`)
	if err != nil {
		return err
	}
	seenBindings := 0
	for bindRows.Next() {
		var b reconcileBinding
		var regionID, operatorID string
		if err := bindRows.Scan(&b.Source, &regionID, &operatorID, &b.Endpoint, &b.External, &b.Key); err != nil {
			bindRows.Close()
			return err
		}
		if !planHasBinding(plan, regionID, operatorID, b) {
			bindRows.Close()
			return fmt.Errorf("%w: unapproved persisted binding", ErrRegionalPolicy)
		}
		seenBindings++
	}
	if err := bindRows.Err(); err != nil {
		bindRows.Close()
		return err
	}
	if err := bindRows.Close(); err != nil {
		return err
	}
	wantBindings := 0
	for _, region := range plan.Regions {
		for _, op := range region.Operators {
			wantBindings += len(op.Bindings)
		}
	}
	if seenBindings != wantBindings {
		return fmt.Errorf("%w: persisted binding set is incomplete", ErrRegionalPolicy)
	}
	return nil
}

func validatePolicySettings(ctx context.Context, tx *sql.Tx, plan *reconcilePlan, regionEnabled map[string]int) error {
	// Policy revisions exist for exactly the regions with operators.
	rows, err := tx.QueryContext(ctx, `SELECT region_id,revision FROM regional_policy_revision`)
	if err != nil {
		return err
	}
	revisions := make(map[string]int)
	for rows.Next() {
		var regionID string
		var revision int
		if err := rows.Scan(&regionID, &revision); err != nil {
			rows.Close()
			return err
		}
		if revision <= 0 {
			rows.Close()
			return fmt.Errorf("%w: invalid policy revision", ErrRegionalPolicy)
		}
		region, ok := plan.ByRegion[regionID]
		if !ok || len(region.Operators) == 0 {
			rows.Close()
			return fmt.Errorf("%w: unexpected policy revision region", ErrRegionalPolicy)
		}
		if _, duplicate := revisions[regionID]; duplicate {
			rows.Close()
			return fmt.Errorf("%w: duplicate policy revision", ErrRegionalPolicy)
		}
		revisions[regionID] = revision
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	for _, region := range plan.Regions {
		if len(region.Operators) == 0 {
			continue
		}
		if _, ok := revisions[region.ID]; !ok {
			return fmt.Errorf("%w: missing region policy revision", ErrRegionalPolicy)
		}
	}
	// Operator policies and route order permutations.
	policyRows, err := tx.QueryContext(ctx, `SELECT region_id,operator_id,generation FROM operator_policy`)
	if err != nil {
		return err
	}
	generations := make(map[[2]string]int)
	for policyRows.Next() {
		var regionID, operatorID string
		var generation int
		if err := policyRows.Scan(&regionID, &operatorID, &generation); err != nil {
			policyRows.Close()
			return err
		}
		if generation <= 0 {
			policyRows.Close()
			return fmt.Errorf("%w: invalid operator generation", ErrRegionalPolicy)
		}
		key := [2]string{regionID, operatorID}
		if _, ok := plan.PolicyOps[key]; !ok {
			policyRows.Close()
			return fmt.Errorf("%w: unexpected operator policy", ErrRegionalPolicy)
		}
		generations[key] = generation
	}
	if err := policyRows.Err(); err != nil {
		policyRows.Close()
		return err
	}
	if err := policyRows.Close(); err != nil {
		return err
	}
	if len(generations) != len(plan.PolicyOps) {
		return fmt.Errorf("%w: operator policy set is incomplete", ErrRegionalPolicy)
	}
	orderRows, err := tx.QueryContext(ctx, `SELECT region_id,operator_id,source_id,endpoint_id,rank FROM operator_route_order`)
	if err != nil {
		return err
	}
	type orderRow struct {
		source, endpoint string
		rank             int
	}
	orders := make(map[[2]string][]orderRow)
	for orderRows.Next() {
		var regionID, operatorID, sourceID, endpoint string
		var rank int
		if err := orderRows.Scan(&regionID, &operatorID, &sourceID, &endpoint, &rank); err != nil {
			orderRows.Close()
			return err
		}
		key := [2]string{regionID, operatorID}
		if _, ok := plan.PolicyOps[key]; !ok {
			orderRows.Close()
			return fmt.Errorf("%w: unexpected operator route order", ErrRegionalPolicy)
		}
		orders[key] = append(orders[key], orderRow{source: sourceID, endpoint: endpoint, rank: rank})
	}
	if err := orderRows.Err(); err != nil {
		orderRows.Close()
		return err
	}
	if err := orderRows.Close(); err != nil {
		return err
	}
	for key, op := range plan.PolicyOps {
		rowsForOp := orders[key]
		if len(rowsForOp) != len(op.Schedule) {
			return fmt.Errorf("%w: operator route order is incomplete", ErrRegionalPolicy)
		}
		sort.Slice(rowsForOp, func(i, j int) bool { return rowsForOp[i].rank < rowsForOp[j].rank })
		wanted := make(map[reconcileRoute]struct{}, len(op.Schedule))
		for _, route := range op.Schedule {
			wanted[route] = struct{}{}
		}
		for index, row := range rowsForOp {
			if row.rank != index+1 {
				return fmt.Errorf("%w: operator route ranks are not contiguous", ErrRegionalPolicy)
			}
			route := reconcileRoute{Source: row.source, Endpoint: row.endpoint}
			if _, ok := wanted[route]; !ok {
				return fmt.Errorf("%w: operator route is not an eligible schedule provider", ErrRegionalPolicy)
			}
			delete(wanted, route)
		}
		if len(wanted) != 0 {
			return fmt.Errorf("%w: operator route set is incomplete", ErrRegionalPolicy)
		}
	}
	// Activation rows must agree with current policy and route order.
	activationRows, err := tx.QueryContext(ctx, `SELECT region_id,operator_id,source_id,endpoint_id,generation FROM operator_activation`)
	if err != nil {
		return err
	}
	defer activationRows.Close()
	for activationRows.Next() {
		var regionID, operatorID, sourceID, endpoint string
		var generation int
		if err := activationRows.Scan(&regionID, &operatorID, &sourceID, &endpoint, &generation); err != nil {
			return err
		}
		key := [2]string{regionID, operatorID}
		if generations[key] != generation {
			return fmt.Errorf("%w: activation generation mismatch", ErrRegionalPolicy)
		}
		foundRoute := false
		for _, row := range orders[key] {
			if row.source == sourceID && row.endpoint == endpoint {
				foundRoute = true
				break
			}
		}
		if !foundRoute {
			return fmt.Errorf("%w: activation route mismatch", ErrRegionalPolicy)
		}
	}
	return activationRows.Err()
}

func validateQueueMappingsComplete(ctx context.Context, tx *sql.Tx, plan *reconcilePlan) error {
	rows, err := tx.QueryContext(ctx, `SELECT source_id,region_id,operator_id,external_id,queue_key,verified_at IS NOT NULL FROM queue_mappings`)
	if err != nil {
		return err
	}
	defer rows.Close()
	seen := make(map[reconcileBinding]bool)
	for rows.Next() {
		var sourceID, regionID, operatorID, external, key string
		var verified bool
		if err := rows.Scan(&sourceID, &regionID, &operatorID, &external, &key, &verified); err != nil {
			return err
		}
		binding := reconcileBinding{Source: sourceID, Endpoint: endpointForMapping(sourceID, regionID, operatorID, plan), External: external, Key: key}
		if _, ok := plan.BindSet[binding]; ok {
			seen[binding] = verified
			continue
		}
		if sourceID == "miyinvertor" && regionID == "dnipro" && operatorID == "dnem" && external == key && validDynamicDNEMQueue(key) {
			continue
		}
		return errors.Join(ErrRegionalPolicy, ErrUnapprovedPersistedQueueBinding)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	if len(seen) != len(plan.Bindings) {
		return fmt.Errorf("%w: persisted queue mappings are incomplete", ErrRegionalPolicy)
	}
	for _, binding := range plan.Bindings {
		if !seen[binding] {
			return fmt.Errorf("%w: persisted queue mapping is missing or unverified", ErrRegionalPolicy)
		}
	}
	return nil
}

// VerifyRegionalPolicy checks a completed, untampered regional policy without
// modifying the store. Readiness requires it before serving.
func VerifyRegionalPolicy(ctx context.Context, db *sql.DB) (err error) {
	if db == nil {
		return fmt.Errorf("%w: required database", ErrRegionalPolicy)
	}
	plan, err := buildReconcilePlan(nil)
	if err != nil {
		return err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, rollback(tx)) }()
	marker, found, err := readRegionalPolicyMarker(ctx, tx)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("%w: regional catalogue not reconciled", ErrRegionalPolicy)
	}
	if marker != plan.Digest {
		return fmt.Errorf("%w: persisted catalogue digest differs", ErrRegionalPolicy)
	}
	return validateReconciledPolicy(ctx, tx, plan)
}
