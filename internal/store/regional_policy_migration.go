package store

import (
	"context"
	"database/sql"
	"fmt"
)

// regionalCatalogueQueueKeys are the verified 1.1-6.2 queues declared by the
// trusted regional catalogue for the supported static scopes. The DnEМ dynamic
// scope uses the same verified baseline keys at migration time.
var regionalCatalogueQueueKeys = []string{
	"1.1", "1.2", "2.1", "2.2", "3.1", "3.2",
	"4.1", "4.2", "5.1", "5.2", "6.1", "6.2",
}

// approvedRegionalRoutes is the explicit trusted catalogue plus the legacy
// official endpoints. Ranok is a retired historical source and is deliberately
// absent: history stays readable through the rebuilt history constraints, but
// it confers no routing or observation authority.
var approvedRegionalRoutes = []regionalApprovedRoute{
	{"official", "mykolaiv", "mykolaivoblenergo", "gpv"},
	{"official", "mykolaiv", "mykolaivoblenergo", "time_series"},
	{"official", "mykolaiv", "mykolaivoblenergo", "active"},
	{"official", "mykolaiv", "mykolaivoblenergo", "gav"},
	{"official", "mykolaiv", "mykolaivoblenergo", "sgav"},
	{"miyinvertor", "mykolaiv", "mykolaivoblenergo", "mykolaiv"},
	{"miyinvertor", "dnipro", "dnem", "dnipro"},
	{"miyinvertor", "dnipro", "tsek", "dnipro-cek"},
	{"miyinvertor", "odesa", "dtek-odesa", "odesa"},
}

// approvedRegionalBindings expands the trusted catalogue routes over each
// scope's verified queue keys.
func approvedRegionalBindings() []regionalApprovedBinding {
	bindings := make([]regionalApprovedBinding, 0, len(approvedRegionalRoutes)*len(regionalCatalogueQueueKeys))
	for _, route := range approvedRegionalRoutes {
		// approved_regional_bindings identifies a queue mapping once per
		// source/operator/external id. A source with multiple transport
		// endpoints owns its queue bindings on the schedule route.
		if route.Source == "official" && route.Endpoint != "gpv" {
			continue
		}
		for _, key := range regionalCatalogueQueueKeys {
			bindings = append(bindings, regionalApprovedBinding{
				Source: route.Source, Region: route.Region, Operator: route.Operator,
				Endpoint: route.Endpoint, ExternalID: key, QueueKey: key,
			})
		}
	}
	return bindings
}

func approvedQueueBindings(bindings []regionalApprovedBinding) []ApprovedQueueBinding {
	seen := make(map[ApprovedQueueBinding]struct{}, len(bindings))
	out := make([]ApprovedQueueBinding, 0, len(bindings))
	for _, b := range bindings {
		binding := ApprovedQueueBinding{
			Source: b.Source, Region: b.Region, Operator: b.Operator,
			ExternalID: b.ExternalID, QueueKey: b.QueueKey,
		}
		if _, ok := seen[binding]; ok {
			continue
		}
		seen[binding] = struct{}{}
		out = append(out, binding)
	}
	return out
}

// existingApprovedRelations keeps only approved routes and bindings whose
// declared catalogue identities already exist. A fresh or 001 store has not yet
// seeded catalogue rows; startup reconciliation seeds and completes policy
// later without this migration inventing region or operator data.
func existingApprovedRelations(ctx context.Context, tx *sql.Tx, routes []regionalApprovedRoute, bindings []regionalApprovedBinding) ([]regionalApprovedRoute, []regionalApprovedBinding, error) {
	operators := make(map[[2]string]struct{})
	rows, err := tx.QueryContext(ctx, `SELECT region_id,id FROM operators`)
	if err != nil {
		return nil, nil, fmt.Errorf("read approved operators: %w", err)
	}
	for rows.Next() {
		var region, operator string
		if err := rows.Scan(&region, &operator); err != nil {
			rows.Close()
			return nil, nil, fmt.Errorf("scan approved operator: %w", err)
		}
		operators[[2]string{region, operator}] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, nil, fmt.Errorf("read approved operators: %w", err)
	}
	if err := rows.Close(); err != nil {
		return nil, nil, err
	}
	queues := make(map[[3]string]struct{})
	rows, err = tx.QueryContext(ctx, `SELECT region_id,operator_id,queue_key FROM queues`)
	if err != nil {
		return nil, nil, fmt.Errorf("read approved queues: %w", err)
	}
	for rows.Next() {
		var region, operator, key string
		if err := rows.Scan(&region, &operator, &key); err != nil {
			rows.Close()
			return nil, nil, fmt.Errorf("scan approved queue: %w", err)
		}
		queues[[3]string{region, operator, key}] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, nil, fmt.Errorf("read approved queues: %w", err)
	}
	if err := rows.Close(); err != nil {
		return nil, nil, err
	}
	keptRoutes := make([]regionalApprovedRoute, 0, len(routes))
	routeSet := make(map[regionalApprovedRoute]struct{}, len(routes))
	for _, route := range routes {
		if _, ok := operators[[2]string{route.Region, route.Operator}]; !ok {
			continue
		}
		keptRoutes = append(keptRoutes, route)
		routeSet[route] = struct{}{}
	}
	keptBindings := make([]regionalApprovedBinding, 0, len(bindings))
	for _, binding := range bindings {
		if _, ok := routeSet[regionalApprovedRoute{binding.Source, binding.Region, binding.Operator, binding.Endpoint}]; !ok {
			continue
		}
		if _, ok := queues[[3]string{binding.Region, binding.Operator, binding.QueueKey}]; !ok {
			continue
		}
		keptBindings = append(keptBindings, binding)
	}
	return keptRoutes, keptBindings, nil
}

// applyRegionalPolicyMigration runs the reviewed 003 transformation inside the
// migration transaction opened by chain.apply: verify the trusted catalogue
// against persisted bindings, rebuild the constrained history tables, then
// install the policy relations with the approved catalogue/legacy relations.
func applyRegionalPolicyMigration(ctx context.Context, tx *sql.Tx) error {
	bindings := approvedRegionalBindings()
	if err := PreflightPersistedQueueBindings(ctx, tx, approvedQueueBindings(bindings)); err != nil {
		return err
	}
	if err := rebuildRegionalSourceHistory(ctx, tx); err != nil {
		return err
	}
	routes, installedBindings, err := existingApprovedRelations(ctx, tx, approvedRegionalRoutes, bindings)
	if err != nil {
		return err
	}
	if err := installRegionalPolicySchema(ctx, tx, routes, installedBindings); err != nil {
		return fmt.Errorf("install regional policy: %w", err)
	}
	return nil
}
