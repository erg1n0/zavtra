package app

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"

	"energy-mk/internal/admin"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
	"energy-mk/internal/store"
)

// consolePolicy adapts the embedded trusted catalogue and the durable policy
// store to the console's narrow policy contract. It performs no polling and
// never derives routing authority from history or from request input.
type consolePolicy struct{ db *sql.DB }

// routeIdentity is the durable identity of a persisted route. The catalogue
// Label and presentation Rank are display data and never take part in matching
// a stored route against the eligible set.
type routeIdentity struct {
	source   string
	endpoint string
}

func policyLabel(route admin.PolicyRoute) string {
	if route.Label != "" {
		return route.Label
	}
	return route.Source + ":" + route.Endpoint
}

// catalogueRoutes returns the complete eligible live schedule set in catalogue
// order and the remaining bindings as informational offline-only choices.
func catalogueRoutes(operator source.Operator) (eligible, offline []admin.PolicyRoute) {
	eligible = make([]admin.PolicyRoute, 0, len(operator.ScheduleProviders))
	offline = make([]admin.PolicyRoute, 0, len(operator.Bindings))
	bySource := make(map[model.SourceID]string, len(operator.Bindings))
	for _, binding := range operator.Bindings {
		endpoint := binding.Slug
		if binding.Source == source.ProviderOfficial {
			endpoint = "gpv"
		}
		bySource[binding.Source] = endpoint
	}
	for _, provider := range operator.ScheduleProviders {
		endpoint, ok := bySource[provider]
		if !ok {
			continue
		}
		eligible = append(eligible, admin.PolicyRoute{Source: string(provider), Endpoint: endpoint, Label: string(provider) + ":" + endpoint})
	}
	used := make(map[model.SourceID]bool, len(operator.ScheduleProviders))
	for _, provider := range operator.ScheduleProviders {
		used[provider] = true
	}
	for provider, endpoint := range bySource {
		if used[provider] {
			continue
		}
		offline = append(offline, admin.PolicyRoute{
			Source: string(provider), Endpoint: endpoint,
			Label: string(provider) + ":" + endpoint + " (лише офлайн)",
		})
	}
	sort.Slice(offline, func(i, j int) bool { return offline[i].Label < offline[j].Label })
	return eligible, offline
}

func (p *consolePolicy) Policy(ctx context.Context) (admin.PolicySnapshot, error) {
	var snapshot admin.PolicySnapshot
	for _, region := range source.DefaultRegions() {
		if !region.Supported {
			// Declared but unsupported regions are informational only: no
			// revision, enablement, route, or editable control is invented.
			// The console renders its explicit unsupported notice for them.
			snapshot.Regions = append(snapshot.Regions, admin.PolicyRegion{
				ID: string(region.ID), Name: region.Name, Supported: false,
				StateKey: "unsupported", State: "не підтримується",
			})
			continue
		}
		stored, err := store.ReadRegionalPolicy(ctx, p.db, string(region.ID))
		if err != nil {
			if errors.Is(err, store.ErrUnsupportedRegionalPolicy) {
				// Legacy or unconfigured store: the region has no durable
				// policy row. Omit its controls entirely rather than invent a
				// revision, enabled state, or route. Health reporting is
				// independent of policy and still renders this region.
				continue
			}
			return admin.PolicySnapshot{}, fmt.Errorf("app: read regional policy %s: %w", region.ID, store.Translate(err))
		}
		view := admin.PolicyRegion{
			ID: string(region.ID), Name: region.Name, Supported: true,
			Enabled: stored.Enabled, Revision: stored.Revision,
			StateKey: "editable", State: "доступно",
		}
		storedByOperator := make(map[string]store.OperatorRegionalPolicy, len(stored.Operators))
		for _, operator := range stored.Operators {
			storedByOperator[operator.OperatorID] = operator
		}
		for _, operator := range region.Operators {
			choices, offline := catalogueRoutes(operator)
			if len(choices) == 0 {
				return admin.PolicySnapshot{}, fmt.Errorf("app: region %s operator %s has no live schedule route", region.ID, operator.ID)
			}
			entry := admin.PolicyOperator{ID: string(operator.ID), Name: operator.Name, Choices: choices, Offline: offline}
			storedOperator, ok := storedByOperator[entry.ID]
			if !ok {
				return admin.PolicySnapshot{}, fmt.Errorf("app: region %s operator %s policy is missing", region.ID, entry.ID)
			}
			allowed := make(map[routeIdentity]bool, len(choices))
			for _, route := range choices {
				allowed[routeIdentity{source: route.Source, endpoint: route.Endpoint}] = true
			}
			if len(storedOperator.Routes) != len(choices) {
				return admin.PolicySnapshot{}, fmt.Errorf("app: region %s operator %s policy routes are incomplete", region.ID, entry.ID)
			}
			for _, route := range storedOperator.Routes {
				identity := routeIdentity{source: route.SourceID, endpoint: route.EndpointID}
				if !allowed[identity] {
					return admin.PolicySnapshot{}, fmt.Errorf("app: region %s operator %s has an unsupported persisted route", region.ID, entry.ID)
				}
				viewRoute := admin.PolicyRoute{Source: route.SourceID, Endpoint: route.EndpointID}
				viewRoute.Label = policyLabel(viewRoute)
				entry.Order = append(entry.Order, viewRoute)
				delete(allowed, identity)
			}
			if len(allowed) != 0 {
				return admin.PolicySnapshot{}, fmt.Errorf("app: region %s operator %s policy is not a complete permutation", region.ID, entry.ID)
			}
			for index := range entry.Choices {
				entry.Choices[index].Rank = index + 1
				entry.Choices[index].Label = policyLabel(entry.Choices[index])
			}
			for index := range entry.Order {
				entry.Order[index].Rank = index + 1
			}
			var selected, endpoint string
			err := p.db.QueryRowContext(ctx, `SELECT source_id,endpoint_id FROM current_operator_observation WHERE region_id=? AND operator_id=?`,
				string(region.ID), string(operator.ID)).Scan(&selected, &endpoint)
			switch {
			case err == nil:
				entry.SelectedKnown = true
				entry.Selected = admin.PolicyRoute{Source: selected, Endpoint: endpoint, Label: policyLabel(admin.PolicyRoute{Source: selected, Endpoint: endpoint})}
				entry.StateKey, entry.State = "selected", "вибрано"
			case errors.Is(err, sql.ErrNoRows):
				entry.StateKey, entry.State = "unselected", "не вибрано"
			default:
				return admin.PolicySnapshot{}, fmt.Errorf("app: read operator selection: %w", store.Translate(err))
			}
			view.Operators = append(view.Operators, entry)
		}
		snapshot.Regions = append(snapshot.Regions, view)
	}
	return snapshot, nil
}

func (p *consolePolicy) Replace(ctx context.Context, edit admin.PolicyEdit) error {
	if edit.Actor == "" {
		return admin.ErrPolicyInvalid
	}
	storeEdit := store.RegionalPolicyEdit{
		RegionID: edit.RegionID, ExpectedRevision: edit.Revision,
		Enabled: edit.Enabled, Actor: edit.Actor,
	}
	for _, operator := range edit.Operators {
		entry := store.RegionalOperatorEdit{OperatorID: operator.OperatorID}
		for _, route := range operator.Routes {
			entry.Routes = append(entry.Routes, store.RegionalRoute{SourceID: route.Source, EndpointID: route.Endpoint})
		}
		storeEdit.Operators = append(storeEdit.Operators, entry)
	}
	err := store.ReplaceRegionalPolicy(ctx, p.db, storeEdit)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, store.ErrUncertainCommit):
		return errors.Join(admin.ErrPolicyUncertain, err)
	case errors.Is(err, store.ErrRegionalPolicyConflict):
		return errors.Join(admin.ErrPolicyConflict, err)
	case errors.Is(err, store.ErrLastEnabledRegion):
		return errors.Join(admin.ErrPolicyLastEnabled, err)
	case errors.Is(err, store.ErrUnsupportedRegionalPolicy):
		return errors.Join(admin.ErrPolicyUnsupported, err)
	case errors.Is(err, store.ErrInvalidRegionalPolicy):
		return errors.Join(admin.ErrPolicyInvalid, err)
	default:
		return fmt.Errorf("app: replace regional policy: %w", store.Translate(err))
	}
}

var _ admin.PolicyService = (*consolePolicy)(nil)
