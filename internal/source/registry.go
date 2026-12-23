package source

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/logging"
	"energy-mk/internal/schedule/model"
)

// CapabilityKind names one kind of schedule data a source can provide.
type CapabilityKind string

// CapabilitySchedules is the capability to fetch published outage schedules
// for a region.
const CapabilitySchedules CapabilityKind = "schedules"

// Capability declares that a source covers a region for a data kind. Official
// marks the implemented official source, which the registry prefers over a
// fallback.
type Capability struct {
	Region    model.RegionID
	Kind      CapabilityKind
	Official  bool
	Operators []model.OperatorID
}

// FetchRequest identifies the capability a polling round asks a source for.
type FetchRequest struct {
	Region model.RegionID
	Kind   CapabilityKind
}

// RawPayload is the unparsed result of one source fetch. Source, Region, and
// Kind are stamped by the registry selection, so provenance always reflects
// the plugin that actually produced the payload.
type RawPayload struct {
	Source           model.SourceID
	Region           model.RegionID
	Kind             CapabilityKind
	StructureVersion string
	Body             []byte
	FetchedAt        time.Time
	CacheMaxAge      time.Duration
	HasCacheMaxAge   bool
}

// Source is one internal source plugin. Users never choose a provider; the
// registry selects exactly one source per capability.
type Source interface {
	ID() model.SourceID
	Capabilities() []Capability
	Fetch(ctx context.Context, request FetchRequest) (RawPayload, error)
}

// Selection is the registry's decision for one capability: exactly one source.
// A selection never falls over to another source, because data from two
// sources must not be merged into one queue's schedule.
type Selection struct {
	Source     Source
	Capability Capability
}

// Fetch calls the selected source and stamps provenance from the selection.
func (s Selection) Fetch(ctx context.Context) (RawPayload, error) {
	if s.Source == nil {
		return RawPayload{}, fmt.Errorf("%w: no source selected", apperr.ErrSourceUnavailable)
	}
	payload, err := s.Source.Fetch(ctx, FetchRequest{Region: s.Capability.Region, Kind: s.Capability.Kind})
	if err != nil {
		return RawPayload{}, apperr.WrapSource(string(s.Source.ID()), string(s.Capability.Region), "fetch", err)
	}
	payload.Source = s.Source.ID()
	payload.Region = s.Capability.Region
	payload.Kind = s.Capability.Kind
	return payload, nil
}

// OperatorFetch is one independent operator outcome from an active-pipeline
// fetch. Exactly one of Payload or Err is set for each enabled operator of the
// requested region; one operator's failure never cancels, replaces, or
// invalidates another operator's payload.
type OperatorFetch struct {
	Operator     model.OperatorID
	OperatorName string
	Payload      RawPayload
	Err          error
}

// OperatorSource is the active-pipeline plugin boundary. Fetch returns one
// independent outcome per enabled operator instead of one payload per region,
// so a region published on more than one operator page (dnipro) never fails
// merely because it has two pages. Request-level failures, such as an
// unsupported region or capability, are returned as the second result.
type OperatorSource interface {
	ID() model.SourceID
	Capabilities() []Capability
	Fetch(ctx context.Context, request FetchRequest) ([]OperatorFetch, error)
}

// OperatorRole names the slot an active-pipeline selection occupies for one
// region and capability.
type OperatorRole string

const (
	// OperatorRolePrimary is the source polled for current state.
	OperatorRolePrimary OperatorRole = "primary"
	// OperatorRoleFallback is consulted only after a confirmed primary failure.
	OperatorRoleFallback OperatorRole = "fallback"
)

// OperatorEndpointRequest identifies one operator route endpoint within a
// region capability. Endpoint is the approved provider-local endpoint identity
// (a page slug for MiyInvertor or a canonical schedule route such as gpv).
type OperatorEndpointRequest struct {
	Region   model.RegionID
	Kind     CapabilityKind
	Operator model.OperatorID
	Endpoint string
}

// OperatorEndpointSource is implemented by an active-pipeline source that can
// fetch one operator route endpoint without contacting sibling operators.
type OperatorEndpointSource interface {
	OperatorSource
	FetchOperator(ctx context.Context, request OperatorEndpointRequest) ([]OperatorFetch, error)
}

// OperatorSelection is the registry's decision for one capability of an
// active-pipeline source, including the slot it occupies. Logger receives the
// operational request and operator failure records; a nil logger is safe.
type OperatorSelection struct {
	Source     OperatorSource
	Capability Capability
	Role       OperatorRole
	Logger     *slog.Logger
}

// Fetch calls the selected source, stamps provenance from the selection on
// every successful payload, and leaves each per-operator failure independent.
func (s OperatorSelection) Fetch(ctx context.Context) ([]OperatorFetch, error) {
	if s.Source == nil {
		return nil, fmt.Errorf("%w: no source selected", apperr.ErrSourceUnavailable)
	}
	fetches, err := s.Source.Fetch(ctx, FetchRequest{Region: s.Capability.Region, Kind: s.Capability.Kind})
	if err != nil {
		wrapped := apperr.WrapSource(string(s.Source.ID()), string(s.Capability.Region), "fetch", err)
		// A caller cancellation is expected shutdown, not an operational
		// failure, and is reported by the owner of the shutdown path.
		if ctx.Err() == nil {
			s.emitRequestFailure(wrapped)
		}
		return nil, wrapped
	}
	id := s.Source.ID()
	for index := range fetches {
		outcome := &fetches[index]
		if outcome.Err != nil {
			outcome.Err = apperr.WrapSource(string(id), string(s.Capability.Region), "fetch", outcome.Err)
			s.emitOperatorFailure(outcome.Operator, outcome.Err)
			continue
		}
		outcome.Payload.Source = id
		outcome.Payload.Region = s.Capability.Region
		outcome.Payload.Kind = s.Capability.Kind
	}
	return fetches, nil
}

// FetchEndpoint calls the selected source for one route endpoint and returns
// the complete response without per-operator filtering. Endpoint-capable
// adapters fetch only that endpoint; legacy sources are fetched once.
// Provenance is stamped on every successful payload and each per-operator
// error is wrapped independently, so callers can cache the complete response
// and filter by operator afterward.
func (s OperatorSelection) FetchEndpoint(ctx context.Context, operator model.OperatorID, endpoint string) ([]OperatorFetch, error) {
	if s.Source == nil {
		return nil, fmt.Errorf("%w: no source selected", apperr.ErrSourceUnavailable)
	}
	var (
		fetches []OperatorFetch
		err     error
	)
	if endpointSource, ok := s.Source.(OperatorEndpointSource); ok {
		fetches, err = endpointSource.FetchOperator(ctx, OperatorEndpointRequest{
			Region: s.Capability.Region, Kind: s.Capability.Kind, Operator: operator, Endpoint: endpoint,
		})
	} else {
		fetches, err = s.Source.Fetch(ctx, FetchRequest{Region: s.Capability.Region, Kind: s.Capability.Kind})
	}
	if err != nil {
		wrapped := apperr.WrapSource(string(s.Source.ID()), string(s.Capability.Region), "fetch", err)
		if ctx.Err() == nil {
			s.emitRequestFailure(wrapped)
		}
		return nil, wrapped
	}
	id := s.Source.ID()
	for index := range fetches {
		outcome := &fetches[index]
		if outcome.Err != nil {
			outcome.Err = apperr.WrapSource(string(id), string(s.Capability.Region), "fetch", outcome.Err)
			s.emitOperatorFailure(outcome.Operator, outcome.Err)
			continue
		}
		outcome.Payload.Source = id
		outcome.Payload.Region = s.Capability.Region
		outcome.Payload.Kind = s.Capability.Kind
	}
	return fetches, nil
}

// FetchOperator calls the selected source for one operator route endpoint.
// Endpoint-capable adapters fetch only that endpoint; legacy sources are
// fetched once and filtered to the requested operator. Provenance is stamped
// identically to Fetch, and per-operator failures stay independent.
func (s OperatorSelection) FetchOperator(ctx context.Context, operator model.OperatorID, endpoint string) ([]OperatorFetch, error) {
	fetches, err := s.FetchEndpoint(ctx, operator, endpoint)
	if err != nil {
		return nil, err
	}
	return FilterOperatorFetch(fetches, operator), nil
}

// FilterOperatorFetch returns only the outcomes for one operator, preserving
// their order, provenance, and errors.
func FilterOperatorFetch(outcomes []OperatorFetch, operator model.OperatorID) []OperatorFetch {
	filtered := make([]OperatorFetch, 0, 1)
	for _, outcome := range outcomes {
		if outcome.Operator == operator {
			filtered = append(filtered, outcome)
		}
	}
	return filtered
}

// Source returns the registered active-pipeline source with the given
// identity, so callers resolve durable routes against live adapters only.
func (r *OperatorRegistry) Source(id model.SourceID) (OperatorSource, bool) {
	if r == nil {
		return nil, false
	}
	for _, selection := range r.selections {
		candidate := selection.Primary.Source
		if candidate != nil && candidate.ID() == id {
			return candidate, true
		}
		if selection.Fallback != nil && selection.Fallback.Source != nil && selection.Fallback.Source.ID() == id {
			return selection.Fallback.Source, true
		}
	}
	return nil, false
}

// emitRequestFailure writes one request-scoped record for a shared source
// request failure. It never fans out per operator.
func (s OperatorSelection) emitRequestFailure(err error) {
	if s.Source == nil {
		return
	}
	class := apperrClass(err)
	level := slog.LevelError
	switch class {
	case "source_unavailable", "canceled", "deadline_exceeded":
		level = slog.LevelWarn
	}
	logging.Emit(s.Logger, level, logging.MsgOutboundRequestFailed,
		logging.Component(componentSource),
		logging.Stage(requestFailureStage(class)),
		logging.Source(string(s.Source.ID())),
		logging.Region(string(s.Capability.Region)),
		logging.Role(string(s.Role)),
		logging.ErrorClass(class),
	)
}

// emitOperatorFailure writes one operator-scoped record for a parse,
// validation, or provenance failure after a successful shared request. A
// request failure already owned by the outbound attempt is not repeated.
func (s OperatorSelection) emitOperatorFailure(operator model.OperatorID, err error) {
	class := apperrClass(err)
	stage := operatorFailureStage(class)
	if stage == "" {
		return
	}
	logging.Emit(s.Logger, slog.LevelWarn, logging.MsgSourceOperatorFailed,
		logging.Component(componentSource),
		logging.Stage(stage),
		logging.Source(string(s.Source.ID())),
		logging.Region(string(s.Capability.Region)),
		logging.Operator(string(operator)),
		logging.Role(string(s.Role)),
		logging.ErrorClass(class),
	)
}

func requestFailureStage(class string) string {
	switch class {
	case "region_unsupported", "lookup_unsupported", "validation":
		return "validate"
	case "payload_incompatible":
		return "parse"
	default:
		return ""
	}
}

func operatorFailureStage(class string) string {
	switch class {
	case "payload_incompatible":
		return "parse"
	case "validation", "unknown_schedule", "unmapped_queue", "not_published", "region_unsupported":
		return "validate"
	default:
		return ""
	}
}

// OperatorRouteSelection is the explicit policy for one region and
// capability: exactly one primary and at most one fallback. A fallback is
// consulted only after the primary's round ends in a confirmed unusable
// outcome; the two sources are never merged.
type OperatorRouteSelection struct {
	Primary  OperatorSelection
	Fallback *OperatorSelection
}

// CapabilityKey identifies one region and capability pair.
type CapabilityKey struct {
	Region model.RegionID
	Kind   CapabilityKind
}

// OperatorRoute declares the primary and optional fallback source ID for one
// region and capability. An empty Fallback means the capability has no
// fallback. Route values are source identities, never policy names.
type OperatorRoute struct {
	Region   model.RegionID
	Kind     CapabilityKind
	Primary  model.SourceID
	Fallback model.SourceID
}

// OperatorPolicy is the explicit active-pipeline selection policy. Enabled
// lists the region and capability pairs that must each have a primary route;
// a missing mapping fails startup rather than silently polling a fallback or
// skipping an enabled scope.
type OperatorPolicy struct {
	Enabled []CapabilityKey
	Routes  []OperatorRoute
}

// OperatorRegistry holds the explicit primary and optional fallback selection
// per region and capability.
type OperatorRegistry struct {
	selections map[selectionKey]OperatorRouteSelection
	logger     *slog.Logger
}

// WithLogger returns a copy of the registry that stamps log onto every
// selection it returns. A nil logger is safe: operational records are
// discarded.
func (r *OperatorRegistry) WithLogger(log *slog.Logger) *OperatorRegistry {
	if r == nil {
		return nil
	}
	clone := *r
	clone.logger = log
	return &clone
}

// NewOperatorRegistry validates active-pipeline sources and builds a primary
// selection table from their declared capabilities. It is the single-source
// constructor kept for callers that have not adopted an explicit policy; use
// NewOperatorRegistryWithPolicy to configure a fallback.
func NewOperatorRegistry(sources ...OperatorSource) (*OperatorRegistry, error) {
	byID, declared, err := indexOperatorSources(sources)
	if err != nil {
		return nil, err
	}
	routes := make([]OperatorRoute, 0, len(sources))
	owners := make(map[CapabilityKey]model.SourceID)
	for _, candidate := range sources {
		id := candidate.ID()
		for _, capability := range candidate.Capabilities() {
			key := CapabilityKey{Region: capability.Region, Kind: capability.Kind}
			if existing, exists := owners[key]; exists {
				return nil, operatorPolicyError(
					"sources %s and %s both declare %s %s",
					existing, id, capability.Kind, capability.Region,
				)
			}
			owners[key] = id
			routes = append(routes, OperatorRoute{Region: key.Region, Kind: key.Kind, Primary: id})
		}
	}
	return buildOperatorRegistry(routes, byID, declared, nil)
}

// NewOperatorRegistryWithPolicy validates an explicit primary/fallback policy
// against the supplied sources. A duplicate primary, unknown source ID, a
// fallback for Dnipro, a self-fallback, or an enabled capability without a
// route is a typed configuration conflict at startup.
func NewOperatorRegistryWithPolicy(policy OperatorPolicy, sources ...OperatorSource) (*OperatorRegistry, error) {
	byID, declared, err := indexOperatorSources(sources)
	if err != nil {
		return nil, err
	}
	enabled := make(map[CapabilityKey]bool, len(policy.Enabled))
	for _, key := range policy.Enabled {
		if key.Region == "" {
			return nil, operatorPolicyError("an enabled capability has no region")
		}
		if key.Kind == "" {
			return nil, operatorPolicyError("enabled capability %s has no kind", key.Region)
		}
		if enabled[key] {
			return nil, operatorPolicyError("capability %s %s is enabled twice", key.Kind, key.Region)
		}
		enabled[key] = true
	}
	return buildOperatorRegistry(policy.Routes, byID, declared, enabled)
}

func indexOperatorSources(sources []OperatorSource) (map[model.SourceID]OperatorSource, map[model.SourceID]map[CapabilityKey]Capability, error) {
	byID := make(map[model.SourceID]OperatorSource, len(sources))
	declared := make(map[model.SourceID]map[CapabilityKey]Capability, len(sources))
	for _, candidate := range sources {
		if candidate == nil {
			return nil, nil, operatorPolicyError("nil source")
		}
		id := candidate.ID()
		if id == "" {
			return nil, nil, operatorPolicyError("source without id")
		}
		if _, exists := byID[id]; exists {
			return nil, nil, operatorPolicyError("duplicate source id %s", id)
		}
		byID[id] = candidate
		capabilities := make(map[CapabilityKey]Capability)
		for _, capability := range candidate.Capabilities() {
			if capability.Region == "" {
				return nil, nil, operatorPolicyError("source %s declares a capability without region", id)
			}
			if capability.Kind == "" {
				return nil, nil, operatorPolicyError("source %s declares a capability without kind", id)
			}
			key := CapabilityKey{Region: capability.Region, Kind: capability.Kind}
			if _, exists := capabilities[key]; exists {
				return nil, nil, operatorPolicyError("source %s declares %s %s twice", id, capability.Kind, capability.Region)
			}
			capabilities[key] = cloneCapability(capability)
		}
		declared[id] = capabilities
	}
	return byID, declared, nil
}

func buildOperatorRegistry(
	routes []OperatorRoute,
	byID map[model.SourceID]OperatorSource,
	declared map[model.SourceID]map[CapabilityKey]Capability,
	enabled map[CapabilityKey]bool,
) (*OperatorRegistry, error) {
	registry := &OperatorRegistry{selections: make(map[selectionKey]OperatorRouteSelection, len(routes))}
	routeKeys := make(map[CapabilityKey]bool, len(routes))
	for _, route := range routes {
		if route.Region == "" {
			return nil, operatorPolicyError("a route has no region")
		}
		if route.Kind == "" {
			return nil, operatorPolicyError("route for %s has no capability kind", route.Region)
		}
		key := CapabilityKey{Region: route.Region, Kind: route.Kind}
		if routeKeys[key] {
			return nil, operatorPolicyError("two primaries configured for %s %s", key.Kind, key.Region)
		}
		routeKeys[key] = true
		if route.Primary == "" {
			return nil, operatorPolicyError("route for %s %s has no primary", key.Kind, key.Region)
		}
		if len(enabled) > 0 && !enabled[key] {
			return nil, operatorPolicyError("route for %s %s is not an enabled capability", key.Kind, key.Region)
		}

		primary, err := operatorSelection(byID, declared, route.Primary, key, OperatorRolePrimary)
		if err != nil {
			return nil, err
		}
		selection := OperatorRouteSelection{Primary: primary}
		if route.Fallback != "" {
			if route.Fallback == route.Primary {
				return nil, operatorPolicyError("source %s cannot be both primary and fallback for %s %s", route.Primary, key.Kind, key.Region)
			}
			if route.Region == "dnipro" {
				return nil, operatorPolicyError("dnipro must not configure a fallback for %s", key.Kind)
			}
			fallback, err := operatorSelection(byID, declared, route.Fallback, key, OperatorRoleFallback)
			if err != nil {
				return nil, err
			}
			selection.Fallback = &fallback
		}
		registry.selections[selectionKey{region: key.Region, kind: key.Kind}] = selection
	}
	for key := range enabled {
		if !routeKeys[key] {
			return nil, operatorPolicyError("missing mapping for enabled capability %s %s", key.Kind, key.Region)
		}
	}
	return registry, nil
}

func operatorSelection(
	byID map[model.SourceID]OperatorSource,
	declared map[model.SourceID]map[CapabilityKey]Capability,
	id model.SourceID,
	key CapabilityKey,
	role OperatorRole,
) (OperatorSelection, error) {
	candidate, ok := byID[id]
	if !ok {
		return OperatorSelection{}, operatorPolicyError("unknown %s source id %s for %s %s", role, id, key.Kind, key.Region)
	}
	capability, ok := declared[id][key]
	if !ok {
		return OperatorSelection{}, operatorPolicyError("source %s does not declare %s %s", id, key.Kind, key.Region)
	}
	return OperatorSelection{Source: candidate, Capability: cloneCapability(capability), Role: role}, nil
}

func operatorPolicyError(format string, args ...any) error {
	return &apperr.ValidationError{
		Field: "operator source policy",
		Err:   fmt.Errorf("%w: %s", apperr.ErrConflict, fmt.Sprintf(format, args...)),
	}
}

// Select returns the primary active-pipeline source chosen for a region and
// capability. A region not covered by any source is skipped by the poller.
func (r *OperatorRegistry) Select(region model.RegionID, kind CapabilityKind) (OperatorSelection, bool) {
	route, ok := r.Route(region, kind)
	if !ok {
		return OperatorSelection{}, false
	}
	return route.Primary, true
}

// Fallback returns the configured fallback for a region and capability, if
// any. It is consulted only after a confirmed primary failure.
func (r *OperatorRegistry) Fallback(region model.RegionID, kind CapabilityKind) (OperatorSelection, bool) {
	route, ok := r.Route(region, kind)
	if !ok || route.Fallback == nil {
		return OperatorSelection{}, false
	}
	return *route.Fallback, true
}

// Route returns the explicit primary and optional fallback for a region and
// capability.
func (r *OperatorRegistry) Route(region model.RegionID, kind CapabilityKind) (OperatorRouteSelection, bool) {
	if r == nil {
		return OperatorRouteSelection{}, false
	}
	selection, ok := r.selections[selectionKey{region: region, kind: kind}]
	if !ok {
		return OperatorRouteSelection{}, false
	}
	selection.Primary = cloneOperatorSelection(selection.Primary)
	selection.Primary.Logger = r.logger
	if selection.Fallback != nil {
		fallback := cloneOperatorSelection(*selection.Fallback)
		fallback.Logger = r.logger
		selection.Fallback = &fallback
	}
	return selection, true
}

func cloneOperatorSelection(selection OperatorSelection) OperatorSelection {
	selection.Capability = cloneCapability(selection.Capability)
	return selection
}

// SelectionKeys returns every covered capability in declaration-independent
// order, sorted by region and kind.
func (r *OperatorRegistry) SelectionKeys() []struct {
	Region model.RegionID
	Kind   CapabilityKind
} {
	if r == nil {
		return nil
	}
	keys := make([]struct {
		Region model.RegionID
		Kind   CapabilityKind
	}, 0, len(r.selections))
	for key := range r.selections {
		keys = append(keys, struct {
			Region model.RegionID
			Kind   CapabilityKind
		}{Region: key.region, Kind: key.kind})
	}
	sortSelectionKeys(keys)
	return keys
}

// Registry holds one source selection per region and capability, preferring an
// implemented official source over the fallback.
type Registry struct {
	selections map[selectionKey]Selection
}

type selectionKey struct {
	region model.RegionID
	kind   CapabilityKind
}

// NewRegistry validates sources and builds the official-over-fallback
// selection table. Two sources of the same tier covering one capability are a
// configuration conflict, not a preference order.
func NewRegistry(sources ...Source) (*Registry, error) {
	registry := &Registry{selections: make(map[selectionKey]Selection)}

	seenIDs := make(map[model.SourceID]bool, len(sources))
	for _, candidate := range sources {
		if candidate == nil {
			return nil, fmt.Errorf("%w: nil source", apperr.ErrConflict)
		}
		id := candidate.ID()
		if id == "" {
			return nil, fmt.Errorf("%w: source without id", apperr.ErrConflict)
		}
		if seenIDs[id] {
			return nil, fmt.Errorf("%w: duplicate source id %s", apperr.ErrConflict, id)
		}
		seenIDs[id] = true

		for _, capability := range candidate.Capabilities() {
			if capability.Region == "" {
				return nil, fmt.Errorf("%w: source %s declares a capability without region", apperr.ErrConflict, id)
			}
			if capability.Kind == "" {
				return nil, fmt.Errorf("%w: source %s declares a capability without kind", apperr.ErrConflict, id)
			}
			key := selectionKey{region: capability.Region, kind: capability.Kind}
			existing, exists := registry.selections[key]
			if !exists {
				registry.selections[key] = Selection{Source: candidate, Capability: cloneCapability(capability)}
				continue
			}
			if existing.Capability.Official == capability.Official {
				return nil, fmt.Errorf(
					"%w: sources %s and %s both declare %s %s with the same priority",
					apperr.ErrConflict, existing.Source.ID(), id, capability.Kind, capability.Region,
				)
			}
			if capability.Official {
				registry.selections[key] = Selection{Source: candidate, Capability: cloneCapability(capability)}
			}
		}
	}
	return registry, nil
}

// Select returns the single source chosen for a region and capability. A
// region not covered by any source is skipped by the polling round.
func (r *Registry) Select(region model.RegionID, kind CapabilityKind) (Selection, bool) {
	if r == nil {
		return Selection{}, false
	}
	selection, ok := r.selections[selectionKey{region: region, kind: kind}]
	if !ok {
		return Selection{}, false
	}
	selection.Capability = cloneCapability(selection.Capability)
	return selection, true
}

// SelectionKeys returns every covered capability in declaration-independent
// order, sorted by region and kind.
func (r *Registry) SelectionKeys() []struct {
	Region model.RegionID
	Kind   CapabilityKind
} {
	if r == nil {
		return nil
	}
	keys := make([]struct {
		Region model.RegionID
		Kind   CapabilityKind
	}, 0, len(r.selections))
	for key := range r.selections {
		keys = append(keys, struct {
			Region model.RegionID
			Kind   CapabilityKind
		}{Region: key.region, Kind: key.kind})
	}
	sortSelectionKeys(keys)
	return keys
}

func cloneCapability(capability Capability) Capability {
	cloned := capability
	cloned.Operators = make([]model.OperatorID, len(capability.Operators))
	copy(cloned.Operators, capability.Operators)
	return cloned
}

func sortSelectionKeys(keys []struct {
	Region model.RegionID
	Kind   CapabilityKind
}) {
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].Region != keys[j].Region {
			return keys[i].Region < keys[j].Region
		}
		return keys[i].Kind < keys[j].Kind
	})
}
