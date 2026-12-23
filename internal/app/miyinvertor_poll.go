package app

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/clock"
	"energy-mk/internal/logging"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
	"energy-mk/internal/source/miyinvertor"
	"energy-mk/internal/source/offenergy"
	"energy-mk/internal/source/ranok"
	"energy-mk/internal/store"
)

// operatorHealthStore keys ingestion health by source and operator scope, so
// the two Dnipro operator pages and the two Mykolaiv sources report
// independently and one page's failure never degrades another's record.
type operatorHealthStore interface {
	LoadSourceHealth(ctx context.Context, sourceID model.SourceID, region model.RegionID, operator model.OperatorID) (model.SourceHealth, bool, error)
	SaveSourceHealth(ctx context.Context, health model.SourceHealth) error
}

// operatorSnapshotSink persists one operator page's snapshots as a single
// batch. A failure leaves the operator's previous snapshots in place, and it
// never touches another operator's rows.
type operatorSnapshotSink interface {
	SaveSnapshots(ctx context.Context, snapshots []model.Snapshot) error
}

// operatorRoundCommit commits one accepted operator round's snapshots and
// health atomically inside the refresh lease-fenced transaction. It reports
// whether durable snapshot content actually changed, and only after the
// transaction commits.
type operatorRoundCommit interface {
	SaveOperatorRound(ctx context.Context, snapshots []model.Snapshot, health model.SourceHealth, publication ...store.DNEMPublication) (bool, error)
}

// operatorRoundEvidenceCommit stages accepted schedule history together with
// the first observation of a clear catalogue. Health and the clear transition
// are withheld until the exact operator authority transaction commits.
type operatorRoundEvidenceCommit interface {
	SaveOperatorRoundWithEvidence(ctx context.Context, snapshots []model.Snapshot, evidence *stagedCatalogueEvidence, publication ...store.DNEMPublication) (bool, []store.PublicationRevision, error)
}

// deferredObservationEffects is the selected health and optional accepted
// clear held for the single authority transaction. It also carries the prior
// health and selection attribution so the committed transition is logged only
// after the authority transaction confirms success.
type deferredObservationEffects struct {
	health    *model.SourceHealth
	previous  model.SourceHealth
	selection source.OperatorSelection
	clear     *stagedCatalogueEvidence
}

// officialEvidenceSource fetches independent catalogue evidence when the
// primary's schedule payload is unusable.
type officialEvidenceSource interface {
	FetchEvidence(ctx context.Context) (offenergy.Catalogue, offenergy.Catalogue, error)
}

// operatorObservationStore persists the operator-scoped first observation of a
// queue/day digest. Lookups are by the exact digest, so a digest that recurs
// after another one keeps its original first-observed time.
type operatorObservationStore interface {
	Observation(ctx context.Context, key observationKey, digest string) (observation, bool, error)
	SaveObservation(ctx context.Context, observation observation) error
}

// catalogueObservationStore persists the source-scoped first observation of a
// GAV or SGAV catalogue digest. An unchanged refetch keeps its original time,
// so neither catalogue's observation age is refreshed by repeated polling.
type catalogueObservationStore interface {
	CatalogueObservation(ctx context.Context, key catalogueObservationKey, digest string) (time.Time, bool, error)
	SaveCatalogueObservation(ctx context.Context, key catalogueObservationKey, digest string, firstObservedAt time.Time) error
}

// emergencyEvidenceStore records one validated regional GAV/SGAV observation
// and returns the effective episode state after the fail-closed transition. A
// successful fetch of each credible catalogue digest is persisted in the same
// transaction as the evidence transition.
type emergencyEvidenceStore interface {
	RecordCatalogueEvidence(ctx context.Context, observations []store.CatalogueObservation, evidence store.EmergencyEvidence) (store.EmergencyEpisode, error)
}

// emergencyEpisodeLoader reads the durable episode before a round so a
// previously active emergency can require fresh usable GPV evidence before its
// clear catalogue observation releases the schedule.
type emergencyEpisodeLoader interface {
	LoadEmergencyEpisode(ctx context.Context, source model.SourceID, region model.RegionID, operator model.OperatorID) (store.EmergencyEpisode, bool, error)
}

type emergencyRecoveryGateKey struct{}

// errIndependentEvidenceStage marks a failure after a usable non-official route
// selected and attempted emergency evidence staging. The route loop stops
// instead of advancing to another source, so a failed schedule+evidence
// transaction cannot duplicate catalogue fetches or clear an episode through a
// later route.
var errIndependentEvidenceStage = errors.New("independent catalogue evidence stage failed")

// persistenceFailure marks a durable read or write failure on the current
// operator route. The route loop stops instead of advancing to a fallback
// source, because a later provider could otherwise commit a clear using state
// this failed round could not persist.
type persistenceFailure struct{ err error }

func (e *persistenceFailure) Error() string { return e.err.Error() }
func (e *persistenceFailure) Unwrap() error { return e.err }

func markPersistenceFailure(err error) error {
	if err == nil {
		return nil
	}
	var existing *persistenceFailure
	if errors.As(err, &existing) {
		return err
	}
	return &persistenceFailure{err: err}
}

func isPersistenceFailure(err error) bool {
	var target *persistenceFailure
	return errors.As(err, &target)
}

type independentEvidenceStageKey struct{}

// independentEvidenceStage stages official GAV/SGAV evidence before the
// selected non-official schedule transaction commits. It preserves the
// configured official route role for stable catalogue observation identities.
type independentEvidenceStage struct {
	poller         *miyinvertorPoller
	region         source.Region
	operator       model.OperatorID
	route          store.RegionalRoute
	role           source.OperatorRole
	officialPolled bool
	handled        bool
	// pendingClear retains clear catalogue evidence observed alongside a
	// failed official schedule route. It is recorded only if this same operator
	// round subsequently commits a usable today schedule from another route.
	pendingClear *stagedCatalogueEvidence
}

func (s *independentEvidenceStage) collect(ctx context.Context) (*stagedCatalogueEvidence, *historyResultState, error) {
	s.handled = true
	if s.officialPolled {
		return s.pendingClear, nil, nil
	}
	selection, ok := s.poller.resolveRoute(s.region, s.operator, s.route, s.role)
	if !ok {
		return nil, nil, fmt.Errorf("%w: emergency authority route unavailable", apperr.ErrSourceUnavailable)
	}
	return s.poller.stageIndependentCatalogueEvidence(ctx, selection, s.region, s.operator)
}

type emergencyRecoveryGate struct {
	validate     func(context.Context) error
	checked      bool
	err          error
	blocked      bool
	observations map[appliedObservationIdentity]time.Time
}

// appliedObservationIdentity names one snapshot's first-observation record so
// recovery validation and normal ingestion can share the exact applied
// observation instead of reading and writing it twice in one round.
type appliedObservationIdentity struct {
	key    observationKey
	digest string
}

func (g *emergencyRecoveryGate) cachedObservation(identity appliedObservationIdentity) (time.Time, bool) {
	if g == nil || g.observations == nil {
		return time.Time{}, false
	}
	first, ok := g.observations[identity]
	return first, ok
}

func (g *emergencyRecoveryGate) rememberObservation(identity appliedObservationIdentity, first time.Time) {
	if g == nil {
		return
	}
	if g.observations == nil {
		g.observations = make(map[appliedObservationIdentity]time.Time)
	}
	g.observations[identity] = first
}

func (g *emergencyRecoveryGate) allowClear(ctx context.Context) error {
	if g == nil {
		return nil
	}
	if !g.checked {
		g.checked = true
		g.err = g.validate(ctx)
	}
	if g.err != nil {
		g.blocked = true
		return g.err
	}
	return nil
}

func (g *emergencyRecoveryGate) fail(err error) {
	if g == nil || err == nil {
		return
	}
	g.blocked = true
	if g.err == nil {
		g.err = err
	}
}

// OperatorResult is one successfully ingested operator page.
type OperatorResult struct {
	Source              model.SourceID
	Region              model.RegionID
	Operator            model.OperatorID
	OperatorName        string
	Role                source.OperatorRole
	FetchedAt           time.Time
	PayloadVersion      string
	Snapshots           []model.Snapshot
	MappingGaps         []string
	Suspended           bool
	SelectedUnavailable bool
	Diagnostics         []string
	Health              model.SourceHealth
	CacheMaxAge         time.Duration
	HasCacheMaxAge      bool
	Revisions           []store.PublicationRevision
	Generation          int64
	EndpointID          string
	deferred            *deferredObservationEffects
	restageEvidence     *stagedCatalogueEvidence
	restagePublications []store.DNEMPublication
}

// OperatorFailure is one failed operator page. No snapshot write or success
// health is recorded for it, and the other operators of the region are
// unaffected.
type OperatorFailure struct {
	Source     model.SourceID
	Region     model.RegionID
	Operator   model.OperatorID
	Role       source.OperatorRole
	ErrorClass string
	Err        error
	Health     model.SourceHealth
}

// OperatorPollRound is the outcome of one operator-isolated polling round.
// Independent operator failures are joined in Err while usable operators keep
// their results. A fallback is used only after an unusable primary; the two
// sources are never merged, and cancellation never triggers a fallback.
type OperatorPollRound struct {
	StartedAt time.Time
	Results   []OperatorResult
	Failures  []OperatorFailure
	Err       error
}

// regionalPolicyReader reads the durable ordered per-operator route policy in
// one consistent snapshot. Read failure fails the poll closed.
type regionalPolicyReader interface {
	ReadRegionalPolicy(ctx context.Context, regionID model.RegionID) (store.RegionalPolicy, error)
}

type regionalPolicyReaderFunc func(context.Context, model.RegionID) (store.RegionalPolicy, error)

func (f regionalPolicyReaderFunc) ReadRegionalPolicy(ctx context.Context, regionID model.RegionID) (store.RegionalPolicy, error) {
	return f(ctx, regionID)
}

type dbRegionalPolicyReader struct{ db *sql.DB }

func (r dbRegionalPolicyReader) ReadRegionalPolicy(ctx context.Context, regionID model.RegionID) (store.RegionalPolicy, error) {
	return store.ReadRegionalPolicy(ctx, r.db, string(regionID))
}

// miyinvertorPoller fetches every enabled operator page independently through
// the durable ordered per-operator route policy. Each route is tried once in
// priority order for its own operator; no region-wide fallback, sibling
// outcome, offline adapter, or merged source state exists.
type miyinvertorPoller struct {
	policy       regionalPolicyReader
	registry     *source.OperatorRegistry
	regions      *source.RegionRegistry
	clock        clock.Clock
	health       operatorHealthStore
	sink         operatorSnapshotSink
	commit       operatorRoundCommit
	observations operatorObservationStore
	catalogues   catalogueObservationStore
	emergency    emergencyEvidenceStore
	thresholds   ranok.Thresholds
	source       model.SourceID
	logger       *slog.Logger
	diagnostics  *sourceDiagnostics
	historyDB    *sql.DB
	// svitlo carries the reserved default-off fallback wiring. Nil disables all
	// Svitlo polling and produces no Svitlo traffic or side effects.
	svitlo *svitloPollDeps
}

// Poll asks the primary source for every enabled region once. Each returned
// operator outcome is an independent ingestion scope: one operator's payload
// or error never affects another operator of the same region. The fallback is
// consulted only when the primary produced no usable operator result, and
// never when the round was cancelled.
func (p *miyinvertorPoller) Poll(ctx context.Context) OperatorPollRound {
	return p.PollScope(ctx, RefreshScope{})
}

func (p *miyinvertorPoller) PollScope(ctx context.Context, scope RefreshScope) OperatorPollRound {
	startedAt := p.clock.Now().UTC()
	round := OperatorPollRound{StartedAt: startedAt}
	cache := make(map[string]routeFetchResult)

	for _, region := range p.regions.EnabledRegions() {
		if scope.Region != "" && region.ID != scope.Region {
			continue
		}
		if p.policy == nil {
			round.Err = errors.Join(round.Err, fmt.Errorf("poll region %s: %w", region.ID, fmt.Errorf("%w: regional policy reader unavailable", apperr.ErrSourceUnavailable)))
			continue
		}
		policy, policyErr := p.policy.ReadRegionalPolicy(ctx, region.ID)
		if policyErr != nil {
			round.Err = errors.Join(round.Err, fmt.Errorf("poll region %s: read regional policy: %w", region.ID, policyErr))
			continue
		}
		if !policy.Enabled {
			if scope.Region == region.ID {
				round.Err = errors.Join(round.Err, fmt.Errorf("poll region %s: %w", region.ID, fmt.Errorf("%w: region disabled by policy", apperr.ErrRegionUnsupported)))
			}
			continue
		}
		results, failures, err := p.pollRegionPolicy(ctx, region, policy, scope, cache)
		round.Results = append(round.Results, results...)
		round.Failures = append(round.Failures, failures...)
		round.Err = errors.Join(round.Err, err)
	}
	return round
}

type routeFetchResult struct {
	raw []source.OperatorFetch
	err error
}

// pollRegionPolicy evaluates every operator independently against its ordered
// route list. Each operator advances only after its own route ends unusable,
// never because of a sibling or a region-wide decision.
func (p *miyinvertorPoller) pollRegionPolicy(ctx context.Context, region source.Region, policy store.RegionalPolicy, scope RefreshScope, cache map[string]routeFetchResult) ([]OperatorResult, []OperatorFailure, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, fmt.Errorf("poll region %s: %w", region.ID, err)
	}
	var (
		results          []OperatorResult
		failures         []OperatorFailure
		joined           error
		svitloCandidates []*svitloCandidate
	)
	now := p.clock.Now().UTC()
	for _, operatorPolicy := range policy.Operators {
		operator := model.OperatorID(operatorPolicy.OperatorID)
		if scope.Operator != "" && scope.Operator != operator {
			continue
		}
		if err := ctx.Err(); err != nil {
			joined = errors.Join(joined, fmt.Errorf("poll region %s operator %s: %w", region.ID, operator, err))
			break
		}
		if len(operatorPolicy.Routes) == 0 {
			joined = errors.Join(joined, fmt.Errorf("poll region %s operator %s: %w", region.ID, operator, fmt.Errorf("%w: no ordered routes", apperr.ErrSourceUnavailable)))
			continue
		}
		generation := operatorPolicy.Generation
		var (
			routeErrors    []error
			selected       bool
			usableSelected bool
			attempted      int
			primaryID      model.SourceID
			reasonClass    = "source_unavailable"
			officialPolled bool
			unavailable    *OperatorResult
		)
		officialRoute, officialRole, officialAuthority := emergencyAuthorityRoute(region, operator, operatorPolicy.Routes)
		operatorCtx := ctx
		var recoveryGate *emergencyRecoveryGate
		if officialAuthority {
			priorActive, err := p.officialEmergencyActive(ctx, region)
			if err != nil {
				joined = errors.Join(joined, fmt.Errorf("poll region %s operator %s: read emergency episode: %w", region.ID, operator, err))
				continue
			}
			if priorActive {
				recoveryGate = &emergencyRecoveryGate{
					validate: func(validateCtx context.Context) error {
						selection, ok := p.resolveRoute(region, operator, officialRoute, officialRole)
						if !ok {
							return fmt.Errorf("%w: emergency authority route unavailable", apperr.ErrSourceUnavailable)
						}
						key := officialRoute.SourceID + "|" + string(region.ID)
						if _, endpointScoped := selection.Source.(source.OperatorEndpointSource); endpointScoped {
							key += "|" + officialRoute.EndpointID
						}
						if cached, ok := cache[key]; ok {
							if cached.err != nil {
								return cached.err
							}
							return p.validateRecoveryGPV(validateCtx, region, operator, source.FilterOperatorFetch(cached.raw, operator))
						}
						if scheduleSource, ok := selection.Source.(interface {
							FetchScheduleOnly(context.Context) ([]source.OperatorFetch, error)
						}); ok {
							outcomes, err := scheduleSource.FetchScheduleOnly(validateCtx)
							if err != nil {
								return err
							}
							return p.validateRecoveryGPV(validateCtx, region, operator, source.FilterOperatorFetch(outcomes, operator))
						}
						fetches, err := p.fetchRouteOperator(validateCtx, region, operator, officialRoute, selection, cache)
						if err != nil {
							return err
						}
						return p.validateRecoveryGPV(validateCtx, region, operator, fetches)
					},
				}
				operatorCtx = context.WithValue(ctx, emergencyRecoveryGateKey{}, recoveryGate)
			}
		}
		persistenceFailed := false
		var evidenceStage *independentEvidenceStage
		if officialAuthority {
			evidenceStage = &independentEvidenceStage{
				poller: p, region: region, operator: operator, route: officialRoute, role: officialRole,
			}
			operatorCtx = context.WithValue(operatorCtx, independentEvidenceStageKey{}, evidenceStage)
		}
		for _, route := range operatorPolicy.Routes {
			if err := ctx.Err(); err != nil {
				routeErrors = append(routeErrors, fmt.Errorf("poll %s operator %s: %w", route.SourceID, operator, err))
				break
			}
			selection, ok := p.resolveRoute(region, operator, route, source.OperatorRolePrimary)
			if !ok {
				reasonClass = apperr.Class(apperr.ErrSourceUnavailable)
				routeErrors = append(routeErrors, fmt.Errorf("poll %s operator %s endpoint %s: %w", route.SourceID, operator, route.EndpointID, fmt.Errorf("%w: route source is not a registered live adapter", apperr.ErrSourceUnavailable)))
				continue
			}
			role := source.OperatorRolePrimary
			fallbackReason := ""
			if attempted > 0 {
				role = source.OperatorRoleFallback
				fallbackReason = fmt.Sprintf("primary %s unusable: %s", primaryID, reasonClass)
				p.emitFallbackDecision(ctx, region, operator, primaryID, model.SourceID(route.SourceID), reasonClass)
			} else {
				primaryID = model.SourceID(route.SourceID)
			}
			selection.Role = role
			attempted++
			fetcher := func(fetchCtx context.Context) ([]source.OperatorFetch, error) {
				return p.fetchRouteOperator(fetchCtx, region, operator, route, selection, cache)
			}
			if model.SourceID(route.SourceID) == offenergy.SourceID && selection.Source.ID() == offenergy.SourceID {
				officialPolled = true
				if evidenceStage != nil {
					evidenceStage.officialPolled = true
				}
			}
			routeResults, routeFailures, routeErr := p.pollSelectionWith(operatorCtx, region, selection, fallbackReason, fetcher)
			failures = append(failures, routeFailures...)
			var opResult *OperatorResult
			for index := range routeResults {
				if routeResults[index].Operator == operator {
					opResult = &routeResults[index]
					break
				}
			}
			if opResult == nil {
				if routeErr != nil {
					routeErrors = append(routeErrors, routeErr)
					reasonClass = apperr.Class(routeErr)
				} else {
					routeErrors = append(routeErrors, fmt.Errorf("poll %s operator %s endpoint %s: %w", route.SourceID, operator, route.EndpointID, fmt.Errorf("%w: no operator outcome", apperr.ErrSourceUnavailable)))
					reasonClass = apperr.Class(apperr.ErrSourceUnavailable)
				}
				if isPersistenceFailure(routeErr) {
					persistenceFailed = true
				}
				if errors.Is(routeErr, errIndependentEvidenceStage) || isPersistenceFailure(routeErr) {
					break
				}
				if ctx.Err() != nil || (errors.Is(routeErr, context.Canceled) && ctx.Err() != nil) {
					break
				}
				continue
			}
			opResult.Generation = generation
			opResult.EndpointID = route.EndpointID
			if opResult.Suspended {
				// Explicit suspension forbids bypassing to a lower source.
				results = append(results, *opResult)
				selected = true
				routeErrors = nil
				break
			}
			if operatorResultQualifiesToday(*opResult, now) {
				results = append(results, *opResult)
				selected = true
				usableSelected = true
				routeErrors = nil
				break
			}
			// A structurally valid served page with zero usable today queues
			// may still be a permitted fallback if a lower route qualifies.
			// Remember the highest-priority served observation and keep
			// evaluating lower routes; never merge another provider's data.
			if unavailable == nil {
				copyResult := *opResult
				unavailable = &copyResult
			}
		}
		// Official GAV/SGAV evidence is an independent safety input for
		// operators that declare it as an emergency authority. When the
		// official schedule route was not attempted (for example MiyInvertor
		// was selected first), fetch only the catalogues through the existing
		// evidence-only path. The schedule route order never bypasses it, and
		// an attempted official route already consumed its bundle or partial
		// evidence, so no request is duplicated.
		if officialAuthority && !officialPolled && !persistenceFailed && operatorCtx.Err() == nil && (evidenceStage == nil || !evidenceStage.handled) {
			selection, ok := p.resolveRoute(region, operator, officialRoute, officialRole)
			if !ok {
				wrapped := fmt.Errorf("poll %s operator %s: %w", offenergy.SourceID, operator, fmt.Errorf("%w: emergency authority route unavailable", apperr.ErrSourceUnavailable))
				joined = errors.Join(joined, wrapped)
				failures = append(failures, OperatorFailure{Source: offenergy.SourceID, Region: region.ID, Operator: operator, Role: officialRole, ErrorClass: apperr.Class(wrapped), Err: wrapped})
			} else if err := p.recordIndependentCatalogueEvidence(operatorCtx, selection, region, operator, p.clock.Now().UTC(), nil, usableSelected); err != nil {
				recoveryGate.fail(err)
				wrapped := fmt.Errorf("poll %s operator %s independent emergency evidence: %w", offenergy.SourceID, operator, err)
				joined = errors.Join(joined, wrapped)
				failures = append(failures, OperatorFailure{Source: offenergy.SourceID, Region: region.ID, Operator: operator, Role: officialRole, ErrorClass: apperr.Class(err), Err: wrapped})
			}
		}
		if recoveryGate != nil && recoveryGate.blocked {
			kept := results[:0]
			for _, result := range results {
				if result.Region == region.ID && result.Operator == operator {
					continue
				}
				kept = append(kept, result)
			}
			results = kept
			if recoveryGate.err != nil {
				joined = errors.Join(joined, fmt.Errorf("poll region %s operator %s: recovery validation: %w", region.ID, operator, recoveryGate.err))
			}
		}
		// Reserved Svitlo is consulted only after every higher-priority route
		// for this operator ended unusable, under a live grant, with no
		// official emergency/suspension bypass. Candidates are deferred so a
		// region (notably Dnipro) shares one regional request.
		if !selected && !persistenceFailed && ctx.Err() == nil && len(operatorPolicy.Routes) > 0 &&
			(recoveryGate == nil || !recoveryGate.blocked) &&
			!(officialAuthority && p.svitloEmergencyBlocked(ctx, region, operator)) {
			if candidate, ok := p.newSvitloCandidate(ctx, region, operator, generation, routeErrors, unavailable); ok {
				svitloCandidates = append(svitloCandidates, candidate)
				continue
			} else if candidate != nil {
				joined = errors.Join(joined, fmt.Errorf("poll region %s operator %s: svitlo eligibility: %w", region.ID, operator, candidate.eligErr))
			}
		}
		if !selected && unavailable != nil {
			hasUnknown := false
			for _, snapshot := range unavailable.Snapshots {
				if snapshot.State == model.StateUnknown && snapshot.UnavailableReason == "" {
					hasUnknown = true
					break
				}
			}
			if len(routeErrors) > 0 && !hasUnknown {
				joined = errors.Join(joined, errors.Join(routeErrors...))
				routeErrors = nil
			} else {
				unavailable.SelectedUnavailable = true
				results = append(results, *unavailable)
				routeErrors = nil
			}
		}
		if !selected && len(routeErrors) > 0 {
			joined = errors.Join(joined, errors.Join(routeErrors...))
		} else if !selected && unavailable == nil && len(routeErrors) == 0 {
			joined = errors.Join(joined, fmt.Errorf("%w: operator %s produced no usable today schedule", apperr.ErrSourceUnavailable, operator))
		}
	}
	if len(svitloCandidates) > 0 {
		fbCtx := ctx
		fbResults, fbFailures, fbErr := p.pollSvitloRegion(fbCtx, region, svitloCandidates)
		results = append(results, fbResults...)
		failures = append(failures, fbFailures...)
		joined = errors.Join(joined, fbErr)
		for _, candidate := range svitloCandidates {
			if candidate.result != nil {
				continue
			}
			if candidate.failure != nil {
				failures = append(failures, *candidate.failure)
			}
			if candidate.err != nil {
				joined = errors.Join(joined, candidate.err)
			}
			if candidate.unavailable != nil {
				hasUnknown := false
				for _, snapshot := range candidate.unavailable.Snapshots {
					if snapshot.State == model.StateUnknown && snapshot.UnavailableReason == "" {
						hasUnknown = true
						break
					}
				}
				if len(candidate.routeErrors) > 0 && !hasUnknown {
					joined = errors.Join(joined, errors.Join(candidate.routeErrors...))
				} else {
					candidate.unavailable.SelectedUnavailable = true
					results = append(results, *candidate.unavailable)
				}
			} else if len(candidate.routeErrors) > 0 {
				joined = errors.Join(joined, errors.Join(candidate.routeErrors...))
			} else {
				joined = errors.Join(joined, fmt.Errorf("%w: operator %s produced no usable today schedule", apperr.ErrSourceUnavailable, candidate.operator))
			}
		}
	}
	return results, failures, joined
}

// emergencyAuthorityRoute reports the official emergency evidence route for an
// operator when the trusted catalogue declares official as an authority. It
// preserves the configured policy role so catalogue observation identities
// remain stable across schedule order changes.
func emergencyAuthorityRoute(region source.Region, operator model.OperatorID, routes []store.RegionalRoute) (store.RegionalRoute, source.OperatorRole, bool) {
	authorized := false
	for _, candidate := range region.Operators {
		if candidate.ID != operator {
			continue
		}
		for _, authority := range candidate.EmergencyAuthorities {
			if authority == offenergy.SourceID {
				authorized = true
			}
		}
	}
	if !authorized {
		return store.RegionalRoute{}, "", false
	}
	for index, route := range routes {
		if model.SourceID(route.SourceID) != offenergy.SourceID {
			continue
		}
		role := source.OperatorRoleFallback
		if index == 0 {
			role = source.OperatorRolePrimary
		}
		return route, role, true
	}
	return store.RegionalRoute{}, "", false
}

func (p *miyinvertorPoller) officialEmergencyActive(ctx context.Context, region source.Region) (bool, error) {
	loader, ok := p.emergency.(emergencyEpisodeLoader)
	if !ok {
		return false, nil
	}
	episode, found, err := loader.LoadEmergencyEpisode(ctx, offenergy.SourceID, region.ID, offenergy.Operator)
	if err != nil {
		return false, err
	}
	return found && episode.State == store.EmergencyActive, nil
}

// validateRecoveryGPV requires a fresh, valid, published today GPV schedule
// before a previously active emergency may clear. Unavailable, stale, or
// unusable official schedule data keeps the episode and schedule fail-closed.
func (p *miyinvertorPoller) validateRecoveryGPV(ctx context.Context, region source.Region, operator model.OperatorID, fetches []source.OperatorFetch) error {
	now := p.clock.Now().UTC()
	var cause error
	for _, fetched := range fetches {
		if fetched.Operator != operator {
			continue
		}
		if fetched.Err != nil {
			cause = fetched.Err
			continue
		}
		payload := fetched.Payload
		if payload.Source != offenergy.SourceID || payload.Region != region.ID {
			cause = fmt.Errorf("%w: recovery GPV provenance %s/%s", apperr.ErrPayloadIncompatible, payload.Source, payload.Region)
			continue
		}
		normalized, err := normalizePayload(payload, p.regions, source.OperatorRolePrimary)
		if err != nil {
			cause = err
			continue
		}
		if normalized.Operator != operator {
			cause = fmt.Errorf("%w: recovery GPV operator %s does not match %s", apperr.ErrPayloadIncompatible, normalized.Operator, operator)
			continue
		}
		if normalized.Suspended {
			cause = fmt.Errorf("%w: recovery GPV is suspended", apperr.ErrSourceUnavailable)
			continue
		}
		fetchedAt := payload.FetchedAt
		if fetchedAt.IsZero() || fetchedAt.After(now) || (p.thresholds.FetchRecency > 0 && now.Sub(fetchedAt) > p.thresholds.FetchRecency) {
			cause = fmt.Errorf("%w: recovery GPV is stale", apperr.ErrSourceUnavailable)
			continue
		}
		applied, err := p.applyObservations(ctx, normalized.Snapshots)
		if err != nil {
			cause = fmt.Errorf("recovery GPV observations: %w", err)
			continue
		}
		freshness := ranok.Freshness{Now: now, LastSuccessAt: now, HasLastSuccess: true, Thresholds: p.thresholds}
		snapshots := freshness.ApplyAll(applied)
		if !operatorResultQualifiesToday(OperatorResult{Snapshots: snapshots}, now) {
			cause = fmt.Errorf("%w: recovery GPV has no fresh usable today schedule", apperr.ErrSourceUnavailable)
			continue
		}
		return nil
	}
	if cause != nil {
		return fmt.Errorf("recovery GPV unusable: %w", cause)
	}
	return fmt.Errorf("%w: recovery GPV unavailable", apperr.ErrSourceUnavailable)
}

func (p *miyinvertorPoller) resolveRoute(region source.Region, operator model.OperatorID, route store.RegionalRoute, role source.OperatorRole) (source.OperatorSelection, bool) {
	if route.SourceID == "ranok" || route.SourceID == "svitlo" {
		return source.OperatorSelection{}, false
	}
	candidate, ok := p.registry.Source(model.SourceID(route.SourceID))
	if !ok || candidate == nil {
		return source.OperatorSelection{}, false
	}
	supported := false
	for _, capability := range candidate.Capabilities() {
		if capability.Region != region.ID || capability.Kind != source.CapabilitySchedules {
			continue
		}
		if len(capability.Operators) == 0 {
			supported = true
			break
		}
		for _, op := range capability.Operators {
			if op == operator {
				supported = true
				break
			}
		}
		if supported {
			break
		}
	}
	if !supported {
		return source.OperatorSelection{}, false
	}
	return source.OperatorSelection{
		Source: candidate,
		Capability: source.Capability{
			Region: region.ID, Kind: source.CapabilitySchedules, Operators: []model.OperatorID{operator},
		},
		Role:   role,
		Logger: p.logger,
	}, true
}

func (p *miyinvertorPoller) fetchRouteOperator(ctx context.Context, region source.Region, operator model.OperatorID, route store.RegionalRoute, selection source.OperatorSelection, cache map[string]routeFetchResult) ([]source.OperatorFetch, error) {
	key := route.SourceID + "|" + string(region.ID)
	if _, endpointScoped := selection.Source.(source.OperatorEndpointSource); endpointScoped {
		key += "|" + route.EndpointID
	}
	if cached, ok := cache[key]; ok {
		if cached.err != nil {
			return nil, cached.err
		}
		return source.FilterOperatorFetch(cached.raw, operator), nil
	}
	outcomes, err := selection.FetchEndpoint(ctx, operator, route.EndpointID)
	cache[key] = routeFetchResult{raw: outcomes, err: err}
	if err != nil {
		return nil, err
	}
	return source.FilterOperatorFetch(outcomes, operator), nil
}

// operatorResultQualifiesToday requires at least one fresh published Kyiv
// today queue for this operator. Missing or unpublished tomorrow never
// disqualifies an otherwise usable provider.
func operatorResultQualifiesToday(result OperatorResult, now time.Time) bool {
	today := now.In(kyivLocation()).Format("2006-01-02")
	for _, snapshot := range result.Snapshots {
		if snapshot.Stale || snapshot.UnavailableReason != "" || snapshot.DateLabel != today {
			continue
		}
		if snapshot.State == model.StateScheduled || snapshot.State == model.StateNoScheduledOutages {
			return true
		}
	}
	return false
}

// operatorResultsUsable reports whether an operator result carries at least
// one fresh, published snapshot. Stale or unknown-only rows are not a usable
// primary publication, so a configured fallback may still be consulted.
func operatorResultsUsable(results []OperatorResult) bool {
	for _, result := range results {
		for _, snapshot := range result.Snapshots {
			if snapshot.Stale {
				continue
			}
			if snapshot.State == model.StateScheduled || snapshot.State == model.StateNoScheduledOutages {
				return true
			}
		}
	}
	return false
}

// emitFallbackDecision records the bounded debug-only attempt to consult a
// lower-priority route. It carries the surviving primary failure classification
// but never raw error text, payload content or operator identities from pages.
func (p *miyinvertorPoller) emitFallbackDecision(ctx context.Context, region source.Region, operator model.OperatorID, primaryID, fallbackID model.SourceID, errorClass string) {
	if p.logger == nil || !p.logger.Enabled(ctx, slog.LevelDebug) {
		return
	}
	fields := []logging.Field{
		logging.Component(logging.ComponentPoller),
		logging.Reason("fallback_consulted"),
		logging.Source(string(primaryID)),
		logging.FallbackSource(string(fallbackID)),
		logging.Region(string(region.ID)),
		logging.Operator(string(operator)),
		logging.Role(string(source.OperatorRolePrimary)),
	}
	if errorClass != "" {
		fields = append(fields, logging.ErrorClass(errorClass))
	}
	logging.EmitContext(ctx, p.logger, slog.LevelDebug, logging.MsgSourceDecision, fields...)
}

func (p *miyinvertorPoller) pollSelection(ctx context.Context, region source.Region, selection source.OperatorSelection, fallbackReason string) ([]OperatorResult, []OperatorFailure, error) {
	return p.pollSelectionWith(ctx, region, selection, fallbackReason, selection.Fetch)
}

func (p *miyinvertorPoller) pollSelectionWith(ctx context.Context, region source.Region, selection source.OperatorSelection, fallbackReason string, fetch func(context.Context) ([]source.OperatorFetch, error)) ([]OperatorResult, []OperatorFailure, error) {
	var group *historyGroup
	if p.historyDB != nil {
		group = newHistoryGroup(p.historyDB, p.logger)
		ctx = source.WithAttemptRecorder(ctx, group)
	}
	fetches, err := fetch(ctx)
	if err != nil {
		// A request-level failure such as an unsupported region is a
		// round-level failure, not a reason to silently skip the region.
		wrapped := fmt.Errorf("poll %s region %s: %w", selection.Source.ID(), region.ID, err)
		return nil, nil, wrapped
	}
	if len(fetches) == 0 {
		wrapped := fmt.Errorf("poll %s region %s: %w", selection.Source.ID(), region.ID, fmt.Errorf("%w: source returned no operator outcomes", apperr.ErrSourceUnavailable))
		return nil, nil, wrapped
	}
	var (
		results  []OperatorResult
		failures []OperatorFailure
		joined   error
	)
	states := make([]*historyResultState, len(fetches))
	catalogueStates := make([]*historyResultState, len(fetches))
	expected := len(fetches)
	allRecorded := group != nil
	if group != nil {
		for i, fetch := range fetches {
			id := group.beginResult(ctx, string(selection.Source.ID()), string(region.ID), string(fetch.Operator))
			if id == "" {
				allRecorded = false
			}
			states[i] = &historyResultState{group: group, id: id, parse: "failed", commit: "unattempted", stage: "fetch", class: "unknown"}
			var partial *offenergy.PartialBundleError
			_, evidenceSource := selection.Source.(officialEvidenceSource)
			if evidenceSource && selection.Source.ID() == offenergy.SourceID && region.ID == offenergy.Region && fetch.Operator == offenergy.Operator && errors.As(fetch.Err, &partial) && (partial.GAV.Valid || partial.SGAV.Valid) {
				catalogueID := group.beginResult(ctx, string(selection.Source.ID()), string(region.ID), string(fetch.Operator), true)
				if catalogueID == "" {
					allRecorded = false
				}
				catalogueStates[i] = &historyResultState{group: group, id: catalogueID, parse: "catalogue_only", commit: "unattempted", stage: "storage", class: "storage"}
				expected++
			}
		}
		if allRecorded {
			group.seal(ctx, expected)
		}
	}
	for i, fetch := range fetches {
		resultCtx := ctx
		if states[i] != nil {
			resultCtx = context.WithValue(ctx, historyResultKey{}, states[i])
			if catalogueStates[i] != nil {
				resultCtx = context.WithValue(resultCtx, catalogueHistoryResultKey{}, catalogueStates[i])
			}
		}
		result, failure, err := p.pollOperator(resultCtx, region, fetch, selection, fallbackReason)
		if states[i] != nil {
			states[i].finish(ctx)
		}
		if catalogueStates[i] != nil {
			catalogueStates[i].finish(ctx)
		}
		if result != nil {
			results = append(results, *result)
		}
		if failure != nil {
			failures = append(failures, *failure)
		}
		if err != nil {
			joined = errors.Join(joined, err)
		}
	}
	if p.logger != nil && p.logger.Enabled(ctx, slog.LevelDebug) && operatorResultsUsable(results) {
		logging.EmitContext(ctx, p.logger, slog.LevelDebug, logging.MsgSourceDecision,
			logging.Component("poller"), logging.Reason("accepted"), logging.Source(string(selection.Source.ID())),
			logging.Region(string(region.ID)), logging.Role(string(selection.Role)), logging.Count(int64(len(fetches))))
	}
	return results, failures, joined
}

func (p *miyinvertorPoller) pollOperator(ctx context.Context, region source.Region, fetched source.OperatorFetch, selection source.OperatorSelection, fallbackReason string) (*OperatorResult, *OperatorFailure, error) {
	sourceID := selection.Source.ID()
	history, _ := ctx.Value(historyResultKey{}).(*historyResultState)
	if history != nil {
		history.stage, history.class = "storage", "storage"
	}
	now := p.clock.Now().UTC()
	if fetched.Operator == "" {
		wrapped := fmt.Errorf("poll %s region %s: %w", sourceID, region.ID, fmt.Errorf("%w: operator outcome without operator identity", apperr.ErrSourceUnavailable))
		p.logOperatorFailure(region, fetched.Operator, selection, "validate", wrapped)
		return nil, &OperatorFailure{Source: sourceID, Region: region.ID, Role: selection.Role, ErrorClass: apperr.Class(apperr.ErrSourceUnavailable), Err: wrapped}, wrapped
	}
	previous, _, err := p.health.LoadSourceHealth(ctx, sourceID, region.ID, fetched.Operator)
	if err != nil {
		wrapped := markPersistenceFailure(fmt.Errorf("load health for %s/%s: %w", region.ID, fetched.Operator, err))
		p.logStorageFault(ctx, region, fetched.Operator, selection, "health", "query", wrapped)
		return nil, &OperatorFailure{Source: sourceID, Region: region.ID, Operator: fetched.Operator, Role: selection.Role, ErrorClass: apperr.Class(err), Err: wrapped}, wrapped
	}
	if history != nil {
		history.stage, history.class = "fetch", "unknown"
	}
	if fetched.Err != nil {
		if history != nil {
			switch {
			case errors.Is(fetched.Err, miyinvertor.ErrPageTooLarge):
				history.stage, history.class = "fetch", "capacity"
			default:
				var capacity interface{ CapacityFailure() bool }
				if errors.As(fetched.Err, &capacity) && capacity.CapacityFailure() {
					history.stage, history.class = "fetch", "capacity"
				}
			}
			switch {
			case errors.Is(fetched.Err, apperr.ErrPayloadIncompatible):
				history.parse, history.stage, history.class = "rejected", "validation", "validation"
			}
		}
		cause := p.joinIndependentCatalogueEvidence(ctx, selection, region, fetched.Operator, now, fetched.Err)
		return p.recordFailure(ctx, region, fetched, selection, previous, cause, now, fallbackReason)
	}

	if history != nil {
		history.parse, history.stage, history.class = "rejected", "validation", "validation"
	}
	payload := fetched.Payload
	if payload.Source != sourceID || payload.Region != region.ID {
		cause := fmt.Errorf("%w: operator %s payload provenance %s/%s, want %s/%s", apperr.ErrPayloadIncompatible, fetched.Operator, payload.Source, payload.Region, sourceID, region.ID)
		cause = p.joinIndependentCatalogueEvidence(ctx, selection, region, fetched.Operator, now, cause)
		p.logOperatorFailure(region, fetched.Operator, selection, "provenance", cause)
		return p.recordFailure(ctx, region, fetched, selection, previous, cause, now, fallbackReason)
	}
	normalized, err := normalizePayload(payload, p.regions, selection.Role)
	if err != nil {
		cause := p.joinIndependentCatalogueEvidence(ctx, selection, region, fetched.Operator, now, err)
		p.logOperatorFailure(region, fetched.Operator, selection, operatorParseStage(err), cause)
		return p.recordFailure(ctx, region, fetched, selection, previous, cause, now, fallbackReason)
	}
	if normalized.Operator != fetched.Operator {
		cause := fmt.Errorf("%w: page operator %s does not match requested operator %s", apperr.ErrPayloadIncompatible, normalized.Operator, fetched.Operator)
		p.logOperatorFailure(region, fetched.Operator, selection, "provenance", cause)
		return p.recordFailure(ctx, region, fetched, selection, previous, cause, now, fallbackReason)
	}
	if history != nil {
		history.parse, history.stage, history.class = "accepted", "storage", "storage"
	}
	if normalized.Suspended {
		// The whole operator scope is unavailable: every queue-day snapshot
		// carries the reason so readers never see a bare unknown.
		for index := range normalized.Snapshots {
			normalized.Snapshots[index].UnavailableReason = "suspended"
		}
	}
	for index := range normalized.Snapshots {
		normalized.Snapshots[index].Provenance.Role = string(selection.Role)
	}
	// Apply snapshot observations before any catalogue clear can commit. A
	// snapshot observation failure still processes independent active/unknown
	// catalogue evidence, never clear, and joins both storage failures.
	applied, obsErr := p.applyObservations(ctx, normalized.Snapshots)
	if obsErr != nil {
		cause := obsErr
		if decision, evalErr := p.evaluateCatalogueEvidence(ctx, selection, region, fetched, normalized, now); evalErr != nil {
			cause = errors.Join(cause, fmt.Errorf("evaluate catalogue evidence after observation failure: %w", evalErr))
		} else if _, evidenceErr := p.recordCatalogueEvidenceOnly(ctx, decision, false); evidenceErr != nil {
			cause = errors.Join(cause, fmt.Errorf("record independent catalogue evidence: %w", evidenceErr))
		}
		p.logStorageFault(ctx, region, fetched.Operator, selection, "persist", "persist", cause)
		return p.recordFailure(ctx, region, fetched, selection, previous, cause, now, fallbackReason)
	}
	decision, err := p.evaluateCatalogueEvidence(ctx, selection, region, fetched, normalized, now)
	if err != nil {
		p.logStorageFault(ctx, region, fetched.Operator, selection, "persist", "persist", err)
		return p.recordFailure(ctx, region, fetched, selection, previous, err, now, fallbackReason)
	}
	if len(normalized.Snapshots) == 0 {
		// A payload that yields no queue/day snapshot is an unusable outcome,
		// not a successful empty publication: the round may consult a
		// configured fallback and must not refresh success health.
		cause := fmt.Errorf("%w: payload produced no operator snapshots", apperr.ErrSourceUnavailable)
		if _, evidenceErr := p.recordCatalogueEvidenceOnly(ctx, decision, false); evidenceErr != nil {
			cause = errors.Join(cause, fmt.Errorf("record independent catalogue evidence: %w", evidenceErr))
		}
		p.logOperatorFailure(region, fetched.Operator, selection, "validate", cause)
		return p.recordFailure(ctx, region, fetched, selection, previous, cause, now, fallbackReason)
	}
	freshness := ranok.Freshness{Now: now, LastSuccessAt: now, HasLastSuccess: true, Thresholds: p.thresholds}
	snapshots := freshness.ApplyAll(applied)
	result := OperatorResult{
		Source:         sourceID,
		Region:         region.ID,
		Operator:       fetched.Operator,
		OperatorName:   normalized.OperatorName,
		Role:           selection.Role,
		FetchedAt:      payload.FetchedAt.UTC(),
		PayloadVersion: normalized.StructureVersion,
		Snapshots:      snapshots,
		MappingGaps:    normalized.MappingGaps,
		Suspended:      normalized.Suspended,
		Diagnostics:    normalized.Diagnostics,
		CacheMaxAge:    payload.CacheMaxAge,
		HasCacheMaxAge: payload.HasCacheMaxAge,
	}
	usableToday := !normalized.Suspended && operatorResultQualifiesToday(result, now)
	var catalogueHistory *historyResultState
	evidenceStaged := false
	if decision == nil && usableToday {
		if stage, ok := ctx.Value(independentEvidenceStageKey{}).(*independentEvidenceStage); ok && selection.Source.ID() != offenergy.SourceID {
			staged, stageHistory, stageErr := stage.collect(ctx)
			if stageErr != nil {
				wrapped := fmt.Errorf("poll %s operator %s independent emergency evidence: %w", offenergy.SourceID, fetched.Operator, stageErr)
				wrapped = errors.Join(errIndependentEvidenceStage, wrapped)
				if apperr.Class(stageErr) == "internal" {
					p.logStorageFault(ctx, region, fetched.Operator, selection, "persist", "persist", wrapped)
				}
				return p.recordFailure(ctx, region, fetched, selection, previous, wrapped, now, fallbackReason)
			}
			decision = staged
			catalogueHistory = stageHistory
			evidenceStaged = true
		}
	}
	finishCatalogueHistory := func(confirmed bool) {
		if catalogueHistory == nil {
			return
		}
		if confirmed && p.emergency != nil {
			catalogueHistory.finalizeCatalogue(ctx)
			return
		}
		catalogueHistory.finish(ctx)
	}
	// Clear evidence is only valid together with an accepted usable today
	// schedule. Without one (stale, unpublished, unknown, or suspended) the
	// observed clear catalogues must not stage a durable clear or report clear
	// health, but their first-observation records were persisted before the
	// recovery gate so a later refetch cannot present the same stale content
	// as newly observed. Active and unknown evidence stay independently
	// persistable.
	if decision != nil && decision.verdict == offenergy.EvidenceClear && !usableToday {
		decision = nil
	}
	var catalogueHealth *catalogueEvidence
	if decision != nil {
		observed := *decision.health
		catalogueHealth = &observed
	}
	health := operatorHealth(previous, sourceID, region, fetched, now, normalized.StructureVersion, normalized.MappingGaps, allStale(snapshots), normalized.Suspended, selection.Role, fallbackReason, catalogueHealth)
	result.Health = health

	if p.commit != nil {
		var publications []store.DNEMPublication
		if sourceID == miyinvertor.SourceID && region.ID == "dnipro" && fetched.Operator == "dnem" {
			seen := make(map[model.QueueKey]bool)
			publication := store.DNEMPublication{Source: string(sourceID), Region: string(region.ID), Operator: string(fetched.Operator), Digest: fmt.Sprintf("%x", sha256.Sum256(payload.Body)), FetchedAt: payload.FetchedAt}
			for _, snapshot := range snapshots {
				if !seen[snapshot.Queue] {
					seen[snapshot.Queue] = true
					publication.QueueIDs = append(publication.QueueIDs, string(snapshot.Queue))
				}
			}
			publications = append(publications, publication)
		}
		if history != nil {
			history.commit, history.stage, history.class = "unknown", "commit", "storage"
		}
		var changed bool
		var revisions []store.PublicationRevision
		var staged *stagedCatalogueEvidence
		if decision != nil && decision.verdict == offenergy.EvidenceClear {
			staged = decision
		}
		result.restagePublications = publications
		result.restageEvidence = staged
		// Every selected result stages snapshots, publication identities and
		// clear first-observation identities without health. A nil staged clear
		// is a normal successful round, not permission to persist success
		// health before the exact authority transaction adopts it.
		evidenceCommit, ok := p.commit.(operatorRoundEvidenceCommit)
		if !ok {
			err = fmt.Errorf("selected operator round requires staged evidence commit")
		} else {
			changed, revisions, err = evidenceCommit.SaveOperatorRoundWithEvidence(ctx, snapshots, staged, publications...)
		}
		// Active and unknown evidence is an independent safety input and stays
		// durable even when this schedule is not accepted. A clear is only
		// written with the accepted usable schedule and authority below.
		published := false
		if err == nil && decision != nil && p.emergency != nil && decision.verdict != offenergy.EvidenceClear {
			persisted, evidenceErr := p.recordCatalogueEvidenceOnly(ctx, decision, false)
			if evidenceErr != nil {
				err = fmt.Errorf("record emergency evidence: %w", evidenceErr)
			} else if persisted != nil {
				health.EmergencyState = persisted.EmergencyState
				result.Health = health
			}
			published = true
		}
		if err != nil {
			wrapped := markPersistenceFailure(fmt.Errorf("save round for %s/%s: %w", region.ID, fetched.Operator, err))
			historyConfirmed := false
			if decision != nil && p.emergency != nil && decision.verdict != offenergy.EvidenceClear {
				if _, evidenceErr := p.recordCatalogueEvidenceOnly(ctx, decision, false); evidenceErr != nil {
					wrapped = errors.Join(wrapped, fmt.Errorf("record independent catalogue evidence: %w", evidenceErr))
				} else {
					historyConfirmed = true
				}
			}
			finishCatalogueHistory(historyConfirmed)
			if evidenceStaged {
				wrapped = errors.Join(errIndependentEvidenceStage, wrapped)
			}
			p.logStorageFault(ctx, region, fetched.Operator, selection, "commit", "commit", wrapped)
			return p.recordFailure(ctx, region, fetched, selection, previous, wrapped, now, fallbackReason)
		}
		finishCatalogueHistory(p.emergency != nil && decision != nil)
		if decision != nil && !published && decision.verdict != offenergy.EvidenceClear {
			if finalHealth := p.publishCatalogueEvidence(decision, nil); finalHealth != nil {
				health.EmergencyState = finalHealth.EmergencyState
				result.Health = health
			}
		}
		// The selected health is always deferred, including normal success and
		// explicit suspension with no emergency evidence at all. Only a clear
		// is conditional on the accepted usable-today schedule.
		deferred := &deferredObservationEffects{health: &health, previous: previous, selection: selection}
		if staged != nil && usableToday {
			deferred.clear = staged
		}
		result.deferred = deferred
		if history != nil {
			historyChanged := false
			for _, revision := range revisions {
				historyChanged = historyChanged || revision.Appended
			}
			history.group.accept(ctx, history.id, historyChanged, revisions...)
			history.commit = "confirmed"
		}
		result.Revisions = revisions
		p.emitContentChange(changed, sourceID, region, fetched.Operator, selection)
		if changed && p.logger != nil && p.logger.Enabled(ctx, slog.LevelDebug) {
			for _, snapshot := range snapshots {
				logging.EmitContext(ctx, p.logger, slog.LevelDebug, logging.MsgScheduleRevision,
					logging.Component("poller"), logging.Stage("commit"), logging.CanonicalRevision(snapshot.Provenance.Digest),
					logging.Source(string(snapshot.Source)), logging.Region(string(snapshot.Region)),
					logging.Operator(string(snapshot.Operator)), logging.Queue(string(snapshot.Queue)), logging.DateLabel(snapshot.DateLabel))
			}
		}
	} else {
		if history != nil {
			history.commit, history.stage, history.class = "unknown", "commit", "storage"
		}
		if err := p.sink.SaveSnapshots(ctx, snapshots); err != nil {
			wrapped := markPersistenceFailure(fmt.Errorf("save snapshots for %s/%s: %w", region.ID, fetched.Operator, err))
			finishCatalogueHistory(false)
			if evidenceStaged {
				wrapped = errors.Join(errIndependentEvidenceStage, wrapped)
			}
			p.logStorageFault(ctx, region, fetched.Operator, selection, "persist", "persist", wrapped)
			return p.recordFailure(ctx, region, fetched, selection, previous, wrapped, now, fallbackReason)
		}
		published := false
		if decision != nil && p.emergency != nil {
			persisted, evidenceErr := p.recordCatalogueEvidenceOnly(ctx, decision, usableToday)
			if evidenceErr != nil {
				wrapped := fmt.Errorf("record emergency evidence for %s/%s: %w", region.ID, fetched.Operator, evidenceErr)
				finishCatalogueHistory(false)
				if evidenceStaged {
					wrapped = errors.Join(errIndependentEvidenceStage, wrapped)
				}
				p.logStorageFault(ctx, region, fetched.Operator, selection, "persist", "persist", wrapped)
				return p.recordFailure(ctx, region, fetched, selection, previous, wrapped, now, fallbackReason)
			}
			if persisted != nil {
				health.EmergencyState = persisted.EmergencyState
				result.Health = health
			}
			published = true
		}
		finishCatalogueHistory(p.emergency != nil && decision != nil)
		if err := p.health.SaveSourceHealth(ctx, health); err != nil {
			wrapped := markPersistenceFailure(fmt.Errorf("save health for %s/%s: %w", region.ID, fetched.Operator, err))
			if evidenceStaged {
				wrapped = errors.Join(errIndependentEvidenceStage, wrapped)
			}
			p.logStorageFault(ctx, region, fetched.Operator, selection, "health", "persist", wrapped)
			return nil, &OperatorFailure{Source: sourceID, Region: region.ID, Operator: fetched.Operator, Role: selection.Role, ErrorClass: apperr.Class(err), Err: wrapped, Health: health}, wrapped
		}
		if decision != nil && !published {
			p.publishCatalogueEvidence(decision, nil)
		}
		p.emitHealthTransition(ctx, previous, health, selection)
	}
	return &result, nil, nil
}

// operatorParseStage names the bounded stage where a normalized payload
// failure was detected. A structural incompatibility is a parse failure and a
// semantic rejection is a validation failure; anything else stays inside
// normalization.
func operatorParseStage(err error) string {
	switch apperr.Class(err) {
	case "payload_incompatible":
		return "parse"
	case "validation", "unknown_schedule", "unmapped_queue", "not_published", "region_unsupported":
		return "validate"
	default:
		return "normalize"
	}
}

// logOperatorFailure writes one operator-scoped record for a parse,
// provenance, normalization, or validation failure detected after the shared
// request succeeded. The shared request failure itself is owned by the source
// registry and is never repeated here.
func (p *miyinvertorPoller) logOperatorFailure(region source.Region, operator model.OperatorID, selection source.OperatorSelection, stage string, cause error) {
	logging.Emit(p.logger, slog.LevelWarn, logging.MsgSourceOperatorFailed,
		logging.Component(logging.ComponentPoller),
		logging.Stage(stage),
		logging.Source(string(selection.Source.ID())),
		logging.Region(string(region.ID)),
		logging.Operator(string(operator)),
		logging.Role(string(selection.Role)),
		logging.ErrorClass(apperr.Class(cause)),
	)
}

// logStorageFault writes one storage-fault record owned by the operator's
// persistence boundary. It carries no payload, SQL, or DSN text.
func (p *miyinvertorPoller) logStorageFault(ctx context.Context, region source.Region, operator model.OperatorID, selection source.OperatorSelection, stage, operation string, cause error) {
	logging.EmitContext(ctx, p.logger, slog.LevelError, logging.MsgInternalStorageFault,
		logging.Component(logging.ComponentPoller),
		logging.Stage(stage),
		logging.Operation(operation),
		logging.Source(string(selection.Source.ID())),
		logging.Region(string(region.ID)),
		logging.Operator(string(operator)),
		logging.Role(string(selection.Role)),
		logging.Reason("storage_fault"),
		logging.ErrorClass(apperr.Class(cause)),
	)
}

// emitContentChange writes one info record after a committed round whose
// durable snapshot content differs from the prior committed revision. An
// unchanged refresh or a health-only write reports no change and stays quiet.
func (p *miyinvertorPoller) emitContentChange(changed bool, sourceID model.SourceID, region source.Region, operator model.OperatorID, selection source.OperatorSelection) {
	change := logging.NoOp
	if changed {
		change = logging.Changed
	}
	logging.EmitChange(p.logger, change, slog.LevelInfo, logging.MsgContentChanged,
		logging.Component(logging.ComponentPoller),
		logging.Stage("commit"),
		logging.Source(string(sourceID)),
		logging.Region(string(region.ID)),
		logging.Operator(string(operator)),
		logging.Role(string(selection.Role)),
	)
}

// healthVerdict is the bounded usability category of a committed health row.
// A stale, failed, suspended, or incompatible row is not usable; only a row
// with no recorded failure and no staleness is usable.
type healthVerdict int

const (
	healthUsable healthVerdict = iota
	healthFailed
	healthSuspended
	healthStale
	healthIncompatible
)

func healthVerdictOf(health model.SourceHealth) healthVerdict {
	switch {
	case health.UnavailableReason == "suspended":
		return healthSuspended
	case health.Incompatible:
		return healthIncompatible
	case health.Stale:
		return healthStale
	case health.ConsecutiveFailures > 0 || health.ErrorClass != "":
		return healthFailed
	default:
		return healthUsable
	}
}

// emitHealthTransition reports one committed transition from a usable health
// row to a failed, suspended, stale, or incompatible one, and one recovery
// back to usable. A repeated unusable or unchanged usable refresh writes
// nothing, so per-round failures are not duplicated.
func (p *miyinvertorPoller) emitHealthTransition(ctx context.Context, previous, health model.SourceHealth, selection source.OperatorSelection) {
	from := healthVerdictOf(previous)
	to := healthVerdictOf(health)
	if from == to || (from != healthUsable && to != healthUsable) {
		return
	}
	fields := []logging.Field{
		logging.Component(logging.ComponentPoller),
		logging.Stage("health"),
		logging.Source(string(health.Source)),
		logging.Region(string(health.Region)),
		logging.Operator(string(health.Operator)),
		logging.Role(string(selection.Role)),
	}
	if to != healthUsable {
		level := slog.LevelError
		reason := "source_unavailable"
		switch to {
		case healthSuspended:
			reason = "suspended"
		case healthIncompatible:
			reason = "incompatible"
		case healthStale:
			reason = "stale"
			level = slog.LevelWarn
		}
		fields = append(fields, logging.Reason(reason))
		if health.ErrorClass != "" {
			fields = append(fields, logging.ErrorClass(health.ErrorClass))
		}
		logging.EmitContext(ctx, p.logger, level, logging.MsgHealthTransition, fields...)
		return
	}
	logging.EmitContext(ctx, p.logger, slog.LevelInfo, logging.MsgHealthRecovered, fields...)
}

// normalizedPayload is the common shape of both source adapters.
type normalizedPayload struct {
	Operator         model.OperatorID
	OperatorName     string
	StructureVersion string
	Snapshots        []model.Snapshot
	MappingGaps      []string
	Suspended        bool
	GAV              offenergy.Catalogue
	SGAV             offenergy.Catalogue
	Diagnostics      []string
}

func normalizePayload(payload source.RawPayload, regions *source.RegionRegistry, role source.OperatorRole) (normalizedPayload, error) {
	switch payload.Source {
	case offenergy.SourceID:
		result, err := offenergy.Normalize(payload, regions, offenergy.Role(role))
		if err != nil {
			return normalizedPayload{}, err
		}
		return normalizedPayload{
			Operator:         result.Operator,
			OperatorName:     result.OperatorName,
			StructureVersion: result.StructureVersion,
			Snapshots:        result.Snapshots,
			MappingGaps:      result.MappingGaps,
			Diagnostics:      result.Diagnostics,
			GAV:              result.GAV,
			SGAV:             result.SGAV,
		}, nil
	case miyinvertor.SourceID:
		result, err := miyinvertor.Normalize(payload, regions)
		if err != nil {
			return normalizedPayload{}, err
		}
		return normalizedPayload{
			Operator:         result.Operator,
			OperatorName:     result.OperatorName,
			StructureVersion: result.StructureVersion,
			Snapshots:        result.Snapshots,
			MappingGaps:      result.MappingGaps,
			Suspended:        result.Suspended,
			Diagnostics:      result.Diagnostics,
		}, nil
	default:
		return normalizedPayload{}, fmt.Errorf("%w: unsupported source %s", apperr.ErrPayloadIncompatible, payload.Source)
	}
}

func (p *miyinvertorPoller) recordFailure(ctx context.Context, region source.Region, fetched source.OperatorFetch, selection source.OperatorSelection, previous model.SourceHealth, cause error, now time.Time, fallbackReason string) (*OperatorResult, *OperatorFailure, error) {
	health := operatorFailureHealth(previous, selection.Source.ID(), region, fetched.Operator, cause, now, p.thresholds)
	health.Role = string(selection.Role)
	health.FallbackReason = fallbackReason
	wrapped := fmt.Errorf("poll %s operator %s: %w", selection.Source.ID(), fetched.Operator, cause)
	failure := &OperatorFailure{Source: selection.Source.ID(), Region: region.ID, Operator: fetched.Operator, Role: selection.Role, ErrorClass: apperr.Class(cause), Err: wrapped, Health: health}

	if errors.Is(cause, context.Canceled) && ctx.Err() != nil {
		// Shutdown is expected, not a source failure: report it without
		// persisting a failure counter.
		return nil, failure, wrapped
	}
	if err := p.health.SaveSourceHealth(ctx, health); err != nil {
		joined := markPersistenceFailure(errors.Join(wrapped, fmt.Errorf("save failed health for %s/%s: %w", region.ID, fetched.Operator, err)))
		p.logStorageFault(ctx, region, fetched.Operator, selection, "health", "persist", err)
		failure.Err = joined
		return nil, failure, joined
	}
	p.emitHealthTransition(ctx, previous, health, selection)
	return nil, failure, wrapped
}

// applyObservations stamps each snapshot with the first observation of its
// digest within the source and operator scope. Unchanged content keeps its
// original observation time, so an unchanged refetch never looks newer.
func (p *miyinvertorPoller) applyObservations(ctx context.Context, snapshots []model.Snapshot) ([]model.Snapshot, error) {
	applied := make([]model.Snapshot, len(snapshots))
	copy(applied, snapshots)
	for index := range applied {
		snapshot := &applied[index]
		key := observationKey{
			Source:    snapshot.Source,
			Region:    snapshot.Region,
			Operator:  snapshot.Operator,
			Queue:     snapshot.Queue,
			DateLabel: snapshot.DateLabel,
		}
		first := snapshot.Provenance.FetchedAt
		identity := appliedObservationIdentity{key: key, digest: snapshot.Provenance.Digest}
		gate, _ := ctx.Value(emergencyRecoveryGateKey{}).(*emergencyRecoveryGate)
		if cached, ok := gate.cachedObservation(identity); ok {
			snapshot.Provenance.FirstObservedAt = cached
			continue
		}
		if p.observations != nil {
			prior, found, err := p.observations.Observation(ctx, key, snapshot.Provenance.Digest)
			if err != nil {
				return nil, markPersistenceFailure(fmt.Errorf("read observation for %s/%s/%s: %w", snapshot.Operator, snapshot.Queue, snapshot.DateLabel, err))
			}
			if found && !prior.FirstObservedAt.IsZero() {
				first = prior.FirstObservedAt
			} else if err := p.observations.SaveObservation(ctx, observation{Key: key, Digest: snapshot.Provenance.Digest, FirstObservedAt: first}); err != nil {
				return nil, markPersistenceFailure(fmt.Errorf("record observation for %s/%s/%s: %w", snapshot.Operator, snapshot.Queue, snapshot.DateLabel, err))
			}
		}
		gate.rememberObservation(identity, first)
		snapshot.Provenance.FirstObservedAt = first
	}
	return applied, nil
}

func allStale(snapshots []model.Snapshot) bool {
	if len(snapshots) == 0 {
		return true
	}
	for _, snapshot := range snapshots {
		if !snapshot.Stale {
			return false
		}
	}
	return true
}

// catalogueObservationKey is the durable identity of one catalogue digest
// within a source, selected role, region, and operator. The role is part of the
// key so a later role switch cannot inherit another role's observation age.
type catalogueObservationKey struct {
	Source   model.SourceID
	Role     string
	Region   model.RegionID
	Operator model.OperatorID
	Kind     string
	Digest   string
}

// catalogueEvidence is the source-local GAV/SGAV verdict recorded in health.
type catalogueEvidence struct {
	EmergencyState      string
	GAVState            string
	SGAVState           string
	GAVFetchedAt        time.Time
	GAVFirstObservedAt  time.Time
	SGAVFetchedAt       time.Time
	SGAVFirstObservedAt time.Time
}

// stagedCatalogueEvidence is the evaluated official Mykolaiv catalogue decision
// held until its owning transaction commits. It never persists a clear before
// the accepted schedule transaction succeeds.
type stagedCatalogueEvidence struct {
	verdict      offenergy.EvidenceState
	evidence     store.EmergencyEvidence
	observations []store.CatalogueObservation
	diagnostic   evidenceObservation
	health       *catalogueEvidence
}

// evaluateCatalogueEvidence evaluates the official Mykolaiv catalogues only and
// stages the resulting decision without persisting it. Other sources and
// regions have no catalogue evidence, so their previous health is preserved.
func (p *miyinvertorPoller) evaluateCatalogueEvidence(ctx context.Context, selection source.OperatorSelection, region source.Region, fetched source.OperatorFetch, payload normalizedPayload, now time.Time) (*stagedCatalogueEvidence, error) {
	sourceID := selection.Source.ID()
	if sourceID != offenergy.SourceID || region.ID != offenergy.Region || fetched.Operator != offenergy.Operator {
		return nil, nil
	}
	gav, err := p.applyCatalogueObservation(ctx, selection.Role, sourceID, region.ID, fetched.Operator, payload.GAV, now)
	if err != nil {
		return nil, err
	}
	sgav, err := p.applyCatalogueObservation(ctx, selection.Role, sourceID, region.ID, fetched.Operator, payload.SGAV, now)
	if err != nil {
		return nil, err
	}

	freshness := offenergy.Freshness{
		Now: now.UTC(),
		Thresholds: offenergy.Thresholds{
			FetchRecency:      p.thresholds.FetchRecency,
			MaxObservationAge: p.thresholds.MaxPublicationAge,
		},
	}
	verdict := offenergy.EvaluateEvidence(gav, sgav, freshness)
	if verdict.State == offenergy.EvidenceClear &&
		(catalogueObservationExpired(gav, now, p.thresholds.MaxPublicationAge) || catalogueObservationExpired(sgav, now, p.thresholds.MaxPublicationAge)) {
		// An unchanged clear catalogue whose first observation exceeds the
		// maximum publication age is stale evidence and must not clear an
		// episode simply because it was fetched again.
		if catalogueObservationExpired(gav, now, p.thresholds.MaxPublicationAge) {
			verdict.GAVState = offenergy.EvidenceUnknown
		}
		if catalogueObservationExpired(sgav, now, p.thresholds.MaxPublicationAge) {
			verdict.SGAVState = offenergy.EvidenceUnknown
		}
		verdict.State = offenergy.EvidenceUnknown
		verdict.Digest = ""
		verdict.Reason = "catalogue observation exceeds maximum publication age"
	}
	var observations []store.CatalogueObservation
	for _, catalogue := range []offenergy.Catalogue{gav, sgav} {
		if !credibleCatalogue(catalogue, now) {
			continue
		}
		observations = append(observations, store.CatalogueObservation{
			Source:     sourceID,
			Role:       string(selection.Role),
			Region:     region.ID,
			Operator:   fetched.Operator,
			Kind:       catalogue.Kind.Label(),
			Digest:     catalogue.Digest,
			ObservedAt: catalogue.FetchedAt.UTC(),
		})
	}
	if verdict.State == offenergy.EvidenceClear {
		// Persist the first-observation identity before any recovery gate or
		// suppressed-clear path can return. A clear transition may be dropped
		// because the GPV, schedule, or transaction is unusable, but its
		// original observation time must stay durable so an unchanged refetch
		// can never be re-aged into fresh clear evidence. A persistence
		// failure fails closed and stages nothing.
		if err := p.persistCatalogueObservations(ctx, observations); err != nil {
			return nil, err
		}
		if gate, _ := ctx.Value(emergencyRecoveryGateKey{}).(*emergencyRecoveryGate); gate != nil {
			if err := gate.allowClear(ctx); err != nil {
				return nil, fmt.Errorf("validate recovery GPV: %w", err)
			}
		}
	}
	evidence := &catalogueEvidence{
		EmergencyState: string(verdict.State),
		GAVState:       string(verdict.GAVState),
		SGAVState:      string(verdict.SGAVState),
	}
	if credibleCatalogue(gav, now) {
		evidence.GAVFetchedAt = gav.FetchedAt
		evidence.GAVFirstObservedAt = gav.FirstObservedAt
	}
	if credibleCatalogue(sgav, now) {
		evidence.SGAVFetchedAt = sgav.FetchedAt
		evidence.SGAVFirstObservedAt = sgav.FirstObservedAt
	}
	// The observed GAV/SGAV tuple carries only fixed codes and credible
	// instants. Catalogue problem text, row names, and payload labels are never
	// part of it, so a change in what the publisher said cannot leak.
	observedReason := "unresolved"
	switch {
	case verdict.State == offenergy.EvidenceActive:
		observedReason = "active"
	case verdict.State == offenergy.EvidenceClear:
		observedReason = "clear"
	case !gav.Valid:
		observedReason = "gav_invalid"
	case !sgav.Valid:
		observedReason = "sgav_invalid"
	case verdict.GAVState == offenergy.EvidenceUnknown:
		observedReason = "gav_stale"
	case verdict.SGAVState == offenergy.EvidenceUnknown:
		observedReason = "sgav_stale"
	}
	gavReason := "fresh_valid"
	if !gav.Valid {
		gavReason = "invalid"
	} else if verdict.GAVState == offenergy.EvidenceUnknown {
		gavReason = "stale"
	}
	sgavReason := "fresh_valid"
	if !sgav.Valid {
		sgavReason = "invalid"
	} else if verdict.SGAVState == offenergy.EvidenceUnknown {
		sgavReason = "stale"
	}
	observation := evidenceObservation{
		Source:         sourceID,
		Region:         region.ID,
		Operator:       fetched.Operator,
		ObservedState:  string(verdict.State),
		ObservedReason: observedReason,
		GAVState:       string(verdict.GAVState),
		SGAVState:      string(verdict.SGAVState),
		GAVReason:      gavReason,
		SGAVReason:     sgavReason,
		FetchRecency:   p.thresholds.FetchRecency,
		EvaluatedAt:    now.UTC(),
	}
	if credibleCatalogue(gav, now) {
		observation.GAVObservedAt = gav.FetchedAt
		observation.GAVHasObservedAt = true
	}
	if credibleCatalogue(sgav, now) {
		observation.SGAVObservedAt = sgav.FetchedAt
		observation.SGAVHasObservedAt = true
	}
	return &stagedCatalogueEvidence{
		verdict: verdict.State,
		evidence: store.EmergencyEvidence{
			Source:   sourceID,
			Region:   region.ID,
			Operator: fetched.Operator,
			GAV: store.EmergencyCatalogue{
				State:  store.EmergencyState(verdict.GAVState),
				Digest: catalogueStoreDigest(gav),
			},
			SGAV: store.EmergencyCatalogue{
				State:  store.EmergencyState(verdict.SGAVState),
				Digest: catalogueStoreDigest(sgav),
			},
			ObservedAt: now.UTC(),
		},
		observations: observations,
		diagnostic:   observation,
		health:       evidence,
	}, nil
}

// recordCatalogueEvidenceOnly persists one evidence decision outside an
// accepted schedule transaction. Clear is written only when the caller has
// already committed a usable schedule and explicitly allows it; active and
// unknown evidence remain independent. Diagnostics publish only after a
// successful durable write.
func (p *miyinvertorPoller) recordCatalogueEvidenceOnly(ctx context.Context, decision *stagedCatalogueEvidence, allowClear bool) (*catalogueEvidence, error) {
	if decision == nil {
		return nil, nil
	}
	if decision.verdict == offenergy.EvidenceClear && !allowClear {
		return nil, nil
	}
	if p.emergency == nil {
		return p.publishCatalogueEvidence(decision, nil), nil
	}
	episode, err := p.emergency.RecordCatalogueEvidence(ctx, decision.observations, decision.evidence)
	if err != nil {
		return nil, markPersistenceFailure(fmt.Errorf("record emergency evidence: %w", err))
	}
	return p.publishCatalogueEvidence(decision, &episode), nil
}

// publishCatalogueEvidence emits diagnostics and returns the effective health
// evidence after a successful durable transition. A nil episode means no
// recorder was configured and the observed state is reported without a
// retained-state claim.
func (p *miyinvertorPoller) publishCatalogueEvidence(decision *stagedCatalogueEvidence, episode *store.EmergencyEpisode) *catalogueEvidence {
	if decision == nil {
		return nil
	}
	health := *decision.health
	observation := decision.diagnostic
	if episode != nil {
		health.EmergencyState = string(episode.State)
		observation.RetainedKnown = true
		observation.RetainedState = string(episode.State)
	}
	p.diagnostics.Evidence(observation)
	return &health
}

// credibleCatalogue reports whether a catalogue carries valid content and a
// fetch instant that can be believed at now. A zero or future fetch instant is
// not a successful observation, so it must never refresh catalogue recency or
// clear an emergency.
func credibleCatalogue(catalogue offenergy.Catalogue, now time.Time) bool {
	return catalogue.Valid && !catalogue.FetchedAt.IsZero() && !catalogue.FetchedAt.After(now)
}

// joinIndependentCatalogueEvidence records catalogue evidence on the
// independent path and joins any write failure with the original cause. The
// original error stays discoverable through errors.Is while the failure is
// still reported to the caller.
func (p *miyinvertorPoller) joinIndependentCatalogueEvidence(ctx context.Context, selection source.OperatorSelection, region source.Region, operator model.OperatorID, now time.Time, cause error) error {
	if err := p.recordIndependentCatalogueEvidence(ctx, selection, region, operator, now, cause, false); err != nil {
		return errors.Join(cause, err)
	}
	return cause
}

// stageIndependentCatalogueEvidence fetches and evaluates the official GAV/SGAV
// catalogues without persisting active/unknown transitions, so the caller can
// commit them atomically with an accepted non-official schedule. Clear
// observation identities are still persisted before the recovery gate, while
// any transaction failure leaves the prior episode and schedule untouched.
func (p *miyinvertorPoller) stageIndependentCatalogueEvidence(ctx context.Context, selection source.OperatorSelection, region source.Region, operator model.OperatorID) (*stagedCatalogueEvidence, *historyResultState, error) {
	client, ok := selection.Source.(officialEvidenceSource)
	if !ok || selection.Source.ID() != offenergy.SourceID || region.ID != offenergy.Region || operator != offenergy.Operator {
		return nil, nil, nil
	}
	var history *historyResultState
	if p.historyDB != nil {
		group := newHistoryGroup(p.historyDB, p.logger)
		ctx = source.WithAttemptRecorder(ctx, group)
		history = &historyResultState{group: group, parse: "catalogue_only", commit: "unattempted", stage: "fetch", class: "unknown"}
	}
	gav, sgav, err := client.FetchEvidence(ctx)
	if history != nil {
		history.id = history.group.beginResult(ctx, string(selection.Source.ID()), string(region.ID), string(operator), true)
		if history.id != "" {
			history.group.seal(ctx, 1)
		}
	}
	if err != nil {
		if history != nil {
			history.finish(ctx)
		}
		return nil, nil, fmt.Errorf("fetch independent catalogue evidence: %w", err)
	}
	if history != nil && p.emergency != nil {
		history.commit, history.stage, history.class = "unknown", "commit", "storage"
	}
	observedAt := p.clock.Now().UTC()
	decision, err := p.evaluateCatalogueEvidence(ctx, selection, region, source.OperatorFetch{Operator: operator}, normalizedPayload{GAV: gav, SGAV: sgav}, observedAt)
	if err != nil {
		if history != nil {
			history.finish(ctx)
		}
		return nil, nil, fmt.Errorf("record independent catalogue evidence: %w", err)
	}
	return decision, history, nil
}

// recordIndependentCatalogueEvidence records GAV/SGAV evidence even when the
// primary's schedule payload is unusable, so an active regional emergency is
// never hidden by an unrelated transport/validation failure. A failure to
// record it is returned rather than swallowed.
func (p *miyinvertorPoller) recordIndependentCatalogueEvidence(ctx context.Context, selection source.OperatorSelection, region source.Region, operator model.OperatorID, now time.Time, cause error, allowClear bool) error {
	client, ok := selection.Source.(officialEvidenceSource)
	if !ok || selection.Source.ID() != offenergy.SourceID || region.ID != offenergy.Region || operator != offenergy.Operator {
		return nil
	}
	// The caller captured now before the catalogues were fetched, so their
	// FetchedAt can be later than it. Evaluate and record them against a fresh
	// instant taken once the catalogue data is available; otherwise a genuine
	// fetch looks future-dated and the evidence is wrongly rejected as unknown.
	var partial *offenergy.PartialBundleError
	if errors.As(cause, &partial) && (partial.GAV.Valid || partial.SGAV.Valid || partial.GAV.Kind != 0 || partial.SGAV.Kind != 0) {
		// The bundle already fetched both catalogue endpoints for this round.
		// Reuse whatever evidence they produced, including invalid catalogues
		// that must fail closed, instead of issuing duplicate catalogue fetches.
		history, _ := ctx.Value(catalogueHistoryResultKey{}).(*historyResultState)
		if history != nil && p.emergency != nil {
			history.commit, history.stage = "unknown", "commit"
		}
		observedAt := p.clock.Now().UTC()
		decision, err := p.evaluateCatalogueEvidence(ctx, selection, region, source.OperatorFetch{Operator: operator}, normalizedPayload{GAV: partial.GAV, SGAV: partial.SGAV}, observedAt)
		if err != nil {
			return fmt.Errorf("record independent catalogue evidence: %w", err)
		}
		if decision != nil && decision.verdict == offenergy.EvidenceClear && !allowClear {
			if stage, ok := ctx.Value(independentEvidenceStageKey{}).(*independentEvidenceStage); ok && stage != nil {
				stage.pendingClear = decision
			}
		}
		if _, err := p.recordCatalogueEvidenceOnly(ctx, decision, allowClear); err != nil {
			return fmt.Errorf("record independent catalogue evidence: %w", err)
		}
		if history != nil && p.emergency != nil {
			history.finalizeCatalogue(ctx)
		}
		return nil
	}
	var history *historyResultState
	if p.historyDB != nil {
		group := newHistoryGroup(p.historyDB, p.logger)
		ctx = source.WithAttemptRecorder(ctx, group)
		history = &historyResultState{group: group, parse: "catalogue_only", commit: "unattempted", stage: "fetch", class: "unknown"}
	}
	gav, sgav, err := client.FetchEvidence(ctx)
	if history != nil {
		history.id = history.group.beginResult(ctx, string(selection.Source.ID()), string(region.ID), string(operator), true)
		if history.id != "" {
			history.group.seal(ctx, 1)
		}
		defer history.finish(ctx)
	}
	if err != nil {
		return fmt.Errorf("fetch independent catalogue evidence: %w", err)
	}
	if history != nil && p.emergency != nil {
		history.commit, history.stage, history.class = "unknown", "commit", "storage"
	}
	observedAt := p.clock.Now().UTC()
	decision, err := p.evaluateCatalogueEvidence(ctx, selection, region, source.OperatorFetch{Operator: operator}, normalizedPayload{GAV: gav, SGAV: sgav}, observedAt)
	if err != nil {
		return fmt.Errorf("record independent catalogue evidence: %w", err)
	}
	if _, err := p.recordCatalogueEvidenceOnly(ctx, decision, allowClear); err != nil {
		return fmt.Errorf("record independent catalogue evidence: %w", err)
	}
	if history != nil && p.emergency != nil {
		history.finalizeCatalogue(ctx)
	}
	return nil
}

// catalogueObservationExpired reports whether a catalogue's durable first
// observation is older than the configured maximum publication age.
func catalogueObservationExpired(catalogue offenergy.Catalogue, now time.Time, maxAge time.Duration) bool {
	if maxAge <= 0 || catalogue.FirstObservedAt.IsZero() {
		return false
	}
	return now.UTC().Sub(catalogue.FirstObservedAt.UTC()) > maxAge
}

// persistCatalogueObservations records the first observation of credible
// catalogue identities without staging any emergency evidence transition.
func (p *miyinvertorPoller) persistCatalogueObservations(ctx context.Context, observations []store.CatalogueObservation) error {
	if p.catalogues == nil || p.emergency == nil {
		return nil
	}
	for _, observation := range observations {
		key := catalogueObservationKey{
			Source:   observation.Source,
			Role:     observation.Role,
			Region:   observation.Region,
			Operator: observation.Operator,
			Kind:     observation.Kind,
			Digest:   observation.Digest,
		}
		if err := p.catalogues.SaveCatalogueObservation(ctx, key, observation.Digest, observation.ObservedAt.UTC()); err != nil {
			return markPersistenceFailure(fmt.Errorf("record catalogue observation: %w", err))
		}
	}
	return nil
}

// applyCatalogueObservation stamps a credible valid catalogue with the first
// observation of its digest. An invalid catalogue, or a valid one whose fetch
// instant is zero or in the future, has no successful observation and keeps the
// previously recorded times.
func (p *miyinvertorPoller) applyCatalogueObservation(ctx context.Context, role source.OperatorRole, sourceID model.SourceID, region model.RegionID, operator model.OperatorID, catalogue offenergy.Catalogue, now time.Time) (offenergy.Catalogue, error) {
	if !credibleCatalogue(catalogue, now) {
		return catalogue, nil
	}
	first := catalogue.FetchedAt.UTC()
	if p.catalogues != nil {
		key := catalogueObservationKey{
			Source:   sourceID,
			Role:     string(role),
			Region:   region,
			Operator: operator,
			Kind:     catalogue.Kind.Label(),
			Digest:   catalogue.Digest,
		}
		prior, found, err := p.catalogues.CatalogueObservation(ctx, key, catalogue.Digest)
		if err != nil {
			return offenergy.Catalogue{}, markPersistenceFailure(fmt.Errorf("read %s observation: %w", catalogue.Kind.Label(), err))
		}
		if found && !prior.IsZero() {
			first = prior.UTC()
		} else if p.emergency == nil {
			if err := p.catalogues.SaveCatalogueObservation(ctx, key, catalogue.Digest, first); err != nil {
				return offenergy.Catalogue{}, markPersistenceFailure(fmt.Errorf("record catalogue observation: %w", err))
			}
		}
	}
	catalogue.FirstObservedAt = first
	return catalogue, nil
}

// catalogueStoreDigest supplies a stable identity for fail-closed evidence.
// An invalid catalogue has no content digest, so its kind and problem form one.
func catalogueStoreDigest(catalogue offenergy.Catalogue) string {
	if catalogue.Digest != "" {
		return catalogue.Digest
	}
	problem := catalogue.Problem
	if problem == "" {
		problem = "missing"
	}
	return fmt.Sprintf("%s:invalid:%s", catalogue.Kind.Label(), problem)
}
func operatorHealth(previous model.SourceHealth, sourceID model.SourceID, region source.Region, fetched source.OperatorFetch, at time.Time, payloadVersion string, gaps []string, stale, suspended bool, role source.OperatorRole, fallbackReason string, catalogue *catalogueEvidence) model.SourceHealth {
	health := model.SourceHealth{
		Source:              sourceID,
		Region:              region.ID,
		Operator:            fetched.Operator,
		Role:                string(role),
		FallbackReason:      fallbackReason,
		LastSuccessAt:       at.UTC(),
		ConsecutiveFailures: 0,
		ErrorClass:          "",
		PayloadVersion:      payloadVersion,
		Declared:            true,
		Enabled:             region.Enabled,
		MappingGaps:         append([]string(nil), gaps...),
		Stale:               stale,
		IncompatibleCount:   previous.IncompatibleCount,
		EmergencyState:      previous.EmergencyState,
		GAVState:            previous.GAVState,
		SGAVState:           previous.SGAVState,
		GAVFetchedAt:        previous.GAVFetchedAt,
		GAVFirstObservedAt:  previous.GAVFirstObservedAt,
		SGAVFetchedAt:       previous.SGAVFetchedAt,
		SGAVFirstObservedAt: previous.SGAVFirstObservedAt,
	}
	if suspended {
		health.UnavailableReason = "suspended"
	}
	if catalogue != nil {
		health.EmergencyState = catalogue.EmergencyState
		health.GAVState = catalogue.GAVState
		health.SGAVState = catalogue.SGAVState
		if !catalogue.GAVFetchedAt.IsZero() {
			health.GAVFetchedAt = catalogue.GAVFetchedAt
			health.GAVFirstObservedAt = catalogue.GAVFirstObservedAt
		}
		if !catalogue.SGAVFetchedAt.IsZero() {
			health.SGAVFetchedAt = catalogue.SGAVFetchedAt
			health.SGAVFirstObservedAt = catalogue.SGAVFirstObservedAt
		}
	}
	return health
}

func operatorFailureHealth(previous model.SourceHealth, sourceID model.SourceID, region source.Region, operator model.OperatorID, err error, now time.Time, thresholds ranok.Thresholds) model.SourceHealth {
	previous.Source = sourceID
	previous.Region = region.ID
	previous.Operator = operator
	previous.Declared = true
	previous.Enabled = region.Enabled
	previous.ConsecutiveFailures++
	previous.ErrorClass = apperr.Class(err)
	if errors.Is(err, apperr.ErrPayloadIncompatible) {
		previous.Incompatible = true
		previous.IncompatibleCount++
		// The source stopped producing a payload this adapter can parse, so
		// the operator's earlier snapshots must not stay usable merely because
		// their last success is recent. Recovery requires a new valid payload.
		previous.Stale = true
	}
	// A rejected payload carries the mapping gaps observed on the same page;
	// record them even though no snapshot was stored. Failures without such
	// evidence keep the previously recorded gaps.
	if gaps := miyinvertor.MappingGapsForError(err); len(gaps) > 0 {
		previous.MappingGaps = gaps
	}
	if previous.LastSuccessAt.IsZero() {
		previous.Stale = true
	} else if now.Before(previous.LastSuccessAt) {
		// A last success in the future is not credible local evidence; the
		// affected operator must stay unusable rather than look fresh.
		previous.Stale = true
	} else {
		previous.Stale = now.Sub(previous.LastSuccessAt) > thresholds.FetchRecency
	}
	return previous
}
