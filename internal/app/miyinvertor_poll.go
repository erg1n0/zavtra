package app

import (
	"context"
	"errors"
	"fmt"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/clock"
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
// health atomically inside the refresh lease-fenced transaction.
type operatorRoundCommit interface {
	SaveOperatorRound(ctx context.Context, snapshots []model.Snapshot, health model.SourceHealth) error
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
// and returns the effective episode state after the fail-closed transition.
type emergencyEvidenceStore interface {
	RecordEmergencyEvidence(ctx context.Context, evidence store.EmergencyEvidence) (store.EmergencyEpisode, error)
}

// OperatorResult is one successfully ingested operator page.
type OperatorResult struct {
	Source         model.SourceID
	Region         model.RegionID
	Operator       model.OperatorID
	OperatorName   string
	Role           source.OperatorRole
	FetchedAt      time.Time
	PayloadVersion string
	Snapshots      []model.Snapshot
	MappingGaps    []string
	Suspended      bool
	Diagnostics    []string
	Health         model.SourceHealth
	CacheMaxAge    time.Duration
	HasCacheMaxAge bool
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

// miyinvertorPoller fetches every enabled operator page independently through
// the registry's primary source, consulting a configured fallback at most once
// per region and round after a confirmed unusable primary outcome. It never
// contacts Ranok and never merges two sources into one resolved state.
type miyinvertorPoller struct {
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

	for _, region := range p.regions.EnabledRegions() {
		if scope.Region != "" && region.ID != scope.Region {
			continue
		}

		route, ok := p.registry.Route(region.ID, source.CapabilitySchedules)
		if !ok {
			round.Err = errors.Join(round.Err, fmt.Errorf("poll region %s: %w", region.ID, fmt.Errorf("%w: no active source selected", apperr.ErrSourceUnavailable)))
			continue
		}
		results, failures, err := p.pollSelection(ctx, region, route.Primary, "")
		round.Results = append(round.Results, results...)
		round.Failures = append(round.Failures, failures...)
		if operatorResultsUsable(results) || route.Fallback == nil {
			round.Err = errors.Join(round.Err, err)
			continue
		}
		if ctx.Err() != nil || errors.Is(err, context.Canceled) {
			// Shutdown is expected and is not a source failure.
			round.Err = errors.Join(round.Err, err)
			continue
		}
		reason := fmt.Sprintf("primary %s unusable: %s", route.Primary.Source.ID(), apperr.Class(err))
		fallbackResults, fallbackFailures, fallbackErr := p.pollSelection(ctx, region, *route.Fallback, reason)
		round.Results = append(round.Results, fallbackResults...)
		round.Failures = append(round.Failures, fallbackFailures...)
		if operatorResultsUsable(fallbackResults) {
			// A usable fallback supplies this round's data; the primary
			// failure remains recorded in its own health row.
			round.Err = errors.Join(round.Err, fallbackErr)
			continue
		}
		round.Err = errors.Join(round.Err, err, fallbackErr)
	}
	return round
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
func (p *miyinvertorPoller) pollSelection(ctx context.Context, region source.Region, selection source.OperatorSelection, fallbackReason string) ([]OperatorResult, []OperatorFailure, error) {
	fetches, err := selection.Fetch(ctx)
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
	for _, fetch := range fetches {
		result, failure, err := p.pollOperator(ctx, region, fetch, selection, fallbackReason)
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
	return results, failures, joined
}

func (p *miyinvertorPoller) pollOperator(ctx context.Context, region source.Region, fetched source.OperatorFetch, selection source.OperatorSelection, fallbackReason string) (*OperatorResult, *OperatorFailure, error) {
	sourceID := selection.Source.ID()
	now := p.clock.Now().UTC()
	if fetched.Operator == "" {
		wrapped := fmt.Errorf("poll %s region %s: %w", sourceID, region.ID, fmt.Errorf("%w: operator outcome without operator identity", apperr.ErrSourceUnavailable))
		return nil, &OperatorFailure{Source: sourceID, Region: region.ID, Role: selection.Role, ErrorClass: apperr.Class(apperr.ErrSourceUnavailable), Err: wrapped}, wrapped
	}
	previous, _, err := p.health.LoadSourceHealth(ctx, sourceID, region.ID, fetched.Operator)
	if err != nil {
		wrapped := fmt.Errorf("load health for %s/%s: %w", region.ID, fetched.Operator, err)
		return nil, &OperatorFailure{Source: sourceID, Region: region.ID, Operator: fetched.Operator, Role: selection.Role, ErrorClass: apperr.Class(err), Err: wrapped}, wrapped
	}
	if fetched.Err != nil {
		p.recordIndependentCatalogueEvidence(ctx, selection, region, fetched.Operator, now, fetched.Err)
		return p.recordFailure(ctx, region, fetched, selection, previous, fetched.Err, now, fallbackReason)
	}

	payload := fetched.Payload
	if payload.Source != sourceID || payload.Region != region.ID {
		p.recordIndependentCatalogueEvidence(ctx, selection, region, fetched.Operator, now, nil)
		cause := fmt.Errorf("%w: operator %s payload provenance %s/%s, want %s/%s", apperr.ErrPayloadIncompatible, fetched.Operator, payload.Source, payload.Region, sourceID, region.ID)
		return p.recordFailure(ctx, region, fetched, selection, previous, cause, now, fallbackReason)
	}
	normalized, err := normalizePayload(payload, p.regions, selection.Role)
	if err != nil {
		p.recordIndependentCatalogueEvidence(ctx, selection, region, fetched.Operator, now, err)
		return p.recordFailure(ctx, region, fetched, selection, previous, err, now, fallbackReason)
	}
	if normalized.Operator != fetched.Operator {
		cause := fmt.Errorf("%w: page operator %s does not match requested operator %s", apperr.ErrPayloadIncompatible, normalized.Operator, fetched.Operator)
		return p.recordFailure(ctx, region, fetched, selection, previous, cause, now, fallbackReason)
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
	catalogueHealth, err := p.applyCatalogueEvidence(ctx, selection, region, fetched, normalized, now)
	if err != nil {
		return p.recordFailure(ctx, region, fetched, selection, previous, err, now, fallbackReason)
	}
	if len(normalized.Snapshots) == 0 {
		// A payload that yields no queue/day snapshot is an unusable outcome,
		// not a successful empty publication: the round may consult a
		// configured fallback and must not refresh success health. Catalogue
		// evidence is recorded first because it is independent of GPV data.
		cause := fmt.Errorf("%w: payload produced no operator snapshots", apperr.ErrSourceUnavailable)
		return p.recordFailure(ctx, region, fetched, selection, previous, cause, now, fallbackReason)
	}
	applied, err := p.applyObservations(ctx, normalized.Snapshots)
	if err != nil {
		return p.recordFailure(ctx, region, fetched, selection, previous, err, now, fallbackReason)
	}
	freshness := ranok.Freshness{Now: now, LastSuccessAt: now, HasLastSuccess: true, Thresholds: p.thresholds}
	snapshots := freshness.ApplyAll(applied)
	health := operatorHealth(previous, sourceID, region, fetched, now, normalized.StructureVersion, normalized.MappingGaps, allStale(snapshots), normalized.Suspended, selection.Role, fallbackReason, catalogueHealth)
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
		Health:         health,
		CacheMaxAge:    payload.CacheMaxAge,
		HasCacheMaxAge: payload.HasCacheMaxAge,
	}

	if p.commit != nil {
		if err := p.commit.SaveOperatorRound(ctx, snapshots, health); err != nil {
			wrapped := fmt.Errorf("save round for %s/%s: %w", region.ID, fetched.Operator, err)
			return p.recordFailure(ctx, region, fetched, selection, previous, wrapped, now, fallbackReason)
		}
	} else {
		if err := p.sink.SaveSnapshots(ctx, snapshots); err != nil {
			wrapped := fmt.Errorf("save snapshots for %s/%s: %w", region.ID, fetched.Operator, err)
			return p.recordFailure(ctx, region, fetched, selection, previous, wrapped, now, fallbackReason)
		}
		if err := p.health.SaveSourceHealth(ctx, health); err != nil {
			wrapped := fmt.Errorf("save health for %s/%s: %w", region.ID, fetched.Operator, err)
			return nil, &OperatorFailure{Source: sourceID, Region: region.ID, Operator: fetched.Operator, Role: selection.Role, ErrorClass: apperr.Class(err), Err: wrapped, Health: health}, wrapped
		}
	}
	return &result, nil, nil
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
		joined := errors.Join(wrapped, fmt.Errorf("save failed health for %s/%s: %w", region.ID, fetched.Operator, err))
		failure.Err = joined
		return nil, failure, joined
	}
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
		if p.observations != nil {
			prior, found, err := p.observations.Observation(ctx, key, snapshot.Provenance.Digest)
			if err != nil {
				return nil, fmt.Errorf("read observation for %s/%s/%s: %w", snapshot.Operator, snapshot.Queue, snapshot.DateLabel, err)
			}
			if found && !prior.FirstObservedAt.IsZero() {
				first = prior.FirstObservedAt
			} else if err := p.observations.SaveObservation(ctx, observation{Key: key, Digest: snapshot.Provenance.Digest, FirstObservedAt: first}); err != nil {
				return nil, fmt.Errorf("record observation for %s/%s/%s: %w", snapshot.Operator, snapshot.Queue, snapshot.DateLabel, err)
			}
		}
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

// applyCatalogueEvidence evaluates the official Mykolaiv catalogues only. Other
// sources and regions have no catalogue evidence, so their previous health is
// preserved unchanged.
func (p *miyinvertorPoller) applyCatalogueEvidence(ctx context.Context, selection source.OperatorSelection, region source.Region, fetched source.OperatorFetch, payload normalizedPayload, now time.Time) (*catalogueEvidence, error) {
	sourceID := selection.Source.ID()
	if sourceID != offenergy.SourceID || region.ID != offenergy.Region || fetched.Operator != offenergy.Operator {
		return nil, nil
	}
	gav, err := p.applyCatalogueObservation(ctx, selection.Role, sourceID, region.ID, fetched.Operator, payload.GAV)
	if err != nil {
		return nil, err
	}
	sgav, err := p.applyCatalogueObservation(ctx, selection.Role, sourceID, region.ID, fetched.Operator, payload.SGAV)
	if err != nil {
		return nil, err
	}

	freshness := offenergy.Freshness{
		Now:            now.UTC(),
		LastSuccessAt:  now.UTC(),
		HasLastSuccess: true,
		Thresholds: offenergy.Thresholds{
			FetchRecency:      p.thresholds.FetchRecency,
			MaxObservationAge: p.thresholds.MaxPublicationAge,
		},
	}
	verdict := offenergy.EvaluateEvidence(gav, sgav, freshness)
	evidence := &catalogueEvidence{
		EmergencyState: string(verdict.State),
		GAVState:       string(verdict.GAVState),
		SGAVState:      string(verdict.SGAVState),
	}
	if gav.Valid {
		evidence.GAVFetchedAt = gav.FetchedAt
		evidence.GAVFirstObservedAt = gav.FirstObservedAt
	}
	if sgav.Valid {
		evidence.SGAVFetchedAt = sgav.FetchedAt
		evidence.SGAVFirstObservedAt = sgav.FirstObservedAt
	}
	if p.emergency != nil {
		episode, err := p.emergency.RecordEmergencyEvidence(ctx, store.EmergencyEvidence{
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
		})
		if err != nil {
			return nil, fmt.Errorf("record emergency evidence: %w", err)
		}
		// The episode state retains a known active emergency until a verified
		// clear, so health never reports an unknown observation as clear.
		evidence.EmergencyState = string(episode.State)
	}
	return evidence, nil
}

// recordIndependentCatalogueEvidence records GAV/SGAV evidence even when the
// primary's schedule payload is unusable, so an active regional emergency is
// never hidden by an unrelated transport/validation failure.
func (p *miyinvertorPoller) recordIndependentCatalogueEvidence(ctx context.Context, selection source.OperatorSelection, region source.Region, operator model.OperatorID, now time.Time, cause error) {
	client, ok := selection.Source.(officialEvidenceSource)
	if !ok || selection.Source.ID() != offenergy.SourceID || region.ID != offenergy.Region || operator != offenergy.Operator {
		return
	}
	var partial *offenergy.PartialBundleError
	if errors.As(cause, &partial) && (partial.GAV.Valid || partial.SGAV.Valid) {
		_, _ = p.applyCatalogueEvidence(ctx, selection, region, source.OperatorFetch{Operator: operator}, normalizedPayload{GAV: partial.GAV, SGAV: partial.SGAV}, now)
		return
	}
	gav, sgav, err := client.FetchEvidence(ctx)
	if err != nil {
		return
	}
	_, _ = p.applyCatalogueEvidence(ctx, selection, region, source.OperatorFetch{Operator: operator}, normalizedPayload{GAV: gav, SGAV: sgav}, now)
}

// applyCatalogueObservation stamps a valid catalogue with the first observation
// of its digest. An invalid catalogue has no successful observation and keeps
// the previously recorded times.
func (p *miyinvertorPoller) applyCatalogueObservation(ctx context.Context, role source.OperatorRole, sourceID model.SourceID, region model.RegionID, operator model.OperatorID, catalogue offenergy.Catalogue) (offenergy.Catalogue, error) {
	if !catalogue.Valid {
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
			return offenergy.Catalogue{}, fmt.Errorf("read %s observation: %w", catalogue.Kind.Label(), err)
		}
		if found && !prior.IsZero() {
			first = prior.UTC()
		} else if err := p.catalogues.SaveCatalogueObservation(ctx, key, catalogue.Digest, first); err != nil {
			return offenergy.Catalogue{}, fmt.Errorf("record %s observation: %w", catalogue.Kind.Label(), err)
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
