package ranok

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/clock"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
)

// SnapshotSink persists one successful region refresh. An error leaves the
// caller's previous snapshots in place.
type SnapshotSink interface {
	SaveRegionSnapshots(ctx context.Context, result RegionResult) error
}

// HealthStore persists per-source, per-region ingestion health. A load failure
// is a region failure, because the round must not invent previous counters.
type HealthStore interface {
	LoadSourceHealth(ctx context.Context, sourceID model.SourceID, region model.RegionID) (model.SourceHealth, bool, error)
	SaveSourceHealth(ctx context.Context, health model.SourceHealth) error
}

// RegionResult is one successful region in a polling round.
type RegionResult struct {
	Source         model.SourceID
	Region         model.RegionID
	FetchedAt      time.Time
	PayloadVersion string
	Snapshots      []model.Snapshot
	MappingGaps    []string
	Coverage       Coverage
	Health         model.SourceHealth
	CacheMaxAge    time.Duration
	HasCacheMaxAge bool
}

// RegionFailure is one failed region in a polling round. No successful
// refresh or snapshot write is recorded for it.
type RegionFailure struct {
	Source     model.SourceID
	Region     model.RegionID
	ErrorClass string
	Err        error
	Health     model.SourceHealth
}

// PollRound is the outcome of one shared polling round. Independent region
// failures are joined in Err while healthy regions keep their results.
type PollRound struct {
	StartedAt time.Time
	Results   []RegionResult
	Failures  []RegionFailure
	Err       error
}

// Poller fetches every enabled region with bounded concurrency and isolated
// per-region failure handling.
type Poller struct {
	source       source.Source
	registry     *source.RegionRegistry
	clock        clock.Clock
	observations ObservationStore
	health       HealthStore
	sink         SnapshotSink
	thresholds   Thresholds
	concurrency  int
}

// PollerOption configures a Poller.
type PollerOption func(*Poller)

// WithPollerClock injects the clock used for round and health timestamps.
func WithPollerClock(value clock.Clock) PollerOption {
	return func(p *Poller) {
		if value != nil {
			p.clock = value
		}
	}
}

// WithObservations injects the first-observation store used for freshness.
func WithObservations(store ObservationStore) PollerOption {
	return func(p *Poller) { p.observations = store }
}

// WithThresholds replaces the freshness thresholds.
func WithThresholds(value Thresholds) PollerOption {
	return func(p *Poller) { p.thresholds = value }
}

// WithConcurrency bounds simultaneous region fetches. The default is 4.
func WithConcurrency(value int) PollerOption {
	return func(p *Poller) {
		if value > 0 {
			p.concurrency = value
		}
	}
}

// NewPoller returns a poller for the given source, registry, health store, and
// snapshot sink.
func NewPoller(src source.Source, registry *source.RegionRegistry, health HealthStore, sink SnapshotSink, options ...PollerOption) (*Poller, error) {
	if src == nil {
		return nil, fmt.Errorf("%w: poller requires a source", apperr.ErrSourceUnavailable)
	}
	if registry == nil {
		return nil, fmt.Errorf("%w: poller requires a region registry", apperr.ErrRegionUnsupported)
	}
	if health == nil {
		return nil, fmt.Errorf("%w: poller requires a health store", apperr.ErrSourceUnavailable)
	}
	if sink == nil {
		return nil, fmt.Errorf("%w: poller requires a snapshot sink", apperr.ErrSourceUnavailable)
	}
	poller := &Poller{
		source:      src,
		registry:    registry,
		clock:       clock.SystemClock{},
		health:      health,
		sink:        sink,
		thresholds:  Thresholds{FetchRecency: DefaultFetchRecency, MaxPublicationAge: DefaultMaxPublicationAge},
		concurrency: 4,
	}
	for _, option := range options {
		option(poller)
	}
	if err := poller.thresholds.Validate(); err != nil {
		return nil, err
	}
	return poller, nil
}

// Poll fetches every enabled region exactly once. Disabled regions are never
// fetched. One region failing neither cancels nor rolls back another region.
func (p *Poller) Poll(ctx context.Context) PollRound {
	startedAt := p.clock.Now().UTC()
	round := PollRound{StartedAt: startedAt}
	regions := p.registry.EnabledRegions()
	if len(regions) == 0 {
		return round
	}

	results := make([]*RegionResult, len(regions))
	failures := make([]*RegionFailure, len(regions))
	joined := make([]error, len(regions))
	semaphore := make(chan struct{}, p.concurrency)
	var wait sync.WaitGroup

	for index, region := range regions {
		wait.Add(1)
		go func(index int, region source.Region) {
			defer wait.Done()
			semaphore <- struct{}{}
			defer func() { <-semaphore }()
			result, failure, err := p.pollRegion(ctx, region)
			results[index] = result
			failures[index] = failure
			joined[index] = err
		}(index, region)
	}
	wait.Wait()

	for _, result := range results {
		if result != nil {
			round.Results = append(round.Results, *result)
		}
	}
	for _, failure := range failures {
		if failure != nil {
			round.Failures = append(round.Failures, *failure)
		}
	}
	round.Err = errors.Join(joined...)
	return round
}

func (p *Poller) pollRegion(ctx context.Context, region source.Region) (*RegionResult, *RegionFailure, error) {
	now := p.clock.Now().UTC()
	previous, _, err := p.health.LoadSourceHealth(ctx, p.source.ID(), region.ID)
	if err != nil {
		wrapped := fmt.Errorf("load health for region %s: %w", region.ID, err)
		return nil, &RegionFailure{Source: p.source.ID(), Region: region.ID, ErrorClass: apperr.Class(err), Err: wrapped}, wrapped
	}

	payload, err := p.source.Fetch(ctx, source.FetchRequest{Region: region.ID, Kind: source.CapabilitySchedules})
	if err != nil {
		return p.recordFailure(ctx, region, previous, err, now)
	}
	normalized, err := Normalize(payload, p.registry)
	if err != nil {
		return p.recordFailure(ctx, region, previous, err, now)
	}

	applied, err := ApplyObservations(ctx, p.observations, normalized.Snapshots)
	if err != nil {
		return p.recordFailure(ctx, region, previous, err, now)
	}
	// The fetch completed after the round began, so freshness must be
	// evaluated against a clock instant that cannot precede the payload's
	// local fetch time.
	now = p.clock.Now().UTC()
	freshness := Freshness{Now: now, LastSuccessAt: now, HasLastSuccess: true, Thresholds: p.thresholds}
	snapshots := freshness.ApplyAll(applied)

	allStale := len(snapshots) == 0
	if len(snapshots) > 0 {
		allStale = true
		for _, snapshot := range snapshots {
			if !snapshot.Stale {
				allStale = false
				break
			}
		}
	}

	health := successHealth(p.source.ID(), region, now, normalized.StructureVersion, normalized.MappingGaps, allStale)
	result := RegionResult{
		Source:         p.source.ID(),
		Region:         region.ID,
		FetchedAt:      payload.FetchedAt.UTC(),
		PayloadVersion: normalized.StructureVersion,
		Snapshots:      snapshots,
		MappingGaps:    normalized.MappingGaps,
		Coverage:       coverageFor(region, snapshots, normalized.MappingGaps),
		Health:         health,
		CacheMaxAge:    payload.CacheMaxAge,
		HasCacheMaxAge: payload.HasCacheMaxAge,
	}

	if err := p.sink.SaveRegionSnapshots(ctx, result); err != nil {
		wrapped := fmt.Errorf("save snapshots for region %s: %w", region.ID, err)
		return p.recordFailure(ctx, region, previous, wrapped, now)
	}
	if err := p.health.SaveSourceHealth(ctx, health); err != nil {
		wrapped := fmt.Errorf("save health for region %s: %w", region.ID, err)
		return nil, &RegionFailure{Source: p.source.ID(), Region: region.ID, ErrorClass: apperr.Class(err), Err: wrapped, Health: health}, wrapped
	}
	return &result, nil, nil
}

func (p *Poller) recordFailure(ctx context.Context, region source.Region, previous model.SourceHealth, cause error, now time.Time) (*RegionResult, *RegionFailure, error) {
	health := failureHealth(previous, p.source.ID(), region, cause, now, p.thresholds)
	wrapped := fmt.Errorf("poll %s region %s: %w", p.source.ID(), region.ID, cause)
	failure := &RegionFailure{Source: p.source.ID(), Region: region.ID, ErrorClass: apperr.Class(cause), Err: wrapped, Health: health}

	if errors.Is(cause, context.Canceled) && ctx.Err() != nil {
		// Shutdown is expected, not a source failure: report it without
		// persisting a failure counter.
		return nil, failure, wrapped
	}
	if err := p.health.SaveSourceHealth(ctx, health); err != nil {
		joined := errors.Join(wrapped, fmt.Errorf("save failed health for region %s: %w", region.ID, err))
		failure.Err = joined
		return nil, failure, joined
	}
	return nil, failure, wrapped
}
