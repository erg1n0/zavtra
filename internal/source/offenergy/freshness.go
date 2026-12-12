package offenergy

import (
	"context"
	"fmt"
	"time"

	"energy-mk/internal/schedule/model"
)

// Source-local freshness defaults: three missed five-minute cycles and one
// day. No upstream SLA is assumed.
const (
	DefaultFetchRecency      = 15 * time.Minute
	DefaultMaxObservationAge = 24 * time.Hour
)

// Thresholds configures the two independent local freshness bounds.
type Thresholds struct {
	FetchRecency      time.Duration
	MaxObservationAge time.Duration
}

// Validate rejects non-positive bounds, which would make freshness
// meaningless.
func (t Thresholds) Validate() error {
	if t.FetchRecency <= 0 {
		return fmt.Errorf("fetch recency must be positive")
	}
	if t.MaxObservationAge <= 0 {
		return fmt.Errorf("maximum observation age must be positive")
	}
	return nil
}

func (t Thresholds) withDefaults() Thresholds {
	if t.FetchRecency <= 0 {
		t.FetchRecency = DefaultFetchRecency
	}
	if t.MaxObservationAge <= 0 {
		t.MaxObservationAge = DefaultMaxObservationAge
	}
	return t
}

// Freshness evaluates source-local bounds. Fetch recency is measured from the
// newest successful fetch and observation age from the operator-scoped first
// observation of an unchanged digest; publisher timestamps are never
// substituted. A missing successful fetch is never current.
type Freshness struct {
	Now            time.Time
	LastSuccessAt  time.Time
	HasLastSuccess bool
	Thresholds     Thresholds
}

// SnapshotStale reports whether a snapshot exceeds either local bound or lacks
// a credible fetch/observation instant.
func (f Freshness) SnapshotStale(snapshot model.Snapshot) bool {
	return f.stale(snapshot.Provenance.FetchedAt, snapshot.Provenance.FirstObservedAt)
}

// CatalogueStale reports whether a catalogue observation lacks a credible
// fetch instant or exceeds its own fetch-recency bound. Catalogue content age
// deliberately does not matter: an unchanged digest keeps its first
// observation while a fresh fetch keeps it current. An invalid catalogue is
// always unusable.
func (f Freshness) CatalogueStale(catalogue Catalogue) bool {
	if !catalogue.Valid {
		return true
	}
	if f.Now.IsZero() || !credibleInstant(f.Now, catalogue.FetchedAt) {
		return true
	}
	return f.Now.Sub(catalogue.FetchedAt) > f.Thresholds.withDefaults().FetchRecency
}

func (f Freshness) stale(fetchedAt, firstObservedAt time.Time) bool {
	if f.Now.IsZero() || !credibleInstant(f.Now, fetchedAt) {
		return true
	}
	if !f.HasLastSuccess || !credibleInstant(f.Now, f.LastSuccessAt) {
		return true
	}
	thresholds := f.Thresholds.withDefaults()
	if f.Now.Sub(f.LastSuccessAt) > thresholds.FetchRecency {
		return true
	}
	if !credibleInstant(f.Now, firstObservedAt) {
		return true
	}
	return f.Now.Sub(firstObservedAt) > thresholds.MaxObservationAge
}

func credibleInstant(now, instant time.Time) bool {
	return !instant.IsZero() && !instant.After(now)
}

// ObservationKind names one observed payload identity within a source.
type ObservationKind string

const (
	// ObservationGPV is a normalized queue/day schedule publication.
	ObservationGPV ObservationKind = "gpv"
	// ObservationGAV is the type-1 catalogue observation.
	ObservationGAV ObservationKind = "gav"
	// ObservationSGAV is the type-2 catalogue observation.
	ObservationSGAV ObservationKind = "sgav"
)

// ObservationKey is the operator-scoped first-observation identity. The digest
// is part of the key, so a source, role, operator, queue, and day never share a
// first-observation time across different content.
type ObservationKey struct {
	Source    model.SourceID
	Role      Role
	Region    model.RegionID
	Operator  model.OperatorID
	Kind      ObservationKind
	Queue     model.QueueKey
	DateLabel string
	Digest    string
}

// ObservationStore persists first observations durably. An unchanged digest
// must read back its original first-observation time on refetch.
type ObservationStore interface {
	FirstObservedAt(ctx context.Context, key ObservationKey) (time.Time, bool, error)
	SaveFirstObservation(ctx context.Context, key ObservationKey, first time.Time) error
}

// ApplyObservations stamps each snapshot and valid catalogue with the first
// observation of its digest. Identical digests keep their original time, so a
// refetch of unchanged content never looks newer. A nil store records the
// fetch time without persistence.
func ApplyObservations(ctx context.Context, store ObservationStore, result Result) (Result, error) {
	applied := result
	applied.Snapshots = make([]model.Snapshot, len(result.Snapshots))
	copy(applied.Snapshots, result.Snapshots)

	for index := range applied.Snapshots {
		snapshot := &applied.Snapshots[index]
		key := ObservationKey{
			Source:    snapshot.Source,
			Role:      applied.Role,
			Region:    snapshot.Region,
			Operator:  snapshot.Operator,
			Kind:      ObservationGPV,
			Queue:     snapshot.Queue,
			DateLabel: snapshot.DateLabel,
			Digest:    snapshot.Provenance.Digest,
		}
		first, err := firstObservation(ctx, store, key, snapshot.Provenance.FetchedAt)
		if err != nil {
			return Result{}, fmt.Errorf("observation for %s/%s: %w", snapshot.Queue, snapshot.DateLabel, err)
		}
		snapshot.Provenance.FirstObservedAt = first
	}

	var err error
	if applied.GAV, err = applyCatalogueObservation(ctx, store, applied.Role, applied.Region, applied.Operator, result.GAV); err != nil {
		return Result{}, err
	}
	if applied.SGAV, err = applyCatalogueObservation(ctx, store, applied.Role, applied.Region, applied.Operator, result.SGAV); err != nil {
		return Result{}, err
	}
	return applied, nil
}

func applyCatalogueObservation(ctx context.Context, store ObservationStore, role Role, region model.RegionID, operator model.OperatorID, catalogue Catalogue) (Catalogue, error) {
	if !catalogue.Valid {
		return catalogue, nil
	}
	kind := ObservationGAV
	if catalogue.Kind == CatalogueSGAV {
		kind = ObservationSGAV
	}
	key := ObservationKey{
		Source:   SourceID,
		Role:     role,
		Region:   region,
		Operator: operator,
		Kind:     kind,
		Digest:   catalogue.Digest,
	}
	first, err := firstObservation(ctx, store, key, catalogue.FetchedAt)
	if err != nil {
		return Catalogue{}, fmt.Errorf("%s observation: %w", catalogue.Kind.Label(), err)
	}
	catalogue.FirstObservedAt = first
	return catalogue, nil
}

func firstObservation(ctx context.Context, store ObservationStore, key ObservationKey, fetchedAt time.Time) (time.Time, error) {
	first := fetchedAt.UTC()
	if store == nil {
		return first, nil
	}
	prior, found, err := store.FirstObservedAt(ctx, key)
	if err != nil {
		return time.Time{}, err
	}
	if found && !prior.IsZero() {
		return prior.UTC(), nil
	}
	if err := store.SaveFirstObservation(ctx, key, first); err != nil {
		return time.Time{}, err
	}
	return first, nil
}
