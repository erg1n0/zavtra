package ranok

import (
	"context"
	"fmt"
	"time"

	"energy-mk/internal/schedule/model"
)

// Default freshness thresholds: three missed 5-minute cycles and one day.
const (
	DefaultFetchRecency      = 15 * time.Minute
	DefaultMaxPublicationAge = 24 * time.Hour
)

// Thresholds configures the two independent freshness inputs.
type Thresholds struct {
	FetchRecency      time.Duration
	MaxPublicationAge time.Duration
}

// Validate rejects non-positive thresholds, which would make staleness
// meaningless.
func (t Thresholds) Validate() error {
	if t.FetchRecency <= 0 {
		return fmt.Errorf("fetch recency must be positive")
	}
	if t.MaxPublicationAge <= 0 {
		return fmt.Errorf("maximum publication age must be positive")
	}
	return nil
}

func (t Thresholds) withDefaults() Thresholds {
	if t.FetchRecency <= 0 {
		t.FetchRecency = DefaultFetchRecency
	}
	if t.MaxPublicationAge <= 0 {
		t.MaxPublicationAge = DefaultMaxPublicationAge
	}
	return t
}

// AgeBasis names where a snapshot's publication age came from. Only
// AgeBasisSource is a verified upstream publication time; the first
// observation is a lower bound established by this service.
type AgeBasis string

const (
	AgeBasisSource           AgeBasis = "source"
	AgeBasisFirstObservation AgeBasis = "first_observation"
	AgeBasisUnavailable      AgeBasis = "unavailable"
)

// ObservationKey identifies one queue and literal date label within a source
// and region.
type ObservationKey struct {
	Source    model.SourceID
	Region    model.RegionID
	Queue     model.QueueKey
	DateLabel string
}

// Observation is the first time this service observed a canonical digest.
type Observation struct {
	Key             ObservationKey
	Digest          string
	FirstObservedAt time.Time
}

// ObservationStore persists first observations durably. A re-fetch of
// unchanged content must read back the original observation.
type ObservationStore interface {
	LatestObservation(ctx context.Context, key ObservationKey) (Observation, bool, error)
	SaveObservation(ctx context.Context, observation Observation) error
}

// ApplyObservations stamps each snapshot with the first observation of its
// digest. Identical digests keep their original observation time, so a
// refetch of unchanged content never looks newer. A nil store records the
// fetch time without persistence.
func ApplyObservations(ctx context.Context, store ObservationStore, snapshots []model.Snapshot) ([]model.Snapshot, error) {
	applied := make([]model.Snapshot, len(snapshots))
	copy(applied, snapshots)
	for index := range applied {
		snapshot := &applied[index]
		key := ObservationKey{
			Source:    snapshot.Source,
			Region:    snapshot.Region,
			Queue:     snapshot.Queue,
			DateLabel: snapshot.DateLabel,
		}
		first := snapshot.Provenance.FetchedAt
		if store != nil {
			prior, found, err := store.LatestObservation(ctx, key)
			if err != nil {
				return nil, fmt.Errorf("read observation for %s/%s: %w", snapshot.Queue, snapshot.DateLabel, err)
			}
			if found && prior.Digest == snapshot.Provenance.Digest && !prior.FirstObservedAt.IsZero() {
				first = prior.FirstObservedAt
			} else {
				if err := store.SaveObservation(ctx, Observation{Key: key, Digest: snapshot.Provenance.Digest, FirstObservedAt: first}); err != nil {
					return nil, fmt.Errorf("record observation for %s/%s: %w", snapshot.Queue, snapshot.DateLabel, err)
				}
			}
		}
		snapshot.Provenance.FirstObservedAt = first
	}
	return applied, nil
}

// Freshness evaluates staleness for stored snapshots. Fetch recency is
// measured from the last successful region fetch; publication age from the
// source's own publication time when supplied, otherwise from the first
// observation of the canonical digest. First observation is only a lower
// bound and is never reported as a source publication time.
type Freshness struct {
	Now            time.Time
	LastSuccessAt  time.Time
	HasLastSuccess bool
	Thresholds     Thresholds
}

// PublicationAge returns the age used for the staleness decision and its
// basis.
func (f Freshness) PublicationAge(snapshot model.Snapshot) (time.Duration, AgeBasis) {
	if snapshot.Provenance.HasPublishedAt && !snapshot.Provenance.PublishedAt.IsZero() {
		// The page timestamp is diagnostics only: an implausibly future source
		// clock must not make otherwise valid data unusable.
		return nonNegative(f.Now.Sub(snapshot.Provenance.PublishedAt)), AgeBasisSource
	}
	if !snapshot.Provenance.FirstObservedAt.IsZero() {
		// First observation is a local clock instant. A future value is not
		// credible evidence of age, so the queue stays unavailable.
		if f.Now.Before(snapshot.Provenance.FirstObservedAt) {
			return 0, AgeBasisUnavailable
		}
		return f.Now.Sub(snapshot.Provenance.FirstObservedAt), AgeBasisFirstObservation
	}
	return 0, AgeBasisUnavailable
}

// Stale reports whether either freshness input is exceeded. Data without a
// recorded successful fetch or a credible local fetch instant is never
// current.
func (f Freshness) Stale(snapshot model.Snapshot) bool {
	if !credibleFetchInstant(f.Now, snapshot.Provenance.FetchedAt) {
		// The page timestamp is diagnostics only: it never substitutes for a
		// missing or future local fetch instant.
		return true
	}
	if !f.HasLastSuccess || f.LastSuccessAt.IsZero() {
		return true
	}
	thresholds := f.Thresholds.withDefaults()
	if !recentFetch(f.Now, f.LastSuccessAt, thresholds.FetchRecency) {
		return true
	}
	age, basis := f.PublicationAge(snapshot)
	if basis == AgeBasisUnavailable {
		return true
	}
	return age > thresholds.MaxPublicationAge
}

// Apply returns the snapshot with its staleness attribute recomputed.
func (f Freshness) Apply(snapshot model.Snapshot) model.Snapshot {
	snapshot.Stale = f.Stale(snapshot)
	return snapshot
}

// Apply marks every snapshot with its current staleness.
func (f Freshness) ApplyAll(snapshots []model.Snapshot) []model.Snapshot {
	marked := make([]model.Snapshot, len(snapshots))
	for index, snapshot := range snapshots {
		marked[index] = f.Apply(snapshot)
	}
	return marked
}

// recentFetch reports whether the last-success instant is credible local
// evidence within the recency bound. A future instant is not credible.
func recentFetch(now, lastSuccess time.Time, recency time.Duration) bool {
	if now.Before(lastSuccess) {
		return false
	}
	return now.Sub(lastSuccess) <= recency
}

// credibleFetchInstant reports whether the snapshot carries a local fetch
// instant that is present and not ahead of the evaluation clock.
func credibleFetchInstant(now, fetchedAt time.Time) bool {
	if fetchedAt.IsZero() {
		return false
	}
	return !now.Before(fetchedAt)
}

// nonNegative clamps a negative duration to zero. A source page timestamp
// ahead of the local clock is diagnostics only, so its implied age must never
// go negative and mask staleness of the data.
func nonNegative(age time.Duration) time.Duration {
	if age < 0 {
		return 0
	}
	return age
}
