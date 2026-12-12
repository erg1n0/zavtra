package delivery

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/store"
)

// RetentionPolicy controls delivery-record and aggregate retention. A zero
// duration or minimum selects the approved defaults.
type RetentionPolicy struct {
	DeliveryRetention  time.Duration
	AggregateRetention time.Duration
	MinGroup           int
}

// DefaultRetentionPolicy returns 180-day delivery records and 730-day
// anonymized aggregates, with a five-person minimum.
func DefaultRetentionPolicy() RetentionPolicy {
	return RetentionPolicy{
		DeliveryRetention:  180 * 24 * time.Hour,
		AggregateRetention: 730 * 24 * time.Hour,
		MinGroup:           5,
	}
}

func (p RetentionPolicy) normalized() (RetentionPolicy, error) {
	defaults := DefaultRetentionPolicy()
	if p.DeliveryRetention <= 0 {
		p.DeliveryRetention = defaults.DeliveryRetention
	}
	if p.AggregateRetention <= 0 {
		p.AggregateRetention = defaults.AggregateRetention
	}
	if p.MinGroup <= 0 {
		p.MinGroup = defaults.MinGroup
	}
	if p.DeliveryRetention < 24*time.Hour {
		return p, fmt.Errorf("delivery: delivery retention below one day")
	}
	if p.AggregateRetention < 24*time.Hour {
		return p, fmt.Errorf("delivery: aggregate retention below one day")
	}
	if p.MinGroup < 2 {
		return p, fmt.Errorf("delivery: aggregate minimum group below two")
	}
	return p, nil
}

// Retention purges user-linked notification records and expires qualified
// anonymized aggregate contributions in bounded resumable passes.
type Retention struct {
	db    *sql.DB
	clock clock.Clock
}

// NewRetention returns a retention job.
func NewRetention(db *sql.DB, source clock.Clock) (*Retention, error) {
	if db == nil {
		return nil, fmt.Errorf("delivery: nil database")
	}
	if source == nil {
		source = clock.SystemClock{}
	}
	return &Retention{db: db, clock: source}, nil
}

// RetentionReport summarises one bounded purge pass.
type RetentionReport struct {
	Aggregated          int
	DeliveriesRemoved   int
	DeletedUsersPurged  int
	AggregatesRemoved   int
	IntentsRemoved      int
	AttemptsRemoved     int
	SuppressionsRemoved int
	Mutations           int
}

// Purge uses a single clock reading to derive the cutoff and expiry for its
// bounded transaction. Deletion-request completion remains a privacy operation.
func (r *Retention) Purge(ctx context.Context, policy RetentionPolicy) (RetentionReport, error) {
	policy, err := policy.normalized()
	if err != nil {
		return RetentionReport{}, err
	}
	now := r.clock.Now().UTC().Truncate(time.Second)
	report, err := store.CleanupNotificationHistory(ctx, r.db, store.NotificationCleanupPolicy{
		Now:                now,
		Cutoff:             now.Add(-policy.DeliveryRetention),
		AggregateExpiresAt: now.Add(policy.AggregateRetention),
		MinGroup:           policy.MinGroup,
	})
	if err != nil {
		return RetentionReport{}, fmt.Errorf("delivery: purge notification history: %w", err)
	}
	return RetentionReport{
		Aggregated:          report.AggregatesCreated,
		DeliveriesRemoved:   report.DeliveriesRemoved,
		IntentsRemoved:      report.RootsRemoved,
		AttemptsRemoved:     report.AttemptsRemoved,
		SuppressionsRemoved: report.SuppressionsRemoved,
		AggregatesRemoved:   report.AggregatesRemoved,
		Mutations:           report.Mutations,
	}, nil
}
