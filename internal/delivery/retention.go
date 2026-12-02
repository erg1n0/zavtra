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
// duration selects the approved defaults.
type RetentionPolicy struct {
	DeliveryRetention  time.Duration
	AggregateRetention time.Duration
}

// DefaultRetentionPolicy returns 180-day delivery records and 24-month
// anonymized aggregates.
func DefaultRetentionPolicy() RetentionPolicy {
	return RetentionPolicy{
		DeliveryRetention:  180 * 24 * time.Hour,
		AggregateRetention: 730 * 24 * time.Hour,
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
	if p.DeliveryRetention < 24*time.Hour {
		return p, fmt.Errorf("delivery: delivery retention below one day")
	}
	if p.AggregateRetention < 24*time.Hour {
		return p, fmt.Errorf("delivery: aggregate retention below one day")
	}
	return p, nil
}

// Retention purges user-linked delivery records and expires anonymized
// aggregates. Aggregates contain no user or chat identifiers by schema.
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

// RetentionReport summarises one purge pass.
type RetentionReport struct {
	Aggregated         int
	DeliveriesRemoved  int
	DeletedUsersPurged int
	AggregatesRemoved  int
}

// Purge aggregates then removes delivery records older than the retention
// period, removes records of users with a completed deletion regardless of
// age, and expires old aggregates.
func (r *Retention) Purge(ctx context.Context, policy RetentionPolicy) (RetentionReport, error) {
	var report RetentionReport
	policy, err := policy.normalized()
	if err != nil {
		return report, err
	}
	now := r.clock.Now().UTC().Truncate(time.Second)
	deliveryCutoff := formatTime(now.Add(-policy.DeliveryRetention))
	aggregateExpiry := formatTime(now.Add(policy.AggregateRetention))

	err = store.WithTx(ctx, r.db, func(tx *sql.Tx) error {
		aggregated, err := tx.ExecContext(ctx, `
INSERT INTO aggregates(period,metric,region_id,operator_id,queue_key,count,expires_at)
SELECT substr(d.updated_at,1,7), d.state, COALESCE(p.region_id,''), COALESCE(p.operator_id,''), COALESCE(p.queue_key,''), COUNT(*), ?
FROM deliveries d
JOIN intents i ON i.id = d.intent_id
LEFT JOIN profiles p ON p.id = i.profile_id
WHERE d.state IN ('sent','failed','uncertain','cancelled','skipped','blocked')
  AND d.updated_at < ?
GROUP BY substr(d.updated_at,1,7), d.state, COALESCE(p.region_id,''), COALESCE(p.operator_id,''), COALESCE(p.queue_key,'')
ON CONFLICT(period,metric,region_id,operator_id,queue_key)
DO UPDATE SET count = aggregates.count + excluded.count, expires_at = excluded.expires_at`,
			aggregateExpiry, deliveryCutoff)
		if err != nil {
			return fmt.Errorf("derive delivery aggregates: %w", store.Translate(err))
		}
		if n, err := aggregated.RowsAffected(); err == nil {
			report.Aggregated = int(n)
		}

		removed, err := tx.ExecContext(ctx, `
DELETE FROM intents WHERE created_at < ? AND state IN ('sent','failed','uncertain','cancelled','expired','skipped','blocked')`,
			deliveryCutoff)
		if err != nil {
			return fmt.Errorf("purge delivery records: %w", store.Translate(err))
		}
		if n, err := removed.RowsAffected(); err == nil {
			report.DeliveriesRemoved = int(n)
		}

		deleted, err := tx.ExecContext(ctx, `
DELETE FROM intents WHERE user_id IN (SELECT id FROM users WHERE deletion_requested = 1)`)
		if err != nil {
			return fmt.Errorf("purge deleted user records: %w", store.Translate(err))
		}
		if n, err := deleted.RowsAffected(); err == nil {
			report.DeletedUsersPurged = int(n)
		}

		expired, err := tx.ExecContext(ctx, `DELETE FROM aggregates WHERE expires_at IS NOT NULL AND expires_at < ?`, formatTime(now))
		if err != nil {
			return fmt.Errorf("purge aggregates: %w", store.Translate(err))
		}
		if n, err := expired.RowsAffected(); err == nil {
			report.AggregatesRemoved = int(n)
		}
		return nil
	})
	if err != nil {
		return RetentionReport{}, err
	}
	return report, nil
}
