package privacy

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/store"
)

// RetentionPolicy controls user-linked delivery-record retention and anonymized
// aggregate retention. A zero value selects the approved defaults.
type RetentionPolicy struct {
	DeliveryRetention  time.Duration
	AggregateRetention time.Duration
	MinGroup           int
}

// DefaultRetentionPolicy returns 180-day delivery records and 24-month
// anonymized aggregates with groups smaller than five suppressed.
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
		return p, fmt.Errorf("privacy: delivery retention below one day")
	}
	if p.AggregateRetention < 24*time.Hour {
		return p, fmt.Errorf("privacy: aggregate retention below one day")
	}
	return p, nil
}

// RetentionReport summarises one purge pass.
type RetentionReport struct {
	Aggregated                    int
	DeliveriesRemoved             int
	IntentsRemoved                int
	AggregatesRemoved             int
	DeletedUsersPurged            int
	TransientConfirmationsRemoved int
	MenusRemoved                  int
}

// Aggregate is one anonymized group size: the number of distinct people whose
// deliveries fall in the group. It has no user or chat identifier by
// construction, and repeated deliveries from one person never inflate it.
type Aggregate struct {
	Period   string
	Metric   string
	Region   string
	Operator string
	Queue    string
	Count    int
}

// Retention purges user-linked delivery records and expires anonymized
// aggregates. It never touches append-only audit rows.
type Retention struct {
	db    *sql.DB
	clock clock.Clock
}

// NewRetention returns a retention job.
func NewRetention(db *sql.DB, source clock.Clock) (*Retention, error) {
	if db == nil {
		return nil, fmt.Errorf("privacy: nil database")
	}
	if source == nil {
		source = clock.SystemClock{}
	}
	return &Retention{db: db, clock: source}, nil
}

// Purge derives anonymized aggregates, removes records older than the delivery
// retention, removes records of deletion-requested users regardless of age,
// expires old aggregates, and clears expired transient destinations.
func (r *Retention) Purge(ctx context.Context, policy RetentionPolicy) (RetentionReport, error) {
	var report RetentionReport
	policy, err := policy.normalized()
	if err != nil {
		return report, err
	}
	menuNow := r.clock.Now().UTC()
	now := menuNow.Truncate(time.Second)
	cutoff := formatTime(now.Add(-policy.DeliveryRetention))
	aggregateExpiry := formatTime(now.Add(policy.AggregateRetention))

	err = store.WithTx(ctx, r.db, func(tx *sql.Tx) error {
		aggregated, err := tx.ExecContext(ctx, `
INSERT INTO aggregates(period,metric,region_id,operator_id,queue_key,count,expires_at)
SELECT substr(d.updated_at,1,7), d.state, COALESCE(p.region_id,''), COALESCE(p.operator_id,''), COALESCE(p.queue_key,''), COUNT(DISTINCT d.user_id), ?
FROM deliveries d
JOIN intents i ON i.id = d.intent_id
JOIN users u ON u.id = d.user_id AND u.deletion_requested = 0
LEFT JOIN profiles p ON p.id = i.profile_id
WHERE d.state IN ('sent','failed','uncertain','cancelled','skipped','blocked')
  AND d.updated_at <= ?
GROUP BY substr(d.updated_at,1,7), d.state, COALESCE(p.region_id,''), COALESCE(p.operator_id,''), COALESCE(p.queue_key,'')
ON CONFLICT(period,metric,region_id,operator_id,queue_key)
DO UPDATE SET count = aggregates.count + excluded.count, expires_at = excluded.expires_at`,
			aggregateExpiry, cutoff)
		if err != nil {
			return fmt.Errorf("derive aggregates: %w", store.Translate(err))
		}
		if n, err := aggregated.RowsAffected(); err == nil {
			report.Aggregated = int(n)
		}

		deletedDeliveries, err := tx.ExecContext(ctx, `
DELETE FROM deliveries
WHERE user_id IN (SELECT id FROM users WHERE deletion_requested = 1)
   OR (updated_at <= ? AND state IN ('sent','failed','uncertain','cancelled','skipped','blocked'))`, cutoff)
		if err != nil {
			return fmt.Errorf("purge delivery records: %w", store.Translate(err))
		}
		if n, err := deletedDeliveries.RowsAffected(); err == nil {
			report.DeliveriesRemoved = int(n)
		}
		if _, err := tx.ExecContext(ctx, `
DELETE FROM delivery_attempts WHERE delivery_id NOT IN (SELECT id FROM deliveries)`); err != nil {
			return fmt.Errorf("purge orphaned attempts: %w", store.Translate(err))
		}

		deletedIntents, err := tx.ExecContext(ctx, `
DELETE FROM intents
WHERE user_id IN (SELECT id FROM users WHERE deletion_requested = 1)
   OR (created_at <= ? AND state IN ('sent','failed','uncertain','cancelled','expired','skipped','blocked'))`, cutoff)
		if err != nil {
			return fmt.Errorf("purge intents: %w", store.Translate(err))
		}
		if n, err := deletedIntents.RowsAffected(); err == nil {
			report.IntentsRemoved = int(n)
		}

		purgedUsers, err := tx.ExecContext(ctx, `
DELETE FROM intents WHERE user_id IN (SELECT id FROM users WHERE deletion_requested = 1)`)
		if err != nil {
			return fmt.Errorf("purge deletion-requested users: %w", store.Translate(err))
		}
		if n, err := purgedUsers.RowsAffected(); err == nil {
			report.DeletedUsersPurged = int(n)
		}

		expired, err := tx.ExecContext(ctx, `DELETE FROM aggregates WHERE expires_at IS NOT NULL AND expires_at <= ?`, formatTime(now))
		if err != nil {
			return fmt.Errorf("purge aggregates: %w", store.Translate(err))
		}
		if n, err := expired.RowsAffected(); err == nil {
			report.AggregatesRemoved = int(n)
		}

		transient, err := tx.ExecContext(ctx, `DELETE FROM transient_confirmations WHERE expires_at <= ?`, formatTime(now))
		if err != nil {
			return fmt.Errorf("purge transient destinations: %w", store.Translate(err))
		}
		if n, err := transient.RowsAffected(); err == nil {
			report.TransientConfirmationsRemoved = int(n)
		}
		menus, err := store.DeleteExpiredTelegramMenus(ctx, tx, menuNow, 0)
		if err != nil {
			return err
		}
		report.MenusRemoved = int(menus)
		return nil
	})
	if err != nil {
		return RetentionReport{}, err
	}
	return report, nil
}

// Aggregates returns anonymized group sizes for groups at least minGroup
// distinct people large. A non-positive value selects the configured default;
// a group of one is never disclosed.
func (r *Retention) Aggregates(ctx context.Context, minGroup int) ([]Aggregate, error) {
	if minGroup <= 0 {
		minGroup = DefaultRetentionPolicy().MinGroup
	}
	if minGroup < 2 {
		minGroup = 2
	}
	rows, err := r.db.QueryContext(ctx, `
SELECT period, metric, region_id, operator_id, queue_key, count
FROM aggregates WHERE count >= ?
ORDER BY period, metric, region_id, operator_id, queue_key`, minGroup)
	if err != nil {
		return nil, fmt.Errorf("read aggregates: %w", err)
	}
	defer rows.Close()

	var result []Aggregate
	for rows.Next() {
		var aggregate Aggregate
		if err := rows.Scan(&aggregate.Period, &aggregate.Metric, &aggregate.Region, &aggregate.Operator, &aggregate.Queue, &aggregate.Count); err != nil {
			return nil, fmt.Errorf("scan aggregate: %w", err)
		}
		result = append(result, aggregate)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate aggregates: %w", err)
	}
	return result, nil
}
