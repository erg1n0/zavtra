package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"fmt"
	"strings"
	"time"
)

// NotificationCleanupPolicy defines one fixed, independently qualified cohort.
type NotificationCleanupPolicy struct {
	Now, Cutoff, AggregateExpiresAt time.Time
	MinGroup                        int
}
type NotificationCleanupReport struct{ Mutations, RootsRemoved, DeliveriesRemoved, AttemptsRemoved, SuppressionsRemoved, AggregatesCreated, AggregatesRemoved int }
type QualifiedNotificationAggregate struct {
	Period, Metric, Region, Operator, Queue   string
	Count, AnonymityFloor, AggregationVersion int
}

// CleanupNotificationHistory commits at most 256 row mutations, including trigger
// accounting and FK effects. Attempts are removed before their final root cohort;
// only roots actually removed in this transaction contribute. No live claim is touched.
func CleanupNotificationHistory(ctx context.Context, db *sql.DB, p NotificationCleanupPolicy) (NotificationCleanupReport, error) {
	var out NotificationCleanupReport
	if p.MinGroup < 2 || p.Now.IsZero() || p.Cutoff.IsZero() || !p.AggregateExpiresAt.After(p.Now) {
		return out, fmt.Errorf("invalid notification cleanup policy")
	}
	err := WithTx(ctx, db, func(tx *sql.Tx) error {
		var base int
		if err := tx.QueryRowContext(ctx, `SELECT total_changes()`).Scan(&base); err != nil {
			return err
		}
		measure := func() error {
			var n int
			if err := tx.QueryRowContext(ctx, `SELECT total_changes()`).Scan(&n); err != nil {
				return err
			}
			out.Mutations = n - base
			if out.Mutations > 256 {
				return fmt.Errorf("notification cleanup mutation budget exceeded")
			}
			return nil
		}
		exec := func(q string, args ...any) (int, error) {
			r, e := tx.ExecContext(ctx, q, args...)
			if e != nil {
				return 0, e
			}
			n, e := r.RowsAffected()
			if e != nil {
				return 0, e
			}
			return int(n), measure()
		}
		// Pin no more than 100 roots before making any mutation. A referenced
		// predecessor waits until all its successors have themselves been purged.
		rows, err := tx.QueryContext(ctx, `SELECT i.id FROM intents i JOIN users u ON u.id=i.user_id LEFT JOIN profiles p ON p.id=i.profile_id LEFT JOIN deliveries root_delivery ON root_delivery.intent_id=i.id WHERE u.deletion_requested=0 AND COALESCE(p.deletion_requested,0)=0 AND i.state NOT IN ('pending','processing','sending','held') AND COALESCE(root_delivery.terminal_at,root_delivery.updated_at,i.updated_at)<=? AND NOT EXISTS(SELECT 1 FROM deliveries d WHERE d.intent_id=i.id AND (d.state IN ('pending','in_flight') OR d.claimed_by IS NOT NULL)) AND NOT EXISTS(SELECT 1 FROM intents c WHERE c.predecessor_intent_id=i.id) ORDER BY COALESCE(root_delivery.terminal_at,root_delivery.updated_at,i.updated_at),i.id LIMIT 100`, p.Cutoff.UTC().Format(time.RFC3339))
		if err != nil {
			return err
		}
		var ids []string
		for rows.Next() {
			var id string
			if err = rows.Scan(&id); err != nil {
				rows.Close()
				return err
			}
			ids = append(ids, id)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		var ready []string
		// Reserve two mutations per final root (root/delivery) plus one per
		// potential aggregate bucket. Recipient detach is performed before readiness.
		reserved := 0
		for _, id := range ids {
			room := 256 - out.Mutations - reserved
			if room <= 3 {
				break
			}
			n, e := exec(`DELETE FROM delivery_attempts WHERE id IN (SELECT a.id FROM delivery_attempts a JOIN deliveries d ON d.id=a.delivery_id WHERE d.intent_id=? LIMIT ?)`, id, room-3)
			out.AttemptsRemoved += n
			if e != nil {
				return e
			}
			var leaves int
			if e = tx.QueryRowContext(ctx, `SELECT count(*) FROM delivery_attempts a JOIN deliveries d ON d.id=a.delivery_id WHERE d.intent_id=?`, id).Scan(&leaves); e != nil {
				return e
			}
			if leaves > 0 {
				continue
			}
			room = 256 - out.Mutations - reserved
			var refs int
			if e = tx.QueryRowContext(ctx, `SELECT count(*) FROM announcement_recipients WHERE intent_id=?`, id).Scan(&refs); e != nil {
				return e
			}
			if refs+3 > room {
				continue
			}
			if _, e = exec(`UPDATE announcement_recipients SET intent_id=NULL WHERE intent_id=?`, id); e != nil {
				return e
			}
			ready = append(ready, id)
			reserved += 3
		}
		if len(ready) > 0 {
			args := []any{rand.Text(), p.AggregateExpiresAt.UTC().Format(time.RFC3339)}
			for _, id := range ready {
				args = append(args, id)
			}
			args = append(args, p.MinGroup)
			marks := strings.TrimSuffix(strings.Repeat("?,", len(ready)), ",")
			n, e := exec(`INSERT INTO notification_qualified_aggregates(cohort_id,period,metric,region_id,operator_id,queue_key,count,anonymity_floor,aggregation_version,expires_at)
SELECT ?,substr(COALESCE(d.terminal_at,d.updated_at),1,7),d.state,COALESCE(i.schedule_region,p.region_id,''),COALESCE(i.schedule_operator,p.operator_id,''),COALESCE(i.schedule_queue,p.queue_key,''),COUNT(*),COUNT(DISTINCT d.user_id),1,?
FROM deliveries d JOIN intents i ON i.id=d.intent_id JOIN users u ON u.id=d.user_id LEFT JOIN profiles p ON p.id=i.profile_id
WHERE i.id IN (`+marks+`) AND u.deletion_requested=0 AND COALESCE(p.deletion_requested,0)=0
GROUP BY substr(COALESCE(d.terminal_at,d.updated_at),1,7),d.state,COALESCE(i.schedule_region,p.region_id,''),COALESCE(i.schedule_operator,p.operator_id,''),COALESCE(i.schedule_queue,p.queue_key,'')
HAVING COUNT(DISTINCT d.user_id)>=?`, args...)
			out.AggregatesCreated += n
			if e != nil {
				return e
			}
		}
		for _, id := range ready {
			n, e := exec(`DELETE FROM deliveries WHERE intent_id=?`, id)
			out.DeliveriesRemoved += n
			if e != nil {
				return e
			}
			n, e = exec(`DELETE FROM intents WHERE id=?`, id)
			out.RootsRemoved += n
			if e != nil {
				return e
			}
		}
		// A suppression delete can mutate six rows through accounting triggers.
		for out.Mutations <= 250 {
			n, e := exec(`DELETE FROM notification_suppressions WHERE id IN (SELECT id FROM notification_suppressions WHERE expires_at<=? OR decided_at<=? ORDER BY expires_at,id LIMIT 1)`, p.Now.UTC().Format(time.RFC3339), p.Cutoff.UTC().Format(time.RFC3339))
			out.SuppressionsRemoved += n
			if e != nil {
				return e
			}
			if n == 0 {
				break
			}
		}
		n, e := exec(`DELETE FROM notification_qualified_aggregates WHERE id IN (SELECT id FROM notification_qualified_aggregates WHERE expires_at<=? ORDER BY expires_at,id LIMIT ?)`, p.Now.UTC().Format(time.RFC3339), 256-out.Mutations)
		out.AggregatesRemoved += n
		return e
	})
	if err != nil {
		return NotificationCleanupReport{}, fmt.Errorf("cleanup notification history: %w", Translate(err))
	}
	return out, nil
}

// ReadQualifiedNotificationAggregates never reads or combines legacy aggregates
// or separate cohorts, even when their dimensions happen to match.
func ReadQualifiedNotificationAggregates(ctx context.Context, db *sql.DB, minGroup int) ([]QualifiedNotificationAggregate, error) {
	if minGroup < 2 {
		minGroup = 2
	}
	rows, err := db.QueryContext(ctx, `SELECT period,metric,region_id,operator_id,queue_key,count,anonymity_floor,aggregation_version FROM notification_qualified_aggregates WHERE anonymity_floor>=? AND count>=anonymity_floor AND aggregation_version=1 ORDER BY id`, minGroup)
	if err != nil {
		return nil, fmt.Errorf("read qualified aggregates: %w", err)
	}
	defer rows.Close()
	var out []QualifiedNotificationAggregate
	for rows.Next() {
		var a QualifiedNotificationAggregate
		if err = rows.Scan(&a.Period, &a.Metric, &a.Region, &a.Operator, &a.Queue, &a.Count, &a.AnonymityFloor, &a.AggregationVersion); err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}
