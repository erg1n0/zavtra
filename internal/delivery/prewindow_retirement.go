package delivery

import (
	"context"
	"database/sql"
	"fmt"

	"energy-mk/internal/store"
)

const prewindowRetirementBatchSize = 100

// prewindowCandidate is one persisted quiet-prewindow delivery that is still
// provably unsent and therefore eligible for durable terminal retirement.
type prewindowCandidate struct {
	deliveryID, intentID, state, claimToken string
}

// reconcilePrewindowRetirement terminally cancels stored quiet-prewindow work
// before any claim, in bounded transactions. Quiet-prewindow presentation is
// retired; only work that has not committed a send-start and is not already
// sending, sent, or uncertain is selected. Successors in a quiet frozen group
// carry the same kind and are selected in the same bounded scan, so they are
// retired independently of the ordered-group tail canceller.
func (o *Outbox) reconcilePrewindowRetirement(ctx context.Context) error {
	for {
		changes, err := o.retirePrewindowBatch(ctx)
		if err != nil {
			return err
		}
		if changes == 0 {
			return nil
		}
	}
}

func (o *Outbox) retirePrewindowBatch(ctx context.Context) (int, error) {
	rows, err := o.db.QueryContext(ctx, `
SELECT d.id, d.intent_id, d.state, COALESCE(d.claimed_by,'')
FROM deliveries d JOIN intents i ON i.id=d.intent_id
WHERE i.kind='quiet_prewindow' AND i.send_started_at IS NULL
 AND i.state IN ('pending','processing','held')
 AND ((d.state='pending' AND COALESCE(d.claimed_by,'')='') OR d.state='in_flight')
ORDER BY i.id, d.id LIMIT ?`, prewindowRetirementBatchSize)
	if err != nil {
		return 0, fmt.Errorf("find pre-window deliveries to retire: %w", store.Translate(err))
	}
	var candidates []prewindowCandidate
	for rows.Next() {
		var candidate prewindowCandidate
		if err := rows.Scan(&candidate.deliveryID, &candidate.intentID, &candidate.state, &candidate.claimToken); err != nil {
			rows.Close()
			return 0, fmt.Errorf("scan pre-window delivery: %w", err)
		}
		candidates = append(candidates, candidate)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, fmt.Errorf("iterate pre-window deliveries: %w", err)
	}
	if err := rows.Close(); err != nil {
		return 0, fmt.Errorf("close pre-window deliveries: %w", err)
	}
	if len(candidates) == 0 {
		return 0, nil
	}

	now := o.now()
	var changes []store.TerminalChange
	err = o.withTx(ctx, func(tx *sql.Tx) error {
		if tx == nil {
			return fmt.Errorf("delivery: pre-window retirement requires database/sql transactions")
		}
		transitions := make([]store.TerminalTransition, 0, len(candidates))
		for _, candidate := range candidates {
			// The guarded touch acquires the write lock and rechecks every
			// predicate that would make retirement unsafe: kind, send-start
			// marker, state, claim owner, and the delivery's own state.
			touch, err := tx.ExecContext(ctx, `
UPDATE deliveries SET updated_at=updated_at
WHERE id=? AND state=? AND COALESCE(claimed_by,'')=?
 AND EXISTS (SELECT 1 FROM intents i WHERE i.id=deliveries.intent_id
  AND i.kind='quiet_prewindow' AND i.send_started_at IS NULL
  AND i.state IN ('pending','processing','held'))`,
				candidate.deliveryID, candidate.state, candidate.claimToken)
			if err != nil {
				return fmt.Errorf("guard pre-window delivery: %w", store.Translate(err))
			}
			affected, err := touch.RowsAffected()
			if err != nil {
				return fmt.Errorf("count guarded pre-window delivery: %w", err)
			}
			if affected != 1 {
				continue
			}
			transition := store.TerminalTransition{
				DeliveryID: candidate.deliveryID, FromState: candidate.state,
				ClaimToken: candidate.claimToken, State: "cancelled",
				Reason: preflightReason("prewindow_retired"),
				Retry:  store.RetryDisposition("not_retryable_before_send"), At: now,
			}
			if candidate.state == "pending" {
				transition.ClaimToken = ""
			}
			if candidate.state == "in_flight" {
				var attempt int
				if err := tx.QueryRowContext(ctx, `
SELECT COALESCE(MAX(attempt),0) FROM delivery_attempts
WHERE delivery_id=? AND finished_at IS NULL`, candidate.deliveryID).Scan(&attempt); err != nil {
					return fmt.Errorf("read open pre-window attempt: %w", store.Translate(err))
				}
				if attempt > 0 {
					transition.Attempt = &store.AttemptClosure{
						Number: attempt, Outcome: "cancelled",
						Facts: store.AttemptFacts{
							Stage: "preflight", Class: "none",
							Transmission: "not_attempted", Retry: "not_retryable_before_send",
						},
					}
				}
			}
			transitions = append(transitions, transition)
		}
		if len(transitions) == 0 {
			return nil
		}
		changes, err = store.SettleNotificationsTx(ctx, tx, transitions, func(ctx context.Context, tx *sql.Tx, change store.TerminalChange) error {
			_, err := o.resolveHeldIntents(ctx, tx, change.IntentID, "cancelled")
			return err
		})
		if err != nil {
			return fmt.Errorf("settle retired pre-window deliveries: %w", store.Translate(err))
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	emitCommittedDecisions(ctx, o.log, o.sqlDB(), changes, decisionRecord{
		kind: "quiet_prewindow", reason: "prewindow_retired",
	})
	return len(changes), nil
}
