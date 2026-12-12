package store

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

// TerminalTransition names an exact expected delivery state and claim. Pending
// transitions cannot touch an intent with a committed send-start. Attempt, when
// nonnil, closes exactly the named open attempt in the same transaction.
type TerminalTransition struct {
	DeliveryID, FromState, ClaimToken, State string
	Reason                                   ReasonCode
	Retry                                    RetryDisposition
	At                                       time.Time
	MessageID                                int64
	Attempt                                  *AttemptClosure
}

type AttemptClosure struct {
	Number  int
	Outcome string
	Facts   AttemptFacts
}

// TerminalChange is tentative until the enclosing transaction commits. It never
// contains preselected or unmatched rows.
type TerminalChange struct {
	DeliveryID, IntentID, State string
	Reason                      ReasonCode
	DescriptionVersion          int
	At                          time.Time
}

// TerminalEffect integrates existing batch/held/frozen effects. It runs only for
// a changed row, on the same transaction, and must not perform external I/O or
// log success. Any error requires rollback of the entire transaction.
type TerminalEffect func(context.Context, *sql.Tx, TerminalChange) error

// SettleNotifications commits at most 100 transitions, including announcement
// ledger and supplied batch effects. No changes are returned on commit failure.
// The caller owns after-commit logging, using only the returned rows.
func SettleNotifications(ctx context.Context, db *sql.DB, transitions []TerminalTransition, effect TerminalEffect) ([]TerminalChange, error) {
	var changed []TerminalChange
	err := WithTx(ctx, db, func(tx *sql.Tx) error {
		var err error
		changed, err = SettleNotificationsTx(ctx, tx, transitions, effect)
		return err
	})
	if err != nil {
		return nil, err
	}
	return changed, nil
}

// SettleNotificationsTx composes with existing enqueue/batch transactions.
// Caller must roll back on every error and may publish changes only after commit.
func SettleNotificationsTx(ctx context.Context, tx *sql.Tx, transitions []TerminalTransition, effect TerminalEffect) ([]TerminalChange, error) {
	if len(transitions) > 100 {
		return nil, &DecisionMappingError{Field: "terminal batch size"}
	}
	var changed []TerminalChange
	for _, p := range transitions {
		if err := p.validate(); err != nil {
			return nil, err
		}
		var reason, version, attempt any
		if p.State != "sent" {
			_, v, err := ReasonDescription(ctx, tx, p.Reason)
			if err != nil {
				return nil, err
			}
			reason, version = string(p.Reason), v
			if p.Attempt != nil {
				attempt = p.Attempt.Number
			}
		}
		row := TerminalChange{DeliveryID: p.DeliveryID, State: p.State, Reason: p.Reason, At: p.At}
		stamp := p.At.UTC().Format(time.RFC3339Nano)
		err := tx.QueryRowContext(ctx, `UPDATE deliveries SET state=?,diagnostic_version=1,terminal_at=?,terminal_reason_code=?,terminal_description_version=?,terminal_attempt=?,retry_disposition=?,claimed_by=NULL,claimed_until=NULL,next_attempt_at=NULL,telegram_message_id=CASE WHEN ?='sent' THEN ? ELSE telegram_message_id END,sent_at=CASE WHEN ?='sent' THEN ? ELSE sent_at END,updated_at=?
WHERE id=? AND state=? AND COALESCE(claimed_by,'')=?
AND (?<>'pending' OR EXISTS(SELECT 1 FROM intents i WHERE i.id=deliveries.intent_id AND i.send_started_at IS NULL))
RETURNING intent_id`, p.State, stamp, reason, version, attempt, string(p.Retry), p.State, p.MessageID, p.State, stamp, stamp, p.DeliveryID, p.FromState, p.ClaimToken, p.FromState).Scan(&row.IntentID)
		if err == sql.ErrNoRows {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("settle notification: %w", Translate(err))
		}
		if p.State != "sent" {
			row.DescriptionVersion = 1
		}
		if p.Attempt != nil {
			ok, err := CloseNotificationAttemptTx(ctx, tx, p.DeliveryID, *p.Attempt, p.At)
			if err != nil {
				return nil, err
			}
			if !ok {
				return nil, fmt.Errorf("settle notification: open attempt missing")
			}
		}
		if _, err = tx.ExecContext(ctx, `UPDATE intents SET state=?,updated_at=? WHERE id=?`, p.State, stamp, row.IntentID); err != nil {
			return nil, fmt.Errorf("settle notification intent: %w", Translate(err))
		}
		if _, err = tx.ExecContext(ctx, `UPDATE announcement_recipients SET state=?,updated_at=? WHERE intent_id=?`, p.State, stamp, row.IntentID); err != nil {
			return nil, fmt.Errorf("settle notification ledger: %w", Translate(err))
		}
		if effect != nil {
			if err = effect(ctx, tx, row); err != nil {
				return nil, err
			}
		}
		changed = append(changed, row)
	}
	return changed, nil
}

func (p TerminalTransition) validate() error {
	if p.DeliveryID == "" || p.At.IsZero() {
		return &DecisionMappingError{Field: "terminal identity"}
	}
	if p.FromState != "pending" && p.FromState != "in_flight" {
		return &DecisionMappingError{Field: "terminal guard"}
	}
	if p.FromState == "pending" && p.ClaimToken != "" {
		return &DecisionMappingError{Field: "pending claim"}
	}
	if err := closed("terminal state", p.State, "sent failed uncertain cancelled skipped blocked"); err != nil {
		return err
	}
	if err := p.Retry.Validate(); err != nil {
		return err
	}
	if p.State == "sent" {
		if p.Reason != "" || p.FromState != "in_flight" {
			return &DecisionMappingError{Field: "sent reason or guard"}
		}
	} else if err := p.Reason.Validate(); err != nil {
		return err
	}
	if p.Attempt != nil {
		return p.Attempt.validate()
	}
	return nil
}

func (a AttemptClosure) validate() error {
	if a.Number <= 0 {
		return &DecisionMappingError{Field: "attempt number"}
	}
	if err := closed("attempt outcome", a.Outcome, "accepted undelivered uncertain cancelled"); err != nil {
		return err
	}
	return a.Facts.Validate()
}

// CloseNotificationAttemptTx records observed facts only on an open attempt.
// Caller must guard ownership in this transaction before calling; false is a
// no-op, not permission to release/retry. It does not release an in-flight row.
func CloseNotificationAttemptTx(ctx context.Context, tx *sql.Tx, deliveryID string, a AttemptClosure, at time.Time) (bool, error) {
	if err := a.validate(); err != nil {
		return false, err
	}
	if at.IsZero() {
		return false, &DecisionMappingError{Field: "attempt time"}
	}
	var httpStatus, apiStatus any
	if a.Facts.HTTPStatus != 0 {
		httpStatus = a.Facts.HTTPStatus
	}
	if a.Facts.APIStatus != 0 {
		apiStatus = a.Facts.APIStatus
	}
	r, err := tx.ExecContext(ctx, `UPDATE delivery_attempts SET finished_at=?,outcome=?,diagnostic_version=1,transport_stage=?,transport_class=?,http_status=?,api_status=?,transmission_knowledge=?,retry_disposition=? WHERE delivery_id=? AND attempt=? AND finished_at IS NULL`, at.UTC().Format(time.RFC3339Nano), a.Outcome, string(a.Facts.Stage), string(a.Facts.Class), httpStatus, apiStatus, string(a.Facts.Transmission), string(a.Facts.Retry), deliveryID, a.Number)
	if err != nil {
		return false, fmt.Errorf("close notification attempt: %w", Translate(err))
	}
	n, err := r.RowsAffected()
	return n > 0, err
}

// RecordNotificationAttemptTx persists a known non-acceptance and retry plan
// while keeping the delivery protected in-flight. Release is a separate caller
// transaction, permitted only after this transaction commits successfully.
// Errors require rollback; false means no ownership/open-attempt match.
func RecordNotificationAttemptTx(ctx context.Context, tx *sql.Tx, deliveryID, claim string, a AttemptClosure, at, next time.Time) (bool, error) {
	if err := a.validate(); err != nil {
		return false, err
	}
	if claim == "" || at.IsZero() || !next.After(at) || a.Outcome != "undelivered" || a.Facts.Retry != "retry_scheduled" || (a.Facts.Transmission != "response_received" && a.Facts.Transmission != "pre_transmission_failure") {
		return false, &DecisionMappingError{Field: "retry observation"}
	}
	r, err := tx.ExecContext(ctx, `UPDATE deliveries SET diagnostic_version=1,retry_disposition='retry_scheduled',next_attempt_at=?,updated_at=?
WHERE id=? AND state='in_flight' AND claimed_by=?
AND EXISTS(SELECT 1 FROM delivery_attempts a WHERE a.delivery_id=deliveries.id AND a.attempt=? AND a.finished_at IS NULL
AND a.attempt=(SELECT MAX(b.attempt) FROM delivery_attempts b WHERE b.delivery_id=deliveries.id))`, next.UTC().Format(time.RFC3339Nano), at.UTC().Format(time.RFC3339Nano), deliveryID, claim, a.Number)
	if err != nil {
		return false, fmt.Errorf("record notification retry: %w", Translate(err))
	}
	n, err := r.RowsAffected()
	if err != nil {
		return false, err
	}
	if n == 0 {
		return false, nil
	}
	return CloseNotificationAttemptTx(ctx, tx, deliveryID, a, at)
}
