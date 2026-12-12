package app

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/clock"
	"energy-mk/internal/delivery"
	"energy-mk/internal/identity"
	"energy-mk/internal/profile"
	"energy-mk/internal/store"
)

// profileIntents is the production profile intent adapter. Invalidation cancels
// the pending schedule-derived intents of one user's active profile together
// with their pending delivery and announcement-recipient rows; announcements
// and non-schedule work are never touched. Lead changes instead re-evaluate the
// same pending pre-warning rows in place, so a warning keeps its dedup key and
// delivery and can never be duplicated by a retry or a restart.
//
// A transaction-bound copy keeps every write in the same commit as the profile
// change that caused it, so a rejected or rolled-back change leaves every
// pending row in place.
type profileIntents struct {
	db        *sql.DB
	clock     clock.Clock
	log       *slog.Logger
	tx        *sql.Tx
	committed *[]profileTerminalChange
}

type profileTerminalChange struct {
	store.TerminalChange
	kind string
}

func (p *profileIntents) emitChanges(ctx context.Context, changes []profileTerminalChange) {
	for _, change := range changes {
		delivery.EmitCommittedDecisions(ctx, p.log, p.db, []store.TerminalChange{change.TerminalChange}, change.kind, 0, "", "")
	}
}

var (
	_ profile.TxIntentInvalidator   = (*profileIntents)(nil)
	_ profile.LeadIntentRescheduler = (*profileIntents)(nil)
)

func newProfileIntents(db *sql.DB, now clock.Clock) *profileIntents {
	if now == nil {
		now = clock.SystemClock{}
	}
	return &profileIntents{db: db, clock: now}
}

// WithTx binds a copy to the caller's transaction. The receiver stays usable
// for paths that do not run inside a menu transaction.
func (p *profileIntents) WithTx(tx *sql.Tx) profile.IntentInvalidator {
	if p == nil || tx == nil {
		return p
	}
	bound := *p
	bound.tx = tx
	bound.committed = new([]profileTerminalChange)
	return &bound
}

// EmitCommitted reports the rows captured by this transaction once its owner commits.
func (p *profileIntents) EmitCommitted(ctx context.Context) {
	if p == nil || p.committed == nil {
		return
	}
	changes := *p.committed
	*p.committed = nil
	p.emitChanges(ctx, changes)
}

// Invalidate cancels pending intents for userID. The reason is the profile
// change kind (scope_change, lead_change, deletion_requested) and is kept in
// the error context. Only pending rows are touched; processing, in-flight, and
// sent rows are never modified.
func (p *profileIntents) Invalidate(ctx context.Context, userID identity.UserID, reason string) error {
	if p == nil {
		return nil
	}
	if p.tx == nil && p.db == nil {
		return fmt.Errorf("invalidate %s intents for user %d: nil database", reason, userID)
	}
	err := p.cancelAll(ctx, userID, "", reason)
	if err != nil {
		return fmt.Errorf("invalidate %s intents for user %d: %w", reason, userID, err)
	}
	return nil
}

// InvalidateProfile confines a scope change to the pending schedule work of one
// profile. Sibling slots of the same user keep their pending intents and queued
// change generations, because their selection did not change.
func (p *profileIntents) InvalidateProfile(ctx context.Context, userID identity.UserID, profileID string, reason string) error {
	if p == nil {
		return nil
	}
	if profileID == "" {
		return fmt.Errorf("invalidate %s intents for user %d: empty profile", reason, userID)
	}
	if p.tx == nil && p.db == nil {
		return fmt.Errorf("invalidate %s intents for profile %s: nil database", reason, profileID)
	}
	err := p.cancelAll(ctx, userID, profileID, reason)
	if err != nil {
		return fmt.Errorf("invalidate %s intents for profile %s of user %d: %w", reason, profileID, userID, err)
	}
	return nil
}

// RescheduleLead re-evaluates the user's pending pre-warnings for minutes. An
// upcoming interval keeps its intent and delivery row; only not_before moves,
// clamped to the current time when the requested lead is already past. A
// pre-warning whose interval has started (or expired) is cancelled instead of
// replayed.
func (p *profileIntents) RescheduleLead(ctx context.Context, userID identity.UserID, minutes int, reason string) error {
	if p == nil {
		return nil
	}
	if p.tx == nil && p.db == nil {
		return fmt.Errorf("reschedule %s intents for user %d: nil database", reason, userID)
	}
	var cursor string
	var err error
	for {
		var next string
		var changes []profileTerminalChange
		err = p.transact(ctx, func(tx *sql.Tx) error {
			var inner error
			next, inner = p.reschedule(ctx, tx, userID, minutes, cursor, &changes)
			return inner
		})
		if err == nil && p.tx == nil {
			p.emitChanges(ctx, changes)
		} else if err == nil && p.committed != nil {
			*p.committed = append(*p.committed, changes...)
		}
		if err != nil || next == "" {
			break
		}
		cursor = next
	}
	if err != nil {
		return fmt.Errorf("reschedule %s intents for user %d: %w", reason, userID, err)
	}
	return nil
}

func (p *profileIntents) transact(ctx context.Context, fn func(*sql.Tx) error) error {
	if p.tx != nil {
		return fn(p.tx)
	}
	return store.WithTx(ctx, p.db, fn)
}

// Bound menu operations remain in the caller's single-user transaction so
// profile changes and their invalidations roll back together. Unbound calls
// commit each bounded selection independently.
func (p *profileIntents) cancelAll(ctx context.Context, userID identity.UserID, profileID, reason string) error {
	for {
		var count int
		var changes []profileTerminalChange
		err := p.transact(ctx, func(tx *sql.Tx) error {
			var err error
			count, err = p.cancel(ctx, tx, userID, profileID, reason, &changes)
			return err
		})
		if err == nil && p.tx == nil {
			p.emitChanges(ctx, changes)
		} else if err == nil && p.committed != nil {
			*p.committed = append(*p.committed, changes...)
		}
		if err != nil || count == 0 {
			return err
		}
	}
}

func (p *profileIntents) now() time.Time {
	return p.clock.Now().UTC().Truncate(time.Second)
}

// cancel cancels the pending intents selected by the change reason, closes the
// change generations they belong to, and prunes policy history they no longer
// need. A deletion stops every pending notification for the user,
// announcements included. Every other reason (scope change, lead change, or
// silence) is confined to pending schedule-derived intents. A non-empty
// profileID narrows the scope to one fixed slot; an empty profileID covers
// every active profile.
func (p *profileIntents) cancel(ctx context.Context, tx *sql.Tx, userID identity.UserID, profileID, reason string, changes *[]profileTerminalChange) (int, error) {
	terminalReason := profileCancellationReason(reason)
	if err := closeChangeGenerations(ctx, tx, userID, profileID, reason); err != nil {
		return 0, err
	}
	count := 0
	if reason == "quiet_change" || reason == profile.ReasonSilence || reason == profile.ReasonScopeChange || reason == profile.ReasonDeletion {
		now := formatTime(p.now())
		if err := collectProfileChanges(ctx, tx, changes, terminalReason, p.now(), `
UPDATE deliveries SET state='cancelled', diagnostic_version=1, terminal_at=?,
 terminal_reason_code=?, terminal_description_version=1, retry_disposition='not_retryable_before_send',
 claimed_by=NULL, claimed_until=NULL, updated_at=?
WHERE state='in_flight' AND intent_id IN (
 SELECT id FROM intents WHERE user_id=? AND state='processing'
 AND send_started_at IS NULL AND (?='' OR profile_id=?) AND kind IN ('quiet_prewindow','quiet_postwindow')
 ORDER BY id LIMIT 100) RETURNING id,intent_id,(SELECT kind FROM intents WHERE id=deliveries.intent_id)`, now, terminalReason, now, int64(userID), profileID, profileID); err != nil {
			return 0, fmt.Errorf("cancel claimed quiet deliveries: %w", store.Translate(err))
		}
		result, err := tx.ExecContext(ctx, `
UPDATE intents SET state='cancelled', updated_at=?
WHERE id IN (SELECT id FROM intents WHERE user_id=? AND state='processing' AND send_started_at IS NULL
 AND (?='' OR profile_id=?) AND kind IN ('quiet_prewindow','quiet_postwindow') ORDER BY id LIMIT 100)`, now, int64(userID), profileID, profileID)
		if err != nil {
			return 0, fmt.Errorf("cancel claimed quiet intents: %w", store.Translate(err))
		}
		n, err := result.RowsAffected()
		if err != nil {
			return 0, fmt.Errorf("count claimed quiet intents: %w", err)
		}
		count = int(n)
	}
	if count < 100 {
		ids, err := p.pendingIntentIDs(ctx, tx, userID, profileID, reason, 100-count)
		if err != nil {
			return 0, err
		}
		if len(ids) > 0 {
			if err := cancelIntentRows(ctx, tx, userID, ids, p.now(), terminalReason, changes); err != nil {
				return 0, err
			}
			count += len(ids)
		}
	}
	if reason != "quiet_change" {
		if err := prunePolicyHistory(ctx, tx, userID, reason); err != nil {
			return 0, err
		}
	}
	return count, nil
}

func profileCancellationReason(reason string) string {
	switch reason {
	case profile.ReasonScopeChange:
		return "scope_changed"
	case profile.ReasonSilence:
		return "notifications_disabled"
	case profile.ReasonDeletion:
		return "deletion_requested"
	default:
		return "profile_changed"
	}
}

// closeChangeGenerations closes the still-unresolved batch generations of the
// changed profile in the same transaction as the intent cancellation. A scope
// change or a silence makes the queued digest for the previous state
// irrelevant (settings_off); a deletion invalidates it outright. A lead change
// never closes generations because fixed deadlines do not move with the
// warning lead. An empty profileID closes every generation of the user.
func closeChangeGenerations(ctx context.Context, tx *sql.Tx, userID identity.UserID, profileID string, reason string) error {
	var closeReason string
	switch reason {
	case profile.ReasonScopeChange, profile.ReasonSilence:
		closeReason = "settings_off"
	case profile.ReasonDeletion:
		closeReason = "invalidated"
	default:
		return nil
	}
	query := `
UPDATE change_batches SET state = 'closed', close_reason = ?
WHERE state <> 'closed' AND profile_id IN (SELECT id FROM profiles WHERE user_id = ?)`
	args := []any{closeReason, int64(userID)}
	if profileID != "" {
		query = `
UPDATE change_batches SET state = 'closed', close_reason = ?
WHERE state <> 'closed' AND profile_id = ?
  AND profile_id IN (SELECT id FROM profiles WHERE user_id = ?)`
		args = []any{closeReason, profileID, int64(userID)}
	}
	if _, err := tx.ExecContext(ctx, query, args...); err != nil {
		return fmt.Errorf("close %s change generations for user %d: %w", closeReason, userID, store.Translate(err))
	}
	return nil
}

// prunePolicyHistory removes the policy rows no unresolved generation of the
// user can still need. The oldest unresolved deadline is the earliest instant
// a queued digest will be judged at; a closed row ended at or before it can
// never cover that instant. The open row is always kept. A deletion removes
// every row for the user. Silence never prunes: its historical pause chain
// stays intact, and the digest pause-policy boundary still judges it.
func prunePolicyHistory(ctx context.Context, tx *sql.Tx, userID identity.UserID, reason string) error {
	if reason == profile.ReasonSilence {
		return nil
	}
	if reason == profile.ReasonDeletion {
		if _, err := tx.ExecContext(ctx, `DELETE FROM profile_policy_history WHERE user_id = ?`, int64(userID)); err != nil {
			return fmt.Errorf("remove policy history for user %d: %w", userID, store.Translate(err))
		}
		return nil
	}

	var oldest sql.NullString
	if err := tx.QueryRowContext(ctx, `
SELECT MIN(b.deadline) FROM change_batches b
JOIN profiles p ON p.id = b.profile_id
WHERE p.user_id = ? AND b.state <> 'closed'`, int64(userID)).Scan(&oldest); err != nil {
		return fmt.Errorf("read oldest unresolved generation for user %d: %w", userID, store.Translate(err))
	}
	var err error
	if oldest.Valid {
		_, err = tx.ExecContext(ctx, `
DELETE FROM profile_policy_history
WHERE user_id = ? AND effective_to IS NOT NULL AND effective_to <= ?`,
			int64(userID), oldest.String)
	} else {
		_, err = tx.ExecContext(ctx, `
DELETE FROM profile_policy_history WHERE user_id = ? AND effective_to IS NOT NULL`,
			int64(userID))
	}
	if err != nil {
		return fmt.Errorf("prune policy history for user %d: %w", userID, store.Translate(err))
	}
	return nil
}

func (p *profileIntents) pendingIntentIDs(ctx context.Context, tx *sql.Tx, userID identity.UserID, profileID string, reason string, limit int) ([]string, error) {
	if reason == profile.ReasonDeletion {
		rows, err := tx.QueryContext(ctx, `
SELECT id FROM intents WHERE user_id=? AND state='pending' AND send_started_at IS NULL ORDER BY id LIMIT ?`, int64(userID), limit)
		if err != nil {
			return nil, fmt.Errorf("select pending intents: %w", store.Translate(err))
		}
		defer rows.Close()
		var ids []string
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				return nil, fmt.Errorf("scan pending intent: %w", err)
			}
			ids = append(ids, id)
		}
		if err := rows.Err(); err != nil {
			return nil, fmt.Errorf("iterate pending intents: %w", err)
		}
		return ids, nil
	}

	// The profile still holds the previous scope when invalidation runs, so the
	// edited profile id is also the old-scope owner of the pending work.
	query := `
SELECT i.id, i.kind FROM intents i
JOIN profiles p ON p.id = i.profile_id
WHERE i.user_id=? AND i.state='pending' AND i.send_started_at IS NULL AND p.user_id=? AND p.active=1`
	args := []any{int64(userID), int64(userID)}
	if profileID != "" {
		query += ` AND i.profile_id=?`
		args = append(args, profileID)
	}
	query += ` ORDER BY i.id`
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("select pending schedule intents: %w", store.Translate(err))
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id, kind string
		if err := rows.Scan(&id, &kind); err != nil {
			return nil, fmt.Errorf("scan pending schedule intent: %w", err)
		}
		if (reason == "quiet_change" && (alert.Kind(kind) == alert.KindQuietPrewindow || alert.Kind(kind) == alert.KindQuietPostwindow)) ||
			(reason != "quiet_change" && alert.Kind(kind).ScheduleDerived()) {
			ids = append(ids, id)
			if len(ids) == limit {
				break
			}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate pending schedule intents: %w", err)
	}
	return ids, nil
}

// reschedule re-evaluates the pending pre-warnings of the user's active
// profile. Selecting the pending rows first and closing the cursor before any
// write keeps the update safe on a single SQLite connection.
func (p *profileIntents) reschedule(ctx context.Context, tx *sql.Tx, userID identity.UserID, minutes int, cursor string, changes *[]profileTerminalChange) (string, error) {
	now := p.now()
	rows, err := tx.QueryContext(ctx, `
SELECT i.id, i.payload, i.expires_at FROM intents i
JOIN profiles p ON p.id = i.profile_id
WHERE i.user_id=? AND i.state='pending' AND i.send_started_at IS NULL AND p.user_id=? AND p.active=1 AND i.kind=? AND i.id>?
ORDER BY i.id LIMIT 100`,
		int64(userID), int64(userID), string(alert.KindPrewarning), cursor)
	if err != nil {
		return "", fmt.Errorf("select pending pre-warnings: %w", store.Translate(err))
	}

	type pending struct {
		id        string
		notBefore string
	}
	type storedPrewarning struct {
		id, payload, expiresAt string
	}
	// The cursor is drained and closed before any write so a malformed row can
	// abort the whole change without a partial update on a single connection.
	var stored []storedPrewarning
	for rows.Next() {
		var row storedPrewarning
		if err := rows.Scan(&row.id, &row.payload, &row.expiresAt); err != nil {
			rows.Close()
			return "", fmt.Errorf("scan pending pre-warning: %w", err)
		}
		stored = append(stored, row)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return "", fmt.Errorf("iterate pending pre-warnings: %w", err)
	}
	if err := rows.Close(); err != nil {
		return "", fmt.Errorf("close pending pre-warnings: %w", err)
	}

	lead := time.Duration(minutes) * time.Minute
	var upcoming []pending
	var stale []string
	for _, row := range stored {
		var payload alert.Payload
		if err := json.Unmarshal([]byte(row.payload), &payload); err != nil {
			return "", fmt.Errorf("decode pending pre-warning %s: %w", row.id, err)
		}
		if payload.Primary == nil || payload.Primary.Start.IsZero() {
			return "", fmt.Errorf("pending pre-warning %s has no interval start", row.id)
		}
		start := payload.Primary.Start.UTC()
		expiresAt, err := time.Parse(time.RFC3339, row.expiresAt)
		if err != nil {
			return "", fmt.Errorf("parse pending pre-warning %s expiry: %w", row.id, err)
		}
		if !now.Before(start) || !now.Before(expiresAt) {
			stale = append(stale, row.id)
			continue
		}
		due := start.Add(-lead)
		if due.Before(now) {
			due = now
		}
		upcoming = append(upcoming, pending{id: row.id, notBefore: due.UTC().Format(time.RFC3339)})
	}

	if len(stale) > 0 {
		if err := cancelIntentRows(ctx, tx, userID, stale, now, "expired", changes); err != nil {
			return "", err
		}
	}
	stamp := now.Format(time.RFC3339)
	for _, row := range upcoming {
		if _, err := tx.ExecContext(ctx, `
UPDATE intents SET not_before=?, updated_at=? WHERE id=? AND state='pending'`,
			row.notBefore, stamp, row.id); err != nil {
			return "", fmt.Errorf("reschedule pre-warning %s: %w", row.id, store.Translate(err))
		}
	}
	if len(stored) == 100 {
		return stored[len(stored)-1].id, nil
	}
	return "", nil
}

// cancelIntentRows cancels the given pending intents and the pending delivery
// and announcement-recipient rows linked to them. Linked rows are cancelled
// while their intents are still pending, so the update order cannot miss them.
func cancelIntentRows(ctx context.Context, tx *sql.Tx, userID identity.UserID, ids []string, now time.Time, reason string, changes *[]profileTerminalChange) error {
	stamp := now.UTC().Format(time.RFC3339)
	list := strings.TrimSuffix(strings.Repeat("?,", len(ids)), ",")
	args := func() []any {
		values := make([]any, 0, len(ids)+2)
		values = append(values, stamp, int64(userID))
		for _, id := range ids {
			values = append(values, id)
		}
		return values
	}

	if _, err := tx.ExecContext(ctx, `
UPDATE announcement_recipients SET state='cancelled', updated_at=?
WHERE user_id=? AND state='pending' AND intent_id IN (`+list+`)`, args()...); err != nil {
		return fmt.Errorf("cancel announcement rows: %w", store.Translate(err))
	}
	deliveryArgs := append([]any{stamp, reason}, args()...)
	if err := collectProfileChanges(ctx, tx, changes, reason, now, `
UPDATE deliveries SET state='cancelled', diagnostic_version=1, terminal_at=?,
 terminal_reason_code=?, terminal_description_version=1, retry_disposition='not_retryable_before_send',
 claimed_by=NULL, claimed_until=NULL, updated_at=?
WHERE user_id=? AND state='pending' AND intent_id IN (`+list+`) RETURNING id,intent_id,(SELECT kind FROM intents WHERE id=deliveries.intent_id)`, deliveryArgs...); err != nil {
		return fmt.Errorf("cancel deliveries: %w", store.Translate(err))
	}
	if _, err := tx.ExecContext(ctx, `
UPDATE intents SET state='cancelled', updated_at=?
WHERE user_id=? AND state='pending' AND id IN (`+list+`)`, args()...); err != nil {
		return fmt.Errorf("cancel intents: %w", store.Translate(err))
	}
	return nil
}

func collectProfileChanges(ctx context.Context, tx *sql.Tx, changes *[]profileTerminalChange, reason string, at time.Time, query string, args ...any) error {
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return store.Translate(err)
	}
	for rows.Next() {
		change := profileTerminalChange{TerminalChange: store.TerminalChange{State: "cancelled", Reason: store.ReasonCode(reason), DescriptionVersion: 1, At: at}}
		if err := rows.Scan(&change.DeliveryID, &change.IntentID, &change.kind); err != nil {
			rows.Close()
			return err
		}
		*changes = append(*changes, change)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	return rows.Close()
}
