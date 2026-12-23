package delivery

import (
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"energy-mk/internal/logging"
	"energy-mk/internal/store"
)

// frozenGroupPrefix rebuilds the canonical fixed-width frozen key prefix for a
// group already decoded by store.FrozenGroupOfKey.
func frozenGroupPrefix(group string) string {
	return "frozen:" + hex.EncodeToString([]byte(group)) + ":"
}

const (
	changeTimelineGroupPrefix = "change-timeline-group|"
	tomrevTimelineGroupPrefix = "tomrev-timeline-group|"
)

// isOrderedFrozenGroup reports whether a decoded frozen group belongs to an
// ordered continuation set. Quiet groups are never touched by the tail
// canceller, so their multipart delivery behavior is unchanged.
func isOrderedFrozenGroup(group string) bool {
	return strings.HasPrefix(group, "tompub-group|") || strings.HasPrefix(group, "digest-group|") ||
		strings.HasPrefix(group, changeTimelineGroupPrefix) || strings.HasPrefix(group, tomrevTimelineGroupPrefix)
}

// rootAcceptedFrozenGroup reports groups whose tails can only exist after
// their root was durably accepted. Digest and both timeline groups create
// tails inside the root's settlement transaction; publication groups freeze
// every part at evaluation and need a committed earlier part first.
func rootAcceptedFrozenGroup(group string) bool {
	return strings.HasPrefix(group, "digest-group|") ||
		strings.HasPrefix(group, changeTimelineGroupPrefix) || strings.HasPrefix(group, tomrevTimelineGroupPrefix)
}

// checkDigestFreshness runs the optional digest supersession check for one
// frozen digest continuation part inside the send-start transaction. A part
// without its frozen identity is corrupted: the error aborts the transaction
// with no terminal write, and the attempt is never treated as unsuperseded.
func (o *Outbox) checkDigestFreshness(ctx context.Context, tx *sql.Tx, profileID, sourceID string, payload intentPayload) (bool, error) {
	if o.digests == nil {
		return false, fmt.Errorf("delivery: digest freshness hook missing")
	}
	if payload.Region == "" || payload.Operator == "" || payload.Queue == "" ||
		payload.DateLabel == "" || payload.FrozenRoot == "" {
		return false, fmt.Errorf("delivery: frozen digest part missing identity fields")
	}
	superseded, err := o.digests.SupersededByNewerDigest(ctx, tx, DigestIdentity{
		ProfileID:  profileID,
		SourceID:   sourceID,
		RegionID:   payload.Region,
		OperatorID: payload.Operator,
		QueueKey:   payload.Queue,
		DateLabel:  payload.DateLabel,
	}, payload.FrozenRoot)
	if err != nil {
		return false, fmt.Errorf("delivery: digest freshness check: %w", err)
	}
	return superseded, nil
}

// checkPublicationFreshness runs the optional publication supersession check
// for one frozen publication part inside the send-start transaction. A
// missing authoritative snapshot arrives as an error wrapping
// ErrPublicationUnavailable and cancels the attempt as publication_unavailable
// instead of sending a stale revision.
func (o *Outbox) checkPublicationFreshness(ctx context.Context, tx *sql.Tx, profileID, sourceID string, payload intentPayload) (superseded bool, unavailable bool, err error) {
	if o.publications == nil {
		return false, false, fmt.Errorf("delivery: publication freshness hook missing")
	}
	if payload.Region == "" || payload.Operator == "" || payload.Queue == "" ||
		payload.DateLabel == "" || payload.SnapshotDigest == "" {
		return false, false, fmt.Errorf("delivery: frozen publication part missing identity fields")
	}
	superseded, err = o.publications.Superseded(ctx, tx, PublicationIdentity{
		ProfileID:      profileID,
		SourceID:       sourceID,
		RegionID:       payload.Region,
		OperatorID:     payload.Operator,
		QueueKey:       payload.Queue,
		DateLabel:      payload.DateLabel,
		SnapshotDigest: payload.SnapshotDigest,
	})
	if err == nil {
		return superseded, false, nil
	}
	if errors.Is(err, ErrPublicationUnavailable) {
		return false, true, nil
	}
	return false, false, fmt.Errorf("delivery: publication freshness check: %w", err)
}

// frozenCancellation is the post-commit record of a frozen tail cancellation.
// The zero value means no ordered frozen group was touched. It carries only
// the identifiers and count used by the redacted production diagnostic.
type frozenCancellation struct {
	group     string
	key       string
	kind      string
	outcome   string
	cancelled int64
	changes   []store.TerminalChange
	more      bool
}

// cancelFrozenSuccessors cancels every later part of a frozen digest or
// publication group inside the caller's terminal transaction, after the
// predecessor reached a non-sent terminal outcome. The predecessor's own
// guarded delivery transition is the caller's first write and claim recheck,
// so this only runs for a terminal outcome that stands. Earlier accepted
// parts are never recalled. The caller logs the returned record only after
// the transaction commits, so a rollback never claims successors were
// cancelled.
//
// Successor intents and their pending deliveries become cancelled with the
// structured-log reason part_predecessor_<outcome>; the predecessor outcome
// itself is not persisted, so the partial group stays visible in intent
// states and diagnostics. Quiet frozen groups are untouched. finishSent,
// retry, and defer never call this.
func (o *Outbox) cancelFrozenSuccessors(ctx context.Context, tx *sql.Tx, item claimed, outcome string) (frozenCancellation, error) {
	var result frozenCancellation
	group, ok := store.FrozenGroupOfKey(item.Key)
	if !ok || !isOrderedFrozenGroup(group) {
		return result, nil
	}
	prefix := frozenGroupPrefix(group)
	now := o.now()
	reason := "predecessor_terminal"
	if outcome == "uncertain" {
		reason = "predecessor_uncertain"
	}
	if outcome == "shutdown" {
		reason = "shutdown"
	}
	limit := 99
	rows, err := tx.QueryContext(ctx, `
UPDATE deliveries SET state='cancelled', diagnostic_version=1, terminal_at=?,
 terminal_reason_code=?, terminal_description_version=1, retry_disposition='not_retryable_before_send',
 claimed_by=NULL, claimed_until=NULL, updated_at=?
WHERE state='pending' AND intent_id IN (
 SELECT i.id FROM intents i JOIN deliveries d ON d.intent_id=i.id AND d.state='pending'
 WHERE i.dedup_key >= ? AND i.dedup_key < ? AND i.dedup_key > ?
 AND i.state IN ('pending','held') AND i.send_started_at IS NULL
 ORDER BY i.dedup_key LIMIT ?)
RETURNING id, intent_id`, formatTime(now), reason, formatTime(now), prefix, prefix+"~", item.Key, limit)
	if err != nil {
		return result, fmt.Errorf("cancel frozen successor deliveries: %w", store.Translate(err))
	}
	var changes []store.TerminalChange
	for rows.Next() {
		change := store.TerminalChange{State: "cancelled", Reason: store.ReasonCode(reason), DescriptionVersion: 1, At: now}
		if err := rows.Scan(&change.DeliveryID, &change.IntentID); err != nil {
			rows.Close()
			return result, fmt.Errorf("scan cancelled frozen successor: %w", err)
		}
		changes = append(changes, change)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return result, fmt.Errorf("iterate cancelled frozen successors: %w", err)
	}
	if err := rows.Close(); err != nil {
		return result, fmt.Errorf("close cancelled frozen successors: %w", err)
	}
	for _, change := range changes {
		if _, err := tx.ExecContext(ctx, `UPDATE intents SET state='cancelled', updated_at=? WHERE id=? AND state IN ('pending','held') AND send_started_at IS NULL`, formatTime(now), change.IntentID); err != nil {
			return result, fmt.Errorf("cancel frozen successor intent: %w", store.Translate(err))
		}
	}
	result = frozenCancellation{group: group, key: item.Key, kind: item.Kind, outcome: outcome, cancelled: int64(len(changes)), changes: changes, more: len(changes) == limit}
	return result, nil
}

// logFrozenSuccessors emits the redacted partial-group diagnostic after the
// terminal transaction commits. It is a no-op for intents outside an ordered
// frozen group.
func (o *Outbox) logFrozenSuccessors(ctx context.Context, result frozenCancellation) {
	if result.group == "" {
		return
	}
	emitCommittedDecisions(ctx, o.log, o.sqlDB(), result.changes, decisionRecord{kind: result.kind})
	o.log.InfoContext(ctx, "frozen successors cancelled",
		"kind", result.kind, "reason", "part_predecessor_"+result.outcome,
		"cancelled", result.cancelled)
}

// drainFrozenSuccessors emits committed changes and settles remaining chunks
// independently. A later storage failure cannot undo the predecessor outcome.
func (o *Outbox) drainFrozenSuccessors(ctx context.Context, result frozenCancellation) error {
	for {
		o.logFrozenSuccessors(ctx, result)
		if !result.more {
			return nil
		}
		var next frozenCancellation
		err := o.withTx(ctx, func(tx *sql.Tx) error {
			var err error
			next, err = o.cancelFrozenSuccessors(ctx, tx, claimed{Key: result.key, Kind: result.kind}, result.outcome)
			return err
		})
		if err != nil {
			logging.EmitContext(ctx, o.log, slog.LevelError, logging.MsgInternalStorageFault,
				logging.Component("storage"), logging.Stage("delivery"),
				logging.Operation("cancel_frozen_successors"), logging.ErrorClass("internal"))
			return err
		}
		result = next
	}
}

// reconcileFrozenSuccessors resumes a partially committed tail cancellation.
// The earliest terminal predecessor determines the original cancellation reason.
func (o *Outbox) reconcileFrozenSuccessors(ctx context.Context) error {
	for {
		var item claimed
		var state, reason string
		err := o.db.QueryRowContext(ctx, `
SELECT p.dedup_key, p.kind, p.state, COALESCE(pd.terminal_reason_code,'')
FROM intents p JOIN deliveries pd ON pd.intent_id=p.id
WHERE (p.dedup_key LIKE 'frozen:6469676573742d67726f75707c%'
    OR p.dedup_key LIKE 'frozen:746f6d7075622d67726f75707c%'
    OR p.dedup_key LIKE 'frozen:6368616e67652d74696d656c696e652d67726f75707c%'
    OR p.dedup_key LIKE 'frozen:746f6d7265762d74696d656c696e652d67726f75707c%')
 AND p.state IN ('cancelled','failed','blocked','skipped','expired','uncertain')
 AND EXISTS (
  SELECT 1 FROM intents s JOIN deliveries sd ON sd.intent_id=s.id
  WHERE s.dedup_key >= substr(p.dedup_key,1,length(p.dedup_key)-21)
   AND s.dedup_key < substr(p.dedup_key,1,length(p.dedup_key)-21) || '~'
   AND s.dedup_key > p.dedup_key
   AND s.state IN ('pending','held') AND s.send_started_at IS NULL
   AND sd.state='pending')
ORDER BY p.dedup_key LIMIT 1`).Scan(&item.Key, &item.Kind, &state, &reason)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("find frozen successors to reconcile: %w", store.Translate(err))
		}
		outcome := state
		if reason == "shutdown" {
			outcome = "shutdown"
		} else if reason == "predecessor_uncertain" {
			outcome = "uncertain"
		}
		var result frozenCancellation
		err = o.withTx(ctx, func(tx *sql.Tx) error {
			var err error
			result, err = o.cancelFrozenSuccessors(ctx, tx, item, outcome)
			return err
		})
		if err != nil {
			logging.EmitContext(ctx, o.log, slog.LevelError, logging.MsgInternalStorageFault,
				logging.Component("storage"), logging.Stage("delivery"),
				logging.Operation("cancel_frozen_successors"), logging.ErrorClass("internal"))
			return fmt.Errorf("reconcile frozen successors: %w", err)
		}
		if err := o.drainFrozenSuccessors(ctx, result); err != nil {
			return fmt.Errorf("reconcile frozen successors: %w", err)
		}
	}
}

// shutdownContinuationTimeout bounds the database work that cancels unclaimed
// frozen continuation parts after the worker context has been cancelled.
const shutdownContinuationTimeout = 5 * time.Second

// shutdownContinuation is one frozen-group row inspected during shutdown.
type shutdownContinuation struct {
	id    string
	key   string
	kind  string
	state string
}

// CancelShutdownContinuations cancels unclaimed pending continuation parts of
// ordered frozen groups once no outbox send can be in flight. Digest tail rows
// exist only after their root part was durably accepted, so every pending
// digest tail is cancelled. A publication group is only touched after one of
// its earlier parts started delivery; a group whose first part is still queued
// survives the restart and delivers normally. Quiet and unrelated groups are
// never touched. The database work is bounded independently of ctx, so a
// cancelled shutdown context still lets the cleanup finish.
func (o *Outbox) CancelShutdownContinuations(ctx context.Context) error {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownContinuationTimeout)
	defer cancel()
	rows, err := o.db.QueryContext(cleanupCtx, `
SELECT id, dedup_key, kind, state FROM intents
WHERE dedup_key LIKE 'frozen:%'
  AND state IN ('pending','processing','sending','sent','uncertain')
ORDER BY dedup_key`)
	if err != nil {
		return fmt.Errorf("find shutdown frozen continuations: %w", store.Translate(err))
	}
	var entries []shutdownContinuation
	for rows.Next() {
		var entry shutdownContinuation
		if err := rows.Scan(&entry.id, &entry.key, &entry.kind, &entry.state); err != nil {
			rows.Close()
			return fmt.Errorf("scan shutdown frozen continuation: %w", err)
		}
		entries = append(entries, entry)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return fmt.Errorf("iterate shutdown frozen continuations: %w", err)
	}
	rows.Close()

	group := ""
	progressed := false
	var firstPending *shutdownContinuation
	flush := func() error {
		if firstPending == nil || !isOrderedFrozenGroup(group) {
			return nil
		}
		// Digest tails cannot exist before their root was accepted; a
		// publication group is only a continuation once a part started.
		if !rootAcceptedFrozenGroup(group) && !progressed {
			return nil
		}
		// Commit the first part with up to 99 successors, then drain the
		// remainder in independent transactions.
		if err := o.cancelShutdownContinuation(cleanupCtx, *firstPending); err != nil {
			return err
		}
		return nil
	}
	for i := range entries {
		entry := &entries[i]
		current, ok := store.FrozenGroupOfKey(entry.key)
		if !ok {
			current = ""
		}
		if current != group {
			if err := flush(); err != nil {
				return err
			}
			group, progressed, firstPending = current, false, nil
		}
		if entry.state == "pending" {
			if firstPending == nil {
				firstPending = entry
			}
			continue
		}
		if firstPending == nil {
			progressed = true
		}
	}
	return flush()
}

// cancelShutdownContinuation settles the first unclaimed part and its tail in
// bounded transactions, without touching any committed send-start.
func (o *Outbox) cancelShutdownContinuation(ctx context.Context, entry shutdownContinuation) error {
	var successors frozenCancellation
	var firstChanges []store.TerminalChange
	err := o.withTx(ctx, func(tx *sql.Tx) error {
		nowTime := o.now()
		now := formatTime(nowTime)
		var deliveryID string
		err := tx.QueryRowContext(ctx, `UPDATE deliveries SET state='cancelled', diagnostic_version=1,
 terminal_at=?, terminal_reason_code='shutdown', terminal_description_version=1,
 retry_disposition='not_retryable_before_send', claimed_by=NULL, claimed_until=NULL, updated_at=?
 WHERE state='pending' AND intent_id=? AND EXISTS
 (SELECT 1 FROM intents WHERE id=? AND state='pending' AND send_started_at IS NULL)
 RETURNING id`, now, now, entry.id, entry.id).Scan(&deliveryID)
		if err == sql.ErrNoRows {
			return nil
		}
		if err != nil {
			return fmt.Errorf("cancel shutdown continuation delivery: %w", store.Translate(err))
		}
		firstChanges = []store.TerminalChange{{DeliveryID: deliveryID, IntentID: entry.id, State: "cancelled", Reason: store.ReasonCode("shutdown"), DescriptionVersion: 1, At: nowTime}}
		if _, err := tx.ExecContext(ctx, `UPDATE intents SET state='cancelled', updated_at=? WHERE id=? AND state='pending' AND send_started_at IS NULL`, now, entry.id); err != nil {
			return fmt.Errorf("cancel shutdown continuation intent: %w", store.Translate(err))
		}
		if err := o.closeBatchKey(ctx, tx, entry.key, "cancelled"); err != nil {
			return err
		}
		if _, err := o.resolveHeldIntents(ctx, tx, entry.id, "cancelled"); err != nil {
			return err
		}
		successors, err = o.cancelFrozenSuccessors(ctx, tx, claimed{Key: entry.key, Kind: entry.kind}, "shutdown")
		return err
	})
	if err != nil {
		return err
	}
	emitCommittedDecisions(ctx, o.log, o.sqlDB(), firstChanges, decisionRecord{kind: entry.kind})
	return o.drainFrozenSuccessors(ctx, successors)
}
