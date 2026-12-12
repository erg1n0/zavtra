package delivery

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"energy-mk/internal/store"
)

// ActivationResult reports one source activation attempt.
type ActivationResult struct {
	Source        string
	Previous      string
	Epoch         int64
	Changed       bool
	Recovered     int
	Cancelled     int
	ClosedBatches int
	// RegionEpochs records the durable epoch of every region activation this
	// attempt observed or wrote. A region without an explicit row inherits the
	// legacy global epoch and is not listed here.
	RegionEpochs map[string]int64
	// Regions carries one committed transition per requested region. It is
	// populated only after the activation transaction commits, so a callback
	// error, rollback, ambiguous commit, or cancellation leaves it empty.
	Regions []RegionChange
}

// RegionChange is the effective source transition of one requested region as
// read and written inside the activation transaction.
type RegionChange struct {
	Region   string
	Previous string
	Source   string
	Epoch    int64
	Changed  bool
}

// RegionActivation selects the current source for one region.
type RegionActivation struct {
	Region string
	Source string
}

// ActivateRegions records region-scoped source selection while retaining the
// legacy global row (region_id=”) for regions without an explicit choice.
// Per region it is a no-op when the selected source is already current; a
// genuine switch advances that region's epoch, closes every open batch of the
// previous source once, and cancels that region's previous-source work without
// a committed send-start. Watermarks are seeded by the migration triggers, so
// every source keeps its own baseline and no cross-source difference is
// replayed.
func (o *Outbox) ActivateRegions(ctx context.Context, legacySource string, regions []RegionActivation) (ActivationResult, error) {
	result := ActivationResult{Source: legacySource, RegionEpochs: map[string]int64{}}
	if legacySource == "" {
		return result, fmt.Errorf("delivery: empty legacy activation source")
	}
	plan := make([]RegionActivation, 0, len(regions))
	seen := make(map[string]bool, len(regions))
	for _, region := range regions {
		region.Region = strings.TrimSpace(region.Region)
		region.Source = strings.TrimSpace(region.Source)
		if region.Region == "" || region.Source == "" {
			return result, fmt.Errorf("delivery: region activation requires a region and source")
		}
		if seen[region.Region] {
			return result, fmt.Errorf("delivery: duplicate region activation %q", region.Region)
		}
		seen[region.Region] = true
		plan = append(plan, region)
	}
	sort.Slice(plan, func(i, j int) bool { return plan[i].Region < plan[j].Region })

	legacySourceNow, _, legacyExists, err := readLegacyActivation(ctx, o.db)
	if err != nil {
		return result, err
	}
	effectiveLegacy := legacySource
	if legacyExists {
		effectiveLegacy = legacySourceNow
	}
	result.Previous = effectiveLegacy

	// Determine whether any region genuinely needs a write before recovering
	// interrupted attempts: a current selection must stay a pure no-op.
	anyChange := !legacyExists
	for _, region := range plan {
		activeSource, epoch, exists, err := readRegionActivation(ctx, o.db, region.Region)
		if err != nil {
			return result, err
		}
		if exists {
			result.RegionEpochs[region.Region] = epoch
			if epoch <= 0 || activeSource != region.Source {
				anyChange = true
			}
			continue
		}
		// A region without an explicit row inherits the legacy selection. It
		// still needs its own row, but that alone must not cancel work.
		anyChange = true
	}
	if !anyChange {
		result.Cancelled, err = o.reconcileActivation(ctx)
		return result, err
	}

	recovered, err := o.Recover(ctx)
	if err != nil {
		return result, fmt.Errorf("recover legacy in-flight work before activation: %w", err)
	}
	result.Recovered = recovered

	now := formatTime(o.now())
	var committed []RegionChange
	err = o.withTx(ctx, func(tx *sql.Tx) error {
		if tx == nil {
			return fmt.Errorf("delivery: activation requires database/sql transactions")
		}
		prevLegacy, epoch, exists, err := readLegacyActivation(ctx, tx)
		if err != nil {
			return err
		}
		if !exists {
			if _, err := tx.ExecContext(ctx, `
INSERT INTO source_activation(region_id,source_id,activated_at,epoch) VALUES ('',?,?,1)`,
				legacySource, now); err != nil {
				return fmt.Errorf("record legacy source activation: %w", store.Translate(err))
			}
			prevLegacy, epoch = legacySource, 1
			result.Changed = true
		}
		result.Previous = prevLegacy
		result.Epoch = epoch
		transitions := make([]RegionChange, 0, len(plan))

		for _, region := range plan {
			activeSource, regionEpoch, exists, err := readRegionActivation(ctx, tx, region.Region)
			if err != nil {
				return err
			}
			previous := prevLegacy
			if exists {
				previous = activeSource
			}
			if exists && activeSource == region.Source && regionEpoch > 0 {
				result.RegionEpochs[region.Region] = regionEpoch
				transitions = append(transitions, RegionChange{
					Region: region.Region, Previous: activeSource, Source: region.Source,
					Epoch: regionEpoch, Changed: activeSource != region.Source,
				})
				continue
			}
			nextEpoch := regionEpoch + 1
			if !exists {
				// Inheriting the legacy epoch keeps pre-cutover work valid when
				// the region's source does not actually change.
				nextEpoch = epoch
				if prevLegacy != region.Source {
					nextEpoch = epoch + 1
				}
			}
			if nextEpoch <= 0 {
				nextEpoch = 1
			}
			if _, err := tx.ExecContext(ctx, `
INSERT INTO source_activation(region_id,source_id,activated_at,epoch) VALUES (?,?,?,?)
ON CONFLICT(region_id) DO UPDATE SET source_id=excluded.source_id,
 activated_at=excluded.activated_at, epoch=excluded.epoch`,
				region.Region, region.Source, now, nextEpoch); err != nil {
				return fmt.Errorf("record region activation %s: %w", region.Region, store.Translate(err))
			}
			result.Changed = true
			result.RegionEpochs[region.Region] = nextEpoch
			transitions = append(transitions, RegionChange{
				Region: region.Region, Previous: previous, Source: region.Source,
				Epoch: nextEpoch, Changed: previous != region.Source,
			})

			switched := (exists && activeSource != region.Source) || (!exists && prevLegacy != region.Source)
			if !switched {
				continue
			}
			closed, err := tx.ExecContext(ctx, `
UPDATE change_batches SET state='closed', close_reason='source_switch'
WHERE region=? AND state <> 'closed' AND source <> ?`, region.Region, region.Source)
			if err != nil {
				return fmt.Errorf("close %s previous-source batches: %w", region.Region, store.Translate(err))
			}
			if affected, err := closed.RowsAffected(); err == nil {
				result.ClosedBatches += int(affected)
			}
		}
		committed = transitions
		return nil
	})
	if err != nil {
		return result, err
	}
	result.Regions = committed
	result.Cancelled, err = o.reconcileActivation(ctx)
	if err != nil {
		return result, err
	}
	return result, nil
}

type activationQuerier interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func readLegacyActivation(ctx context.Context, q activationQuerier) (source string, epoch int64, exists bool, err error) {
	err = q.QueryRowContext(ctx, `SELECT source_id, epoch FROM source_activation WHERE region_id=''`).
		Scan(&source, &epoch)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return "", 0, false, nil
	case err != nil:
		return "", 0, false, fmt.Errorf("read legacy source activation: %w", store.Translate(err))
	}
	return source, epoch, true, nil
}

func readRegionActivation(ctx context.Context, q activationQuerier, region string) (source string, epoch int64, exists bool, err error) {
	err = q.QueryRowContext(ctx, `SELECT source_id, epoch FROM source_activation WHERE region_id=?`, region).
		Scan(&source, &epoch)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return "", 0, false, nil
	case err != nil:
		return "", 0, false, fmt.Errorf("read region source activation %s: %w", region, store.Translate(err))
	}
	return source, epoch, true, nil
}

// ActivateSource performs the cutover in the design's fixed order: first
// recover every interrupted in-flight attempt to terminal uncertain, then, in
// one transaction, record the activation epoch, close previous-source open
// batches, and cancel previous-source work that has no committed send-start.
// Rerunning it after a crash either finds the activation current (no-op) or
// replays the rolled-back transaction.
func (o *Outbox) ActivateSource(ctx context.Context, source string) (ActivationResult, error) {
	if source == "" {
		return ActivationResult{}, fmt.Errorf("delivery: empty activation source")
	}
	result := ActivationResult{Source: source}
	// An already-current activation is a no-op: it must not recover attempts,
	// because a running process can hold a live in-flight send that recovery
	// would otherwise misclassify as interrupted. Only a genuine switch runs
	// the legacy recovery before its transaction.
	var current string
	var epoch int64
	err := o.db.QueryRowContext(ctx, `SELECT source_id, epoch FROM source_activation WHERE id=1`).
		Scan(&current, &epoch)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		current, epoch = "", 0
	case err != nil:
		return result, fmt.Errorf("read source activation: %w", store.Translate(err))
	}
	if current == source && epoch > 0 {
		result.Previous = current
		result.Epoch = epoch
		result.Cancelled, err = o.reconcileActivation(ctx)
		return result, err
	}
	recovered, err := o.Recover(ctx)
	if err != nil {
		return result, fmt.Errorf("recover legacy in-flight work before activation: %w", err)
	}
	result.Recovered = recovered

	now := formatTime(o.now())
	err = o.withTx(ctx, func(tx *sql.Tx) error {
		if tx == nil {
			return fmt.Errorf("delivery: activation requires database/sql transactions")
		}
		var current string
		var epoch int64
		err := tx.QueryRowContext(ctx, `SELECT source_id, epoch FROM source_activation WHERE id=1`).
			Scan(&current, &epoch)
		switch {
		case errors.Is(err, sql.ErrNoRows):
		case err != nil:
			return fmt.Errorf("read source activation: %w", store.Translate(err))
		}
		result.Previous = current
		if current == source && epoch > 0 {
			result.Epoch = epoch
			return nil
		}
		result.Changed = true
		if _, err := tx.ExecContext(ctx, `
INSERT INTO source_activation(id,source_id,activated_at,epoch) VALUES (1,?,?,?)
ON CONFLICT(id) DO UPDATE SET source_id=excluded.source_id, activated_at=excluded.activated_at, epoch=excluded.epoch`,
			source, now, epoch+1); err != nil {
			return fmt.Errorf("record source activation: %w", store.Translate(err))
		}
		result.Epoch = epoch + 1

		closed, err := tx.ExecContext(ctx, `
UPDATE change_batches SET state='closed', close_reason='source_switch'
WHERE state <> 'closed' AND source <> ?`, source)
		if err != nil {
			return fmt.Errorf("close previous-source batches: %w", store.Translate(err))
		}
		if affected, err := closed.RowsAffected(); err == nil {
			result.ClosedBatches = int(affected)
		}

		return nil
	})
	if err != nil {
		return result, err
	}
	result.Cancelled, err = o.reconcileActivation(ctx)
	if err != nil {
		return result, err
	}
	return result, nil
}

// reconcileActivation settles stale work in independently committed batches.
// The durable activation is the retry marker if a later batch fails.
func (o *Outbox) reconcileActivation(ctx context.Context) (int, error) {
	total := 0
	for {
		var changes, candidates []store.TerminalChange
		progress := 0
		now := o.now()
		err := o.withTx(ctx, func(tx *sql.Tx) error {
			rows, err := tx.QueryContext(ctx, `
SELECT COALESCE(d.id,''), i.id, CASE WHEN COALESCE(i.source_id,'') <> a.source_id THEN 'activation_changed' ELSE 'source_epoch_changed' END
FROM intents i LEFT JOIN deliveries d ON d.intent_id=i.id
LEFT JOIN profiles p ON p.id=i.profile_id
JOIN source_activation a ON a.region_id=COALESCE(
 (SELECT region_id FROM source_activation WHERE region_id=p.region_id), '')
WHERE (d.state='pending' OR d.id IS NULL) AND i.state IN ('pending','processing','held')
 AND i.send_started_at IS NULL AND i.kind NOT IN ('announcement','digest')
 AND (COALESCE(i.source_id,'') <> a.source_id OR i.source_epoch <> a.epoch)
 -- Work without readable source provenance belongs to the previous source
 -- only when it predates the committed activation instant; newer legacy rows
 -- are ordinary queued work that dispatch still gates itself.
 AND (COALESCE(i.source_id,'') <> '' OR i.created_at < a.activated_at)
 AND (i.state <> 'held' OR COALESCE(i.blocking_intent_id,'') = ''
  OR NOT EXISTS (SELECT 1 FROM intents b WHERE b.id=i.blocking_intent_id AND b.state IN ('sending','sent','uncertain')))
ORDER BY i.id, d.id LIMIT 100`)
			if err != nil {
				return fmt.Errorf("select stale activation deliveries: %w", store.Translate(err))
			}
			for rows.Next() {
				var c store.TerminalChange
				var reason string
				if err := rows.Scan(&c.DeliveryID, &c.IntentID, &reason); err != nil {
					rows.Close()
					return err
				}
				c.State, c.Reason, c.DescriptionVersion, c.At = "cancelled", store.ReasonCode(reason), 1, now
				if err := c.Reason.Validate(); err != nil {
					rows.Close()
					return err
				}
				candidates = append(candidates, c)
			}
			if err := rows.Err(); err != nil {
				rows.Close()
				return err
			}
			if err := rows.Close(); err != nil {
				return err
			}
			for _, c := range candidates {
				stamp := formatTime(now)
				if c.DeliveryID != "" {
					var id string
					err := tx.QueryRowContext(ctx, `UPDATE deliveries SET state='cancelled', diagnostic_version=1, terminal_at=?, terminal_reason_code=?, terminal_description_version=1, retry_disposition='not_retryable_before_send', claimed_by=NULL, claimed_until=NULL, updated_at=?
WHERE id=? AND state='pending' AND EXISTS (SELECT 1 FROM intents i WHERE i.id=deliveries.intent_id AND i.state IN ('pending','processing','held') AND i.send_started_at IS NULL)
RETURNING id`, stamp, c.Reason, stamp, c.DeliveryID).Scan(&id)
					if err == sql.ErrNoRows {
						continue
					}
					if err != nil {
						return fmt.Errorf("cancel stale activation delivery: %w", store.Translate(err))
					}
					changes = append(changes, c)
					progress++
				}
				var intentID string
				err := tx.QueryRowContext(ctx, `UPDATE intents SET state='cancelled', updated_at=? WHERE id=? AND state IN ('pending','processing','held') AND send_started_at IS NULL AND NOT EXISTS (SELECT 1 FROM deliveries WHERE intent_id=? AND state <> 'cancelled') RETURNING id`, stamp, c.IntentID, c.IntentID).Scan(&intentID)
				if err == sql.ErrNoRows {
					continue
				}
				if err != nil {
					return fmt.Errorf("cancel stale activation intent: %w", store.Translate(err))
				}
				if c.DeliveryID == "" {
					progress++
				}
				if _, err := tx.ExecContext(ctx, `UPDATE announcement_recipients SET state='cancelled', updated_at=? WHERE state='pending' AND intent_id=? AND EXISTS (SELECT 1 FROM intents WHERE id=? AND state='cancelled')`, stamp, c.IntentID, c.IntentID); err != nil {
					return fmt.Errorf("cancel stale activation recipient: %w", store.Translate(err))
				}
				if _, err := tx.ExecContext(ctx, `UPDATE intents SET state='pending', blocking_intent_id=NULL, updated_at=? WHERE state='held' AND blocking_intent_id=? AND EXISTS (SELECT 1 FROM intents WHERE id=? AND state='cancelled') AND EXISTS (SELECT 1 FROM source_activation a LEFT JOIN profiles p ON p.id=intents.profile_id WHERE a.region_id=COALESCE((SELECT region_id FROM source_activation WHERE region_id=p.region_id),'') AND COALESCE(intents.source_id,'')=a.source_id AND intents.source_epoch=a.epoch)`, stamp, c.IntentID, c.IntentID); err != nil {
					return fmt.Errorf("release held duplicate: %w", store.Translate(err))
				}
			}
			return nil
		})
		if err != nil {
			return total, err
		}
		emitCommittedDecisions(ctx, o.log, o.sqlDB(), changes, decisionRecord{})
		total += progress
		if len(candidates) < 100 || progress == 0 {
			return total, nil
		}
	}
}

// resolveHeldIntents releases unsent duplicates or settles one bounded chunk of
// duplicates behind a possibly delivered predecessor.
func (o *Outbox) resolveHeldIntents(ctx context.Context, tx *sql.Tx, blockingIntentID, outcome string) ([]store.TerminalChange, error) {
	if blockingIntentID == "" {
		return nil, nil
	}
	switch outcome {
	case "cancelled", "failed", "blocked", "expired", "skipped":
		_, err := tx.ExecContext(ctx, `UPDATE intents SET state='pending', blocking_intent_id=NULL, updated_at=?
WHERE blocking_intent_id=? AND state='held' AND send_started_at IS NULL`, formatTime(o.now()), blockingIntentID)
		if err != nil {
			return nil, fmt.Errorf("release held duplicate: %w", store.Translate(err))
		}
		return nil, nil
	case "sent", "uncertain":
	default:
		return nil, nil
	}
	reason := store.ReasonCode("predecessor_terminal")
	if outcome == "uncertain" {
		reason = "predecessor_uncertain"
	}
	if err := reason.Validate(); err != nil {
		return nil, err
	}
	now := o.now()
	stamp := formatTime(now)
	rows, err := tx.QueryContext(ctx, `UPDATE deliveries SET state='skipped', diagnostic_version=1,
 terminal_at=?, terminal_reason_code=?, terminal_description_version=1,
 retry_disposition='not_retryable_before_send', claimed_by=NULL, claimed_until=NULL, updated_at=?
WHERE id IN (SELECT d.id FROM deliveries d JOIN intents i ON i.id=d.intent_id
 WHERE i.blocking_intent_id=? AND i.state='held' AND i.send_started_at IS NULL
 AND d.state='pending' ORDER BY d.id LIMIT 100)
 AND state='pending' AND EXISTS (SELECT 1 FROM intents i WHERE i.id=deliveries.intent_id
 AND i.state='held' AND i.send_started_at IS NULL AND i.blocking_intent_id=?)
RETURNING id,intent_id`, stamp, reason, stamp, blockingIntentID, blockingIntentID)
	if err != nil {
		return nil, fmt.Errorf("suppress held deliveries: %w", store.Translate(err))
	}
	var changes []store.TerminalChange
	for rows.Next() {
		c := store.TerminalChange{State: "skipped", Reason: reason, DescriptionVersion: 1, At: now}
		if err := rows.Scan(&c.DeliveryID, &c.IntentID); err != nil {
			rows.Close()
			return nil, err
		}
		changes = append(changes, c)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	for _, c := range changes {
		if _, err := tx.ExecContext(ctx, `UPDATE intents SET state='skipped',updated_at=?
WHERE id=? AND state='held' AND send_started_at IS NULL`, stamp, c.IntentID); err != nil {
			return nil, fmt.Errorf("suppress held intent: %w", store.Translate(err))
		}
		if _, err := tx.ExecContext(ctx, `UPDATE announcement_recipients SET state='skipped',updated_at=? WHERE intent_id=? AND state='pending'`, stamp, c.IntentID); err != nil {
			return nil, fmt.Errorf("suppress held ledger: %w", store.Translate(err))
		}
		if _, err := tx.ExecContext(ctx, `UPDATE change_batches SET state='closed',close_reason='skipped'
WHERE state<>'closed' AND id=(SELECT CASE
 WHEN dedup_key='batch:' || CAST(CAST(substr(dedup_key,7) AS INTEGER) AS TEXT)
 AND CAST(substr(dedup_key,7) AS INTEGER)>0 THEN CAST(substr(dedup_key,7) AS INTEGER)
 ELSE CAST(json_extract(payload,'$.batch_id') AS INTEGER) END
 FROM intents WHERE id=? AND kind='digest')`, c.IntentID); err != nil {
			return nil, fmt.Errorf("close suppressed held digest: %w", store.Translate(err))
		}
	}
	return changes, nil
}

// reconcileHeldIntents resumes suppression after a committed predecessor,
// including after a crash between its settlement and this bounded cleanup.
func (o *Outbox) reconcileHeldIntents(ctx context.Context) error {
	for {
		var changes []store.TerminalChange
		err := o.withTx(ctx, func(tx *sql.Tx) error {
			var blocker, outcome string
			err := tx.QueryRowContext(ctx, `SELECT b.id,b.state FROM intents b
WHERE b.state IN ('sent','uncertain') AND EXISTS (
 SELECT 1 FROM intents i JOIN deliveries d ON d.intent_id=i.id
 WHERE i.blocking_intent_id=b.id AND i.state='held' AND i.send_started_at IS NULL AND d.state='pending')
ORDER BY b.id LIMIT 1`).Scan(&blocker, &outcome)
			if err == sql.ErrNoRows {
				return nil
			}
			if err != nil {
				return fmt.Errorf("select held predecessor: %w", store.Translate(err))
			}
			changes, err = o.resolveHeldIntents(ctx, tx, blocker, outcome)
			return err
		})
		if err != nil {
			return err
		}
		emitCommittedDecisions(ctx, o.log, o.sqlDB(), changes, decisionRecord{})
		if len(changes) == 0 {
			return nil
		}
	}
}

// sendStartDecision is the final pre-transport result. Text is an
// attempt-local copy only; the frozen intent payload is never rewritten.
type sendStartDecision struct {
	Allowed    bool
	Text       string
	Validation ScheduleValidation
	Failure    ScheduleFailure
	Reason     string
	// Cancel marks a provably unsent attempt whose frozen basis newer evidence
	// superseded. It terminates as cancelled, never sent or replayed; other
	// ineligibility suppresses the attempt as skipped.
	Cancel bool
}

// commitSendStart is the durable, fully fenced transition that authorises the
// transport call. It re-reads the live claim, intent scope, activation epoch,
// recipient gates, expiry and strict schedule evidence inside one transaction,
// then marks the intent sending only when every guard still holds. It performs
// no network work.
func (o *Outbox) commitSendStart(ctx context.Context, item claimed) (sendStartDecision, error) {
	var decision sendStartDecision
	dueNow := o.clock.Now().UTC()
	now := dueNow.Truncate(time.Second)
	err := o.withTx(ctx, func(tx *sql.Tx) error {
		if tx == nil {
			return fmt.Errorf("delivery: send-start requires database/sql transactions")
		}

		// The guarded delivery write is the claim recheck and acquires the
		// transaction's write lock before any guard is evaluated. A recovery
		// that settled the attempt, activation cancellation, or a same-worker
		// reclaim carrying a fresh token matches no row.
		touch, err := tx.ExecContext(ctx, `
UPDATE deliveries SET claimed_until=claimed_until
WHERE id=? AND state='in_flight' AND claimed_by=?`,
			item.DeliveryID, item.ClaimToken)
		if err != nil {
			return fmt.Errorf("assert send-start claim: %w", store.Translate(err))
		}
		affected, err := touch.RowsAffected()
		if err != nil {
			return fmt.Errorf("count asserted send-start claim: %w", err)
		}
		if affected == 0 {
			return errClaimLost
		}

		var state, profileID, sourceID, kind, rawPayload, notBefore, expiresAt string
		var sourceEpoch int64
		err = tx.QueryRowContext(ctx, `
SELECT state, COALESCE(profile_id,''), COALESCE(source_id,''), source_epoch, kind, payload, not_before, expires_at
FROM intents WHERE id=?`, item.IntentID).Scan(
			&state, &profileID, &sourceID, &sourceEpoch, &kind, &rawPayload, &notBefore, &expiresAt)
		if errors.Is(err, sql.ErrNoRows) {
			return errClaimLost
		}
		if err != nil {
			return fmt.Errorf("read send-start intent: %w", store.Translate(err))
		}
		if state != "processing" {
			decision.Reason = "cancelled_at_dispatch"
			return nil
		}
		if profileID != item.ProfileID || sourceID != item.SourceID ||
			sourceEpoch != item.SourceEpoch || kind != item.Kind {
			decision.Reason = "scope_changed"
			return nil
		}
		if dueNow.Before(parseTime(notBefore)) {
			decision.Reason = "not_due"
			return nil
		}

		livePayload, err := decodePayload(rawPayload)
		if err != nil {
			decision.Failure = ScheduleFailureUnusable
			decision.Reason = string(decision.Failure)
			return nil
		}

		recipient, err := o.recipients.RecipientTx(ctx, tx, item.UserID, profileID)
		if err != nil {
			return fmt.Errorf("read send-start recipient %d: %w", item.UserID, err)
		}
		verdict := Decide(now, DispatchRules{
			ExpiresAt: parseTime(expiresAt),
			Quiet:     livePayload.Quiet,
			Emergency: livePayload.Emergency,
		}, recipient, o.cfg.Location)
		if verdict.Action != ActionSend {
			decision.Reason = verdict.Reason
			return nil
		}

		if kind == "quiet_prewindow" || kind == "quiet_postwindow" {
			if o.boundary == nil {
				decision.Reason = "boundary_ineligible"
				return nil
			}
			verdict, err := o.boundary.CheckBoundary(ctx, tx, BoundaryRequest{
				UserID: item.UserID, ChatID: item.ChatID, ProfileID: profileID,
				SourceID: sourceID, Payload: rawPayload, Now: now,
			})
			if err != nil {
				return fmt.Errorf("revalidate quiet boundary: %w", err)
			}
			if verdict.Superseded {
				decision.Cancel = true
				decision.Reason = "boundary_superseded"
				return nil
			}
			if !verdict.Eligible {
				decision.Reason = "boundary_ineligible"
				return nil
			}
		}

		// Frozen digest continuation parts and frozen publication parts are
		// revalidated against newer evidence inside this same transaction
		// before the send is authorised. A corrupted part without its frozen
		// identity is an error with no terminal write: the attempt stays
		// interrupted instead of being sent or cancelled.
		if kind == "digest" {
			if group, ok := store.FrozenGroupOfKey(item.Key); ok && strings.HasPrefix(group, "digest-group|") {
				superseded, err := o.checkDigestFreshness(ctx, tx, profileID, sourceID, livePayload)
				if err != nil {
					return err
				}
				if superseded {
					decision.Cancel = true
					decision.Reason = "digest_superseded"
					return nil
				}
			}
		}
		if kind == "tomorrow_publication" {
			if group, ok := store.FrozenGroupOfKey(item.Key); ok && strings.HasPrefix(group, "tompub-group|") {
				superseded, unavailable, err := o.checkPublicationFreshness(ctx, tx, profileID, sourceID, livePayload)
				if err != nil {
					return err
				}
				if superseded || unavailable {
					decision.Cancel = true
					decision.Reason = "publication_superseded"
					if unavailable {
						decision.Reason = "publication_unavailable"
					}
					return nil
				}
			}
		}

		text := livePayload.Text
		attemptText := ""
		if livePayload.RequiresFreshSchedule && o.strictSchedule != nil {
			validation, err := o.strictSchedule.ValidateSchedule(ctx, tx, profileID, sourceID, now)
			if err != nil {
				decision.Failure = ScheduleFailureValidationError
				decision.Reason = string(decision.Failure)
				return nil
			}
			decision.Validation = validation
			if failure := validation.FailureFor(profileID, sourceID, now); failure != ScheduleFailureNone {
				decision.Failure = failure
				decision.Reason = string(failure)
				return nil
			}
			if kind == "prewarning" || kind == "restoration" {
				if o.attemptStatus == nil || !ValidStatusCircle(validation.StatusIcon) {
					decision.Failure = ScheduleFailureUnusable
					decision.Reason = string(decision.Failure)
					return nil
				}
				rendered, ok := o.attemptStatus(kind, text, validation.StatusIcon)
				if !ok {
					decision.Failure = ScheduleFailureUnusable
					decision.Reason = string(decision.Failure)
					return nil
				}
				text = rendered
				attemptText = rendered
			}
		}

		update, err := tx.ExecContext(ctx, `
UPDATE intents SET state='sending', send_started_at=?, updated_at=?
WHERE id=? AND state='processing'
 AND COALESCE(profile_id,'')=? AND COALESCE(source_id,'')=? AND source_epoch=? AND kind=?
 AND (source_id='' OR source_epoch=COALESCE((SELECT a.epoch FROM source_activation a JOIN profiles p ON p.id=intents.profile_id AND p.region_id=a.region_id), (SELECT a.epoch FROM source_activation a WHERE a.region_id=''), -1))
 AND EXISTS (SELECT 1 FROM deliveries WHERE id=? AND state='in_flight' AND claimed_by=?)`,
			formatTime(now), formatTime(now), item.IntentID, profileID, sourceID, sourceEpoch, kind,
			item.DeliveryID, item.ClaimToken)
		if err != nil {
			return fmt.Errorf("commit send start: %w", store.Translate(err))
		}
		affected, err = update.RowsAffected()
		if err != nil {
			return fmt.Errorf("count send start: %w", err)
		}
		if affected != 1 {
			decision.Failure = ScheduleFailureSourceEpochChanged
			decision.Reason = string(decision.Failure)
			return nil
		}
		decision.Allowed = true
		decision.Text = attemptText
		return nil
	})
	return decision, err
}

// currentEpoch reads the durable activation epoch; zero means unactivated.
func (o *Outbox) currentEpoch(ctx context.Context) (int64, error) {
	var epoch int64
	err := o.db.QueryRowContext(ctx, `SELECT epoch FROM source_activation WHERE id=1`).Scan(&epoch)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("read activation epoch: %w", store.Translate(err))
	}
	return epoch, nil
}
