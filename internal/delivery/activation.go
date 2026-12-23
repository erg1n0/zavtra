package delivery

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/schedule/presentation"
	"energy-mk/internal/schedule/status"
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

// exactOperatorAuthoritySQL is a correlated predicate on an intents row alias.
// It admits only the exact, currently confirmed authority of the intent's
// profile: the profile's region and operator, the intent's source and epoch,
// enabled policy, matching policy generation, and a sealed, non-stale
// observation. There is deliberately no legacy source_activation fallback.
func exactOperatorAuthoritySQL(alias string) string {
	return `(EXISTS (SELECT 1 FROM profiles p JOIN current_operator_observation a ON (a.region_id,a.operator_id)=(p.region_id,p.operator_id) WHERE p.id=` +
		alias + `.profile_id AND a.source_id=` + alias + `.source_id AND a.epoch=` + alias + `.source_epoch)` +
		` OR EXISTS (SELECT 1 FROM profiles sp` +
		` JOIN current_schedule_selection s ON s.region_id=sp.region_id AND s.operator_id=sp.operator_id` +
		` JOIN current_svitlo_observation o ON o.region_id=s.region_id AND o.operator_id=s.operator_id` +
		` AND o.grant_generation=s.grant_generation AND o.endpoint_id=s.endpoint_id` +
		` AND o.observation_id=s.observation_id AND o.policy_revision=s.policy_revision` +
		` AND o.operator_generation=s.authority_generation` +
		` WHERE sp.id=` + alias + `.profile_id` +
		` AND ` + alias + `.source_id='svitlo' AND ` + alias + `.source_epoch>0` +
		` AND s.selection_kind='reserved_fallback' AND s.source_id='svitlo' AND s.stale=0` +
		` AND s.queue=sp.queue_key AND s.grant_generation>0 AND s.authority_generation>0` +
		` AND ((s.grant_generation=` + alias + `.source_epoch AND s.authority_generation=` + alias + `.source_epoch)` +
		` OR o.epoch=` + alias + `.source_epoch)` +
		` AND (COALESCE(json_extract(` + alias + `.payload,'$.region'),'')='' OR json_extract(` + alias + `.payload,'$.region')=s.region_id)` +
		` AND (COALESCE(json_extract(` + alias + `.payload,'$.operator'),'')='' OR json_extract(` + alias + `.payload,'$.operator')=s.operator_id)` +
		` AND (COALESCE(json_extract(` + alias + `.payload,'$.queue'),'')='' OR json_extract(` + alias + `.payload,'$.queue')=s.queue)` +
		` AND (COALESCE(json_extract(` + alias + `.payload,'$.date_label'),'')='' OR json_extract(` + alias + `.payload,'$.date_label')=s.date_label)))`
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
JOIN current_operator_observation a ON (a.region_id,a.operator_id)=(p.region_id,p.operator_id)
WHERE (d.state='pending' OR d.id IS NULL) AND i.state IN ('pending','processing','held')
 AND i.send_started_at IS NULL AND i.kind NOT IN ('announcement','digest')
 AND (COALESCE(i.source_id,'') <> a.source_id OR i.source_epoch <> a.epoch)
 -- Source-neutral work has no provider authority to supersede and stays
 -- eligible under its own gates.
 AND COALESCE(i.source_id,'') <> ''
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
				if _, err := tx.ExecContext(ctx, `UPDATE intents SET state='pending', blocking_intent_id=NULL, updated_at=? WHERE state='held' AND blocking_intent_id=? AND EXISTS (SELECT 1 FROM intents WHERE id=? AND state='cancelled') AND `+exactOperatorAuthoritySQL("intents"), stamp, c.IntentID, c.IntentID); err != nil {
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
	// Tail and Group are the attempt-local frozen timeline continuation parts
	// prepared inside this transaction for a timeline root. They become
	// durable only if the accepted root settles in finishSent.
	Tail  []store.FrozenIntent
	Group string
	// Cancel marks a provably unsent attempt whose frozen basis newer evidence
	// superseded. It terminates as cancelled, never sent or replayed; other
	// ineligibility suppresses the attempt as skipped.
	Cancel bool
	// Refusal is the deterministic typed policy refusal that prevented send
	// start. It is never treated as a retryable transport failure.
	Refusal error
}

// checkQualifiedTimelineParts proves every attempt-local root/tail part shares
// the same live decision. Qualified parts repeat the canonical frame; trusted
// parts must not carry one and keep legacy-compatible evidence. No part is
// rewritten; refusal cancels the unsent root and prevents tail persistence.
func checkQualifiedTimelineParts(prepared TimelinePrepare, validation ScheduleValidation) error {
	decision, err := validation.Decision()
	if err != nil {
		return fmt.Errorf("%w: %w", ErrMalformedPolicyEvidence, err)
	}
	refusal := func(cause error) error {
		return &PolicyRefusalError{
			Mode: decision.Mode, Reason: decision.Reason,
			Failure: ScheduleFailureQualification, Err: cause,
		}
	}
	switch decision.Mode {
	case status.ModeQualified:
		if !presentation.HasQualificationFrameText(prepared.Text) {
			return refusal(ErrQualificationFrame)
		}
		for _, tail := range prepared.Tail {
			var decoded struct {
				Text         string                      `json:"text"`
				Presentation *alert.PresentationEvidence `json:"presentation"`
			}
			if err := json.Unmarshal([]byte(tail.Payload), &decoded); err != nil {
				return fmt.Errorf("%w: timeline tail payload", ErrMalformedPolicyEvidence)
			}
			if decoded.Presentation == nil || decoded.Presentation.PolicyMode != decision.Mode ||
				decoded.Presentation.PolicyReason != decision.Reason ||
				decoded.Presentation.QualificationFrame != presentation.QualificationFrameID ||
				!presentation.HasQualificationFrameText(decoded.Text) {
				return refusal(ErrQualificationEvidence)
			}
		}
		return nil
	case status.ModeTrusted:
		if presentation.HasQualificationFrameText(prepared.Text) {
			return refusal(ErrQualificationFrame)
		}
		for _, tail := range prepared.Tail {
			var decoded struct {
				Text         string                      `json:"text"`
				Presentation *alert.PresentationEvidence `json:"presentation"`
			}
			if err := json.Unmarshal([]byte(tail.Payload), &decoded); err != nil {
				return fmt.Errorf("%w: timeline tail payload", ErrMalformedPolicyEvidence)
			}
			if presentation.HasQualificationFrameText(decoded.Text) {
				return refusal(ErrQualificationFrame)
			}
			if decoded.Presentation != nil {
				if decoded.Presentation.PolicyMode != "" && decoded.Presentation.PolicyMode != status.ModeTrusted ||
					decoded.Presentation.PolicyReason != "" && decoded.Presentation.PolicyReason != status.QualificationNone ||
					decoded.Presentation.QualificationFrame != "" {
					return refusal(ErrQualificationEvidence)
				}
			}
		}
		return nil
	default:
		return refusal(ErrQualificationNotAllowed)
	}
}

// commitSendStart is the durable, fully fenced transition that authorises the
// transport call. It re-reads the live claim, intent scope, activation epoch,
// recipient gates, expiry and strict schedule evidence inside one transaction,
// then marks the intent sending only when every guard still holds. It performs
// no network work.
func (o *Outbox) commitSendStart(ctx context.Context, item claimed) (sendStartDecision, error) {
	var decision sendStartDecision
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

		// The decision clock is sampled only after the guarded claim write
		// lock has been acquired. Pacing or a held release that crosses the
		// definite start must therefore produce current, not approaching,
		// wording even when an earlier pre-lock sample was still before it.
		dueNow := o.clock.Now().UTC()
		now := dueNow.Truncate(time.Second)

		var state, profileID, sourceID, kind, rawPayload, notBefore, expiresAt, triggerAtRaw string
		var sourceEpoch int64
		err = tx.QueryRowContext(ctx, `
SELECT state, COALESCE(profile_id,''), COALESCE(source_id,''), source_epoch, kind, payload, not_before, expires_at, COALESCE(trigger_at,'')
FROM intents WHERE id=?`, item.IntentID).Scan(
			&state, &profileID, &sourceID, &sourceEpoch, &kind, &rawPayload, &notBefore, &expiresAt, &triggerAtRaw)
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
		// Bind the live owner and chat to both this claim and the durable
		// destination. A proven mismatch cancels the unsent attempt without
		// redirecting, resending or exposing either destination; a failed
		// read rolls the transaction back before any transport is authorized.
		var persistedChat, deliveryUser int64
		if err := tx.QueryRowContext(ctx, `SELECT chat_id,user_id FROM deliveries WHERE id=?`, item.DeliveryID).Scan(&persistedChat, &deliveryUser); err != nil {
			return fmt.Errorf("read send-start destination: %w", store.Translate(err))
		}
		// Recipient stubs that resolve no concrete identity cannot prove a
		// mismatch; Decide still gates them. A real recipient always carries
		// both ids and is bound to the claim and durable destination.
		if (recipient.ChatID != 0 && int64(recipient.ChatID) != persistedChat) ||
			(recipient.UserID != 0 && int64(recipient.UserID) != deliveryUser) ||
			(item.ChatID != 0 && recipient.ChatID != 0 && recipient.ChatID != item.ChatID) {
			decision.Cancel = true
			decision.Reason = "recipient_binding_mismatch"
			return nil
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
				if kind == "quiet_prewindow" {
					decision.Cancel = true
					decision.Reason = "prewindow_retired"
				}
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
			// The pre-DND opportunity is retired even when the old boundary
			// guard still admits it. A proven supersession above keeps its
			// own reason; every other prewindow verdict cancels the unsent
			// work without send or replay.
			if kind == "quiet_prewindow" {
				decision.Cancel = true
				decision.Reason = "prewindow_retired"
				return nil
			}
			if !verdict.Eligible {
				decision.Reason = "boundary_ineligible"
				return nil
			}
		}

		// Every frozen timeline part is re-rendered and compared with its
		// frozen context inside the guarded send-start. A changed row, frame,
		// trust marker or relevant context cancels this unsent part and its
		// successors; unusable evidence suppresses without fallback text.
		if group, ok := store.FrozenGroupOfKey(item.Key); ok && isTimelineGroup(group) {
			if o.timelines == nil {
				decision.Failure = ScheduleFailureUnusable
				decision.Reason = "timeline_hook_missing"
				return nil
			}
			verdict, err := o.timelines.CheckFrozenTimeline(ctx, tx, FrozenTimelineRequest{
				IntentKey: item.Key, RootKey: livePayload.FrozenRoot, Group: group,
				Kind: kind, ProfileID: profileID, SourceID: sourceID, RawPayload: rawPayload,
				UserID: item.UserID, ChatID: item.ChatID, Now: now,
			})
			if err != nil {
				return fmt.Errorf("revalidate frozen timeline: %w", err)
			}
			if verdict.Changed {
				decision.Cancel = true
				decision.Reason = "boundary_revision_changed"
				return nil
			}
			if verdict.Unavailable {
				decision.Failure = ScheduleFailureUnusable
				decision.Reason = "snapshot_unknown"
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
		var liveValidation ScheduleValidation
		if livePayload.RequiresFreshSchedule && o.strictSchedule != nil {
			var validation ScheduleValidation
			var err error
			if dated, ok := o.strictSchedule.(DateScheduleValidity); ok && livePayload.DateLabel != "" {
				validation, err = dated.ValidateScheduleDate(ctx, tx, profileID, sourceID, livePayload.DateLabel, now)
			} else {
				validation, err = o.strictSchedule.ValidateSchedule(ctx, tx, profileID, sourceID, now)
			}
			if err != nil {
				return fmt.Errorf("validate schedule: %w", err)
			}
			decision.Validation = validation
			liveValidation = validation
			if failure := validation.FailureFor(profileID, sourceID, now); failure != ScheduleFailureNone {
				decision.Failure = failure
				decision.Reason = string(failure)
				if isAuthorityFenceFailure(failure) {
					decision.Cancel = true
				}
				return nil
			}
			frozenText := livePayload.Text
			if isTimelineRoot(item.Key, rawPayload) {
				frozenText = ""
			}
			policyIntent := alert.Intent{
				ID: item.IntentID, DedupKey: item.Key, UserID: item.UserID,
				ProfileID: profileID, Kind: alert.Kind(kind), Payload: []byte(rawPayload),
				NotBefore: parseTime(notBefore), ExpiresAt: parseTime(expiresAt),
				PlannedFacts: alert.PlannedFacts{TriggerAt: parseTime(triggerAtRaw)},
			}
			alertPayload := alert.Payload{
				Kind:      alert.Kind(kind),
				DateLabel: livePayload.DateLabel,
				Primary:   livePayload.Primary,
				Text:      livePayload.Text,
			}
			if err := CheckPresentationPolicy(policyIntent, alertPayload, livePayload.Presentation, validation, frozenText, now); err != nil {
				if failure, refusal, ok := principalPolicyFailure(err); ok {
					decision.Cancel = true
					decision.Failure = failure
					decision.Reason = string(failure)
					decision.Refusal = refusal
					return nil
				}
				return fmt.Errorf("validate presentation policy: %w", err)
			}
			if err := checkSvitloCoverage(kind, livePayload, validation, now); err != nil {
				if failure, refusal, ok := principalPolicyFailure(err); ok {
					decision.Cancel = true
					decision.Failure = failure
					decision.Reason = string(failure)
					decision.Refusal = refusal
					return nil
				}
				return fmt.Errorf("validate svitlo coverage: %w", err)
			}
			approaching := livePayload.Presentation.Variant.Approaching(text) ||
				kind == "prewarning" || kind == "late_warning" ||
				livePayload.Presentation.Variant == alert.VariantUpgradeFuture
			if approaching {
				if validator, ok := o.strictSchedule.(ApproachingValidity); ok {
					if livePayload.Primary == nil || livePayload.Primary.Certainty != "definite" {
						decision.Reason = "boundary_revision_changed"
						return nil
					}
					matches, err := validator.ValidateApproaching(ctx, tx, profileID, sourceID, ApproachingScheduleRequest{
						DateLabel: livePayload.DateLabel, Region: livePayload.Region,
						Operator: livePayload.Operator, Queue: livePayload.Queue, Primary: livePayload.Primary,
					}, now)
					if err != nil {
						decision.Failure = ScheduleFailureValidationError
						decision.Reason = string(decision.Failure)
						return nil
					}
					if !matches {
						decision.Reason = "boundary_revision_changed"
						return nil
					}
				}
				// Approaching wording is legal only strictly before the definite
				// start at this post-lock instant; equality already means current.
				if livePayload.Primary != nil && !now.Before(livePayload.Primary.Start) {
					decision.Reason = "approaching_after_start"
					return nil
				}
			}
			if kind == "prewarning" || kind == "restoration" || kind == "late_warning" ||
				(kind == "change" && livePayload.Presentation.Variant.Approaching(text)) {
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

		// A timeline root is rendered here, after the claim write lock and the
		// decision instant sample, from this transaction's live evidence.
		// Preparation failure rolls the whole transition back before any
		// transport; suppression leaves the delivery unsent and creates no
		// tails. Tails stay attempt-local until root acceptance settles them.
		if isTimelineRoot(item.Key, rawPayload) {
			prepared, err := o.prepareTimelineTx(ctx, tx, item, profileID, sourceID, kind, rawPayload, now)
			if err != nil {
				return fmt.Errorf("prepare timeline root: %w", err)
			}
			if prepared.Suppress {
				decision.Reason = prepared.Reason
				return nil
			}
			if err := checkQualifiedTimelineParts(prepared, liveValidation); err != nil {
				if failure, refusal, ok := principalPolicyFailure(err); ok {
					decision.Cancel = true
					decision.Failure = failure
					decision.Reason = string(failure)
					decision.Refusal = refusal
					return nil
				}
				return fmt.Errorf("validate timeline presentation policy: %w", err)
			}
			decision.Text = prepared.Text
			decision.Tail = prepared.Tail
			decision.Group = prepared.Group
		}

		update, err := tx.ExecContext(ctx, `
UPDATE intents SET state='sending', send_started_at=?, updated_at=?
WHERE id=? AND state='processing'
 AND COALESCE(profile_id,'')=? AND COALESCE(source_id,'')=? AND source_epoch=? AND kind=?
 AND (source_id='' OR `+exactOperatorAuthoritySQL("intents")+`)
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
			if sourceID != "" {
				var liveSource string
				liveErr := tx.QueryRowContext(ctx, `
SELECT COALESCE(a.source_id,'') FROM profiles p
JOIN current_operator_observation a ON (a.region_id,a.operator_id)=(p.region_id,p.operator_id)
WHERE p.id=? AND a.source_id<>? LIMIT 1`, profileID, sourceID).Scan(&liveSource)
				if liveErr == nil && liveSource != "" {
					decision.Cancel = true
					decision.Failure = ScheduleFailure("activation_changed")
					decision.Reason = "activation_changed"
					return nil
				}
				if liveErr != nil && !errors.Is(liveErr, sql.ErrNoRows) {
					return fmt.Errorf("read higher source activation: %w", store.Translate(liveErr))
				}
			}
			decision.Failure = ScheduleFailureSourceEpochChanged
			decision.Reason = string(decision.Failure)
			return nil
		}
		decision.Allowed = true
		if attemptText != "" {
			decision.Text = attemptText
		}
		return nil
	})
	return decision, err
}
