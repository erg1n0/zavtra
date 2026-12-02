package delivery

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strings"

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
}

// RegionActivation selects the current source for one region.
type RegionActivation struct {
	Region string
	Source string
}

// ActivateRegions records region-scoped source selection while retaining the
// legacy global row (region_id='') for regions without an explicit choice.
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
		return result, nil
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

		for _, region := range plan {
			activeSource, regionEpoch, exists, err := readRegionActivation(ctx, tx, region.Region)
			if err != nil {
				return err
			}
			if exists && activeSource == region.Source && regionEpoch > 0 {
				result.RegionEpochs[region.Region] = regionEpoch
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
			cancelled, err := tx.ExecContext(ctx, `
UPDATE intents SET state='cancelled', updated_at=?
WHERE state IN ('pending','processing') AND send_started_at IS NULL
 AND kind <> 'announcement'
 AND profile_id IN (SELECT id FROM profiles WHERE region_id=?)
 AND (source_id <> ? OR source_id = '')`, now, region.Region, region.Source)
			if err != nil {
				return fmt.Errorf("cancel %s previous-source intents: %w", region.Region, store.Translate(err))
			}
			if affected, err := cancelled.RowsAffected(); err == nil {
				result.Cancelled += int(affected)
			}
			if _, err := tx.ExecContext(ctx, `
UPDATE deliveries SET state='cancelled', claimed_by=NULL, claimed_until=NULL, updated_at=?
 WHERE state='pending' AND intent_id IN (
 SELECT id FROM intents WHERE state='cancelled' AND kind <> 'announcement'
 AND profile_id IN (SELECT id FROM profiles WHERE region_id=?)
 AND (source_id <> ? OR source_id = ''))`, now, region.Region, region.Source); err != nil {
				return fmt.Errorf("cancel %s previous-source deliveries: %w", region.Region, store.Translate(err))
			}
			if _, err := tx.ExecContext(ctx, `
UPDATE announcement_recipients SET state='cancelled', updated_at=?
 WHERE state='pending' AND intent_id IN (
 SELECT id FROM intents WHERE state='cancelled' AND kind <> 'announcement'
 AND profile_id IN (SELECT id FROM profiles WHERE region_id=?)
 AND (source_id <> ? OR source_id = ''))`, now, region.Region, region.Source); err != nil {
				return fmt.Errorf("cancel %s announcement rows: %w", region.Region, store.Translate(err))
			}
			if _, err := tx.ExecContext(ctx, `
UPDATE intents SET state='pending', blocking_intent_id=NULL, updated_at=?
WHERE state='held' AND blocking_intent_id IN (
 SELECT id FROM intents WHERE state='cancelled')`, now); err != nil {
				return fmt.Errorf("release held duplicates of cancelled intents: %w", store.Translate(err))
			}
		}
		return nil
	})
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
		return result, nil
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

		// Cancel previous-source and legacy non-active work that has no
		// committed send-start. An empty source_id marks either legacy rows of
		// unreadable provenance (non-active, so cancelled) or source-independent
		// announcements, which the switch must not touch.
		cancelled, err := tx.ExecContext(ctx, `
UPDATE intents SET state='cancelled', updated_at=?
WHERE state IN ('pending','processing') AND send_started_at IS NULL
 AND kind <> 'announcement'
 AND (source_id <> ? OR source_id = '')`, now, source)
		if err != nil {
			return fmt.Errorf("cancel previous-source intents: %w", store.Translate(err))
		}
		if affected, err := cancelled.RowsAffected(); err == nil {
			result.Cancelled = int(affected)
		}

		if _, err := tx.ExecContext(ctx, `
UPDATE deliveries SET state='cancelled', claimed_by=NULL, claimed_until=NULL, updated_at=?
 WHERE state='pending' AND intent_id IN (
 SELECT id FROM intents WHERE state='cancelled' AND kind <> 'announcement'
 AND (source_id <> ? OR source_id = ''))`,
			now, source); err != nil {
			return fmt.Errorf("cancel previous-source deliveries: %w", store.Translate(err))
		}
		if _, err := tx.ExecContext(ctx, `
UPDATE announcement_recipients SET state='cancelled', updated_at=?
 WHERE state='pending' AND intent_id IN (
 SELECT id FROM intents WHERE state='cancelled' AND kind <> 'announcement'
 AND (source_id <> ? OR source_id = ''))`,
			now, source); err != nil {
			return fmt.Errorf("cancel previous-source announcement rows: %w", store.Translate(err))
		}
		// A held duplicate waits behind a previous-source intent that had not
		// committed send-start. Cancelling that intent makes the old send
		// provably unsent, so the held row is released to normal gating.
		if _, err := tx.ExecContext(ctx, `
UPDATE intents SET state='pending', blocking_intent_id=NULL, updated_at=?
WHERE state='held' AND blocking_intent_id IN (
 SELECT id FROM intents WHERE state='cancelled')`, now); err != nil {
			return fmt.Errorf("release held duplicates of cancelled intents: %w", store.Translate(err))
		}
		return nil
	})
	if err != nil {
		return result, err
	}
	return result, nil
}

// resolveHeldIntents settles the held duplicates that referenced a terminal
// intent. A possibly delivered or accepted old send suppresses the held
// duplicate; a provably unsent outcome releases it for normal gating.
func (o *Outbox) resolveHeldIntents(ctx context.Context, tx *sql.Tx, blockingIntentID, outcome string) error {
	if blockingIntentID == "" {
		return nil
	}
	var suppress bool
	switch outcome {
	case "sent", "uncertain":
		suppress = true
	case "cancelled", "failed", "blocked", "expired", "skipped":
		suppress = false
	default:
		return nil
	}
	now := formatTime(o.now())
	if suppress {
		if _, err := tx.ExecContext(ctx, `
UPDATE intents SET state='skipped', updated_at=?
WHERE blocking_intent_id=? AND state='held'`, now, blockingIntentID); err != nil {
			return fmt.Errorf("suppress held duplicate: %w", store.Translate(err))
		}
		if _, err := tx.ExecContext(ctx, `
UPDATE deliveries SET state='skipped', claimed_by=NULL, claimed_until=NULL, updated_at=?
WHERE state='pending' AND intent_id IN (
 SELECT id FROM intents WHERE blocking_intent_id=? AND state='skipped')`, now, blockingIntentID); err != nil {
			return fmt.Errorf("suppress held duplicate delivery: %w", store.Translate(err))
		}
		if _, err := tx.ExecContext(ctx, `
UPDATE change_batches SET state='closed', close_reason='skipped'
WHERE state <> 'closed' AND id IN (
 SELECT CAST(json_extract(payload,'$.batch_id') AS INTEGER) FROM intents
 WHERE blocking_intent_id=? AND state='skipped' AND kind='digest')`, blockingIntentID); err != nil {
			return fmt.Errorf("close suppressed held digest: %w", store.Translate(err))
		}
		return nil
	}
	_, err := tx.ExecContext(ctx, `
UPDATE intents SET state='pending', blocking_intent_id=NULL, updated_at=?
WHERE blocking_intent_id=? AND state='held'`, now, blockingIntentID)
	if err != nil {
		return fmt.Errorf("release held duplicate: %w", store.Translate(err))
	}
	return nil
}

// commitSendStart is the durable, epoch-guarded transition that authorises the
// transport call. Only a still-processing intent whose recorded activation
// epoch matches the current one, and whose delivery claim is still this
// worker's, may become sending.
func (o *Outbox) commitSendStart(ctx context.Context, item claimed) (bool, error) {
	now := formatTime(o.now())
	var started bool
	err := o.withTx(ctx, func(tx *sql.Tx) error {
		if tx == nil {
			return fmt.Errorf("delivery: send-start requires database/sql transactions")
		}
		if item.Kind == "quiet_prewindow" || item.Kind == "quiet_postwindow" {
			if o.boundary == nil {
				return nil
			}
			allowed, err := o.boundary.CheckBoundary(ctx, tx, BoundaryRequest{
				UserID: item.UserID, ChatID: item.ChatID, ProfileID: item.ProfileID,
				SourceID: item.SourceID, Payload: item.RawPayload, Now: o.now(),
			})
			if err != nil {
				return fmt.Errorf("revalidate quiet boundary: %w", err)
			}
			if !allowed {
				return nil
			}
		}
		// The claim guard applies to every intent, legacy provenance included:
		// activation cancels a claimed previous-source intent, and this update
		// must then match no row. Source-qualified intents additionally require
		// that the activation epoch recorded at insertion is still current.
		update, err := tx.ExecContext(ctx, `
UPDATE intents SET state='sending', send_started_at=?, updated_at=?
WHERE id=? AND state='processing'
 AND (source_id='' OR source_epoch=COALESCE((SELECT a.epoch FROM source_activation a JOIN profiles p ON p.id=intents.profile_id AND p.region_id=a.region_id), (SELECT a.epoch FROM source_activation a WHERE a.region_id=''), -1))
 AND EXISTS (SELECT 1 FROM deliveries WHERE id=? AND state='in_flight' AND claimed_by=?)`,
			now, now, item.IntentID, item.DeliveryID, item.ClaimToken)
		if err != nil {
			return fmt.Errorf("commit send start: %w", store.Translate(err))
		}
		affected, err := update.RowsAffected()
		if err != nil {
			return fmt.Errorf("count send start: %w", err)
		}
		started = affected == 1
		return nil
	})
	return started, err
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

