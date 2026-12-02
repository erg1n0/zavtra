package app

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/clock"
	"energy-mk/internal/delivery"
	"energy-mk/internal/identity"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/schedule/status"
	"energy-mk/internal/source/ranok"
	"energy-mk/internal/store"
)

// batchScope is the app's single place translating between the alert batch
// ports and the durable journal tables. The source is the configured ingestion
// source: a journal stream of another source is never consumed.
type batchScope struct {
	store.BatchScope
}

func mapScope(scope alert.BatchScope) store.BatchScope {
	return store.BatchScope{
		ProfileID: scope.ProfileID,
		Source:    scope.Source,
		Region:    scope.Region,
		Operator:  scope.Operator,
		Queue:     scope.Queue,
		DateLabel: scope.DateLabel,
	}
}

func mapAlertScope(scope store.BatchScope) alert.BatchScope {
	return alert.BatchScope{
		ProfileID: scope.ProfileID,
		Source:    scope.Source,
		Region:    scope.Region,
		Operator:  scope.Operator,
		Queue:     scope.Queue,
		DateLabel: scope.DateLabel,
	}
}

func mapAlertState(state store.BatchState) alert.BatchState {
	out := alert.BatchState{
		Scope:   mapAlertScope(state.Scope),
		Seq:     state.Seq,
		State:   state.State,
		Windows: state.Windows,
	}
	for _, entry := range state.Entries {
		out.Entries = append(out.Entries, alert.JournalEntry{
			Seq:         entry.Seq,
			State:       entry.State,
			Windows:     entry.Windows,
			ObservedAt:  entry.ObservedAt,
			Stale:       entry.Stale,
			PublishedAt: entry.PublishedAt,
		})
	}
	if state.Generation != nil {
		generation := mapAlertGeneration(*state.Generation)
		out.Generation = &generation
	}
	out.Events = mapAlertEvents(state.Events)
	return out
}

func mapAlertGeneration(generation store.BatchGeneration) alert.BatchGeneration {
	return alert.BatchGeneration{
		ID:          generation.ID,
		Scope:       mapAlertScope(generation.Scope),
		State:       alert.GenerationState(generation.State),
		BaselineSeq: generation.BaselineSeq,
		Baseline:    generation.Baseline,
		FirstEditAt: generation.FirstEditAt,
		Deadline:    generation.Deadline,
	}
}

// mapAlertEvents converts the durable event ledger rows shared by the state
// read and the engine's routing snapshot.
func mapAlertEvents(events []store.BatchEventRecord) []alert.BatchEvent {
	out := make([]alert.BatchEvent, 0, len(events))
	for _, event := range events {
		out = append(out, alert.BatchEvent{
			Key:         event.Key,
			Kind:        status.ChangeKind(event.Kind),
			Previous:    event.Previous,
			Current:     event.Current,
			Route:       alert.BatchRoute(event.Route),
			ObservedAt:  event.ObservedAt,
			Revision:    event.SourceRevision,
			PublishedAt: event.PublishedAt,
		})
	}
	return out
}

// batchStateSnapshot builds the engine's routing snapshot from one view of the
// durable tables. The raw watermark token and the last closed reservation are
// mapped as stored; the engine derives the rebased watermark and entries from
// State itself.
func batchStateSnapshot(ctx context.Context, q interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, scope store.BatchScope) (alert.BatchSnapshot, error) {
	state, err := store.ReadBatchState(ctx, q, scope)
	if err != nil {
		return alert.BatchSnapshot{}, err
	}
	snapshot := alert.BatchSnapshot{
		State:      mapAlertState(state),
		RawSeq:     state.RawSeq,
		RawWindows: state.RawWindows,
	}
	events := mapAlertEvents(state.Events)
	if state.Generation == nil {
		// The state read populates Events with exactly the unconsumed held
		// edits whose reserved predecessor is already closed.
		snapshot.Held = events
	} else {
		for _, event := range events {
			if event.Route == alert.RouteHeld {
				snapshot.Held = append(snapshot.Held, event)
			}
		}
	}
	if state.LastReservation != nil {
		snapshot.LastReservation = &alert.BatchReservation{
			GenerationID: state.LastReservation.ID,
			Seq:          state.LastReservation.ReservedSeq,
			Windows:      state.LastReservation.ReservedWindows,
		}
	}
	return snapshot, nil
}

// batchSource implements alert.BatchSource over the journal tables.
type batchSource struct {
	db *sql.DB
}

// batchScopeQuerier is satisfied by both the pool and a caller's transaction.
type batchScopeQuerier interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

// batchScopes lists the active source's journal streams for one profile. The
// source is the durable activation selection, never a hard-coded adapter: a
// previous source's watermarks and open batches are history and cannot seed or
// gate the active stream.
func batchScopes(ctx context.Context, q batchScopeQuerier, profile alert.Profile) ([]alert.BatchScope, error) {
	rows, err := q.QueryContext(ctx, `
SELECT date_label, source FROM scope_watermarks
WHERE profile_id=? AND region=? AND operator=? AND queue=?
 AND source=COALESCE((SELECT source_id FROM source_activation WHERE region_id=?),(SELECT source_id FROM source_activation WHERE region_id=''))
UNION
SELECT date_label, source FROM change_batches
WHERE profile_id=? AND region=? AND operator=? AND queue=? AND state <> 'closed'
 AND source=COALESCE((SELECT source_id FROM source_activation WHERE region_id=?),(SELECT source_id FROM source_activation WHERE region_id=''))
ORDER BY 1`,
		profile.ID, string(profile.Region), string(profile.Operator), string(profile.Queue), string(profile.Region),
		profile.ID, string(profile.Region), string(profile.Operator), string(profile.Queue), string(profile.Region))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var scopes []alert.BatchScope
	for rows.Next() {
		var label, source string
		if err := rows.Scan(&label, &source); err != nil {
			return nil, err
		}
		scopes = append(scopes, alert.BatchScope{
			ProfileID: profile.ID,
			Source:    model.SourceID(source),
			Region:    profile.Region,
			Operator:  profile.Operator,
			Queue:     profile.Queue,
			DateLabel: label,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return scopes, nil
}

func (s *batchSource) BatchScopes(ctx context.Context, profile alert.Profile) ([]alert.BatchScope, error) {
	scopes, err := batchScopes(ctx, s.db, profile)
	if err != nil {
		return nil, fmt.Errorf("app: list batch scopes: %w", store.Translate(err))
	}
	return scopes, nil
}

func (s *batchSource) BatchState(ctx context.Context, scope alert.BatchScope) (alert.BatchState, error) {
	state, err := store.ReadBatchState(ctx, s.db, mapScope(scope))
	if err != nil {
		return alert.BatchState{}, err
	}
	return mapAlertState(state), nil
}

// BatchSnapshot reads the routing checkpoint inside one transaction so the
// watermark token and the generation state belong to the same view.
func (s *batchSource) BatchSnapshot(ctx context.Context, scope alert.BatchScope) (alert.BatchSnapshot, error) {
	var snapshot alert.BatchSnapshot
	err := store.WithTx(ctx, s.db, func(tx *sql.Tx) error {
		read, err := batchStateSnapshot(ctx, tx, mapScope(scope))
		if err != nil {
			return err
		}
		snapshot = read
		return nil
	})
	return snapshot, err
}

// batchStore implements alert.BatchStore. Every method owns one transaction so
// the routing decision, event ledger, and watermark advance commit together.
type batchStore struct {
	db    *sql.DB
	clock clock.Clock
}

func (s *batchStore) ApplyRevision(ctx context.Context, apply alert.RevisionApply) error {
	return store.WithTx(ctx, s.db, func(tx *sql.Tx) error {
		return applyBatchRevision(ctx, tx, s.clock, apply)
	})
}

// ApplyRevisionIfCurrent compares the raw persisted watermark with the
// checkpoint the routing pass read before it records anything.
func (s *batchStore) ApplyRevisionIfCurrent(ctx context.Context, apply alert.RevisionApply, expectedWatermark int64) error {
	return store.WithTx(ctx, s.db, func(tx *sql.Tx) error {
		return applyRevisionIfCurrent(ctx, tx, s.clock, apply, expectedWatermark)
	})
}

func (s *batchStore) Promote(ctx context.Context, scope alert.BatchScope, promotions []alert.RoutedEdit) error {
	return store.WithTx(ctx, s.db, func(tx *sql.Tx) error {
		return promoteBatchEdits(ctx, tx, s.clock, scope, promotions)
	})
}

func (s *batchStore) Due(ctx context.Context, now time.Time) ([]alert.BatchGeneration, error) {
	generations, err := store.DueBatchGenerations(ctx, s.db, now)
	if err != nil {
		return nil, err
	}
	out := make([]alert.BatchGeneration, 0, len(generations))
	for _, generation := range generations {
		out = append(out, mapAlertGeneration(generation))
	}
	return out, nil
}

func (s *batchStore) Reserve(ctx context.Context, generationID int64, intent alert.Intent) error {
	return store.WithTx(ctx, s.db, func(tx *sql.Tx) error {
		return reserveBatchGeneration(ctx, tx, s.clock, generationID, intent)
	})
}

func (s *batchStore) CloseGeneration(ctx context.Context, generationID int64, reason alert.CloseReason, suppressedAt time.Time, suppressReason alert.SuppressReason) error {
	return store.WithTx(ctx, s.db, func(tx *sql.Tx) error {
		_, err := store.CloseBatchGeneration(ctx, tx, generationID, string(reason), suppressedAt, string(suppressReason))
		return err
	})
}

// applyBatchRevision records routed edits and immediate intents, opens the
// generation when requested, and advances the watermark in one transaction.
func applyBatchRevision(ctx context.Context, tx *sql.Tx, now clock.Clock, apply alert.RevisionApply) error {
	scope := mapScope(apply.Scope)
	observed := apply.ObservedAt
	if observed.IsZero() {
		observed = now.Now()
	}
	for _, edit := range apply.Edits {
		intentKey := ""
		if edit.Intent != nil {
			intentKey = edit.Intent.DedupKey
		}
		if _, err := store.RecordBatchEvent(ctx, tx, scope, store.BatchEventRecord{
			Key:             edit.EventKey,
			Kind:            string(edit.Kind),
			Previous:        edit.Previous,
			Current:         edit.Current,
			Route:           string(edit.Route),
			ObservedAt:      observed,
			SourceRevision:  apply.Seq,
			RoutedIntentKey: intentKey,
		}); err != nil {
			return err
		}
		if edit.Intent != nil {
			if _, err := insertBridgedIntent(ctx, tx, now, *edit.Intent); err != nil {
				return err
			}
		}
	}
	if apply.Open != nil {
		if _, _, err := store.OpenBatchGeneration(ctx, tx, scope, store.OpenGenerationRequest{
			BaselineSeq: apply.Open.BaselineSeq,
			Baseline:    apply.Open.Baseline,
			FirstEditAt: apply.Open.FirstEditAt,
			Deadline:    apply.Open.Deadline,
		}); err != nil {
			return err
		}
	}
	return advanceWatermark(ctx, tx, now, scope, apply.Seq, apply.Windows)
}

// applyRevisionIfCurrent rejects a revision whose diff was computed against an
// older checkpoint. The comparison and the writes share the caller's
// transaction, so a concurrent consumer cannot interleave. A missing watermark
// counts as 0, matching the scope's first activation.
func applyRevisionIfCurrent(ctx context.Context, tx *sql.Tx, now clock.Clock, apply alert.RevisionApply, expectedWatermark int64) error {
	var current int64
	err := tx.QueryRowContext(ctx, `
SELECT journal_seq FROM scope_watermarks
WHERE profile_id=? AND source=? AND region=? AND operator=? AND queue=? AND date_label=?`,
		apply.Scope.ProfileID, string(apply.Scope.Source), string(apply.Scope.Region),
		string(apply.Scope.Operator), string(apply.Scope.Queue), apply.Scope.DateLabel).Scan(&current)
	if errors.Is(err, sql.ErrNoRows) {
		current = 0
	} else if err != nil {
		return fmt.Errorf("app: read batch watermark %s: %w", apply.Scope, store.Translate(err))
	}
	if current != expectedWatermark {
		return alert.ErrBatchWatermarkChanged
	}
	return applyBatchRevision(ctx, tx, now, apply)
}

func promoteBatchEdits(ctx context.Context, tx *sql.Tx, now clock.Clock, scope alert.BatchScope, promotions []alert.RoutedEdit) error {
	storeScope := mapScope(scope)
	for _, promotion := range promotions {
		intentKey := ""
		if promotion.Intent != nil {
			intentKey = promotion.Intent.DedupKey
		}
		if _, err := store.PromoteBatchEvent(ctx, tx, storeScope, promotion.EventKey, intentKey); err != nil {
			return err
		}
		if promotion.Intent != nil {
			if _, err := insertBridgedIntent(ctx, tx, now, *promotion.Intent); err != nil {
				return err
			}
		}
	}
	return nil
}

func reserveBatchGeneration(ctx context.Context, tx *sql.Tx, now clock.Clock, generationID int64, intent alert.Intent) error {
	if _, err := insertBridgedIntent(ctx, tx, now, intent); err != nil {
		return err
	}
	var scope store.BatchScope
	var seq int64
	var raw string
	err := tx.QueryRowContext(ctx, `
SELECT w.profile_id, w.source, w.region, w.operator, w.queue, w.date_label,
 w.journal_seq, w.windows_json
FROM scope_watermarks w
JOIN change_batches b ON b.profile_id=w.profile_id AND b.source=w.source AND b.region=w.region
 AND b.operator=w.operator AND b.queue=w.queue AND b.date_label=w.date_label
WHERE b.id=?`, generationID).Scan(
		&scope.ProfileID, &scope.Source, &scope.Region, &scope.Operator, &scope.Queue, &scope.DateLabel,
		&seq, &raw)
	if err != nil {
		return fmt.Errorf("app: read generation watermark %d: %w", generationID, store.Translate(err))
	}
	windows, err := store.DecodeJournalWindows(raw, scope)
	if err != nil {
		return err
	}
	return store.ReserveBatchGeneration(ctx, tx, generationID, seq, windows)
}

func advanceWatermark(ctx context.Context, tx *sql.Tx, now clock.Clock, scope store.BatchScope, seq int64, windows []model.Interval) error {
	raw, err := store.EncodeJournalWindows(windows)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
UPDATE scope_watermarks SET journal_seq=?, windows_json=?, updated_at=?
WHERE profile_id=? AND source=? AND region=? AND operator=? AND queue=? AND date_label=?`,
		seq, raw, formatTime(now.Now().UTC()),
		scope.ProfileID, string(scope.Source), string(scope.Region),
		string(scope.Operator), string(scope.Queue), scope.DateLabel); err != nil {
		return fmt.Errorf("app: advance batch watermark %s: %w", scope, store.Translate(err))
	}
	return nil
}

// insertBridgedIntent persists one alert intent and its delivery row in the
// caller's transaction. The payload keeps the alert fields plus the delivery
// flags the outbox decodes, and a digest also binds its generation so a held
// duplicate can close it when the blocking send resolves.
//
// The row records the insertion-time activation epoch and the source-neutral
// semantic subject, and the cross-source gate runs in this same transaction:
// another source that already delivered the subject suppresses the insert, and
// one whose send has started but has no outcome yet leaves the candidate held
// and non-dispatchable. Nothing outside this transaction can interleave a send
// between the gate and the row it authorises.
func insertBridgedIntent(ctx context.Context, tx *sql.Tx, now clock.Clock, intent alert.Intent) (bool, error) {
	var decoded alert.Payload
	if err := json.Unmarshal(intent.Payload, &decoded); err != nil {
		return false, fmt.Errorf("app: decode batch intent payload: %w", err)
	}
	batchID, isDigest := int64(0), false
	if intent.Kind == alert.KindDigest {
		batchID, isDigest = store.GenerationBatchID(intent.DedupKey)
	}
	payload, err := json.Marshal(bridgedBatchPayload{
		bridgedPayload: bridgedPayload{
			Payload:               decoded,
			RequiresFreshSchedule: intent.Kind.ScheduleDerived(),
			Quiet:                 string(delivery.QuietSuppress),
		},
		BatchID: batchID,
	})
	if err != nil {
		return false, fmt.Errorf("app: encode batch intent payload: %w", err)
	}
	epoch, err := activationEpoch(ctx, tx, intent.ProfileID)
	if err != nil {
		return false, err
	}
	state := intent.State
	blockingIntentID := ""
	if intent.SemanticSubject != "" && intent.Source != "" {
		blocker, blockerState, err := blockingSubjectIntent(ctx, tx, intent)
		if err != nil {
			return false, err
		}
		switch blockerState {
		case "sent", "uncertain":
			// Another source already delivered, or may have delivered, this
			// subject. The accepted record stays authoritative and the digest
			// generation, if any, closes without a cross-source replacement.
			if isDigest {
				if _, err := store.CloseBatchGeneration(ctx, tx, batchID,
					"duplicate_of_previous_source", now.Now().UTC(), ""); err != nil {
					return false, err
				}
			}
			return false, nil
		case "sending":
			// The previous-source send is durably started but unresolved, so
			// this candidate waits in a state dispatch never claims.
			state = intentStateHeld
			blockingIntentID = blocker
		}
	}
	created, err := storeAlertIntent(ctx, tx, now.Now().UTC(), intent, payload, state, blockingIntentID, epoch)
	if err != nil {
		return false, err
	}
	return created, nil
}

// bridgedBatchPayload adds the digest generation binding to the shared
// bridged payload. batch_id is omitted for individual intents, whose identity
// is their own deduplication key.
type bridgedBatchPayload struct {
	bridgedPayload
	BatchID int64 `json:"batch_id,omitempty"`
}

// batchPolicy implements alert.BatchPolicy from durable policy history.
type batchPolicy struct{ db *sql.DB }

func (p *batchPolicy) AsOf(ctx context.Context, user identity.UserID, at time.Time) (alert.PolicyVerdict, error) {
	return policyAsOf(ctx, p.db, user, at)
}

func policyActive(kind, payload string, at time.Time) (bool, error) {
	switch kind {
	case "quiet":
		var window struct {
			Start *int `json:"start_minute"`
			End   *int `json:"end_minute"`
		}
		if err := json.Unmarshal([]byte(payload), &window); err != nil {
			return false, fmt.Errorf("app: decode quiet policy: %w", err)
		}
		if window.Start == nil || window.End == nil || *window.Start == *window.End {
			return false, nil
		}
		local := at.In(kyivLocation())
		minute := local.Hour()*60 + local.Minute()
		if *window.Start < *window.End {
			return minute >= *window.Start && minute < *window.End, nil
		}
		return minute >= *window.Start || minute < *window.End, nil
	case "pause":
		var pause struct {
			Active bool    `json:"active"`
			Until  *string `json:"until"`
		}
		if err := json.Unmarshal([]byte(payload), &pause); err != nil {
			return false, fmt.Errorf("app: decode pause policy: %w", err)
		}
		if !pause.Active {
			return false, nil
		}
		if pause.Until == nil {
			return true, nil
		}
		until, err := time.Parse(time.RFC3339, *pause.Until)
		if err != nil {
			return true, nil
		}
		return at.Before(until), nil
	}
	return false, nil
}

func kyivLocation() *time.Location {
	location, err := time.LoadLocation(status.KyivZone)
	if err != nil {
		return time.UTC
	}
	return location
}

// batchHook implements delivery.BatchHook. Prepare runs the whole final
// pre-send check inside the outbox transaction: it re-asserts the batch scope
// and toggles, consumes unseen journal revisions through the same engine path
// as the evaluator, renders from the latest authoritative usable snapshot of
// the batch's own scope and source, extends the reservation, and consumes held
// events. No fallback text is ever produced.
type batchHook struct {
	db         *sql.DB
	clock      clock.Clock
	config     alert.Config
	thresholds ranok.Thresholds
	log        *slog.Logger
	emergency  *emergencyEvidenceSource
}

func (h *batchHook) Prepare(ctx context.Context, tx *sql.Tx, request delivery.BatchRequest) (delivery.BatchPrepare, error) {
	generation, err := store.LoadBatchGeneration(ctx, tx, request.BatchID)
	if err != nil {
		return delivery.BatchPrepare{}, err
	}
	if generation == nil || generation.State != "reserved" {
		return delivery.BatchPrepare{Suppress: true, Reason: "batch_not_reserved"}, nil
	}
	profile, ok, err := loadAlertProfileTx(ctx, tx, generation.Scope.ProfileID)
	if err != nil {
		return delivery.BatchPrepare{}, err
	}
	if !ok || profile.DeletionRequested || !profile.NotificationsEnabled {
		return delivery.BatchPrepare{Suppress: true, Reason: "settings_off"}, nil
	}
	if profile.Source != generation.Scope.Source || profile.Region != generation.Scope.Region ||
		profile.Operator != generation.Scope.Operator || profile.Queue != generation.Scope.Queue {
		return delivery.BatchPrepare{Suppress: true, Reason: "scope_changed"}, nil
	}
	if h.emergency != nil && generation.Scope.Region == alert.MykolaivRegion {
		evidence, err := h.emergency.forScopeReader(ctx, tx, generation.Scope.Region)
		if err != nil {
			return delivery.BatchPrepare{}, err
		}
		if evidence.State != alert.EmergencyClear {
			// Emergency evidence appeared after the digest was reserved: the
			// digest is suppressed without rewriting or replaying its text.
			return delivery.BatchPrepare{Suppress: true, Reason: string(alert.SuppressEmergency)}, nil
		}
	}

	source := &txBatchSource{tx: tx}
	engine, err := alert.NewBatchEngine(h.clock, h.config, source, &txBatchStore{tx: tx, clock: h.clock}, &txBatchPolicy{tx: tx})
	if err != nil {
		return delivery.BatchPrepare{}, err
	}
	if err := engine.ConsumeScope(ctx, profile, mapAlertScope(generation.Scope), request.Now); err != nil {
		return delivery.BatchPrepare{}, err
	}

	state, err := store.ReadBatchState(ctx, tx, generation.Scope)
	if err != nil {
		return delivery.BatchPrepare{}, err
	}
	alertState := mapAlertState(state)
	if !batchEventsEligible(profile.Settings, alertState.Events) {
		return delivery.BatchPrepare{Suppress: true, Reason: "settings_off"}, nil
	}
	generation, err = store.LoadBatchGeneration(ctx, tx, request.BatchID)
	if err != nil {
		return delivery.BatchPrepare{}, err
	}
	if generation == nil || generation.State != "reserved" {
		return delivery.BatchPrepare{Suppress: true, Reason: "batch_closed"}, nil
	}
	freshness, err := batchFreshnessTx(ctx, tx, generation.Scope, request.Now, h.thresholds)
	if err != nil {
		return delivery.BatchPrepare{}, err
	}
	snapshot, ok, err := latestAuthoritativeSnapshot(ctx, tx, generation.Scope, freshness)
	if err != nil {
		return delivery.BatchPrepare{}, err
	}
	if !ok {
		return delivery.BatchPrepare{Suppress: true, Reason: "unusable_schedule"}, nil
	}
	alertState.Generation = nil
	text, reason, send, err := alert.DigestAtPreSend(profile, mapAlertGeneration(*generation), alertState, snapshot, request.Now)
	if err != nil {
		return delivery.BatchPrepare{}, err
	}
	if !send {
		return delivery.BatchPrepare{Suppress: true, Reason: string(reason)}, nil
	}
	if err := store.ExtendReservation(ctx, tx, generation.ID, state.Seq, state.Windows); err != nil {
		return delivery.BatchPrepare{}, err
	}
	return delivery.BatchPrepare{Text: text}, nil
}

func (h *batchHook) Terminal(ctx context.Context, tx *sql.Tx, batchID int64, outcome string) error {
	_, err := store.CloseBatchGeneration(ctx, tx, batchID, outcome, time.Time{}, "")
	return err
}

// batchEventsEligible reports whether the generation's own event mix still has
// a type the profile accepts. Only the change and cancellation toggles are
// rechecked here: the time and certainty gates were already applied when the
// event was recorded. A change-only batch therefore survives with cancellation
// disabled, and a cancellation-only batch survives with change disabled.
func batchEventsEligible(settings alert.Settings, events []alert.BatchEvent) bool {
	for _, event := range events {
		switch event.Kind {
		case status.ChangeRemoved:
			if settings.Cancellation {
				return true
			}
		case status.ChangeAdded, status.ChangeRescheduled, status.ChangeCertainty:
			if settings.Change {
				return true
			}
		}
	}
	return false
}

// txBatchSource reads batch state from the caller's transaction.
type txBatchSource struct{ tx *sql.Tx }

func (s *txBatchSource) BatchScopes(ctx context.Context, profile alert.Profile) ([]alert.BatchScope, error) {
	return batchScopes(ctx, s.tx, profile)
}

func (s *txBatchSource) BatchState(ctx context.Context, scope alert.BatchScope) (alert.BatchState, error) {
	state, err := store.ReadBatchState(ctx, s.tx, mapScope(scope))
	if err != nil {
		return alert.BatchState{}, err
	}
	return mapAlertState(state), nil
}

// BatchSnapshot reads the routing checkpoint from the caller's transaction.
func (s *txBatchSource) BatchSnapshot(ctx context.Context, scope alert.BatchScope) (alert.BatchSnapshot, error) {
	return batchStateSnapshot(ctx, s.tx, mapScope(scope))
}

// txBatchStore performs the same writes on the outbox transaction.
type txBatchStore struct {
	tx    *sql.Tx
	clock clock.Clock
}

func (s *txBatchStore) ApplyRevision(ctx context.Context, apply alert.RevisionApply) error {
	return applyBatchRevision(ctx, s.tx, s.clock, apply)
}

func (s *txBatchStore) ApplyRevisionIfCurrent(ctx context.Context, apply alert.RevisionApply, expectedWatermark int64) error {
	return applyRevisionIfCurrent(ctx, s.tx, s.clock, apply, expectedWatermark)
}

func (s *txBatchStore) Promote(ctx context.Context, scope alert.BatchScope, promotions []alert.RoutedEdit) error {
	return promoteBatchEdits(ctx, s.tx, s.clock, scope, promotions)
}

func (s *txBatchStore) Due(ctx context.Context, now time.Time) ([]alert.BatchGeneration, error) {
	return nil, errors.New("app: due scan is not available in the pre-send transaction")
}

func (s *txBatchStore) Reserve(ctx context.Context, generationID int64, intent alert.Intent) error {
	return reserveBatchGeneration(ctx, s.tx, s.clock, generationID, intent)
}

func (s *txBatchStore) CloseGeneration(ctx context.Context, generationID int64, reason alert.CloseReason, suppressedAt time.Time, suppressReason alert.SuppressReason) error {
	_, err := store.CloseBatchGeneration(ctx, s.tx, generationID, string(reason), suppressedAt, string(suppressReason))
	return err
}

type txBatchPolicy struct{ tx *sql.Tx }

func (p *txBatchPolicy) AsOf(ctx context.Context, user identity.UserID, at time.Time) (alert.PolicyVerdict, error) {
	return policyAsOf(ctx, p.tx, user, at)
}

// namedProfilesMigration is the migration whose ledger instant ends the
// recorded pause-policy generation. Its SQL body leaves pause history untouched
// and the runner writes applied_at in the same transaction, so the ledger row
// is the single boundary between recorded pause evidence and silence-only
// profiles.
const namedProfilesMigration = "011_named_profiles.sql"

func policyAsOf(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, user identity.UserID, at time.Time) (alert.PolicyVerdict, error) {
	var verdict alert.PolicyVerdict
	boundary := policyBoundary(ctx, q)
	for _, kind := range []string{"quiet", "pause"} {
		if kind == "pause" && !boundary.IsZero() && !at.Before(boundary) {
			// From the migration boundary onward silence is per profile and the
			// recorded pause chain is historical data only, so a deadline is not
			// suppressed for missing pause evidence.
			verdict.PauseCovered, verdict.PauseActive = true, false
			continue
		}
		var payload string
		err := q.QueryRowContext(ctx, `
SELECT payload FROM profile_policy_history
WHERE user_id=? AND kind=? AND effective_from <= ?
 AND (effective_to IS NULL OR effective_to > ?)
ORDER BY effective_from DESC LIMIT 1`, int64(user), kind, formatTime(at), formatTime(at)).Scan(&payload)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return verdict, err
		}
		active, err := policyActive(kind, payload, at)
		if err != nil {
			return verdict, err
		}
		if kind == "quiet" {
			verdict.QuietCovered, verdict.QuietActive = true, active
		} else {
			verdict.PauseCovered, verdict.PauseActive = true, active
		}
	}
	return verdict, nil
}

// policyBoundary reads the durable migration-ledger instant for the named
// profiles migration. An absent or unreadable ledger row means the database
// predates the boundary, so the recorded chain keeps deciding every deadline.
func policyBoundary(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}) time.Time {
	var raw string
	if err := q.QueryRowContext(ctx, `SELECT applied_at FROM schema_migrations WHERE version=?`, namedProfilesMigration).Scan(&raw); err != nil {
		return time.Time{}
	}
	parsed, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		return time.Time{}
	}
	return parsed.UTC()
}

// loadAlertProfileTx reads the current scope and alert toggles of one profile
// inside the pre-send transaction.
func loadAlertProfileTx(ctx context.Context, tx *sql.Tx, profileID string) (alert.Profile, bool, error) {
	var (
		profile                             alert.Profile
		userID                              int64
		region, operator, queue, regionName string
		notificationsEnabled                int
		deletionRequested                   int
		lead                                int
		prewarning, start, change, cancel   int
	)
	err := tx.QueryRowContext(ctx, `
SELECT p.id, p.user_id, p.region_id, p.operator_id, p.queue_key,
 p.notifications_enabled, p.deletion_requested, p.lead_minutes,
 p.alert_prewarning, p.alert_start, p.alert_change, p.alert_cancel, COALESCE(r.name,''),
 COALESCE((SELECT source_id FROM source_activation WHERE region_id=p.region_id),(SELECT source_id FROM source_activation WHERE region_id=''),'')
FROM profiles p LEFT JOIN regions r ON r.id=p.region_id
WHERE p.id=? AND p.active=1`, profileID).
		Scan(&profile.ID, &userID, &region, &operator, &queue, &notificationsEnabled,
			&deletionRequested, &lead, &prewarning, &start, &change, &cancel, &regionName, &profile.Source)
	if errors.Is(err, sql.ErrNoRows) {
		return profile, false, nil
	}
	if err != nil {
		return profile, false, fmt.Errorf("app: read batch profile %s: %w", profileID, store.Translate(err))
	}
	profile.UserID = identity.UserID(userID)
	profile.Region = model.RegionID(region)
	profile.RegionLabel = regionName
	profile.Operator = model.OperatorID(operator)
	profile.Queue = model.QueueKey(queue)
	profile.NotificationsEnabled = notificationsEnabled == 1
	profile.DeletionRequested = deletionRequested == 1
	profile.Settings = alert.Settings{
		Lead:         time.Duration(lead) * time.Minute,
		PreWarning:   prewarning == 1,
		Start:        start == 1,
		Change:       change == 1,
		Cancellation: cancel == 1,
	}
	return profile, true, nil
}

// batchFreshnessTx builds the current freshness verdict for the batch's own
// source and region inside the pre-send transaction. It reuses the ingestion
// policy unchanged: the last successful region fetch bounds fetch recency, and
// the snapshot's source publication time, or its first observation, bounds
// publication age. A source with no recorded success is never current.
func batchFreshnessTx(ctx context.Context, tx *sql.Tx, scope store.BatchScope, now time.Time, thresholds ranok.Thresholds) (ranok.Freshness, error) {
	var lastSuccess sql.NullString
	var incompatible int
	err := tx.QueryRowContext(ctx, `
SELECT last_success_at, incompatible FROM source_health WHERE source_id=? AND region_id=? AND operator_id=?`,
		string(scope.Source), string(scope.Region), string(scope.Operator)).Scan(&lastSuccess, &incompatible)
	freshness := ranok.Freshness{Now: now, Thresholds: thresholds}
	if errors.Is(err, sql.ErrNoRows) {
		return freshness, nil
	}
	if err != nil {
		return freshness, fmt.Errorf("app: read batch source health %s/%s/%s: %w", scope.Source, scope.Region, scope.Operator, store.Translate(err))
	}
	// A rejected payload keeps its last success timestamp for diagnostics but
	// must never authorize a batch: only a new compatible payload may.
	if incompatible == 0 && lastSuccess.Valid && lastSuccess.String != "" {
		freshness.LastSuccessAt = parseTime(lastSuccess.String)
		freshness.HasLastSuccess = !freshness.LastSuccessAt.IsZero()
	}
	return freshness, nil
}

// latestAuthoritativeSnapshot reads the latest current authoritative usable
// snapshot of the batch's own full scope and source. Another source, region,
// operator, or date is never used.
func latestAuthoritativeSnapshot(ctx context.Context, tx *sql.Tx, scope store.BatchScope, freshness ranok.Freshness) (model.Snapshot, bool, error) {
	var (
		snapshot                                      model.Snapshot
		source, region, operator, queue, label, state string
		fetchedAt                                     string
		publishedAt                                   sql.NullString
		firstObservedAt                               string
		payloadVersion, digest                        string
		hasPublishedAt, offsetMismatch, stale         int
	)
	err := tx.QueryRowContext(ctx, `
SELECT id, source_id, region_id, operator_id, queue_key, date_label, publication_state,
 fetched_at, published_at, has_published_at, first_observed_at, payload_version,
 canonical_digest, offset_mismatch, stale
FROM snapshots
WHERE source_id=? AND region_id=? AND operator_id=? AND queue_key=? AND date_label=?
ORDER BY rtrim(fetched_at,'Z') DESC, id DESC LIMIT 1`,
		string(scope.Source), string(scope.Region), string(scope.Operator), string(scope.Queue), scope.DateLabel).
		Scan(&snapshot.ID, &source, &region, &operator, &queue, &label, &state, &fetchedAt, &publishedAt,
			&hasPublishedAt, &firstObservedAt, &payloadVersion, &digest, &offsetMismatch, &stale)
	if errors.Is(err, sql.ErrNoRows) {
		return snapshot, false, nil
	}
	if err != nil {
		return snapshot, false, fmt.Errorf("app: read batch snapshot %s: %w", scope, store.Translate(err))
	}
	if stale == 1 {
		return snapshot, false, nil
	}
	if model.PublicationState(state) != model.StateScheduled && model.PublicationState(state) != model.StateNoScheduledOutages {
		return snapshot, false, nil
	}
	snapshot.Source = model.SourceID(source)
	snapshot.Region = model.RegionID(region)
	snapshot.Operator = model.OperatorID(operator)
	snapshot.Queue = model.QueueKey(queue)
	snapshot.DateLabel = label
	snapshot.State = model.PublicationState(state)
	snapshot.Provenance = model.Provenance{
		Source:          source,
		PayloadVersion:  payloadVersion,
		Digest:          digest,
		FetchedAt:       parseTime(fetchedAt),
		FirstObservedAt: parseTime(firstObservedAt),
		OffsetMismatch:  offsetMismatch == 1,
		HasPublishedAt:  hasPublishedAt == 1,
	}
	if publishedAt.Valid {
		snapshot.Provenance.PublishedAt = parseTime(publishedAt.String)
	}
	snapshot.Stale = freshness.Stale(snapshot)
	if snapshot.Stale {
		return snapshot, false, nil
	}
	rows, err := tx.QueryContext(ctx, `
SELECT interval_id, queue_key, date_label, start_utc, end_utc, certainty
FROM intervals WHERE snapshot_id=? ORDER BY start_utc`, snapshot.ID)
	if err != nil {
		return snapshot, false, fmt.Errorf("app: read batch intervals: %w", store.Translate(err))
	}
	defer rows.Close()
	for rows.Next() {
		var (
			interval         model.Interval
			queueKey, date   string
			startUTC, endUTC string
			certainty        string
		)
		if err := rows.Scan(&interval.ID, &queueKey, &date, &startUTC, &endUTC, &certainty); err != nil {
			return snapshot, false, fmt.Errorf("app: scan batch interval: %w", err)
		}
		interval.Queue = model.QueueKey(queueKey)
		interval.DateLabel = date
		interval.Start = parseTime(startUTC)
		interval.End = parseTime(endUTC)
		interval.Certainty = model.Certainty(certainty)
		snapshot.Intervals = append(snapshot.Intervals, interval)
	}
	if err := rows.Err(); err != nil {
		return snapshot, false, fmt.Errorf("app: read batch intervals: %w", err)
	}
	return snapshot, true, nil
}
