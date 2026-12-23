package app

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/clock"
	"energy-mk/internal/delivery"
	"energy-mk/internal/identity"
	profilepkg "energy-mk/internal/profile"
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
		ProfileID:  scope.ProfileID,
		Source:     scope.Source,
		Region:     scope.Region,
		Operator:   scope.Operator,
		Queue:      scope.Queue,
		DateLabel:  scope.DateLabel,
		Epoch:      scope.Epoch,
		Generation: scope.Generation,
	}
}

func mapAlertScope(scope store.BatchScope) alert.BatchScope {
	return alert.BatchScope{
		ProfileID:  scope.ProfileID,
		Source:     scope.Source,
		Region:     scope.Region,
		Operator:   scope.Operator,
		Queue:      scope.Queue,
		DateLabel:  scope.DateLabel,
		Epoch:      scope.Epoch,
		Generation: scope.Generation,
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
func batchScopes(ctx context.Context, q appSQLReader, profile alert.Profile) ([]alert.BatchScope, error) {
	authority, err := readProfileAuthority(ctx, q, profile.ID)
	if err != nil {
		if errors.Is(err, errProfileAuthorityUnavailable) {
			return nil, nil
		}
		return nil, err
	}
	rows, err := q.QueryContext(ctx, `
SELECT date_label, source FROM scope_watermarks
WHERE profile_id=? AND region=? AND operator=? AND queue=? AND source=? AND authority_epoch=? AND authority_generation=?
UNION
SELECT date_label, source FROM change_batches
WHERE profile_id=? AND region=? AND operator=? AND queue=? AND state <> 'closed' AND source=? AND authority_epoch=? AND authority_generation=?
UNION
SELECT j.date_label, j.source FROM publication_journal j
JOIN current_operator_observation a ON (a.source_id,a.region_id,a.operator_id)=(j.source,j.region,j.operator)
JOIN operator_observation_publications op ON op.observation_id=a.observation_id AND op.journal_seq=j.seq
JOIN operator_observation_publication_snapshots s ON (s.observation_id,s.journal_seq)=(op.observation_id,op.journal_seq)
WHERE j.region=? AND j.operator=? AND j.queue=? AND j.source=?
 AND j.state='scheduled' AND j.stale=0 AND j.unavailable_reason IN ('','schedule_may_not_apply')
 AND j.seq=(SELECT max(j2.seq) FROM publication_journal j2
  WHERE j2.source=j.source AND j2.region=j.region AND j2.operator=j.operator AND j2.queue=j.queue AND j2.date_label=j.date_label)
ORDER BY 1`,
		profile.ID, string(profile.Region), string(profile.Operator), string(profile.Queue), string(authority.Source), authority.Epoch, authority.Generation,
		profile.ID, string(profile.Region), string(profile.Operator), string(profile.Queue), string(authority.Source), authority.Epoch, authority.Generation,
		string(profile.Region), string(profile.Operator), string(profile.Queue), string(authority.Source))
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
			ProfileID:  profile.ID,
			Source:     model.SourceID(source),
			Region:     profile.Region,
			Operator:   profile.Operator,
			Queue:      profile.Queue,
			DateLabel:  label,
			Epoch:      authority.Epoch,
			Generation: authority.Generation,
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

// BatchScopeDecision implements alert.BatchDecisionSource from durable
// snapshots so advisory and unresolved-emergency qualification reaches batch
// routing before an intent is created.
func (s *batchSource) BatchScopeDecision(ctx context.Context, scope alert.BatchScope, emergency status.EmergencyState) (status.Decision, error) {
	return batchScopeDecision(ctx, s.db, scope, emergency)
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
	log   *slog.Logger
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

func (s *batchStore) CloseGeneration(ctx context.Context, generationID int64, reason alert.CloseReason, suppressedAt time.Time, suppressReason alert.SuppressReason) (alert.BatchClosure, bool, error) {
	var closure alert.BatchClosure
	var changed bool
	err := store.WithTx(ctx, s.db, func(tx *sql.Tx) error {
		facts, ok, err := store.CloseBatchGenerationFacts(ctx, tx, generationID, string(reason), suppressedAt, string(suppressReason), s.clock.Now().UTC())
		if err == nil && ok {
			closure = mapClosure(facts)
			changed = true
		}
		return err
	})
	if err != nil {
		return alert.BatchClosure{}, false, err
	}
	if changed {
		delivery.EmitClosureEvidence(ctx, s.log, closureEvidence(closure))
	}
	return closure, changed, nil
}

// mapClosure carries only durable facts from the store into the alert port.
func mapClosure(facts store.GenerationClosure) alert.BatchClosure {
	return alert.BatchClosure{
		ID: facts.ID, Reason: alert.CloseReason(facts.Reason),
		SuppressedAt: facts.SuppressedAt, DecidedAt: facts.DecidedAt,
		SuppressReason: alert.SuppressReason(facts.SuppressReason), Scope: mapAlertScope(facts.Scope),
	}
}

func closureEvidence(closure alert.BatchClosure) delivery.ClosureEvidence {
	return delivery.ClosureEvidence{
		Key: "batchclosure" + strconv.FormatInt(closure.ID, 10),
		ReasonCode: delivery.ClosureReasonCode(string(closure.Reason), string(closure.SuppressReason)),
		DecidedAt:  closure.DecidedAt.UTC().Format(time.RFC3339Nano),
		Source:     string(closure.Scope.Source), Region: string(closure.Scope.Region),
		Operator: string(closure.Scope.Operator), Queue: string(closure.Scope.Queue),
	}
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
	if err := store.EnsureBatchWatermarkTx(ctx, tx, mapScope(apply.Scope)); err != nil {
		return err
	}
	var current int64
	err := tx.QueryRowContext(ctx, `
SELECT journal_seq FROM scope_watermarks
WHERE profile_id=? AND source=? AND region=? AND operator=? AND queue=? AND date_label=? AND authority_epoch=? AND authority_generation=?`,
		apply.Scope.ProfileID, string(apply.Scope.Source), string(apply.Scope.Region),
		string(apply.Scope.Operator), string(apply.Scope.Queue), apply.Scope.DateLabel,
		apply.Scope.Epoch, apply.Scope.Generation).Scan(&current)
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
 w.journal_seq, w.windows_json, w.authority_epoch, w.authority_generation
FROM scope_watermarks w
JOIN change_batches b ON b.profile_id=w.profile_id AND b.source=w.source AND b.region=w.region
 AND b.operator=w.operator AND b.queue=w.queue AND b.date_label=w.date_label
 AND b.authority_epoch=w.authority_epoch AND b.authority_generation=w.authority_generation
WHERE b.id=?`, generationID).Scan(
		&scope.ProfileID, &scope.Source, &scope.Region, &scope.Operator, &scope.Queue, &scope.DateLabel,
		&seq, &raw, &scope.Epoch, &scope.Generation)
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
WHERE profile_id=? AND source=? AND region=? AND operator=? AND queue=? AND date_label=?
 AND authority_epoch=? AND authority_generation=?`,
		seq, raw, formatTime(now.Now().UTC()),
		scope.ProfileID, string(scope.Source), string(scope.Region),
		string(scope.Operator), string(scope.Queue), scope.DateLabel,
		scope.Epoch, scope.Generation); err != nil {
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
	evidence, err := presentationEvidence(ctx, tx, intent)
	if err != nil {
		if errors.Is(err, alert.ErrQualifiedIntentNotAllowed) {
			return false, nil
		}
		return false, err
	}
	payload, err := json.Marshal(bridgedBatchPayload{
		bridgedPayload: bridgedPayload{
			Payload:               decoded,
			RequiresFreshSchedule: intent.Kind.ScheduleDerived(),
			Quiet:                 string(delivery.QuietSuppress),
			Presentation:          presentationPointer(evidence),
		},
		BatchID: batchID,
	})
	if err != nil {
		return false, fmt.Errorf("app: encode batch intent payload: %w", err)
	}
	epoch, err := activationEpoch(ctx, tx, intent.ProfileID, string(intent.Source))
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
	facts, hasFacts, err := plannedIntentFacts(intent.PlannedFacts)
	if err != nil {
		return false, fmt.Errorf("app: batch intent %s: %w", intent.DedupKey, err)
	}
	var planned *store.PlannedFacts
	if hasFacts {
		planned = &facts
	}
	created, err := storeAlertIntent(ctx, tx, now.Now().UTC(), intent, payload, state, blockingIntentID, epoch, planned)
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

func quietPolicyActive(payload string, at time.Time) (bool, error) {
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
	db          *sql.DB
	clock       clock.Clock
	config      alert.Config
	thresholds  ranok.Thresholds
	log         *slog.Logger
	emergency   *emergencyEvidenceSource
	diagnostics *sourceDiagnostics
	pipeline    *Pipeline
}

func (h *batchHook) Prepare(ctx context.Context, tx *sql.Tx, request delivery.BatchRequest) (delivery.BatchPrepare, error) {
	if h.pipeline != nil {
		ctx = h.pipeline.gateSvitloRead(ctx, tx)
	} else {
		ctx = withSvitloReadGate(ctx, false, 0)
	}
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
		profile.Operator != generation.Scope.Operator || profile.Queue != generation.Scope.Queue ||
		profile.Epoch != generation.Scope.Epoch || profile.Generation != generation.Scope.Generation {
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
	freshness, incompatible, err := batchFreshnessTx(ctx, tx, generation.Scope, request.Now, h.thresholds)
	if err != nil {
		return delivery.BatchPrepare{}, err
	}
	snapshot, ok, err := latestAuthoritativeSnapshot(ctx, tx, generation.Scope, freshness)
	if err != nil {
		return delivery.BatchPrepare{}, err
	}
	h.emitFreshness(generation.Scope, snapshot, ok, freshness, incompatible, request.Now)
	if !ok {
		return delivery.BatchPrepare{Suppress: true, Reason: "unusable_schedule"}, nil
	}
	if !scheduleAlertApplicable(snapshot) {
		// A recognized applicability advisory qualifies the schedule for
		// commands, but qualification never authorizes or leaks into a digest.
		return delivery.BatchPrepare{Suppress: true, Reason: "unusable_schedule"}, nil
	}
	alertState.Generation = nil
	previous, err := h.pipeline.loadPreviousDaySnapshot(ctx, tx, snapshot)
	if err != nil {
		return delivery.BatchPrepare{}, err
	}
	if previous != nil && freshness.Stale(*previous) {
		previous = nil
	}
	parts, reason, send, err := alert.DigestAtPreSend(profile, mapAlertGeneration(*generation), alertState, snapshot, previous, request.Now)
	if err != nil {
		// ErrDigestUnusable and ErrDigestTooLong propagate unchanged: no digest
		// text, no frozen part, no successful attempt.
		return delivery.BatchPrepare{}, err
	}
	if !send {
		if reason == alert.CloseNoop {
			return delivery.BatchPrepare{Suppress: true, Reason: "digest_no_net_changes"}, nil
		}
		return delivery.BatchPrepare{Suppress: true, Reason: string(reason)}, nil
	}
	if err := store.ExtendReservation(ctx, tx, generation.ID, state.Seq, state.Windows); err != nil {
		return delivery.BatchPrepare{}, err
	}
	return h.digestPrepare(ctx, tx, request, generation.Scope, snapshot, parts)
}

// emitFreshness reports the gate's own verdict through the shared observer.
// The suppression decision is already made; this only records the transition
// and never fabricates a snapshot state for a scope without a row.
func (h *batchHook) emitFreshness(scope store.BatchScope, snapshot model.Snapshot, usable bool, verdict ranok.Freshness, incompatible int, now time.Time) {
	if !h.diagnostics.enabled() {
		return
	}
	limits := h.thresholds
	if limits.FetchRecency <= 0 {
		limits.FetchRecency = ranok.DefaultFetchRecency
	}
	if limits.MaxPublicationAge <= 0 {
		limits.MaxPublicationAge = ranok.DefaultMaxPublicationAge
	}
	verdict.Now = now
	verdict.Thresholds = h.thresholds
	observation := freshnessObservation{
		Source:         scope.Source,
		Region:         scope.Region,
		Operator:       scope.Operator,
		Queue:          scope.Queue,
		DateLabel:      scope.DateLabel,
		Usable:         usable,
		EvaluatedAt:    now,
		LastSuccessAt:  verdict.LastSuccessAt,
		HasLastSuccess: verdict.HasLastSuccess && !verdict.LastSuccessAt.IsZero(),
		FetchRecency:   limits.FetchRecency,
		MaxAge:         limits.MaxPublicationAge,
	}
	if usable {
		if age, basis := verdict.PublicationAge(snapshot); basis != ranok.AgeBasisUnavailable {
			observation.Age = age
			observation.HasAge = true
		}
	} else {
		switch {
		case incompatible > 0:
			observation.Reason = "incompatible"
		case !verdict.HasLastSuccess || verdict.LastSuccessAt.IsZero():
			observation.Reason = "no_success"
		case now.Before(verdict.LastSuccessAt) || now.Sub(verdict.LastSuccessAt) > limits.FetchRecency:
			observation.Reason = "fetch_recency"
		case snapshot.ID != "":
			observation.Reason = "observation_age"
		default:
			observation.Reason = "unavailable_timestamp"
		}
	}
	h.diagnostics.FreshnessSweep(now)
	h.diagnostics.Freshness(observation)
}

func (h *batchHook) Terminal(ctx context.Context, tx *sql.Tx, batchID int64, outcome string) error {
	facts, changed, err := store.CloseBatchGenerationFacts(ctx, tx, batchID, outcome, time.Time{}, "", h.clock.Now().UTC())
	if err != nil || !changed {
		return err
	}
	delivery.BufferClosure(ctx, closureEvidence(mapClosure(facts)))
	return nil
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

// BatchScopeDecision implements alert.BatchDecisionSource inside the caller's
// pre-send transaction.
func (s *txBatchSource) BatchScopeDecision(ctx context.Context, scope alert.BatchScope, emergency status.EmergencyState) (status.Decision, error) {
	return batchScopeDecision(ctx, s.tx, scope, emergency)
}

func batchScopeDecision(ctx context.Context, reader appSQLReader, scope alert.BatchScope, emergency status.EmergencyState) (status.Decision, error) {
	var id, state, reason, source string
	var stale, intervals int
	err := reader.QueryRowContext(ctx, `
SELECT s.id, s.publication_state, s.stale, s.unavailable_reason, s.source_id,
 (SELECT COUNT(*) FROM intervals i WHERE i.snapshot_id=s.id)
FROM snapshots s
WHERE s.source_id=? AND s.region_id=? AND s.operator_id=? AND s.queue_key=? AND s.date_label=?
ORDER BY rtrim(s.fetched_at,'Z') DESC, s.id DESC LIMIT 1`,
		string(scope.Source), string(scope.Region), string(scope.Operator), string(scope.Queue), scope.DateLabel).
		Scan(&id, &state, &stale, &reason, &source, &intervals)
	if errors.Is(err, sql.ErrNoRows) {
		return status.Decision{Mode: status.ModeUnavailable, Reason: status.QualificationNone}, nil
	}
	if err != nil {
		return status.Decision{}, fmt.Errorf("app: read batch scope decision %s: %w", scope, store.Translate(err))
	}
	view := status.DayView{
		Queue: scope.Queue, Label: scope.DateLabel, State: model.PublicationState(state),
		Source: model.SourceID(source), Snapshot: model.SnapshotRef{ID: id, DateLabel: scope.DateLabel},
		Stale: stale == 1, UnavailableReason: reason,
	}
	if !store.UnavailableReasonEligible(reason) {
		view.Stale = true
	}
	if view.State == model.StateScheduled && intervals > 0 {
		view.Segments = []status.DaySegment{{Kind: status.DaySegmentPowerGap, StartLocal: "00:00", EndLocal: "00:01"}}
	}
	return status.DayDecision(view, emergency), nil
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

func (s *txBatchStore) CloseGeneration(ctx context.Context, generationID int64, reason alert.CloseReason, suppressedAt time.Time, suppressReason alert.SuppressReason) (alert.BatchClosure, bool, error) {
	facts, changed, err := store.CloseBatchGenerationFacts(ctx, s.tx, generationID, string(reason), suppressedAt, string(suppressReason), s.clock.Now().UTC())
	if err != nil || !changed {
		return alert.BatchClosure{}, false, err
	}
	closure := mapClosure(facts)
	delivery.BufferClosure(ctx, closureEvidence(closure))
	return closure, true, nil
}

type txBatchPolicy struct{ tx *sql.Tx }

func (p *txBatchPolicy) AsOf(ctx context.Context, user identity.UserID, at time.Time) (alert.PolicyVerdict, error) {
	return policyAsOf(ctx, p.tx, user, at)
}

func policyAsOf(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, user identity.UserID, at time.Time) (alert.PolicyVerdict, error) {
	// Silence belongs to each profile; retained member-level pause history is
	// never a policy input for the named-profile generation.
	verdict := alert.PolicyVerdict{PauseCovered: true}
	var payload string
	err := q.QueryRowContext(ctx, `
SELECT payload FROM profile_policy_history
WHERE user_id=? AND kind='quiet' AND effective_from <= ?
 AND (effective_to IS NULL OR effective_to > ?)
ORDER BY effective_from DESC LIMIT 1`, int64(user), formatTime(at), formatTime(at)).Scan(&payload)
	if errors.Is(err, sql.ErrNoRows) {
		return verdict, nil
	}
	if err != nil {
		return verdict, err
	}
	active, err := quietPolicyActive(payload, at)
	if err != nil {
		return verdict, err
	}
	verdict.QuietCovered, verdict.QuietActive = true, active
	return verdict, nil
}

// loadAlertProfileTx reads the current scope and alert toggles of one profile
// inside the pre-send transaction.
func loadAlertProfileTx(ctx context.Context, tx *sql.Tx, profileID string) (alert.Profile, bool, error) {
	var (
		profile                                          alert.Profile
		userID                                           int64
		region, operator, queue, regionName, profileName string
		notificationsEnabled                             int
		deletionRequested                                int
		lead                                             int
		prewarning, start, change, cancel                int
	)
	err := tx.QueryRowContext(ctx, `
SELECT p.id, p.user_id, p.region_id, p.operator_id, p.queue_key,
 p.notifications_enabled, p.deletion_requested, p.lead_minutes,
 p.alert_prewarning, p.alert_start, p.alert_change, p.alert_cancel, COALESCE(r.name,''), p.profile_name
FROM profiles p LEFT JOIN regions r ON r.id=p.region_id
WHERE p.id=? AND p.active=1`, profileID).
		Scan(&profile.ID, &userID, &region, &operator, &queue, &notificationsEnabled,
			&deletionRequested, &lead, &prewarning, &start, &change, &cancel, &regionName, &profileName)
	if errors.Is(err, sql.ErrNoRows) {
		return profile, false, nil
	}
	if err != nil {
		return profile, false, fmt.Errorf("app: read batch profile %s: %w", profileID, store.Translate(err))
	}
	profile.UserID = identity.UserID(userID)
	profile.Region = model.RegionID(region)
	profile.RegionLabel = regionName
	profile.ProfileLabel = profilepkg.Name(profileName).DisplayLabel()
	profile.Operator = model.OperatorID(operator)
	profile.Queue = model.QueueKey(queue)
	profile.NotificationsEnabled = notificationsEnabled == 1
	profile.DeletionRequested = deletionRequested == 1
	authority, authorityErr := readProfileAuthority(ctx, tx, profileID)
	if authorityErr == nil {
		profile.Source = authority.Source
		profile.Epoch = authority.Epoch
		profile.Generation = authority.Generation
	} else if !errors.Is(authorityErr, errProfileAuthorityUnavailable) {
		return profile, false, fmt.Errorf("app: read batch profile %s authority: %w", profileID, authorityErr)
	}
	profile.Settings = alert.Settings{
		Lead:         time.Duration(lead) * time.Minute,
		PreWarning:   prewarning == 1,
		Start:        start == 1,
		Change:       change == 1,
		Cancellation: cancel == 1,
	}
	return profile, true, nil
}

// batchFreshnessTx builds the current freshness verdict for one source and
// region on the caller's reader — the pre-send transaction or the preview's
// dedicated read-only connection. It reuses the ingestion policy unchanged:
// the last successful region fetch bounds fetch recency, and the snapshot's
// source publication time, or its first observation, bounds publication age.
// A source with no recorded success is never current. The incompatible count
// is diagnostic only and never authorizes a snapshot.
func batchFreshnessTx(ctx context.Context, reader appSQLReader, scope store.BatchScope, now time.Time, thresholds ranok.Thresholds) (ranok.Freshness, int, error) {
	if scope.Source == "svitlo" {
		return svitloHealthFreshness(ctx, reader, string(scope.Region), string(scope.Operator), now, thresholds)
	}
	var lastSuccess sql.NullString
	var incompatible int
	err := reader.QueryRowContext(ctx, `
SELECT last_success_at, incompatible FROM source_health WHERE source_id=? AND region_id=? AND operator_id=?`,
		string(scope.Source), string(scope.Region), string(scope.Operator)).Scan(&lastSuccess, &incompatible)
	freshness := ranok.Freshness{Now: now, Thresholds: thresholds}
	if errors.Is(err, sql.ErrNoRows) {
		return freshness, 0, nil
	}
	if err != nil {
		return freshness, 0, fmt.Errorf("app: read batch source health %s/%s/%s: %w", scope.Source, scope.Region, scope.Operator, store.Translate(err))
	}
	// A rejected payload keeps its last success timestamp for diagnostics but
	// must never authorize a batch: only a new compatible payload may.
	if incompatible == 0 && lastSuccess.Valid && lastSuccess.String != "" {
		freshness.LastSuccessAt = parseTime(lastSuccess.String)
		freshness.HasLastSuccess = !freshness.LastSuccessAt.IsZero()
	}
	return freshness, incompatible, nil
}

// latestAuthoritativeSnapshot reads the latest current authoritative usable
// snapshot of the caller's full scope and source on the caller's reader —
// the pre-send transaction or the preview's dedicated read-only connection.
// Another source, region, operator, or date is never used; an unusable newest
// row has no fallback.
func latestAuthoritativeSnapshot(ctx context.Context, reader appSQLReader, scope store.BatchScope, freshness ranok.Freshness) (model.Snapshot, bool, error) {
	var (
		snapshot                                      model.Snapshot
		source, region, operator, queue, label, state string
		fetchedAt, unavailableReason                  string
		publishedAt                                   sql.NullString
		firstObservedAt                               string
		payloadVersion, digest                        string
		hasPublishedAt, offsetMismatch, stale         int
	)
	err := reader.QueryRowContext(ctx, `
SELECT id, source_id, region_id, operator_id, queue_key, date_label, publication_state,
 fetched_at, published_at, has_published_at, first_observed_at, payload_version,
 canonical_digest, offset_mismatch, stale, unavailable_reason
FROM snapshots
WHERE source_id=? AND region_id=? AND operator_id=? AND queue_key=? AND date_label=?
ORDER BY rtrim(fetched_at,'Z') DESC, id DESC LIMIT 1`,
		string(scope.Source), string(scope.Region), string(scope.Operator), string(scope.Queue), scope.DateLabel).
		Scan(&snapshot.ID, &source, &region, &operator, &queue, &label, &state, &fetchedAt, &publishedAt,
			&hasPublishedAt, &firstObservedAt, &payloadVersion, &digest, &offsetMismatch, &stale, &unavailableReason)
	if errors.Is(err, sql.ErrNoRows) {
		return snapshot, false, nil
	}
	if err != nil {
		return snapshot, false, fmt.Errorf("app: read batch snapshot %s: %w", scope, store.Translate(err))
	}
	if stale == 1 || !store.UnavailableReasonEligible(unavailableReason) {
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
	snapshot.UnavailableReason = unavailableReason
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
	rows, err := reader.QueryContext(ctx, `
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

// digestFreshness implements delivery.DigestFreshness over the app's own
// intents table. It counts only root digest intents — dedup_key LIKE
// 'batch:%' — so the group's own frozen continuation parts never supersede
// each other, and only roots whose send has begun or completed
// (sending/sent/uncertain) and that were created after the frozen group's
// root. The carried snapshot digest is diagnostic and never the cancellation
// key: a merely newer snapshot does not drop remaining rows. A failed read is
// returned as an error so the attempt sends nothing.
type digestFreshness struct{}

func (digestFreshness) SupersededByNewerDigest(ctx context.Context, tx *sql.Tx, identity delivery.DigestIdentity, rootIntentID string) (bool, error) {
	if identity.ProfileID == "" || identity.RegionID == "" || identity.OperatorID == "" ||
		identity.QueueKey == "" || identity.DateLabel == "" || identity.SourceID == "" || rootIntentID == "" {
		return false, fmt.Errorf("app: digest freshness missing identity fields")
	}
	var count int
	err := tx.QueryRowContext(ctx, `
SELECT COUNT(*) FROM intents
WHERE profile_id=? AND kind='digest' AND dedup_key LIKE 'batch:%' AND id<>?
 AND state IN ('sending','sent','uncertain')
 AND COALESCE(json_extract(payload,'$.region'),'')=?
 AND COALESCE(json_extract(payload,'$.operator'),'')=?
 AND COALESCE(json_extract(payload,'$.queue'),'')=?
 AND COALESCE(json_extract(payload,'$.date_label'),'')=?
 AND COALESCE(json_extract(payload,'$.source'),'')=?
 AND created_at > (SELECT created_at FROM intents WHERE id=?)`,
		identity.ProfileID, rootIntentID,
		identity.RegionID, identity.OperatorID, identity.QueueKey, identity.DateLabel, identity.SourceID,
		rootIntentID).Scan(&count)
	if err != nil {
		return false, fmt.Errorf("app: read newer digest roots: %w", store.Translate(err))
	}
	return count > 0, nil
}

// publicationFreshness implements delivery.PublicationFreshness with the same
// authoritative-snapshot read and freshness thresholds the publication itself
// was evaluated under. A missing or unusable authoritative snapshot arrives as
// an error wrapping delivery.ErrPublicationUnavailable, so the outbox cancels
// the part as publication_unavailable instead of sending a stale revision;
// any other failure propagates so the attempt sends nothing.
type publicationFreshness struct {
	thresholds ranok.Thresholds
	now        func() time.Time
}

func (f publicationFreshness) Superseded(ctx context.Context, tx *sql.Tx, identity delivery.PublicationIdentity) (bool, error) {
	if identity.ProfileID == "" || identity.RegionID == "" || identity.OperatorID == "" ||
		identity.QueueKey == "" || identity.DateLabel == "" || identity.SnapshotDigest == "" ||
		identity.SourceID == "" {
		return false, fmt.Errorf("app: publication freshness missing identity fields")
	}
	scope := store.BatchScope{
		Source:    model.SourceID(identity.SourceID),
		Region:    model.RegionID(identity.RegionID),
		Operator:  model.OperatorID(identity.OperatorID),
		Queue:     model.QueueKey(identity.QueueKey),
		DateLabel: identity.DateLabel,
	}
	freshness, _, err := batchFreshnessTx(ctx, tx, scope, f.now(), f.thresholds)
	if err != nil {
		return false, err
	}
	snapshot, ok, err := latestAuthoritativeSnapshot(ctx, tx, scope, freshness)
	if err != nil {
		return false, err
	}
	if !ok {
		return false, fmt.Errorf("%w: no usable authoritative snapshot for %s", delivery.ErrPublicationUnavailable, scope)
	}
	return snapshot.Provenance.Digest != identity.SnapshotDigest, nil
}

// bridgedTailPayload is the frozen continuation payload of an oversized
// digest: the same bridged payload the outbox decodes, plus the frozen root
// the send-start supersession check compares against. It deliberately has no
// batch_id — a tail is never itself a nested pre-send digest — and the intent
// row carries no semantic_subject, because the root already passed the
// cross-source gate and the tails are its ordered continuation.
type bridgedTailPayload struct {
	bridgedPayload
	FrozenRoot string `json:"frozen_root"`
}

// previousKyivDateLabel shifts a literal YYYY-MM-DD label one Kyiv calendar
// day back. An unparseable label shifts nothing and reports false, so a
// non-calendar label never reads a wrong previous day.
func previousKyivDateLabel(label string) (string, bool) {
	if label == "" {
		return "", false
	}
	day, err := time.ParseInLocation("2006-01-02", label, kyivLocation())
	if err != nil {
		return "", false
	}
	return time.Date(day.Year(), day.Month(), day.Day()-1, 0, 0, 0, 0, kyivLocation()).Format("2006-01-02"), true
}

// PreviousDayDigestSnapshot reads, through the caller's reader — the pre-send
// transaction or the preview's dedicated read-only connection — the latest
// snapshot of the digest's previous Kyiv date for the explicit source of the
// today snapshot — never the activation projection, and never the
// today-authoritative filter. Ordering follows the day resolver's latestFor
// semantics: fetched_at, then published_at, then row identity. A missing,
// stale, unpublished, unknown, or otherwise unusable previous day returns nil,
// so the digest renders no invented crossing row and no leading green gap;
// the day resolver applies its own trust gate on top. A read failure is
// returned, never replaced.
func PreviousDayDigestSnapshot(ctx context.Context, reader appSQLReader, scope store.BatchScope, today model.Snapshot) (*model.Snapshot, error) {
	label, ok := previousKyivDateLabel(today.DateLabel)
	if !ok {
		return nil, nil
	}
	var (
		snapshot                 model.Snapshot
		source, region, operator string
		queue, labelOut, state   string
		fetchedAt                string
		publishedAt              sql.NullString
		hasPublishedAt           int
		firstObservedAt          string
		payloadVersion, digest   string
		offsetMismatch, stale    int
		unavailableReason        string
	)
	err := reader.QueryRowContext(ctx, `
SELECT id, source_id, region_id, operator_id, queue_key, date_label, publication_state,
 fetched_at, published_at, has_published_at, first_observed_at, payload_version,
 canonical_digest, offset_mismatch, stale, unavailable_reason
FROM snapshots
WHERE source_id=? AND region_id=? AND operator_id=? AND queue_key=? AND date_label=?
ORDER BY rtrim(fetched_at,'Z') DESC, COALESCE(rtrim(published_at,'Z'),'') DESC, id DESC
LIMIT 1`,
		string(scope.Source), string(scope.Region), string(scope.Operator),
		string(scope.Queue), label).
		Scan(&snapshot.ID, &source, &region, &operator, &queue, &labelOut, &state,
			&fetchedAt, &publishedAt, &hasPublishedAt, &firstObservedAt, &payloadVersion,
			&digest, &offsetMismatch, &stale, &unavailableReason)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("app: read digest previous-day snapshot %s: %w", scope, store.Translate(err))
	}
	if stale == 1 || !store.UnavailableReasonEligible(unavailableReason) ||
		(model.PublicationState(state) != model.StateScheduled && model.PublicationState(state) != model.StateNoScheduledOutages) {
		// Missing, stale, unpublished, or unknown previous day: the digest
		// contributes no crossing interval and no previous-day coverage.
		return nil, nil
	}
	snapshot.Source = model.SourceID(source)
	snapshot.Region = model.RegionID(region)
	snapshot.Operator = model.OperatorID(operator)
	snapshot.Queue = model.QueueKey(queue)
	snapshot.DateLabel = labelOut
	snapshot.State = model.PublicationState(state)
	snapshot.Stale = false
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
	rows, err := reader.QueryContext(ctx, `
SELECT interval_id, queue_key, date_label, start_utc, end_utc, certainty
FROM intervals WHERE snapshot_id=? ORDER BY start_utc`, snapshot.ID)
	if err != nil {
		return nil, fmt.Errorf("app: read digest previous-day intervals: %w", store.Translate(err))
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
			return nil, fmt.Errorf("app: scan digest previous-day interval: %w", err)
		}
		interval.Queue = model.QueueKey(queueKey)
		interval.DateLabel = date
		interval.Start = parseTime(startUTC)
		interval.End = parseTime(endUTC)
		interval.Certainty = model.Certainty(certainty)
		snapshot.Intervals = append(snapshot.Intervals, interval)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("app: read digest previous-day intervals: %w", err)
	}
	return &snapshot, nil
}

// digestPrepare maps the rendered digest parts onto the BatchPrepare
// contract. A one-part digest keeps today's path: its text is returned and
// nothing is persisted. For more parts, part 1 stays this attempt's Text and
// parts 2..N become the ordered frozen continuation rows of
// digest-group|<generationID>; Outbox.finishSent inserts them through
// store.InsertFrozenIntentsTx inside the terminal transaction, so a tail row
// exists only if part 1 was durably accepted. Every tail row stores the same
// DateLabel, a non-empty SnapshotDigest, Source, State and Intervals, and its
// own final Text — text is never rewritten after insertion — with the root
// intent's expiry and no batch_id and no semantic_subject.
func (h *batchHook) digestPrepare(ctx context.Context, tx *sql.Tx, request delivery.BatchRequest, scope store.BatchScope, today model.Snapshot, parts []string) (delivery.BatchPrepare, error) {
	if h.pipeline != nil {
		ctx = h.pipeline.gateSvitloRead(ctx, tx)
	} else {
		ctx = withSvitloReadGate(ctx, false, 0)
	}
	if len(parts) == 0 {
		return delivery.BatchPrepare{}, errors.New("app: digest render produced no parts")
	}
	if len(parts) == 1 {
		return delivery.BatchPrepare{Text: parts[0]}, nil
	}
	rootKey := request.IntentKey
	if rootKey == "" {
		rootKey = fmt.Sprintf("batch:%d", request.BatchID)
	}
	var rootID, rootPayloadRaw, rootExpiresAt string
	err := tx.QueryRowContext(ctx, `SELECT id, payload, expires_at FROM intents WHERE dedup_key=?`, rootKey).
		Scan(&rootID, &rootPayloadRaw, &rootExpiresAt)
	if errors.Is(err, sql.ErrNoRows) {
		return delivery.BatchPrepare{}, fmt.Errorf("app: digest root intent %s missing", rootKey)
	}
	if err != nil {
		return delivery.BatchPrepare{}, fmt.Errorf("app: read digest root intent %s: %w", rootKey, store.Translate(err))
	}
	var root bridgedBatchPayload
	if err := json.Unmarshal([]byte(rootPayloadRaw), &root); err != nil {
		return delivery.BatchPrepare{}, fmt.Errorf("app: decode digest root payload %s: %w", rootKey, err)
	}
	if today.Provenance.Digest == "" {
		return delivery.BatchPrepare{}, fmt.Errorf("app: digest tail without snapshot digest for %s", scope)
	}
	expiresAt := request.ExpiresAt
	if expiresAt.IsZero() {
		expiresAt = parseTime(rootExpiresAt)
	}
	epoch, err := activationEpoch(ctx, tx, request.ProfileID, string(scope.Source))
	if err != nil {
		return delivery.BatchPrepare{}, err
	}
	now := request.Now.UTC()
	group := fmt.Sprintf("digest-group|%d", request.BatchID)
	tail := make([]store.FrozenIntent, 0, len(parts)-1)
	for _, text := range parts[1:] {
		payload := root.Payload
		payload.Text = text
		payload.SnapshotDigest = today.Provenance.Digest
		encoded, err := json.Marshal(bridgedTailPayload{
			bridgedPayload: bridgedPayload{
				Payload:               payload,
				RequiresFreshSchedule: true,
				Quiet:                 string(delivery.QuietSuppress),
			},
			FrozenRoot: rootID,
		})
		if err != nil {
			return delivery.BatchPrepare{}, fmt.Errorf("app: encode digest tail payload: %w", err)
		}
		hash := sha256.Sum256(encoded)
		tail = append(tail, store.FrozenIntent{
			IntentID:         rand.Text(),
			DeliveryID:       rand.Text(),
			UserID:           int64(request.UserID),
			ChatID:           int64(request.ChatID),
			SourceID:         string(scope.Source),
			SourceEpoch:      epoch,
			ProfileID:        request.ProfileID,
			Kind:             string(alert.KindDigest),
			Payload:          string(encoded),
			PayloadHash:      hex.EncodeToString(hash[:]),
			NotBefore:        formatTime(now),
			ExpiresAt:        formatTime(expiresAt),
			CreatedAt:        formatTime(now),
			ProvenanceOrigin: "payload",
		})
	}
	return delivery.BatchPrepare{Text: parts[0], Tail: tail, Group: group}, nil
}
