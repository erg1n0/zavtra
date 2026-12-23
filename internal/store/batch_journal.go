package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"
	_ "time/tzdata"

	"energy-mk/internal/logging"
	"energy-mk/internal/schedule/model"
)

// BatchScope identifies one full digest journal stream. A different source,
// region, operator, queue, or literal date is a separate stream and never
// enters another stream's events or digests.
type BatchScope struct {
	ProfileID  string
	Source     model.SourceID
	Region     model.RegionID
	Operator   model.OperatorID
	Queue      model.QueueKey
	DateLabel  string
	Epoch      int64
	Generation int64
}

// String returns a stable diagnostic key. It never contains message text.
func (s BatchScope) String() string {
	return fmt.Sprintf("%s|%s|%s|%s|%s|%s", s.ProfileID, s.Source, s.Region, s.Operator, s.Queue, s.DateLabel)
}

// UnavailableReasonEligible reports whether a persisted unavailable reason
// still allows schedule-derived routing. Only the parser-classified
// applicability advisory is admitted; every other reason fails closed.
func UnavailableReasonEligible(reason string) bool {
	return reason == "" || reason == "schedule_may_not_apply"
}

// JournalRevision is one ordered semantic publication revision.
// Stale also covers persisted unavailability reasons that prevent routing
// even if the publication's nominal state is scheduled.
type JournalRevision struct {
	Seq         int64
	State       model.PublicationState
	Stale       bool
	Windows     []model.Interval
	ObservedAt  time.Time
	PublishedAt time.Time
}

// Usable reports whether a revision may be differenced. Stale, unpublished,
// and unknown content produces no events and leaves the watermark in place.
func (r JournalRevision) Usable() bool {
	if r.Stale {
		return false
	}
	switch r.State {
	case model.StateScheduled, model.StateNoScheduledOutages:
		return true
	default:
		return false
	}
}

// JournalConsumption reports one ordered consumption of a scope's journal.
type JournalConsumption struct {
	// FromSeq is the watermark the consumption started at.
	FromSeq int64
	// Watermark is the last revision whose routing committed. It equals
	// FromSeq when no usable revision was found.
	Watermark int64
	// BaselineSeq is the scope's durable activation baseline.
	BaselineSeq int64
	// Windows is the trusted window set at Watermark.
	Windows []model.Interval
	// Gap reports that the journal entry anchoring the watermark was pruned,
	// so the first processed revision was differenced directly against the
	// stored windows. It is logged once, without schedule content.
	Gap bool
	// Revisions counts revisions passed to the route callback.
	Revisions int
}

type journalWindow struct {
	Start     time.Time       `json:"start"`
	End       time.Time       `json:"end"`
	Certainty model.Certainty `json:"certainty"`
	ID        string          `json:"id,omitempty"`
}

var journalKyiv, journalKyivErr = time.LoadLocation("Europe/Kyiv")

// DecodeJournalWindows reads windows in their owning scope. Historical JSON
// omitted IDs; recover them from labelled Kyiv wall-clock minutes where
// possible. An ambiguous Ranok midnight ID remains unset in read-only history.
func DecodeJournalWindows(raw string, scope BatchScope) ([]model.Interval, error) {
	if raw == "" {
		return nil, nil
	}
	var windows []journalWindow
	if err := json.Unmarshal([]byte(raw), &windows); err != nil {
		return nil, fmt.Errorf("decode journal windows: %w", err)
	}
	out := make([]model.Interval, 0, len(windows))
	for _, window := range windows {
		id := window.ID
		if id == "" {
			if journalKyivErr != nil {
				return nil, fmt.Errorf("load journal timezone: %w", journalKyivErr)
			}
			start, end := window.Start.In(journalKyiv), window.End.In(journalKyiv)
			startMinute := start.Hour()*60 + start.Minute()
			endMinute := end.Hour()*60 + end.Minute()
			nextDayMidnight := endMinute == 0 && end.Format(time.DateOnly) > scope.DateLabel
			// Ranok used literal end minutes as IDs. For a nonzero start,
			// both end=0 (rollover) and end=1440 yield the same stored instant.
			if !nextDayMidnight || scope.Source != "ranok" || startMinute == 0 {
				if nextDayMidnight {
					endMinute = 24 * 60
				}
				id = fmt.Sprintf("%s/%s/%d-%d", scope.Queue, scope.DateLabel, startMinute, endMinute)
			}
		}
		out = append(out, model.Interval{
			ID:        id,
			Queue:     scope.Queue,
			DateLabel: scope.DateLabel,
			Start:     window.Start.UTC(),
			End:       window.End.UTC(),
			Certainty: window.Certainty,
		})
	}
	return out, nil
}

// EncodeJournalWindows encodes a window set into the canonical journal JSON.
func EncodeJournalWindows(windows []model.Interval) (string, error) {
	encoded := make([]journalWindow, 0, len(windows))
	for _, window := range windows {
		encoded = append(encoded, journalWindow{
			Start:     window.Start.UTC(),
			End:       window.End.UTC(),
			Certainty: window.Certainty,
			ID:        window.ID,
		})
	}
	raw, err := json.Marshal(encoded)
	if err != nil {
		return "", fmt.Errorf("encode journal windows: %w", err)
	}
	return string(raw), nil
}

// WindowJSON encodes one optional window for the event ledger.
func WindowJSON(window *model.Interval) string {
	if window == nil {
		return ""
	}
	raw, err := EncodeJournalWindows([]model.Interval{*window})
	if err != nil {
		return ""
	}
	return raw
}

// ConsumeJournal reads the active scope's journal revisions after its watermark
// in sequence order and passes each usable revision to route together with the
// trusted window set it replaces. Unusable revisions are skipped without
// advancing the watermark, so a stale revision becomes processable once a
// re-fetch refreshes the same entry. The watermark is advanced in the caller's
// transaction, so routing, generation open, and the watermark commit or roll
// back together. A pruned journal anchor is reported once as a history gap.
func ConsumeJournal(ctx context.Context, tx *sql.Tx, scope BatchScope, log *slog.Logger, route func(JournalRevision, []model.Interval) error) (JournalConsumption, error) {
	var result JournalConsumption
	var windowsRaw string
	var anchored int
	err := tx.QueryRowContext(ctx, `
SELECT w.journal_seq, w.windows_json, w.baseline_seq, EXISTS(
 SELECT 1 FROM publication_journal j WHERE j.seq=w.journal_seq AND (j.source,j.region,j.operator,j.queue,j.date_label)=(w.source,w.region,w.operator,w.queue,w.date_label)
)
FROM scope_watermarks w
JOIN current_operator_observation a ON (a.region_id,a.operator_id)=(w.region,w.operator)
WHERE w.profile_id=? AND w.source=? AND w.region=? AND w.operator=? AND w.queue=? AND w.date_label=?
 AND w.authority_epoch=? AND w.authority_generation=? AND a.source_id=w.source AND a.epoch=w.authority_epoch AND a.generation=w.authority_generation`,
		scope.ProfileID, string(scope.Source), string(scope.Region), string(scope.Operator), string(scope.Queue), scope.DateLabel,
		scope.Epoch, scope.Generation).
		Scan(&result.FromSeq, &windowsRaw, &result.BaselineSeq, &anchored)
	if errors.Is(err, sql.ErrNoRows) {
		return result, fmt.Errorf("consume active journal %s: %w", scope, Translate(err))
	}
	if err != nil {
		return result, fmt.Errorf("read watermark %s: %w", scope, Translate(err))
	}
	windows, err := DecodeJournalWindows(windowsRaw, scope)
	if err != nil {
		return result, err
	}
	result.Watermark = result.FromSeq
	result.Windows = windows
	storedSeq := result.FromSeq
	result.Gap = result.FromSeq > 0 && anchored == 0
	if result.Gap && log != nil {
		logging.EmitContext(ctx, log, slog.LevelWarn, logging.MsgJournalHistoryGap,
			logging.Component("storage"), logging.Stage("ledger"), logging.Reason("storage_fault"))
	}

	rows, err := tx.QueryContext(ctx, `
SELECT seq, state, (stale=1 OR unavailable_reason NOT IN ('','schedule_may_not_apply')), intervals_json, created_at, published_at FROM publication_journal
WHERE source=? AND region=? AND operator=? AND queue=? AND date_label=? AND seq > ?
ORDER BY seq`,
		string(scope.Source), string(scope.Region), string(scope.Operator), string(scope.Queue), scope.DateLabel, result.FromSeq)
	if err != nil {
		return result, fmt.Errorf("read journal %s: %w", scope, Translate(err))
	}
	var revisions []JournalRevision
	for rows.Next() {
		var revision JournalRevision
		var state, raw, observedAt string
		var publishedAt sql.NullString
		var stale int
		if err := rows.Scan(&revision.Seq, &state, &stale, &raw, &observedAt, &publishedAt); err != nil {
			rows.Close()
			return result, fmt.Errorf("scan journal %s: %w", scope, err)
		}
		revision.State = model.PublicationState(state)
		revision.Stale = stale != 0
		revision.ObservedAt = parseJournalTime(observedAt)
		if publishedAt.Valid {
			revision.PublishedAt = parseJournalTime(publishedAt.String)
		}
		revision.Windows, err = DecodeJournalWindows(raw, scope)
		if err != nil {
			rows.Close()
			return result, err
		}
		revisions = append(revisions, revision)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return result, fmt.Errorf("iterate journal %s: %w", scope, err)
	}
	rows.Close()

	for _, revision := range revisions {
		if !revision.Usable() {
			continue
		}
		if err := route(revision, result.Windows); err != nil {
			return result, err
		}
		result.Windows = revision.Windows
		result.Watermark = revision.Seq
		result.Revisions++
	}

	if result.Watermark != storedSeq {
		raw, err := EncodeJournalWindows(result.Windows)
		if err != nil {
			return result, err
		}
		if _, err := tx.ExecContext(ctx, `
UPDATE scope_watermarks SET journal_seq=?, windows_json=?, updated_at=?
WHERE profile_id=? AND source=? AND region=? AND operator=? AND queue=? AND date_label=?
 AND authority_epoch=? AND authority_generation=?`,
			result.Watermark, raw, formatJournalTime(time.Now()),
			scope.ProfileID, string(scope.Source), string(scope.Region), string(scope.Operator), string(scope.Queue), scope.DateLabel,
			scope.Epoch, scope.Generation); err != nil {
			return result, fmt.Errorf("advance watermark %s: %w", scope, Translate(err))
		}
	}
	return result, nil
}

// BatchEventRecord is one recorded semantic edit. Key is the deterministic
// identity of (journal seq, kind, both windows with certainty) computed by the
// routing owner.
type BatchEventRecord struct {
	Key             string
	Kind            string
	Previous        *model.Interval
	Current         *model.Interval
	Route           string
	ObservedAt      time.Time
	PublishedAt     time.Time
	SourceRevision  int64
	RoutedIntentKey string
}

// RecordBatchEvent records one routed edit. A repeated event key is a conflict
// skip, so replaying a revision or a promotion never duplicates the ledger
// row. ObservedAt keeps the original revision observation time.
func RecordBatchEvent(ctx context.Context, tx *sql.Tx, scope BatchScope, event BatchEventRecord) (bool, error) {
	observed := event.ObservedAt
	if observed.IsZero() {
		observed = time.Now()
	}
	result, err := tx.ExecContext(ctx, `
INSERT INTO batch_events(profile_id, region, operator, queue, date_label, event_key,
 observed_at, source_revision, kind, old_window, new_window, route, routed_intent_key,
 authority_epoch, authority_generation)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(profile_id, region, operator, queue, date_label, event_key) DO NOTHING`,
		scope.ProfileID, string(scope.Region), string(scope.Operator), string(scope.Queue), scope.DateLabel,
		event.Key, formatJournalTime(observed), event.SourceRevision, event.Kind,
		nullJournalString(WindowJSON(event.Previous)), nullJournalString(WindowJSON(event.Current)),
		event.Route, nullJournalString(event.RoutedIntentKey), scope.Epoch, scope.Generation)
	if err != nil {
		return false, fmt.Errorf("record batch event %s: %w", event.Key, Translate(err))
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("count batch event %s: %w", event.Key, err)
	}
	return affected == 1, nil
}

// PromoteBatchEvent records that an existing unresolved event became urgent.
// A repeated promotion is a no-op, and an already-immediate event is never
// moved back.
func PromoteBatchEvent(ctx context.Context, tx *sql.Tx, scope BatchScope, eventKey, intentKey string) (bool, error) {
	result, err := tx.ExecContext(ctx, `
UPDATE batch_events SET route='immediate', routed_intent_key=COALESCE(?, routed_intent_key)
WHERE profile_id=? AND region=? AND operator=? AND queue=? AND date_label=? AND event_key=?
 AND authority_epoch=? AND authority_generation=? AND route <> 'immediate'`,
		nullJournalString(intentKey), scope.ProfileID, string(scope.Region), string(scope.Operator),
		string(scope.Queue), scope.DateLabel, eventKey, scope.Epoch, scope.Generation)
	if err != nil {
		return false, fmt.Errorf("promote batch event %s: %w", eventKey, Translate(err))
	}
	affected, err := result.RowsAffected()
	return affected == 1, err
}

// BatchGeneration is one unresolved fixed-window digest generation.
type BatchGeneration struct {
	ID              int64
	Scope           BatchScope
	State           string
	BaselineSeq     int64
	Baseline        []model.Interval
	FirstEditAt     time.Time
	Deadline        time.Time
	ReservedSeq     int64
	ReservedWindows []model.Interval
}

// BatchState is the durable scope state used by the evaluator.
type BatchState struct {
	Scope      BatchScope
	Seq        int64
	State      model.PublicationState
	Windows    []model.Interval
	Entries    []JournalRevision
	Generation *BatchGeneration
	Events     []BatchEventRecord
	// RawSeq and RawWindows are the persisted watermark before source rebasing.
	RawSeq     int64
	RawWindows []model.Interval
	// LastReservation holds the ID and checkpoint of the closed predecessor
	// when no generation is unresolved and Events contains its pending held edits.
	LastReservation *BatchGeneration
}

// ReadBatchState reads the watermark, every journal entry after it (including
// unusable entries), the unresolved generation and its events, or the closed
// predecessor's reservation and its still-unconsumed held events.
func ReadBatchState(ctx context.Context, q interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, scope BatchScope) (BatchState, error) {
	state := BatchState{Scope: scope}
	var windowsRaw string
	err := q.QueryRowContext(ctx, `
SELECT journal_seq, windows_json FROM scope_watermarks
WHERE profile_id=? AND source=? AND region=? AND operator=? AND queue=? AND date_label=?
 AND authority_epoch=? AND authority_generation=?`,
		scope.ProfileID, string(scope.Source), string(scope.Region), string(scope.Operator), string(scope.Queue), scope.DateLabel,
		scope.Epoch, scope.Generation).
		Scan(&state.Seq, &windowsRaw)
	if errors.Is(err, sql.ErrNoRows) {
		seq, raw, _, ok, baselineErr := ImplicitJournalBaseline(ctx, q, scope)
		if baselineErr != nil {
			return state, baselineErr
		}
		if !ok {
			return state, fmt.Errorf("batch state %s: watermark missing", scope)
		}
		state.Seq, windowsRaw = seq, raw
	} else if err != nil {
		return state, fmt.Errorf("read batch watermark %s: %w", scope, Translate(err))
	}
	if state.Windows, err = DecodeJournalWindows(windowsRaw, scope); err != nil {
		return state, err
	}
	state.RawSeq, state.RawWindows = state.Seq, state.Windows

	rows, err := q.QueryContext(ctx, `
SELECT seq, state, (stale=1 OR unavailable_reason NOT IN ('','schedule_may_not_apply')), intervals_json, created_at, published_at FROM publication_journal
WHERE source=? AND region=? AND operator=? AND queue=? AND date_label=? AND seq > ?
ORDER BY seq`,
		string(scope.Source), string(scope.Region), string(scope.Operator), string(scope.Queue), scope.DateLabel, state.Seq)
	if err != nil {
		return state, fmt.Errorf("read batch journal %s: %w", scope, Translate(err))
	}
	for rows.Next() {
		var entry JournalRevision
		var entryState, raw, observedAt string
		var publishedAt sql.NullString
		var stale int
		if err := rows.Scan(&entry.Seq, &entryState, &stale, &raw, &observedAt, &publishedAt); err != nil {
			rows.Close()
			return state, fmt.Errorf("scan batch journal %s: %w", scope, err)
		}
		entry.State = model.PublicationState(entryState)
		entry.Stale = stale != 0
		entry.ObservedAt = parseJournalTime(observedAt)
		if publishedAt.Valid {
			entry.PublishedAt = parseJournalTime(publishedAt.String)
		}
		if entry.Windows, err = DecodeJournalWindows(raw, scope); err != nil {
			rows.Close()
			return state, err
		}
		state.Entries = append(state.Entries, entry)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return state, fmt.Errorf("iterate batch journal %s: %w", scope, err)
	}
	rows.Close()

	generation, err := unresolvedGeneration(ctx, q, scope)
	if err != nil {
		return state, err
	}
	state.Generation = generation
	if generation != nil {
		state.Events, err = generationEvents(ctx, q, scope, generation.ID, 0)
		return state, err
	}
	predecessor, err := lastClosedReservation(ctx, q, scope)
	if err != nil || predecessor == nil {
		return state, err
	}
	state.Events, err = generationEvents(ctx, q, scope, 0, predecessor.ReservedSeq)
	if err == nil && len(state.Events) != 0 {
		state.LastReservation = predecessor
	}
	return state, err
}

// ImplicitJournalBaseline reads the earliest eligible published revision of
// the exact current authority for a scope that has no watermark row yet. The
// schema triggers only seed a baseline for empty unavailable reasons; this
// Go-side eligibility adds exactly the recognized applicability advisory while
// preserving the state, staleness, and authority-observation gates.
func ImplicitJournalBaseline(ctx context.Context, q journalRowQuerier, scope BatchScope) (int64, string, string, bool, error) {
	var seq int64
	var raw, created string
	err := q.QueryRowContext(ctx, `
SELECT j.seq, j.intervals_json, j.created_at
FROM publication_journal j
JOIN operator_observation_publications op ON op.journal_seq=j.seq
JOIN operator_observations o ON o.id=op.observation_id
JOIN operator_observation_publication_snapshots s ON s.observation_id=op.observation_id AND s.journal_seq=j.seq
WHERE j.source=? AND j.region=? AND j.operator=? AND j.queue=? AND j.date_label=?
 AND o.region_id=j.region AND o.operator_id=j.operator AND o.source_id=j.source
 AND o.epoch=? AND o.generation=?
 AND s.state='scheduled' AND s.stale=0 AND s.unavailable_reason IN ('','schedule_may_not_apply')
ORDER BY j.seq ASC LIMIT 1`,
		string(scope.Source), string(scope.Region), string(scope.Operator), string(scope.Queue), scope.DateLabel,
		scope.Epoch, scope.Generation).Scan(&seq, &raw, &created)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, "", "", false, nil
	}
	if err != nil {
		return 0, "", "", false, fmt.Errorf("read implicit journal baseline %s: %w", scope, Translate(err))
	}
	return seq, raw, created, true, nil
}

// EnsureBatchWatermarkTx materializes an implicit advisory baseline watermark
// inside the caller's transaction before a revision is routed against it.
func EnsureBatchWatermarkTx(ctx context.Context, tx *sql.Tx, scope BatchScope) error {
	var current int64
	err := tx.QueryRowContext(ctx, `
SELECT journal_seq FROM scope_watermarks
WHERE profile_id=? AND source=? AND region=? AND operator=? AND queue=? AND date_label=?
 AND authority_epoch=? AND authority_generation=?`,
		scope.ProfileID, string(scope.Source), string(scope.Region), string(scope.Operator), string(scope.Queue), scope.DateLabel,
		scope.Epoch, scope.Generation).Scan(&current)
	if err == nil {
		return nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("read batch watermark %s: %w", scope, Translate(err))
	}
	seq, raw, created, ok, err := ImplicitJournalBaseline(ctx, tx, scope)
	if err != nil || !ok {
		return err
	}
	if created == "" {
		created = formatJournalTime(time.Now())
	}
	if _, err := tx.ExecContext(ctx, `
INSERT INTO scope_watermarks(profile_id,source,region,operator,queue,date_label,
 journal_seq,windows_json,baseline_seq,updated_at,baseline_at,authority_epoch,authority_generation)
VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
ON CONFLICT(profile_id,source,region,operator,queue,date_label) DO UPDATE SET
 journal_seq=excluded.journal_seq, windows_json=excluded.windows_json, baseline_seq=excluded.baseline_seq,
 updated_at=excluded.updated_at, baseline_at=excluded.baseline_at,
 authority_epoch=excluded.authority_epoch, authority_generation=excluded.authority_generation
WHERE scope_watermarks.authority_epoch<>excluded.authority_epoch
 OR scope_watermarks.authority_generation<>excluded.authority_generation`,
		scope.ProfileID, string(scope.Source), string(scope.Region), string(scope.Operator), string(scope.Queue), scope.DateLabel,
		seq, raw, seq, created, created, scope.Epoch, scope.Generation); err != nil {
		return fmt.Errorf("materialize advisory baseline %s: %w", scope, Translate(err))
	}
	return nil
}

func unresolvedGeneration(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, scope BatchScope) (*BatchGeneration, error) {
	var generation BatchGeneration
	var state, baselineRaw, firstEdit, deadline string
	var reservedSeq sql.NullInt64
	var reservedRaw sql.NullString
	err := q.QueryRowContext(ctx, `
SELECT id, state, baseline_seq, baseline_windows, first_edit_at, deadline, reserved_seq, reserved_windows
FROM change_batches
WHERE profile_id=? AND source=? AND region=? AND operator=? AND queue=? AND date_label=? AND state <> 'closed'
 AND authority_epoch=? AND authority_generation=?`,
		scope.ProfileID, string(scope.Source), string(scope.Region), string(scope.Operator), string(scope.Queue), scope.DateLabel,
		scope.Epoch, scope.Generation).
		Scan(&generation.ID, &state, &generation.BaselineSeq, &baselineRaw, &firstEdit, &deadline, &reservedSeq, &reservedRaw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read unresolved generation %s: %w", scope, Translate(err))
	}
	generation.Scope = scope
	generation.State = state
	generation.FirstEditAt = parseJournalTime(firstEdit)
	generation.Deadline = parseJournalTime(deadline)
	if generation.Baseline, err = DecodeJournalWindows(baselineRaw, scope); err != nil {
		return nil, err
	}
	if reservedSeq.Valid {
		generation.ReservedSeq = reservedSeq.Int64
	}
	if reservedRaw.Valid {
		if generation.ReservedWindows, err = DecodeJournalWindows(reservedRaw.String, scope); err != nil {
			return nil, err
		}
	}
	return &generation, nil
}

func generationEvents(ctx context.Context, q interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}, scope BatchScope, generationID, heldAfterSeq int64) ([]BatchEventRecord, error) {
	rows, err := q.QueryContext(ctx, `
SELECT event_key, kind, old_window, new_window, route, observed_at, source_revision,
 COALESCE(routed_intent_key,''), j.published_at
FROM batch_events e JOIN publication_journal j ON j.seq=e.source_revision
WHERE e.profile_id=? AND e.region=? AND e.operator=? AND e.queue=? AND e.date_label=?
 AND j.source=? AND (j.region, j.operator, j.queue, j.date_label) = (e.region, e.operator, e.queue, e.date_label)
 AND e.authority_epoch=? AND e.authority_generation=?
 AND e.source_revision >= COALESCE((
  SELECT w.baseline_seq FROM scope_watermarks w
  WHERE (w.profile_id,w.source,w.region,w.operator,w.queue,w.date_label) =
        (e.profile_id,j.source,e.region,e.operator,e.queue,e.date_label)
   AND w.authority_epoch=e.authority_epoch AND w.authority_generation=e.authority_generation
 ),0)
 AND (consumed_by=? OR (consumed_by IS NULL AND (? OR (route='held' AND source_revision > ?))))
ORDER BY source_revision, event_key`,
		scope.ProfileID, string(scope.Region), string(scope.Operator), string(scope.Queue), scope.DateLabel, string(scope.Source),
		scope.Epoch, scope.Generation, generationID, generationID != 0, heldAfterSeq)
	if err != nil {
		return nil, fmt.Errorf("read generation events %s: %w", scope, Translate(err))
	}
	defer rows.Close()
	var events []BatchEventRecord
	for rows.Next() {
		var event BatchEventRecord
		var oldRaw, newRaw sql.NullString
		var observed string
		var publishedAt sql.NullString
		if err := rows.Scan(&event.Key, &event.Kind, &oldRaw, &newRaw, &event.Route, &observed,
			&event.SourceRevision, &event.RoutedIntentKey, &publishedAt); err != nil {
			return nil, fmt.Errorf("scan generation event %s: %w", scope, err)
		}
		event.ObservedAt = parseJournalTime(observed)
		if publishedAt.Valid {
			event.PublishedAt = parseJournalTime(publishedAt.String)
		}
		if oldRaw.Valid && oldRaw.String != "" {
			windows, err := DecodeJournalWindows(oldRaw.String, scope)
			if err != nil {
				return nil, err
			}
			if len(windows) == 1 {
				event.Previous = &windows[0]
			}
		}
		if newRaw.Valid && newRaw.String != "" {
			windows, err := DecodeJournalWindows(newRaw.String, scope)
			if err != nil {
				return nil, err
			}
			if len(windows) == 1 {
				event.Current = &windows[0]
			}
		}
		events = append(events, event)
	}
	return events, rows.Err()
}

// OpenGenerationRequest carries the baseline and deadline of a generation that
// must be inserted for a scope. The store writes first_edit_at/deadline only
// on insert.
type OpenGenerationRequest struct {
	BaselineSeq int64
	Baseline    []model.Interval
	FirstEditAt time.Time
	Deadline    time.Time
}

// OpenBatchGeneration inserts the scope's unresolved generation after an
// idempotent successor reconcile. If a reserved predecessor's intent/delivery
// is already terminal, the predecessor is closed in this same transaction and
// the successor inherits its reservation and the earliest held event's
// original observation time. No successor is inserted while a predecessor is
// unresolved.
func OpenBatchGeneration(ctx context.Context, tx *sql.Tx, scope BatchScope, request OpenGenerationRequest) (*BatchGeneration, bool, error) {
	existing, err := unresolvedGeneration(ctx, tx, scope)
	if err != nil {
		return nil, false, err
	}
	var predecessor *BatchGeneration
	if existing != nil {
		if existing.State != "reserved" {
			return existing, false, nil
		}
		terminal, reason, err := reservationTerminal(ctx, tx, existing.ID)
		if err != nil {
			return nil, false, err
		}
		if !terminal {
			return existing, false, nil
		}
		if _, err := closeGeneration(ctx, tx, existing.ID, reason, time.Time{}, ""); err != nil {
			return nil, false, err
		}
		predecessor = existing
	} else {
		predecessor, err = lastClosedReservation(ctx, tx, scope)
		if err != nil {
			return nil, false, err
		}
	}
	if predecessor != nil {
		earliest, ok, err := earliestHeldObservation(ctx, tx, scope, predecessor.ReservedSeq)
		if err != nil {
			return nil, false, err
		}
		if ok || existing != nil {
			request.BaselineSeq = predecessor.ReservedSeq
			request.Baseline = predecessor.ReservedWindows
		}
		if ok {
			request.FirstEditAt = earliest
			request.Deadline = earliest.Add(20 * time.Minute)
		}
	}
	if request.FirstEditAt.IsZero() {
		request.FirstEditAt = time.Now()
	}
	if request.Deadline.IsZero() {
		request.Deadline = request.FirstEditAt.Add(20 * time.Minute)
	}
	baselineRaw, err := EncodeJournalWindows(request.Baseline)
	if err != nil {
		return nil, false, err
	}
	result, err := tx.ExecContext(ctx, `
INSERT INTO change_batches(profile_id, region, operator, queue, date_label, source, state,
 baseline_seq, baseline_windows, first_edit_at, deadline, authority_epoch, authority_generation)
VALUES (?, ?, ?, ?, ?, ?, 'open', ?, ?, ?, ?, ?, ?)
ON CONFLICT(profile_id, source, region, operator, queue, date_label) WHERE state != 'closed' DO NOTHING`,
		scope.ProfileID, string(scope.Region), string(scope.Operator), string(scope.Queue), scope.DateLabel,
		string(scope.Source), request.BaselineSeq, baselineRaw,
		formatJournalTime(request.FirstEditAt), formatJournalTime(request.Deadline), scope.Epoch, scope.Generation)
	if err != nil {
		return nil, false, fmt.Errorf("open generation %s: %w", scope, Translate(err))
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return nil, false, fmt.Errorf("count open generation %s: %w", scope, err)
	}
	inserted := affected == 1
	generation, err := unresolvedGeneration(ctx, tx, scope)
	if err != nil {
		return nil, false, err
	}
	if generation == nil {
		return nil, false, fmt.Errorf("open generation %s: unresolved row missing", scope)
	}
	return generation, inserted, nil
}

func reservationTerminal(ctx context.Context, tx *sql.Tx, generationID int64) (bool, string, error) {
	var intentState, deliveryState string
	err := tx.QueryRowContext(ctx, `
SELECT i.state, COALESCE(d.state,'') FROM intents i
LEFT JOIN deliveries d ON d.intent_id = i.id
WHERE i.dedup_key = ?`, fmt.Sprintf("batch:%d", generationID)).Scan(&intentState, &deliveryState)
	if errors.Is(err, sql.ErrNoRows) {
		// A reserved generation without its intent never committed a send.
		return true, "skipped", nil
	}
	if err != nil {
		return false, "", fmt.Errorf("read reservation outcome %d: %w", generationID, Translate(err))
	}
	if deliveryState != "" && !terminalDeliveryState(deliveryState) {
		return false, "", nil
	}
	if !terminalIntentState(intentState) {
		return false, "", nil
	}
	reason := intentState
	if deliveryState != "" {
		reason = deliveryState
	}
	switch reason {
	case "sent", "failed", "uncertain", "blocked", "skipped", "cancelled", "expired":
	default:
		reason = "skipped"
	}
	return true, reason, nil
}

func terminalIntentState(state string) bool {
	switch state {
	case "sent", "failed", "uncertain", "blocked", "skipped", "cancelled", "expired":
		return true
	default:
		return false
	}
}

func terminalDeliveryState(state string) bool {
	switch state {
	case "sent", "failed", "uncertain", "blocked", "skipped", "cancelled", "expired":
		return true
	default:
		return false
	}
}

// A reservation predating the durable baseline belongs to an earlier
// comparison history (for example, before a suspension).
func lastClosedReservation(ctx context.Context, q journalRowQuerier, scope BatchScope) (*BatchGeneration, error) {
	generation := BatchGeneration{Scope: scope, State: "closed"}
	var windows string
	err := q.QueryRowContext(ctx, `
SELECT b.id, b.reserved_seq, b.reserved_windows FROM change_batches b
WHERE b.profile_id=? AND b.source=? AND b.region=? AND b.operator=? AND b.queue=? AND b.date_label=?
 AND b.authority_epoch=? AND b.authority_generation=?
 AND b.state='closed' AND b.reserved_seq IS NOT NULL AND b.reserved_windows IS NOT NULL
 AND b.reserved_seq >= COALESCE((
  SELECT w.baseline_seq FROM scope_watermarks w
  WHERE (w.profile_id,w.source,w.region,w.operator,w.queue,w.date_label) =
        (b.profile_id,b.source,b.region,b.operator,b.queue,b.date_label)
   AND w.authority_epoch=b.authority_epoch AND w.authority_generation=b.authority_generation
 ),0)
ORDER BY id DESC LIMIT 1`,
		scope.ProfileID, string(scope.Source), string(scope.Region), string(scope.Operator), string(scope.Queue), scope.DateLabel,
		scope.Epoch, scope.Generation).
		Scan(&generation.ID, &generation.ReservedSeq, &windows)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read last closed reservation %s: %w", scope, Translate(err))
	}
	generation.ReservedWindows, err = DecodeJournalWindows(windows, scope)
	if err != nil {
		return nil, err
	}
	return &generation, nil
}

func earliestHeldObservation(ctx context.Context, tx *sql.Tx, scope BatchScope, afterSeq int64) (time.Time, bool, error) {
	var observed sql.NullString
	err := tx.QueryRowContext(ctx, `
SELECT MIN(e.observed_at) FROM batch_events e JOIN publication_journal j ON j.seq=e.source_revision
WHERE e.profile_id=? AND e.region=? AND e.operator=? AND e.queue=? AND e.date_label=?
 AND j.source=? AND (j.region, j.operator, j.queue, j.date_label) = (e.region, e.operator, e.queue, e.date_label)
 AND e.authority_epoch=? AND e.authority_generation=?
 AND e.route='held' AND e.consumed_by IS NULL AND e.source_revision > ?`,
		scope.ProfileID, string(scope.Region), string(scope.Operator), string(scope.Queue), scope.DateLabel,
		string(scope.Source), scope.Epoch, scope.Generation, afterSeq).Scan(&observed)
	if err != nil {
		return time.Time{}, false, fmt.Errorf("read earliest held event %s: %w", scope, Translate(err))
	}
	return parseJournalTime(observed.String), observed.Valid, nil
}

// ReserveBatchGeneration moves the generation to reserved with the current
// watermark as its revision checkpoint, never regressing an earlier
// reservation, and consumes every queued or held event up to that checkpoint.
func ReserveBatchGeneration(ctx context.Context, tx *sql.Tx, generationID int64, reservedSeq int64, windows []model.Interval) error {
	raw, err := EncodeJournalWindows(windows)
	if err != nil {
		return err
	}
	result, err := tx.ExecContext(ctx, `
UPDATE change_batches
SET state='reserved',
 reserved_seq = CASE WHEN reserved_seq IS NULL OR reserved_seq < ?1 THEN ?1 ELSE reserved_seq END,
 reserved_windows = CASE WHEN reserved_seq IS NULL OR reserved_seq < ?1 THEN ?2 ELSE reserved_windows END
WHERE id=?3 AND state <> 'closed'`, reservedSeq, raw, generationID)
	if err != nil {
		return fmt.Errorf("reserve generation %d: %w", generationID, Translate(err))
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("count reserved generation %d: %w", generationID, err)
	}
	if affected == 0 {
		return nil
	}
	return consumeEvents(ctx, tx, generationID)
}

// ExtendReservation extends the reservation checkpoint inside the final
// pre-send transaction and consumes every event up to it.
func ExtendReservation(ctx context.Context, tx *sql.Tx, generationID int64, reservedSeq int64, windows []model.Interval) error {
	return ReserveBatchGeneration(ctx, tx, generationID, reservedSeq, windows)
}

func consumeEvents(ctx context.Context, tx *sql.Tx, generationID int64) error {
	if _, err := tx.ExecContext(ctx, `
UPDATE batch_events AS e SET consumed_by = b.id
FROM change_batches AS b, publication_journal AS j
WHERE b.id = ? AND e.consumed_by IS NULL
 AND (e.profile_id, e.region, e.operator, e.queue, e.date_label) =
     (b.profile_id, b.region, b.operator, b.queue, b.date_label)
 AND e.authority_epoch = b.authority_epoch AND e.authority_generation = b.authority_generation
 AND j.seq = e.source_revision AND j.seq <= b.reserved_seq
 AND e.source_revision >= COALESCE((
  SELECT w.baseline_seq FROM scope_watermarks w
  WHERE (w.profile_id,w.source,w.region,w.operator,w.queue,w.date_label) =
        (b.profile_id,b.source,b.region,b.operator,b.queue,b.date_label)
   AND w.authority_epoch=b.authority_epoch AND w.authority_generation=b.authority_generation
 ),0)
 AND (j.source, j.region, j.operator, j.queue, j.date_label) =
     (b.source, b.region, b.operator, b.queue, b.date_label)`, generationID); err != nil {
		return fmt.Errorf("consume batch events for generation %d: %w", generationID, Translate(err))
	}
	return nil
}

// CloseBatchGeneration records a terminal generation state. A second close is
// a no-op, so an outbox terminal transaction and a successor reconcile can
// both run safely.
func CloseBatchGeneration(ctx context.Context, tx *sql.Tx, generationID int64, reason string, suppressedAt time.Time, suppressReason string) (bool, error) {
	_, changed, err := CloseBatchGenerationFacts(ctx, tx, generationID, reason, suppressedAt, suppressReason, time.Time{})
	return changed, err
}

// GenerationClosure carries only the changed, committed facts of one closed
// generation. It is returned only when the guarded close actually changed the
// row; a second close yields no facts.
type GenerationClosure struct {
	ID                      int64
	Reason, SuppressReason  string
	SuppressedAt, DecidedAt time.Time
	Scope                   BatchScope
}

// CloseBatchGenerationFacts is the facts-returning form used by post-commit
// evidence boundaries. The legacy CloseBatchGeneration signature is retained.
func CloseBatchGenerationFacts(ctx context.Context, tx *sql.Tx, generationID int64, reason string, suppressedAt time.Time, suppressReason string, decidedAt time.Time) (GenerationClosure, bool, error) {
	var facts GenerationClosure
	var dateLabel string
	err := tx.QueryRowContext(ctx, `
SELECT source, region, operator, queue, date_label FROM change_batches WHERE id=?`, generationID).
		Scan(&facts.Scope.Source, &facts.Scope.Region, &facts.Scope.Operator, &facts.Scope.Queue, &dateLabel)
	if err != nil {
		return facts, false, fmt.Errorf("read generation scope %d: %w", generationID, Translate(err))
	}
	facts.Scope.Source = model.SourceID(facts.Scope.Source)
	facts.Scope.Region = model.RegionID(facts.Scope.Region)
	facts.Scope.Operator = model.OperatorID(facts.Scope.Operator)
	facts.Scope.Queue = model.QueueKey(facts.Scope.Queue)
	facts.Scope.DateLabel = dateLabel
	changed, err := closeGeneration(ctx, tx, generationID, reason, suppressedAt, suppressReason)
	if err != nil || !changed {
		return GenerationClosure{}, false, err
	}
	facts.ID, facts.Reason, facts.SuppressedAt, facts.SuppressReason, facts.DecidedAt =
		generationID, reason, suppressedAt, suppressReason, decidedAt
	return facts, true, nil
}

func closeGeneration(ctx context.Context, tx *sql.Tx, generationID int64, reason string, suppressedAt time.Time, suppressReason string) (bool, error) {
	var suppressed any
	if !suppressedAt.IsZero() {
		suppressed = formatJournalTime(suppressedAt)
	}
	result, err := tx.ExecContext(ctx, `
UPDATE change_batches
SET state='closed', close_reason=?, suppressed_at=COALESCE(?, suppressed_at), suppress_reason=COALESCE(?, suppress_reason)
WHERE id=? AND state <> 'closed'`,
		reason, suppressed, nullJournalString(suppressReason), generationID)
	if err != nil {
		return false, fmt.Errorf("close generation %d: %w", generationID, Translate(err))
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("count closed generation %d: %w", generationID, err)
	}
	return affected == 1, nil
}

// DueBatchGenerations lists open generations whose fixed deadline has arrived.
func DueBatchGenerations(ctx context.Context, q interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}, now time.Time) ([]BatchGeneration, error) {
	rows, err := q.QueryContext(ctx, `
SELECT id, profile_id, source, region, operator, queue, date_label, state, baseline_seq,
 baseline_windows, first_edit_at, deadline, reserved_seq, reserved_windows,
 authority_epoch, authority_generation
FROM change_batches WHERE state='open' AND deadline <= ? ORDER BY deadline, id`, formatJournalTime(now))
	if err != nil {
		return nil, fmt.Errorf("read due generations: %w", Translate(err))
	}
	defer rows.Close()
	var generations []BatchGeneration
	for rows.Next() {
		var generation BatchGeneration
		var profileID, source, region, operator, queue, dateLabel, state, baselineRaw, firstEdit, deadline string
		var reservedSeq sql.NullInt64
		var reservedRaw sql.NullString
		var epoch, authorityGeneration int64
		if err := rows.Scan(&generation.ID, &profileID, &source, &region, &operator, &queue, &dateLabel,
			&state, &generation.BaselineSeq, &baselineRaw, &firstEdit, &deadline, &reservedSeq, &reservedRaw,
			&epoch, &authorityGeneration); err != nil {
			return nil, fmt.Errorf("scan due generation: %w", err)
		}
		generation.Scope = BatchScope{
			ProfileID: profileID, Source: model.SourceID(source), Region: model.RegionID(region),
			Operator: model.OperatorID(operator), Queue: model.QueueKey(queue), DateLabel: dateLabel,
			Epoch: epoch, Generation: authorityGeneration,
		}
		generation.State = state
		generation.FirstEditAt = parseJournalTime(firstEdit)
		generation.Deadline = parseJournalTime(deadline)
		if generation.Baseline, err = DecodeJournalWindows(baselineRaw, generation.Scope); err != nil {
			return nil, err
		}
		if reservedSeq.Valid {
			generation.ReservedSeq = reservedSeq.Int64
		}
		if reservedRaw.Valid {
			if generation.ReservedWindows, err = DecodeJournalWindows(reservedRaw.String, generation.Scope); err != nil {
				return nil, err
			}
		}
		generations = append(generations, generation)
	}
	return generations, rows.Err()
}

// GenerationBatchID parses a digest intent dedup key of the form batch:<id>.
func GenerationBatchID(key string) (int64, bool) {
	if len(key) <= len("batch:") || key[:len("batch:")] != "batch:" {
		return 0, false
	}
	var id int64
	if _, err := fmt.Sscanf(key[len("batch:"):], "%d", &id); err != nil || id <= 0 {
		return 0, false
	}
	return id, true
}

func formatJournalTime(t time.Time) string {
	return t.UTC().Truncate(time.Second).Format(time.RFC3339)
}

func parseJournalTime(value string) time.Time {
	if value == "" {
		return time.Time{}
	}
	parsed, err := time.Parse(time.RFC3339, value)
	if err != nil {
		return time.Time{}
	}
	return parsed.UTC()
}

func nullJournalString(value string) any {
	if value == "" {
		return nil
	}
	return value
}

type journalRowQuerier interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

// LoadBatchGeneration reads one generation by id. It accepts the caller's
// transaction so pre-send checks see the same snapshot as their writes.
func LoadBatchGeneration(ctx context.Context, q journalRowQuerier, id int64) (*BatchGeneration, error) {
	var generation BatchGeneration
	var profileID, source, region, operator, queue, dateLabel, state, baselineRaw, firstEdit, deadline string
	var reservedSeq sql.NullInt64
	var reservedRaw sql.NullString
	var epoch, authorityGeneration int64
	err := q.QueryRowContext(ctx, `
SELECT id, profile_id, source, region, operator, queue, date_label, state, baseline_seq,
 baseline_windows, first_edit_at, deadline, reserved_seq, reserved_windows,
 authority_epoch, authority_generation
FROM change_batches WHERE id = ?`, id).
		Scan(&generation.ID, &profileID, &source, &region, &operator, &queue, &dateLabel, &state,
			&generation.BaselineSeq, &baselineRaw, &firstEdit, &deadline, &reservedSeq, &reservedRaw,
			&epoch, &authorityGeneration)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read generation %d: %w", id, Translate(err))
	}
	generation.Scope = BatchScope{
		ProfileID: profileID, Source: model.SourceID(source), Region: model.RegionID(region),
		Operator: model.OperatorID(operator), Queue: model.QueueKey(queue), DateLabel: dateLabel,
		Epoch: epoch, Generation: authorityGeneration,
	}
	generation.State = state
	generation.FirstEditAt = parseJournalTime(firstEdit)
	generation.Deadline = parseJournalTime(deadline)
	if generation.Baseline, err = DecodeJournalWindows(baselineRaw, generation.Scope); err != nil {
		return nil, err
	}
	if reservedSeq.Valid {
		generation.ReservedSeq = reservedSeq.Int64
	}
	if reservedRaw.Valid {
		if generation.ReservedWindows, err = DecodeJournalWindows(reservedRaw.String, generation.Scope); err != nil {
			return nil, err
		}
	}
	return &generation, nil
}
