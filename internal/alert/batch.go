package alert

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"time"

	"energy-mk/internal/identity"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/schedule/status"
)

// FixedBatchWindow is the fixed delay between the first eligible non-urgent
// edit of one scope and its digest deadline. Later edits never move it.
const FixedBatchWindow = 20 * time.Minute

// BatchScope identifies one digest batch key: the full journal stream of one
// profile for one literal Kyiv schedule date. A different source, region,
// operator, queue, or date is a separate batch.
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

// String returns a stable key for fake stores and diagnostics.
func (s BatchScope) String() string {
	return fmt.Sprintf("%s|%s|%s|%s|%s|%s", s.ProfileID, s.Source, s.Region, s.Operator, s.Queue, s.DateLabel)
}

// JournalEntry is one semantic publication revision from the ordered journal.
// Stale is resolved by the journal provider with the existing usability rule,
// because staleness depends on source health rather than the row itself.
type JournalEntry struct {
	Seq        int64
	State      model.PublicationState
	Windows    []model.Interval
	ObservedAt time.Time
	Stale      bool
	// PublishedAt is the provider publication time of this revision, or the
	// zero time when the source published none. It is the only footer source
	// for individual alerts derived from urgent edits.
	PublishedAt time.Time
}

// Usable reports whether the revision may be differenced. Unpublished and
// unknown content, and stale evidence, produce no events.
func (e JournalEntry) Usable() bool {
	switch e.State {
	case model.StateScheduled, model.StateNoScheduledOutages:
	default:
		return false
	}
	return !e.Stale
}

// BatchState is the durable scope state after the watermark plus any
// unresolved generation. Entries contain every journal row after Seq in
// ascending order, including unusable rows, so a stale-to-fresh re-fetch can be
// reconsidered without advancing the watermark.
type BatchState struct {
	Scope      BatchScope
	Seq        int64
	State      model.PublicationState
	Windows    []model.Interval
	Entries    []JournalEntry
	Generation *BatchGeneration
	// Events are all recorded events of the unresolved generation, whatever
	// their routing, so eligibility can be recomputed for promotion and for
	// the urgent-only verdict.
	Events []BatchEvent
}

// GenerationState is the lifecycle state of a digest generation.
type GenerationState string

const (
	// GenerationOpen accepts new non-urgent events as queued.
	GenerationOpen GenerationState = "open"
	// GenerationReserved already has a digest intent in flight; new
	// non-urgent events are held for a successor.
	GenerationReserved GenerationState = "reserved"
)

// BatchGeneration is one unresolved fixed-window digest generation.
type BatchGeneration struct {
	ID          int64
	Scope       BatchScope
	State       GenerationState
	BaselineSeq int64
	Baseline    []model.Interval
	FirstEditAt time.Time
	Deadline    time.Time
}

// BatchRoute is the recorded routing decision for one event.
type BatchRoute string

const (
	// RouteImmediate means the event bypassed batching as an individual alert.
	RouteImmediate BatchRoute = "immediate"
	// RouteQueued means the event waits for the open generation's deadline.
	RouteQueued BatchRoute = "queued"
	// RouteHeld means a reserved generation is in flight and the event waits
	// for a successor.
	RouteHeld BatchRoute = "held"
)

// BatchEvent is one routed semantic edit of a scope.
type BatchEvent struct {
	Key        string
	Kind       status.ChangeKind
	Previous   *model.Interval
	Current    *model.Interval
	Route      BatchRoute
	ObservedAt time.Time
	Revision   int64
	// PublishedAt is the publication time of the revision that recorded the
	// event, carried so a later promotion can freeze an accurate footer.
	PublishedAt time.Time
}

// RoutedEdit is one routing decision ready to be committed atomically with its
// revision, or one promotion of an existing event.
type RoutedEdit struct {
	EventKey string
	Kind     status.ChangeKind
	Previous *model.Interval
	Current  *model.Interval
	Route    BatchRoute
	// Intent is set only when Route is Immediate and the current gates allow
	// an individual alert. A recorded event may be routed immediate without an
	// intent when quiet hours, a pause, or the disabled type suppress it.
	Intent *Intent
}

// GenerationSeed carries the baseline and deadline of a generation that must
// be inserted for a revision. Baseline is the window set in effect before the
// batch's first edit; the store writes first_edit_at and deadline only on
// insert.
type GenerationSeed struct {
	BaselineSeq int64
	Baseline    []model.Interval
	FirstEditAt time.Time
	Deadline    time.Time
}

// RevisionApply is one transaction over a consumed journal revision: record its
// routed edits, insert immediate intents, optionally open the generation, and
// advance the scope watermark to Seq.
type RevisionApply struct {
	Scope      BatchScope
	Seq        int64
	State      model.PublicationState
	Windows    []model.Interval
	ObservedAt time.Time
	Edits      []RoutedEdit
	Open       *GenerationSeed
}

// CloseReason is the terminal reason recorded when a generation closes without
// (or after) a digest intent.
type CloseReason string

const (
	CloseSuppressed  CloseReason = "suppressed"
	CloseNoop        CloseReason = "noop"
	CloseUrgentOnly  CloseReason = "urgent_only"
	CloseInvalidated CloseReason = "invalidated"
	CloseSettingsOff CloseReason = "settings_off"
)

// SuppressReason names the policy verdict that suppressed a due digest.
type SuppressReason string

const (
	SuppressQuiet            SuppressReason = "quiet"
	SuppressPause            SuppressReason = "pause"
	SuppressNoPolicyEvidence SuppressReason = "no_policy_evidence"
	SuppressEmergency        SuppressReason = "emergency"
	SuppressQualified        SuppressReason = "qualified"
)

// PolicyVerdict is the persisted quiet/pause policy covering one instant. A
// record is covered only when time-stamped history proves the policy then, so
// later settings changes and restarts cannot alter the verdict.
type PolicyVerdict struct {
	QuietCovered bool
	QuietActive  bool
	PauseCovered bool
	PauseActive  bool
}

// Suppression returns the suppression verdict for a digest deadline. Missing
// evidence for either policy always suppresses conservatively.
func (v PolicyVerdict) Suppression() (SuppressReason, bool) {
	if !v.QuietCovered || !v.PauseCovered {
		return SuppressNoPolicyEvidence, true
	}
	if v.PauseActive {
		return SuppressPause, true
	}
	if v.QuietActive {
		return SuppressQuiet, true
	}
	return "", false
}

// BatchSource supplies ordered journal state. It is implemented over
// publication_journal, scope_watermarks, change_batches, and batch_events.
type BatchSource interface {
	// BatchScopes lists the full journal scopes to evaluate for the profile.
	BatchScopes(ctx context.Context, profile Profile) ([]BatchScope, error)
	// BatchState reads the watermark, journal entries after it, the
	// unresolved generation, and that generation's recorded events.
	BatchState(ctx context.Context, scope BatchScope) (BatchState, error)
}

// BatchStore is the transactional durable port for batch state. Every method
// commits atomically with the journal-dependent write it performs.
type BatchStore interface {
	// ApplyRevision records the routed edits (conflict-skip on event key),
	// inserts immediate intents (ON CONFLICT(dedup_key) DO NOTHING), opens the
	// generation when Open is set (select-then-insert on the partial unique
	// scope index, first_edit_at/deadline only on insert), and advances the
	// scope watermark to Seq, all in one transaction.
	ApplyRevision(ctx context.Context, apply RevisionApply) error
	// Promote records urgent promotions of existing events and their intents
	// atomically. A repeat promotion of the same event is a no-op.
	Promote(ctx context.Context, scope BatchScope, promotions []RoutedEdit) error
	// Due returns unresolved open generations whose deadline is at or before
	// now. Reserved generations are never due.
	Due(ctx context.Context, now time.Time) ([]BatchGeneration, error)
	// Reserve creates the digest intent idempotently (ON CONFLICT(dedup_key) DO
	// NOTHING), sets the generation to reserved with reserved_seq equal to the
	// current watermark (never regressing), and consumes queued events with
	// seq <= reserved_seq — one transaction.
	Reserve(ctx context.Context, generationID int64, intent Intent) error
	// CloseGeneration closes a generation with its terminal reason. It returns
	// committed closure facts only when this call changed the row; a second
	// close is a no-op with no facts.
	CloseGeneration(ctx context.Context, generationID int64, reason CloseReason, suppressedAt time.Time, suppressReason SuppressReason) (BatchClosure, bool, error)
}

// BatchClosure is one genuinely changed digest-generation closure. It carries
// only bounded facts needed for a post-commit decision record.
type BatchClosure struct {
	ID                      int64
	Reason                  CloseReason
	SuppressedAt, DecidedAt time.Time
	SuppressReason          SuppressReason
	Scope                   BatchScope
}

func (c BatchClosure) decisionKey() string {
	return "change_batches/" + strconv.FormatInt(c.ID, 10)
}

// BatchPolicy answers quiet/pause policy as of an instant from persisted
// time-stamped history.
type BatchPolicy interface {
	AsOf(ctx context.Context, user identity.UserID, at time.Time) (PolicyVerdict, error)
}

// batchEventKey is the deterministic ledger identity of one edit observed in
// one journal revision: revision seq, kind, and both windows with certainty.
func batchEventKey(seq int64, edit WindowEdit) string {
	previous := ""
	if edit.Previous != nil {
		previous = batchWindowKey(*edit.Previous)
	}
	current := ""
	if edit.Current != nil {
		current = batchWindowKey(*edit.Current)
	}
	return fmt.Sprintf("%d|%s|%s|%s", seq, edit.Kind, previous, current)
}

func batchWindowKey(iv model.Interval) string {
	return fmt.Sprintf("%s|%s|%s",
		iv.Start.UTC().Format(time.RFC3339Nano),
		iv.End.UTC().Format(time.RFC3339Nano),
		iv.Certainty)
}

// windowUrgent reports whether the window is active at now or starts within
// the profile lead. An already-ended window is never urgent.
func windowUrgent(iv *model.Interval, now time.Time, lead time.Duration) bool {
	if iv == nil || !iv.End.After(now) {
		return false
	}
	if !iv.Start.After(now) {
		return true
	}
	return !iv.Start.After(now.Add(lead))
}

// editUrgent reports whether either affected window of the edit is urgent.
// Only that edit bypasses batching; unrelated edits keep their deadline.
func editUrgent(edit WindowEdit, now time.Time, lead time.Duration) bool {
	return windowUrgent(edit.Previous, now, lead) || windowUrgent(edit.Current, now, lead)
}

// editEligible applies the existing individual alert gates to one edit. A
// disabled change or cancellation type makes the edit ineligible, so it opens
// no generation and is not counted by a digest.
func editEligible(profile Profile, edit WindowEdit, now time.Time) bool {
	switch edit.Kind {
	case status.ChangeRemoved:
		if !profile.Settings.Cancellation || edit.Previous == nil {
			return false
		}
		return edit.Previous.Certainty == model.CertaintyDefinite && edit.Previous.End.After(now)
	case status.ChangeAdded:
		if !profile.Settings.Change || edit.Current == nil {
			return false
		}
		return edit.Current.Certainty == model.CertaintyDefinite
	case status.ChangeRescheduled:
		if !profile.Settings.Change || edit.Current == nil {
			return false
		}
		return edit.Current.Certainty == model.CertaintyDefinite ||
			(edit.Previous != nil && edit.Previous.Certainty == model.CertaintyDefinite)
	case status.ChangeCertainty:
		if !profile.Settings.Change || edit.Current == nil {
			return false
		}
		return true
	default:
		return false
	}
}

// editTargets lists the windows an edit is judged by for the busy/immediate
// distinction: the new window when present, otherwise the removed one.
func editTargets(edit WindowEdit) []model.Interval {
	if edit.Current != nil {
		return []model.Interval{*edit.Current}
	}
	if edit.Previous != nil {
		return []model.Interval{*edit.Previous}
	}
	return nil
}

func batchWindowsContain(windows []model.Interval, want model.Interval) bool {
	wantKey := batchWindowKey(want)
	for _, iv := range windows {
		if batchWindowKey(iv) == wantKey {
			return true
		}
	}
	return false
}

// netDigestWindows compares the current window set with the generation's
// baseline and reports how many net edits exist and how many of them still
// need a digest. Edits whose target windows were already routed immediate, or
// are urgent right now, are not digest work.
func netDigestWindows(baseline, current, immediate []model.Interval, now time.Time, lead time.Duration) (netEdits, digestEdits int) {
	edits := DiffWindows(baseline, current)
	for _, edit := range edits {
		targets := editTargets(edit)
		routed := len(targets) > 0
		for _, target := range targets {
			if !batchWindowsContain(immediate, target) {
				routed = false
				break
			}
		}
		if routed {
			continue
		}
		urgent := false
		for i := range targets {
			if windowUrgent(&targets[i], now, lead) {
				urgent = true
				break
			}
		}
		if urgent {
			continue
		}
		digestEdits++
	}
	return len(edits), digestEdits
}

// remainingWindows returns the still-unended windows in chronological order.
func remainingWindows(windows []model.Interval, now time.Time) []model.Interval {
	var out []model.Interval
	for _, iv := range windows {
		if iv.End.After(now) {
			out = append(out, iv)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].Start.Equal(out[j].Start) {
			return out[i].Start.Before(out[j].Start)
		}
		return out[i].End.Before(out[j].End)
	})
	return out
}

// immediateWindows collects the target windows of every event that was routed
// as an individual alert.
func immediateWindows(events []BatchEvent) []model.Interval {
	var out []model.Interval
	for _, event := range events {
		if event.Route != RouteImmediate {
			continue
		}
		out = append(out, editTargets(WindowEdit{Kind: event.Kind, Previous: event.Previous, Current: event.Current})...)
	}
	return out
}

// cloneWindows copies a window set so callers cannot mutate persisted input.
func cloneWindows(windows []model.Interval) []model.Interval {
	return append([]model.Interval(nil), windows...)
}
