package alert

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/schedule/model"
	sharedpresentation "energy-mk/internal/schedule/presentation"
	"energy-mk/internal/schedule/status"
)

// ErrBatchWatermarkChanged reports that another consumer committed a newer
// scope watermark after the routing pass read its checkpoint. The pass must be
// discarded: its diffs were computed against a stale window set, so nothing
// from it may be recorded.
var ErrBatchWatermarkChanged = errors.New("alert: batch watermark changed")

// BatchReservation is the durable checkpoint of one generation: the journal
// sequence and window set reserved for that generation's digest. It is the
// only valid baseline for a successor, because it is the last revision already
// covered by a digest (or held for it).
type BatchReservation struct {
	GenerationID int64
	Seq          int64
	Windows      []model.Interval
}

// BatchSnapshot is one consistent read of a scope used by the routing pass:
// the ordinary BatchState plus the raw persisted watermark used as a
// compare-and-swap token, and the held edits and last reservation that outlive
// the generation row itself.
type BatchSnapshot struct {
	State BatchState
	// RawSeq/RawWindows are the exact persisted watermark, before the
	// source-local rebase that BatchState.Seq applies. RawSeq is the CAS token.
	RawSeq     int64
	RawWindows []model.Interval
	// Held contains every unconsumed held edit of the scope, including edits
	// whose reserved predecessor has already been closed and whose generation
	// row is therefore no longer unresolved.
	Held []BatchEvent
	// LastReservation is the checkpoint of the most recent closed generation,
	// so a successor can open with the predecessor's reservation even when no
	// new journal revision arrived.
	LastReservation *BatchReservation
}

// BatchSnapshotSource reads one consistent routing snapshot over the durable
// journal, watermark, generation, and event ledger.
type BatchSnapshotSource interface {
	BatchSnapshot(ctx context.Context, scope BatchScope) (BatchSnapshot, error)
}

// BatchApplyStore commits one routing decision against a checkpoint. The
// implementation must compare the scope's currently stored raw watermark with
// expectedWatermark before recording any edit, opening a generation, or
// advancing the watermark, and return ErrBatchWatermarkChanged when they
// differ. The comparison and the write are one transaction.
type BatchApplyStore interface {
	ApplyRevisionIfCurrent(ctx context.Context, apply RevisionApply, expectedWatermark int64) error
}

// BatchEngine turns ordered journal revisions into individual urgent alerts
// and fixed-window digest generations. It is the batch-local half of the
// evaluator: the durable journal, policy history, and batch state are supplied
// through ports, and every durable mutation is delegated to BatchApplyStore so
// it commits in the same transaction as the checked watermark advance.
// BatchDecisionSource optionally supplies the live shared status decision for
// one batch scope; app sources implement it from durable snapshots and the
// supplied emergency state. Without it the engine derives qualification from
// the supplied emergency evidence and a conservative usable day view.
type BatchDecisionSource interface {
	BatchScopeDecision(ctx context.Context, scope BatchScope, emergency status.EmergencyState) (status.Decision, error)
}

type BatchEngine struct {
	clock     clock.Clock
	kyiv      *time.Location
	cfg       Config
	source    BatchSource
	snapshots BatchSnapshotSource
	store     BatchStore
	cas       BatchApplyStore
	policy    BatchPolicy
	emergency EmergencySource
	render    *Evaluator
}

// NewBatchEngine builds a digest engine. All collaborators are required, and
// the source/store must support the checkpointed routing contract; a weak
// implementation would let stale diffs commit after a concurrent consumer.
func NewBatchEngine(c clock.Clock, cfg Config, source BatchSource, store BatchStore, policy BatchPolicy) (*BatchEngine, error) {
	if c == nil {
		return nil, fmt.Errorf("alert: missing clock")
	}
	if source == nil {
		return nil, fmt.Errorf("alert: missing batch source")
	}
	if store == nil {
		return nil, fmt.Errorf("alert: missing batch store")
	}
	if policy == nil {
		return nil, fmt.Errorf("alert: missing batch policy")
	}
	snapshots, ok := source.(BatchSnapshotSource)
	if !ok {
		return nil, fmt.Errorf("alert: batch source does not expose a raw checkpoint")
	}
	cas, ok := store.(BatchApplyStore)
	if !ok {
		return nil, fmt.Errorf("alert: batch store does not reject stale revisions")
	}
	kyiv, err := time.LoadLocation(status.KyivZone)
	if err != nil {
		return nil, fmt.Errorf("alert: load %s: %w", status.KyivZone, err)
	}
	defaults := cfg.withDefaults()
	return &BatchEngine{
		clock:     c,
		kyiv:      kyiv,
		cfg:       defaults,
		source:    source,
		snapshots: snapshots,
		store:     store,
		cas:       cas,
		policy:    policy,
		// The text builders are methods of Evaluator but depend only on the
		// Kyiv location and configuration. Reusing them keeps every alert
		// shape and headline in one place.
		render: &Evaluator{kyiv: kyiv, cfg: defaults},
	}, nil
}

// Run consumes every profile's journal revisions and then processes every due
// generation. It is called before the ordinary per-profile evaluation, so a
// due digest is decided even when the profile would return early for quiet
// hours or a pause.
func (b *BatchEngine) Run(ctx context.Context, profiles []Profile, now time.Time) error {
	var errs []error
	byID := make(map[string]Profile, len(profiles))
	for _, profile := range profiles {
		byID[profile.ID] = profile
		if err := b.consumeProfile(ctx, profile, now); err != nil {
			errs = append(errs, &profileFailure{kind: "batch profile", profileID: profile.ID, err: err})
		}
	}

	generations, err := b.store.Due(ctx, now)
	if err != nil {
		return fmt.Errorf("alert: due digests: %w", err)
	}
	for _, generation := range generations {
		profile, ok := byID[generation.Scope.ProfileID]
		if !ok {
			// A subscription that is no longer active cannot receive a digest;
			// close rather than defer it for a later eligibility change.
			if _, _, err := b.store.CloseGeneration(ctx, generation.ID, CloseInvalidated, time.Time{}, ""); err != nil {
				errs = append(errs, fmt.Errorf("alert: close inactive digest %d: %w", generation.ID, err))
			}
			continue
		}
		if err := b.processDue(ctx, profile, generation, now); err != nil {
			errs = append(errs, fmt.Errorf("alert: digest %d: %w", generation.ID, err))
		}
	}
	return errors.Join(errs...)
}

// consumeProfile routes unseen revisions. Ineligible profiles create no new
// events; their unresolved generations are settled by the due scan and by the
// transaction-bound invalidator.
func (b *BatchEngine) consumeProfile(ctx context.Context, profile Profile, now time.Time) error {
	if profile.DeletionRequested || !profile.NotificationsEnabled {
		return nil
	}
	scopes, err := b.source.BatchScopes(ctx, profile)
	if err != nil {
		return failStage("load batch scopes", fmt.Errorf("batch scopes: %w", err))
	}
	for _, scope := range scopes {
		if err := b.consumeScope(ctx, profile, scope, now); err != nil {
			return labelStage("consume scope", fmt.Errorf("scope %s: %w", scope, err))
		}
	}
	return nil
}

func (b *BatchEngine) snapshot(ctx context.Context, scope BatchScope) (BatchSnapshot, error) {
	snapshot, err := b.snapshots.BatchSnapshot(ctx, scope)
	if err != nil {
		return BatchSnapshot{}, failStage("read batch state", fmt.Errorf("batch state: %w", err))
	}
	snapshot.State.Windows = cloneWindows(snapshot.State.Windows)
	snapshot.RawWindows = cloneWindows(snapshot.RawWindows)
	return snapshot, nil
}

func (b *BatchEngine) consumeScope(ctx context.Context, profile Profile, scope BatchScope, now time.Time) error {
	if blocked, err := b.emergencyBlocked(ctx, profile); err != nil {
		return err
	} else if blocked {
		// Active Mykolaiv evidence suppresses every normal schedule generation
		// for all queues. The regional warning is produced by the evaluator,
		// never by the batch engine.
		return nil
	}
	decision, err := b.scopeDecision(ctx, profile, scope)
	if err != nil {
		return err
	}
	snapshot, err := b.snapshot(ctx, scope)
	if err != nil {
		return err
	}
	state := snapshot.State
	generation := state.Generation
	watermarkSeq := state.Seq
	watermarkWindows := state.Windows
	// expected is the raw persisted watermark the next routing decision was
	// computed against. Each commit advances it to that revision's sequence.
	expected := snapshot.RawSeq
	for _, entry := range state.Entries {
		if entry.Seq <= state.Seq || !entry.Usable() {
			continue
		}
		observedAt := entry.ObservedAt
		if observedAt.IsZero() {
			observedAt = now
		}

		edits := DiffWindows(watermarkWindows, entry.Windows)
		routed, open, err := b.routeRevision(profile, scope, watermarkSeq, watermarkWindows, entry, edits, decision, now, generation)
		if err != nil {
			return failStage("route revision", fmt.Errorf("route revision %d: %w", entry.Seq, err))
		}
		apply := RevisionApply{
			Scope:      scope,
			Seq:        entry.Seq,
			State:      entry.State,
			Windows:    cloneWindows(entry.Windows),
			ObservedAt: observedAt,
			Edits:      routed,
			Open:       open,
		}
		if err := b.cas.ApplyRevisionIfCurrent(ctx, apply, expected); err != nil {
			if errors.Is(err, ErrBatchWatermarkChanged) {
				// A concurrent consumer (final pre-send or another pass) moved
				// the watermark after this snapshot was read. Its routing wins;
				// this pass records nothing and the next pass re-reads.
				return nil
			}
			return failStage("apply revision", fmt.Errorf("apply revision %d: %w", entry.Seq, err))
		}
		expected = entry.Seq
		if open != nil {
			generation = &BatchGeneration{State: GenerationOpen}
		}
		watermarkSeq = entry.Seq
		watermarkWindows = entry.Windows
	}

	return b.settle(ctx, profile, scope, decision, now)
}

// settle promotes newly urgent events and reconciles a successor for held
// edits. Both use a fresh snapshot: a concurrent consumer may have closed or
// reserved the generation while this pass was routing.
func (b *BatchEngine) settle(ctx context.Context, profile Profile, scope BatchScope, decision status.Decision, now time.Time) error {
	snapshot, err := b.snapshot(ctx, scope)
	if err != nil {
		return err
	}
	if err := b.promote(ctx, profile, scope, snapshot.State, decision, now); err != nil {
		return err
	}
	if decision.Mode == status.ModeQualified {
		// Qualification never opens or enters a digest generation.
		return nil
	}
	return b.reconcileSuccessor(ctx, profile, scope, snapshot, now)
}

// promote reruns urgency for existing unresolved events of the scope. Only a
// newly urgent event goes immediate; unrelated events and the fixed deadline
// are untouched, and a repeated pass records nothing new.
func (b *BatchEngine) promote(ctx context.Context, profile Profile, scope BatchScope, state BatchState, decision status.Decision, now time.Time) error {
	if state.Generation == nil {
		return nil
	}
	promotions, err := b.promotions(profile, scope, state.Events, decision, now)
	if err != nil {
		return failStage("plan promotion", err)
	}
	if len(promotions) == 0 {
		return nil
	}
	if err := b.store.Promote(ctx, scope, promotions); err != nil {
		return failStage("promote events", err)
	}
	return nil
}

// reconcileSuccessor opens the generation that carries the scope's held edits.
// It runs on every pass so a predecessor that terminalized in another
// transaction (the outbox terminal tx) is followed by a successor even when no
// new journal revision arrived. The store performs the terminal check and the
// insert in one transaction; while the predecessor is still unresolved it
// returns the existing row and this is a no-op.
func (b *BatchEngine) reconcileSuccessor(ctx context.Context, profile Profile, scope BatchScope, snapshot BatchSnapshot, now time.Time) error {
	if len(snapshot.Held) == 0 {
		return nil
	}
	state := snapshot.State
	if state.Generation != nil && state.Generation.State != GenerationReserved {
		// An open generation already owns queued work; nothing is stranded.
		return nil
	}

	var seed GenerationSeed
	switch {
	case state.Generation != nil:
		// A still-unresolved reserved predecessor: the store inherits its
		// reservation when it closes it, so only the watermark token is set.
		seed.BaselineSeq = snapshot.RawSeq
		seed.Baseline = cloneWindows(snapshot.RawWindows)
	case snapshot.LastReservation != nil && snapshot.LastReservation.Seq > 0:
		// The predecessor is already closed. Its reservation is the only
		// valid baseline; using the moving watermark would re-cover a revision
		// the predecessor's digest may already have carried.
		seed.BaselineSeq = snapshot.LastReservation.Seq
		seed.Baseline = cloneWindows(snapshot.LastReservation.Windows)
	default:
		return nil
	}
	first := earliestHeldAt(snapshot.Held)
	if first.IsZero() {
		first = now
	}
	seed.FirstEditAt = first
	seed.Deadline = first.Add(FixedBatchWindow)

	apply := RevisionApply{
		Scope:      scope,
		Seq:        snapshot.RawSeq,
		State:      state.State,
		Windows:    cloneWindows(snapshot.RawWindows),
		ObservedAt: now,
		Open:       &seed,
	}
	if err := b.cas.ApplyRevisionIfCurrent(ctx, apply, snapshot.RawSeq); err != nil {
		if errors.Is(err, ErrBatchWatermarkChanged) {
			return nil
		}
		return failStage("open successor", fmt.Errorf("open successor %s: %w", scope, err))
	}
	return nil
}

// earliestHeldAt returns the original observation time of the earliest held
// edit, which fixes the successor's deadline.
func earliestHeldAt(events []BatchEvent) time.Time {
	var earliest time.Time
	for _, event := range events {
		if event.ObservedAt.IsZero() {
			continue
		}
		if earliest.IsZero() || event.ObservedAt.Before(earliest) {
			earliest = event.ObservedAt
		}
	}
	return earliest
}

func (b *BatchEngine) promotions(profile Profile, scope BatchScope, events []BatchEvent, decision status.Decision, now time.Time) ([]RoutedEdit, error) {
	var promotions []RoutedEdit
	for _, event := range events {
		if event.Route == RouteImmediate {
			continue
		}
		edit := WindowEdit{Kind: event.Kind, Previous: event.Previous, Current: event.Current}
		if !editUrgent(edit, now, profile.Settings.Lead) || !editEligible(profile, edit, now) {
			continue
		}
		promotion := RoutedEdit{
			EventKey: event.Key,
			Kind:     event.Kind,
			Previous: event.Previous,
			Current:  event.Current,
			Route:    RouteImmediate,
		}
		if b.immediateAllowed(profile, now) && !quietCatchup(profile.Settings.Quiet, event.ObservedAt, now, b.kyiv) {
			intent, err := b.intentForEdit(profile, scope, event.Key, edit, event.Revision, event.PublishedAt, decision, now)
			if err != nil {
				return nil, err
			}
			promotion.Intent = intent
		}
		promotions = append(promotions, promotion)
	}
	return promotions, nil
}

// routeRevision classifies one revision's edits. Urgent edits stay immediate
// and do not open a generation; the first eligible non-urgent edit opens the
// fixed-window generation and the rest are queued (or held when a digest is
// already reserved).
func (b *BatchEngine) routeRevision(profile Profile, scope BatchScope, baselineSeq int64, baselineWindows []model.Interval, entry JournalEntry, edits []WindowEdit, decision status.Decision, now time.Time, generation *BatchGeneration) ([]RoutedEdit, *GenerationSeed, error) {
	var routed []RoutedEdit
	var open *GenerationSeed
	haveGeneration := generation != nil
	reserved := generation != nil && generation.State == GenerationReserved

	for _, edit := range edits {
		if !editEligible(profile, edit, now) {
			continue
		}
		key := batchEventKey(entry.Seq, edit)
		urgent := editUrgent(edit, now, profile.Settings.Lead)
		if decision.Mode == status.ModeQualified && !urgent {
			// Qualification creates no digest exception for non-urgent edits.
			continue
		}
		if urgent {
			routedEdit := RoutedEdit{
				EventKey: key,
				Kind:     edit.Kind,
				Previous: edit.Previous,
				Current:  edit.Current,
				Route:    RouteImmediate,
			}
			if b.immediateAllowed(profile, now) && !quietCatchup(profile.Settings.Quiet, entry.ObservedAt, now, b.kyiv) {
				intent, err := b.intentForEdit(profile, scope, key, edit, entry.Seq, entry.PublishedAt, decision, now)
				if err != nil {
					return nil, nil, err
				}
				routedEdit.Intent = intent
			}
			routed = append(routed, routedEdit)
			continue
		}

		if !haveGeneration {
			firstEdit := now
			if !entry.ObservedAt.IsZero() {
				firstEdit = entry.ObservedAt
			}
			open = &GenerationSeed{
				BaselineSeq: baselineSeq,
				Baseline:    cloneWindows(baselineWindows),
				FirstEditAt: firstEdit,
				Deadline:    firstEdit.Add(FixedBatchWindow),
			}
			haveGeneration = true
			reserved = false
		}
		route := RouteQueued
		if reserved {
			route = RouteHeld
		}
		routed = append(routed, RoutedEdit{
			EventKey: key,
			Kind:     edit.Kind,
			Previous: edit.Previous,
			Current:  edit.Current,
			Route:    route,
		})
	}
	return routed, open, nil
}

// immediateAllowed answers the existing individual-alert gates that are not
// settings toggles: deletion, notifications off, quiet hours at now, and
// indefinite silence. A suppressed urgent edit is still recorded as routed
// immediate so it never leaks into a digest.
func (b *BatchEngine) immediateAllowed(profile Profile, now time.Time) bool {
	if profile.DeletionRequested || !profile.NotificationsEnabled {
		return false
	}
	if profile.Settings.Quiet != nil {
		inside, _ := quietMilestones(*profile.Settings.Quiet, now, b.kyiv, b.cfg.PostWindowGrace)
		if inside {
			return false
		}
	}
	return !profile.Pause.Active
}

// intentForEdit builds the existing individual alert for one urgent edit. The
// payload and text keep the approved types and shapes: moved → change with an
// old → new detail, removal → cancellation, addition → change with «додано»,
// certainty → 🔔 or 🟣.
func (b *BatchEngine) intentForEdit(profile Profile, scope BatchScope, eventKey string, edit WindowEdit, revision int64, publishedAt time.Time, decision status.Decision, now time.Time) (*Intent, error) {
	payload := Payload{
		DateLabel:  scope.DateLabel,
		Source:     scope.Source,
		Change:     string(edit.Kind),
		RevisionID: strconv.FormatInt(revision, 10),
	}
	var kind Kind
	var key string
	var expiresAt time.Time

	switch edit.Kind {
	case status.ChangeRemoved:
		if edit.Previous == nil {
			return nil, nil
		}
		item := b.render.itemOf(*edit.Previous)
		payload.Primary = &item
		kind = KindCancellation
		key = cancellationKey(profile, eventKey)
		expiresAt = edit.Previous.End
	case status.ChangeAdded, status.ChangeRescheduled, status.ChangeCertainty:
		if edit.Current == nil {
			return nil, nil
		}
		item := b.render.itemOf(*edit.Current)
		payload.Primary = &item
		if edit.Previous != nil {
			previous := b.render.itemOf(*edit.Previous)
			payload.Previous = &previous
		}
		payload.CertaintyFrom = certaintyOf(edit.Previous)
		payload.CertaintyTo = edit.Current.Certainty
		kind = KindChange
		key = changeKey(profile, eventKey)
		expiresAt = edit.Current.End
		if edit.Previous != nil && edit.Previous.End.After(expiresAt) {
			expiresAt = edit.Previous.End
		}
	default:
		return nil, nil
	}

	snapshot := model.Snapshot{Provenance: model.Provenance{
		PublishedAt:    publishedAt,
		HasPublishedAt: !publishedAt.IsZero(),
	}}
	switch kind {
	case KindCancellation:
		payload.Text = b.render.renderCancellation(profile, *payload.Primary, snapshot)
	default:
		payload.Text = b.render.renderChange(profile, payload, snapshot)
	}

	intent, err := newIntent(profile, kind, key, payload, now, expiresAt, now)
	if err != nil {
		return nil, fmt.Errorf("build %s alert for %s: %w", kind, eventKey, err)
	}
	if decision.Mode == status.ModeQualified {
		if !QualifiedIntentAllowed(intent, payload, now) {
			return nil, nil
		}
		text, err := qualifyAlertText(payload.Text)
		if err != nil {
			return nil, nil
		}
		payload.Text = text
		intent, err = newIntent(profile, kind, key, payload, now, expiresAt, now)
		if err != nil {
			return nil, fmt.Errorf("build %s alert for %s: %w", kind, eventKey, err)
		}
		intent.Presentation = PresentationEvidence{
			PolicyMode:         decision.Mode,
			PolicyReason:       decision.Reason,
			QualificationFrame: sharedpresentation.QualificationFrameID,
		}
	}
	return &intent, nil
}

func (b *BatchEngine) scopeDecision(ctx context.Context, profile Profile, scope BatchScope) (status.Decision, error) {
	emergency, err := b.emergencyDecision(ctx, profile)
	if err != nil {
		return status.Decision{}, err
	}
	if source, ok := b.source.(BatchDecisionSource); ok {
		return source.BatchScopeDecision(ctx, scope, emergency)
	}
	day := status.DayView{
		Queue: scope.Queue, Label: scope.DateLabel, State: model.StateScheduled,
		Source: scope.Source, Snapshot: model.SnapshotRef{ID: "journal", DateLabel: scope.DateLabel},
		Segments: []status.DaySegment{{Kind: status.DaySegmentPowerGap, StartLocal: "00:00", EndLocal: "00:01"}},
	}
	return status.DayDecision(day, emergency), nil
}

// processDue settles one generation whose fixed deadline has arrived.
func (b *BatchEngine) processDue(ctx context.Context, profile Profile, generation BatchGeneration, now time.Time) error {
	if now.Before(generation.Deadline) {
		return nil
	}
	if blocked, err := b.emergencyBlocked(ctx, profile); err != nil {
		return err
	} else if blocked {
		// The deadline arrived under active or unresolved emergency evidence:
		// close the digest without reserving an intent, so no fallback or
		// current-state digest can be delivered for a Mykolaiv queue.
		_, _, err := b.store.CloseGeneration(ctx, generation.ID, CloseSuppressed, generation.Deadline, SuppressEmergency)
		return err
	}

	verdict, err := b.policy.AsOf(ctx, profile.UserID, generation.Deadline)
	if err != nil {
		return fmt.Errorf("policy as of deadline: %w", err)
	}
	if reason, suppressed := verdict.Suppression(); suppressed {
		_, _, err := b.store.CloseGeneration(ctx, generation.ID, CloseSuppressed, generation.Deadline, reason)
		return err
	}
	if profile.DeletionRequested {
		_, _, err := b.store.CloseGeneration(ctx, generation.ID, CloseInvalidated, time.Time{}, "")
		return err
	}
	if !profile.NotificationsEnabled {
		_, _, err := b.store.CloseGeneration(ctx, generation.ID, CloseSettingsOff, time.Time{}, "")
		return err
	}

	decision, err := b.scopeDecision(ctx, profile, generation.Scope)
	if err != nil {
		return err
	}
	// Promotion first: an event that became urgent since the last pass is
	// still an individual alert and must not leak into the digest.
	snapshot, err := b.snapshot(ctx, generation.Scope)
	if err != nil {
		return err
	}
	if err := b.promote(ctx, profile, generation.Scope, snapshot.State, decision, now); err != nil {
		return err
	}
	if decision.Mode == status.ModeQualified {
		// Qualification never authorizes a digest or a digest exception.
		_, _, err := b.store.CloseGeneration(ctx, generation.ID, CloseSuppressed, generation.Deadline, SuppressQualified)
		return err
	}
	snapshot, err = b.snapshot(ctx, generation.Scope)
	if err != nil {
		return err
	}
	state := snapshot.State

	immediate := immediateWindows(state.Events)
	netEdits, digestEdits := netDigestWindows(generation.Baseline, state.Windows, immediate, now, profile.Settings.Lead)
	if netEdits == 0 {
		_, _, err := b.store.CloseGeneration(ctx, generation.ID, CloseNoop, time.Time{}, "")
		return err
	}
	if digestEdits == 0 {
		_, _, err := b.store.CloseGeneration(ctx, generation.ID, CloseUrgentOnly, time.Time{}, "")
		return err
	}

	intent, err := b.digestIntent(profile, generation, state, now)
	if err != nil {
		return err
	}
	return b.store.Reserve(ctx, generation.ID, intent)
}

// digestIntent builds the generation's single digest intent. Text is rendered
// at final pre-send from the freshest authoritative usable snapshot, so the
// evaluator only fixes identity, deadline, and expiry.
func (b *BatchEngine) digestIntent(profile Profile, generation BatchGeneration, state BatchState, now time.Time) (Intent, error) {
	remaining := remainingWindows(state.Windows, now)
	var expiresAt time.Time
	items := make([]Item, 0, len(remaining))
	for _, window := range remaining {
		if window.End.After(expiresAt) {
			expiresAt = window.End
		}
		items = append(items, b.render.itemOf(window))
	}
	if expiresAt.IsZero() {
		// A batch whose windows were all removed still sends one digest; give
		// it the same bounded lifetime as the batch window.
		expiresAt = generation.Deadline.Add(FixedBatchWindow)
	}
	payload := Payload{
		DateLabel: generation.Scope.DateLabel,
		Source:    generation.Scope.Source,
		State:     state.State,
		Intervals: items,
	}
	return newIntent(profile, KindDigest, fmt.Sprintf("batch:%d", generation.ID), payload, generation.Deadline, expiresAt, now)
}

// sortBatchScopes orders scopes deterministically for stable evaluation.
func sortBatchScopes(scopes []BatchScope) {
	sort.Slice(scopes, func(i, j int) bool { return scopes[i].String() < scopes[j].String() })
}
