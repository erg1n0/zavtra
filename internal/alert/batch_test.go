package alert

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/identity"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/schedule/status"
)

var btKyiv = func() *time.Location {
	loc, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		panic(err)
	}
	return loc
}()

func btAt(t *testing.T, date, hhmm string) time.Time {
	t.Helper()
	parsed, err := time.ParseInLocation("2006-01-02 15:04", date+" "+hhmm, btKyiv)
	if err != nil {
		t.Fatalf("parse test time: %v", err)
	}
	return parsed
}

func btWindow(t *testing.T, label, startHHMM, endHHMM string, certainty model.Certainty) model.Interval {
	t.Helper()
	start, err := time.ParseInLocation("2006-01-02 15:04", label+" "+startHHMM, btKyiv)
	if err != nil {
		t.Fatalf("parse start: %v", err)
	}
	end, err := time.ParseInLocation("2006-01-02 15:04", label+" "+endHHMM, btKyiv)
	if err != nil {
		t.Fatalf("parse end: %v", err)
	}
	return model.Interval{ID: "iv-" + startHHMM + "-" + endHHMM, Queue: "1.1", DateLabel: label, Start: start, End: end, Certainty: certainty}
}

func btProfile() Profile {
	return Profile{
		ID:                   "profile-1",
		UserID:               identity.UserID(1001),
		ChatID:               identity.ChatID(1001),
		Region:               "mykolaiv",
		Operator:             "mykolaiv",
		Queue:                "1.1",
		NotificationsEnabled: true,
		Settings: Settings{
			Lead:         15 * time.Minute,
			PreWarning:   true,
			Start:        true,
			Change:       true,
			Cancellation: true,
		},
	}
}

func btScope() BatchScope {
	return BatchScope{
		ProfileID: "profile-1",
		Source:    "ranok",
		Region:    "mykolaiv",
		Operator:  "mykolaiv",
		Queue:     "1.1",
		DateLabel: "2026-11-17",
	}
}

// --- fake world ------------------------------------------------------------

type btClose struct {
	id     int64
	reason CloseReason
	at     time.Time
	supp   SuppressReason
}

type btWorld struct {
	scopes   []BatchScope
	states   map[string]*BatchState
	intents  []Intent
	opens    []GenerationSeed
	applied  []RevisionApply
	promoted []RoutedEdit
	closed   []btClose
	reserved []int64
	nextID   int64

	rawSeq          int64
	rawWindows      []model.Interval
	held            []BatchEvent
	lastReservation *BatchReservation
	onApply         func()

	closedIDs map[int64]bool
	policyFn  func(at time.Time) PolicyVerdict
	asks      []time.Time
}

func newBTWorld() *btWorld {
	return &btWorld{states: map[string]*BatchState{}, closedIDs: map[int64]bool{}, nextID: 100}
}

func (w *btWorld) addScope(scope BatchScope, seq int64, windows []model.Interval, entries ...JournalEntry) *BatchState {
	w.scopes = append(w.scopes, scope)
	st := &BatchState{Scope: scope, Seq: seq, State: model.StateScheduled, Windows: windows, Entries: entries}
	w.states[scope.String()] = st
	return st
}

func (w *btWorld) BatchScopes(context.Context, Profile) ([]BatchScope, error) {
	return w.scopes, nil
}

func (w *btWorld) BatchState(_ context.Context, scope BatchScope) (BatchState, error) {
	st, ok := w.states[scope.String()]
	if !ok {
		return BatchState{Scope: scope}, nil
	}
	copied := *st
	copied.Windows = cloneWindows(st.Windows)
	copied.Entries = append([]JournalEntry(nil), st.Entries...)
	copied.Events = append([]BatchEvent(nil), st.Events...)
	if st.Generation != nil {
		gen := *st.Generation
		copied.Generation = &gen
	}
	return copied, nil
}

// BatchSnapshot exposes the raw watermark token plus the held edits and last
// reservation that survive a closed generation row.
func (w *btWorld) BatchSnapshot(ctx context.Context, scope BatchScope) (BatchSnapshot, error) {
	state, err := w.BatchState(ctx, scope)
	if err != nil {
		return BatchSnapshot{}, err
	}
	snapshot := BatchSnapshot{State: state, RawSeq: w.rawSeq}
	if snapshot.RawSeq == 0 {
		snapshot.RawSeq = state.Seq
	}
	snapshot.RawWindows = cloneWindows(w.rawWindows)
	if snapshot.RawWindows == nil {
		snapshot.RawWindows = cloneWindows(state.Windows)
	}
	snapshot.Held = append([]BatchEvent(nil), w.held...)
	for _, event := range state.Events {
		if event.Route == RouteHeld {
			snapshot.Held = append(snapshot.Held, event)
		}
	}
	if w.lastReservation != nil {
		reservation := *w.lastReservation
		reservation.Windows = cloneWindows(reservation.Windows)
		snapshot.LastReservation = &reservation
	}
	return snapshot, nil
}

// ApplyRevisionIfCurrent rejects a stale snapshot exactly like the durable
// store: the expected raw watermark must still be current.
func (w *btWorld) ApplyRevisionIfCurrent(ctx context.Context, apply RevisionApply, expected int64) error {
	if w.onApply != nil {
		w.onApply()
	}
	if w.currentRaw(apply.Scope) != expected {
		return ErrBatchWatermarkChanged
	}
	if err := w.ApplyRevision(ctx, apply); err != nil {
		return err
	}
	w.rawSeq = apply.Seq
	return nil
}

func (w *btWorld) currentRaw(scope BatchScope) int64 {
	if w.rawSeq != 0 {
		return w.rawSeq
	}
	if state, ok := w.states[scope.String()]; ok {
		return state.Seq
	}
	return 0
}

func (w *btWorld) ApplyRevision(_ context.Context, apply RevisionApply) error {
	w.applied = append(w.applied, apply)
	st := w.states[apply.Scope.String()]
	for _, edit := range apply.Edits {
		st.Events = append(st.Events, BatchEvent{
			Key:        edit.EventKey,
			Kind:       edit.Kind,
			Previous:   edit.Previous,
			Current:    edit.Current,
			Route:      edit.Route,
			ObservedAt: apply.ObservedAt,
			Revision:   apply.Seq,
		})
		if edit.Intent != nil {
			w.intents = append(w.intents, *edit.Intent)
		}
	}
	if apply.Open != nil && st.Generation == nil {
		w.nextID++
		st.Generation = &BatchGeneration{
			ID:          w.nextID,
			Scope:       apply.Scope,
			State:       GenerationOpen,
			BaselineSeq: apply.Open.BaselineSeq,
			Baseline:    cloneWindows(apply.Open.Baseline),
			FirstEditAt: apply.Open.FirstEditAt,
			Deadline:    apply.Open.Deadline,
		}
		w.opens = append(w.opens, *apply.Open)
	}
	st.Seq = apply.Seq
	st.State = apply.State
	st.Windows = cloneWindows(apply.Windows)
	return nil
}

func (w *btWorld) Promote(_ context.Context, scope BatchScope, promotions []RoutedEdit) error {
	st := w.states[scope.String()]
	for _, promotion := range promotions {
		for i := range st.Events {
			if st.Events[i].Key != promotion.EventKey || st.Events[i].Route == RouteImmediate {
				continue
			}
			st.Events[i].Route = RouteImmediate
			w.promoted = append(w.promoted, promotion)
			if promotion.Intent != nil {
				w.intents = append(w.intents, *promotion.Intent)
			}
		}
	}
	return nil
}

func (w *btWorld) Due(_ context.Context, now time.Time) ([]BatchGeneration, error) {
	var due []BatchGeneration
	for _, st := range w.states {
		if st.Generation == nil || st.Generation.State != GenerationOpen || now.Before(st.Generation.Deadline) {
			continue
		}
		due = append(due, *st.Generation)
	}
	return due, nil
}

func (w *btWorld) Reserve(_ context.Context, generationID int64, intent Intent) error {
	if w.closedIDs[generationID] {
		return nil
	}
	for _, st := range w.states {
		if st.Generation == nil || st.Generation.ID != generationID {
			continue
		}
		if st.Generation.State == GenerationReserved {
			return nil
		}
		st.Generation.State = GenerationReserved
		st.Generation.State = GenerationReserved
		w.reserved = append(w.reserved, generationID)
		w.intents = append(w.intents, intent)
		return nil
	}
	return nil
}

func (w *btWorld) CloseGeneration(_ context.Context, generationID int64, reason CloseReason, suppressedAt time.Time, suppressReason SuppressReason) error {
	if w.closedIDs[generationID] {
		return nil
	}
	for _, st := range w.states {
		if st.Generation == nil || st.Generation.ID != generationID {
			continue
		}
		st.Generation = nil
		st.Events = nil
		w.closedIDs[generationID] = true
		w.closed = append(w.closed, btClose{id: generationID, reason: reason, at: suppressedAt, supp: suppressReason})
		return nil
	}
	return nil
}

func (w *btWorld) AsOf(_ context.Context, _ identity.UserID, at time.Time) (PolicyVerdict, error) {
	w.asks = append(w.asks, at)
	if w.policyFn != nil {
		return w.policyFn(at), nil
	}
	return PolicyVerdict{QuietCovered: true, PauseCovered: true}, nil
}

func btEngine(t *testing.T, w *btWorld) *BatchEngine {
	t.Helper()
	engine, err := NewBatchEngine(nilClock{}, Config{}, w, w, w)
	if err != nil {
		t.Fatalf("new batch engine: %v", err)
	}
	return engine
}

// nilClock is only used for construction; Run receives the instant explicitly.
type nilClock struct{}

func (nilClock) Now() time.Time { return time.Time{} }

func btRun(t *testing.T, w *btWorld, now time.Time) {
	t.Helper()
	if err := btEngine(t, w).Run(context.Background(), []Profile{btProfile()}, now); err != nil {
		t.Fatalf("batch run: %v", err)
	}
}

func btEntry(seq int64, observed time.Time, windows ...model.Interval) JournalEntry {
	return JournalEntry{Seq: seq, State: model.StateScheduled, Windows: windows, ObservedAt: observed}
}

// --- 2.2 urgency and immediate routing -------------------------------------

func TestBatchSuppressesUrgentRevisionObservedDuringQuiet(t *testing.T) {
	now := btAt(t, "2026-11-17", "08:05")
	profile := btProfile()
	profile.Settings.Quiet = &QuietWindow{StartMinute: 22 * 60, EndMinute: 8 * 60}
	old := btWindow(t, "2026-11-17", "08:00", "09:00", model.CertaintyDefinite)
	w := newBTWorld()
	w.addScope(btScope(), 1, []model.Interval{old}, btEntry(2, btAt(t, "2026-11-17", "07:45")))
	if err := btEngine(t, w).Run(context.Background(), []Profile{profile}, now); err != nil {
		t.Fatal(err)
	}
	if len(w.intents) != 0 || len(w.applied) != 1 || len(w.applied[0].Edits) != 1 || w.applied[0].Edits[0].Route != RouteImmediate {
		t.Fatalf("intents=%v applied=%+v, want routed suppression", w.intents, w.applied)
	}
}

func TestBatchUrgentMovedWindowSendsChange(t *testing.T) {
	now := btAt(t, "2026-11-17", "13:50")
	old := btWindow(t, "2026-11-17", "14:00", "15:00", model.CertaintyDefinite)
	moved := btWindow(t, "2026-11-17", "14:30", "15:00", model.CertaintyDefinite)
	w := newBTWorld()
	w.addScope(btScope(), 1, []model.Interval{old}, btEntry(2, now, moved))

	btRun(t, w, now)

	if len(w.intents) != 1 || w.intents[0].Kind != KindChange {
		t.Fatalf("intents = %+v, want one change alert", w.intents)
	}
	payload, err := w.intents[0].Decode()
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if payload.Previous == nil || payload.Primary == nil {
		t.Fatal("change payload must carry previous and current windows")
	}
	if !strings.Contains(payload.Text, "14:00–15:00 → 14:30–15:00") {
		t.Errorf("change detail = %q, want old → new", payload.Text)
	}
	if len(w.opens) != 0 {
		t.Error("urgent edit must not open a generation")
	}
}

func TestBatchUrgentRemovalSendsCancellation(t *testing.T) {
	now := btAt(t, "2026-11-17", "13:50")
	active := btWindow(t, "2026-11-17", "13:40", "14:30", model.CertaintyDefinite)
	w := newBTWorld()
	w.addScope(btScope(), 1, []model.Interval{active}, btEntry(2, now))

	btRun(t, w, now)

	if len(w.intents) != 1 || w.intents[0].Kind != KindCancellation {
		t.Fatalf("intents = %+v, want one cancellation alert", w.intents)
	}
	if !strings.Contains(w.intents[0].DedupKey, "cancel") {
		t.Errorf("dedup key = %q, want cancellation key", w.intents[0].DedupKey)
	}
}

func TestBatchUrgentAdditionSendsChangeAdded(t *testing.T) {
	now := btAt(t, "2026-11-17", "13:50")
	added := btWindow(t, "2026-11-17", "14:00", "15:00", model.CertaintyDefinite)
	w := newBTWorld()
	w.addScope(btScope(), 1, nil, btEntry(2, now, added))

	btRun(t, w, now)

	if len(w.intents) != 1 || w.intents[0].Kind != KindChange {
		t.Fatalf("intents = %+v, want one change alert", w.intents)
	}
	payload, err := w.intents[0].Decode()
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if !strings.Contains(payload.Text, "додано") {
		t.Errorf("added text = %q, want «додано»", payload.Text)
	}
}

func TestBatchUrgentCertaintyTransitions(t *testing.T) {
	cases := []struct {
		name     string
		from     model.Certainty
		to       model.Certainty
		headline string
		detail   string
	}{
		{name: "possible becomes definite", from: model.CertaintyPossible, to: model.CertaintyDefinite, headline: "🔔 Наближається відключення", detail: "можливе → підтверджено"},
		{name: "definite becomes possible", from: model.CertaintyDefinite, to: model.CertaintyPossible, headline: "🟡 Можливе відключення за графіком", detail: "більше не підтверджено"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			now := btAt(t, "2026-11-17", "13:50")
			label := "2026-11-17"
			old := btWindow(t, label, "14:00", "15:00", tc.from)
			next := btWindow(t, label, "14:00", "15:00", tc.to)
			w := newBTWorld()
			w.addScope(btScope(), 1, []model.Interval{old}, btEntry(2, now, next))

			btRun(t, w, now)

			if len(w.intents) != 1 || w.intents[0].Kind != KindChange {
				t.Fatalf("intents = %+v, want one certainty change", w.intents)
			}
			payload, err := w.intents[0].Decode()
			if err != nil {
				t.Fatalf("decode: %v", err)
			}
			if !strings.Contains(payload.Text, tc.headline) || !strings.Contains(payload.Text, tc.detail) {
				t.Errorf("text = %q, want headline %q and detail %q", payload.Text, tc.headline, tc.detail)
			}
			if len(w.applied) != 1 || len(w.applied[0].Edits) != 1 {
				t.Fatalf("edits = %+v, want exactly one certainty edit", w.applied)
			}
			if w.applied[0].Edits[0].Kind != status.ChangeCertainty {
				t.Errorf("kind = %s, want certainty", w.applied[0].Edits[0].Kind)
			}
		})
	}
}

func TestBatchDisabledTypeIsIneligible(t *testing.T) {
	now := btAt(t, "2026-11-17", "13:00")
	profile := btProfile()
	profile.Settings.Change = false
	distant := btWindow(t, "2026-11-17", "16:00", "17:00", model.CertaintyDefinite)
	w := newBTWorld()
	w.addScope(btScope(), 1, nil, btEntry(2, now, distant))

	if err := btEngine(t, w).Run(context.Background(), []Profile{profile}, now); err != nil {
		t.Fatalf("batch run: %v", err)
	}

	if len(w.applied) != 1 || len(w.applied[0].Edits) != 0 {
		t.Fatalf("applied = %+v, want a watermark-only revision", w.applied)
	}
	if len(w.opens) != 0 {
		t.Error("disabled change type must not open a generation")
	}
}

func TestBatchNonUrgentOpensFixedWindowGeneration(t *testing.T) {
	observed := btAt(t, "2026-11-17", "13:00")
	now := btAt(t, "2026-11-17", "13:01")
	base := btWindow(t, "2026-11-17", "16:00", "17:00", model.CertaintyDefinite)
	moved := btWindow(t, "2026-11-17", "16:30", "17:00", model.CertaintyDefinite)
	w := newBTWorld()
	w.addScope(btScope(), 1, []model.Interval{base}, btEntry(2, observed, moved))

	btRun(t, w, now)

	if len(w.intents) != 0 {
		t.Fatalf("intents = %+v, want no immediate alert", w.intents)
	}
	if len(w.opens) != 1 {
		t.Fatalf("opens = %d, want 1", len(w.opens))
	}
	open := w.opens[0]
	if !open.FirstEditAt.Equal(observed) {
		t.Errorf("first_edit_at = %s, want original observation %s", open.FirstEditAt, observed)
	}
	if want := observed.Add(FixedBatchWindow); !open.Deadline.Equal(want) {
		t.Errorf("deadline = %s, want %s", open.Deadline, want)
	}
	if open.BaselineSeq != 1 {
		t.Errorf("baseline_seq = %d, want 1", open.BaselineSeq)
	}
	if len(w.applied[0].Edits) != 1 || w.applied[0].Edits[0].Route != RouteQueued {
		t.Fatalf("edits = %+v, want one queued edit", w.applied[0].Edits)
	}
}

// --- 2.3 promotion ---------------------------------------------------------

func TestBatchPromotionKeepsDeadlineAndSkipsRepeats(t *testing.T) {
	first := btAt(t, "2026-11-17", "13:26")
	deadline := first.Add(FixedBatchWindow)
	soon := btWindow(t, "2026-11-17", "14:00", "15:00", model.CertaintyDefinite)
	w := newBTWorld()
	st := w.addScope(btScope(), 1, []model.Interval{soon})
	st.Generation = &BatchGeneration{ID: 7, Scope: btScope(), State: GenerationOpen, BaselineSeq: 1, Baseline: nil, FirstEditAt: first, Deadline: deadline}
	st.Events = []BatchEvent{{Key: "queued-1", Kind: status.ChangeAdded, Current: &soon, Route: RouteQueued, ObservedAt: first, Revision: 2}}
	w.closedIDs = map[int64]bool{}

	now := btAt(t, "2026-11-17", "13:45")
	btRun(t, w, now)

	if len(w.promoted) != 1 || w.promoted[0].Route != RouteImmediate {
		t.Fatalf("promoted = %+v, want one immediate promotion", w.promoted)
	}
	if len(w.intents) != 1 || w.intents[0].Kind != KindChange {
		t.Fatalf("intents = %+v, want one change alert", w.intents)
	}
	state, _ := w.BatchState(context.Background(), btScope())
	if state.Generation == nil || !state.Generation.Deadline.Equal(deadline) {
		t.Fatalf("deadline moved: %+v", state.Generation)
	}

	btRun(t, w, now)
	if len(w.promoted) != 1 || len(w.intents) != 1 {
		t.Fatalf("repeat pass duplicated promotion: promoted=%d intents=%d", len(w.promoted), len(w.intents))
	}
}

func TestBatchUrgentEditDuringBatchKeepsOriginalDeadline(t *testing.T) {
	first := btAt(t, "2026-11-17", "13:30")
	distant := btWindow(t, "2026-11-17", "16:00", "17:00", model.CertaintyDefinite)

	urgent := btWindow(t, "2026-11-17", "14:00", "15:00", model.CertaintyDefinite)
	w := newBTWorld()
	w.addScope(btScope(), 1, nil,
		btEntry(2, first, distant),
		btEntry(3, first.Add(3*time.Minute), distant, urgent),
	)

	now := btAt(t, "2026-11-17", "13:45")
	btRun(t, w, now)

	if len(w.opens) != 1 {
		t.Fatalf("opens = %d, want 1", len(w.opens))
	}
	if want := first.Add(FixedBatchWindow); !w.opens[0].Deadline.Equal(want) {
		t.Errorf("deadline = %s, want unchanged %s", w.opens[0].Deadline, want)
	}
	if len(w.intents) != 1 || w.intents[0].Kind != KindChange {
		t.Fatalf("intents = %+v, want only the urgent edit", w.intents)
	}
	queued := 0
	for _, apply := range w.applied {
		for _, edit := range apply.Edits {
			if edit.Route == RouteQueued {
				queued++
			}
		}
	}
	if queued != 1 {
		t.Errorf("queued edits = %d, want the distant edit batched", queued)
	}
}

// --- 2.4 generation open idempotency --------------------------------------

func TestBatchGenerationOpensOnlyOnce(t *testing.T) {
	first := btAt(t, "2026-11-17", "13:00")
	a := btWindow(t, "2026-11-17", "16:00", "17:00", model.CertaintyDefinite)
	b := btWindow(t, "2026-11-17", "16:30", "17:00", model.CertaintyDefinite)
	c := btWindow(t, "2026-11-17", "18:00", "19:00", model.CertaintyDefinite)
	w := newBTWorld()
	w.addScope(btScope(), 1, nil,
		btEntry(2, first, a),
		btEntry(3, first.Add(3*time.Minute), b, c),
	)

	btRun(t, w, btAt(t, "2026-11-17", "13:05"))

	if len(w.opens) != 1 {
		t.Fatalf("opens = %d, want exactly one generation", len(w.opens))
	}
	if !w.opens[0].Deadline.Equal(first.Add(FixedBatchWindow)) {
		t.Errorf("deadline = %s, want first edit + 20m", w.opens[0].Deadline)
	}
}

func TestBatchRestartKeepsOriginalDeadline(t *testing.T) {
	first := btAt(t, "2026-11-17", "13:00")
	a := btWindow(t, "2026-11-17", "16:00", "17:00", model.CertaintyDefinite)
	b := btWindow(t, "2026-11-17", "16:30", "17:00", model.CertaintyDefinite)
	w := newBTWorld()
	w.addScope(btScope(), 1, nil, btEntry(2, first, a))

	btRun(t, w, btAt(t, "2026-11-17", "13:05"))
	// The process restarts: a new engine reads the same durable world.
	state, _ := w.BatchState(context.Background(), btScope())
	state.Entries = append(state.Entries, btEntry(3, first.Add(10*time.Minute), b))
	w.states[btScope().String()] = &state

	btRun(t, w, btAt(t, "2026-11-17", "13:12"))

	if len(w.opens) != 1 {
		t.Fatalf("opens = %d after restart, want 1", len(w.opens))
	}
	if !w.opens[0].Deadline.Equal(first.Add(FixedBatchWindow)) {
		t.Errorf("deadline = %s, want original %s", w.opens[0].Deadline, first.Add(FixedBatchWindow))
	}
}

func TestBatchNewGenerationOpensAfterClose(t *testing.T) {
	first := btAt(t, "2026-11-17", "13:00")
	a := btWindow(t, "2026-11-17", "16:00", "17:00", model.CertaintyDefinite)
	b := btWindow(t, "2026-11-17", "16:30", "17:00", model.CertaintyDefinite)
	w := newBTWorld()
	w.addScope(btScope(), 1, []model.Interval{a}, btEntry(2, first, a))
	// Baseline equals the current windows, so the due batch is a no-op.
	st := w.states[btScope().String()]
	st.Generation = &BatchGeneration{ID: 9, Scope: btScope(), State: GenerationOpen, BaselineSeq: 1, Baseline: []model.Interval{a}, FirstEditAt: first, Deadline: first.Add(FixedBatchWindow)}

	deadline := first.Add(FixedBatchWindow)
	btRun(t, w, deadline.Add(time.Minute))
	if len(w.closed) != 1 || w.closed[0].reason != CloseNoop {
		t.Fatalf("closed = %+v, want one noop", w.closed)
	}

	// A later edit at the same baseline seq opens a fresh generation.
	later := first.Add(30 * time.Minute)
	st = w.states[btScope().String()]
	st.Entries = append(st.Entries, btEntry(3, later, b))
	btRun(t, w, later.Add(time.Minute))

	// The earlier generation was seeded directly, so exactly one generation
	// was opened by the engine here; it must not be blocked by a unique
	// baseline_seq from the closed row.
	if len(w.opens) != 1 {
		t.Fatalf("opens = %d, want a new generation after close", len(w.opens))
	}
	if st.Generation == nil || st.Generation.ID == 9 {
		t.Fatalf("generation = %+v, want a fresh unresolved row", st.Generation)
	}
}

// --- 3.1 due scan and as-of-deadline policy -------------------------------

func btDueWorld(t *testing.T, policy func(time.Time) PolicyVerdict) (*btWorld, BatchGeneration) {
	t.Helper()
	first := btAt(t, "2026-11-17", "13:00")
	a := btWindow(t, "2026-11-17", "16:00", "17:00", model.CertaintyDefinite)
	b := btWindow(t, "2026-11-17", "18:00", "19:00", model.CertaintyDefinite)
	w := newBTWorld()
	w.policyFn = policy
	w.addScope(btScope(), 1, []model.Interval{a})
	gen := BatchGeneration{ID: 41, Scope: btScope(), State: GenerationOpen, BaselineSeq: 1, Baseline: []model.Interval{a}, FirstEditAt: first, Deadline: first.Add(FixedBatchWindow)}
	st := w.states[btScope().String()]
	st.Generation = &gen
	st.Entries = []JournalEntry{btEntry(2, first.Add(time.Minute), b)}
	return w, gen
}

func TestBatchDueQuietSuppressesAtDeadline(t *testing.T) {
	w, gen := btDueWorld(t, func(at time.Time) PolicyVerdict {
		return PolicyVerdict{QuietCovered: true, QuietActive: true, PauseCovered: true}
	})
	btRun(t, w, gen.Deadline.Add(5*time.Minute))

	if len(w.closed) != 1 || w.closed[0].reason != CloseSuppressed || w.closed[0].supp != SuppressQuiet {
		t.Fatalf("closed = %+v, want quiet suppression", w.closed)
	}
	if w.closed[0].at != gen.Deadline {
		t.Errorf("suppressed_at = %s, want deadline %s", w.closed[0].at, gen.Deadline)
	}
	if len(w.reserved) != 0 || len(w.intents) != 0 {
		t.Error("suppressed digest must create no intent")
	}
}

func TestBatchDuePauseSuppressesAtDeadline(t *testing.T) {
	w, gen := btDueWorld(t, func(time.Time) PolicyVerdict {
		return PolicyVerdict{QuietCovered: true, PauseCovered: true, PauseActive: true}
	})
	btRun(t, w, gen.Deadline.Add(time.Minute))

	if len(w.closed) != 1 || w.closed[0].supp != SuppressPause {
		t.Fatalf("closed = %+v, want pause suppression", w.closed)
	}
}

func TestBatchDueMissingPolicyEvidenceSuppresses(t *testing.T) {
	w, gen := btDueWorld(t, func(time.Time) PolicyVerdict {
		return PolicyVerdict{QuietCovered: false, PauseCovered: true}
	})
	btRun(t, w, gen.Deadline.Add(time.Minute))

	if len(w.closed) != 1 || w.closed[0].supp != SuppressNoPolicyEvidence {
		t.Fatalf("closed = %+v, want no_policy_evidence", w.closed)
	}
}

func TestBatchDuePolicyIsReadAtDeadlineAfterRestart(t *testing.T) {
	var deadline time.Time
	w, gen := btDueWorld(t, func(at time.Time) PolicyVerdict {
		// Quiet covers the deadline only; the profile was edited (quiet
		// cleared) after it, and the process restarts later.
		active := at.Equal(deadline)
		return PolicyVerdict{QuietCovered: true, QuietActive: active, PauseCovered: true}
	})
	deadline = gen.Deadline
	btRun(t, w, gen.Deadline.Add(30*time.Minute))

	if len(w.asks) != 1 || !w.asks[0].Equal(gen.Deadline) {
		t.Fatalf("policy asked at %+v, want the deadline instant", w.asks)
	}
	if len(w.closed) != 1 || w.closed[0].supp != SuppressQuiet {
		t.Fatalf("closed = %+v, want suppression from as-of-deadline history", w.closed)
	}
}

func TestBatchDueInvalidProfileClosesWithoutIntent(t *testing.T) {
	w, gen := btDueWorld(t, func(time.Time) PolicyVerdict {
		return PolicyVerdict{QuietCovered: true, PauseCovered: true}
	})
	profile := btProfile()
	profile.NotificationsEnabled = false
	if err := btEngine(t, w).Run(context.Background(), []Profile{profile}, gen.Deadline.Add(time.Minute)); err != nil {
		t.Fatalf("batch run: %v", err)
	}
	if len(w.closed) != 1 || w.closed[0].reason != CloseSettingsOff {
		t.Fatalf("closed = %+v, want settings_off", w.closed)
	}
}

// TestBatchSiblingProfileDigestIsolation proves that one silenced profile of a
// member closes only its own due digest as settings_off, while the member's
// unsilenced sibling profile still reserves its digest. Per-profile silence is
// not member-level pause evidence and cannot decide another profile's batch.
func TestBatchSiblingProfileDigestIsolation(t *testing.T) {
	w, gen := btDueWorld(t, func(time.Time) PolicyVerdict {
		return PolicyVerdict{QuietCovered: true, PauseCovered: true}
	})
	baseline := btWindow(t, "2026-11-17", "16:00", "17:00", model.CertaintyDefinite)
	added := btWindow(t, "2026-11-17", "18:00", "19:00", model.CertaintyDefinite)
	siblingScope := btScope()
	siblingScope.ProfileID = "profile-2"
	siblingScope.Region = "dnem"
	siblingScope.Operator = "dnem"
	siblingScope.Queue = "2.1"
	siblingState := w.addScope(siblingScope, 1, []model.Interval{baseline},
		btEntry(2, gen.FirstEditAt.Add(time.Minute), baseline, added))
	siblingGen := BatchGeneration{
		ID: gen.ID + 1, Scope: siblingScope, State: GenerationOpen, BaselineSeq: 1,
		Baseline: []model.Interval{baseline}, FirstEditAt: gen.FirstEditAt, Deadline: gen.Deadline,
	}
	siblingState.Generation = &siblingGen

	silenced := btProfile()
	silenced.NotificationsEnabled = false
	sibling := btProfile()
	sibling.ID = "profile-2"
	sibling.Region = "dnem"
	sibling.Operator = "dnem"
	sibling.Queue = "2.1"

	if err := btEngine(t, w).Run(context.Background(), []Profile{silenced, sibling}, gen.Deadline.Add(time.Minute)); err != nil {
		t.Fatalf("batch run: %v", err)
	}
	if len(w.closed) != 1 || w.closed[0].id != gen.ID || w.closed[0].reason != CloseSettingsOff {
		t.Fatalf("closed = %+v, want only the silenced sibling closed as settings_off", w.closed)
	}
	if len(w.reserved) != 1 || w.reserved[0] != siblingGen.ID {
		t.Fatalf("reserved = %v, want sibling digest %d", w.reserved, siblingGen.ID)
	}
	if len(w.intents) != 1 || w.intents[0].Kind != KindDigest || w.intents[0].ProfileID != "profile-2" {
		t.Fatalf("intents = %+v, want one digest for profile-2", w.intents)
	}
}

// --- 3.2 final net and reservation ----------------------------------------

func TestBatchDueRevertedIsNoop(t *testing.T) {
	w, gen := btDueWorld(t, func(time.Time) PolicyVerdict {
		return PolicyVerdict{QuietCovered: true, PauseCovered: true}
	})
	// A→B→A: the latest journal revision equals the baseline again.
	st := w.states[btScope().String()]
	st.Windows = cloneWindows(gen.Baseline)
	st.Entries = nil

	btRun(t, w, gen.Deadline.Add(time.Minute))

	if len(w.closed) != 1 || w.closed[0].reason != CloseNoop {
		t.Fatalf("closed = %+v, want noop", w.closed)
	}
	if len(w.reserved) != 0 || len(w.intents) != 0 {
		t.Error("noop must create no intent")
	}
}

func TestBatchDueUrgentOnlyCloses(t *testing.T) {
	w, gen := btDueWorld(t, func(time.Time) PolicyVerdict {
		return PolicyVerdict{QuietCovered: true, PauseCovered: true}
	})
	b := btWindow(t, "2026-11-17", "18:00", "19:00", model.CertaintyDefinite)
	st := w.states[btScope().String()]
	st.Entries = nil
	st.Windows = []model.Interval{b}
	st.Events = []BatchEvent{{Key: "e1", Kind: status.ChangeAdded, Current: &b, Route: RouteImmediate, ObservedAt: gen.FirstEditAt, Revision: 2}}
	st.Events = append(st.Events, BatchEvent{Key: "e0", Kind: status.ChangeRemoved, Previous: &gen.Baseline[0], Route: RouteImmediate, ObservedAt: gen.FirstEditAt, Revision: 2})

	btRun(t, w, gen.Deadline.Add(time.Minute))

	if len(w.closed) != 1 || w.closed[0].reason != CloseUrgentOnly {
		t.Fatalf("closed = %+v, want urgent_only", w.closed)
	}
	if len(w.reserved) != 0 || len(w.intents) != 0 {
		t.Error("urgent-only must create no digest intent")
	}
}

func TestBatchDueReservesSingleDigestIntent(t *testing.T) {
	w, gen := btDueWorld(t, func(time.Time) PolicyVerdict {
		return PolicyVerdict{QuietCovered: true, PauseCovered: true}
	})
	// Drain the journal first so the reserved digest sees the final windows.
	btRun(t, w, gen.Deadline.Add(time.Minute))

	if len(w.reserved) != 1 {
		t.Fatalf("reserved = %v, want one digest reservation", w.reserved)
	}
	if len(w.intents) != 1 {
		t.Fatalf("intents = %+v, want one digest intent", w.intents)
	}
	intent := w.intents[0]
	if intent.Kind != KindDigest {
		t.Errorf("kind = %s, want digest", intent.Kind)
	}
	if want := fmt.Sprintf("batch:%d", gen.ID); intent.DedupKey != want {
		t.Errorf("dedup key = %q, want %q", intent.DedupKey, want)
	}
	if !intent.NotBefore.Equal(gen.Deadline) {
		t.Errorf("not_before = %s, want fixed deadline %s", intent.NotBefore, gen.Deadline)
	}
	b := btWindow(t, "2026-11-17", "18:00", "19:00", model.CertaintyDefinite)
	if !intent.ExpiresAt.Equal(b.End) {
		t.Errorf("expires_at = %s, want last remaining window end %s", intent.ExpiresAt, b.End)
	}

	// Crash replay: the generation is reserved, so another pass is a no-op.
	btRun(t, w, gen.Deadline.Add(2*time.Minute))
	if len(w.reserved) != 1 || len(w.intents) != 1 {
		t.Fatalf("repeat pass duplicated reservation: reserved=%v intents=%d", w.reserved, len(w.intents))
	}
}

func TestBatchClosedGenerationIsNotReprocessed(t *testing.T) {
	w, gen := btDueWorld(t, func(time.Time) PolicyVerdict {
		return PolicyVerdict{QuietCovered: true, QuietActive: true, PauseCovered: true}
	})
	btRun(t, w, gen.Deadline.Add(time.Minute))
	btRun(t, w, gen.Deadline.Add(2*time.Minute))

	if len(w.closed) != 1 {
		t.Fatalf("closed = %d, want a single idempotent close", len(w.closed))
	}
}

// --- 4.2 interleaving and successor reconcile -----------------------------

func TestBatchStaleRoutingRejectedByWatermarkCAS(t *testing.T) {
	now := btAt(t, "2026-11-17", "13:01")
	base := btWindow(t, "2026-11-17", "16:00", "17:00", model.CertaintyDefinite)
	moved := btWindow(t, "2026-11-17", "16:30", "17:00", model.CertaintyDefinite)
	w := newBTWorld()
	w.addScope(btScope(), 1, []model.Interval{base}, btEntry(2, now, moved))

	advanced := false
	w.onApply = func() {
		if advanced {
			return
		}
		advanced = true
		// A final-pre-send transaction committed revision 2 after this pass
		// read its snapshot: the evaluator's diff is now stale.
		st := w.states[btScope().String()]
		st.Seq = 2
		st.Windows = []model.Interval{moved}
		st.Entries = nil
		w.rawSeq = 2
	}

	btRun(t, w, now)

	if len(w.applied) != 0 {
		t.Fatalf("applied = %+v, want the stale revision rejected", w.applied)
	}
	if len(w.opens) != 0 {
		t.Fatalf("opens = %+v, want no stale generation", w.opens)
	}
	if len(w.intents) != 0 {
		t.Fatalf("intents = %+v, want no stale alert", w.intents)
	}

	// The next pass re-reads the advanced watermark and finds nothing to do.
	btRun(t, w, now)
	if len(w.applied) != 0 || len(w.opens) != 0 {
		t.Fatalf("repeat pass reprocessed advanced state: applied=%d opens=%d", len(w.applied), len(w.opens))
	}
}

func TestBatchHeldEditsOpenSuccessorAfterPredecessorCloses(t *testing.T) {
	first := btAt(t, "2026-11-17", "13:00")
	a := btWindow(t, "2026-11-17", "16:00", "17:00", model.CertaintyDefinite)
	b := btWindow(t, "2026-11-17", "18:00", "19:00", model.CertaintyDefinite)
	w := newBTWorld()
	st := w.addScope(btScope(), 5, []model.Interval{a})
	st.Generation = &BatchGeneration{
		ID: 7, Scope: btScope(), State: GenerationReserved,
		BaselineSeq: 1, Baseline: []model.Interval{a},
		FirstEditAt: first, Deadline: first.Add(FixedBatchWindow),
	}
	observed := first.Add(2 * time.Minute)
	w.held = []BatchEvent{{
		Key: "held-1", Kind: status.ChangeAdded, Current: &b,
		Route: RouteHeld, ObservedAt: observed, Revision: 6,
	}}

	// The reserved predecessor is still unresolved, so no successor may open.
	btRun(t, w, first.Add(5*time.Minute))
	if len(w.opens) != 0 {
		t.Fatalf("opens = %+v, want a no-op while the predecessor is unresolved", w.opens)
	}

	// The outbox terminal transaction closes the generation. No new journal
	// revision arrives: the held edits alone must open the successor.
	st.Generation = nil
	w.lastReservation = &BatchReservation{GenerationID: 7, Seq: 5, Windows: []model.Interval{a}}

	btRun(t, w, first.Add(10*time.Minute))
	if len(w.opens) != 1 {
		t.Fatalf("opens = %d, want the held edits to open one successor", len(w.opens))
	}
	open := w.opens[0]
	if open.BaselineSeq != 5 {
		t.Errorf("baseline_seq = %d, want the predecessor reservation 5", open.BaselineSeq)
	}
	if len(open.Baseline) != 1 || open.Baseline[0] != a {
		t.Errorf("baseline = %+v, want the reserved window set", open.Baseline)
	}
	if !open.FirstEditAt.Equal(observed) {
		t.Errorf("first_edit_at = %s, want the earliest held observation %s", open.FirstEditAt, observed)
	}
	if want := observed.Add(FixedBatchWindow); !open.Deadline.Equal(want) {
		t.Errorf("deadline = %s, want %s", open.Deadline, want)
	}

	// Once the successor is open, further passes do not open another one.
	btRun(t, w, first.Add(11*time.Minute))
	if len(w.opens) != 1 {
		t.Fatalf("opens = %d, want the successor opened exactly once", len(w.opens))
	}
}

// TestBatchUrgentFooterUsesOriginatingRevisionPublication covers change tasks
// 1.2 and 1.4 in the batching bridge: an urgent change or cancellation freezes
// the footer from the originating journal revision's publication time, never
// the evaluation or send clock, and an unknown original time stays absent even
// when the revision was observed later.
func TestBatchUrgentFooterUsesOriginatingRevisionPublication(t *testing.T) {
	published := time.Date(2026, 11, 17, 9, 30, 0, 0, time.UTC) // 11:30 Kyiv
	const footer = "\n\nОновлено: 11:30"
	now := btAt(t, "2026-11-17", "13:50")

	cases := []struct {
		name      string
		baseline  []model.Interval
		entry     func(time.Time) JournalEntry
		wantKind  Kind
		wantKnown bool
	}{
		{
			name:     "change",
			baseline: []model.Interval{btWindow(t, "2026-11-17", "14:00", "15:00", model.CertaintyDefinite)},
			entry: func(at time.Time) JournalEntry {
				entry := btEntry(2, at, btWindow(t, "2026-11-17", "14:30", "15:00", model.CertaintyDefinite))
				entry.PublishedAt = published
				return entry
			},
			wantKind:  KindChange,
			wantKnown: true,
		},
		{
			name:     "cancellation",
			baseline: []model.Interval{btWindow(t, "2026-11-17", "13:40", "14:30", model.CertaintyDefinite)},
			entry: func(at time.Time) JournalEntry {
				entry := btEntry(2, at)
				entry.PublishedAt = published
				return entry
			},
			wantKind:  KindCancellation,
			wantKnown: true,
		},
		{
			name:     "change with unknown original time",
			baseline: []model.Interval{btWindow(t, "2026-11-17", "14:00", "15:00", model.CertaintyDefinite)},
			entry: func(at time.Time) JournalEntry {
				return btEntry(2, at, btWindow(t, "2026-11-17", "14:30", "15:00", model.CertaintyDefinite))
			},
			wantKind:  KindChange,
			wantKnown: false,
		},
		{
			name:     "cancellation with unknown original time",
			baseline: []model.Interval{btWindow(t, "2026-11-17", "13:40", "14:30", model.CertaintyDefinite)},
			entry: func(at time.Time) JournalEntry {
				return btEntry(2, at)
			},
			wantKind:  KindCancellation,
			wantKnown: false,
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			w := newBTWorld()
			w.addScope(btScope(), 1, testCase.baseline, testCase.entry(now))

			btRun(t, w, now)

			if len(w.intents) != 1 || w.intents[0].Kind != testCase.wantKind {
				t.Fatalf("intents = %+v, want one %s alert", w.intents, testCase.wantKind)
			}
			payload, err := w.intents[0].Decode()
			if err != nil {
				t.Fatalf("decode: %v", err)
			}
			if testCase.wantKnown {
				if !strings.HasSuffix(payload.Text, footer) {
					t.Errorf("text %q does not end with the originating publication footer", payload.Text)
				}
				if strings.Contains(payload.Text, "13:50") {
					t.Errorf("text %q took the evaluation clock as its footer", payload.Text)
				}
				return
			}
			if strings.Contains(payload.Text, "Оновлено") || strings.HasSuffix(payload.Text, "\n") {
				t.Errorf("unknown original publication gained a footer: %q", payload.Text)
			}
		})
	}
}
