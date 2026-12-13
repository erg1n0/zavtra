package alert_test

import (
	"context"
	"errors"
	"sort"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/clock"
	"energy-mk/internal/identity"
	"energy-mk/internal/schedule/model"
)

const (
	testRegion   model.RegionID   = "mykolaiv"
	testOperator model.OperatorID = "mykolaiv"
	testQueue    model.QueueKey   = "1.1"
	testSource   model.SourceID   = "ranok"
)

var kyiv = mustLoadKyiv()

func mustLoadKyiv() *time.Location {
	loc, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		panic(err)
	}
	return loc
}

// at returns the instant of a Kyiv wall-clock time on the fixed test date.
func at(t *testing.T, date, hhmm string) time.Time {
	t.Helper()
	parsed, err := time.ParseInLocation("2006-01-02 15:04", date+" "+hhmm, kyiv)
	if err != nil {
		t.Fatalf("parse test time: %v", err)
	}
	return parsed
}

func kyivDay(t *testing.T, now time.Time, days int) string {
	t.Helper()
	local := now.In(kyiv)
	return time.Date(local.Year(), local.Month(), local.Day()+days, 0, 0, 0, 0, kyiv).Format("2006-01-02")
}

func interval(id string, label, startHHMM, endHHMM string, certainty model.Certainty) model.Interval {
	start, err := time.ParseInLocation("2006-01-02 15:04", label+" "+startHHMM, kyiv)
	if err != nil {
		panic(err)
	}
	end, err := time.ParseInLocation("2006-01-02 15:04", label+" "+endHHMM, kyiv)
	if err != nil {
		panic(err)
	}
	return model.Interval{ID: id, Queue: testQueue, DateLabel: label, Start: start, End: end, Certainty: certainty}
}

func scheduledSnapshot(label string, fetched time.Time, intervals ...model.Interval) model.Snapshot {
	return model.Snapshot{
		ID:        "snap-" + label,
		Source:    testSource,
		Region:    testRegion,
		Operator:  testOperator,
		Queue:     testQueue,
		DateLabel: label,
		State:     model.StateScheduled,
		Intervals: intervals,
		Provenance: model.Provenance{
			Source:          string(testSource),
			PayloadVersion:  "ranok-v1",
			Digest:          "digest-" + label,
			FetchedAt:       fetched,
			FirstObservedAt: fetched,
			PublishedAt:     fetched.Add(-time.Minute),
			HasPublishedAt:  true,
		},
	}
}

func emptySnapshot(label string, fetched time.Time) model.Snapshot {
	return model.Snapshot{
		ID:        "snap-empty-" + label,
		Source:    testSource,
		Region:    testRegion,
		Operator:  testOperator,
		Queue:     testQueue,
		DateLabel: label,
		State:     model.StateNoScheduledOutages,
		Provenance: model.Provenance{
			Source:          string(testSource),
			PayloadVersion:  "ranok-v1",
			Digest:          "digest-empty-" + label,
			FetchedAt:       fetched,
			FirstObservedAt: fetched,
		},
	}
}

func unpublishedSnapshot(label string, fetched time.Time) model.Snapshot {
	return model.Snapshot{
		ID:        "snap-unpublished-" + label,
		Source:    testSource,
		Region:    testRegion,
		Operator:  testOperator,
		Queue:     testQueue,
		DateLabel: label,
		State:     model.StateUnpublished,
		Provenance: model.Provenance{
			Source:          string(testSource),
			PayloadVersion:  "ranok-v1",
			Digest:          "digest-unpublished-" + label,
			FetchedAt:       fetched,
			FirstObservedAt: fetched,
		},
	}
}

func defaultProfile() alert.Profile {
	return alert.Profile{
		ID:                   "profile-1",
		UserID:               identity.UserID(1001),
		ChatID:               identity.ChatID(1001),
		Region:               testRegion,
		Operator:             testOperator,
		Queue:                testQueue,
		NotificationsEnabled: true,
		Settings: alert.Settings{
			Lead:                15 * time.Minute,
			PreWarning:          true,
			Start:               true,
			Change:              true,
			Cancellation:        true,
			Restoration:         true,
			TomorrowPublication: true,
			TomorrowRevision:    true,
		},
	}
}

// --- fakes -----------------------------------------------------------------

type fakeProfiles struct{ profiles []alert.Profile }

func (f *fakeProfiles) ActiveProfiles(context.Context) ([]alert.Profile, error) {
	return f.profiles, nil
}

type fakeSchedules struct {
	snapshots map[model.QueueKey][]model.Snapshot
	histories map[string]alert.ScopeHistory
	err       error
	queueErrs map[model.QueueKey]error
}

func (f *fakeSchedules) Snapshots(_ context.Context, queue model.QueueKey) ([]model.Snapshot, error) {
	if err := f.queueErrs[queue]; err != nil {
		return nil, err
	}
	if f.err != nil {
		return nil, f.err
	}
	return f.snapshots[queue], nil
}

func (f *fakeSchedules) ScopeHistory(_ context.Context, _ alert.Profile, label string) (alert.ScopeHistory, bool, error) {
	if f.err != nil {
		return alert.ScopeHistory{}, false, f.err
	}
	history, ok := f.histories[label]
	return history, ok, nil
}

type fakeStore struct {
	intents     map[string]alert.Intent
	inserted    []alert.Intent
	cancelled   []string
	rekeyed     []string
	reserved    map[string]bool
	insertError error
}

func newFakeStore() *fakeStore {
	return &fakeStore{intents: make(map[string]alert.Intent)}
}

func (f *fakeStore) Pending(_ context.Context, user identity.UserID) ([]alert.Intent, error) {
	var out []alert.Intent
	for _, intent := range f.intents {
		if intent.UserID == user && intent.State == alert.StatePending {
			out = append(out, intent)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].DedupKey < out[j].DedupKey })
	return out, nil
}

// reservesKey mirrors the production outbox contract: only a state that holds
// or may hold a delivery promise keeps a deduplication key reserved.
func reservesKey(state alert.State) bool {
	switch state {
	case alert.StatePending, alert.StateSent, alert.State("uncertain"),
		alert.State("processing"), alert.State("sending"), alert.State("held"):
		return true
	default:
		return false
	}
}

func (f *fakeStore) Exists(_ context.Context, key string) (bool, error) {
	intent, ok := f.intents[key]
	return ok && reservesKey(intent.State), nil
}

func (f *fakeStore) Insert(_ context.Context, intent alert.Intent) (bool, error) {
	if f.insertError != nil {
		return false, f.insertError
	}
	if existing, ok := f.intents[intent.DedupKey]; ok && reservesKey(existing.State) {
		return false, nil
	}
	intent.State = alert.StatePending
	f.intents[intent.DedupKey] = intent
	f.inserted = append(f.inserted, intent)
	return true, nil
}

func (f *fakeStore) Cancel(_ context.Context, keys []string) error {
	for _, key := range keys {
		intent, ok := f.intents[key]
		if !ok {
			continue
		}
		intent.State = alert.StateCancelled
		f.intents[key] = intent
		f.cancelled = append(f.cancelled, key)
	}
	return nil
}

// Reserved mirrors the store's semantic reservation seam: reserved records
// committed accepted or uncertain decisions keyed "kind|subject".
func (f *fakeStore) Reserved(_ context.Context, _ string, kind alert.Kind, subject string) (bool, error) {
	return f.reserved[string(kind)+"|"+subject], nil
}

func (f *fakeStore) RekeyPrewarning(_ context.Context, previous, revised alert.Intent) (alert.RekeyOutcome, error) {
	intent, ok := f.intents[previous.DedupKey]
	if !ok || intent.State != alert.StatePending {
		return alert.RekeyUnchanged, nil
	}
	if f.reserved[string(revised.Kind)+"|"+revised.SemanticSubject] {
		intent.State = alert.StateCancelled
		f.intents[previous.DedupKey] = intent
		f.cancelled = append(f.cancelled, previous.DedupKey)
		return alert.RekeySuperseded, nil
	}
	revised.State = alert.StatePending
	f.intents[previous.DedupKey] = revised
	f.rekeyed = append(f.rekeyed, revised.DedupKey)
	return alert.RekeyRefreshed, nil
}

func (f *fakeStore) pending() []alert.Intent {
	var out []alert.Intent
	for _, intent := range f.intents {
		if intent.State == alert.StatePending {
			out = append(out, intent)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].DedupKey < out[j].DedupKey })
	return out
}

func (f *fakeStore) byKind(kind alert.Kind) []alert.Intent {
	var out []alert.Intent
	for _, intent := range f.pending() {
		if intent.Kind == kind {
			out = append(out, intent)
		}
	}
	return out
}

type fakeState struct {
	last     time.Time
	known    bool
	recorded []time.Time
}

func (f *fakeState) LastEvaluation(context.Context) (time.Time, bool, error) {
	return f.last, f.known, nil
}

func (f *fakeState) RecordEvaluation(_ context.Context, at time.Time) error {
	f.recorded = append(f.recorded, at)
	f.last, f.known = at, true
	return nil
}

type harness struct {
	clock     *clock.FakeClock
	profiles  *fakeProfiles
	schedules *fakeSchedules
	store     *fakeStore
	state     *fakeState
	evaluator *alert.Evaluator
}

func newHarness(t *testing.T, now time.Time, profile alert.Profile, snapshots ...model.Snapshot) *harness {
	t.Helper()
	byQueue := make(map[model.QueueKey][]model.Snapshot)
	for _, snapshot := range snapshots {
		byQueue[snapshot.Queue] = append(byQueue[snapshot.Queue], snapshot)
	}
	h := &harness{
		clock:     clock.NewFakeClock(now),
		profiles:  &fakeProfiles{profiles: []alert.Profile{profile}},
		schedules: &fakeSchedules{snapshots: byQueue},
		store:     newFakeStore(),
		state:     &fakeState{last: now.Add(-time.Minute), known: true},
	}
	evaluator, err := alert.New(h.clock, alert.Config{}, h.profiles, h.schedules, h.store, h.state)
	if err != nil {
		t.Fatalf("new evaluator: %v", err)
	}
	h.evaluator = evaluator
	return h
}

func (h *harness) run(t *testing.T) {
	t.Helper()
	if _, err := h.evaluator.Run(context.Background()); err != nil {
		t.Fatalf("evaluate: %v", err)
	}
}

func decode(t *testing.T, intent alert.Intent) alert.Payload {
	t.Helper()
	payload, err := intent.Decode()
	if err != nil {
		t.Fatalf("decode payload: %v", err)
	}
	return payload
}

// --- tests -----------------------------------------------------------------

func TestPrewarningAtConfiguredLeadTime(t *testing.T) {
	now := at(t, "2026-11-17", "13:45")
	label := "2026-11-17"
	iv := interval("iv-1400", label, "14:00", "15:00", model.CertaintyDefinite)
	h := newHarness(t, now, defaultProfile(), scheduledSnapshot(label, now, iv))

	h.run(t)

	pending := h.store.pending()
	if len(pending) != 1 {
		t.Fatalf("pending intents = %d, want 1", len(pending))
	}
	intent := pending[0]
	if intent.Kind != alert.KindPrewarning {
		t.Fatalf("kind = %s, want %s", intent.Kind, alert.KindPrewarning)
	}
	if intent.PlannedFacts.Basis != "configured_lead" || intent.PlannedFacts.Trigger != "prewarning" ||
		!intent.PlannedFacts.TriggerAt.Equal(now) || !intent.PlannedFacts.EventStartAt.Equal(iv.Start) ||
		!intent.PlannedFacts.EventEndAt.Equal(iv.End) || intent.PlannedFacts.Source != string(testSource) ||
		intent.PlannedFacts.Region != string(testRegion) || intent.PlannedFacts.Operator != string(testOperator) ||
		intent.PlannedFacts.Queue != string(testQueue) || intent.PlannedFacts.Date != label {
		t.Errorf("incorrect prewarning provenance: %+v", intent.PlannedFacts)
	}
	if !intent.NotBefore.Equal(now) {
		t.Errorf("not_before = %s, want %s", intent.NotBefore, now)
	}
	wantExpiry := iv.End
	if !intent.ExpiresAt.Equal(wantExpiry) {
		t.Errorf("expires_at = %s, want %s", intent.ExpiresAt, wantExpiry)
	}
	payload := decode(t, intent)
	if payload.Primary == nil {
		t.Fatal("payload has no primary interval")
	}
	if payload.Primary.StartLocal != "14:00" || payload.Primary.EndLocal != "15:00" {
		t.Errorf("kyiv times = %s–%s, want 14:00–15:00", payload.Primary.StartLocal, payload.Primary.EndLocal)
	}
	if payload.Primary.Start.UTC() != iv.Start.UTC() {
		t.Errorf("primary start = %s, want %s", payload.Primary.Start, iv.Start)
	}
	if payload.Source != testSource {
		t.Errorf("source = %q, want %q", payload.Source, testSource)
	}
	if intent.PayloadHash == "" {
		t.Error("payload hash is empty")
	}
	if intent.DedupKey == "" {
		t.Error("dedup key is empty")
	}
}

// TestPrewarningForTerminalMidnightInterval pins that the accepted
// 23:30–00:00 interval produces the ordinary schedule intent for a fresh,
// non-emergency (clear) publication, with its end kept as the next local
// midnight.
func TestPrewarningForTerminalMidnightInterval(t *testing.T) {
	now := at(t, "2026-11-17", "23:15")
	label := "2026-11-17"
	iv := model.Interval{
		ID: "iv-terminal", Queue: testQueue, DateLabel: label,
		Start: at(t, label, "23:30"), End: at(t, "2026-11-18", "00:00"),
		Certainty: model.CertaintyDefinite,
	}
	h := newHarness(t, now, defaultProfile(), scheduledSnapshot(label, now, iv))
	h.evaluator.SetEmergencySource(&fakeEmergency{evidence: alert.EmergencyEvidence{State: alert.EmergencyClear}})

	h.run(t)

	pending := h.store.pending()
	if len(pending) != 1 {
		t.Fatalf("pending intents = %d, want 1", len(pending))
	}
	intent := pending[0]
	if intent.Kind != alert.KindPrewarning {
		t.Fatalf("kind = %s, want %s", intent.Kind, alert.KindPrewarning)
	}
	if !intent.ExpiresAt.Equal(iv.End) {
		t.Errorf("expires_at = %s, want the next local midnight %s", intent.ExpiresAt, iv.End)
	}
	payload := decode(t, intent)
	if payload.Primary == nil {
		t.Fatal("payload has no primary interval")
	}
	if payload.Primary.StartLocal != "23:30" || payload.Primary.EndLocal != "00:00" {
		t.Errorf("kyiv times = %s–%s, want 23:30–00:00", payload.Primary.StartLocal, payload.Primary.EndLocal)
	}
	if payload.Primary.Start.UTC() != iv.Start.UTC() || payload.Primary.End.UTC() != iv.End.UTC() {
		t.Errorf("primary = %s–%s, want %s–%s", payload.Primary.Start, payload.Primary.End, iv.Start, iv.End)
	}
	if payload.Source != testSource {
		t.Errorf("source = %q, want %q", payload.Source, testSource)
	}
}

// TestEmergencySuppressesTerminalMidnightScheduleAlerts pins that active and
// unknown emergency evidence still blocks every normal schedule intent for a
// fresh 23:30–00:00 publication; only an active episode adds its warning.
func TestEmergencySuppressesTerminalMidnightScheduleAlerts(t *testing.T) {
	cases := []struct {
		name        string
		evidence    alert.EmergencyEvidence
		wantWarning bool
	}{
		{name: "active", evidence: alert.EmergencyEvidence{State: alert.EmergencyActive, EpisodeID: "episode-1"}, wantWarning: true},
		{name: "unknown", evidence: alert.EmergencyEvidence{State: alert.EmergencyUnknown}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			now := at(t, "2026-11-17", "23:15")
			label := "2026-11-17"
			iv := model.Interval{
				ID: "iv-terminal", Queue: testQueue, DateLabel: label,
				Start: at(t, label, "23:30"), End: at(t, "2026-11-18", "00:00"),
				Certainty: model.CertaintyDefinite,
			}
			h := newHarness(t, now, defaultProfile(), scheduledSnapshot(label, now, iv))
			h.evaluator.SetEmergencySource(&fakeEmergency{evidence: tc.evidence})

			h.run(t)

			for _, kind := range []alert.Kind{alert.KindPrewarning, alert.KindLateWarning, alert.KindStart, alert.KindChange} {
				if got := h.store.byKind(kind); len(got) != 0 {
					t.Fatalf("%s intents = %d, want none under %s evidence", kind, len(got), tc.name)
				}
			}
			warnings := h.store.byKind(alert.KindEmergencyWarning)
			if tc.wantWarning {
				if len(warnings) != 1 {
					t.Fatalf("emergency warnings = %d, want 1", len(warnings))
				}
			} else if len(warnings) != 0 {
				t.Fatalf("emergency warnings = %d, want 0", len(warnings))
			}
		})
	}
}

func TestPrewarningNotSentBeforeWindow(t *testing.T) {
	now := at(t, "2026-11-17", "13:44")
	label := "2026-11-17"
	iv := interval("iv-1400", label, "14:00", "15:00", model.CertaintyDefinite)
	h := newHarness(t, now, defaultProfile(), scheduledSnapshot(label, now, iv))

	h.run(t)

	if pending := h.store.pending(); len(pending) != 0 {
		t.Fatalf("pending intents = %d, want 0 before the warning window", len(pending))
	}
}

func TestPrewarningDisabled(t *testing.T) {
	now := at(t, "2026-11-17", "13:45")
	label := "2026-11-17"
	iv := interval("iv-1400", label, "14:00", "15:00", model.CertaintyDefinite)
	profile := defaultProfile()
	profile.Settings.PreWarning = false
	h := newHarness(t, now, profile, scheduledSnapshot(label, now, iv))

	h.run(t)

	if pending := h.store.pending(); len(pending) != 0 {
		t.Fatalf("pending intents = %d, want 0 when pre-warning is disabled", len(pending))
	}
}

func TestEvaluatorReturnsScheduleSourceError(t *testing.T) {
	now := at(t, "2026-11-17", "13:45")
	label := "2026-11-17"
	h := newHarness(t, now, defaultProfile(), scheduledSnapshot(label, now))
	want := errors.New("source unavailable")
	h.schedules.err = want

	if _, err := h.evaluator.Run(context.Background()); !errors.Is(err, want) {
		t.Fatalf("run error = %v, want %v", err, want)
	}
}

func TestCombinedLateWarningWhenLeadTimeMissed(t *testing.T) {
	now := at(t, "2026-11-17", "14:05")
	label := "2026-11-17"
	iv := interval("iv-1400", label, "14:00", "15:00", model.CertaintyDefinite)
	h := newHarness(t, now, defaultProfile(), scheduledSnapshot(label, now, iv))

	h.run(t)

	pending := h.store.pending()
	if len(pending) != 1 {
		t.Fatalf("pending intents = %d, want 1", len(pending))
	}
	if pending[0].Kind != alert.KindLateWarning {
		t.Fatalf("kind = %s, want %s", pending[0].Kind, alert.KindLateWarning)
	}
	if facts := pending[0].PlannedFacts; facts.Basis != "interval_start" || !facts.TriggerAt.Equal(now) {
		t.Errorf("late warning provenance = %+v, want evaluation instant", facts)
	}
	if !pending[0].ExpiresAt.Equal(iv.End) {
		t.Errorf("expires_at = %s, want %s", pending[0].ExpiresAt, iv.End)
	}

	// The next evaluation must not add a separate start alert.
	h.clock.Advance(time.Minute)
	h.run(t)
	if got := len(h.store.pending()); got != 1 {
		t.Fatalf("pending intents after second run = %d, want 1", got)
	}
	if h.store.byKind(alert.KindStart) != nil {
		t.Fatal("unexpected start alert after a combined late warning")
	}
}

func TestStartAlertAfterPrewarning(t *testing.T) {
	start := at(t, "2026-11-17", "14:00")
	label := "2026-11-17"
	iv := interval("iv-1400", label, "14:00", "15:00", model.CertaintyDefinite)
	h := newHarness(t, start.Add(-15*time.Minute), defaultProfile(), scheduledSnapshot(label, start, iv))
	h.run(t)
	if len(h.store.byKind(alert.KindPrewarning)) != 1 {
		t.Fatal("pre-warning was not enqueued")
	}

	h.clock.Set(start)
	h.run(t)

	starts := h.store.byKind(alert.KindStart)
	if len(starts) != 1 {
		t.Fatalf("start intents = %d, want 1", len(starts))
	}
	payload := decode(t, starts[0])
	if payload.Primary == nil || payload.Primary.StartLocal != "14:00" || payload.Primary.EndLocal != "15:00" {
		t.Fatalf("unexpected start payload: %+v", payload.Primary)
	}
	if !starts[0].NotBefore.Equal(start) {
		t.Errorf("not_before = %s, want %s", starts[0].NotBefore, start)
	}
}

func TestMovedIntervalCancelsObsoleteWarning(t *testing.T) {
	now := at(t, "2026-11-17", "13:45")
	label := "2026-11-17"
	oldIV := interval("iv-1400", label, "14:00", "15:00", model.CertaintyDefinite)
	h := newHarness(t, now, defaultProfile(), scheduledSnapshot(label, now, oldIV))
	h.run(t)
	oldWarning := h.store.byKind(alert.KindPrewarning)
	if len(oldWarning) != 1 {
		t.Fatalf("pre-warnings = %d, want 1", len(oldWarning))
	}

	moved := interval("iv-1500", label, "15:00", "16:00", model.CertaintyDefinite)
	h.clock.Advance(5 * time.Minute)
	h.schedules.snapshots[testQueue] = append(h.schedules.snapshots[testQueue],
		scheduledSnapshot(label, h.clock.Now(), moved))
	h.run(t)

	if pending := h.store.byKind(alert.KindPrewarning); len(pending) != 0 {
		t.Fatalf("pre-warnings after move = %d, want 0", len(pending))
	}
	if len(h.store.cancelled) == 0 {
		t.Fatal("obsolete pre-warning was not cancelled")
	}

	h.clock.Set(at(t, "2026-11-17", "14:45"))
	h.run(t)
	movedWarnings := h.store.byKind(alert.KindPrewarning)
	if len(movedWarnings) != 1 {
		t.Fatalf("pre-warnings for the moved interval = %d, want 1", len(movedWarnings))
	}
	if payload := decode(t, movedWarnings[0]); payload.Primary.StartLocal != "15:00" {
		t.Errorf("moved warning start = %s, want 15:00", payload.Primary.StartLocal)
	}
}

func TestRevisionWithShortYellowCancelsPendingPrewarning(t *testing.T) {
	now := at(t, "2026-11-17", "13:45")
	label := "2026-11-17"
	red := interval("red", label, "14:00", "15:00", model.CertaintyDefinite)
	h := newHarness(t, now, defaultProfile(), scheduledSnapshot(label, now, red))
	h.run(t)
	if len(h.store.byKind(alert.KindPrewarning)) != 1 {
		t.Fatal("expected initial prewarning")
	}

	h.clock.Advance(time.Minute)
	yellow := interval("yellow", label, "13:56", "14:00", model.CertaintyPossible)
	h.schedules.snapshots[testQueue] = []model.Snapshot{scheduledSnapshot(label, h.clock.Now(), yellow, red)}
	h.run(t)
	if got := h.store.byKind(alert.KindPrewarning); len(got) != 0 {
		t.Fatalf("obsolete prewarning remains pending: %+v", got)
	}
}

func TestCancellationForIntervalRemovedBeforeStart(t *testing.T) {
	now := at(t, "2026-11-17", "13:46")
	label := "2026-11-17"
	iv := interval("iv-1400", label, "14:00", "15:00", model.CertaintyDefinite)
	previous := scheduledSnapshot(label, now.Add(-2*time.Minute), iv)
	current := emptySnapshot(label, now)
	h := newHarness(t, now, defaultProfile(), previous, current)

	h.run(t)

	cancellations := h.store.byKind(alert.KindCancellation)
	if len(cancellations) != 1 {
		t.Fatalf("cancellations = %d, want 1", len(cancellations))
	}
	payload := decode(t, cancellations[0])
	if payload.Primary == nil || payload.Primary.ID != iv.ID {
		t.Fatalf("cancellation payload = %+v", payload.Primary)
	}
	if !cancellations[0].ExpiresAt.Equal(iv.End) {
		t.Errorf("expires_at = %s, want %s", cancellations[0].ExpiresAt, iv.End)
	}

	h.clock.Set(at(t, "2026-11-17", "14:00"))
	h.run(t)
	if starts := h.store.byKind(alert.KindStart); len(starts) != 0 {
		t.Fatalf("start alerts after cancellation = %d, want 0", len(starts))
	}
}

func TestChangeAlertWhenCurrentIntervalExtended(t *testing.T) {
	now := at(t, "2026-11-17", "14:10")
	label := "2026-11-17"
	previous := scheduledSnapshot(label, now.Add(-20*time.Minute),
		interval("iv-1500", label, "14:00", "15:00", model.CertaintyDefinite))
	current := scheduledSnapshot(label, now.Add(-5*time.Minute),
		interval("iv-1600", label, "14:00", "16:00", model.CertaintyDefinite))
	h := newHarness(t, now, defaultProfile(), previous, current)

	h.run(t)

	changes := h.store.byKind(alert.KindChange)
	if len(changes) != 1 {
		t.Fatalf("change intents = %d, want 1", len(changes))
	}
	payload := decode(t, changes[0])
	if payload.Primary == nil || payload.Primary.EndLocal != "16:00" {
		t.Fatalf("change payload = %+v", payload.Primary)
	}
	if !strings.Contains(payload.Text, "16:00") {
		t.Errorf("change text = %q, want new end time", payload.Text)
	}
}

// restorationText builds the approved neutral three-line restoration shape
// plus its optional publication-time footer. The scheduled-window-ended
// headline is constant; no status mark is ever added.
func restorationText(date, window, updated string) string {
	text := "<b>⏱️ Відключення за графіком завершилося</b>\n" +
		"Обраний регіон · Черга <b>1.1</b>\n" + date + " · <b>" + window + "</b>"
	if updated != "" {
		text += "\n\nОновлено: " + updated
	}
	return text
}

func TestRestorationInsideRelevanceWindow(t *testing.T) {
	now := at(t, "2026-11-17", "15:05")
	label := "2026-11-17"
	iv := interval("iv-1400", label, "14:00", "15:00", model.CertaintyDefinite)
	h := newHarness(t, iv.End.Add(-30*time.Second), defaultProfile(), scheduledSnapshot(label, now, iv))
	h.run(t)
	h.clock.Set(iv.End.Add(30 * time.Second))

	h.run(t)

	restorations := h.store.byKind(alert.KindRestoration)
	if len(restorations) != 1 {
		t.Fatalf("restorations = %d, want 1", len(restorations))
	}
	wantExpiry := iv.End.Add(15 * time.Minute)
	if !restorations[0].ExpiresAt.Equal(wantExpiry) {
		t.Errorf("expires_at = %s, want %s", restorations[0].ExpiresAt, wantExpiry)
	}
	text := decode(t, restorations[0]).Text
	// This fixture carries only today's ended interval, so previous-day
	// coverage is missing and the headline stays neutral.
	want := restorationText("17.11.2026", "14:00–15:00", "15:04")
	if text != want {
		t.Errorf("restoration text = %q, want %q", text, want)
	}
	if strings.Contains(text, "🔴 →") || strings.Contains(text, "відновлено електропостачання") {
		t.Errorf("restoration text keeps the removed transition or claims verified restoration: %q", text)
	}
}

func TestNoRestorationOutsideRelevanceWindow(t *testing.T) {
	now := at(t, "2026-11-17", "15:16")
	label := "2026-11-17"
	iv := interval("iv-1400", label, "14:00", "15:00", model.CertaintyDefinite)
	h := newHarness(t, now, defaultProfile(), scheduledSnapshot(label, now, iv))
	h.state.last = now.Add(-time.Minute)

	h.run(t)

	if restorations := h.store.byKind(alert.KindRestoration); len(restorations) != 0 {
		t.Fatalf("restorations = %d, want 0 outside the relevance window", len(restorations))
	}
}

func TestRestorationDisabled(t *testing.T) {
	now := at(t, "2026-11-17", "15:05")
	label := "2026-11-17"
	iv := interval("iv-1400", label, "14:00", "15:00", model.CertaintyDefinite)
	profile := defaultProfile()
	profile.Settings.Restoration = false
	h := newHarness(t, now, profile, scheduledSnapshot(label, now, iv))
	h.state.last = at(t, "2026-11-17", "15:04")

	h.run(t)

	if restorations := h.store.byKind(alert.KindRestoration); len(restorations) != 0 {
		t.Fatalf("restorations = %d, want 0 when disabled", len(restorations))
	}
}

// restorationLine runs one evaluation and returns the single restoration
// text it enqueued.
func restorationLine(t *testing.T, h *harness) string {
	t.Helper()
	h.run(t)
	restorations := h.store.byKind(alert.KindRestoration)
	if len(restorations) != 1 {
		t.Fatalf("restorations = %d, want 1", len(restorations))
	}
	return decode(t, restorations[0]).Text
}

// observedRestorationHarness starts the evaluator before the end with usable
// data, then supplies the test's evaluation-time publications after the end.
func observedRestorationHarness(t *testing.T, end, now time.Time, snapshots ...model.Snapshot) *harness {
	t.Helper()
	before := end.Add(-30 * time.Second)
	initial := append([]model.Snapshot(nil), snapshots...)
	for i := range initial {
		initial[i].Provenance.FetchedAt = before
		initial[i].Provenance.FirstObservedAt = before
		if initial[i].Provenance.HasPublishedAt {
			initial[i].Provenance.PublishedAt = before.Add(-time.Minute)
		}
	}
	h := newHarness(t, before, defaultProfile(), initial...)
	h.run(t)
	h.schedules.snapshots = make(map[model.QueueKey][]model.Snapshot)
	for _, snapshot := range snapshots {
		h.schedules.snapshots[snapshot.Queue] = append(h.schedules.snapshots[snapshot.Queue], snapshot)
	}
	h.clock.Set(now)
	return h
}

// TestRestorationLineUsesEvaluationSnapshot covers change task 1.1: the
// restoration line is derived from the same resolved view, with an unavailable
// today always winning over any current pointer and green requiring fresh
// previous-day coverage.
func TestRestorationLineUsesEvaluationSnapshot(t *testing.T) {
	const label = "2026-11-17"
	now := at(t, label, "15:00").Add(30 * time.Second)
	previousLabel := kyivDay(t, now, -1)
	ended := interval("iv-ended", label, "14:00", "15:00", model.CertaintyDefinite)
	current := interval("iv-current", label, "15:00", "16:00", model.CertaintyDefinite)
	possibleCurrent := interval("iv-possible-current", label, "14:30", "16:00", model.CertaintyPossible)
	stalePrevious := scheduledSnapshot(previousLabel, now, interval("iv-previous", previousLabel, "10:00", "11:00", model.CertaintyDefinite))
	stalePrevious.Stale = true

	cases := []struct {
		name      string
		now       time.Time
		snapshots []model.Snapshot
		want      string
	}{
		{
			name:      "clear with previous coverage",
			snapshots: []model.Snapshot{scheduledSnapshot(label, now, ended), emptySnapshot(previousLabel, now)},
			want:      "🟢",
		},
		{
			name:      "definite interval still current",
			snapshots: []model.Snapshot{scheduledSnapshot(label, now, ended, current), emptySnapshot(previousLabel, now)},
			want:      "🔴",
		},
		{
			name:      "possible interval only current",
			snapshots: []model.Snapshot{scheduledSnapshot(label, now, ended, possibleCurrent), emptySnapshot(previousLabel, now)},
			want:      "🟡",
		},
		{
			name:      "definite and possible overlap",
			snapshots: []model.Snapshot{scheduledSnapshot(label, now, ended, current, possibleCurrent), emptySnapshot(previousLabel, now)},
			want:      "🔴",
		},
		{
			name:      "previous day uncovered",
			snapshots: []model.Snapshot{scheduledSnapshot(label, now, ended)},
			want:      "Немає даних",
		},
		{
			name:      "previous day unpublished",
			snapshots: []model.Snapshot{scheduledSnapshot(label, now, ended), unpublishedSnapshot(previousLabel, now)},
			want:      "Немає даних",
		},
		{
			name:      "previous day stale",
			snapshots: []model.Snapshot{scheduledSnapshot(label, now, ended), stalePrevious},
			want:      "Немає даних",
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			h := observedRestorationHarness(t, ended.End, now, testCase.snapshots...)
			want := restorationText("17.11.2026", "14:00–15:00", "14:59")
			if got := restorationLine(t, h); got != want {
				t.Fatalf("restoration text = %q, want %q", got, want)
			}
		})
	}
}

// TestRestorationAcrossMidnight covers change task 1.1 for the midnight-spanning
// case: the ended interval is labelled yesterday and the state still comes from
// the same view. An unavailable today keeps «Немає даних» even while the
// previous day carries a current pointer.
func TestRestorationAcrossMidnight(t *testing.T) {
	now := at(t, "2026-11-18", "00:20").Add(30 * time.Second)
	previousLabel := "2026-11-17"
	today := "2026-11-18"
	ended := model.Interval{
		ID: "iv-midnight-ended", Queue: testQueue, DateLabel: previousLabel,
		Start: at(t, previousLabel, "23:00"), End: at(t, today, "00:20"),
		Certainty: model.CertaintyDefinite,
	}
	ongoing := model.Interval{
		ID: "iv-midnight-current", Queue: testQueue, DateLabel: previousLabel,
		Start: at(t, previousLabel, "23:30"), End: at(t, today, "01:00"),
		Certainty: model.CertaintyDefinite,
	}

	t.Run("clear after midnight", func(t *testing.T) {
		h := observedRestorationHarness(t, ended.End, now,
			scheduledSnapshot(previousLabel, now, ended),
			emptySnapshot(today, now),
		)
		want := restorationText("17.11.2026", "23:00–00:20", "00:19")
		if got := restorationLine(t, h); got != want {
			t.Fatalf("restoration text = %q, want %q", got, want)
		}
	})

	t.Run("unavailable today with a previous current pointer", func(t *testing.T) {
		h := observedRestorationHarness(t, ended.End, now,
			scheduledSnapshot(previousLabel, now, ended, ongoing),
			unpublishedSnapshot(today, now),
		)
		want := restorationText("17.11.2026", "23:00–00:20", "00:19")
		if got := restorationLine(t, h); got != want {
			t.Fatalf("restoration text = %q, want %q", got, want)
		}
	})
}

// TestRestorationTextIsFrozenAtEnqueue covers change task 1.3: the single-line
// text, dedup key, relevance window, and expiry are fixed when the intent is
// enqueued, so a later evaluation with a different state neither rewrites the
// queued text nor creates a second restoration for the same ended interval.
func TestRestorationTextIsFrozenAtEnqueue(t *testing.T) {
	const label = "2026-11-17"
	end := at(t, label, "15:00")
	now := at(t, label, "15:05")
	previousLabel := kyivDay(t, now, -1)
	ended := interval("iv-ended", label, "14:00", "15:00", model.CertaintyDefinite)
	current := interval("iv-current", label, "15:00", "16:00", model.CertaintyDefinite)
	h := observedRestorationHarness(t, end, now,
		scheduledSnapshot(label, now, ended),
		emptySnapshot(previousLabel, now),
	)

	h.run(t)
	before := h.store.byKind(alert.KindRestoration)
	if len(before) != 1 {
		t.Fatalf("restorations = %d, want 1", len(before))
	}
	queued := before[0]
	queuedPayload := decode(t, queued)
	if want := restorationText("17.11.2026", "14:00–15:00", "15:04"); queuedPayload.Text != want {
		t.Fatalf("queued text = %q, want %q", queuedPayload.Text, want)
	}
	insertedRestorations := 0
	for _, intent := range h.store.inserted {
		if intent.Kind == alert.KindRestoration {
			insertedRestorations++
		}
	}

	// A later evaluation sees a definite interval covering now, which would
	// evaluate to 🔴 if the transition were recomputed.
	later := now.Add(time.Minute)
	h.clock.Set(later)
	h.schedules.snapshots[testQueue] = append(h.schedules.snapshots[testQueue],
		scheduledSnapshot(label, later, ended, current))
	h.run(t)

	after := h.store.byKind(alert.KindRestoration)
	if len(after) != 1 {
		t.Fatalf("restorations after a later evaluation = %d, want 1", len(after))
	}
	if after[0].DedupKey != queued.DedupKey {
		t.Errorf("dedup key = %q, want %q", after[0].DedupKey, queued.DedupKey)
	}
	if !after[0].NotBefore.Equal(queued.NotBefore) {
		t.Errorf("not_before = %s, want %s", after[0].NotBefore, queued.NotBefore)
	}
	if !after[0].ExpiresAt.Equal(queued.ExpiresAt) {
		t.Errorf("expires_at = %s, want %s", after[0].ExpiresAt, queued.ExpiresAt)
	}
	if after[0].PayloadHash != queued.PayloadHash {
		t.Errorf("payload hash = %q, want %q", after[0].PayloadHash, queued.PayloadHash)
	}
	afterPayload := decode(t, after[0])
	if afterPayload.Text != queuedPayload.Text {
		t.Errorf("queued text was rewritten: got %q, want %q", afterPayload.Text, queuedPayload.Text)
	}
	reinserted := 0
	for _, intent := range h.store.inserted {
		if intent.Kind == alert.KindRestoration {
			reinserted++
		}
	}
	if reinserted != insertedRestorations {
		t.Errorf("restoration inserts = %d, want %d", reinserted, insertedRestorations)
	}
}

// TestEvaluatorFootersUseGeneratingPublication covers change task 1.2 at the
// evaluator boundary: each alert kind freezes the footer from the publication
// time of the snapshot or journaled revision that supplied its content, while
// the evaluation clock is deliberately different. Unknown publication times
// produce no footer.
func TestEvaluatorFootersUseGeneratingPublication(t *testing.T) {
	const label = "2026-11-17"
	const footer = "\n\nОновлено: 09:59"
	fetched := at(t, label, "10:00")
	olderFetched := at(t, label, "09:00")

	cases := []struct {
		name   string
		setup  func(t *testing.T) (*harness, alert.Kind)
		header string
	}{
		{
			name: "prewarning",
			setup: func(t *testing.T) (*harness, alert.Kind) {
				now := at(t, label, "13:45")
				iv := interval("iv-1400", label, "14:00", "15:00", model.CertaintyDefinite)
				return newHarness(t, now, defaultProfile(), scheduledSnapshot(label, fetched, iv)), alert.KindPrewarning
			},
			header: "🔔 Наближається відключення",
		},
		{
			name: "late warning",
			setup: func(t *testing.T) (*harness, alert.Kind) {
				now := at(t, label, "14:05")
				iv := interval("iv-1400", label, "14:00", "15:00", model.CertaintyDefinite)
				return newHarness(t, now, defaultProfile(), scheduledSnapshot(label, fetched, iv)), alert.KindLateWarning
			},
			header: "🔔 Наближається відключення",
		},
		{
			name: "start after prewarning",
			setup: func(t *testing.T) (*harness, alert.Kind) {
				start := at(t, label, "14:00")
				iv := interval("iv-1400", label, "14:00", "15:00", model.CertaintyDefinite)
				h := newHarness(t, start.Add(-15*time.Minute), defaultProfile(), scheduledSnapshot(label, fetched, iv))
				h.run(t)
				h.clock.Set(start)
				return h, alert.KindStart
			},
			header: "🔴 Почалося відключення за графіком",
		},
		{
			name: "change",
			setup: func(t *testing.T) (*harness, alert.Kind) {
				now := at(t, label, "14:10")
				previous := scheduledSnapshot(label, olderFetched, interval("iv-1400", label, "14:00", "15:00", model.CertaintyDefinite))
				current := scheduledSnapshot(label, fetched, interval("iv-1400", label, "14:00", "16:00", model.CertaintyDefinite))
				return newHarness(t, now, defaultProfile(), previous, current), alert.KindChange
			},
			header: "🔁 Змінено час відключення",
		},
		{
			name: "cancellation",
			setup: func(t *testing.T) (*harness, alert.Kind) {
				now := at(t, label, "13:46")
				previous := scheduledSnapshot(label, olderFetched, interval("iv-1400", label, "14:00", "15:00", model.CertaintyDefinite))
				current := emptySnapshot(label, fetched)
				current.Provenance.PublishedAt = fetched.Add(-time.Minute)
				current.Provenance.HasPublishedAt = true
				return newHarness(t, now, defaultProfile(), previous, current), alert.KindCancellation
			},
			header: "🚫 Скасовано відключення",
		},
		{
			name: "restoration",
			setup: func(t *testing.T) (*harness, alert.Kind) {
				iv := interval("iv-1400", label, "14:00", "15:00", model.CertaintyDefinite)
				h := newHarness(t, iv.End.Add(-30*time.Second), defaultProfile(), scheduledSnapshot(label, fetched, iv))
				h.run(t)
				h.clock.Set(iv.End.Add(30 * time.Second))
				return h, alert.KindRestoration
			},
			header: "⏱️ Відключення за графіком завершилося",
		},
		{
			name: "tomorrow publication",
			setup: func(t *testing.T) (*harness, alert.Kind) {
				now := at(t, label, "20:00")
				tomorrow := kyivDay(t, now, 1)
				snapshot := scheduledSnapshot(tomorrow, fetched, interval("iv-tomorrow", tomorrow, "14:00", "15:00", model.CertaintyDefinite))
				return newHarness(t, now, defaultProfile(), snapshot), alert.KindTomorrowPublication
			},
			header: "📅 Опубліковано графік на завтра",
		},
		{
			name: "tomorrow revision",
			setup: func(t *testing.T) (*harness, alert.Kind) {
				now := at(t, label, "20:00")
				tomorrow := kyivDay(t, now, 1)
				previous := scheduledSnapshot(tomorrow, olderFetched, interval("iv-tomorrow", tomorrow, "14:00", "15:00", model.CertaintyDefinite))
				current := scheduledSnapshot(tomorrow, fetched, interval("iv-tomorrow", tomorrow, "16:00", "17:00", model.CertaintyDefinite))
				current.Provenance.Digest = "digest-tomorrow-revision"
				return newHarness(t, now, defaultProfile(), previous, current), alert.KindTomorrowRevision
			},
			header: "📅 Змінено графік на завтра",
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			h, kind := testCase.setup(t)
			h.run(t)
			matches := h.store.byKind(kind)
			if len(matches) != 1 {
				t.Fatalf("%s intents = %d, want 1", kind, len(matches))
			}
			text := decode(t, matches[0]).Text
			if !strings.HasPrefix(text, "<b>"+testCase.header+"</b>") {
				t.Fatalf("text headline = %q, want %q", text, testCase.header)
			}
			if !strings.HasSuffix(text, footer) {
				t.Fatalf("text does not end with publication footer %q:\n%s", footer, text)
			}
			if strings.Contains(text, "13:45") || strings.Contains(text, "14:10") || strings.Contains(text, "20:00") {
				t.Fatalf("footer took the evaluation clock:\n%s", text)
			}
		})
	}
}

func TestTomorrowRevisionIgnoresEarlierSemanticReservation(t *testing.T) {
	now := at(t, "2026-11-17", "20:00")
	tomorrow := kyivDay(t, now, 1)
	previous := scheduledSnapshot(tomorrow, now.Add(-time.Hour), interval("old", tomorrow, "14:00", "15:00", model.CertaintyDefinite))
	current := scheduledSnapshot(tomorrow, now.Add(-time.Minute), interval("new", tomorrow, "16:00", "17:00", model.CertaintyDefinite))
	current.Provenance.Digest = "revision-two"
	h := newHarness(t, now, defaultProfile(), previous, current)
	oldPayload := alert.Payload{
		Region: testRegion, Operator: testOperator, Queue: testQueue, DateLabel: tomorrow,
	}
	subject, err := alert.EventSubject(alert.KindTomorrowRevision, oldPayload)
	if err != nil {
		t.Fatal(err)
	}
	if h.store.reserved == nil {
		h.store.reserved = make(map[string]bool)
	}
	h.store.reserved[string(alert.KindTomorrowRevision)+"|"+subject] = true
	h.run(t)
	if got := h.store.byKind(alert.KindTomorrowRevision); len(got) != 1 {
		t.Fatalf("tomorrow revisions = %d, want later revision despite earlier accepted/uncertain reservation", len(got))
	}
}

func TestQuietPrewindowCarriesDateLabelAndWindowIdentity(t *testing.T) {
	now := at(t, "2026-11-17", "21:55")
	profile := defaultProfile()
	profile.Settings.Quiet = &alert.QuietWindow{StartMinute: 22 * 60, EndMinute: 6 * 60}
	h := newHarness(t, now, profile, emptySnapshot("2026-11-17", now))
	views := &recordingBoundaryViews{}
	h.evaluator.SetBoundaryMaterializer(views)
	h.run(t)
	wantStart := at(t, "2026-11-17", "22:00")
	wantEnd := at(t, "2026-11-18", "06:00")
	if len(views.views) != 1 {
		t.Fatalf("boundary views = %d, want tomorrow only", len(views.views))
	}
	view := views.views[0]
	if view.Profile.ID != profile.ID || !view.Start.Equal(wantStart) || !view.End.Equal(wantEnd) || !view.Pre ||
		view.DateLabel != "2026-11-18" || !view.Tomorrow {
		t.Errorf("boundary view = %+v, want tomorrow and occurrence identity", view)
	}
}

func TestPostQuietSuppressesStaleWarningBeyondSummaryGrace(t *testing.T) {
	now := at(t, "2026-11-17", "08:20")
	profile := defaultProfile()
	profile.Settings.Quiet = &alert.QuietWindow{StartMinute: 22 * 60, EndMinute: 8 * 60}
	profile.Settings.Lead = 150 * time.Minute
	snapshot := scheduledSnapshot("2026-11-17", now, interval("stale", "2026-11-17", "08:30", "09:30", model.CertaintyDefinite))
	h := newHarness(t, now, profile, snapshot)
	h.run(t)
	if got := h.store.byKind(alert.KindPrewarning); len(got) != 0 {
		t.Fatalf("post-quiet stale warnings = %d, want none", len(got))
	}
}

func TestPostQuietSuppressesLateWarningButNotFreshStart(t *testing.T) {
	now := at(t, "2026-11-17", "08:10")
	profile := defaultProfile()
	profile.Settings.Quiet = &alert.QuietWindow{StartMinute: 22 * 60, EndMinute: 8 * 60}
	snapshot := scheduledSnapshot("2026-11-17", now,
		interval("stale", "2026-11-17", "07:30", "09:30", model.CertaintyDefinite),
		interval("fresh", "2026-11-17", "08:00", "09:30", model.CertaintyDefinite))
	h := newHarness(t, now, profile, snapshot)
	h.run(t)
	if got := h.store.byKind(alert.KindLateWarning); len(got) != 0 {
		t.Fatalf("late warnings = %+v, want none", got)
	}
	got := h.store.byKind(alert.KindStart)
	if len(got) != 1 || decode(t, got[0]).Primary.ID != "fresh" {
		t.Fatalf("start alerts = %+v, want only the fresh interval", got)
	}
}

func TestRestartAfterEndDoesNotGenerateRestoration(t *testing.T) {
	now := at(t, "2026-11-17", "21:00").Add(20 * time.Second)
	profile := defaultProfile()
	snapshot := scheduledSnapshot("2026-11-17", now.Add(-time.Hour),
		interval("ended", "2026-11-17", "20:00", "21:00", model.CertaintyDefinite))
	h := newHarness(t, now, profile, snapshot)
	h.state.last = now.Add(-time.Minute)
	h.run(t)
	if got := h.store.byKind(alert.KindRestoration); len(got) != 0 {
		t.Fatalf("retrospective restorations = %d, want none", len(got))
	}
}

func TestRestorationRequiresUsableCoverageBeforeEnd(t *testing.T) {
	before := at(t, "2026-11-17", "20:59")
	profile := defaultProfile()
	snapshot := scheduledSnapshot("2026-11-17", before,
		interval("ended", "2026-11-17", "20:00", "21:00", model.CertaintyDefinite))
	unusable := snapshot
	unusable.State = model.StateUnknown
	unusable.Intervals = nil
	h := newHarness(t, before, profile, unusable)
	h.run(t)
	h.schedules.snapshots[testQueue] = []model.Snapshot{snapshot}
	h.clock.Set(before.Add(2 * time.Minute))
	h.run(t)
	if got := h.store.byKind(alert.KindRestoration); len(got) != 0 {
		t.Fatalf("restorations after unusable coverage = %d, want none", len(got))
	}
}

func TestPostQuietSuppressesEndObservedDuringQuiet(t *testing.T) {
	before := at(t, "2026-11-17", "07:58").Add(30 * time.Second)
	profile := defaultProfile()
	profile.Settings.Quiet = &alert.QuietWindow{StartMinute: 22 * 60, EndMinute: 8 * 60}
	snapshot := scheduledSnapshot("2026-11-17", before,
		interval("ended", "2026-11-17", "07:00", "07:59", model.CertaintyDefinite))
	h := newHarness(t, before, profile, snapshot)
	h.run(t)
	h.clock.Set(at(t, "2026-11-17", "08:00"))
	h.run(t)
	if got := h.store.byKind(alert.KindRestoration); len(got) != 0 {
		t.Fatalf("post-quiet restorations = %d, want none", len(got))
	}
}

func TestPostQuietSuppressesSnapshotCancellationObservedDuringQuiet(t *testing.T) {
	now := at(t, "2026-11-17", "08:05")
	profile := defaultProfile()
	profile.Settings.Quiet = &alert.QuietWindow{StartMinute: 22 * 60, EndMinute: 8 * 60}
	old := scheduledSnapshot("2026-11-17", at(t, "2026-11-17", "07:00"),
		interval("removed", "2026-11-17", "08:00", "09:00", model.CertaintyDefinite))
	current := emptySnapshot("2026-11-17", at(t, "2026-11-17", "07:45"))
	h := newHarness(t, now, profile, old, current)
	h.run(t)
	if got := h.store.byKind(alert.KindCancellation); len(got) != 0 {
		t.Fatalf("post-quiet cancellations = %d, want none", len(got))
	}
}

func TestObservedEndCanRetryAfterInsertFailure(t *testing.T) {
	before := at(t, "2026-11-17", "20:59").Add(30 * time.Second)
	profile := defaultProfile()
	profile.Settings.PreWarning = false
	profile.Settings.Start = false
	snapshot := scheduledSnapshot("2026-11-17", before,
		interval("ended", "2026-11-17", "20:00", "21:00", model.CertaintyDefinite))
	h := newHarness(t, before, profile, snapshot)
	h.run(t)
	h.clock.Set(at(t, "2026-11-17", "21:00").Add(10 * time.Second))
	h.store.insertError = errors.New("temporary insert failure")
	if _, err := h.evaluator.Run(context.Background()); err == nil {
		t.Fatal("expected insertion failure")
	}
	h.store.insertError = nil
	h.clock.Set(at(t, "2026-11-17", "21:00").Add(30 * time.Second))
	h.run(t)
	if got := h.store.byKind(alert.KindRestoration); len(got) != 1 {
		t.Fatalf("restorations after retry = %d, want one", len(got))
	}
}

type recordingBoundaryViews struct {
	views []alert.BoundaryView
}

func (r *recordingBoundaryViews) Materialize(_ context.Context, view alert.BoundaryView) error {
	r.views = append(r.views, view)
	return nil
}

func TestQuietPrewindowNeverSubstitutesTodayForUnavailableTomorrow(t *testing.T) {
	now := at(t, "2026-11-17", "21:55")
	profile := defaultProfile()
	profile.Settings.Quiet = &alert.QuietWindow{StartMinute: 22 * 60, EndMinute: 8 * 60}
	h := newHarness(t, now, profile, emptySnapshot("2026-11-17", now), unpublishedSnapshot("2026-11-18", now))
	views := &recordingBoundaryViews{}
	h.evaluator.SetBoundaryMaterializer(views)
	h.run(t)
	if len(views.views) != 1 || views.views[0].DateLabel != "2026-11-18" || !views.views[0].Tomorrow || !views.views[0].Pre {
		t.Fatalf("boundary views = %+v, want only the tomorrow opportunity", views.views)
	}
}

func TestPostQuietBoundaryKeepsDayViewAndProfileGates(t *testing.T) {
	tests := []struct {
		name string
		time string
		edit func(*alert.Profile)
		want bool
	}{
		{name: "window end", time: "08:00", want: true},
		{name: "within grace", time: "08:10", want: true},
		{name: "during quiet", time: "07:59"},
		{name: "after grace", time: "08:16"},
		{name: "notifications disabled", time: "08:00", edit: func(p *alert.Profile) { p.NotificationsEnabled = false }},
		{name: "paused", time: "08:00", edit: func(p *alert.Profile) { p.Pause.Active = true }},
		{name: "deletion requested", time: "08:00", edit: func(p *alert.Profile) { p.DeletionRequested = true }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			now := at(t, "2026-11-17", tt.time)
			profile := defaultProfile()
			profile.Settings.Quiet = &alert.QuietWindow{StartMinute: 22 * 60, EndMinute: 8 * 60}
			if tt.edit != nil {
				tt.edit(&profile)
			}
			h := newHarness(t, now, profile, emptySnapshot("2026-11-17", now))
			views := &recordingBoundaryViews{}
			h.evaluator.SetBoundaryMaterializer(views)
			h.run(t)
			if !tt.want {
				if len(views.views) != 0 {
					t.Fatalf("boundary views = %+v, want none", views.views)
				}
				return
			}
			if len(views.views) != 1 {
				t.Fatalf("boundary views = %+v, want one day view", views.views)
			}
			view := views.views[0]
			if view.DateLabel != "2026-11-17" || view.Pre || view.Tomorrow ||
				view.Profile.ID != profile.ID || !view.Start.Equal(at(t, "2026-11-16", "22:00")) ||
				!view.End.Equal(at(t, "2026-11-17", "08:00")) {
				t.Errorf("boundary view = %+v, want current day and quiet occurrence", view)
			}
		})
	}
}

func TestFutureStartAfterSuppressedQuietWarning(t *testing.T) {
	now := at(t, "2026-11-17", "08:00")
	profile := defaultProfile()
	profile.Settings.Quiet = &alert.QuietWindow{StartMinute: 22 * 60, EndMinute: 8 * 60}
	profile.Settings.Lead = 15 * time.Minute
	snapshot := scheduledSnapshot("2026-11-17", now,
		interval("fresh-start", "2026-11-17", "08:00", "09:00", model.CertaintyDefinite))
	h := newHarness(t, now, profile, snapshot)
	h.run(t)
	if got := h.store.byKind(alert.KindStart); len(got) != 1 {
		t.Fatalf("start alerts = %d, want one after quiet-suppressed warning", len(got))
	}
	if got := h.store.byKind(alert.KindLateWarning); len(got) != 0 {
		t.Fatalf("late warnings = %d, want none for the fresh start", len(got))
	}
}

func TestEvaluatorDoesNotGenerateLegacyQuietSummaries(t *testing.T) {
	now := at(t, "2026-11-17", "21:55")
	profile := defaultProfile()
	profile.Settings.Quiet = &alert.QuietWindow{StartMinute: 22 * 60, EndMinute: 8 * 60}
	snapshot := scheduledSnapshot("2026-11-17", now,
		interval("overnight", "2026-11-17", "23:00", "23:30", model.CertaintyDefinite))
	h := newHarness(t, now, profile, snapshot)
	h.run(t)
	if got := h.store.byKind(alert.KindQuietPrewindow); len(got) != 0 {
		t.Fatalf("legacy quiet summaries = %d, want none", len(got))
	}
}

func TestEvaluatorTargetsOnlyObservedEnabledFutureEnds(t *testing.T) {
	now := at(t, "2026-11-17", "20:59")
	profile := defaultProfile()
	snapshot := scheduledSnapshot("2026-11-17", now,
		interval("known", "2026-11-17", "20:00", "21:00", model.CertaintyDefinite))
	h := newHarness(t, now, profile, snapshot)
	if got := h.evaluator.NextScheduledEnd(); !got.IsZero() {
		t.Fatalf("end before observation = %s", got)
	}
	h.run(t)
	if got, want := h.evaluator.NextScheduledEnd(), at(t, "2026-11-17", "21:00"); !got.Equal(want) {
		t.Fatalf("next observed end = %s, want %s", got, want)
	}
	h.profiles.profiles[0].Settings.Restoration = false
	h.run(t)
	if got := h.evaluator.NextScheduledEnd(); !got.IsZero() {
		t.Fatalf("disabled end wake = %s", got)
	}
}

func TestTargetedEndClearedWhenProfileDisappears(t *testing.T) {
	now := at(t, "2026-11-17", "20:59")
	snapshot := scheduledSnapshot("2026-11-17", now,
		interval("known", "2026-11-17", "20:00", "21:00", model.CertaintyDefinite))
	h := newHarness(t, now, defaultProfile(), snapshot)
	h.run(t)
	h.profiles.profiles = nil
	h.run(t)
	if got := h.evaluator.NextScheduledEnd(); !got.IsZero() {
		t.Fatalf("deleted profile retained targeted wake %s", got)
	}
}

func TestEndCoverageIsNotRestoredAcrossUnusableEvaluationError(t *testing.T) {
	before := at(t, "2026-11-17", "20:59").Add(30 * time.Second)
	profile := defaultProfile()
	profile.Settings.PreWarning = false
	profile.Settings.Start = false
	old := scheduledSnapshot("2026-11-17", before, interval("ended", "2026-11-17", "20:00", "21:00", model.CertaintyDefinite))
	h := newHarness(t, before, profile, old)
	h.run(t)
	h.clock.Set(at(t, "2026-11-17", "21:00").Add(10 * time.Second))
	h.profiles.profiles[0].Settings.PreWarning = true
	replacement := scheduledSnapshot("2026-11-17", h.clock.Now(), interval("new", "2026-11-17", "21:10", "22:00", model.CertaintyDefinite))
	h.schedules.snapshots[testQueue] = []model.Snapshot{replacement}
	h.store.insertError = errors.New("temporary failure")
	if _, err := h.evaluator.Run(context.Background()); err == nil {
		t.Fatal("expected insert failure")
	}
	h.store.insertError = nil
	h.profiles.profiles[0].Settings.PreWarning = false
	h.schedules.snapshots[testQueue] = []model.Snapshot{old}
	h.clock.Set(at(t, "2026-11-17", "21:00").Add(30 * time.Second))
	h.run(t)
	if got := h.store.byKind(alert.KindRestoration); len(got) != 0 {
		t.Fatalf("restorations across lost coverage = %d, want none", len(got))
	}
}
