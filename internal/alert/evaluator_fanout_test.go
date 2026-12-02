package alert_test

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/schedule/model"
)

const (
	fanoutHomeRegion   model.RegionID   = "mykolaiv"
	fanoutWorkRegion   model.RegionID   = "kyiv"
	fanoutHomeOperator model.OperatorID = "obl"
	fanoutWorkOperator model.OperatorID = "kyivobl"
)

// fanoutSnapshot builds a published snapshot for one profile scope. Both test
// profiles share a queue but differ in region and operator, which is how one
// publication stream exposes sibling scopes to the evaluator.
func fanoutSnapshot(t *testing.T, label string, fetched time.Time, region model.RegionID, operator model.OperatorID, intervals ...model.Interval) model.Snapshot {
	t.Helper()
	return model.Snapshot{
		ID:        string(region) + "-" + label,
		Source:    testSource,
		Region:    region,
		Operator:  operator,
		Queue:     testQueue,
		DateLabel: label,
		State:     model.StateScheduled,
		Intervals: intervals,
		Provenance: model.Provenance{
			Source:          string(testSource),
			PayloadVersion:  "ranok-v1",
			Digest:          "digest-" + string(region) + "-" + label,
			FetchedAt:       fetched,
			FirstObservedAt: fetched,
			PublishedAt:     fetched.Add(-time.Minute),
			HasPublishedAt:  true,
		},
	}
}

// fanoutProfiles returns two profiles of one member with distinct scopes. Both
// share the member-level alert settings, mirroring the shared write path that
// keeps every active profile row equal.
func fanoutProfiles(settings alert.Settings) (home, work alert.Profile) {
	home = defaultProfile()
	home.ID = "profile-home"
	home.Region = fanoutHomeRegion
	home.Operator = fanoutHomeOperator
	home.Settings = settings

	work = defaultProfile()
	work.ID = "profile-work"
	work.Region = fanoutWorkRegion
	work.Operator = fanoutWorkOperator
	work.Settings = settings
	return home, work
}

func sharedFanoutSettings() alert.Settings {
	return alert.Settings{
		Lead:                5 * time.Minute,
		PreWarning:          true,
		Start:               true,
		Change:              true,
		Cancellation:        true,
		Restoration:         true,
		TomorrowPublication: true,
		TomorrowRevision:    true,
	}
}

// TestEvaluatorEvaluatesEveryUnsilencedProfileWithSharedLead proves the
// evaluator fans out over both non-silenced profiles of one member, applies the
// shared pre-warning lead to each, and keeps their intent identities and scopes
// separate. The 5-minute lead is deliberately shorter than the evaluator's
// 15-minute default so a profile that ignored the shared value would alert too
// early.
func TestEvaluatorEvaluatesEveryUnsilencedProfileWithSharedLead(t *testing.T) {
	now := at(t, "2026-11-17", "13:53")
	label := "2026-11-17"
	home, work := fanoutProfiles(sharedFanoutSettings())

	h := newHarness(t, now, home,
		fanoutSnapshot(t, label, now, home.Region, home.Operator, interval("home-1400", label, "14:00", "15:00", model.CertaintyDefinite)),
		fanoutSnapshot(t, label, now, work.Region, work.Operator, interval("work-1400", label, "14:00", "15:00", model.CertaintyDefinite)),
	)
	h.profiles.profiles = []alert.Profile{home, work}

	h.run(t)
	if got := h.store.pending(); len(got) != 0 {
		t.Fatalf("intents before the shared 5-minute lead = %d, want 0: %+v", len(got), got)
	}

	h.clock.Set(at(t, "2026-11-17", "13:56"))
	h.run(t)

	intents := h.store.byKind(alert.KindPrewarning)
	byProfile := make(map[string]alert.Intent, len(intents))
	for _, intent := range intents {
		byProfile[intent.ProfileID] = intent
	}
	for _, want := range []alert.Profile{home, work} {
		intent, ok := byProfile[want.ID]
		if !ok {
			t.Fatalf("profile %s did not receive its own prewarning: %+v", want.ID, intents)
		}
		if !strings.Contains(intent.DedupKey, "|"+want.ID+"|") {
			t.Fatalf("dedup key %q is not scoped to profile %s", intent.DedupKey, want.ID)
		}
		payload := decode(t, intent)
		if payload.Region != want.Region || payload.Operator != want.Operator {
			t.Fatalf("profile %s payload scope = %s/%s, want %s/%s", want.ID, payload.Region, payload.Operator, want.Region, want.Operator)
		}
	}
}

// TestEvaluatorFilteringLeavesSharedSourceSliceIntact proves scope filtering
// never compacts the ScheduleSource's slice in place. The fake source returns
// one slice for every profile of the queue, so an in-place filter for the first
// profile would corrupt the second profile's view of the same publication
// stream.
func TestEvaluatorFilteringLeavesSharedSourceSliceIntact(t *testing.T) {
	now := at(t, "2026-11-17", "13:56")
	label := "2026-11-17"
	settings := sharedFanoutSettings()
	settings.Lead = 15 * time.Minute
	home, work := fanoutProfiles(settings)

	h := newHarness(t, now, home,
		fanoutSnapshot(t, label, now, home.Region, home.Operator, interval("home-1400", label, "14:00", "15:00", model.CertaintyDefinite)),
		fanoutSnapshot(t, label, now, work.Region, work.Operator, interval("work-1400", label, "14:00", "15:00", model.CertaintyDefinite)),
	)
	h.profiles.profiles = []alert.Profile{home, work}

	shared := h.schedules.snapshots[testQueue]
	want := append([]model.Snapshot(nil), shared...)
	h.run(t)

	if !reflect.DeepEqual(h.schedules.snapshots[testQueue], want) {
		t.Fatalf("shared schedule slice mutated by filtering:\n got %+v\nwant %+v", h.schedules.snapshots[testQueue], want)
	}
}

// TestEvaluatorAppliesSharedAlertTogglesToEveryProfile proves the shared
// alert-category toggles reach each profile: disabling the pre-warning for both
// suppresses both, while the enabled start toggle still produces one alert per
// profile.
func TestEvaluatorAppliesSharedAlertTogglesToEveryProfile(t *testing.T) {
	now := at(t, "2026-11-17", "13:56")
	label := "2026-11-17"
	settings := sharedFanoutSettings()
	settings.PreWarning = false
	home, work := fanoutProfiles(settings)

	h := newHarness(t, now, home,
		fanoutSnapshot(t, label, now, home.Region, home.Operator, interval("home-1400", label, "14:00", "15:00", model.CertaintyDefinite)),
		fanoutSnapshot(t, label, now, work.Region, work.Operator, interval("work-1400", label, "14:00", "15:00", model.CertaintyDefinite)),
	)
	h.profiles.profiles = []alert.Profile{home, work}

	h.run(t)
	if got := h.store.pending(); len(got) != 0 {
		t.Fatalf("intents with the shared pre-warning toggle off = %d, want 0: %+v", len(got), got)
	}

	h.clock.Set(at(t, "2026-11-17", "14:01"))
	h.run(t)

	intents := h.store.byKind(alert.KindStart)
	if len(intents) != 2 {
		t.Fatalf("start alerts = %d, want one per non-silenced profile: %+v", len(intents), intents)
	}
	for _, intent := range intents {
		if intent.ProfileID != home.ID && intent.ProfileID != work.ID {
			t.Fatalf("start alert for unexpected profile %q", intent.ProfileID)
		}
	}
}

// TestEvaluatorSilencedProfileCancelsOnlyItsOwnPendingAlerts proves one
// silenced profile stops alerting and drops its queued work while the enabled
// sibling keeps its pending intent untouched.
func TestEvaluatorSilencedProfileCancelsOnlyItsOwnPendingAlerts(t *testing.T) {
	now := at(t, "2026-11-17", "13:50")
	label := "2026-11-17"
	settings := sharedFanoutSettings()
	settings.Lead = 15 * time.Minute
	home, work := fanoutProfiles(settings)

	h := newHarness(t, now, home,
		fanoutSnapshot(t, label, now, home.Region, home.Operator, interval("home-1400", label, "14:00", "15:00", model.CertaintyDefinite)),
		fanoutSnapshot(t, label, now, work.Region, work.Operator, interval("work-1400", label, "14:00", "15:00", model.CertaintyDefinite)),
	)
	h.profiles.profiles = []alert.Profile{home, work}

	h.run(t)
	if got := len(h.store.byKind(alert.KindPrewarning)); got != 2 {
		t.Fatalf("prewarnings = %d, want both profiles alerting first", got)
	}

	silenced := home
	// The production adapter maps a silent profile row to both flags: the
	// stored notifications_enabled=0 and Pause.Active.
	silenced.NotificationsEnabled = false
	silenced.Pause = alert.Pause{Active: true}
	h.profiles.profiles = []alert.Profile{silenced, work}
	h.clock.Set(at(t, "2026-11-17", "13:51"))
	h.run(t)

	pending := h.store.byKind(alert.KindPrewarning)
	if len(pending) != 1 || pending[0].ProfileID != work.ID {
		t.Fatalf("pending prewarnings after silencing Home = %+v, want only %s", pending, work.ID)
	}
	if len(h.store.cancelled) != 1 || !strings.Contains(h.store.cancelled[0], "|"+home.ID+"|") {
		t.Fatalf("cancelled keys = %v, want only the silenced profile's intent", h.store.cancelled)
	}
}

// TestEvaluatorSharedQuietWindowSuppressesEveryProfile proves the shared quiet
// window applies to both profiles: the window start cancels each profile's
// pending individual alert without touching the other slice of work.
func TestEvaluatorSharedQuietWindowSuppressesEveryProfile(t *testing.T) {
	now := at(t, "2026-11-17", "13:50")
	label := "2026-11-17"
	settings := sharedFanoutSettings()
	settings.Lead = 15 * time.Minute
	settings.Quiet = &alert.QuietWindow{StartMinute: 14 * 60, EndMinute: 15 * 60}
	home, work := fanoutProfiles(settings)

	h := newHarness(t, now, home,
		fanoutSnapshot(t, label, now, home.Region, home.Operator, interval("home-1400", label, "14:00", "15:00", model.CertaintyDefinite)),
		fanoutSnapshot(t, label, now, work.Region, work.Operator, interval("work-1400", label, "14:00", "15:00", model.CertaintyDefinite)),
	)
	h.profiles.profiles = []alert.Profile{home, work}

	h.run(t)
	if got := len(h.store.byKind(alert.KindPrewarning)); got != 2 {
		t.Fatalf("prewarnings = %d, want both profiles alerting before the shared quiet window", got)
	}

	h.clock.Set(at(t, "2026-11-17", "14:10"))
	h.run(t)

	if got := h.store.pending(); len(got) != 0 {
		t.Fatalf("pending individual alerts inside the shared quiet window = %+v, want none", got)
	}
	cancelled := strings.Join(h.store.cancelled, "\n")
	for _, want := range []alert.Profile{home, work} {
		if !strings.Contains(cancelled, "|"+want.ID+"|") {
			t.Fatalf("quiet window did not suppress profile %s: %v", want.ID, h.store.cancelled)
		}
	}
}

// TestEvaluatorIsolatesOneProfileEvaluationFailure proves a source failure for
// one profile is reported once with that profile's bounded identity while the
// sibling profile still evaluates and its own intent is persisted. Nothing here
// shares a transaction across profiles, so the failing loader cannot undo the
// successful sibling's work.
func TestEvaluatorIsolatesOneProfileEvaluationFailure(t *testing.T) {
	now := at(t, "2026-11-17", "13:56")
	label := "2026-11-17"
	workQueue := model.QueueKey("queue-work")
	home, work := fanoutProfiles(sharedFanoutSettings())
	work.Queue = workQueue

	homeSnapshot := fanoutSnapshot(t, label, now, home.Region, home.Operator,
		interval("home-1400", label, "14:00", "15:00", model.CertaintyDefinite))
	workSnapshot := fanoutSnapshot(t, label, now, work.Region, work.Operator,
		interval("work-1400", label, "14:00", "15:00", model.CertaintyDefinite))
	workSnapshot.Queue = workQueue

	h := newHarness(t, now, home, homeSnapshot, workSnapshot)
	h.profiles.profiles = []alert.Profile{home, work}
	h.schedules.queueErrs = map[model.QueueKey]error{workQueue: errors.New("work source unavailable")}

	_, err := h.evaluator.Run(context.Background())
	if err == nil {
		t.Fatal("run succeeded, want the work profile failure reported")
	}
	message := err.Error()
	if got := strings.Count(message, "alert: profile "); got != 1 {
		t.Fatalf("reported profile errors = %d in %q, want exactly 1", got, message)
	}
	if !strings.Contains(message, "profile-work") {
		t.Fatalf("error %q does not identify the failing profile", message)
	}
	if strings.Contains(message, "profile-home") {
		t.Fatalf("error %q blames the successful sibling", message)
	}

	intents := h.store.byKind(alert.KindPrewarning)
	if len(intents) != 1 || intents[0].ProfileID != home.ID {
		t.Fatalf("pending prewarnings = %+v, want only the home profile's", intents)
	}
	if len(h.state.recorded) != 1 {
		t.Fatalf("recorded evaluations = %d, want the run instant recorded once", len(h.state.recorded))
	}
}
