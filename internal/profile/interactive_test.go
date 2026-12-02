package profile_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"reflect"
	"testing"

	"energy-mk/internal/apperr"
	"energy-mk/internal/profile"
)

const (
	interactiveUserID   = 42
	interactiveDraftKey = "profile_setup:42"
)

type interactiveDraftRecord struct {
	Region   string `json:"region"`
	Operator string `json:"operator,omitempty"`
}

func interactiveStart(t *testing.T, service *profile.Service) {
	t.Helper()
	if _, err := service.Start(context.Background(), contact()); err != nil {
		t.Fatalf("start: %v", err)
	}
}

func interactiveApply(t *testing.T, service *profile.Service, change profile.InteractiveChange) profile.MenuView {
	t.Helper()
	view, err := service.ApplyInteractive(context.Background(), interactiveUserID, change)
	if err != nil {
		t.Fatalf("apply %s: %v", change.Kind, err)
	}
	return view
}

func menuProfileSilent(view profile.MenuView, name profile.Name) bool {
	for _, p := range view.Profiles {
		if p.Name == name {
			return p.Silent
		}
	}
	return false
}

func interactiveMenu(t *testing.T, service *profile.Service) profile.MenuView {
	t.Helper()
	view, err := service.MenuView(context.Background(), interactiveUserID)
	if err != nil {
		t.Fatalf("menu view: %v", err)
	}
	return view
}

func interactiveDraft(t *testing.T, db *sql.DB) (interactiveDraftRecord, bool) {
	t.Helper()
	var value string
	err := db.QueryRow(`SELECT value FROM settings WHERE key = ?`, interactiveDraftKey).Scan(&value)
	if errors.Is(err, sql.ErrNoRows) {
		return interactiveDraftRecord{}, false
	}
	if err != nil {
		t.Fatalf("load durable draft: %v", err)
	}
	var record interactiveDraftRecord
	if err := json.Unmarshal([]byte(value), &record); err != nil {
		t.Fatalf("decode durable draft %q: %v", value, err)
	}
	return record, true
}

func interactiveWriteDraft(t *testing.T, db *sql.DB, region, operator string) {
	t.Helper()
	payload, err := json.Marshal(interactiveDraftRecord{Region: region, Operator: operator})
	if err != nil {
		t.Fatalf("encode durable draft: %v", err)
	}
	_, err = db.Exec(`
INSERT INTO settings (key, value, updated_at) VALUES (?, ?, ?)
ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at`,
		interactiveDraftKey, string(payload), "2026-11-17T12:00:00Z")
	if err != nil {
		t.Fatalf("write durable draft: %v", err)
	}
}

func interactiveProfileCount(t *testing.T, db *sql.DB) int {
	t.Helper()
	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM profiles WHERE user_id = ?`, interactiveUserID).Scan(&count); err != nil {
		t.Fatalf("count profiles: %v", err)
	}
	return count
}

type interactiveSnapshot struct {
	Menu          profile.MenuView
	Draft         interactiveDraftRecord
	HasDraft      bool
	Profiles      int
	Active        profile.Profile
	ActiveMissing bool
}

func interactiveSnapshotOf(t *testing.T, service *profile.Service, db *sql.DB) interactiveSnapshot {
	t.Helper()
	snapshot := interactiveSnapshot{
		Menu:     interactiveMenu(t, service),
		Profiles: interactiveProfileCount(t, db),
	}
	snapshot.Draft, snapshot.HasDraft = interactiveDraft(t, db)
	active, err := service.ActiveProfile(context.Background(), interactiveUserID)
	switch {
	case err == nil:
		snapshot.Active = active
	case errors.Is(err, apperr.ErrNotFound):
		snapshot.ActiveMissing = true
	default:
		t.Fatalf("load active profile: %v", err)
	}
	return snapshot
}

func interactiveRequireValidation(t *testing.T, err error, field string, sentinel error) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected validation error for %s", field)
	}
	var validation *apperr.ValidationError
	if !errors.As(err, &validation) {
		t.Fatalf("error = %v, want *apperr.ValidationError", err)
	}
	if validation.Field != field {
		t.Fatalf("validation field = %q, want %q (error: %v)", validation.Field, field, err)
	}
	if sentinel != nil && !errors.Is(err, sentinel) {
		t.Fatalf("error = %v, want sentinel %v", err, sentinel)
	}
}

func TestApplyInteractiveStagesScopeWithoutActiveProfile(t *testing.T) {
	service, db := newService(t, profile.Options{Source: "ranok"})
	ctx := context.Background()
	interactiveStart(t, service)

	view := interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveRegion, Region: "mykolaiv"})
	if view.Step != profile.StepQueue {
		t.Fatalf("step = %q, want %q", view.Step, profile.StepQueue)
	}
	if view.Configured || view.Region != "" || view.Operator != "" || view.Queue != "" {
		t.Fatalf("staged region exposed an active scope: %+v", view)
	}
	if view.DraftRegion != "mykolaiv" || view.DraftOperator != "obl" {
		t.Fatalf("draft region/operator = %q/%q, want mykolaiv/obl", view.DraftRegion, view.DraftOperator)
	}
	draft, ok := interactiveDraft(t, db)
	if !ok || draft.Region != "mykolaiv" || draft.Operator != "obl" {
		t.Fatalf("durable draft = %+v present=%v, want mykolaiv/obl", draft, ok)
	}
	if count := interactiveProfileCount(t, db); count != 0 {
		t.Fatalf("profiles = %d, want none before a queue is confirmed", count)
	}
	if _, err := service.ActiveProfile(ctx, interactiveUserID); !errors.Is(err, apperr.ErrNotFound) {
		t.Fatalf("active profile error = %v, want not found", err)
	}

	view = interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveRegion, Region: "dnipro"})
	if view.Step != profile.StepOperator {
		t.Fatalf("step = %q, want %q for a multi-operator region", view.Step, profile.StepOperator)
	}
	if view.DraftRegion != "dnipro" || view.DraftOperator != "" {
		t.Fatalf("draft region/operator = %q/%q, want dnipro with no operator", view.DraftRegion, view.DraftOperator)
	}
	if len(view.Operators) != 2 {
		t.Fatalf("operators = %d, want 2", len(view.Operators))
	}
	draft, ok = interactiveDraft(t, db)
	if !ok || draft.Region != "dnipro" || draft.Operator != "" {
		t.Fatalf("durable draft = %+v present=%v, want dnipro without operator", draft, ok)
	}
	if count := interactiveProfileCount(t, db); count != 0 {
		t.Fatalf("profiles = %d, want none", count)
	}

	view = interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveOperator, Operator: "tsek"})
	if view.Step != profile.StepQueue {
		t.Fatalf("step = %q, want %q", view.Step, profile.StepQueue)
	}
	if view.DraftRegion != "dnipro" || view.DraftOperator != "tsek" {
		t.Fatalf("draft region/operator = %q/%q, want dnipro/tsek", view.DraftRegion, view.DraftOperator)
	}
	if len(view.Queues) != 1 || view.Queues[0].Key != "1.1" {
		t.Fatalf("queues = %+v, want the single TSEK mapping", view.Queues)
	}
	draft, ok = interactiveDraft(t, db)
	if !ok || draft.Region != "dnipro" || draft.Operator != "tsek" {
		t.Fatalf("durable draft = %+v present=%v, want dnipro/tsek", draft, ok)
	}
	if count := interactiveProfileCount(t, db); count != 0 {
		t.Fatalf("profiles = %d, want none before the queue is confirmed", count)
	}
}

func TestApplyInteractiveCompleteQueueCommitsMappedScope(t *testing.T) {
	service, db := newService(t, profile.Options{Source: "ranok"})
	interactiveStart(t, service)

	interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveRegion, Region: "mykolaiv"})
	if count := interactiveProfileCount(t, db); count != 0 {
		t.Fatalf("profiles = %d before queue confirmation, want none", count)
	}

	view := interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveQueue, Queue: "1.1"})
	if view.Step != profile.StepComplete || !view.Configured {
		t.Fatalf("step/configured = %q/%v, want complete/true", view.Step, view.Configured)
	}
	if view.Region != "mykolaiv" || view.Operator != "obl" || view.Queue != "1.1" {
		t.Fatalf("menu scope = %s/%s/%s, want mykolaiv/obl/1.1", view.Region, view.Operator, view.Queue)
	}
	if view.LeadMinutes != profile.DefaultLeadMinutes || view.Alerts != profile.DefaultAlerts() {
		t.Fatalf("defaults not applied: lead=%d alerts=%+v", view.LeadMinutes, view.Alerts)
	}
	if _, ok := interactiveDraft(t, db); ok {
		t.Fatal("durable draft survived queue confirmation")
	}
	if count := interactiveProfileCount(t, db); count != 1 {
		t.Fatalf("profiles = %d, want exactly one", count)
	}
	active, err := service.ActiveProfile(context.Background(), interactiveUserID)
	if err != nil {
		t.Fatalf("active profile: %v", err)
	}
	if active.Scope() != (profile.Scope{Region: "mykolaiv", Operator: "obl", Queue: "1.1"}) {
		t.Fatalf("active scope = %+v", active.Scope())
	}
}

func TestApplyInteractiveScopeChangePreservesPreferences(t *testing.T) {
	rec := &recorder{}
	service, db := newService(t, profile.Options{Source: "ranok", Intents: rec})
	configured(t, service, "1.1")

	alerts := profile.Alerts{
		PreWarning:          false,
		Start:               true,
		Change:              false,
		Cancellation:        true,
		Restoration:         false,
		TomorrowPublication: true,
		TomorrowRevision:    false,
	}
	window, err := profile.ParseQuietHours("23:00", "07:00")
	if err != nil {
		t.Fatalf("parse quiet hours: %v", err)
	}
	interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveAlerts, Alerts: alerts})
	interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveLead, LeadMinutes: 45})
	interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveQuiet, QuietHours: &window})
	silenced := interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveSilence, Profile: profile.Home, Silent: true})
	if !silenced.Pause.Active {
		t.Fatalf("indefinite silence not staged: %+v", silenced.Pause)
	}
	interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveEmergency, Emergency: true})

	before, err := service.ActiveProfile(context.Background(), interactiveUserID)
	if err != nil {
		t.Fatalf("active profile before scope change: %v", err)
	}
	rec.calls = nil

	view := interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveRegion, Region: "dnipro"})
	if view.Step != profile.StepOperator {
		t.Fatalf("step after staging region = %q, want %q", view.Step, profile.StepOperator)
	}
	draft, ok := interactiveDraft(t, db)
	if !ok || draft.Region != "dnipro" || draft.Operator != "" {
		t.Fatalf("durable draft after region staging = %+v present=%v, want dnipro without operator", draft, ok)
	}
	staged, err := service.ActiveProfile(context.Background(), interactiveUserID)
	if err != nil {
		t.Fatalf("active profile after region staging: %v", err)
	}
	if !reflect.DeepEqual(staged, before) {
		t.Fatalf("region staging changed the active profile:\nbefore: %+v\nafter:  %+v", before, staged)
	}
	view = interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveOperator, Operator: "dnem"})
	if view.Step != profile.StepQueue {
		t.Fatalf("step after staging operator = %q, want %q", view.Step, profile.StepQueue)
	}
	draft, ok = interactiveDraft(t, db)
	if !ok || draft.Region != "dnipro" || draft.Operator != "dnem" {
		t.Fatalf("durable draft after operator staging = %+v present=%v, want dnipro/dnem", draft, ok)
	}
	staged, err = service.ActiveProfile(context.Background(), interactiveUserID)
	if err != nil {
		t.Fatalf("active profile after operator staging: %v", err)
	}
	if !reflect.DeepEqual(staged, before) {
		t.Fatalf("operator staging changed the active profile:\nbefore: %+v\nafter:  %+v", before, staged)
	}

	view = interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveQueue, Queue: "1.2"})
	if view.Step != profile.StepComplete || !view.Configured {
		t.Fatalf("step/configured = %q/%v, want complete/true", view.Step, view.Configured)
	}
	if view.Region != "dnipro" || view.Operator != "dnem" || view.Queue != "1.2" {
		t.Fatalf("menu scope = %s/%s/%s, want dnipro/dnem/1.2", view.Region, view.Operator, view.Queue)
	}
	if view.LeadMinutes != 45 || view.Alerts != alerts {
		t.Fatalf("lead/alerts not preserved: lead=%d alerts=%+v", view.LeadMinutes, view.Alerts)
	}
	if view.QuietHours == nil || *view.QuietHours != window {
		t.Fatalf("quiet hours not preserved: %+v", view.QuietHours)
	}
	if !view.Pause.Active || !menuProfileSilent(view, profile.Home) {
		t.Fatalf("silence not preserved: %+v / %+v", view.Pause, view.Profiles)
	}
	if !view.EmergencyBypass {
		t.Fatal("emergency bypass not preserved")
	}

	after, err := service.ActiveProfile(context.Background(), interactiveUserID)
	if err != nil {
		t.Fatalf("active profile: %v", err)
	}
	if after.ID != before.ID {
		t.Fatalf("scope change replaced the profile: %q -> %q", before.ID, after.ID)
	}
	if after.Scope() != (profile.Scope{Region: "dnipro", Operator: "dnem", Queue: "1.2"}) {
		t.Fatalf("active scope = %+v, want dnipro/dnem/1.2", after.Scope())
	}
	if after.LeadMinutes != 45 || after.Alerts != alerts {
		t.Fatalf("stored lead/alerts not preserved: lead=%d alerts=%+v", after.LeadMinutes, after.Alerts)
	}
	if after.QuietHours == nil || *after.QuietHours != window {
		t.Fatalf("stored quiet hours not preserved: %+v", after.QuietHours)
	}
	if !after.Pause.Active {
		t.Fatalf("stored silence not preserved: %+v", after.Pause)
	}
	if !after.EmergencyBypass || after.DeletionRequested {
		t.Fatalf("stored flags not preserved: emergency=%v deletion=%v", after.EmergencyBypass, after.DeletionRequested)
	}
	if _, ok := interactiveDraft(t, db); ok {
		t.Fatal("durable draft survived scope activation")
	}
	if !reflect.DeepEqual(rec.calls, []string{profile.ReasonScopeChange}) {
		t.Fatalf("invalidation calls = %v, want only %s", rec.calls, profile.ReasonScopeChange)
	}
}

func TestApplyInteractiveValidationLeavesStateUntouched(t *testing.T) {
	stageMykolaiv := func(t *testing.T, service *profile.Service) {
		t.Helper()
		interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveRegion, Region: "mykolaiv"})
	}
	stageDnipro := func(t *testing.T, service *profile.Service) {
		t.Helper()
		interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveRegion, Region: "dnipro"})
	}
	withActiveProfile := func(t *testing.T, service *profile.Service) {
		t.Helper()
		configured(t, service, "1.1")
	}
	withActiveAndStagedScope := func(t *testing.T, service *profile.Service) {
		t.Helper()
		configured(t, service, "1.1")
		interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveRegion, Region: "dnipro"})
		interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveOperator, Operator: "dnem"})
	}

	cases := []struct {
		name     string
		setup    func(*testing.T, *profile.Service)
		change   profile.InteractiveChange
		field    string
		sentinel error
	}{
		{
			name:     "disabled region",
			change:   profile.InteractiveChange{Kind: profile.InteractiveRegion, Region: "odesa"},
			field:    "region",
			sentinel: apperr.ErrRegionUnsupported,
		},
		{
			name:     "unknown region",
			change:   profile.InteractiveChange{Kind: profile.InteractiveRegion, Region: "nowhere"},
			field:    "region",
			sentinel: apperr.ErrRegionUnsupported,
		},
		{
			name:   "queue without a region",
			change: profile.InteractiveChange{Kind: profile.InteractiveQueue, Queue: "1.1"},
			field:  "region",
		},
		{
			name:   "operator without a region",
			change: profile.InteractiveChange{Kind: profile.InteractiveOperator, Operator: "obl"},
			field:  "region",
		},
		{
			name:     "unmapped queue while staging",
			setup:    stageMykolaiv,
			change:   profile.InteractiveChange{Kind: profile.InteractiveQueue, Queue: "9.9"},
			field:    "queue",
			sentinel: apperr.ErrUnmappedQueue,
		},
		{
			name:     "operator outside the staged region",
			setup:    stageDnipro,
			change:   profile.InteractiveChange{Kind: profile.InteractiveOperator, Operator: "obl"},
			field:    "operator",
			sentinel: apperr.ErrNotFound,
		},
		{
			name:     "unmapped queue with an active profile",
			setup:    withActiveProfile,
			change:   profile.InteractiveChange{Kind: profile.InteractiveQueue, Queue: "9.9"},
			field:    "queue",
			sentinel: apperr.ErrUnmappedQueue,
		},
		{
			name:     "unmapped queue with an active profile and staged scope",
			setup:    withActiveAndStagedScope,
			change:   profile.InteractiveChange{Kind: profile.InteractiveQueue, Queue: "9.9"},
			field:    "queue",
			sentinel: apperr.ErrUnmappedQueue,
		},
		{
			name:     "operator outside the active region",
			setup:    withActiveProfile,
			change:   profile.InteractiveChange{Kind: profile.InteractiveOperator, Operator: "dnem"},
			field:    "operator",
			sentinel: apperr.ErrNotFound,
		},
		{
			name:   "unknown change kind",
			change: profile.InteractiveChange{Kind: "bogus"},
			field:  "interactive",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			service, db := newService(t, profile.Options{Source: "ranok"})
			interactiveStart(t, service)
			if tc.setup != nil {
				tc.setup(t, service)
			}
			before := interactiveSnapshotOf(t, service, db)

			_, err := service.ApplyInteractive(context.Background(), interactiveUserID, tc.change)
			interactiveRequireValidation(t, err, tc.field, tc.sentinel)

			after := interactiveSnapshotOf(t, service, db)
			if !reflect.DeepEqual(before, after) {
				t.Fatalf("rejected %s change mutated durable state:\nbefore: %+v\nafter:  %+v", tc.change.Kind, before, after)
			}
		})
	}
}

func TestApplyInteractiveQuietAndSilenceIndependent(t *testing.T) {
	service, _ := newService(t, profile.Options{Source: "ranok"})
	configured(t, service, "1.1")
	window, err := profile.ParseQuietHours("23:00", "07:00")
	if err != nil {
		t.Fatalf("parse quiet hours: %v", err)
	}

	view := interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveQuiet, QuietHours: &window})
	if view.QuietHours == nil || *view.QuietHours != window || view.Pause.Active {
		t.Fatalf("quiet hours not set independently: %+v", view)
	}

	view = interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveSilence, Profile: profile.Home, Silent: true})
	if !view.Pause.Active || !menuProfileSilent(view, profile.Home) {
		t.Fatalf("silence not set for Home: %+v / %+v", view.Pause, view.Profiles)
	}
	if view.QuietHours == nil || *view.QuietHours != window {
		t.Fatalf("silence changed quiet hours: %+v", view.QuietHours)
	}

	view = interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveSilence, Profile: profile.Home})
	if view.Pause.Active || menuProfileSilent(view, profile.Home) {
		t.Fatalf("silence not cleared: %+v / %+v", view.Pause, view.Profiles)
	}
	if view.QuietHours == nil || *view.QuietHours != window {
		t.Fatalf("clearing silence changed quiet hours: %+v", view.QuietHours)
	}

	view = interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveSilence, Profile: profile.Home, Silent: true})
	if !view.Pause.Active || !menuProfileSilent(view, profile.Home) {
		t.Fatalf("silence not set: %+v / %+v", view.Pause, view.Profiles)
	}
	// Repeating the same absolute per-profile state is idempotent.
	view = interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveSilence, Profile: profile.Home, Silent: true})
	if !view.Pause.Active || !menuProfileSilent(view, profile.Home) {
		t.Fatalf("repeated silence changed state: %+v / %+v", view.Pause, view.Profiles)
	}
	if view.QuietHours == nil || *view.QuietHours != window {
		t.Fatalf("repeated silence changed quiet hours: %+v", view.QuietHours)
	}

	view = interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveQuiet})
	if view.QuietHours != nil {
		t.Fatalf("quiet hours not cleared: %+v", view.QuietHours)
	}
	if !view.Pause.Active {
		t.Fatalf("clearing quiet hours changed silence: %+v", view.Pause)
	}
}

func TestApplyInteractiveInvalidationSemantics(t *testing.T) {
	rec := &recorder{}
	service, _ := newService(t, profile.Options{Source: "ranok", Intents: rec})
	configured(t, service, "1.1")
	window, err := profile.ParseQuietHours("23:00", "07:00")
	if err != nil {
		t.Fatalf("parse quiet hours: %v", err)
	}
	requireCalls := func(want ...string) {
		t.Helper()
		if !reflect.DeepEqual(rec.calls, want) {
			t.Fatalf("invalidation calls = %v, want %v", rec.calls, want)
		}
	}

	interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveAlerts})
	interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveEmergency, Emergency: true})
	interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveQuiet, QuietHours: &window})
	// Silence cancels only the affected profile's backlog; earlier settings
	// changes have their own invalidation assertions in this test.
	rec.calls = nil
	interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveSilence, Profile: profile.Home, Silent: true})
	requireCalls(profile.ReasonSilence)
	rec.calls = nil

	interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveLead, LeadMinutes: profile.DefaultLeadMinutes})
	requireCalls()
	interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveLead, LeadMinutes: 30})
	requireCalls(profile.ReasonLeadChange)
	interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveLead, LeadMinutes: 30})
	requireCalls(profile.ReasonLeadChange)

	interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveRegion, Region: "dnipro"})
	requireCalls(profile.ReasonLeadChange)
	interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveOperator, Operator: "dnem"})
	requireCalls(profile.ReasonLeadChange)
	interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveQueue, Queue: "1.2"})
	requireCalls(profile.ReasonLeadChange, profile.ReasonScopeChange)
	interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveQueue, Queue: "1.2"})
	requireCalls(profile.ReasonLeadChange, profile.ReasonScopeChange)

	interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveRegion, Region: "mykolaiv"})
	requireCalls(profile.ReasonLeadChange, profile.ReasonScopeChange)
	interactiveApply(t, service, profile.InteractiveChange{Kind: profile.InteractiveClearDraft})
	requireCalls(profile.ReasonLeadChange, profile.ReasonScopeChange)
}

func TestMenuViewRevalidatesDurableDraft(t *testing.T) {
	ctx := context.Background()

	t.Run("invalid region without an active profile", func(t *testing.T) {
		service, db := newService(t, profile.Options{Source: "ranok"})
		interactiveStart(t, service)
		interactiveWriteDraft(t, db, "odesa", "")

		view := interactiveMenu(t, service)
		if view.Step != profile.StepNew {
			t.Fatalf("step = %q, want %q", view.Step, profile.StepNew)
		}
		if view.DraftRegion != "" || view.Configured {
			t.Fatalf("invalid draft leaked into menu state: %+v", view)
		}
		if len(view.Regions) != 2 {
			t.Fatalf("regions = %d, want the 2 enabled regions", len(view.Regions))
		}
		if _, ok := interactiveDraft(t, db); ok {
			t.Fatal("invalid durable draft was not cleared")
		}
	})

	t.Run("invalid region keeps the active profile", func(t *testing.T) {
		service, db := newService(t, profile.Options{Source: "ranok"})
		configured(t, service, "1.1")
		interactiveWriteDraft(t, db, "odesa", "")

		view := interactiveMenu(t, service)
		if view.Step != profile.StepComplete || !view.Configured {
			t.Fatalf("step/configured = %q/%v, want complete/true", view.Step, view.Configured)
		}
		if view.Region != "mykolaiv" || view.Operator != "obl" || view.Queue != "1.1" {
			t.Fatalf("active scope changed: %s/%s/%s", view.Region, view.Operator, view.Queue)
		}
		if view.DraftRegion != "" {
			t.Fatalf("invalid draft region exposed: %q", view.DraftRegion)
		}
		if _, ok := interactiveDraft(t, db); ok {
			t.Fatal("invalid durable draft was not cleared")
		}
		if count := interactiveProfileCount(t, db); count != 1 {
			t.Fatalf("profiles = %d, want the active profile to remain", count)
		}
	})

	t.Run("invalid operator resumes the operator step", func(t *testing.T) {
		service, db := newService(t, profile.Options{Source: "ranok"})
		interactiveStart(t, service)
		interactiveWriteDraft(t, db, "dnipro", "obl")

		view := interactiveMenu(t, service)
		if view.Step != profile.StepOperator {
			t.Fatalf("step = %q, want %q", view.Step, profile.StepOperator)
		}
		if view.DraftRegion != "dnipro" || view.DraftOperator != "" {
			t.Fatalf("draft region/operator = %q/%q, want dnipro with no operator", view.DraftRegion, view.DraftOperator)
		}
		if len(view.Operators) != 2 {
			t.Fatalf("operators = %d, want 2", len(view.Operators))
		}
		draft, ok := interactiveDraft(t, db)
		if !ok || draft.Region != "dnipro" || draft.Operator != "" {
			t.Fatalf("durable draft = %+v present=%v, want dnipro without operator", draft, ok)
		}
		if _, err := service.ActiveProfile(ctx, interactiveUserID); !errors.Is(err, apperr.ErrNotFound) {
			t.Fatalf("active profile error = %v, want not found", err)
		}
	})

	t.Run("single operator draft resumes the queue step", func(t *testing.T) {
		service, db := newService(t, profile.Options{Source: "ranok"})
		interactiveStart(t, service)
		interactiveWriteDraft(t, db, "mykolaiv", "")

		view := interactiveMenu(t, service)
		if view.Step != profile.StepQueue {
			t.Fatalf("step = %q, want %q", view.Step, profile.StepQueue)
		}
		if view.DraftRegion != "mykolaiv" || view.DraftOperator != "obl" {
			t.Fatalf("draft region/operator = %q/%q, want mykolaiv/obl", view.DraftRegion, view.DraftOperator)
		}
		if len(view.Queues) != 2 {
			t.Fatalf("queues = %d, want 2 mapped queues", len(view.Queues))
		}
	})

	t.Run("valid staged scope resumes the queue step", func(t *testing.T) {
		service, db := newService(t, profile.Options{Source: "ranok"})
		interactiveStart(t, service)
		interactiveWriteDraft(t, db, "dnipro", "dnem")

		view := interactiveMenu(t, service)
		if view.Step != profile.StepQueue {
			t.Fatalf("step = %q, want %q", view.Step, profile.StepQueue)
		}
		if view.DraftRegion != "dnipro" || view.DraftOperator != "dnem" {
			t.Fatalf("draft region/operator = %q/%q, want dnipro/dnem", view.DraftRegion, view.DraftOperator)
		}
		if len(view.Queues) != 2 {
			t.Fatalf("queues = %d, want 2 mapped queues", len(view.Queues))
		}
	})
}
