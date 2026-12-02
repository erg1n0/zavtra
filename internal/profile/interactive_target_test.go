package profile_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strconv"
	"testing"

	"energy-mk/internal/profile"
)

// targetDraftKey mirrors the per-slot durable setup draft key for a non-Home
// fixed slot. Home keeps the legacy per-user key.
func targetDraftKey(userID int64, name profile.Name) string {
	return "profile_setup:" + itoa(userID) + ":" + string(name)
}

func itoa(value int64) string {
	return strconv.FormatInt(value, 10)
}

func readTargetDraft(t *testing.T, db *sql.DB, key string) (map[string]any, bool) {
	t.Helper()
	var value string
	err := db.QueryRow(`SELECT value FROM settings WHERE key = ?`, key).Scan(&value)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false
	}
	if err != nil {
		t.Fatalf("load draft %q: %v", key, err)
	}
	var record map[string]any
	if err := json.Unmarshal([]byte(value), &record); err != nil {
		t.Fatalf("decode draft %q: %v", key, err)
	}
	return record, true
}

func applyTarget(t *testing.T, service *profile.Service, change profile.InteractiveChange) profile.MenuView {
	t.Helper()
	view, err := service.ApplyInteractive(context.Background(), 42, change)
	if err != nil {
		t.Fatalf("apply %s for %q: %v", change.Kind, change.Target, err)
	}
	return view
}

func TestApplyInteractiveTargetEditsOnlySelectedProfile(t *testing.T) {
	ctx := context.Background()
	service, db := newService(t, profile.Options{Source: "ranok"})
	home := configured(t, service, "1.1")
	work := createNamed(t, service, profile.Work, "1.2")

	// Stage a scope for Work only. Home's legacy draft must stay untouched.
	applyTarget(t, service, profile.InteractiveChange{Kind: profile.InteractiveRegion, Target: profile.Work, Region: "dnipro"})
	workDraft, ok := readTargetDraft(t, db, targetDraftKey(42, profile.Work))
	if !ok || workDraft["region"] != "dnipro" {
		t.Fatalf("work draft = %+v present=%v, want dnipro", workDraft, ok)
	}
	if _, ok := interactiveDraft(t, db); ok {
		t.Fatal("staging Work wrote the Home draft")
	}
	workView, err := service.MenuViewFor(ctx, 42, profile.Work)
	if err != nil {
		t.Fatalf("menu view for Work: %v", err)
	}
	if workView.Step != profile.StepOperator || workView.DraftRegion != "dnipro" || !workView.Configured {
		t.Fatalf("Work staged view = %+v, want operator step for dnipro", workView)
	}
	homeView, err := service.MenuView(ctx, 42)
	if err != nil {
		t.Fatalf("menu view: %v", err)
	}
	if homeView.Step != profile.StepComplete || homeView.DraftRegion != "" {
		t.Fatalf("Home view changed by Work staging: %+v", homeView)
	}

	// A second session stages a Home edit without disturbing the Work draft.
	applyTarget(t, service, profile.InteractiveChange{Kind: profile.InteractiveRegion, Region: "mykolaiv"})
	workDraft, ok = readTargetDraft(t, db, targetDraftKey(42, profile.Work))
	if !ok || workDraft["region"] != "dnipro" {
		t.Fatalf("Home staging retargeted the Work draft: %+v present=%v", workDraft, ok)
	}

	applyTarget(t, service, profile.InteractiveChange{Kind: profile.InteractiveOperator, Target: profile.Work, Operator: "dnem"})
	applyTarget(t, service, profile.InteractiveChange{Kind: profile.InteractiveQueue, Target: profile.Work, Queue: "1.2"})

	updatedWork, err := service.ActiveProfileByName(ctx, 42, profile.Work)
	if err != nil {
		t.Fatalf("load Work: %v", err)
	}
	if updatedWork.ID != work.ID || updatedWork.Scope() != (profile.Scope{Region: "dnipro", Operator: "dnem", Queue: "1.2"}) {
		t.Fatalf("Work = %+v, want the staged scope with its original ID", updatedWork)
	}
	updatedHome, err := service.ActiveProfileByName(ctx, 42, profile.Home)
	if err != nil {
		t.Fatalf("load Home: %v", err)
	}
	if updatedHome.ID != home.ID || updatedHome.Scope() != home.Scope() {
		t.Fatalf("Home changed by a Work edit: %+v", updatedHome)
	}
	if _, ok := readTargetDraft(t, db, targetDraftKey(42, profile.Work)); ok {
		t.Fatal("Work draft survived its queue confirmation")
	}
}

func TestApplyInteractiveTargetCreatesFreeSlot(t *testing.T) {
	ctx := context.Background()
	service, db := newService(t, profile.Options{Source: "ranok"})
	home := configured(t, service, "1.1")

	applyTarget(t, service, profile.InteractiveChange{Kind: profile.InteractiveRegion, Target: profile.Work, Region: "dnipro"})
	applyTarget(t, service, profile.InteractiveChange{Kind: profile.InteractiveOperator, Target: profile.Work, Operator: "dnem"})
	applyTarget(t, service, profile.InteractiveChange{Kind: profile.InteractiveQueue, Target: profile.Work, Queue: "1.2"})

	work, err := service.ActiveProfileByName(ctx, 42, profile.Work)
	if err != nil {
		t.Fatalf("load created Work: %v", err)
	}
	if work.Name != profile.Work || work.Scope() != (profile.Scope{Region: "dnipro", Operator: "dnem", Queue: "1.2"}) {
		t.Fatalf("created Work = %+v", work)
	}
	if work.Pause.Active {
		t.Fatal("new Work profile started silenced")
	}
	if count := interactiveProfileCount(t, db); count != 2 {
		t.Fatalf("profiles = %d, want Home and Work", count)
	}
	keptHome, err := service.ActiveProfileByName(ctx, 42, profile.Home)
	if err != nil || keptHome.ID != home.ID || keptHome.Scope() != home.Scope() {
		t.Fatalf("Home changed while adding Work: %+v, %v", keptHome, err)
	}
}

func TestApplyInteractiveTargetRejectsDuplicateScope(t *testing.T) {
	ctx := context.Background()
	service, db := newService(t, profile.Options{Source: "ranok"})
	home := configured(t, service, "1.1")

	applyTarget(t, service, profile.InteractiveChange{Kind: profile.InteractiveRegion, Target: profile.Work, Region: "mykolaiv"})
	_, err := service.ApplyInteractive(ctx, 42, profile.InteractiveChange{Kind: profile.InteractiveQueue, Target: profile.Work, Queue: "1.1"})
	var conflict *profile.ProfileScopeConflict
	if !errors.Is(err, profile.ErrProfileScopeTaken) || !errors.As(err, &conflict) || conflict.Name != profile.Home {
		t.Fatalf("duplicate scope error = %v, want Home conflict", err)
	}
	if _, err := service.ActiveProfileByName(ctx, 42, profile.Work); !errors.Is(err, profile.ErrProfileNotFound) {
		t.Fatalf("rejected Work creation left a profile: %v", err)
	}
	if count := interactiveProfileCount(t, db); count != 1 {
		t.Fatalf("profiles = %d, want only Home", count)
	}
	keptHome, err := service.ActiveProfileByName(ctx, 42, profile.Home)
	if err != nil || keptHome.ID != home.ID || keptHome.Scope() != home.Scope() {
		t.Fatalf("rejected duplicate scope changed Home: %+v, %v", keptHome, err)
	}
	// The staged draft survives so the member can pick another queue.
	if draft, ok := readTargetDraft(t, db, targetDraftKey(42, profile.Work)); !ok || draft["region"] != "mykolaiv" {
		t.Fatalf("Work draft after conflict = %+v present=%v", draft, ok)
	}
}

func TestApplyInteractiveTargetAddDoesNotOverwriteConcurrentProfile(t *testing.T) {
	ctx := context.Background()
	service, db := newService(t, profile.Options{Source: "ranok"})
	configured(t, service, "1.1")

	// Session A starts adding Work.
	applyTarget(t, service, profile.InteractiveChange{Kind: profile.InteractiveRegion, Target: profile.Work, Region: "dnipro"})

	// Session B adds and completes the same fixed slot with another scope.
	concurrent, err := service.CreateNamedProfile(ctx, 42, profile.Work, profile.Scope{Region: "mykolaiv", Operator: "obl", Queue: "1.2"})
	if err != nil {
		t.Fatalf("concurrent Work creation: %v", err)
	}

	_, err = service.ApplyInteractive(ctx, 42, profile.InteractiveChange{Kind: profile.InteractiveOperator, Target: profile.Work, Operator: "dnem"})
	if err != nil {
		t.Fatalf("stage operator for Work: %v", err)
	}
	_, err = service.ApplyInteractive(ctx, 42, profile.InteractiveChange{Kind: profile.InteractiveQueue, Target: profile.Work, Queue: "1.2"})
	if !errors.Is(err, profile.ErrProfileSlotTaken) {
		t.Fatalf("concurrent add commit = %v, want ErrProfileSlotTaken", err)
	}

	kept, err := service.ActiveProfileByName(ctx, 42, profile.Work)
	if err != nil {
		t.Fatalf("load Work: %v", err)
	}
	if kept.ID != concurrent.ID || kept.Scope() != concurrent.Scope() {
		t.Fatalf("concurrent add overwrote the committed Work profile: %+v, want %+v", kept, concurrent)
	}
	if count := interactiveProfileCount(t, db); count != 2 {
		t.Fatalf("profiles = %d, want Home and the committed Work", count)
	}
}

func TestApplyInteractiveTargetRejectsUnknownSlot(t *testing.T) {
	ctx := context.Background()
	service, db := newService(t, profile.Options{Source: "ranok"})
	home := configured(t, service, "1.1")

	_, err := service.ApplyInteractive(ctx, 42, profile.InteractiveChange{Kind: profile.InteractiveRegion, Target: "office", Region: "dnipro"})
	if !errors.Is(err, profile.ErrUnknownProfileName) {
		t.Fatalf("unknown target = %v, want ErrUnknownProfileName", err)
	}
	if _, err := service.MenuViewFor(ctx, 42, "office"); !errors.Is(err, profile.ErrUnknownProfileName) {
		t.Fatalf("unknown menu target = %v, want ErrUnknownProfileName", err)
	}
	if _, ok := interactiveDraft(t, db); ok {
		t.Fatal("rejected target wrote the Home draft")
	}
	if _, ok := readTargetDraft(t, db, targetDraftKey(42, profile.Work)); ok {
		t.Fatal("rejected target wrote a slot draft")
	}
	kept, err := service.ActiveProfileByName(ctx, 42, profile.Home)
	if err != nil || kept.ID != home.ID || kept.Scope() != home.Scope() {
		t.Fatalf("rejected target changed Home: %+v, %v", kept, err)
	}
}
