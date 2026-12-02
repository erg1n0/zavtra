package app

import (
	"context"
	"testing"

	"energy-mk/internal/identity"
	"energy-mk/internal/profile"
	"energy-mk/internal/telegram"
)

// TestTelegramProfilesActiveProfilesExposeOrderedScopesAndSilence pins the
// schedule-profile contract the /now, /day, and /tomorrow loops depend on:
// fixed home, work, family order, each entry carrying only its own scope,
// silence flags reported per profile, and no single-profile fallback for a
// member with no configured profiles.
func TestTelegramProfilesActiveProfilesExposeOrderedScopesAndSilence(t *testing.T) {
	f := newInteractiveCommandFixture(t)
	const userID = identity.UserID(5620)
	f.seedConfiguredUser(int64(userID))

	service, err := newProfileService(f.db, f.now, "miyinvertor")
	if err != nil {
		t.Fatalf("new profile service: %v", err)
	}
	adapter := &telegramProfiles{service: service}
	ctx := context.Background()

	work, err := service.CreateNamedProfile(ctx, userID, profile.Work, profile.Scope{
		Region: "mykolaiv", Operator: "mykolaivoblenergo", Queue: "1.2",
	})
	if err != nil {
		t.Fatalf("create work profile: %v", err)
	}
	if _, err := service.CreateNamedProfile(ctx, userID, profile.Family, profile.Scope{
		Region: "dnipro", Operator: "dnem", Queue: "2.1",
	}); err != nil {
		t.Fatalf("create family profile: %v", err)
	}
	if _, err := service.SetSilence(ctx, userID, work.ID, true); err != nil {
		t.Fatalf("silence work: %v", err)
	}

	list, err := adapter.ActiveProfiles(ctx, userID)
	if err != nil {
		t.Fatalf("active profiles: %v", err)
	}
	if len(list) != 3 {
		t.Fatalf("got %d schedule profiles, want 3: %+v", len(list), list)
	}
	if got := []string{list[0].Name, list[1].Name, list[2].Name}; got[0] != "home" || got[1] != "work" || got[2] != "family" {
		t.Fatalf("profile order = %v, want [home work family]", got)
	}

	// Each entry exposes only its own scope: no sibling's region, operator,
	// or queue leaks across the fixed slots.
	wantHome, err := service.ActiveProfile(ctx, userID)
	if err != nil {
		t.Fatalf("load home profile: %v", err)
	}
	if want := (telegram.Scope{Region: wantHome.Region, Operator: wantHome.Operator, Queue: wantHome.Queue}); list[0].Scope != want {
		t.Fatalf("home scope = %+v, want its own %+v", list[0].Scope, want)
	}
	if want := (telegram.Scope{Region: "mykolaiv", Operator: "mykolaivoblenergo", Queue: "1.2"}); list[1].Scope != want {
		t.Fatalf("work scope = %+v, want %+v", list[1].Scope, want)
	}
	if want := (telegram.Scope{Region: "dnipro", Operator: "dnem", Queue: "2.1"}); list[2].Scope != want {
		t.Fatalf("family scope = %+v, want %+v", list[2].Scope, want)
	}
	if list[0].Scope.Queue == list[1].Scope.Queue || list[1].Scope.Queue == list[2].Scope.Queue ||
		list[0].Scope.Queue == list[2].Scope.Queue {
		t.Fatalf("scopes are not isolated: %+v", list)
	}

	// Silence is reported per profile: only the silenced Work slot is flagged.
	if list[1].Silent != true {
		t.Fatalf("work silenced = %v, want true", list[1].Silent)
	}
	if list[0].Silent || list[2].Silent {
		t.Fatalf("home/family silenced = %v/%v, want false/false", list[0].Silent, list[2].Silent)
	}

	// No single-profile fallback: a member without configured profiles gets
	// an empty list, not a synthetic Home entry.
	empty, err := adapter.ActiveProfiles(ctx, identity.UserID(5621))
	if err != nil {
		t.Fatalf("active profiles for unconfigured member: %v", err)
	}
	if len(empty) != 0 {
		t.Fatalf("unconfigured member got %+v, want an empty list", empty)
	}
}
