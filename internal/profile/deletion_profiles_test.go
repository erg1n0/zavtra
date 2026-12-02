package profile_test

import (
	"context"
	"testing"

	"energy-mk/internal/profile"
	"energy-mk/internal/schedule/model"
)

func namedScope(region model.RegionID, operator model.OperatorID, queue model.QueueKey) profile.Scope {
	return profile.Scope{Region: region, Operator: operator, Queue: queue}
}

// A member can have Work and Family without ever configuring Home. The request
// must report success, mark every configured profile, and not depend on a Home
// profile existing.
func TestRequestDeletionMarksEveryNamedProfileWithoutHome(t *testing.T) {
	rec := &recorder{}
	service, db := newService(t, profile.Options{Source: "ranok", Intents: rec})
	ctx := context.Background()
	if _, err := service.Start(ctx, contact()); err != nil {
		t.Fatalf("start: %v", err)
	}
	if _, err := service.CreateNamedProfile(ctx, 42, profile.Work,
		namedScope("dnipro", "dnem", "1.1")); err != nil {
		t.Fatalf("create work profile: %v", err)
	}
	if _, err := service.CreateNamedProfile(ctx, 42, profile.Family,
		namedScope("dnipro", "dnem", "1.2")); err != nil {
		t.Fatalf("create family profile: %v", err)
	}

	status, err := service.RequestDeletion(ctx, 42)
	if err != nil {
		t.Fatalf("request deletion: %v", err)
	}
	if !status.DeletionRequested {
		t.Fatalf("deletion request reported as not recorded: %+v", status)
	}
	if len(rec.calls) != 1 || rec.calls[0] != profile.ReasonDeletion {
		t.Fatalf("invalidation calls = %v, want one deletion invalidation", rec.calls)
	}

	all, err := service.ActiveProfiles(ctx, 42)
	if err != nil {
		t.Fatalf("load profiles: %v", err)
	}
	if len(all) != 2 {
		t.Fatalf("active profiles = %d, want 2", len(all))
	}
	for _, p := range all {
		if !p.DeletionRequested {
			t.Fatalf("profile %s not marked deletion requested: %+v", p.Name, p)
		}
	}

	var userFlag int
	if err := db.QueryRow(`SELECT deletion_requested FROM users WHERE id = 42`).Scan(&userFlag); err != nil {
		t.Fatalf("read user flag: %v", err)
	}
	if userFlag != 1 {
		t.Fatalf("user deletion_requested = %d, want 1", userFlag)
	}
}

// Requesting deletion for one member must not touch another member's account or
// profiles, including the flags that stop alerts.
func TestRequestDeletionLeavesUnrelatedMemberProfilesUntouched(t *testing.T) {
	service, db := newService(t, profile.Options{Source: "ranok"})
	ctx := context.Background()
	if _, err := service.Start(ctx, contact()); err != nil {
		t.Fatalf("start member 42: %v", err)
	}
	if _, err := service.SelectRegion(ctx, 42, "mykolaiv"); err != nil {
		t.Fatalf("select region 42: %v", err)
	}
	if _, err := service.SelectQueue(ctx, 42, "1.1"); err != nil {
		t.Fatalf("select queue 42: %v", err)
	}

	other := contact()
	other.UserID = 43
	other.ChatID = 43
	other.Username = "other"
	if _, err := service.Start(ctx, other); err != nil {
		t.Fatalf("start member 43: %v", err)
	}
	if _, err := service.SelectRegion(ctx, 43, "mykolaiv"); err != nil {
		t.Fatalf("select region 43: %v", err)
	}
	if _, err := service.SelectQueue(ctx, 43, "1.1"); err != nil {
		t.Fatalf("select queue 43: %v", err)
	}

	if _, err := service.RequestDeletion(ctx, 42); err != nil {
		t.Fatalf("request deletion: %v", err)
	}

	var userFlag, profileFlags, notifications int
	if err := db.QueryRow(`SELECT deletion_requested FROM users WHERE id = 43`).Scan(&userFlag); err != nil {
		t.Fatalf("read unrelated user flag: %v", err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM profiles WHERE user_id = 43 AND deletion_requested = 1`).Scan(&profileFlags); err != nil {
		t.Fatalf("read unrelated profile flags: %v", err)
	}
	if err := db.QueryRow(`SELECT MIN(notifications_enabled) FROM profiles WHERE user_id = 43`).Scan(&notifications); err != nil {
		t.Fatalf("read unrelated notifications: %v", err)
	}
	if userFlag != 0 || profileFlags != 0 || notifications != 1 {
		t.Fatalf("unrelated member changed: user flag=%d profile flags=%d notifications=%d",
			userFlag, profileFlags, notifications)
	}
}
