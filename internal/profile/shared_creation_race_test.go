package profile_test

import (
	"context"
	"testing"

	"energy-mk/internal/profile"
)

// TestSharedSettingWriteRacesProfileCreation proves a member-shared write and a
// profile creation converge to one shared value in either order and when run
// concurrently: creation either inherits the committed value or is covered by
// the later fan-out, and both writes survive.
func TestSharedSettingWriteRacesProfileCreation(t *testing.T) {
	ctx := context.Background()
	workScope := profile.Scope{Region: "mykolaiv", Operator: "obl", Queue: "1.2"}
	assertSharedLead := func(t *testing.T, service *profile.Service) {
		t.Helper()
		profiles, err := service.ActiveProfiles(ctx, 42)
		if err != nil {
			t.Fatalf("load active profiles: %v", err)
		}
		if len(profiles) != 2 {
			t.Fatalf("profiles = %d, want Home and Work", len(profiles))
		}
		for _, active := range profiles {
			if active.LeadMinutes != 30 {
				t.Fatalf("%s lead = %d, want the single shared value 30", active.Name, active.LeadMinutes)
			}
		}
		work, err := service.ActiveProfileByName(ctx, 42, profile.Work)
		if err != nil {
			t.Fatalf("load Work: %v", err)
		}
		if work.Region != "mykolaiv" || work.Operator != "obl" || work.Queue != "1.2" {
			t.Fatalf("Work scope = %s/%s/%s, want its own created scope", work.Region, work.Operator, work.Queue)
		}
	}

	t.Run("fan-out then creation", func(t *testing.T) {
		service, _ := newService(t, profile.Options{Source: "ranok"})
		configured(t, service, "1.1")
		if _, err := service.SetLeadMinutes(ctx, 42, 30); err != nil {
			t.Fatalf("set lead: %v", err)
		}
		if _, err := service.CreateNamedProfile(ctx, 42, profile.Work, workScope); err != nil {
			t.Fatalf("create Work: %v", err)
		}
		assertSharedLead(t, service)
	})

	t.Run("creation then fan-out", func(t *testing.T) {
		service, _ := newService(t, profile.Options{Source: "ranok"})
		configured(t, service, "1.1")
		if _, err := service.CreateNamedProfile(ctx, 42, profile.Work, workScope); err != nil {
			t.Fatalf("create Work: %v", err)
		}
		if _, err := service.SetLeadMinutes(ctx, 42, 30); err != nil {
			t.Fatalf("set lead: %v", err)
		}
		assertSharedLead(t, service)
	})

	t.Run("concurrent", func(t *testing.T) {
		service, _ := newService(t, profile.Options{Source: "ranok"})
		configured(t, service, "1.1")
		errs := make(chan error, 2)
		go func() {
			_, err := service.SetLeadMinutes(ctx, 42, 30)
			errs <- err
		}()
		go func() {
			_, err := service.CreateNamedProfile(ctx, 42, profile.Work, workScope)
			errs <- err
		}()
		for range 2 {
			if err := <-errs; err != nil {
				t.Fatalf("concurrent write: %v", err)
			}
		}
		assertSharedLead(t, service)
	})
}
