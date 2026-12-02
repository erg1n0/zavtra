package app

import (
	"context"
	"errors"
	"testing"

	"energy-mk/internal/identity"
	"energy-mk/internal/profile"
)

// TestTelegramProfilesMenuViewForResolvesEmptyTargetToHome pins the adapter
// contract the shared menu depends on: an untargeted open (empty target) shows
// the Home slot, while an unknown target still fails so errors are not masked.
func TestTelegramProfilesMenuViewForResolvesEmptyTargetToHome(t *testing.T) {
	f := newInteractiveCommandFixture(t)
	const userID = identity.UserID(5610)
	f.seedConfiguredUser(int64(userID))

	service, err := newProfileService(f.db, f.now, "miyinvertor")
	if err != nil {
		t.Fatalf("new profile service: %v", err)
	}
	adapter := &telegramProfiles{service: service}

	home, err := adapter.MenuViewFor(context.Background(), userID, "")
	if err != nil {
		t.Fatalf("untargeted menu view: %v", err)
	}
	targeted, err := adapter.MenuViewFor(context.Background(), userID, "home")
	if err != nil {
		t.Fatalf("home menu view: %v", err)
	}
	if !home.Configured || home.Region != "mykolaiv" || home.Queue != "1.1" {
		t.Fatalf("untargeted menu view = %+v, want the configured Home slot", home)
	}
	if home.Region != targeted.Region || home.Queue != targeted.Queue ||
		len(home.Profiles) != len(targeted.Profiles) {
		t.Fatalf("untargeted view %+v differs from Home view %+v", home, targeted)
	}
	if _, err := adapter.MenuViewFor(context.Background(), userID, "office"); !errors.Is(err, profile.ErrUnknownProfileName) {
		t.Fatalf("unknown menu target = %v, want ErrUnknownProfileName", err)
	}
}
