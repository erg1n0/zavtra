package e2e_test

import (
	"strings"
	"testing"
)

// TestConfigSharedSettingReachesEveryProfileWithoutChangingScopeOrSilence
// drives the typed shared /config write through the composed pipeline with two
// configured profiles, one of them already silent, and verifies the lead is
// applied to every profile while each scope and silence flag is preserved.
func TestConfigSharedSettingReachesEveryProfileWithoutChangingScopeOrSilence(t *testing.T) {
	f := newMenuFlow(t)
	f.start(t)

	// Configure Home from the catalogue.
	f.press(t, "set_region", "region:mykolaiv")
	f.press(t, "set_operator", "operator:mykolaivoblenergo")
	f.press(t, "set_queue", "queue:1.1")

	// Add Work with its own scope.
	f.command(t, "/profiles")
	f.press(t, "add_profile", "add:work")
	f.press(t, "set_region", "region:dnipro")
	f.press(t, "set_operator", "operator:dnem")
	f.press(t, "set_queue", "queue:1.2")

	// Work is already silent before the shared write.
	if _, err := f.db.ExecContext(f.ctx,
		`UPDATE profiles SET notifications_enabled = 0 WHERE user_id = ? AND profile_name = 'work'`,
		menuFlowUserID); err != nil {
		t.Fatalf("mark Work silent: %v", err)
	}

	homeRegion, homeOperator, homeQueue, homeEnabled := f.profileRow(t, "home")
	workRegion, workOperator, workQueue, workEnabled := f.profileRow(t, "work")
	if homeEnabled != 1 || workEnabled != 0 {
		t.Fatalf("precondition silence = home %d/work %d, want 1/0", homeEnabled, workEnabled)
	}

	f.command(t, "/config попередження 30")
	if reply := f.lastSendText(t); !strings.Contains(reply, "Попередження: за 30 хв") {
		t.Fatalf("/config reply = %q, want the new shared lead", reply)
	}

	for _, name := range []string{"home", "work"} {
		var lead int
		if err := f.db.QueryRowContext(f.ctx,
			`SELECT lead_minutes FROM profiles WHERE user_id = ? AND profile_name = ?`,
			menuFlowUserID, name).Scan(&lead); err != nil {
			t.Fatalf("read %s lead: %v", name, err)
		}
		if lead != 30 {
			t.Fatalf("%s lead = %d, want 30", name, lead)
		}
	}

	if region, operator, queue, enabled := f.profileRow(t, "home"); region != homeRegion ||
		operator != homeOperator || queue != homeQueue || enabled != homeEnabled {
		t.Fatalf("home changed by shared write: %s/%s/%s silence=%d", region, operator, queue, enabled)
	}
	if region, operator, queue, enabled := f.profileRow(t, "work"); region != workRegion ||
		operator != workOperator || queue != workQueue || enabled != workEnabled {
		t.Fatalf("work changed by shared write: %s/%s/%s silence=%d", region, operator, queue, enabled)
	}
}
