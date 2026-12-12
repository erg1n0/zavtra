package profile_test

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/profile"
)

func TestSharedSettingsFanOutAndIdempotence(t *testing.T) {
	ctx := context.Background()
	fake := clock.NewFakeClock(time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC))
	s, db := newService(t, profile.Options{Clock: fake})
	home := configured(t, s, "1.1")
	work := createNamed(t, s, profile.Work, "1.2")
	family := createNamed(t, s, profile.Family, "9.9")
	if _, err := db.Exec(`UPDATE profiles SET notifications_enabled = 0 WHERE id = ?`, work.ID); err != nil {
		t.Fatal(err)
	}
	want := home
	window := &profile.QuietHours{StartMinute: 1320, EndMinute: 360}
	allOn := profile.Alerts{PreWarning: true, Start: true, Change: true, Cancellation: true,
		Restoration: true, TomorrowPublication: true, TomorrowRevision: true}
	category := allOn
	category.TomorrowRevision = false
	updates := []struct {
		name   string
		apply  func() (profile.Profile, error)
		expect func()
	}{
		{"lead", func() (profile.Profile, error) { return s.SetLeadMinutes(ctx, 42, 37) }, func() { want.LeadMinutes = 37 }},
		{"quiet hours", func() (profile.Profile, error) { return s.SetQuietHours(ctx, 42, window) }, func() { want.QuietHours = window }},
		{"all alerts off", func() (profile.Profile, error) { return s.UpdateAlerts(ctx, 42, profile.Alerts{}) }, func() { want.Alerts = profile.Alerts{} }},
		{"all alerts on", func() (profile.Profile, error) { return s.UpdateAlerts(ctx, 42, allOn) }, func() { want.Alerts = allOn }},
		{"category", func() (profile.Profile, error) { return s.UpdateAlerts(ctx, 42, category) }, func() { want.Alerts = category }},
		{"bypass", func() (profile.Profile, error) { return s.SetEmergencyBypass(ctx, 42, true) }, func() { want.EmergencyBypass = true }},
		{"clear quiet hours", func() (profile.Profile, error) { return s.SetQuietHours(ctx, 42, nil) }, func() { want.QuietHours = nil }},
	}
	for _, update := range updates {
		fake.Advance(time.Minute)
		if _, err := update.apply(); err != nil {
			t.Fatalf("%s: %v", update.name, err)
		}
		update.expect()
		committed, err := s.ActiveProfiles(ctx, 42)
		if err != nil || len(committed) != 3 {
			t.Fatalf("%s: load committed profiles: %v (%d profiles)", update.name, err, len(committed))
		}
		for i, p := range committed {
			assertSharedSettings(t, p, want)
			original := [...]profile.Profile{home, work, family}[i]
			if p.ID != original.ID || p.Scope() != original.Scope() || p.Pause.Active != (p.Name == profile.Work) {
				t.Fatalf("%s changed profile identity, scope, or silence: %+v", update.name, p)
			}
		}
		fake.Advance(time.Minute)
		if _, err := update.apply(); err != nil {
			t.Fatalf("repeat %s: %v", update.name, err)
		}
		repeated, err := s.ActiveProfiles(ctx, 42)
		if err != nil || !reflect.DeepEqual(repeated, committed) {
			t.Fatalf("repeat %s was not idempotent: %v, before %+v, after %+v", update.name, err, committed, repeated)
		}
	}
	var historyCount int
	if err := db.QueryRow(`SELECT COUNT(*) FROM profile_policy_history WHERE user_id = 42 AND kind = 'quiet'`).Scan(&historyCount); err != nil || historyCount != 3 {
		t.Fatalf("expected initial, set, and cleared quiet policies: count=%d, err=%v", historyCount, err)
	}
}

func assertSharedSettings(t *testing.T, got, want profile.Profile) {
	t.Helper()
	if got.LeadMinutes != want.LeadMinutes || got.Alerts != want.Alerts || got.EmergencyBypass != want.EmergencyBypass || !reflect.DeepEqual(got.QuietHours, want.QuietHours) {
		t.Fatalf("%s shared settings: got lead=%d alerts=%+v quiet=%+v bypass=%t, want lead=%d alerts=%+v quiet=%+v bypass=%t",
			got.Name, got.LeadMinutes, got.Alerts, got.QuietHours, got.EmergencyBypass,
			want.LeadMinutes, want.Alerts, want.QuietHours, want.EmergencyBypass)
	}
}

func TestSharedSettingsCreationInheritance(t *testing.T) {
	ctx := context.Background()
	s, db := newService(t, profile.Options{})
	home := configured(t, s, "1.1")
	if _, err := s.SetLeadMinutes(ctx, 42, 42); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SetQuietHours(ctx, 42, &profile.QuietHours{StartMinute: 0, EndMinute: 360}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.UpdateAlerts(ctx, 42, profile.Alerts{Change: true}); err != nil {
		t.Fatal(err)
	}
	want, err := s.SetEmergencyBypass(ctx, 42, true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`UPDATE profiles SET notifications_enabled = 0 WHERE id = ?`, home.ID); err != nil {
		t.Fatal(err)
	}
	assertSharedSettings(t, createNamed(t, s, profile.Work, "1.2"), want)
	assertSharedSettings(t, createNamed(t, s, profile.Family, "9.9"), want)
	var historyCount int
	if err := db.QueryRow(`SELECT COUNT(*) FROM profile_policy_history WHERE user_id = 42 AND kind = 'quiet'`).Scan(&historyCount); err != nil || historyCount != 2 {
		t.Fatalf("creation added a quiet policy: count=%d, err=%v", historyCount, err)
	}
}

func TestSharedSettingsRejectDivergence(t *testing.T) {
	ctx := context.Background()
	s, db := newService(t, profile.Options{})
	configured(t, s, "1.1")
	work := createNamed(t, s, profile.Work, "1.2")
	if _, err := db.Exec(`UPDATE profiles SET emergency_bypass = 1 WHERE id = ?`, work.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ActiveProfiles(ctx, 42); !errors.Is(err, profile.ErrSharedSettingsDiverged) {
		t.Fatalf("read divergent member: %v", err)
	}
	if _, err := s.SetLeadMinutes(ctx, 42, 30); !errors.Is(err, profile.ErrSharedSettingsDiverged) {
		t.Fatalf("edit divergent member: %v", err)
	}
	scope := profile.Scope{Region: "mykolaiv", Operator: "obl", Queue: "9.9"}
	if _, err := s.CreateNamedProfile(ctx, 42, profile.Family, scope); !errors.Is(err, profile.ErrSharedSettingsDiverged) {
		t.Fatalf("copy divergent member settings: %v", err)
	}
}

func TestSharedSettingsRollback(t *testing.T) {
	ctx := context.Background()
	s, db := newService(t, profile.Options{})
	configured(t, s, "1.1")
	createNamed(t, s, profile.Work, "1.2")
	createNamed(t, s, profile.Family, "9.9")
	before, err := s.ActiveProfiles(ctx, 42)
	if err != nil {
		t.Fatal(err)
	}
	// Reject the policy append after fan-out and closing the previous policy.
	if _, err := db.Exec(`CREATE TRIGGER reject_quiet_policy BEFORE INSERT ON profile_policy_history
WHEN NEW.kind = 'quiet' BEGIN SELECT RAISE(FAIL, 'quiet policy failure'); END`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SetQuietHours(ctx, 42, &profile.QuietHours{StartMinute: 60, EndMinute: 120}); err == nil {
		t.Fatal("expected the quiet policy write to fail")
	}
	after, err := s.ActiveProfiles(ctx, 42)
	if err != nil || !reflect.DeepEqual(after, before) {
		t.Fatalf("failed quiet update changed profiles: %v, before %+v, after %+v", err, before, after)
	}
	var open, total int
	if err := db.QueryRow(`SELECT COUNT(CASE WHEN effective_to IS NULL THEN 1 END), COUNT(*)
FROM profile_policy_history WHERE user_id = 42 AND kind = 'quiet'`).Scan(&open, &total); err != nil || open != 1 || total != 1 {
		t.Fatalf("failed update changed quiet policy history: open=%d, total=%d, err=%v", open, total, err)
	}
}
