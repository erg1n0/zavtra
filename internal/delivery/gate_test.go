package delivery_test

import (
	"testing"
	"time"

	"energy-mk/internal/delivery"
	"energy-mk/internal/identity"
)

func kyivTime(t *testing.T, value string) time.Time {
	t.Helper()
	location, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		t.Fatalf("load Europe/Kyiv: %v", err)
	}
	parsed, err := time.ParseInLocation("2006-01-02 15:04", value, location)
	if err != nil {
		t.Fatalf("parse %q: %v", value, err)
	}
	return parsed
}
func TestQuietWindowDSTRepeatedHourUsesFirstOccurrence(t *testing.T) {
	location := kyivLocation(t)
	window := delivery.QuietWindow{StartMinute: 3*60 + 30, EndMinute: 4*60 + 30}
	before := time.Date(2025, 10, 26, 0, 29, 0, 0, time.UTC).In(location)
	start := before.Add(time.Minute)
	repeatedBeforeWallStart := time.Date(2025, 10, 26, 1, 15, 0, 0, time.UTC).In(location)
	if window.Contains(before) || !window.Contains(start) || !window.Contains(repeatedBeforeWallStart) {
		t.Fatalf("quiet membership at first occurrence is wrong: before=%v start=%v repeated=%v", window.Contains(before), window.Contains(start), window.Contains(repeatedBeforeWallStart))
	}
}


func activeRecipient() delivery.Recipient {
	return delivery.Recipient{
		UserID:               42,
		ChatID:               42,
		Found:                true,
		NotificationsEnabled: true,
	}
}

func TestDecideSendsWhenNothingSuppresses(t *testing.T) {
	now := kyivTime(t, "2026-11-17 14:00")
	verdict := delivery.Decide(now, delivery.DispatchRules{ExpiresAt: now.Add(time.Hour)}, activeRecipient(), kyivLocation(t))
	if verdict.Action != delivery.ActionSend {
		t.Fatalf("action = %s, want send (%s)", verdict.Action, verdict.Reason)
	}
}

func TestDecideSuppressesDuringQuietHours(t *testing.T) {
	now := kyivTime(t, "2026-11-17 23:30")
	recipient := activeRecipient()
	recipient.QuietHours = &delivery.QuietWindow{StartMinute: 23 * 60, EndMinute: 7 * 60}
	verdict := delivery.Decide(now, delivery.DispatchRules{ExpiresAt: now.Add(2 * time.Hour)}, recipient, kyivLocation(t))
	if verdict.Action != delivery.ActionSuppress {
		t.Fatalf("action = %s, want suppress", verdict.Action)
	}
	if verdict.Reason != "quiet_hours" {
		t.Fatalf("reason = %q, want quiet_hours", verdict.Reason)
	}
}

func TestDecideDefersUntilQuietWindowEnds(t *testing.T) {
	now := kyivTime(t, "2026-11-17 23:30")
	recipient := activeRecipient()
	recipient.QuietHours = &delivery.QuietWindow{StartMinute: 23 * 60, EndMinute: 7 * 60}
	verdict := delivery.Decide(now, delivery.DispatchRules{ExpiresAt: now.Add(12 * time.Hour), Quiet: delivery.QuietDefer}, recipient, kyivLocation(t))
	if verdict.Action != delivery.ActionDefer {
		t.Fatalf("action = %s, want defer", verdict.Action)
	}
	want := kyivTime(t, "2026-11-18 07:00")
	if !verdict.Until.Equal(want) {
		t.Fatalf("defer until = %s, want %s", verdict.Until, want)
	}
}

func TestDecideExpiresWhenDeferralOutlivesRelevance(t *testing.T) {
	now := kyivTime(t, "2026-11-17 23:30")
	recipient := activeRecipient()
	recipient.QuietHours = &delivery.QuietWindow{StartMinute: 23 * 60, EndMinute: 7 * 60}
	verdict := delivery.Decide(now, delivery.DispatchRules{ExpiresAt: kyivTime(t, "2026-11-18 06:00"), Quiet: delivery.QuietDefer}, recipient, kyivLocation(t))
	if verdict.Action != delivery.ActionExpire {
		t.Fatalf("action = %s, want expire (%s)", verdict.Action, verdict.Reason)
	}
}

func TestDecideSuppressesUnderIndefinitePause(t *testing.T) {
	now := kyivTime(t, "2026-11-17 12:00")
	recipient := activeRecipient()
	recipient.NotificationsEnabled = false
	verdict := delivery.Decide(now, delivery.DispatchRules{ExpiresAt: now.Add(24 * time.Hour), Quiet: delivery.QuietDefer}, recipient, kyivLocation(t))
	if verdict.Action != delivery.ActionSuppress {
		t.Fatalf("action = %s, want suppress (%s)", verdict.Action, verdict.Reason)
	}
	if verdict.Reason != "manual_pause_indefinite" {
		t.Fatalf("reason = %q, want manual_pause_indefinite", verdict.Reason)
	}
	if !verdict.Until.IsZero() {
		t.Fatalf("until = %s, want no resume instant", verdict.Until)
	}
}

func TestDecideEmergencyBypassOnlyForOptedInUser(t *testing.T) {
	now := kyivTime(t, "2026-11-17 23:30")
	window := &delivery.QuietWindow{StartMinute: 23 * 60, EndMinute: 7 * 60}
	rules := delivery.DispatchRules{ExpiresAt: now.Add(time.Hour), Emergency: true}

	optedIn := activeRecipient()
	optedIn.QuietHours = window
	optedIn.EmergencyBypass = true
	if verdict := delivery.Decide(now, rules, optedIn, kyivLocation(t)); verdict.Action != delivery.ActionSend {
		t.Fatalf("opted-in action = %s, want send", verdict.Action)
	}

	notOptedIn := activeRecipient()
	notOptedIn.QuietHours = window
	if verdict := delivery.Decide(now, rules, notOptedIn, kyivLocation(t)); verdict.Action != delivery.ActionSuppress {
		t.Fatalf("non-opted-in action = %s, want suppress", verdict.Action)
	}
}

func TestDecideCancelsForRecipientState(t *testing.T) {
	now := kyivTime(t, "2026-11-17 12:00")
	rules := delivery.DispatchRules{ExpiresAt: now.Add(time.Hour)}

	missing := activeRecipient()
	missing.Found = false
	if verdict := delivery.Decide(now, rules, missing, kyivLocation(t)); verdict.Action != delivery.ActionCancel {
		t.Fatalf("missing action = %s, want cancel", verdict.Action)
	}

	deleting := activeRecipient()
	deleting.DeletionRequested = true
	if verdict := delivery.Decide(now, rules, deleting, kyivLocation(t)); verdict.Action != delivery.ActionCancel {
		t.Fatalf("deletion action = %s, want cancel", verdict.Action)
	}

	blocked := activeRecipient()
	blocked.Blocked = true
	if verdict := delivery.Decide(now, rules, blocked, kyivLocation(t)); verdict.Action != delivery.ActionBlock {
		t.Fatalf("blocked action = %s, want block", verdict.Action)
	}
}

func TestDecideExpiresBeforeSend(t *testing.T) {
	now := kyivTime(t, "2026-11-17 12:00")
	verdict := delivery.Decide(now, delivery.DispatchRules{ExpiresAt: now}, activeRecipient(), kyivLocation(t))
	if verdict.Action != delivery.ActionExpire {
		t.Fatalf("action = %s, want expire", verdict.Action)
	}
}

func TestQuietWindowCrossesMidnight(t *testing.T) {
	window := delivery.QuietWindow{StartMinute: 23 * 60, EndMinute: 7 * 60}
	inside := kyivTime(t, "2026-11-18 02:00")
	outside := kyivTime(t, "2026-11-18 12:00")
	if !window.Contains(inside) {
		t.Fatal("window does not contain 02:00")
	}
	if window.Contains(outside) {
		t.Fatal("window contains 12:00")
	}
	end := window.EndAfter(kyivTime(t, "2026-11-17 23:30"))
	if want := kyivTime(t, "2026-11-18 07:00"); !end.Equal(want) {
		t.Fatalf("end = %s, want %s", end, want)
	}
}

func TestRecipientPauseActivity(t *testing.T) {
	active := activeRecipient()
	if active.PauseActiveAt() {
		t.Fatal("active recipient reported paused")
	}
	silenced := activeRecipient()
	silenced.NotificationsEnabled = false
	if !silenced.PauseActiveAt() {
		t.Fatal("indefinite silence not detected")
	}
}

func kyivLocation(t *testing.T) *time.Location {
	t.Helper()
	location, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		t.Fatalf("load Europe/Kyiv: %v", err)
	}
	return location
}

var _ identity.UserID
