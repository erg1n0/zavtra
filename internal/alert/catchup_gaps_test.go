package alert_test

import (
	"encoding/json"
	"testing"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/schedule/model"
)

// cgItem renders a model interval as the payload item the evaluator persists.
func cgItem(iv model.Interval, startLocal, endLocal string) alert.Item {
	return alert.Item{
		ID:         iv.ID,
		Start:      iv.Start,
		End:        iv.End,
		StartLocal: startLocal,
		EndLocal:   endLocal,
		Certainty:  iv.Certainty,
	}
}

// cgSeed stores one hand-built legacy intent without going through the
// evaluator, as a previous deployment would have left it.
func cgSeed(t *testing.T, h *harness, intent alert.Intent) alert.Intent {
	t.Helper()
	payload := alert.Payload{Kind: intent.Kind, ProfileID: intent.ProfileID, Text: "legacy body"}
	encoded, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal legacy payload: %v", err)
	}
	intent.Payload = encoded
	if intent.PayloadHash == "" {
		intent.PayloadHash = "legacy-hash"
	}
	if intent.CreatedAt.IsZero() {
		intent.CreatedAt = intent.NotBefore
	}
	if intent.UpdatedAt.IsZero() {
		intent.UpdatedAt = intent.NotBefore
	}
	h.store.intents[intent.DedupKey] = intent
	return intent
}

func cgLegacyWarning(t *testing.T, profile alert.Profile, iv model.Interval, notBefore, expiresAt time.Time) alert.Intent {
	t.Helper()
	payload := alert.Payload{
		Kind:      alert.KindPrewarning,
		ProfileID: profile.ID,
		Primary:   new(cgItem(iv, "10:00", "11:00")),
		Text:      "legacy body",
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal legacy payload: %v", err)
	}
	return alert.Intent{
		ID:          "pw|" + profile.ID + "|" + iv.ID,
		DedupKey:    "pw|" + profile.ID + "|ranok|" + iv.ID,
		UserID:      profile.UserID,
		ProfileID:   profile.ID,
		Kind:        alert.KindPrewarning,
		Payload:     encoded,
		PayloadHash: "legacy-hash",
		State:       alert.StatePending,
		NotBefore:   notBefore,
		ExpiresAt:   expiresAt,
		CreatedAt:   notBefore,
		UpdatedAt:   notBefore,
	}
}

func cgCancelled(h *harness, key string) bool {
	for _, cancelled := range h.store.cancelled {
		if cancelled == key {
			return true
		}
	}
	return false
}

// TestPostQuietKeepsLegacyPendingAndClaimedWork locks the approved cutover
// exception: work without reliable quiet provenance keeps existing delivery
// rules even when its not_before falls inside the just-ended quiet occurrence.
func TestPostQuietKeepsLegacyPendingAndClaimedWork(t *testing.T) {
	cases := []struct {
		name  string
		state alert.State
	}{
		{name: "pending", state: alert.StatePending},
		{name: "claimed", state: alert.State("processing")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			now := at(t, "2026-11-17", "08:10")
			profile := defaultProfile()
			profile.Settings.Quiet = &alert.QuietWindow{StartMinute: 22 * 60, EndMinute: 8 * 60}
			iv := interval("iv-legacy", "2026-11-17", "10:00", "11:00", model.CertaintyDefinite)
			h := newHarness(t, now, profile, scheduledSnapshot("2026-11-17", at(t, "2026-11-17", "07:00"), iv))
			legacy := cgLegacyWarning(t, profile, iv, at(t, "2026-11-17", "06:00"), at(t, "2026-11-17", "11:00"))
			legacy.State = tc.state
			cgSeed(t, h, legacy)

			h.run(t)

			stored, ok := h.store.intents[legacy.DedupKey]
			if !ok {
				t.Fatal("legacy intent disappeared from the outbox")
			}
			if stored.State != tc.state {
				t.Fatalf("legacy state = %s, want %s", stored.State, tc.state)
			}
			if !stored.NotBefore.Equal(legacy.NotBefore) || !stored.ExpiresAt.Equal(legacy.ExpiresAt) {
				t.Fatalf("legacy bounds changed: not_before=%s expires_at=%s", stored.NotBefore, stored.ExpiresAt)
			}
			if cgCancelled(h, legacy.DedupKey) {
				t.Fatal("legacy work was selectively cancelled from inferred attribution")
			}
		})
	}
}

// TestPostQuietKeepsLegacyWorkAfterSettingChange proves a changed or removed
// quiet setting cannot retroactively attribute existing work.
func TestPostQuietKeepsLegacyWorkAfterSettingChange(t *testing.T) {
	cases := []struct {
		name  string
		quiet *alert.QuietWindow
	}{
		{name: "removed", quiet: nil},
		{name: "changed", quiet: &alert.QuietWindow{StartMinute: 60, EndMinute: 120}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			now := at(t, "2026-11-17", "08:10")
			profile := defaultProfile()
			profile.Settings.Quiet = tc.quiet
			iv := interval("iv-legacy", "2026-11-17", "10:00", "11:00", model.CertaintyDefinite)
			h := newHarness(t, now, profile, scheduledSnapshot("2026-11-17", at(t, "2026-11-17", "07:00"), iv))
			legacy := cgLegacyWarning(t, profile, iv, at(t, "2026-11-17", "06:00"), at(t, "2026-11-17", "11:00"))
			cgSeed(t, h, legacy)

			h.run(t)

			stored, ok := h.store.intents[legacy.DedupKey]
			if !ok || stored.State != alert.StatePending {
				t.Fatalf("legacy intent = %+v, want untouched pending work", stored)
			}
			if cgCancelled(h, legacy.DedupKey) {
				t.Fatal("legacy work was cancelled from the current or absent setting")
			}
		})
	}
}

// TestPostQuietCatchupUsesPerProfileOccurrence proves each profile compares
// against its own most recent completed quiet occurrence.
func TestPostQuietCatchupUsesPerProfileOccurrence(t *testing.T) {
	now := at(t, "2026-11-17", "08:05")
	label := "2026-11-17"
	longQuiet := defaultProfile()
	longQuiet.ID = "profile-long"
	longQuiet.Settings.Quiet = &alert.QuietWindow{StartMinute: 22 * 60, EndMinute: 8 * 60}
	shortQuiet := defaultProfile()
	shortQuiet.ID = "profile-short"
	shortQuiet.Settings.Quiet = &alert.QuietWindow{StartMinute: 22 * 60, EndMinute: 6 * 60}

	t.Run("observed change", func(t *testing.T) {
		previous := emptySnapshot(label, at(t, label, "06:00"))
		added := interval("iv-added", label, "10:00", "11:00", model.CertaintyDefinite)
		current := scheduledSnapshot(label, at(t, label, "07:00"), added)
		h := newHarness(t, now, longQuiet, previous, current)
		h.profiles.profiles = append(h.profiles.profiles, shortQuiet)

		h.run(t)

		if got := h.store.byKind(alert.KindChange); len(got) != 1 || got[0].ProfileID != shortQuiet.ID {
			t.Fatalf("changes = %+v, want one for %s only", got, shortQuiet.ID)
		}
	})

	t.Run("late warning", func(t *testing.T) {
		started := interval("iv-started", label, "07:00", "09:30", model.CertaintyDefinite)
		snapshot := scheduledSnapshot(label, at(t, label, "07:00"), started)
		h := newHarness(t, now, longQuiet, snapshot)
		h.profiles.profiles = append(h.profiles.profiles, shortQuiet)

		h.run(t)

		if got := h.store.byKind(alert.KindLateWarning); len(got) != 1 || got[0].ProfileID != shortQuiet.ID {
			t.Fatalf("late warnings = %+v, want one for %s only", got, shortQuiet.ID)
		}
	})
}

// TestQuietSuppressionLeavesAnnouncementsUnchanged proves schedule catch-up
// suppression never cancels or defers announcement or emergency work. Those
// kinds are owned by the announcement slice and keep their own delivery rules.
func TestQuietSuppressionLeavesAnnouncementsUnchanged(t *testing.T) {
	label := "2026-11-17"
	profile := defaultProfile()
	profile.Settings.Quiet = &alert.QuietWindow{StartMinute: 22 * 60, EndMinute: 8 * 60}
	iv := interval("iv-sched", label, "10:00", "11:00", model.CertaintyDefinite)
	h := newHarness(t, at(t, label, "23:00"), profile, scheduledSnapshot(label, at(t, label, "22:30"), iv))

	announcements := []alert.Intent{
		{ID: "ann-1", DedupKey: "announcement-1", UserID: profile.UserID, ProfileID: profile.ID,
			Kind: alert.Kind("announcement"), State: alert.StatePending,
			NotBefore: at(t, label, "23:00"), ExpiresAt: at(t, "2026-11-18", "09:00")},
		{ID: "ann-emergency", DedupKey: "announcement-emergency", UserID: profile.UserID, ProfileID: profile.ID,
			Kind: alert.Kind("announcement"), State: alert.StatePending,
			NotBefore: at(t, label, "23:00"), ExpiresAt: at(t, "2026-11-18", "09:00")},
	}
	for _, intent := range announcements {
		cgSeed(t, h, intent)
	}
	schedule := cgLegacyWarning(t, profile, iv, at(t, label, "23:00"), at(t, label, "11:00"))
	cgSeed(t, h, schedule)

	h.run(t)

	if !cgCancelled(h, schedule.DedupKey) {
		t.Fatal("schedule work during quiet was not cancelled by existing rules")
	}
	for _, want := range announcements {
		stored, ok := h.store.intents[want.DedupKey]
		if !ok || stored.State != alert.StatePending {
			t.Fatalf("announcement %s state = %+v, want untouched pending", want.DedupKey, stored)
		}
		if !stored.NotBefore.Equal(want.NotBefore) {
			t.Fatalf("announcement %s was deferred to %s", want.DedupKey, stored.NotBefore)
		}
		if cgCancelled(h, want.DedupKey) {
			t.Fatalf("announcement %s was cancelled by schedule suppression", want.DedupKey)
		}
	}

	h.clock.Set(at(t, "2026-11-18", "08:05"))
	h.run(t)

	for _, want := range announcements {
		stored, ok := h.store.intents[want.DedupKey]
		if !ok || stored.State != alert.StatePending {
			t.Fatalf("post-quiet announcement %s state = %+v, want untouched pending", want.DedupKey, stored)
		}
	}
}
