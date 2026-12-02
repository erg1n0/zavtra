package alert_test

import (
	"strings"
	"testing"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/schedule/model"
)

// TestEvaluatorProfileScopedAtMostOnceKeys runs the production evaluator twice
// for two profiles of one member that observe the same interval identity in
// different scopes. The deduplication key is profile-scoped, so each profile
// gets exactly one pre-warning and the second pass creates no new intent. No
// cross-profile deduplication exists: the sibling's key never suppresses the
// other profile's work.
func TestEvaluatorProfileScopedAtMostOnceKeys(t *testing.T) {
	now := at(t, "2026-11-17", "13:56")
	label := "2026-11-17"
	settings := sharedFanoutSettings()
	settings.Lead = 15 * time.Minute
	home, work := fanoutProfiles(settings)

	// Both profiles observe the same source interval identity, which is the
	// sharpest case for a key that must stay profile-scoped.
	h := newHarness(t, now, home,
		fanoutSnapshot(t, label, now, home.Region, home.Operator,
			interval("shared-iv", label, "14:00", "15:00", model.CertaintyDefinite)),
		fanoutSnapshot(t, label, now, work.Region, work.Operator,
			interval("shared-iv", label, "14:00", "15:00", model.CertaintyDefinite)),
	)
	h.profiles.profiles = []alert.Profile{home, work}

	h.run(t)
	h.run(t)

	intents := h.store.byKind(alert.KindPrewarning)
	if len(intents) != 2 {
		t.Fatalf("prewarning intents = %d, want exactly one per profile: %+v", len(intents), intents)
	}
	seen := make(map[string]string, 2)
	keyByProfile := make(map[string]string, 2)
	for _, intent := range intents {
		if prior, ok := seen[intent.DedupKey]; ok {
			t.Fatalf("two profiles share dedup key %q (%s and %s)", intent.DedupKey, prior, intent.ProfileID)
		}
		seen[intent.DedupKey] = intent.ProfileID
		keyByProfile[intent.ProfileID] = intent.DedupKey
		if !strings.Contains(intent.DedupKey, "|"+intent.ProfileID+"|") {
			t.Fatalf("dedup key %q is not scoped to profile %s", intent.DedupKey, intent.ProfileID)
		}
		if !strings.HasSuffix(intent.DedupKey, "|shared-iv") {
			t.Fatalf("dedup key %q does not carry the shared interval identity", intent.DedupKey)
		}
	}
	for _, want := range []alert.Profile{home, work} {
		if keyByProfile[want.ID] == "" {
			t.Fatalf("profile %s has no profile-scoped prewarning key: %v", want.ID, seen)
		}
	}
	// The repeated pass reserved both existing keys and inserted nothing new.
	if len(h.store.inserted) != 2 {
		t.Fatalf("insert attempts = %d, want 2 total across both passes", len(h.store.inserted))
	}
}
