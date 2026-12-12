package alert_test

import (
	"strings"
	"testing"

	"energy-mk/internal/alert"
	"energy-mk/internal/schedule/model"
)

// TestTomorrowPublicationFitsAtLegacyTompubKey pins the single-part path: a
// tomorrow timeline that fits in one message is enqueued at the legacy
// `tompub|` dedup key, never at the frozen multipart group key.
func TestTomorrowPublicationFitsAtLegacyTompubKey(t *testing.T) {
	now := at(t, "2026-11-24", "20:00")
	label := kyivDay(t, now, 1)
	iv := interval("iv-tomorrow", label, "14:00", "15:00", model.CertaintyDefinite)
	h := newHarness(t, now, defaultProfile(), scheduledSnapshot(label, now, iv))

	h.run(t)

	got := h.store.byKind(alert.KindTomorrowPublication)
	if len(got) != 1 {
		t.Fatalf("tomorrow publication intents = %d, want 1", len(got))
	}
	intent := got[0]
	wantKey := "tompub|profile-1|ranok|" + label
	if intent.DedupKey != wantKey {
		t.Fatalf("dedup key = %q, want legacy tompub key %q", intent.DedupKey, wantKey)
	}
	for key := range h.store.intents {
		if strings.HasPrefix(key, "tompub-group|") {
			t.Fatalf("single-part publication froze a group key %q; want the legacy key only", key)
		}
	}
	payload := decode(t, intent)
	if payload.DateLabel != label {
		t.Errorf("payload date label = %q, want %q", payload.DateLabel, label)
	}
	if !intent.ExpiresAt.Equal(at(t, label, "00:00")) {
		t.Errorf("expires_at = %s, want end of tomorrow %s", intent.ExpiresAt, at(t, label, "00:00"))
	}
}

// TestTomorrowPublicationPersistedReevaluationDoesNotDuplicate pins that a
// second evaluation with the publication intent already persisted keeps
// exactly one pending intent at the legacy tompub key: the reserved key
// holds the delivery promise and the reevaluation stays silent.
func TestTomorrowPublicationPersistedReevaluationDoesNotDuplicate(t *testing.T) {
	now := at(t, "2026-11-24", "20:00")
	label := kyivDay(t, now, 1)
	iv := interval("iv-tomorrow", label, "14:00", "15:00", model.CertaintyDefinite)
	h := newHarness(t, now, defaultProfile(), scheduledSnapshot(label, now, iv))

	h.run(t)
	h.run(t)

	got := h.store.byKind(alert.KindTomorrowPublication)
	if len(got) != 1 {
		t.Fatalf("pending tomorrow publication intents after reevaluation = %d, want 1", len(got))
	}
	intent := got[0]
	wantKey := "tompub|profile-1|ranok|" + label
	if intent.DedupKey != wantKey {
		t.Fatalf("dedup key = %q, want %q", intent.DedupKey, wantKey)
	}
	inserted := 0
	for _, saved := range h.store.inserted {
		if saved.DedupKey == wantKey {
			inserted++
		}
	}
	if inserted != 1 {
		t.Fatalf("insertions at %q = %d, want 1 across both runs", wantKey, inserted)
	}
	if got := len(h.store.cancelled); got != 0 {
		t.Fatalf("cancelled keys = %d, want 0 for a reevaluation of an unchanged publication", got)
	}
}
