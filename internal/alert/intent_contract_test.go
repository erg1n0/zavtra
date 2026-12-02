package alert_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/apperr"
	"energy-mk/internal/identity"
	"energy-mk/internal/schedule/model"
)

// contractIntent builds a fully populated, valid intent. Each rejection case
// below changes one field so a failure identifies the invariant that broke.
func contractIntent(t *testing.T) alert.Intent {
	t.Helper()
	notBefore := at(t, "2026-11-23", "12:00")
	payload := alert.Payload{Kind: alert.KindStart, ProfileID: "profile-1", Text: "test body"}
	encoded, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}
	return alert.Intent{
		ID:          "start|profile-1|iv-1",
		DedupKey:    "start|profile-1|iv-1",
		UserID:      identity.UserID(1001),
		ProfileID:   "profile-1",
		Kind:        alert.KindStart,
		Payload:     encoded,
		PayloadHash: "payload-hash-1",
		State:       alert.StatePending,
		NotBefore:   notBefore,
		ExpiresAt:   notBefore.Add(30 * time.Minute),
		CreatedAt:   notBefore,
		UpdatedAt:   notBefore,
	}
}

func contractPayload(t *testing.T, intent alert.Intent, primary *alert.Item) alert.Intent {
	t.Helper()
	payload := alert.Payload{Kind: intent.Kind, Primary: primary, Text: "test body"}
	encoded, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}
	intent.Payload = encoded
	return intent
}

func requireIntentSentinel(t *testing.T, err, want error) {
	t.Helper()
	if want == nil {
		if err != nil {
			t.Fatalf("error = %v, want nil", err)
		}
		return
	}
	if !errors.Is(err, want) {
		t.Fatalf("error = %v, want errors.Is %v", err, want)
	}
}

func TestIntentValidateAcceptsCanonicalIntent(t *testing.T) {
	if err := contractIntent(t).Validate(); err != nil {
		t.Fatalf("valid intent rejected: %v", err)
	}
}

func TestIntentValidateRejectsInvalidFields(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*alert.Intent)
		want   string
	}{
		{"missing dedup key", func(i *alert.Intent) { i.DedupKey = "" }, "missing dedup key"},
		{"missing intent id", func(i *alert.Intent) { i.ID = "" }, "missing intent id"},
		{"missing user id", func(i *alert.Intent) { i.UserID = 0 }, "missing user id"},
		{"missing profile id", func(i *alert.Intent) { i.ProfileID = "" }, "missing profile id"},
		{"unknown kind", func(i *alert.Intent) { i.Kind = alert.Kind("future_kind") }, `unknown intent kind "future_kind"`},
		{"empty kind", func(i *alert.Intent) { i.Kind = alert.Kind("") }, `unknown intent kind ""`},
		{"missing state", func(i *alert.Intent) { i.State = "" }, "missing intent state"},
		{"zero not before", func(i *alert.Intent) { i.NotBefore = time.Time{} }, "missing intent time bounds"},
		{"zero expires at", func(i *alert.Intent) { i.ExpiresAt = time.Time{} }, "missing intent time bounds"},
		{"expires before due", func(i *alert.Intent) { i.ExpiresAt = i.NotBefore.Add(-time.Nanosecond) }, "intent expires before it is due"},
		{"nil payload", func(i *alert.Intent) { i.Payload = nil }, "missing payload"},
		{"empty payload", func(i *alert.Intent) { i.Payload = []byte{} }, "missing payload"},
		{"missing payload hash", func(i *alert.Intent) { i.PayloadHash = "" }, "missing payload hash"},
		{"zero width window is allowed", func(i *alert.Intent) { i.ExpiresAt = i.NotBefore }, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			intent := contractIntent(t)
			tc.mutate(&intent)
			err := intent.Validate()
			if tc.want == "" {
				if err != nil {
					t.Fatalf("valid intent rejected: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("expected rejection containing %q, got nil", tc.want)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %q, want it to contain %q", err.Error(), tc.want)
			}
		})
	}
}

func TestIntentValidateAcceptsEveryCanonicalKindAndState(t *testing.T) {
	kinds := []alert.Kind{
		alert.KindPrewarning, alert.KindLateWarning, alert.KindStart, alert.KindChange,
		alert.KindDigest, alert.KindCancellation, alert.KindRestoration,
		alert.KindTomorrowPublication, alert.KindTomorrowRevision,
		alert.KindQuietPrewindow, alert.KindQuietPostwindow, alert.KindResumeSummary,
	}
	for _, kind := range kinds {
		intent := contractIntent(t)
		intent.Kind = kind
		if err := intent.Validate(); err != nil {
			t.Errorf("kind %q rejected: %v", kind, err)
		}
	}
	states := []alert.State{alert.StatePending, alert.StateCancelled, alert.StateSent, alert.StateExpired}
	for _, state := range states {
		intent := contractIntent(t)
		intent.State = state
		if err := intent.Validate(); err != nil {
			t.Errorf("state %q rejected: %v", state, err)
		}
	}
}

func TestIntentDueAndExpiredBoundaries(t *testing.T) {
	intent := contractIntent(t)
	cases := []struct {
		name    string
		at      time.Time
		due     bool
		expired bool
	}{
		{"before not before", intent.NotBefore.Add(-time.Nanosecond), false, false},
		{"at not before", intent.NotBefore, true, false},
		{"just before expiry", intent.ExpiresAt.Add(-time.Nanosecond), true, false},
		{"at expiry", intent.ExpiresAt, false, true},
		{"after expiry", intent.ExpiresAt.Add(time.Nanosecond), false, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := intent.Due(tc.at); got != tc.due {
				t.Errorf("Due(%s) = %v, want %v", tc.at, got, tc.due)
			}
			if got := intent.Expired(tc.at); got != tc.expired {
				t.Errorf("Expired(%s) = %v, want %v", tc.at, got, tc.expired)
			}
		})
	}

	zeroWidth := contractIntent(t)
	zeroWidth.ExpiresAt = zeroWidth.NotBefore
	if zeroWidth.Due(zeroWidth.NotBefore.Add(-time.Nanosecond)) {
		t.Error("zero-width window due before not before")
	}
	if zeroWidth.Due(zeroWidth.NotBefore) {
		t.Error("zero-width window due at expiry instant")
	}
	if !zeroWidth.Expired(zeroWidth.NotBefore) {
		t.Error("zero-width window not expired at its expiry instant")
	}
}

func TestIntentRevalidateFreshnessAndStateMatrix(t *testing.T) {
	now := at(t, "2026-11-23", "12:00")
	base := contractPayload(t, contractIntent(t), nil)
	cases := []struct {
		name  string
		kind  alert.Kind
		state model.PublicationState
		fresh bool
		want  error
	}{
		{"fresh scheduled start", alert.KindStart, model.StateScheduled, true, nil},
		{"fresh no outages change", alert.KindChange, model.StateNoScheduledOutages, true, nil},
		{"stale scheduled start", alert.KindStart, model.StateScheduled, false, apperr.ErrUnknownSchedule},
		{"fresh unknown", alert.KindStart, model.StateUnknown, true, apperr.ErrUnknownSchedule},
		{"stale unknown", alert.KindStart, model.StateUnknown, false, apperr.ErrUnknownSchedule},
		{"fresh unpublished", alert.KindStart, model.StateUnpublished, true, apperr.ErrNotPublished},
		{"stale unpublished", alert.KindStart, model.StateUnpublished, false, apperr.ErrUnknownSchedule},
		{"non schedule derived resume stays allowed when stale", alert.KindResumeSummary, model.StateUnknown, false, nil},
		{"non schedule derived resume ignores unpublished", alert.KindResumeSummary, model.StateUnpublished, true, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			intent := base
			intent.Kind = tc.kind
			requireIntentSentinel(t, intent.Revalidate(now, tc.state, tc.fresh), tc.want)
		})
	}
}

func TestIntentRevalidateRejectsExpiredBeforeFreshness(t *testing.T) {
	for _, kind := range []alert.Kind{alert.KindStart, alert.KindResumeSummary} {
		t.Run(string(kind), func(t *testing.T) {
			intent := contractIntent(t)
			intent.Kind = kind
			requireIntentSentinel(t, intent.Revalidate(intent.ExpiresAt, model.StateUnknown, false), apperr.ErrExpiredIntent)
		})
	}
}

func TestIntentRevalidatePrimaryEndBoundary(t *testing.T) {
	now := at(t, "2026-11-23", "12:00")
	end := now.Add(time.Minute)
	primary := &alert.Item{ID: "iv-1", Start: now.Add(-time.Hour), End: end}
	intent := contractPayload(t, contractIntent(t), primary)
	// Keep the intent itself in date so only the primary-end relevance rule decides.
	intent.ExpiresAt = end.Add(2 * time.Hour)
	cases := []struct {
		name string
		kind alert.Kind
		at   time.Time
		want error
	}{
		{"start just before end", alert.KindStart, end.Add(-time.Nanosecond), nil},
		{"start at end", alert.KindStart, end, apperr.ErrExpiredIntent},
		{"start after end", alert.KindStart, end.Add(time.Nanosecond), apperr.ErrExpiredIntent},
		{"prewarning after end", alert.KindPrewarning, end.Add(time.Minute), apperr.ErrExpiredIntent},
		{"cancellation after end", alert.KindCancellation, end.Add(time.Minute), apperr.ErrExpiredIntent},
		{"restoration at end", alert.KindRestoration, end, nil},
		{"restoration after end", alert.KindRestoration, end.Add(time.Hour), nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			current := intent
			current.Kind = tc.kind
			requireIntentSentinel(t, current.Revalidate(tc.at, model.StateScheduled, true), tc.want)
		})
	}
}

func TestIntentRevalidateDecodeErrorBoundary(t *testing.T) {
	intent := contractIntent(t)
	intent.Payload = []byte("{not json")
	if err := intent.Revalidate(intent.NotBefore, model.StateScheduled, true); err == nil {
		t.Fatal("schedule-derived intent with malformed payload accepted")
	} else if !strings.Contains(err.Error(), "decode intent") {
		t.Fatalf("error = %q, want decode failure", err.Error())
	}
	intent.Kind = alert.KindResumeSummary
	if err := intent.Revalidate(intent.NotBefore, model.StateUnknown, false); err != nil {
		t.Fatalf("non-schedule intent decoded its payload: %v", err)
	}
}

func newDedupHarness(t *testing.T) *harness {
	t.Helper()
	now := at(t, "2026-11-23", "13:45")
	label := "2026-11-23"
	iv := interval("iv-1400", label, "14:00", "15:00", model.CertaintyDefinite)
	return newHarness(t, now, defaultProfile(), scheduledSnapshot(label, now, iv))
}

func TestEvaluatorRepeatedRunDoesNotDuplicateIntent(t *testing.T) {
	h := newDedupHarness(t)
	first, err := h.evaluator.Run(context.Background())
	if err != nil {
		t.Fatalf("first evaluation: %v", err)
	}
	if first.Created != 1 || len(h.store.inserted) != 1 {
		t.Fatalf("first run created %d intents, inserted %d, want 1 and 1", first.Created, len(h.store.inserted))
	}
	queued := h.store.inserted[0]
	if queued.ID != queued.DedupKey || queued.PayloadHash == "" {
		t.Fatalf("intent identity/hash not deterministic: id=%q key=%q hash=%q", queued.ID, queued.DedupKey, queued.PayloadHash)
	}
	second, err := h.evaluator.Run(context.Background())
	if err != nil {
		t.Fatalf("second evaluation: %v", err)
	}
	if second.Created != 0 || len(h.store.inserted) != 1 {
		t.Fatalf("second run created %d intents, inserted %d, want 0 and 1", second.Created, len(h.store.inserted))
	}
	if pending := h.store.pending(); len(pending) != 1 || pending[0].DedupKey != queued.DedupKey {
		t.Fatalf("pending intents after repeat = %v, want only %q", pending, queued.DedupKey)
	}
}

// TestEvaluatorReusesCancelledDedupKey proves a cancelled intent carries no
// delivery promise: a later evaluation that still needs the notification
// revives the same deterministic key instead of being blocked forever.
func TestEvaluatorReusesCancelledDedupKey(t *testing.T) {
	h := newDedupHarness(t)
	h.run(t)
	queued := h.store.inserted[0]
	if err := h.store.Cancel(context.Background(), []string{queued.DedupKey}); err != nil {
		t.Fatalf("cancel intent: %v", err)
	}
	report, err := h.evaluator.Run(context.Background())
	if err != nil {
		t.Fatalf("evaluation after cancellation: %v", err)
	}
	if report.Created != 1 || len(h.store.inserted) != 2 {
		t.Fatalf("cancelled key was not reused: created %d, inserted %d", report.Created, len(h.store.inserted))
	}
	stored, ok := h.store.intents[queued.DedupKey]
	if !ok || stored.State != alert.StatePending {
		t.Fatalf("cancelled intent not revived: stored=%+v ok=%v", stored, ok)
	}
	if pending := h.store.pending(); len(pending) != 1 || pending[0].DedupKey != queued.DedupKey {
		t.Fatalf("pending intents after revival = %v, want only %q", pending, queued.DedupKey)
	}
}

// TestEvaluatorKeepsAcceptedDedupKeyReserved proves an accepted or uncertain
// send blocks the duplicate under its deterministic key.
func TestEvaluatorKeepsAcceptedDedupKeyReserved(t *testing.T) {
	for _, state := range []alert.State{alert.StateSent, alert.State("uncertain")} {
		t.Run(string(state), func(t *testing.T) {
			h := newDedupHarness(t)
			h.run(t)
			queued := h.store.inserted[0]
			stored := h.store.intents[queued.DedupKey]
			stored.State = state
			h.store.intents[queued.DedupKey] = stored
			report, err := h.evaluator.Run(context.Background())
			if err != nil {
				t.Fatalf("evaluation after %s: %v", state, err)
			}
			if report.Created != 0 || len(h.store.inserted) != 1 {
				t.Fatalf("%s key was reused: created %d, inserted %d", state, report.Created, len(h.store.inserted))
			}
			if got := h.store.intents[queued.DedupKey].State; got != state {
				t.Fatalf("persisted state = %q, want %q", got, state)
			}
		})
	}
}
