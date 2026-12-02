package announcement_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/announcement"
	"energy-mk/internal/apperr"
	"energy-mk/internal/delivery"
	"energy-mk/internal/identity"
)

func members() []announcement.Member {
	return []announcement.Member{
		{UserID: 1, Region: "mk", Operator: "obl", Queue: "1.1", Active: true},
		{UserID: 2, Region: "mk", Operator: "obl", Queue: "1.2", Active: true},
		{UserID: 3, Region: "dp", Operator: "dnem", Queue: "1.1", Active: true},
		{UserID: 4, Region: "mk", Operator: "obl", Queue: "1.1", Active: true, Blocked: true},
		{UserID: 5, Region: "dp", Operator: "cek", Queue: "2.1", Active: true, DeletionRequested: true},
	}
}

func TestAudienceSelectionAndPreScheduleCount(t *testing.T) {
	h := newHarness(t, members()...)
	cases := map[string]struct {
		selector string
		want     int
	}{
		"all":       {"all", 3},
		"region":    {"region:mk", 2},
		"operator":  {"operator:dp:dnem", 1},
		"queue":     {"queue:mk:obl:1.1", 1},
		"empty set": {"region:odesa", 0},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			audience, err := announcement.ParseAudience(tc.selector)
			if err != nil {
				t.Fatalf("parse audience: %v", err)
			}
			got, err := h.service.CountAudience(context.Background(), audience)
			if err != nil {
				t.Fatalf("count audience: %v", err)
			}
			if got != tc.want {
				t.Fatalf("count = %d, want %d", got, tc.want)
			}
		})
	}
	if _, err := announcement.ParseAudience("region:"); err == nil {
		t.Fatal("accepted malformed audience")
	}
}

func TestPreviewIsRequiredAndDeliveryUsesPreviewedText(t *testing.T) {
	h := newHarness(t, members()...)
	draft := validDraft()
	draft.Body = "<i>Тест</i> 10 < 20 & more"
	created, err := h.service.Create(context.Background(), "admin-1", draft, announcement.CreateOptions{})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	at := h.clock.now.Add(time.Hour)
	if _, err := h.service.Schedule(context.Background(), "admin-1", created.ID, at); err == nil {
		t.Fatal("scheduled without a preview")
	} else {
		var validation *apperr.ValidationError
		if !errors.As(err, &validation) || validation.Field != "preview" {
			t.Fatalf("error = %v, want preview validation", err)
		}
	}
	preview, err := h.service.Preview(context.Background(), "admin-1", created.ID)
	if err != nil {
		t.Fatalf("preview: %v", err)
	}
	if preview.Recipients != 3 || preview.Audience != "all" {
		t.Fatalf("preview audience = %s/%d, want all/3", preview.Audience, preview.Recipients)
	}
	h.schedule(t, created.ID, at)
	h.clock.advance(2 * time.Hour)
	h.dispatch(t, created.ID)
	if len(h.dispatcher.requests) != 1 {
		t.Fatalf("dispatch requests = %d, want 1", len(h.dispatcher.requests))
	}
	if got := h.dispatcher.requests[0].Text; got != preview.Text {
		t.Fatalf("delivered text = %q, want preview %q", got, preview.Text)
	}
	if recipients := h.dispatcher.requests[0].Recipients; len(recipients) != 3 {
		t.Fatalf("dispatch recipients = %v, want three eligible users", recipients)
	}
	for _, excluded := range []identity.UserID{4, 5} {
		for _, recipient := range h.dispatcher.requests[0].Recipients {
			if recipient == excluded {
				t.Fatalf("dispatch included ineligible user %d", excluded)
			}
		}
	}
}

func TestExpiryBeforeDispatchSendsNothing(t *testing.T) {
	h := newHarness(t, members()...)
	at := h.clock.now.Add(time.Hour)
	expiry := h.clock.now.Add(2 * time.Hour)
	draft := validDraft()
	draft.ScheduledAt = &at
	draft.ExpiresAt = &expiry
	created := h.createAndPreview(t, draft)
	h.schedule(t, created.ID, at)
	h.clock.advance(3 * time.Hour)
	result := h.dispatch(t, created.ID)
	if result.Announcement.State != announcement.StateCompleted {
		t.Fatalf("state = %s, want completed", result.Announcement.State)
	}
	if len(h.dispatcher.requests) != 0 {
		t.Fatal("expired announcement was dispatched")
	}
	if last := h.audit.entries[len(h.audit.entries)-1]; last.Outcome != "expired" {
		t.Fatalf("audit outcome = %q, want expired", last.Outcome)
	}
}

func TestCancelBeforeDispatchPreventsSending(t *testing.T) {
	h := newHarness(t, members()...)
	created := h.createAndPreview(t, validDraft())
	at := h.clock.now.Add(time.Hour)
	h.schedule(t, created.ID, at)
	cancelled, err := h.service.Cancel(context.Background(), "admin-1", created.ID)
	if err != nil {
		t.Fatalf("cancel: %v", err)
	}
	if cancelled.State != announcement.StateCancelled {
		t.Fatalf("state = %s, want cancelled", cancelled.State)
	}
	h.clock.advance(2 * time.Hour)
	if _, err := h.service.Dispatch(context.Background(), created.ID); !errors.Is(err, apperr.ErrConflict) {
		t.Fatalf("dispatch error = %v, want conflict", err)
	}
	if len(h.dispatcher.requests) != 0 {
		t.Fatal("cancelled announcement was dispatched")
	}
}

func TestEditBeforeDispatchIsAuditedAndRequiresNewPreview(t *testing.T) {
	h := newHarness(t, members()...)
	created := h.createAndPreview(t, validDraft())
	originalHash := created.ContentHash
	updated, err := h.service.Update(context.Background(), "admin-1", created.ID, announcement.Draft{
		Body: "<b>Новий</b> текст", Priority: announcement.PriorityNormal, Audience: announcement.AllUsers(),
	})
	if err != nil {
		t.Fatalf("update: %v", err)
	}
	if updated.PreviewedAt != nil {
		t.Fatal("edit kept a stale preview")
	}
	var edit *announcement.AuditEntry
	for i := range h.audit.entries {
		if h.audit.entries[i].Action == announcement.AuditActionEdit {
			edit = &h.audit.entries[i]
		}
	}
	if edit == nil {
		t.Fatal("edit was not audited")
	}
	if edit.PreviousContentHash != originalHash || edit.ContentHash == "" || edit.ContentHash == originalHash {
		t.Fatalf("edit hashes = %q -> %q, want %q -> new", edit.PreviousContentHash, edit.ContentHash, originalHash)
	}
	if _, err := h.service.Schedule(context.Background(), "admin-1", created.ID, h.clock.now.Add(time.Hour)); err == nil {
		t.Fatal("scheduled after edit without re-preview")
	}
}

func TestEditIsRejectedAfterDispatchStarts(t *testing.T) {
	h := newHarness(t, members()...)
	created := h.createAndPreview(t, validDraft())
	h.schedule(t, created.ID, h.clock.now)
	h.dispatch(t, created.ID)
	_, err := h.service.Update(context.Background(), "admin-1", created.ID, validDraft())
	if !errors.Is(err, apperr.ErrConflict) {
		t.Fatalf("error = %v, want conflict", err)
	}
}

func TestQuietHoursCombinePriorityAndOptIn(t *testing.T) {
	location := kyiv(t)
	now := time.Date(2026, time.November, 17, 23, 0, 0, 0, location)
	expiry := now.Add(10 * time.Hour)
	quiet := &delivery.QuietWindow{StartMinute: 22 * 60, EndMinute: 7 * 60}
	cases := []struct {
		name     string
		priority announcement.Priority
		optIn    bool
		want     delivery.Action
	}{
		{"normal opted in", announcement.PriorityNormal, true, delivery.ActionDefer},
		{"normal not opted in", announcement.PriorityNormal, false, delivery.ActionDefer},
		{"emergency opted in", announcement.PriorityEmergency, true, delivery.ActionSend},
		{"emergency not opted in", announcement.PriorityEmergency, false, delivery.ActionDefer},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			value := announcement.Announcement{Priority: tc.priority, ExpiresAt: &expiry}
			recipient := delivery.Recipient{UserID: 1, ChatID: 1, Found: true, NotificationsEnabled: true, QuietHours: quiet, EmergencyBypass: tc.optIn}
			verdict := delivery.Decide(now, value.DispatchRules(), recipient, location)
			if verdict.Action != tc.want {
				t.Fatalf("action = %s, want %s (%s)", verdict.Action, tc.want, verdict.Reason)
			}
		})
	}
}

func TestQuietDeferralDropsAtExpiry(t *testing.T) {
	location := kyiv(t)
	now := time.Date(2026, time.November, 17, 23, 0, 0, 0, location)
	expiry := now.Add(2 * time.Hour)
	value := announcement.Announcement{Priority: announcement.PriorityNormal, ExpiresAt: &expiry}
	recipient := delivery.Recipient{UserID: 1, ChatID: 1, Found: true, NotificationsEnabled: true,
		QuietHours: &delivery.QuietWindow{StartMinute: 22 * 60, EndMinute: 7 * 60}}
	verdict := delivery.Decide(now, value.DispatchRules(), recipient, location)
	if verdict.Action != delivery.ActionExpire {
		t.Fatalf("action = %s, want expire", verdict.Action)
	}
}

func TestDuplicateActiveContentRequiresConfirmation(t *testing.T) {
	h := newHarness(t, members()...)
	created := h.createAndPreview(t, validDraft())
	h.schedule(t, created.ID, h.clock.now.Add(time.Hour))
	draft := validDraft()
	match, found, err := h.service.FindActiveMatch(context.Background(), draft)
	if err != nil || !found || match.ID != created.ID {
		t.Fatalf("match = %+v found=%v err=%v, want %q", match, found, err, created.ID)
	}
	if _, err := h.service.Create(context.Background(), "admin-1", draft, announcement.CreateOptions{}); !errors.Is(err, apperr.ErrConflict) {
		t.Fatalf("duplicate create error = %v, want conflict", err)
	}
	confirmed, err := h.service.Create(context.Background(), "admin-1", draft, announcement.CreateOptions{ConfirmDuplicate: true})
	if err != nil {
		t.Fatalf("confirmed duplicate: %v", err)
	}
	if confirmed.ID == created.ID {
		t.Fatal("confirmed duplicate reused the active identifier")
	}
}

func TestRestartResumeDoesNotResendOrAddRecipients(t *testing.T) {
	h := newHarness(t, members()...)
	created := h.createAndPreview(t, validDraft())
	h.schedule(t, created.ID, h.clock.now)
	h.dispatch(t, created.ID)
	if h.dispatcher.recipients(created.ID) != 3 {
		t.Fatalf("ledger = %d, want 3", h.dispatcher.recipients(created.ID))
	}
	h.dispatcher.mark(created.ID, 1, "delivered")
	h.dispatcher.mark(created.ID, 2, "uncertain")
	h.dispatcher.mark(created.ID, 3, "delivered")

	// Simulated restart: the announcement is still dispatching and resumption
	// must use the existing ledger only.
	resumed := h.dispatch(t, created.ID)
	if resumed.Announcement.State != announcement.StateDispatching {
		t.Fatalf("state = %s, want dispatching", resumed.Announcement.State)
	}
	if h.dispatcher.resumes != 1 || len(h.dispatcher.requests) != 1 {
		t.Fatalf("resumes=%d requests=%d, want 1/1", h.dispatcher.resumes, len(h.dispatcher.requests))
	}
	if h.dispatcher.recipients(created.ID) != 3 {
		t.Fatalf("ledger grew to %d after resume", h.dispatcher.recipients(created.ID))
	}
	final, err := h.service.Finalize(context.Background(), created.ID)
	if err != nil {
		t.Fatalf("finalize: %v", err)
	}
	if final.State != announcement.StateCompleted {
		t.Fatalf("state = %s, want completed", final.State)
	}
	var terminal *announcement.AuditEntry
	for i := range h.audit.entries {
		entry := &h.audit.entries[i]
		if entry.Action == announcement.AuditActionDispatch && entry.Outcome != "started" {
			terminal = entry
		}
	}
	if terminal == nil || terminal.Delivered != 2 || terminal.Failed != 1 {
		t.Fatalf("terminal audit = %+v, want delivered 2 failed 1", terminal)
	}
	if _, err := h.service.Dispatch(context.Background(), created.ID); !errors.Is(err, apperr.ErrConflict) {
		t.Fatalf("dispatch after completion error = %v, want conflict", err)
	}
}

func TestAuditTrailCarriesActorSelectorsAndHashesWithoutRecipientIdentities(t *testing.T) {
	h := newHarness(t, members()...)
	created := h.createAndPreview(t, validDraft())
	h.schedule(t, created.ID, h.clock.now)
	h.dispatch(t, created.ID)
	for _, user := range []identity.UserID{1, 2, 3} {
		h.dispatcher.mark(created.ID, user, "delivered")
	}
	if _, err := h.service.Finalize(context.Background(), created.ID); err != nil {
		t.Fatalf("finalize: %v", err)
	}
	actions := map[string]bool{}
	for _, entry := range h.audit.entries {
		actions[entry.Action] = true
		if entry.At.IsZero() || entry.ContentHash == "" {
			t.Fatalf("entry %+v is missing timestamp or content hash", entry)
		}
		if entry.SubjectRef != created.ID {
			t.Fatalf("subject ref = %q, want announcement id %q", entry.SubjectRef, created.ID)
		}
		if entry.Action == announcement.AuditActionCreate && entry.Actor != "admin-1" {
			t.Fatalf("actor = %q, want admin-1", entry.Actor)
		}
		if entry.Action == announcement.AuditActionPreview && entry.AudienceCount != 3 {
			t.Fatalf("preview audience count = %d, want 3", entry.AudienceCount)
		}
		for _, forbidden := range []string{"user_id", "chat_id"} {
			if strings.Contains(entry.SubjectRef, forbidden) {
				t.Fatalf("audit subject contains %q", forbidden)
			}
		}
	}
	for _, action := range []string{
		announcement.AuditActionCreate, announcement.AuditActionPreview,
		announcement.AuditActionSchedule, announcement.AuditActionDispatch,
	} {
		if !actions[action] {
			t.Fatalf("missing audit action %q", action)
		}
	}
	last := h.audit.entries[len(h.audit.entries)-1]
	if last.Outcome != "completed" || last.Delivered != 3 {
		t.Fatalf("terminal audit = %+v, want completed with 3 delivered", last)
	}
}
