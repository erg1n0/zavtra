package delivery_test

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/delivery"
	"energy-mk/internal/identity"
	"energy-mk/internal/store"
)

// A superseded publication part is cancelled at send start. The accepted
// prefix stays sent with its original text, every later part is cancelled, and
// the structured diagnostics identify both the supersession and the cascade.
func TestSupersededPublicationDiagnosticsExposePartialGroup(t *testing.T) {
	user := identity.UserID(81)
	now := kyivTime(t, "2026-11-17 12:00")
	expires := now.Add(4 * time.Hour)
	group := "tompub-group|superseded-diagnostics"
	db := testDB(t)
	seedUser(t, db, user)
	seedBatchProfile(t, db, user)
	parts := []store.FrozenIntent{
		frozenPart("diag-first", "tomorrow_publication", identityPayload("part 1", publicationExtra()), group, user, now, expires),
		frozenPart("diag-second", "tomorrow_publication", identityPayload("part 2", publicationExtra()), group, user, now, expires),
		frozenPart("diag-third", "tomorrow_publication", identityPayload("part 3", publicationExtra()), group, user, now, expires),
	}
	ctx := context.Background()
	if _, dup, err := store.InsertFrozenIntents(ctx, db, group, parts, nil); err != nil || dup {
		t.Fatalf("insert group: dup=%v err=%v", dup, err)
	}
	sender := &fakeSender{}
	publications := &fakePublicationFreshness{}
	var logs bytes.Buffer
	outbox, err := delivery.NewOutbox(db, delivery.Options{
		Clock:        clock.NewFakeClock(now),
		Sender:       sender,
		Recipients:   newFakeRecipients(user),
		Publications: publications,
		Logger:       slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
		Config:       delivery.Config{Location: now.Location(), BatchSize: 1},
		Pacer:        unlimitedPacer{},
	})
	if err != nil {
		t.Fatalf("new outbox: %v", err)
	}
	if _, err := outbox.ProcessOnce(ctx); err != nil {
		t.Fatalf("accepted prefix: %v", err)
	}
	publications.supersede = true
	if _, err := outbox.ProcessOnce(ctx); err != nil {
		t.Fatalf("superseded part: %v", err)
	}
	if state := rowState(t, db, "intents", "diag-first-i"); state != "sent" {
		t.Fatalf("accepted prefix state = %q, want sent", state)
	}
	if state := rowState(t, db, "deliveries", "diag-first-d"); state != "sent" {
		t.Fatalf("accepted prefix delivery = %q, want sent", state)
	}
	if sender.sentCount() != 1 || sender.sent[0].Text != "part 1" {
		t.Fatalf("accepted part text changed: %+v", sender.sent)
	}
	for _, part := range parts[1:] {
		if state := rowState(t, db, "intents", part.IntentID); state != "cancelled" {
			t.Fatalf("tail %s intent = %q, want cancelled", part.IntentID, state)
		}
		if state := rowState(t, db, "deliveries", part.DeliveryID); state != "cancelled" {
			t.Fatalf("tail %s delivery = %q, want cancelled", part.DeliveryID, state)
		}
	}
	diagnostic := logs.String()
	for _, want := range []string{"publication_superseded", "frozen successors cancelled", "part_predecessor_cancelled"} {
		if !strings.Contains(diagnostic, want) {
			t.Fatalf("diagnostic missing %q: %q", want, diagnostic)
		}
	}
	if strings.Contains(diagnostic, group) {
		t.Fatal("diagnostic exposes private group identifier")
	}
	// The superseded predecessor carries the originating reason; frozen tails
	// carry the closed catalogue code predecessor_terminal on the same one
	// operational record per decision.
	foundOrigin := false
	for _, line := range strings.Split(strings.TrimSpace(diagnostic), "\n") {
		if !strings.Contains(line, `msg="delivery terminal cancellation"`) {
			continue
		}
		if !strings.Contains(line, "delivery_state=cancelled") {
			t.Fatalf("cancellation diagnostic missing state: %q", line)
		}
		if strings.Contains(line, "publication_superseded") {
			foundOrigin = true
		}
		if strings.Contains(line, group) || strings.Contains(line, "group=") {
			t.Fatalf("cancellation diagnostic leaked the frozen group: %q", line)
		}
	}
	if !foundOrigin {
		t.Fatalf("cancellation diagnostic missing originating reason: %q", diagnostic)
	}
}
