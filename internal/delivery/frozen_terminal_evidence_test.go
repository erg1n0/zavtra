package delivery_test

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/delivery"
	"energy-mk/internal/identity"
	"energy-mk/internal/store"
)

// Task 5.5/5.6/5.8 evidence: every named terminal writer cancels a frozen
// successor for both group kinds inside its own transaction, and the partial
// result is exposed in intent/delivery states and in the structured diagnostic.

func terminalEvidenceOutbox(t *testing.T, db *sql.DB, now time.Time, sender delivery.Sender,
	recipients *fakeRecipients, pacer delivery.Pacer, logs *bytes.Buffer) *delivery.Outbox {
	t.Helper()
	outbox, err := delivery.NewOutbox(db, delivery.Options{
		Clock:        clock.NewFakeClock(now),
		Sender:       sender,
		Recipients:   recipients,
		Digests:      &fakeDigestFreshness{},
		Publications: &fakePublicationFreshness{},
		Logger:       slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
		Config:       delivery.Config{Location: kyivTime(t, "2026-11-17 12:00").Location(), BatchSize: 1},
		Pacer:        pacer,
	})
	if err != nil {
		t.Fatalf("new outbox: %v", err)
	}
	return outbox
}

func publicationExtra() map[string]string {
	return map[string]string{"region": "mk", "operator": "obl", "queue": "1.1",
		"date_label": "2026-12-07", "snapshot_digest": "digest-1"}
}

func TestFrozenTerminalWritersCancelTailsAndDiagnosePartialGroup(t *testing.T) {
	user := identity.UserID(81)
	now := kyivTime(t, "2026-11-17 12:00")
	expires := now.Add(4 * time.Hour)
	kinds := []struct {
		name, kind, group string
		extra             map[string]string
	}{
		{name: "publication", kind: "tomorrow_publication", group: "tompub-group|terminal", extra: publicationExtra()},
		{name: "digest", kind: "digest", group: "digest-group|terminal", extra: digestIdentityFields},
	}
	outcomes := []struct {
		name      string
		wantState string
		behaviour func() (delivery.SendResult, error)
		pacer     delivery.Pacer
		expired   bool
		recipient func(*delivery.Recipient)
	}{
		{name: "failed", wantState: "failed", behaviour: func() (delivery.SendResult, error) {
			return delivery.SendResult{}, delivery.Permanent(errors.New("400"))
		}},
		{name: "uncertain", wantState: "uncertain", behaviour: func() (delivery.SendResult, error) {
			return delivery.SendResult{}, delivery.Ambiguous(errors.New("502"))
		}},
		{name: "cancelled", wantState: "cancelled", recipient: func(r *delivery.Recipient) { r.DeletionRequested = true }},
		{name: "expired", wantState: "expired", expired: true},
		{name: "skipped", wantState: "skipped", recipient: func(r *delivery.Recipient) { r.NotificationsEnabled = false }},
		{name: "blocked", wantState: "blocked", recipient: func(r *delivery.Recipient) { r.Blocked = true }},
		{name: "release_unsent", wantState: "cancelled", pacer: cancelPacer{}},
	}
	for _, kind := range kinds {
		for _, outcome := range outcomes {
			t.Run(kind.name+"/"+outcome.name, func(t *testing.T) {
				db := testDB(t)
				seedUser(t, db, user)
				seedBatchProfile(t, db, user)
				partExpiry := expires
				if outcome.expired {
					partExpiry = now.Add(-time.Minute)
				}
				group := kind.group + "|" + outcome.name
				parts := []store.FrozenIntent{
					frozenPart("term-a", kind.kind, identityPayload("prefix", kind.extra), group, user, now, partExpiry),
					frozenPart("term-b", kind.kind, identityPayload("tail", kind.extra), group, user, now, partExpiry),
				}
				ctx := context.Background()
				if _, dup, err := store.InsertFrozenIntents(ctx, db, group, parts, nil); err != nil || dup {
					t.Fatalf("insert group: dup=%v err=%v", dup, err)
				}
				recipients := newFakeRecipients(user)
				if outcome.recipient != nil {
					recipients.set(user, outcome.recipient)
				}
				sender := &fakeSender{}
				if outcome.behaviour != nil {
					sender.behaviour = []func() (delivery.SendResult, error){outcome.behaviour}
				}
				pacer := outcome.pacer
				if pacer == nil {
					pacer = unlimitedPacer{}
				}
				var logs bytes.Buffer
				outbox := terminalEvidenceOutbox(t, db, now, sender, recipients, pacer, &logs)
				if _, err := outbox.ProcessOnce(ctx); err != nil {
					t.Fatalf("terminal pass: %v", err)
				}
				if state := rowState(t, db, "intents", "term-a-i"); state != outcome.wantState {
					t.Fatalf("predecessor state = %q, want %q", state, outcome.wantState)
				}
				if state := rowState(t, db, "intents", "term-b-i"); state != "cancelled" {
					t.Fatalf("tail intent state = %q, want cancelled", state)
				}
				if state := rowState(t, db, "deliveries", "term-b-d"); state != "cancelled" {
					t.Fatalf("tail delivery state = %q, want cancelled", state)
				}
				var reason sql.NullString
				if err := db.QueryRow(`SELECT terminal_reason_code FROM deliveries WHERE id='term-b-d'`).Scan(&reason); err != nil {
					t.Fatal(err)
				}
				wantReason := "predecessor_terminal"
				if outcome.wantState == "uncertain" {
					wantReason = "predecessor_uncertain"
				}
				if !reason.Valid || reason.String != wantReason {
					t.Fatalf("tail reason = %v, want %s", reason, wantReason)
				}
				diagnostic := logs.String()
				if !strings.Contains(diagnostic, "frozen successors cancelled") ||
					!strings.Contains(diagnostic, "part_predecessor_"+outcome.wantState) ||
					strings.Contains(diagnostic, group) {
					t.Fatalf("partial group diagnostic missing group/reason: %q", diagnostic)
				}
				// Accepted parts are never recalled and superseded parts never
				// reach the transport; the diagnostic belongs to the terminal
				// predecessor only.
				if strings.Count(diagnostic, "frozen successors cancelled") != 1 {
					t.Fatalf("log contains multiple successor cancellations: %q", diagnostic)
				}
			})
		}
	}
}

func TestFrozenAcceptedPartKeepsSuccessorPending(t *testing.T) {
	user := identity.UserID(81)
	now := kyivTime(t, "2026-11-17 12:00")
	expires := now.Add(4 * time.Hour)
	db := testDB(t)
	seedUser(t, db, user)
	seedBatchProfile(t, db, user)
	group := "tompub-group|accepted-prefix"
	parts := []store.FrozenIntent{
		frozenPart("accepted-a", "tomorrow_publication", identityPayload("prefix", publicationExtra()), group, user, now, expires),
		frozenPart("accepted-b", "tomorrow_publication", identityPayload("tail", publicationExtra()), group, user, now, expires),
	}
	if _, dup, err := store.InsertFrozenIntents(context.Background(), db, group, parts, nil); err != nil || dup {
		t.Fatalf("insert group: dup=%v err=%v", dup, err)
	}
	var logs bytes.Buffer
	sender := &fakeSender{}
	outbox := terminalEvidenceOutbox(t, db, now, sender, newFakeRecipients(user), unlimitedPacer{}, &logs)
	if _, err := outbox.ProcessOnce(context.Background()); err != nil {
		t.Fatalf("accepted part: %v", err)
	}
	if state := rowState(t, db, "intents", "accepted-a-i"); state != "sent" {
		t.Fatalf("accepted part state = %q, want sent", state)
	}
	if state := rowState(t, db, "intents", "accepted-b-i"); state != "pending" {
		t.Fatalf("successor state = %q, want pending after an accepted part", state)
	}
	if strings.Contains(logs.String(), "frozen successors cancelled") {
		t.Fatalf("accepted part cancelled its successor: %q", logs.String())
	}
}
