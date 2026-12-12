package delivery_test

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/delivery"
	"energy-mk/internal/identity"
	"energy-mk/internal/store"
)

// A frozen tail cancellation is a durable fact only once the terminal
// transaction commits. If a later statement rolls that transaction back, the
// successor rows stay pending and no successor-cancellation diagnostic may be
// emitted: production forwards that record as evidence of a partial group.
func TestFrozenSuccessorLogIsNotEmittedOnTerminalRollback(t *testing.T) {
	user := identity.UserID(81)
	now := kyivTime(t, "2026-11-17 12:00")
	expires := now.Add(4 * time.Hour)
	cases := []struct {
		name      string
		recipient func(*delivery.Recipient)
		pacer     delivery.Pacer
	}{
		{name: "cancelled", recipient: func(r *delivery.Recipient) { r.DeletionRequested = true }},
		{name: "blocked", recipient: func(r *delivery.Recipient) { r.Blocked = true }},
		{name: "release_unsent", pacer: cancelPacer{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db := testDB(t)
			seedUser(t, db, user)
			seedBatchProfile(t, db, user)
			seedAnnouncement(t, db, "announce-rollback")
			group := "tompub-group|rollback-" + tc.name
			parts := []store.FrozenIntent{
				frozenPart("rollback-a", "tomorrow_publication", identityPayload("prefix", publicationExtra()), group, user, now, expires),
				frozenPart("rollback-b", "tomorrow_publication", identityPayload("tail", publicationExtra()), group, user, now, expires),
			}
			ctx := context.Background()
			if _, dup, err := store.InsertFrozenIntents(ctx, db, group, parts, nil); err != nil || dup {
				t.Fatalf("insert group: dup=%v err=%v", dup, err)
			}
			if _, err := db.Exec(`INSERT INTO announcement_recipients(announcement_id,user_id,intent_id,state,updated_at) VALUES ('announce-rollback',?,'rollback-a-i','pending','2026-11-17T12:00:00Z')`, int64(user)); err != nil {
				t.Fatalf("seed recipient ledger: %v", err)
			}
			// The ledger write follows the frozen tail cancellation in every
			// terminal writer; aborting it rolls the whole transaction back.
			if _, err := db.Exec(`CREATE TRIGGER ledger_fail BEFORE UPDATE ON announcement_recipients
WHEN NEW.intent_id = 'rollback-a-i' BEGIN SELECT RAISE(ABORT, 'injected ledger failure'); END`); err != nil {
				t.Fatalf("create failure trigger: %v", err)
			}
			recipients := newFakeRecipients(user)
			if tc.recipient != nil {
				recipients.set(user, tc.recipient)
			}
			pacer := tc.pacer
			if pacer == nil {
				pacer = unlimitedPacer{}
			}
			var logs bytes.Buffer
			outbox := terminalEvidenceOutbox(t, db, now, &fakeSender{}, recipients, pacer, &logs)
			if _, err := outbox.ProcessOnce(ctx); err == nil {
				t.Fatal("terminal pass succeeded despite the injected rollback")
			}
			if state := rowState(t, db, "intents", "rollback-b-i"); state != "pending" {
				t.Fatalf("successor intent after rollback = %q, want pending", state)
			}
			if state := rowState(t, db, "deliveries", "rollback-b-d"); state != "pending" {
				t.Fatalf("successor delivery after rollback = %q, want pending", state)
			}
			if strings.Contains(logs.String(), "frozen successors cancelled") {
				t.Fatalf("rolled-back terminal logged a successor cancellation: %q", logs.String())
			}
		})
	}
}
