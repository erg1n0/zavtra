package delivery_test

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/identity"
	"energy-mk/internal/store"
)

// Recover settles a delivery that was in flight when the worker died. For a
// frozen part, that uncertain outcome must cancel every later part of both
// publication and digest groups in the same transaction.
func TestRecoverInterruptedCancelsTailsInBothFrozenGroups(t *testing.T) {
	user := identity.UserID(81)
	now := kyivTime(t, "2026-11-17 12:00")
	expires := now.Add(4 * time.Hour)
	cases := []struct {
		name, kind, group string
		extra             map[string]string
	}{
		{name: "publication", kind: "tomorrow_publication", group: "tompub-group|recover", extra: publicationExtra()},
		{name: "digest", kind: "digest", group: "digest-group|recover", extra: digestIdentityFields},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db := testDB(t)
			seedUser(t, db, user)
			seedBatchProfile(t, db, user)
			parts := []store.FrozenIntent{
				frozenPart("recover-first", tc.kind, identityPayload("part 1", tc.extra), tc.group, user, now, expires),
				frozenPart("recover-second", tc.kind, identityPayload("part 2", tc.extra), tc.group, user, now, expires),
				frozenPart("recover-third", tc.kind, identityPayload("part 3", tc.extra), tc.group, user, now, expires),
			}
			ctx := context.Background()
			if _, dup, err := store.InsertFrozenIntents(ctx, db, tc.group, parts, nil); err != nil || dup {
				t.Fatalf("insert group: dup=%v err=%v", dup, err)
			}
			stamp := now.UTC().Format(time.RFC3339)
			if _, err := db.Exec(`UPDATE deliveries SET state='in_flight', claimed_by='crashed-worker', claimed_until=? WHERE id=?`,
				stamp, parts[0].DeliveryID); err != nil {
				t.Fatalf("mark in-flight delivery: %v", err)
			}
			if _, err := db.Exec(`UPDATE intents SET state='processing' WHERE id=?`, parts[0].IntentID); err != nil {
				t.Fatalf("mark processing intent: %v", err)
			}
			if _, err := db.Exec(`INSERT INTO delivery_attempts(id,delivery_id,attempt,started_at,outcome) VALUES (?,?,?,?,'in_flight')`,
				"attempt-"+tc.name, parts[0].DeliveryID, 1, stamp); err != nil {
				t.Fatalf("seed interrupted attempt: %v", err)
			}
			var logs bytes.Buffer
			outbox := terminalEvidenceOutbox(t, db, now, &fakeSender{}, newFakeRecipients(user), unlimitedPacer{}, &logs)
			recovered, err := outbox.Recover(ctx)
			if err != nil || recovered != 1 {
				t.Fatalf("recover = %d, %v; want one uncertain attempt", recovered, err)
			}
			if state := rowState(t, db, "intents", parts[0].IntentID); state != "uncertain" {
				t.Fatalf("interrupted intent = %q, want uncertain", state)
			}
			if state := rowState(t, db, "deliveries", parts[0].DeliveryID); state != "uncertain" {
				t.Fatalf("interrupted delivery = %q, want uncertain", state)
			}
			for _, part := range parts[1:] {
				if state := rowState(t, db, "intents", part.IntentID); state != "cancelled" {
					t.Fatalf("successor %s intent = %q, want cancelled", part.IntentID, state)
				}
				if state := rowState(t, db, "deliveries", part.DeliveryID); state != "cancelled" {
					t.Fatalf("successor %s delivery = %q, want cancelled", part.DeliveryID, state)
				}
			}
			diagnostic := logs.String()
			if !strings.Contains(diagnostic, "frozen successors cancelled") ||
				!strings.Contains(diagnostic, "part_predecessor_uncertain") || strings.Contains(diagnostic, tc.group) {
				t.Fatalf("recovery diagnostic missing reason or exposes group: %q", diagnostic)
			}
		})
	}
}
