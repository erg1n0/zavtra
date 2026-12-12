package delivery_test

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/identity"
	"energy-mk/internal/store"
)

func TestFrozenCancellationDrainsLargeGroups(t *testing.T) {
	ctx := context.Background()
	user := identity.UserID(81)
	now := kyivTime(t, "2026-11-17 12:00")
	for _, tc := range []struct{ group, kind string }{
		{"digest-group|drain", "digest"}, {"tompub-group|drain", "tomorrow_publication"},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			db := testDB(t)
			seedUser(t, db, user)
			seedBatchProfile(t, db, user)
			parts := make([]store.FrozenIntent, 205)
			for i := range parts {
				parts[i] = frozenPart(fmt.Sprintf("drain-%03d", i), tc.kind, identityPayload("part", publicationExtra()), tc.group, user, now, now.Add(2*time.Hour))
			}
			if _, duplicate, err := store.InsertFrozenIntents(ctx, db, tc.group, parts, nil); err != nil || duplicate {
				t.Fatalf("insert: duplicate=%v err=%v", duplicate, err)
			}
			var logs bytes.Buffer
			sender := &fakeSender{}
			outbox := terminalEvidenceOutbox(t, db, now, sender, newFakeRecipients(user), unlimitedPacer{}, &logs)
			if changed, err := outbox.Cancel(ctx, frozenKey(tc.group, len(parts), 0)); err != nil || !changed {
				t.Fatalf("cancel: changed=%v err=%v", changed, err)
			}
			var cancelled int
			if err := db.QueryRow(`SELECT COUNT(*) FROM deliveries WHERE state='cancelled'`).Scan(&cancelled); err != nil || cancelled != len(parts) {
				t.Fatalf("cancelled=%d err=%v", cancelled, err)
			}
			if got := strings.Count(logs.String(), "reason_code=predecessor_terminal"); got != len(parts)-1 {
				t.Fatalf("successor decision records=%d, want %d", got, len(parts)-1)
			}
			if _, err := outbox.ProcessOnce(ctx); err != nil || sender.sentCount() != 0 {
				t.Fatalf("post-cancel send count=%d err=%v", sender.sentCount(), err)
			}
		})
	}
}

func TestFrozenCancellationReconcilesAfterLaterChunkFailure(t *testing.T) {
	ctx := context.Background()
	user := identity.UserID(81)
	now := kyivTime(t, "2026-11-17 12:00")
	db := testDB(t)
	seedUser(t, db, user)
	seedBatchProfile(t, db, user)
	group := "tompub-group|retry-drain"
	parts := make([]store.FrozenIntent, 205)
	for i := range parts {
		parts[i] = frozenPart(fmt.Sprintf("retry-%03d", i), "tomorrow_publication", identityPayload("part", publicationExtra()), group, user, now, now.Add(2*time.Hour))
	}
	if _, duplicate, err := store.InsertFrozenIntents(ctx, db, group, parts, nil); err != nil || duplicate {
		t.Fatalf("insert: duplicate=%v err=%v", duplicate, err)
	}
	if _, err := db.Exec(`CREATE TRIGGER fail_later_chunk BEFORE UPDATE ON deliveries
WHEN OLD.id='retry-150-d' AND NEW.state='cancelled' BEGIN SELECT RAISE(ABORT, 'injected'); END`); err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	sender := &fakeSender{}
	outbox := terminalEvidenceOutbox(t, db, now, sender, newFakeRecipients(user), unlimitedPacer{}, &logs)
	if changed, err := outbox.Cancel(ctx, frozenKey(group, len(parts), 0)); err != nil || !changed {
		t.Fatalf("predecessor outcome: changed=%v err=%v", changed, err)
	}
	if got := rowState(t, db, "deliveries", "retry-000-d"); got != "cancelled" {
		t.Fatalf("predecessor state=%s", got)
	}
	var cancelled int
	if err := db.QueryRow(`SELECT COUNT(*) FROM deliveries WHERE state='cancelled'`).Scan(&cancelled); err != nil || cancelled != 100 {
		t.Fatalf("before retry cancelled=%d err=%v", cancelled, err)
	}
	if _, err := db.Exec(`DROP TRIGGER fail_later_chunk`); err != nil {
		t.Fatal(err)
	}
	if _, err := outbox.ProcessOnce(ctx); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM deliveries WHERE state='cancelled'`).Scan(&cancelled); err != nil || cancelled != len(parts) {
		t.Fatalf("after retry cancelled=%d err=%v", cancelled, err)
	}
	if got := strings.Count(logs.String(), "reason_code=predecessor_terminal"); got != len(parts)-1 {
		t.Fatalf("successor decision records=%d, want %d", got, len(parts)-1)
	}
	if sender.sentCount() != 0 {
		t.Fatalf("sent %d cancelled successors", sender.sentCount())
	}
}
