package privacy_test

import (
	"context"
	"testing"
	"time"

	"energy-mk/internal/identity"
)

// Completion must remove every named profile of the requested member, keep a
// different member and their profile intact, and still confirm to the requester.
func TestCompleteDeletionRemovesEveryNamedProfileAndKeepsUnrelatedMember(t *testing.T) {
	f := newFixture(t)
	f.addUser(t, 7)
	f.addUser(t, 8)
	now := f.clock.Now().UTC().Format(time.RFC3339)
	for _, queue := range []string{"1.2", "1.3"} {
		if _, err := f.db.Exec(`INSERT INTO queues(region_id,operator_id,queue_key,name) VALUES ('mk','mk-op',?,?)`,
			queue, "Черга "+queue); err != nil {
			t.Fatalf("seed queue %s: %v", queue, err)
		}
	}
	for _, extra := range []struct{ name, queue string }{{"work", "1.2"}, {"family", "1.3"}} {
		if _, err := f.db.Exec(`
INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,created_at,updated_at,profile_name)
VALUES (?,7,'mk','mk-op',?,?,?,?)`,
			"profile-7-"+extra.name, extra.queue, now, now, extra.name); err != nil {
			t.Fatalf("seed %s profile: %v", extra.name, err)
		}
	}
	if _, err := f.svc.RequestDeletion(context.Background(), identity.UserID(7)); err != nil {
		t.Fatalf("request deletion: %v", err)
	}
	if _, err := f.svc.CompleteDeletion(context.Background(), "admin1", identity.UserID(7)); err != nil {
		t.Fatalf("complete deletion: %v", err)
	}

	for _, userID := range []int64{7} {
		var profiles int
		if err := f.db.QueryRow(`SELECT COUNT(*) FROM profiles WHERE user_id=?`, userID).Scan(&profiles); err != nil {
			t.Fatalf("count profiles for %d: %v", userID, err)
		}
		if profiles != 0 {
			t.Fatalf("profiles left for deleted user %d = %d, want 0", userID, profiles)
		}
	}

	var userCount, profileCount, profileDeletion int
	if err := f.db.QueryRow(`SELECT COUNT(*) FROM users WHERE id=8`).Scan(&userCount); err != nil {
		t.Fatalf("count unrelated user: %v", err)
	}
	if err := f.db.QueryRow(`SELECT COUNT(*) FROM profiles WHERE user_id=8`).Scan(&profileCount); err != nil {
		t.Fatalf("count unrelated profiles: %v", err)
	}
	if err := f.db.QueryRow(`SELECT COALESCE(SUM(deletion_requested),0) FROM profiles WHERE user_id=8`).Scan(&profileDeletion); err != nil {
		t.Fatalf("read unrelated profile flag: %v", err)
	}
	if userCount != 1 || profileCount != 1 || profileDeletion != 0 {
		t.Fatalf("unrelated member changed: users=%d profiles=%d deletion flags=%d",
			userCount, profileCount, profileDeletion)
	}

	if f.sender.calls != 1 || f.sender.chatID != identity.ChatID(700) {
		t.Fatalf("confirmation calls=%d chat=%d, want one confirmation to the deleted member",
			f.sender.calls, f.sender.chatID)
	}
}
