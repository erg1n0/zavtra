package app

import (
	"context"
	"testing"
	"time"

	"energy-mk/internal/delivery"
	"energy-mk/internal/identity"
)

// TestSameChatProfileOrderingAndProfileScopedAtMostOnce pins the consumer
// delivery contract after the named-profile unique index: two profiles of one
// member deliver into the same chat in deterministic enqueue order, each
// profile-keyed intent is at-most-once, and a sibling profile's key never
// suppresses the other profile's message.
func TestSameChatProfileOrderingAndProfileScopedAtMostOnce(t *testing.T) {
	f := newDeliveryIsolationFixture(t)
	f.member(1, 101)
	f.profile("p-home", 1, "home", 1, 0)
	f.profile("p-work", 1, "work", 1, 0)

	enqueue := func(key, profileID, text string) delivery.EnqueueResult {
		t.Helper()
		now := f.clock.Now()
		result, err := f.outbox.Enqueue(context.Background(), delivery.EnqueueRequest{
			Key:       key,
			UserID:    identity.UserID(1),
			ChatID:    identity.ChatID(101),
			ProfileID: profileID,
			Kind:      "start",
			Text:      text,
			NotBefore: now,
			ExpiresAt: now.Add(time.Hour),
			Quiet:     delivery.QuietSuppress,
		})
		if err != nil {
			t.Fatalf("enqueue %s: %v", key, err)
		}
		return result
	}

	homeKey := "start|p-home|shared-iv"
	workKey := "start|p-work|shared-iv"
	first := enqueue(homeKey, "p-home", "home message")
	f.clock.Advance(time.Second)
	enqueue(workKey, "p-work", "work message")
	f.clock.Advance(time.Second)
	duplicate := enqueue(homeKey, "p-home", "home message")

	if first.Duplicate {
		t.Fatal("first profile-keyed enqueue was suppressed")
	}
	if !duplicate.Duplicate || duplicate.IntentID != first.IntentID {
		t.Fatalf("same-profile replay = %+v, want the original intent %q suppressed", duplicate, first.IntentID)
	}

	var homeDeliveries int
	if err := f.db.QueryRow(`SELECT COUNT(*) FROM deliveries WHERE intent_id=?`, first.IntentID).Scan(&homeDeliveries); err != nil {
		t.Fatalf("count home deliveries: %v", err)
	}
	if homeDeliveries != 1 {
		t.Fatalf("home deliveries = %d, want one per profile-keyed intent", homeDeliveries)
	}

	f.process()

	if got := f.sender.sent(); len(got) != 2 || got[0] != "home message" || got[1] != "work message" {
		t.Fatalf("same-chat send order = %v, want [home message work message]", got)
	}
	for _, key := range []string{homeKey, workKey} {
		if state := f.deliveryState(key); state != "sent" {
			t.Fatalf("%s delivery = %q, want sent", key, state)
		}
	}
}
