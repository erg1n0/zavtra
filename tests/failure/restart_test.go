package failure

import (
	"context"
	"fmt"
	"testing"
	"time"

	"energy-mk/internal/announcement"
)

func TestRestartMidWarningResumesWithoutDuplicates(t *testing.T) {
	f := newFixture(t)
	if err := f.pipe.PollRound(context.Background()); err != nil {
		t.Fatalf("poll round: %v", err)
	}
	if err := f.pipe.Evaluate(context.Background()); err != nil {
		t.Fatalf("evaluate: %v", err)
	}
	pending := f.count(`SELECT COUNT(*) FROM deliveries WHERE state = 'pending' AND chat_id = 777000`)
	if pending == 0 {
		t.Fatal("evaluate created no pending warning inside the lead window")
	}
	if got := len(f.fake.sent()); got != 0 {
		t.Fatalf("sendMessage calls = %d before delivery, want 0", got)
	}

	// Restart: the pending warnings must survive and each be sent exactly once.
	f.pipe = f.build()
	f.deliver(t)
	if got := len(f.fake.sent()); got != pending {
		t.Fatalf("sendMessage calls = %d, want one per pending warning (%d)", got, pending)
	}
	if got := f.count(`SELECT COUNT(*) FROM deliveries WHERE state = 'pending' AND chat_id = 777000`); got != 0 {
		t.Errorf("pending deliveries = %d after delivery, want 0", got)
	}

	f.deliver(t)
	if got := len(f.fake.sent()); got != pending {
		t.Fatalf("sendMessage calls = %d after a second pass, want no duplicate warning", got)
	}
	if got := f.count(`SELECT COUNT(*) FROM deliveries WHERE state = 'sent' AND chat_id = 777000`); got != pending {
		t.Errorf("sent deliveries = %d, want %d", got, pending)
	}
}

func seedDispatchingAnnouncement(t *testing.T, f *fixture, recipientIDs []int64, sentUser int64) {
	t.Helper()
	now := f.now.Now().UTC()
	body := "Планове відключення о 18:00"
	rendered, err := announcement.HTMLRenderer{}.Render(body)
	if err != nil {
		t.Fatalf("render announcement: %v", err)
	}
	if _, err := f.db.ExecContext(context.Background(), `
INSERT INTO announcements(id,body,audience,emergency,state,scheduled_at,expires_at,previewed_at,
 content_hash,dispatch_started_at,created_by,created_at,updated_at)
VALUES ('ann1',?,'all',0,'dispatching',?,?,?,?,?,'admin1',?,?)`,
		body, formatTime(now.Add(-time.Hour)), formatTime(now.Add(23*time.Hour)), formatTime(now),
		announcement.ContentHash(rendered), formatTime(now.Add(-time.Hour)),
		formatTime(now.Add(-time.Hour)), formatTime(now.Add(-time.Hour))); err != nil {
		t.Fatalf("seed announcement: %v", err)
	}
	// A crash can only interrupt between chunks, so the reachable state is a
	// complete fan-out (ledger, intent, and delivery for every recipient) in
	// which delivery has not finished. One recipient was already accepted by
	// Telegram before the crash; the rest are still pending.
	for _, userID := range recipientIDs {
		intentID := fmt.Sprintf("intent-ann-%d", userID)
		deliveryID := fmt.Sprintf("delivery-ann-%d", userID)
		dedupKey := fmt.Sprintf("announcement:ann1:%d", userID)
		payload := fmt.Sprintf(`{"text":%q,"quiet":"defer","announcement_id":"ann1"}`, body)
		intentState, deliveryState, ledgerState := "pending", "pending", "pending"
		var sentAt, messageID any
		if userID == sentUser {
			intentState, deliveryState, ledgerState = "sent", "sent", "sent"
			sentAt = formatTime(now.Add(-30 * time.Minute))
			messageID = int64(1)
		}
		profileID := fmt.Sprintf("profile-%d", userID)
		if _, err := f.db.Exec(`
INSERT INTO intents(id,dedup_key,user_id,profile_id,kind,payload,state,not_before,expires_at,created_at,updated_at)
VALUES (?,?,?,?,'announcement',?,?,?,?,?,?)`,
			intentID, dedupKey, userID, profileID, payload, intentState,
			formatTime(now.Add(-time.Hour)), formatTime(now.Add(23*time.Hour)),
			formatTime(now.Add(-time.Hour)), formatTime(now.Add(-time.Hour))); err != nil {
			t.Fatalf("seed announcement intent %d: %v", userID, err)
		}
		if _, err := f.db.Exec(`
INSERT INTO deliveries(id,intent_id,user_id,chat_id,state,telegram_message_id,created_at,updated_at,sent_at)
VALUES (?,?,?,?,?,?,?,?,?)`,
			deliveryID, intentID, userID, chatFor(userID), deliveryState, messageID,
			formatTime(now.Add(-time.Hour)), formatTime(now.Add(-time.Hour)), sentAt); err != nil {
			t.Fatalf("seed announcement delivery %d: %v", userID, err)
		}
		if _, err := f.db.Exec(`
INSERT INTO announcement_recipients(announcement_id,user_id,intent_id,state,updated_at)
VALUES ('ann1',?,?,?,?)`, userID, intentID, ledgerState, formatTime(now.Add(-time.Hour))); err != nil {
			t.Fatalf("seed announcement recipient %d: %v", userID, err)
		}
	}
}

func chatFor(userID int64) int64 { return userID * 100 }

func TestRestartMidFanOutCompletesEachRecipientExactlyOnce(t *testing.T) {
	f := newFixture(t)
	// Fan-out resume stamps NotBefore from the wall clock; align the fake
	// clock with it so delivery gating is deterministic.
	f.now.Set(time.Now().UTC().Add(-2 * time.Hour).Truncate(time.Second))

	recipients := []int64{1, 2, 3}
	for _, id := range recipients {
		seedUser(t, f.db, id, chatFor(id))
	}
	seedDispatchingAnnouncement(t, f, recipients, 1)

	// First process resumes the partial fan-out and stops before delivery.
	if err := f.pipe.DispatchAnnouncements(context.Background()); err != nil {
		t.Fatalf("resume announcement: %v", err)
	}
	ledger := f.count(`SELECT COUNT(*) FROM announcement_recipients WHERE announcement_id = 'ann1'`)
	if ledger != 3 {
		t.Fatalf("announcement_recipients = %d, want 3 (partial fan-out must be completed)", ledger)
	}
	if got := f.count(`SELECT COUNT(*) FROM announcement_recipients WHERE announcement_id = 'ann1' AND intent_id IS NULL`); got != 0 {
		t.Fatalf("unlinked announcement recipients = %d, want 0 after resume", got)
	}
	if got := f.count(`SELECT COUNT(*) FROM intents WHERE kind = 'announcement'`); got != 3 {
		t.Fatalf("announcement intents = %d, want 3 (one per recipient)", got)
	}

	f.now.Advance(3 * time.Minute)
	if err := f.pipe.DispatchAnnouncements(context.Background()); err != nil {
		t.Fatalf("second dispatch pass: %v", err)
	}
	if got := f.count(`SELECT COUNT(*) FROM intents WHERE kind = 'announcement'`); got != 3 {
		t.Fatalf("announcement intents = %d after a second pass, want no duplicate", got)
	}

	f.deliver(t)
	remaining := len(recipients) - 1
	if got := len(f.fake.sent()); got != remaining {
		t.Fatalf("sendMessage calls = %d, want one per unsent recipient (%d)", got, remaining)
	}
	assertSentOnce(t, f, recipients, 1)

	// A second process restart must not resend anything.
	f.pipe = f.build()
	if err := f.pipe.DispatchAnnouncements(context.Background()); err != nil {
		t.Fatalf("post-restart dispatch: %v", err)
	}
	f.deliver(t)
	if got := len(f.fake.sent()); got != remaining {
		t.Fatalf("sendMessage calls = %d after a restart, want no duplicate announcement", got)
	}
	assertSentOnce(t, f, recipients, 1)
	if got := f.count(`SELECT COUNT(*) FROM intents WHERE kind = 'announcement'`); got != 3 {
		t.Errorf("announcement intents = %d after a restart, want 3", got)
	}
	if got := f.count(`SELECT COUNT(*) FROM deliveries WHERE state = 'sent'`); got != 3 {
		t.Errorf("sent deliveries = %d, want 3", got)
	}
	if got := f.state(t, "announcements", "ann1"); got != "dispatching" {
		t.Errorf("announcement state = %q, want dispatching (truthful, not completed without finalize)", got)
	}
}

// assertSentOnce verifies every recipient except the already-delivered one
// received exactly one sendMessage call.
func assertSentOnce(t *testing.T, f *fixture, recipients []int64, sentUser int64) {
	t.Helper()
	counts := make(map[int64]int)
	for _, send := range f.fake.sent() {
		counts[send.ChatID]++
	}
	for _, userID := range recipients {
		want := 1
		if userID == sentUser {
			want = 0
		}
		if got := counts[chatFor(userID)]; got != want {
			t.Errorf("sendMessage calls for user %d = %d, want %d", userID, got, want)
		}
	}
}
