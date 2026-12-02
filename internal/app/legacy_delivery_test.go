package app

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/delivery"
	"energy-mk/internal/identity"
	"energy-mk/internal/telegram"
)

// legacyAttribution is the exact trailing phrase written by the earlier
// renderer into intents.payload.text.
const legacyAttribution = " Джерело розкладу: ranok."

// seedQueuedMessage persists one pending intent and its delivery row with the
// exact payload shape the outbox decodes.
func seedQueuedMessage(t *testing.T, db *sql.DB, id, key, kind, text string, notBefore, expiresAt time.Time) {
	t.Helper()
	payload, err := json.Marshal(map[string]any{
		"text":                    text,
		"requires_fresh_schedule": false,
		"quiet":                   "suppress",
	})
	if err != nil {
		t.Fatalf("encode payload for %s: %v", id, err)
	}
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `
INSERT INTO intents(id,dedup_key,user_id,profile_id,kind,payload,state,not_before,expires_at,created_at,updated_at)
VALUES (?,?,4242,'profile-4242',?,?, 'pending', ?, ?, ?, ?)`,
		id, key, kind, string(payload), formatTime(notBefore), formatTime(expiresAt),
		formatTime(notBefore), formatTime(notBefore)); err != nil {
		t.Fatalf("seed intent %s: %v", id, err)
	}
	if _, err := db.ExecContext(ctx, `
INSERT INTO deliveries(id,intent_id,user_id,chat_id,state,created_at,updated_at)
VALUES (?,?,4242,777000,'pending',?,?)`,
		"delivery-"+id, id, formatTime(notBefore), formatTime(notBefore)); err != nil {
		t.Fatalf("seed delivery for %s: %v", id, err)
	}
}

// TestPipelineDeliversLegacyQueuedCopyExactlyOnce covers change task 4.2: a
// pre-seeded legacy pending pre-warning and resume summary are delivered
// exactly once with the historical attribution stripped, while an announcement
// is delivered verbatim. The deduplication key and expiry columns are not
// rewritten by normalization.
func TestPipelineDeliversLegacyQueuedCopyExactlyOnce(t *testing.T) {
	f := newPipelineFixture(t)
	now := f.now.Now().UTC()

	const (
		prewarningBody   = "⚠️ Відключення почнеться о 05:30."
		resumeBody       = "▶️ Сповіщення відновлено."
		announcementBody = "Планове відключення 22.11.2026."
	)
	seeds := []struct {
		id, key, kind, body string
		wantLegacy          bool
	}{
		{id: "legacy-prewarning", key: "legacy-prewarning-key", kind: "prewarning", body: prewarningBody},
		{id: "legacy-resume", key: "legacy-resume-key", kind: "resume_summary", body: resumeBody},
		// The announcement kind is not on the legacy allowlist and must keep
		// the literal suffix it was queued with.
		{id: "legacy-announcement", key: "legacy-announcement-key", kind: "announcement", body: announcementBody, wantLegacy: true},
	}
	expiresAt := now.Add(time.Hour)
	for _, seed := range seeds {
		seedQueuedMessage(t, f.db, seed.id, seed.key, seed.kind, seed.body+legacyAttribution, now.Add(-time.Minute), expiresAt)
	}

	deliver := func() {
		t.Helper()
		if err := f.pipe.Deliver(context.Background()); err != nil {
			t.Fatalf("deliver: %v", err)
		}
	}
	deliver()

	sends := f.fake.sent()
	if len(sends) != len(seeds) {
		t.Fatalf("sendMessage calls = %d, want %d", len(sends), len(seeds))
	}
	sentTexts := make(map[string]int, len(sends))
	for _, send := range sends {
		if send.chatID != 777000 {
			t.Errorf("send chat = %d, want 777000", send.chatID)
		}
		sentTexts[send.text]++
	}
	for _, seed := range seeds {
		want := seed.body
		if seed.wantLegacy {
			want += legacyAttribution
		}
		if got := sentTexts[want]; got != 1 {
			t.Errorf("%s text %q delivered %d times, want 1 (sent %v)", seed.kind, want, got, sentTexts)
		}
	}
	for text := range sentTexts {
		if text == prewarningBody+legacyAttribution || text == resumeBody+legacyAttribution {
			t.Errorf("legacy attribution survived normalization in %q", text)
		}
	}

	// A second pass must not replay any of the already-sent rows.
	deliver()
	if got := len(f.fake.sent()); got != len(seeds) {
		t.Fatalf("sendMessage calls after second pass = %d, want %d", got, len(seeds))
	}

	for _, seed := range seeds {
		var (
			dedupKey, intentState, storedExpiry string
		)
		if err := f.db.QueryRowContext(context.Background(), `
SELECT dedup_key, state, expires_at FROM intents WHERE id = ?`, seed.id).
			Scan(&dedupKey, &intentState, &storedExpiry); err != nil {
			t.Fatalf("read intent %s: %v", seed.id, err)
		}
		if dedupKey != seed.key {
			t.Errorf("intent %s dedup_key = %q, want %q", seed.id, dedupKey, seed.key)
		}
		if storedExpiry != formatTime(expiresAt) {
			t.Errorf("intent %s expiry = %q, want %q", seed.id, storedExpiry, formatTime(expiresAt))
		}
		if intentState != "sent" {
			t.Errorf("intent %s state = %q, want sent", seed.id, intentState)
		}
		if got := f.count(`SELECT COUNT(*) FROM deliveries WHERE intent_id = ?`, seed.id); got != 1 {
			t.Errorf("intent %s deliveries = %d, want 1", seed.id, got)
		}
		if got := f.count(`SELECT COUNT(*) FROM deliveries WHERE intent_id = ? AND state = 'sent'`, seed.id); got != 1 {
			t.Errorf("intent %s sent deliveries = %d, want 1", seed.id, got)
		}
		var attempts int
		if err := f.db.QueryRowContext(context.Background(), `
SELECT COUNT(*) FROM delivery_attempts a JOIN deliveries d ON d.id = a.delivery_id
WHERE d.intent_id = ?`, seed.id).Scan(&attempts); err != nil {
			t.Fatalf("count attempts for %s: %v", seed.id, err)
		}
		if attempts != 1 {
			t.Errorf("intent %s delivery attempts = %d, want 1", seed.id, attempts)
		}
	}
}

// countingTransport records every HTTP exchange and answers like a healthy Bot
// API send so the test can prove whether the request reached the transport.
type countingTransport struct {
	calls int
}

func (c *countingTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	c.calls++
	return &http.Response{
		StatusCode: http.StatusOK,
		Status:     "200 OK",
		Header:     http.Header{"Content-Type": {"application/json"}},
		Body: io.NopCloser(strings.NewReader(
			`{"ok":true,"result":{"message_id":1,"chat":{"id":777000,"type":"private"},"date":1}}`)),
		Request: request,
	}, nil
}

// TestTelegramSenderMapsMessageTooLongWithoutNetwork covers change task 4.3 at
// the app sender seam: the sentinel becomes a permanent delivery failure and
// no HTTP request is attempted, while a 4096-unit body still sends.
func TestTelegramSenderMapsMessageTooLongWithoutNetwork(t *testing.T) {
	transport := &countingTransport{}
	api, err := telegram.NewAPI("", "123:test-token", &http.Client{Transport: transport})
	if err != nil {
		t.Fatalf("new api: %v", err)
	}
	sender := &telegramSender{api: api}

	_, err = sender.Send(context.Background(), delivery.SendRequest{
		ChatID: 777000,
		Kind:   "prewarning",
		Text:   strings.Repeat("a", 4097),
	})
	if !errors.Is(err, telegram.ErrMessageTooLong) {
		t.Fatalf("error = %v, want ErrMessageTooLong", err)
	}
	var sendErr *delivery.SendError
	if !errors.As(err, &sendErr) {
		t.Fatalf("error %v is not a *delivery.SendError", err)
	}
	if sendErr.Class != delivery.ClassPermanent {
		t.Fatalf("class = %s, want %s", sendErr.Class, delivery.ClassPermanent)
	}
	if transport.calls != 0 {
		t.Fatalf("oversized message produced %d HTTP calls, want 0", transport.calls)
	}

	if _, err := sender.Send(context.Background(), delivery.SendRequest{
		ChatID: 777000,
		Kind:   "prewarning",
		Text:   strings.Repeat("a", 4096),
	}); err != nil {
		t.Fatalf("send 4096-unit message: %v", err)
	}
	if transport.calls != 1 {
		t.Fatalf("4096-unit message produced %d HTTP calls, want 1", transport.calls)
	}
}

// TestOutboxDoesNotRetryMessageTooLongOrDuplicateKey covers the outbox half of
// change task 4.3: a permanent ErrMessageTooLong outcome is terminal after one
// attempt, never reaches the transport, and re-enqueueing the same key does not
// create a second delivery.
func TestOutboxDoesNotRetryMessageTooLongOrDuplicateKey(t *testing.T) {
	f := newPipelineFixture(t)
	now := f.now.Now().UTC()
	const key = "too-long-key"
	seedQueuedMessage(t, f.db, "too-long", key, "prewarning",
		strings.Repeat("a", 4097), now.Add(-time.Minute), now.Add(time.Hour))

	deliver := func() {
		t.Helper()
		if err := f.pipe.Deliver(context.Background()); err != nil {
			t.Fatalf("deliver: %v", err)
		}
	}
	deliver()

	if got := len(f.fake.sent()); got != 0 {
		t.Fatalf("oversized queued message produced %d sendMessage calls, want 0", got)
	}
	var deliveryState, intentState string
	if err := f.db.QueryRowContext(context.Background(), `
SELECT d.state, i.state FROM deliveries d JOIN intents i ON i.id = d.intent_id WHERE i.id = 'too-long'`).
		Scan(&deliveryState, &intentState); err != nil {
		t.Fatalf("read states: %v", err)
	}
	if deliveryState != "failed" || intentState != "failed" {
		t.Fatalf("states = delivery %q intent %q, want both failed", deliveryState, intentState)
	}
	var attempts int
	var outcome, class string
	if err := f.db.QueryRowContext(context.Background(), `
SELECT COUNT(*), MIN(outcome), MIN(error_class) FROM delivery_attempts a
JOIN deliveries d ON d.id = a.delivery_id WHERE d.intent_id = 'too-long'`).
		Scan(&attempts, &outcome, &class); err != nil {
		t.Fatalf("read attempts: %v", err)
	}
	if attempts != 1 || outcome != "rejected" || class != string(delivery.ClassPermanent) {
		t.Fatalf("attempts = %d outcome = %q class = %q, want 1 rejected permanent", attempts, outcome, class)
	}

	// Re-running the outbox must not retry the terminal failure.
	deliver()
	if got := len(f.fake.sent()); got != 0 {
		t.Fatalf("second pass produced %d sendMessage calls, want 0", got)
	}
	var afterAttempts int
	if err := f.db.QueryRowContext(context.Background(), `
SELECT COUNT(*) FROM delivery_attempts a JOIN deliveries d ON d.id = a.delivery_id
WHERE d.intent_id = 'too-long'`).Scan(&afterAttempts); err != nil {
		t.Fatalf("recount attempts: %v", err)
	}
	if afterAttempts != 1 {
		t.Fatalf("delivery attempts after second pass = %d, want 1", afterAttempts)
	}

	// The deduplication key still bounds delivery: re-enqueueing it is a
	// duplicate and adds no rows.
	result, err := f.pipe.outbox.Enqueue(context.Background(), delivery.EnqueueRequest{
		Key:       key,
		UserID:    identity.UserID(4242),
		ChatID:    identity.ChatID(777000),
		ProfileID: "profile-4242",
		Kind:      "prewarning",
		Text:      strings.Repeat("a", 4097),
		ExpiresAt: now.Add(2 * time.Hour),
	})
	if err != nil {
		t.Fatalf("re-enqueue duplicate key: %v", err)
	}
	if !result.Duplicate {
		t.Fatalf("re-enqueue of %q was not reported as a duplicate", key)
	}
	if got := f.count(`SELECT COUNT(*) FROM intents WHERE dedup_key = ?`, key); got != 1 {
		t.Errorf("intents with key %q = %d, want 1", key, got)
	}
	if got := f.count(`SELECT COUNT(*) FROM deliveries WHERE intent_id = 'too-long'`); got != 1 {
		t.Errorf("deliveries for the key = %d, want 1", got)
	}
}
