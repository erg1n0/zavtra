package failure

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"syscall"
	"testing"
	"time"
)

func (f *fixture) state(t *testing.T, table, id string) string {
	t.Helper()
	var state string
	if err := f.db.QueryRowContext(context.Background(),
		fmt.Sprintf("SELECT state FROM %s WHERE id = ?", table), id).Scan(&state); err != nil {
		t.Fatalf("read %s %s state: %v", table, id, err)
	}
	return state
}

func (f *fixture) attempts(id string) int {
	f.t.Helper()
	return f.count(`SELECT COUNT(*) FROM delivery_attempts WHERE delivery_id = ?`, id)
}

func (f *fixture) deliver(t *testing.T) {
	t.Helper()
	if err := f.pipe.Deliver(context.Background()); err != nil {
		t.Fatalf("deliver: %v", err)
	}
}

func TestTelegram429IsRetriedOnlyAfterTheRequestedWait(t *testing.T) {
	f := newFixture(t)
	f.seedDelivery(t, "one", 4242, 777000, "Тестове сповіщення")

	var mu sync.Mutex
	calls := 0
	f.fake.setSend(func(body sendBody) (*http.Response, error) {
		mu.Lock()
		calls++
		attempt := calls
		mu.Unlock()
		if attempt == 1 {
			return telegramError(http.StatusTooManyRequests, "Too Many Requests: retry after 5", 5)(body)
		}
		return jsonResponse(nil, http.StatusOK, fmt.Sprintf(`{"ok":true,"result":{"message_id":%d}}`, attempt)), nil
	})

	f.deliver(t)
	if got := len(f.fake.sent()); got != 1 {
		t.Fatalf("sendMessage calls = %d, want 1", got)
	}
	if got := f.state(t, "deliveries", "delivery-one"); got != "pending" {
		t.Errorf("delivery state = %q, want pending after a rate limit", got)
	}
	if got := f.attempts("delivery-one"); got != 1 {
		t.Errorf("attempts = %d, want 1", got)
	}
	var class string
	if err := f.db.QueryRow(`SELECT error_class FROM delivery_attempts WHERE delivery_id='delivery-one'`).Scan(&class); err != nil {
		t.Fatalf("read attempt class: %v", err)
	}
	if class != "rate_limited" {
		t.Errorf("attempt class = %q, want rate_limited", class)
	}

	// The retry must not fire before retry_after or the scheduled backoff.
	f.deliver(t)
	if got := len(f.fake.sent()); got != 1 {
		t.Fatalf("sendMessage calls = %d after an immediate pass, want no early retry", got)
	}

	f.now.Advance(7 * time.Second)
	f.deliver(t)
	if got := len(f.fake.sent()); got != 2 {
		t.Fatalf("sendMessage calls = %d after the wait, want 2", got)
	}
	if got := f.state(t, "deliveries", "delivery-one"); got != "sent" {
		t.Errorf("delivery state = %q, want sent", got)
	}
	if got := f.state(t, "intents", "intent-one"); got != "sent" {
		t.Errorf("intent state = %q, want sent", got)
	}
}

func TestTelegram403BlocksTerminallyWithoutRetry(t *testing.T) {
	f := newFixture(t)
	f.seedDelivery(t, "one", 4242, 777000, "Тестове сповіщення")
	f.fake.setSend(telegramError(http.StatusForbidden, "Forbidden: bot was blocked by the user", 0))

	f.deliver(t)
	if got := len(f.fake.sent()); got != 1 {
		t.Fatalf("sendMessage calls = %d, want 1", got)
	}
	if got := f.state(t, "deliveries", "delivery-one"); got != "blocked" {
		t.Errorf("delivery state = %q, want blocked", got)
	}
	if got := f.state(t, "intents", "intent-one"); got != "blocked" {
		t.Errorf("intent state = %q, want blocked", got)
	}
	if got := f.count(`SELECT COUNT(*) FROM users WHERE id = 4242 AND blocked = 1`); got != 1 {
		t.Error("recipient was not marked blocked")
	}

	f.deliver(t)
	if got := len(f.fake.sent()); got != 1 {
		t.Fatalf("sendMessage calls = %d after a second pass, want no retry of a blocked recipient", got)
	}
}

func TestTelegram5xxIsTerminalUncertainAndNeverRetried(t *testing.T) {
	f := newFixture(t)
	f.seedDelivery(t, "one", 4242, 777000, "Тестове сповіщення")
	f.fake.setSend(telegramError(http.StatusBadGateway, "Bad Gateway", 0))

	f.deliver(t)
	if got := len(f.fake.sent()); got != 1 {
		t.Fatalf("sendMessage calls = %d, want 1", got)
	}
	if got := f.state(t, "deliveries", "delivery-one"); got != "uncertain" {
		t.Errorf("delivery state = %q, want uncertain", got)
	}
	if got := f.state(t, "intents", "intent-one"); got != "uncertain" {
		t.Errorf("intent state = %q, want uncertain", got)
	}
	if got := f.attempts("delivery-one"); got != 1 {
		t.Errorf("attempts = %d, want 1", got)
	}
	var class string
	if err := f.db.QueryRow(`SELECT error_class FROM delivery_attempts WHERE delivery_id='delivery-one'`).Scan(&class); err != nil {
		t.Fatalf("read attempt class: %v", err)
	}
	if class != "ambiguous" {
		t.Errorf("attempt class = %q, want ambiguous", class)
	}

	f.deliver(t)
	if got := len(f.fake.sent()); got != 1 {
		t.Fatalf("sendMessage calls = %d after a second pass, want no retry of a 5xx", got)
	}
}

func TestAmbiguousTransportFailureIsTerminalUncertain(t *testing.T) {
	f := newFixture(t)
	f.seedDelivery(t, "one", 4242, 777000, "Тестове сповіщення")
	f.fake.setSend(func(sendBody) (*http.Response, error) {
		return nil, fmt.Errorf("write request: %w", syscall.ECONNRESET)
	})

	f.deliver(t)
	if got := f.state(t, "deliveries", "delivery-one"); got != "uncertain" {
		t.Errorf("delivery state = %q, want uncertain", got)
	}
	if got := f.state(t, "intents", "intent-one"); got != "uncertain" {
		t.Errorf("intent state = %q, want uncertain", got)
	}
	if got := len(f.fake.sent()); got != 1 {
		t.Fatalf("send attempts = %d, want 1", got)
	}

	f.deliver(t)
	if got := len(f.fake.sent()); got != 1 {
		t.Fatalf("send attempts = %d after a second pass, want no retry of an ambiguous outcome", got)
	}
}

// TestCrashAfterAcceptanceIsRecoveredAsUncertain models a process that died
// after Telegram accepted the message but before the send was recorded.
func TestCrashAfterAcceptanceIsRecoveredAsUncertain(t *testing.T) {
	f := newFixture(t)
	f.seedDelivery(t, "one", 4242, 777000, "Тестове сповіщення")
	now := formatTime(f.now.Now())
	if _, err := f.db.Exec(`
UPDATE deliveries SET state='in_flight', claimed_by='dead-process', claimed_until=?, updated_at=? WHERE id='delivery-one'`,
		now, now); err != nil {
		t.Fatalf("mark delivery in flight: %v", err)
	}
	if _, err := f.db.Exec(`UPDATE intents SET state='processing' WHERE id='intent-one'`); err != nil {
		t.Fatalf("mark intent processing: %v", err)
	}

	// A restart builds a new pipeline over the same database.
	f.pipe = f.build()
	f.deliver(t)

	if got := len(f.fake.sent()); got != 0 {
		t.Fatalf("sendMessage calls = %d, want 0; an accepted-then-crashed message must not be resent", got)
	}
	if got := f.state(t, "deliveries", "delivery-one"); got != "uncertain" {
		t.Errorf("delivery state = %q, want uncertain", got)
	}
	if got := f.state(t, "intents", "intent-one"); got != "uncertain" {
		t.Errorf("intent state = %q, want uncertain", got)
	}

	f.deliver(t)
	if got := len(f.fake.sent()); got != 0 {
		t.Fatalf("sendMessage calls = %d after a second pass, want no replay", got)
	}
}
