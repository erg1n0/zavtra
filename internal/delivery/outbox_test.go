package delivery_test

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/delivery"
	"energy-mk/internal/identity"
	"energy-mk/internal/store"
)

type fakeSender struct {
	mu        sync.Mutex
	behaviour []func() (delivery.SendResult, error)
	sent      []delivery.SendRequest
	active    map[int64]int
	maxActive map[int64]int
	delay     time.Duration
	onSend    func()
}

func (f *fakeSender) Send(ctx context.Context, request delivery.SendRequest) (delivery.SendResult, error) {
	f.mu.Lock()
	chat := int64(request.ChatID)
	f.active[chat]++
	if f.active[chat] > f.maxActive[chat] {
		f.maxActive[chat] = f.active[chat]
	}
	f.sent = append(f.sent, request)
	messageID := int64(len(f.sent))
	var next func() (delivery.SendResult, error)
	if len(f.behaviour) > 0 {
		next = f.behaviour[0]
		f.behaviour = f.behaviour[1:]
	}
	delay := f.delay
	onSend := f.onSend
	f.mu.Unlock()
	if onSend != nil {
		onSend()
	}
	if delay > 0 {
		time.Sleep(delay)
	}
	defer func() {
		f.mu.Lock()
		f.active[chat]--
		f.mu.Unlock()
	}()
	if next != nil {
		return next()
	}
	return delivery.SendResult{MessageID: messageID}, nil
}

func (f *fakeSender) sentCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.sent)
}

type fakeRecipients struct {
	mu      sync.Mutex
	state   map[identity.UserID]delivery.Recipient
	blocked []identity.UserID
	onRead  func()
}

func newFakeRecipients(users ...identity.UserID) *fakeRecipients {
	f := &fakeRecipients{state: make(map[identity.UserID]delivery.Recipient)}
	for _, user := range users {
		f.state[user] = delivery.Recipient{
			UserID:               user,
			ChatID:               identity.ChatID(user),
			Found:                true,
			NotificationsEnabled: true,
		}
	}
	return f
}

func (f *fakeRecipients) Recipient(_ context.Context, userID identity.UserID, _ string) (delivery.Recipient, error) {
	f.mu.Lock()
	state, ok := f.state[userID]
	onRead := f.onRead
	f.mu.Unlock()
	if onRead != nil {
		onRead()
	}
	if !ok {
		return delivery.Recipient{UserID: userID}, nil
	}
	return state, nil
}

func (f *fakeRecipients) MarkBlocked(_ context.Context, userID identity.UserID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.blocked = append(f.blocked, userID)
	state := f.state[userID]
	state.Blocked = true
	f.state[userID] = state
	return nil
}

func (f *fakeRecipients) set(userID identity.UserID, mutate func(*delivery.Recipient)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	state := f.state[userID]
	mutate(&state)
	f.state[userID] = state
}

func (f *fakeRecipients) blockedCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.blocked)
}

type fakeSchedule struct {
	usable bool
	err    error
	calls  int
}

func (f *fakeSchedule) ScheduleUsable(context.Context, string) (bool, error) {
	f.calls++
	return f.usable, f.err
}

type unlimitedPacer struct{}

func (unlimitedPacer) Wait(context.Context, identity.ChatID) error { return nil }

func testDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "delivery.db"))
	if err != nil {
		t.Fatalf("open test database: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func seedUser(t *testing.T, db *sql.DB, userID identity.UserID) {
	t.Helper()
	now := time.Now().UTC().Format(time.RFC3339)
	if _, err := db.Exec(`INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (?,?,?,?)`,
		int64(userID), int64(userID), now, now); err != nil {
		t.Fatalf("seed user %d: %v", userID, err)
	}
}

type fixture struct {
	db         *sql.DB
	clock      *clock.FakeClock
	sender     *fakeSender
	recipients *fakeRecipients
	schedule   *fakeSchedule
	outbox     *delivery.Outbox
	logs       *bytes.Buffer
}

type fixtureOptions struct {
	users     []identity.UserID
	behaviour []func() (delivery.SendResult, error)
	config    delivery.Config
	jitter    func() float64
	schedule  *fakeSchedule
	pacer     delivery.Pacer
}

func newFixture(t *testing.T, opts fixtureOptions) *fixture {
	t.Helper()
	db := testDB(t)
	recipients := newFakeRecipients(opts.users...)
	for _, user := range opts.users {
		seedUser(t, db, user)
	}
	sender := &fakeSender{behaviour: opts.behaviour, active: map[int64]int{}, maxActive: map[int64]int{}}
	start := kyivTime(t, "2026-11-17 12:00")
	fakeClock := clock.NewFakeClock(start)
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	cfg := opts.config
	if cfg.Location == nil {
		cfg.Location = kyivLocation(t)
	}
	pacer := opts.pacer
	if pacer == nil {
		pacer = unlimitedPacer{}
	}
	outbox, err := delivery.NewOutbox(db, delivery.Options{
		Clock:      fakeClock,
		Sender:     sender,
		Recipients: recipients,
		Schedule:   opts.schedule,
		Logger:     logger,
		Config:     cfg,
		Pacer:      pacer,
		Jitter:     opts.jitter,
	})
	if err != nil {
		t.Fatalf("new outbox: %v", err)
	}
	return &fixture{db: db, clock: fakeClock, sender: sender, recipients: recipients, schedule: opts.schedule, outbox: outbox, logs: &logs}
}

func (f *fixture) restart(t *testing.T) *delivery.Outbox {
	t.Helper()
	outbox, err := delivery.NewOutbox(f.db, delivery.Options{
		Clock:      f.clock,
		Sender:     f.sender,
		Recipients: f.recipients,
		Schedule:   f.schedule,
		Logger:     slog.New(slog.NewTextHandler(f.logs, nil)),
		Config:     delivery.Config{Location: kyivLocation(t)},
		Pacer:      unlimitedPacer{},
		Jitter:     func() float64 { return 0.5 },
	})
	if err != nil {
		t.Fatalf("restart outbox: %v", err)
	}
	return outbox
}

func (f *fixture) enqueue(t *testing.T, key string, user identity.UserID, mutate func(*delivery.EnqueueRequest)) delivery.EnqueueResult {
	t.Helper()
	now := f.clock.Now()
	request := delivery.EnqueueRequest{
		Key:       key,
		UserID:    user,
		ChatID:    identity.ChatID(user),
		Kind:      "start",
		Text:      "body of " + key,
		ExpiresAt: now.Add(4 * time.Hour),
	}
	if mutate != nil {
		mutate(&request)
	}
	result, err := f.outbox.Enqueue(context.Background(), request)
	if err != nil {
		t.Fatalf("enqueue %s: %v", key, err)
	}
	return result
}

func mustProcess(t *testing.T, outbox *delivery.Outbox) delivery.Batch {
	t.Helper()
	batch, err := outbox.ProcessOnce(context.Background())
	if err != nil {
		t.Fatalf("process once: %v", err)
	}
	return batch
}

func deliveryState(t *testing.T, db *sql.DB, key string) (intentState, deliveryState string) {
	t.Helper()
	err := db.QueryRow(`
SELECT i.state, d.state FROM intents i JOIN deliveries d ON d.intent_id=i.id WHERE i.dedup_key=?`, key).
		Scan(&intentState, &deliveryState)
	if err != nil {
		t.Fatalf("read delivery state for %s: %v", key, err)
	}
	return intentState, deliveryState
}

func attemptCount(t *testing.T, db *sql.DB, key string) int {
	t.Helper()
	var count int
	if err := db.QueryRow(`
SELECT COUNT(*) FROM delivery_attempts a JOIN deliveries d ON d.id=a.delivery_id JOIN intents i ON i.id=d.intent_id WHERE i.dedup_key=?`, key).
		Scan(&count); err != nil {
		t.Fatalf("count attempts: %v", err)
	}
	return count
}

func TestRestartBeforeSendDeliversPersistedIntent(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
	f.enqueue(t, "restart-1", 7, nil)

	restarted := f.restart(t)
	batch := mustProcess(t, restarted)
	if batch.Sent != 1 {
		t.Fatalf("sent = %d, want 1", batch.Sent)
	}
	if f.sender.sentCount() != 1 {
		t.Fatalf("sender calls = %d, want 1", f.sender.sentCount())
	}
	if intent, delivery := deliveryState(t, f.db, "restart-1"); intent != "sent" || delivery != "sent" {
		t.Fatalf("states = %s/%s, want sent/sent", intent, delivery)
	}
}

// TestFrozenAlertTextIsDispatchedUnchanged covers change task 1.3: an
// individual alert's text is composed once at enqueue, and dispatch sends the
// stored bytes exactly, footer included, without re-rendering or normalization.
func TestFrozenAlertTextIsDispatchedUnchanged(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
	frozen := "<b>🔁 Змінено час відключення</b>\n" +
		"Миколаївська область · Черга <b>1.1</b>\n" +
		"23.11.2026 · <b>18:00–19:00</b>\n\nОновлено: 11:30"
	f.enqueue(t, "frozen-footer", 7, func(request *delivery.EnqueueRequest) {
		request.Text = frozen
	})
	batch := mustProcess(t, f.outbox)
	if batch.Sent != 1 || f.sender.sentCount() != 1 {
		t.Fatalf("sent = %d/%d, want 1/1", batch.Sent, f.sender.sentCount())
	}
	if got := f.sender.sent[0].Text; got != frozen {
		t.Fatalf("dispatched text = %q, want the frozen bytes %q", got, frozen)
	}
}

func TestDuplicateKeySuppressed(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
	first := f.enqueue(t, "dup-1", 7, nil)
	second := f.enqueue(t, "dup-1", 7, nil)
	if first.Duplicate {
		t.Fatal("first enqueue reported duplicate")
	}
	if !second.Duplicate {
		t.Fatal("second enqueue was not suppressed")
	}
	if second.IntentID != first.IntentID {
		t.Fatalf("duplicate intent id = %q, want %q", second.IntentID, first.IntentID)
	}
	var intentCount int
	if err := f.db.QueryRow(`SELECT COUNT(*) FROM intents WHERE dedup_key='dup-1'`).Scan(&intentCount); err != nil {
		t.Fatalf("count intents: %v", err)
	}
	if intentCount != 1 {
		t.Fatalf("intents = %d, want 1", intentCount)
	}
	var suppressions int
	if err := f.db.QueryRow(`SELECT COUNT(*) FROM audit_log WHERE action='delivery_duplicate' AND outcome='suppressed'`).Scan(&suppressions); err != nil {
		t.Fatalf("count suppressions: %v", err)
	}
	if suppressions != 1 {
		t.Fatalf("recorded suppressions = %d, want 1", suppressions)
	}
	mustProcess(t, f.outbox)
	if f.sender.sentCount() != 1 {
		t.Fatalf("sender calls = %d, want 1", f.sender.sentCount())
	}
}

func TestPerUserOrderingIsDeterministic(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
	f.enqueue(t, "first", 7, nil)
	f.clock.Advance(time.Second)
	f.enqueue(t, "second", 7, nil)
	f.clock.Advance(time.Second)
	f.enqueue(t, "third", 7, nil)

	mustProcess(t, f.outbox)
	f.sender.mu.Lock()
	defer f.sender.mu.Unlock()
	var order []string
	for _, request := range f.sender.sent {
		order = append(order, strings.TrimPrefix(request.Text, "body of "))
	}
	want := []string{"first", "second", "third"}
	if fmt.Sprint(order) != fmt.Sprint(want) {
		t.Fatalf("order = %v, want %v", order, want)
	}
}

func TestAmbiguousOutcomeIsTerminalUncertain(t *testing.T) {
	f := newFixture(t, fixtureOptions{
		users: []identity.UserID{7},
		behaviour: []func() (delivery.SendResult, error){
			func() (delivery.SendResult, error) {
				return delivery.SendResult{}, delivery.FromStatus(500, "internal", 0, errors.New("500"))
			},
		},
	})
	f.enqueue(t, "ambiguous-1", 7, nil)
	batch := mustProcess(t, f.outbox)
	if batch.Uncertain != 1 {
		t.Fatalf("uncertain = %d, want 1", batch.Uncertain)
	}
	if intent, delivery := deliveryState(t, f.db, "ambiguous-1"); intent != "uncertain" || delivery != "uncertain" {
		t.Fatalf("states = %s/%s, want uncertain/uncertain", intent, delivery)
	}
	f.clock.Advance(24 * time.Hour)
	mustProcess(t, f.outbox)
	if f.sender.sentCount() != 1 {
		t.Fatalf("sender calls = %d, want exactly 1 (no replay)", f.sender.sentCount())
	}
	stats, err := f.outbox.Stats(context.Background())
	if err != nil {
		t.Fatalf("stats: %v", err)
	}
	if stats.Uncertain != 1 {
		t.Fatalf("uncertain count = %d, want 1", stats.Uncertain)
	}
}

func TestRateLimitedRetryUsesSameKeyAndOneAcceptedMessage(t *testing.T) {
	f := newFixture(t, fixtureOptions{
		users: []identity.UserID{7},
		behaviour: []func() (delivery.SendResult, error){
			func() (delivery.SendResult, error) {
				return delivery.SendResult{}, delivery.RateLimited(30*time.Second, errors.New("429"))
			},
		},
	})
	f.enqueue(t, "rate-1", 7, nil)
	batch := mustProcess(t, f.outbox)
	if batch.Retried != 1 {
		t.Fatalf("retried = %d, want 1", batch.Retried)
	}
	if intent, delivery := deliveryState(t, f.db, "rate-1"); intent != "pending" || delivery != "pending" {
		t.Fatalf("states = %s/%s, want pending/pending", intent, delivery)
	}
	mustProcess(t, f.outbox)
	if f.sender.sentCount() != 1 {
		t.Fatalf("retry happened before retry-after elapsed: %d sends", f.sender.sentCount())
	}
	f.clock.Advance(30 * time.Second)
	batch = mustProcess(t, f.outbox)
	if batch.Sent != 1 {
		t.Fatalf("sent after retry = %d, want 1", batch.Sent)
	}
	if f.sender.sentCount() != 2 {
		t.Fatalf("sender calls = %d, want 2 attempts with 1 accepted", f.sender.sentCount())
	}
	if got := attemptCount(t, f.db, "rate-1"); got != 2 {
		t.Fatalf("recorded attempts = %d, want 2", got)
	}
	if intent, delivery := deliveryState(t, f.db, "rate-1"); intent != "sent" || delivery != "sent" {
		t.Fatalf("states = %s/%s, want sent/sent", intent, delivery)
	}
}

func TestUnreachableRetryUsesBoundedBackoff(t *testing.T) {
	f := newFixture(t, fixtureOptions{
		users:  []identity.UserID{7},
		jitter: func() float64 { return 1 },
		config: delivery.Config{RetryBase: 2 * time.Second, RetryMax: 10 * time.Second, Location: kyivLocation(t)},
		behaviour: []func() (delivery.SendResult, error){
			func() (delivery.SendResult, error) {
				return delivery.SendResult{}, delivery.Unreachable(errors.New("refused"))
			},
		},
	})
	f.enqueue(t, "unreachable-1", 7, nil)
	var next string
	if _, err := f.db.Exec(`SELECT 1`); err != nil {
		t.Fatalf("db: %v", err)
	}
	mustProcess(t, f.outbox)
	if err := f.db.QueryRow(`SELECT next_attempt_at FROM deliveries`).Scan(&next); err != nil {
		t.Fatalf("read next attempt: %v", err)
	}
	when, err := time.Parse(time.RFC3339, next)
	if err != nil {
		t.Fatalf("parse next attempt %q: %v", next, err)
	}
	delay := when.Sub(f.clock.Now())
	if delay < 2*time.Second || delay > 10*time.Second {
		t.Fatalf("retry delay = %s, want 2s..10s", delay)
	}
}

func TestRetryExhaustionFailsOnce(t *testing.T) {
	rateLimited := func() (delivery.SendResult, error) {
		return delivery.SendResult{}, delivery.RateLimited(time.Second, errors.New("429"))
	}
	f := newFixture(t, fixtureOptions{
		users:     []identity.UserID{7},
		config:    delivery.Config{MaxAttempts: 3, RetryBase: time.Second, RetryMax: time.Second, Location: kyivLocation(t)},
		behaviour: []func() (delivery.SendResult, error){rateLimited, rateLimited, rateLimited, rateLimited},
	})
	f.enqueue(t, "exhaust-1", 7, nil)
	for range 3 {
		mustProcess(t, f.outbox)
		f.clock.Advance(2 * time.Second)
	}
	if intent, delivery := deliveryState(t, f.db, "exhaust-1"); intent != "failed" || delivery != "failed" {
		t.Fatalf("states = %s/%s, want failed/failed", intent, delivery)
	}
	if got := attemptCount(t, f.db, "exhaust-1"); got != 3 {
		t.Fatalf("recorded attempts = %d, want 3", got)
	}
	if f.sender.sentCount() != 3 {
		t.Fatalf("sender calls = %d, want 3", f.sender.sentCount())
	}
	if strings.Count(f.logs.String(), "delivery terminal failure") != 1 {
		t.Fatalf("terminal failure log entries = %d, want 1:\n%s", strings.Count(f.logs.String(), "delivery terminal failure"), f.logs.String())
	}
}

// seedAttempts records attempts transport calls already made for a key, as a
// revived intent inherits them from its preserved ledger.
func seedAttempts(t *testing.T, db *sql.DB, key string, attempts int) {
	t.Helper()
	var deliveryID string
	if err := db.QueryRow(`SELECT d.id FROM deliveries d JOIN intents i ON i.id=d.intent_id WHERE i.dedup_key=?`, key).
		Scan(&deliveryID); err != nil {
		t.Fatalf("read delivery id for %s: %v", key, err)
	}
	now := time.Now().UTC().Format(time.RFC3339)
	for attempt := 1; attempt <= attempts; attempt++ {
		if _, err := db.Exec(`
INSERT INTO delivery_attempts(id,delivery_id,attempt,started_at,finished_at,outcome,error_class)
VALUES (?,?,?,?,?,'rejected','permanent')`,
			fmt.Sprintf("%s-attempt-%d", key, attempt), deliveryID, attempt, now, now); err != nil {
			t.Fatalf("seed attempt %d for %s: %v", attempt, key, err)
		}
	}
}

// TestExhaustedRetryBudgetFailsWithoutSend covers change task 5.3: a delivery
// revived to pending keeps its attempt ledger, so a spent budget must end
// terminally without another transport call or another ledger row.
func TestExhaustedRetryBudgetFailsWithoutSend(t *testing.T) {
	f := newFixture(t, fixtureOptions{
		users:  []identity.UserID{7},
		config: delivery.Config{MaxAttempts: 3, Location: kyivLocation(t)},
	})
	f.enqueue(t, "budget-spent", 7, nil)
	seedAttempts(t, f.db, "budget-spent", 3)

	batch := mustProcess(t, f.outbox)
	if batch.Failed != 1 {
		t.Fatalf("failed = %d, want 1", batch.Failed)
	}
	if f.sender.sentCount() != 0 {
		t.Fatalf("sender calls = %d, want 0 for a spent budget", f.sender.sentCount())
	}
	if intent, deliveryState := deliveryState(t, f.db, "budget-spent"); intent != "failed" || deliveryState != "failed" {
		t.Fatalf("states = %s/%s, want failed/failed", intent, deliveryState)
	}
	if got := attemptCount(t, f.db, "budget-spent"); got != 3 {
		t.Fatalf("recorded attempts = %d, want the spent ledger preserved at 3", got)
	}
	if !strings.Contains(f.logs.String(), "retry_budget_exhausted") {
		t.Fatalf("terminal log does not report the exhausted budget:\n%s", f.logs.String())
	}

	f.clock.Advance(time.Hour)
	mustProcess(t, f.outbox)
	if f.sender.sentCount() != 0 {
		t.Fatalf("sender calls after failure = %d, want 0", f.sender.sentCount())
	}
	if got := attemptCount(t, f.db, "budget-spent"); got != 3 {
		t.Fatalf("recorded attempts after failure = %d, want 3", got)
	}
}

// TestExhaustedRetryBudgetReleasesHeldCandidate covers the held-resolution
// half of task 5.3: a blocker that provably never delivered must not keep a
// duplicate held, and the released duplicate dispatches normally.
func TestExhaustedRetryBudgetReleasesHeldCandidate(t *testing.T) {
	f := newFixture(t, fixtureOptions{
		users:  []identity.UserID{7},
		config: delivery.Config{MaxAttempts: 2, Location: kyivLocation(t)},
	})
	f.enqueue(t, "budget-blocker", 7, nil)
	futureCandidate(t, f, "budget-candidate", 7)
	holdIntentBehind(t, f.db, "budget-candidate", "budget-blocker")
	seedAttempts(t, f.db, "budget-blocker", 2)

	mustProcess(t, f.outbox)
	if f.sender.sentCount() != 0 {
		t.Fatalf("sender calls = %d, want 0 for a spent budget", f.sender.sentCount())
	}
	if intent, deliveryState := deliveryState(t, f.db, "budget-blocker"); intent != "failed" || deliveryState != "failed" {
		t.Fatalf("blocker states = %s/%s, want failed/failed", intent, deliveryState)
	}
	state, blocking := heldPointer(t, f.db, "budget-candidate")
	if state != "pending" || blocking.Valid {
		t.Fatalf("held candidate = %q blocking %q, want pending without a blocker", state, blocking.String)
	}

	f.clock.Set(f.clock.Now().Add(2 * time.Hour))
	mustProcess(t, f.outbox)
	if f.sender.sentCount() != 1 {
		t.Fatalf("sender calls = %d, want the released candidate sent once", f.sender.sentCount())
	}
	if intent, deliveryState := deliveryState(t, f.db, "budget-candidate"); intent != "sent" || deliveryState != "sent" {
		t.Fatalf("candidate states = %s/%s, want sent/sent", intent, deliveryState)
	}
}

// seedCancelledAttempts records attempts that were claimed but cancelled
// before the transport call. A revived intent keeps this ledger.
func seedCancelledAttempts(t *testing.T, db *sql.DB, key string, attempts int) {
	t.Helper()
	var deliveryID string
	if err := db.QueryRow(`SELECT d.id FROM deliveries d JOIN intents i ON i.id=d.intent_id WHERE i.dedup_key=?`, key).
		Scan(&deliveryID); err != nil {
		t.Fatalf("read delivery id for %s: %v", key, err)
	}
	now := time.Now().UTC().Format(time.RFC3339)
	for attempt := 1; attempt <= attempts; attempt++ {
		if _, err := db.Exec(`
INSERT INTO delivery_attempts(id,delivery_id,attempt,started_at,finished_at,outcome,error_class)
VALUES (?,?,?,?,?,'cancelled','shutdown')`,
			fmt.Sprintf("%s-cancelled-%d", key, attempt), deliveryID, attempt, now, now); err != nil {
			t.Fatalf("seed cancelled attempt %d for %s: %v", attempt, key, err)
		}
	}
}

// TestPreTransportCancellationsDoNotConsumeRetryBudget covers the budget half
// of the retry guard: attempts cancelled before the transport call never
// consumed the budget, so a later eligible revision must still attempt and
// still enjoy its remaining retries. The attempt number continues from the
// preserved ledger so numbering stays unique.
func TestPreTransportCancellationsDoNotConsumeRetryBudget(t *testing.T) {
	rateLimited := func() (delivery.SendResult, error) {
		return delivery.SendResult{}, delivery.RateLimited(time.Second, errors.New("429"))
	}
	f := newFixture(t, fixtureOptions{
		users:     []identity.UserID{7},
		config:    delivery.Config{MaxAttempts: 3, RetryBase: time.Second, RetryMax: time.Second, Location: kyivLocation(t)},
		behaviour: []func() (delivery.SendResult, error){rateLimited},
	})
	f.enqueue(t, "cancelled-ledger", 7, nil)
	seedCancelledAttempts(t, f.db, "cancelled-ledger", 4)

	batch := mustProcess(t, f.outbox)
	if f.sender.sentCount() != 1 {
		t.Fatalf("sender calls = %d, want the first transport attempt", f.sender.sentCount())
	}
	if batch.Retried != 1 {
		t.Fatalf("batch = %+v, want a retry from the remaining budget", batch)
	}
	if intent, deliveryState := deliveryState(t, f.db, "cancelled-ledger"); intent != "pending" || deliveryState != "pending" {
		t.Fatalf("states = %s/%s, want pending/pending", intent, deliveryState)
	}
	var number int
	var outcome string
	if err := f.db.QueryRow(`
SELECT a.attempt, a.outcome FROM delivery_attempts a JOIN deliveries d ON d.id=a.delivery_id
WHERE d.intent_id=(SELECT id FROM intents WHERE dedup_key=?) ORDER BY a.attempt DESC LIMIT 1`,
		"cancelled-ledger").Scan(&number, &outcome); err != nil {
		t.Fatalf("read last attempt: %v", err)
	}
	if number != 5 || outcome != "undelivered" {
		t.Fatalf("last attempt = %d/%s, want 5/undelivered", number, outcome)
	}
}

// TestRecoveredUncertainSurvivesExhaustedBudget covers the terminal half of
// the retry guard: recovery may settle a claimed in-flight delivery as
// uncertain before the worker reaches its exhausted-budget write. The late
// write must preserve that outcome rather than downgrade it to a provably
// undelivered failure.
func TestRecoveredUncertainSurvivesExhaustedBudget(t *testing.T) {
	f := newFixture(t, fixtureOptions{
		users:  []identity.UserID{7},
		config: delivery.Config{MaxAttempts: 1, Location: kyivLocation(t)},
	})
	f.enqueue(t, "recovered-uncertain", 7, nil)

	var once sync.Once
	f.recipients.onRead = func() {
		once.Do(func() {
			if _, err := f.outbox.Recover(context.Background()); err != nil {
				t.Errorf("recover in-flight claim: %v", err)
			}
		})
	}

	mustProcess(t, f.outbox)
	if f.sender.sentCount() != 0 {
		t.Fatalf("sender calls = %d, want none", f.sender.sentCount())
	}
	if intent, deliveryState := deliveryState(t, f.db, "recovered-uncertain"); intent != "uncertain" || deliveryState != "uncertain" {
		t.Fatalf("states = %s/%s, want the recovered uncertain outcome preserved", intent, deliveryState)
	}
	if got := attemptCount(t, f.db, "recovered-uncertain"); got != 1 {
		t.Fatalf("attempt rows = %d, want the single recovered attempt", got)
	}
	if strings.Contains(f.logs.String(), "delivery terminal failure") {
		t.Fatalf("late terminal write logged over a recovered outcome:\n%s", f.logs.String())
	}
}

// TestRecoveredUncertainSurvivesRetryableFailure covers the retry half of the
// lost-claim guard: recovery may settle a claimed in-flight delivery as
// uncertain while its transport call is still outstanding, and that call may
// then return a retryable failure. The late retry write must preserve the
// recovered outcome, keep the attempt closed uncertain, and leave the duplicate
// held behind it suppressed, so a possibly delivered message is never replayed.
func TestRecoveredUncertainSurvivesRetryableFailure(t *testing.T) {
	rateLimited := func() (delivery.SendResult, error) {
		return delivery.SendResult{}, delivery.RateLimited(time.Second, errors.New("429"))
	}
	f := newFixture(t, fixtureOptions{
		users:     []identity.UserID{7},
		behaviour: []func() (delivery.SendResult, error){rateLimited},
	})
	f.enqueue(t, "retry-uncertain", 7, nil)
	futureCandidate(t, f, "held-retry-uncertain", 7)
	holdIntentBehind(t, f.db, "held-retry-uncertain", "retry-uncertain")

	var once sync.Once
	f.sender.onSend = func() {
		once.Do(func() {
			if _, err := f.outbox.Recover(context.Background()); err != nil {
				t.Errorf("recover in-flight claim: %v", err)
			}
		})
	}

	batch := mustProcess(t, f.outbox)
	if batch.Processed != 1 {
		t.Fatalf("batch = %+v, want one processed delivery", batch)
	}
	if f.sender.sentCount() != 1 {
		t.Fatalf("sender calls = %d, want the single interrupted transport call", f.sender.sentCount())
	}
	if intent, deliveryState := deliveryState(t, f.db, "retry-uncertain"); intent != "uncertain" || deliveryState != "uncertain" {
		t.Fatalf("states = %s/%s, want the recovered uncertain outcome preserved", intent, deliveryState)
	}
	if got := attemptCount(t, f.db, "retry-uncertain"); got != 1 {
		t.Fatalf("attempt rows = %d, want the single recovered attempt", got)
	}
	var outcome string
	var finished sql.NullString
	if err := f.db.QueryRow(`
SELECT a.outcome, a.finished_at FROM delivery_attempts a
JOIN deliveries d ON d.id=a.delivery_id JOIN intents i ON i.id=d.intent_id
WHERE i.dedup_key='retry-uncertain'`).Scan(&outcome, &finished); err != nil {
		t.Fatalf("read attempt: %v", err)
	}
	if outcome != "uncertain" || !finished.Valid {
		t.Fatalf("attempt = %q finished=%v, want the recovered attempt closed uncertain", outcome, finished.Valid)
	}
	var nextAttempt sql.NullString
	if err := f.db.QueryRow(`
SELECT d.next_attempt_at FROM deliveries d JOIN intents i ON i.id=d.intent_id
WHERE i.dedup_key='retry-uncertain'`).Scan(&nextAttempt); err != nil {
		t.Fatalf("read next_attempt_at: %v", err)
	}
	if nextAttempt.Valid {
		t.Fatalf("next_attempt_at = %q, want no replay scheduled for an uncertain outcome", nextAttempt.String)
	}
	if state, _ := heldPointer(t, f.db, "held-retry-uncertain"); state != "skipped" {
		t.Fatalf("held candidate state = %q, want suppressed behind an uncertain blocker", state)
	}

	f.clock.Advance(time.Hour)
	mustProcess(t, f.outbox)
	if f.sender.sentCount() != 1 {
		t.Fatalf("sender calls after advancing time = %d, want no replay", f.sender.sentCount())
	}
	if intent, deliveryState := deliveryState(t, f.db, "retry-uncertain"); intent != "uncertain" || deliveryState != "uncertain" {
		t.Fatalf("states after advancing time = %s/%s, want uncertain/uncertain", intent, deliveryState)
	}
}

func TestPermanentErrorIsNotRetried(t *testing.T) {
	f := newFixture(t, fixtureOptions{
		users: []identity.UserID{7},
		behaviour: []func() (delivery.SendResult, error){
			func() (delivery.SendResult, error) {
				return delivery.SendResult{}, delivery.Permanent(errors.New("400"))
			},
		},
	})
	f.enqueue(t, "permanent-1", 7, nil)
	mustProcess(t, f.outbox)
	if intent, delivery := deliveryState(t, f.db, "permanent-1"); intent != "failed" || delivery != "failed" {
		t.Fatalf("states = %s/%s, want failed/failed", intent, delivery)
	}
	if got := attemptCount(t, f.db, "permanent-1"); got != 1 {
		t.Fatalf("attempts = %d, want 1", got)
	}
	f.clock.Advance(time.Hour)
	mustProcess(t, f.outbox)
	if f.sender.sentCount() != 1 {
		t.Fatalf("permanent error retried: %d sends", f.sender.sentCount())
	}
}

func TestBlockedRecipientMarksBlockedAndStopsFurtherSends(t *testing.T) {
	f := newFixture(t, fixtureOptions{
		users: []identity.UserID{7},
		behaviour: []func() (delivery.SendResult, error){
			func() (delivery.SendResult, error) {
				return delivery.SendResult{}, delivery.FromStatus(403, "Forbidden: bot was blocked by the user", 0, errors.New("403"))
			},
		},
	})
	f.enqueue(t, "blocked-1", 7, nil)
	f.enqueue(t, "blocked-2", 7, nil)
	mustProcess(t, f.outbox)
	if f.recipients.blockedCount() != 1 {
		t.Fatalf("MarkBlocked calls = %d, want 1", f.recipients.blockedCount())
	}
	for _, key := range []string{"blocked-1", "blocked-2"} {
		if intent, delivery := deliveryState(t, f.db, key); intent != "blocked" || delivery != "blocked" {
			t.Fatalf("%s states = %s/%s, want blocked/blocked", key, intent, delivery)
		}
	}
	if f.sender.sentCount() != 1 {
		t.Fatalf("sender calls = %d, want 1", f.sender.sentCount())
	}
}

func TestRecoveryClassifiesInFlightAttemptUncertain(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
	f.enqueue(t, "crash-1", 7, nil)
	now := time.Now().UTC().Format(time.RFC3339)
	if _, err := f.db.Exec(`UPDATE deliveries SET state='in_flight', claimed_by='crashed', claimed_until=?`, now); err != nil {
		t.Fatalf("simulate crash: %v", err)
	}
	if _, err := f.db.Exec(`UPDATE intents SET state='processing'`); err != nil {
		t.Fatalf("simulate intent crash: %v", err)
	}
	var deliveryID string
	if err := f.db.QueryRow(`SELECT id FROM deliveries`).Scan(&deliveryID); err != nil {
		t.Fatalf("read delivery: %v", err)
	}
	if _, err := f.db.Exec(`INSERT INTO delivery_attempts(id,delivery_id,attempt,started_at,outcome) VALUES ('attempt-1',?,1,?,'in_flight')`, deliveryID, now); err != nil {
		t.Fatalf("simulate attempt: %v", err)
	}

	restarted := f.restart(t)
	recovered, err := restarted.Recover(context.Background())
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	if recovered != 1 {
		t.Fatalf("recovered = %d, want 1", recovered)
	}
	if intent, delivery := deliveryState(t, f.db, "crash-1"); intent != "uncertain" || delivery != "uncertain" {
		t.Fatalf("states = %s/%s, want uncertain/uncertain", intent, delivery)
	}
	mustProcess(t, restarted)
	if f.sender.sentCount() != 0 {
		t.Fatalf("recovered uncertain intent was resent: %d sends", f.sender.sentCount())
	}
	var outcome string
	if err := f.db.QueryRow(`SELECT outcome FROM delivery_attempts WHERE id='attempt-1'`).Scan(&outcome); err != nil {
		t.Fatalf("read attempt outcome: %v", err)
	}
	if outcome != "uncertain" {
		t.Fatalf("attempt outcome = %q, want uncertain", outcome)
	}
}

func TestRecoveryTerminalUpdatesAreAtomic(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
	f.enqueue(t, "crash-atomic", 7, nil)
	now := time.Now().UTC().Format(time.RFC3339)
	if _, err := f.db.Exec(`UPDATE deliveries SET state='in_flight', claimed_by='crashed', claimed_until=?`, now); err != nil {
		t.Fatalf("simulate crash: %v", err)
	}
	if _, err := f.db.Exec(`UPDATE intents SET state='processing'`); err != nil {
		t.Fatalf("simulate intent crash: %v", err)
	}
	var deliveryID string
	if err := f.db.QueryRow(`SELECT id FROM deliveries`).Scan(&deliveryID); err != nil {
		t.Fatalf("read delivery: %v", err)
	}
	if _, err := f.db.Exec(`INSERT INTO delivery_attempts(id,delivery_id,attempt,started_at,outcome) VALUES ('attempt-1',?,1,?,'in_flight')`, deliveryID, now); err != nil {
		t.Fatalf("simulate attempt: %v", err)
	}
	if _, err := f.db.Exec(`CREATE TRIGGER fail_recovery BEFORE UPDATE ON intents WHEN NEW.state='uncertain' BEGIN SELECT RAISE(ABORT, 'recovery interrupted'); END`); err != nil {
		t.Fatalf("install recovery trigger: %v", err)
	}

	restarted := f.restart(t)
	if _, err := restarted.Recover(context.Background()); err == nil {
		t.Fatal("recover must fail while the terminal transaction is interrupted")
	}
	if intent, delivery := deliveryState(t, f.db, "crash-atomic"); intent != "processing" || delivery != "in_flight" {
		t.Fatalf("states after aborted recovery = %s/%s, want the interrupted claim preserved", intent, delivery)
	}
	var outcome string
	var finished sql.NullString
	if err := f.db.QueryRow(`SELECT outcome, finished_at FROM delivery_attempts WHERE id='attempt-1'`).Scan(&outcome, &finished); err != nil {
		t.Fatalf("read attempt: %v", err)
	}
	if outcome != "in_flight" || finished.Valid {
		t.Fatalf("attempt after aborted recovery = %q/%v, want the open in-flight attempt", outcome, finished)
	}

	if _, err := f.db.Exec(`DROP TRIGGER fail_recovery`); err != nil {
		t.Fatalf("drop recovery trigger: %v", err)
	}
	recovered, err := restarted.Recover(context.Background())
	if err != nil {
		t.Fatalf("retried recover: %v", err)
	}
	if recovered != 1 {
		t.Fatalf("retried recovered = %d, want 1", recovered)
	}
	if intent, delivery := deliveryState(t, f.db, "crash-atomic"); intent != "uncertain" || delivery != "uncertain" {
		t.Fatalf("states after retried recovery = %s/%s, want uncertain/uncertain", intent, delivery)
	}
}

func TestCancelUpdatesAreAtomic(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
	f.enqueue(t, "cancel-atomic", 7, nil)
	if _, err := f.db.Exec(`CREATE TRIGGER fail_cancel BEFORE UPDATE ON deliveries WHEN NEW.state='cancelled' BEGIN SELECT RAISE(ABORT, 'cancel interrupted'); END`); err != nil {
		t.Fatalf("install cancel trigger: %v", err)
	}

	cancelled, err := f.outbox.Cancel(context.Background(), "cancel-atomic")
	if err == nil {
		t.Fatal("cancel must surface the interrupted update")
	}
	if cancelled {
		t.Fatal("cancellation was reported although the transition rolled back")
	}
	if intent, delivery := deliveryState(t, f.db, "cancel-atomic"); intent != "pending" || delivery != "pending" {
		t.Fatalf("states after aborted cancel = %s/%s, want pending/pending", intent, delivery)
	}

	if _, err := f.db.Exec(`DROP TRIGGER fail_cancel`); err != nil {
		t.Fatalf("drop cancel trigger: %v", err)
	}
	cancelled, err = f.outbox.Cancel(context.Background(), "cancel-atomic")
	if err != nil || !cancelled {
		t.Fatalf("retried cancel = %v, err=%v, want cancelled", cancelled, err)
	}
	if intent, delivery := deliveryState(t, f.db, "cancel-atomic"); intent != "cancelled" || delivery != "cancelled" {
		t.Fatalf("states after retried cancel = %s/%s, want cancelled/cancelled", intent, delivery)
	}
}

func TestStaleScheduleCancelsIntent(t *testing.T) {
	schedule := &fakeSchedule{usable: false}
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}, schedule: schedule})
	f.enqueue(t, "stale-1", 7, func(request *delivery.EnqueueRequest) {
		request.RequiresFreshSchedule = true
	})
	mustProcess(t, f.outbox)
	if f.sender.sentCount() != 0 {
		t.Fatalf("stale schedule intent was sent")
	}
	if intent, delivery := deliveryState(t, f.db, "stale-1"); intent != "cancelled" || delivery != "cancelled" {
		t.Fatalf("states = %s/%s, want cancelled/cancelled", intent, delivery)
	}
	if schedule.calls != 1 {
		t.Fatalf("schedule revalidations = %d, want 1", schedule.calls)
	}
}

func TestQuietHoursSuppressAndEmergencyBypass(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
	f.clock.Set(kyivTime(t, "2026-11-17 23:30"))
	f.recipients.set(7, func(recipient *delivery.Recipient) {
		recipient.QuietHours = &delivery.QuietWindow{StartMinute: 23 * 60, EndMinute: 7 * 60}
	})
	f.enqueue(t, "quiet-1", 7, nil)
	mustProcess(t, f.outbox)
	if f.sender.sentCount() != 0 {
		t.Fatal("normal intent sent during quiet hours")
	}
	if intent, delivery := deliveryState(t, f.db, "quiet-1"); intent != "skipped" || delivery != "skipped" {
		t.Fatalf("states = %s/%s, want skipped/skipped", intent, delivery)
	}

	f.recipients.set(7, func(recipient *delivery.Recipient) { recipient.EmergencyBypass = true })
	f.enqueue(t, "quiet-emergency", 7, func(request *delivery.EnqueueRequest) { request.Emergency = true })
	mustProcess(t, f.outbox)
	if f.sender.sentCount() != 1 {
		t.Fatalf("opted-in emergency was suppressed")
	}
}

func TestSilencedRecipientSuppressesDeferredIntent(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
	f.clock.Set(kyivTime(t, "2026-11-17 12:00"))
	f.recipients.set(7, func(recipient *delivery.Recipient) { recipient.NotificationsEnabled = false })
	f.enqueue(t, "silence-1", 7, func(request *delivery.EnqueueRequest) {
		request.Quiet = delivery.QuietDefer
	})
	batch := mustProcess(t, f.outbox)
	if batch.Deferred != 0 {
		t.Fatalf("deferred = %d, want 0 for indefinite silence", batch.Deferred)
	}
	if f.sender.sentCount() != 0 {
		t.Fatal("silenced intent was sent")
	}
	if intent, delivery := deliveryState(t, f.db, "silence-1"); intent != "skipped" || delivery != "skipped" {
		t.Fatalf("states = %s/%s, want skipped/skipped", intent, delivery)
	}
	f.clock.Advance(72 * time.Hour)
	mustProcess(t, f.outbox)
	if f.sender.sentCount() != 0 {
		t.Fatal("indefinite silence was treated as a timed pause")
	}
}

// TestNotificationsDisabledAfterEnqueueSuppressesWithoutReplay pins delivery-
// time enforcement of the profile toggle: a deferred intent enqueued while
// enabled is suppressed once the profile is silenced before dispatch, and
// re-enabling notifications never replays the suppressed intent.
func TestNotificationsDisabledAfterEnqueueSuppressesWithoutReplay(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
	f.clock.Set(kyivTime(t, "2026-11-17 12:00"))
	f.enqueue(t, "toggle-1", 7, func(request *delivery.EnqueueRequest) {
		request.Quiet = delivery.QuietDefer
	})

	f.recipients.set(7, func(recipient *delivery.Recipient) { recipient.NotificationsEnabled = false })
	batch := mustProcess(t, f.outbox)
	if batch.Suppressed != 1 || batch.Deferred != 0 {
		t.Fatalf("batch = %+v, want one suppression and no deferral", batch)
	}
	if f.sender.sentCount() != 0 {
		t.Fatal("intent enqueued before the toggle was sent after disable")
	}
	if intent, delivery := deliveryState(t, f.db, "toggle-1"); intent != "skipped" || delivery != "skipped" {
		t.Fatalf("states = %s/%s, want the suppression recorded as skipped/skipped", intent, delivery)
	}

	f.recipients.set(7, func(recipient *delivery.Recipient) { recipient.NotificationsEnabled = true })
	f.clock.Advance(time.Hour)
	mustProcess(t, f.outbox)
	if f.sender.sentCount() != 0 {
		t.Fatal("suppressed intent was replayed after notifications were re-enabled")
	}
}

func TestExpiredIntentIsNeverSent(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
	f.enqueue(t, "expire-1", 7, func(request *delivery.EnqueueRequest) {
		request.ExpiresAt = f.clock.Now().Add(time.Hour)
	})
	f.clock.Advance(2 * time.Hour)
	mustProcess(t, f.outbox)
	if f.sender.sentCount() != 0 {
		t.Fatal("expired intent was sent")
	}
	if intent, delivery := deliveryState(t, f.db, "expire-1"); intent != "expired" || delivery != "skipped" {
		t.Fatalf("states = %s/%s, want expired/skipped", intent, delivery)
	}
}

func TestDeletionRequestedCancelsDelivery(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
	f.recipients.set(7, func(recipient *delivery.Recipient) { recipient.DeletionRequested = true })
	f.enqueue(t, "delete-1", 7, nil)
	mustProcess(t, f.outbox)
	if f.sender.sentCount() != 0 {
		t.Fatal("delivery sent for a deletion-requested user")
	}
	if intent, delivery := deliveryState(t, f.db, "delete-1"); intent != "cancelled" || delivery != "cancelled" {
		t.Fatalf("states = %s/%s, want cancelled/cancelled", intent, delivery)
	}
}

func TestTerminalFailureLoggedOnceWithoutBodyOrToken(t *testing.T) {
	f := newFixture(t, fixtureOptions{
		users: []identity.UserID{7},
		behaviour: []func() (delivery.SendResult, error){
			func() (delivery.SendResult, error) {
				return delivery.SendResult{}, delivery.Ambiguous(errors.New("reset"))
			},
		},
	})
	f.enqueue(t, "log-1", 7, func(request *delivery.EnqueueRequest) {
		request.Text = "SECRET-BODY-TEXT"
	})
	mustProcess(t, f.outbox)
	logged := f.logs.String()
	if count := strings.Count(logged, "delivery terminal failure"); count != 1 {
		t.Fatalf("terminal failure entries = %d, want 1:\n%s", count, logged)
	}
	for _, forbidden := range []string{"SECRET-BODY-TEXT", "body of", "bot-token"} {
		if strings.Contains(logged, forbidden) {
			t.Fatalf("log contains forbidden value %q:\n%s", forbidden, logged)
		}
	}
	for _, required := range []string{"intent_key=log-1", "attempt=1", "error_class=ambiguous"} {
		if !strings.Contains(logged, required) {
			t.Fatalf("log missing %q:\n%s", required, logged)
		}
	}
}

func TestWorkersNeverSendConcurrentlyToSameChat(t *testing.T) {
	f := newFixture(t, fixtureOptions{
		users:  []identity.UserID{7, 8},
		config: delivery.Config{Workers: 4, PollInterval: 5 * time.Millisecond, BatchSize: 20, Location: kyivLocation(t)},
	})
	f.sender.delay = 15 * time.Millisecond
	for index := range 4 {
		f.enqueue(t, fmt.Sprintf("chat-7-%d", index), 7, nil)
		f.enqueue(t, fmt.Sprintf("chat-8-%d", index), 8, nil)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- f.outbox.Run(ctx) }()

	deadline := time.Now().Add(5 * time.Second)
	for {
		stats, err := f.outbox.Stats(context.Background())
		if err != nil {
			t.Fatalf("stats: %v", err)
		}
		if stats.Pending == 0 && stats.InFlight == 0 {
			if stats.Sent != 8 {
				t.Fatalf("sent = %d, want 8", stats.Sent)
			}
			break
		}
		if time.Now().After(deadline) {
			cancel()
			<-done
			t.Fatalf("deliveries did not finish: %+v", stats)
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("run: %v", err)
	}
	f.sender.mu.Lock()
	defer f.sender.mu.Unlock()
	for chat, active := range f.sender.maxActive {
		if active > 1 {
			t.Fatalf("chat %d saw %d concurrent sends", chat, active)
		}
	}
}

func TestCancelPreventsPendingDelivery(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
	f.enqueue(t, "cancel-1", 7, nil)
	cancelled, err := f.outbox.Cancel(context.Background(), "cancel-1")
	if err != nil {
		t.Fatalf("cancel: %v", err)
	}
	if !cancelled {
		t.Fatal("cancel reported no cancellation")
	}
	mustProcess(t, f.outbox)
	if f.sender.sentCount() != 0 {
		t.Fatal("cancelled intent was sent")
	}
	if intent, delivery := deliveryState(t, f.db, "cancel-1"); intent != "cancelled" || delivery != "cancelled" {
		t.Fatalf("states = %s/%s, want cancelled/cancelled", intent, delivery)
	}
}

func TestCancelUserCancelsEveryPendingIntent(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7, 8}})
	f.enqueue(t, "user-7-a", 7, nil)
	f.enqueue(t, "user-7-b", 7, nil)
	f.enqueue(t, "user-8-a", 8, nil)
	count, err := f.outbox.CancelUser(context.Background(), 7)
	if err != nil {
		t.Fatalf("cancel user: %v", err)
	}
	if count != 2 {
		t.Fatalf("cancelled = %d, want 2", count)
	}
	mustProcess(t, f.outbox)
	if f.sender.sentCount() != 1 {
		t.Fatalf("sender calls = %d, want only the other user's message", f.sender.sentCount())
	}
}

// blockingPacer reports when a send reached the pacing gate and holds it until
// released, so a test can change delivery state while the worker is paced.
type blockingPacer struct {
	entered chan struct{}
	release chan struct{}
}

func newBlockingPacer() *blockingPacer {
	return &blockingPacer{entered: make(chan struct{}, 1), release: make(chan struct{})}
}

func (p *blockingPacer) Wait(ctx context.Context, _ identity.ChatID) error {
	select {
	case p.entered <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-p.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestDeletionDuringPacingPreventsSend(t *testing.T) {
	pacer := newBlockingPacer()
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}, pacer: pacer})
	f.enqueue(t, "delete-race-1", 7, func(request *delivery.EnqueueRequest) {
		request.Text = "SECRET-DELETION-BODY"
	})

	type outcome struct {
		batch delivery.Batch
		err   error
	}
	done := make(chan outcome, 1)
	go func() {
		batch, err := f.outbox.ProcessOnce(context.Background())
		done <- outcome{batch: batch, err: err}
	}()

	select {
	case <-pacer.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("worker never reached the pacing gate")
	}

	// A deletion completes while the worker is paced: the recipient state and
	// the persisted intent/delivery rows all change.
	f.recipients.set(7, func(recipient *delivery.Recipient) { recipient.DeletionRequested = true })
	now := time.Now().UTC().Format(time.RFC3339)
	if _, err := f.db.Exec(`UPDATE intents SET state='cancelled', updated_at=? WHERE user_id=?`, now, 7); err != nil {
		t.Fatalf("cancel intents: %v", err)
	}
	if _, err := f.db.Exec(`UPDATE deliveries SET state='cancelled', updated_at=? WHERE user_id=?`, now, 7); err != nil {
		t.Fatalf("cancel deliveries: %v", err)
	}
	close(pacer.release)

	select {
	case result := <-done:
		if result.err != nil {
			t.Fatalf("process once: %v", result.err)
		}
		if result.batch.Sent != 0 || result.batch.Processed != 1 {
			t.Fatalf("batch = %+v, want one processed and zero sent", result.batch)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not finish after pacing was released")
	}

	if f.sender.sentCount() != 0 {
		t.Fatalf("sender calls = %d, want 0 after deletion during pacing", f.sender.sentCount())
	}
	if intent, delivery := deliveryState(t, f.db, "delete-race-1"); intent != "cancelled" || delivery != "cancelled" {
		t.Fatalf("states = %s/%s, want cancelled/cancelled", intent, delivery)
	}
	var attemptState, attemptOutcome string
	if err := f.db.QueryRow(`
SELECT COALESCE(finished_at,''), COALESCE(outcome,'') FROM delivery_attempts a
JOIN deliveries d ON d.id=a.delivery_id JOIN intents i ON i.id=d.intent_id
WHERE i.dedup_key='delete-race-1'`).Scan(&attemptState, &attemptOutcome); err != nil {
		t.Fatalf("read attempt outcome: %v", err)
	}
	if attemptState == "" || attemptOutcome != "cancelled" {
		t.Fatalf("attempt finished_at=%q outcome=%q, want a closed cancelled attempt", attemptState, attemptOutcome)
	}
	logged := f.logs.String()
	if strings.Count(logged, "delivery terminal skip") != 1 {
		t.Fatalf("terminal skip log entries = %d, want 1:\n%s", strings.Count(logged, "delivery terminal skip"), logged)
	}
	for _, forbidden := range []string{"SECRET-DELETION-BODY", "body of"} {
		if strings.Contains(logged, forbidden) {
			t.Fatalf("log contains forbidden value %q:\n%s", forbidden, logged)
		}
	}
}
