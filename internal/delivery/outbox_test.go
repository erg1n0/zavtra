package delivery_test

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/delivery"
	"energy-mk/internal/identity"
	"energy-mk/internal/store"
	"energy-mk/internal/telegram"
	turso "turso.tech/database/tursogo"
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
	if f.active == nil {
		f.active = map[int64]int{}
	}
	if f.maxActive == nil {
		f.maxActive = map[int64]int{}
	}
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
	mu       sync.Mutex
	state    map[identity.UserID]delivery.Recipient
	blocked  []identity.UserID
	blockErr error
	onRead   func()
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

func (f *fakeRecipients) RecipientTx(ctx context.Context, _ *sql.Tx, userID identity.UserID, profileID string) (delivery.Recipient, error) {
	return f.Recipient(ctx, userID, profileID)
}

func (f *fakeRecipients) MarkBlocked(_ context.Context, userID identity.UserID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.blocked = append(f.blocked, userID)
	if f.blockErr != nil {
		return f.blockErr
	}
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
func TestBlockedRecipientLogsEveryCommittedCascade(t *testing.T) {
	f := newFixture(t, fixtureOptions{
		users: []identity.UserID{7},
		behaviour: []func() (delivery.SendResult, error){
			func() (delivery.SendResult, error) {
				return delivery.SendResult{}, delivery.FromStatus(403, "Forbidden: bot was blocked by the user", 0, errors.New("403"))
			},
		},
	})
	for i := range 204 {
		f.enqueue(t, fmt.Sprintf("cascade-%03d", i), 7, nil)
	}
	if _, err := f.outbox.ProcessOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	logged := captureLogs(f)
	var unique []string
	seen := make(map[string]bool)
	for _, line := range strings.Split(logged, "\n") {
		if !strings.Contains(line, "delivery terminal failure") {
			continue
		}
		start := strings.Index(line, "delivery_id=")
		if start < 0 {
			continue
		}
		id := strings.Fields(line[start:])[0]
		if seen[id] {
			t.Fatalf("duplicate terminal record for %s", id)
		}
		seen[id] = true
		unique = append(unique, id)
	}
	if len(unique) != 204 {
		t.Fatalf("terminal records = %d, want 204 including the claimed delivery:\n%s", len(unique), logged)
	}
	for _, id := range unique {
		var terminal string
		if err := f.db.QueryRow(`SELECT state FROM deliveries WHERE id=?`, strings.TrimPrefix(id, "delivery_id=")).Scan(&terminal); err != nil {
			t.Fatalf("logged delivery %s: %v", id, err)
		}
		if terminal != "blocked" {
			t.Fatalf("logged delivery %s has state %s, want blocked", id, terminal)
		}
	}
}

type failingLogHandler struct{}

func (failingLogHandler) Enabled(context.Context, slog.Level) bool { return true }
func (failingLogHandler) Handle(context.Context, slog.Record) error {
	return errors.New("log sink unavailable")
}
func (f failingLogHandler) WithAttrs([]slog.Attr) slog.Handler { return f }
func (f failingLogHandler) WithGroup(string) slog.Handler      { return f }

func TestBlockedRecipientLoggerFailureDoesNotChangeOutcome(t *testing.T) {
	f := newFixture(t, fixtureOptions{
		users: []identity.UserID{7},
		behaviour: []func() (delivery.SendResult, error){
			func() (delivery.SendResult, error) {
				return delivery.SendResult{}, delivery.FromStatus(403, "Forbidden: bot was blocked by the user", 0, errors.New("403"))
			},
		},
		logger: slog.New(failingLogHandler{}),
	})
	f.enqueue(t, "logger-primary", 7, nil)
	f.enqueue(t, "logger-cascade", 7, nil)
	if _, err := f.outbox.ProcessOnce(context.Background()); err != nil {
		t.Fatalf("logger failure changed the process result: %v", err)
	}
	for _, key := range []string{"logger-primary", "logger-cascade"} {
		if intent, state := deliveryState(t, f.db, key); intent != "blocked" || state != "blocked" {
			t.Fatalf("%s states = %s/%s, want blocked/blocked", key, intent, state)
		}
	}
	f.clock.Advance(time.Hour)
	mustProcess(t, f.outbox)
	if f.sender.sentCount() != 1 {
		t.Fatalf("logger failure caused a retry: %d sends", f.sender.sentCount())
	}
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

type reasonSchedule struct {
	validation delivery.ScheduleValidation
	err        error
}

func (s reasonSchedule) ValidateSchedule(context.Context, *sql.Tx, string, string, time.Time) (delivery.ScheduleValidation, error) {
	return s.validation, s.err
}

func (reasonSchedule) RefreshSchedule(context.Context, string, string) error { return nil }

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
	logger    *slog.Logger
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
	if opts.logger != nil {
		logger = opts.logger
	}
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

// TestFractionalNotBeforeDelivery exercises both historical app-written
// RFC3339Nano timestamps and the outbox's own enqueue path.
func TestFractionalNotBeforeDelivery(t *testing.T) {
	for _, tc := range []struct {
		name      string
		offset    time.Duration
		persisted bool
	}{
		{"due restoration", 433 * time.Millisecond, true},
		{"future restoration", 700 * time.Millisecond, true},
		{"whole second legacy", 0, true},
		{"fractional enqueue", 700 * time.Millisecond, false},
		{"nanosecond boundary", 500*time.Millisecond + time.Nanosecond, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
			base := f.clock.Now()
			due := base.Add(tc.offset)
			f.enqueue(t, "precision", 7, func(req *delivery.EnqueueRequest) {
				req.Kind = "restoration"
				if !tc.persisted {
					req.NotBefore = due
				}
			})
			if tc.persisted {
				_, err := f.db.Exec(`UPDATE intents SET not_before=? WHERE dedup_key='precision'`, due.UTC().Format(time.RFC3339Nano))
				if err != nil {
					t.Fatal(err)
				}
			}

			f.clock.Advance(500 * time.Millisecond)
			mustProcess(t, f.outbox)
			if tc.offset > 500*time.Millisecond {
				intent, state := deliveryState(t, f.db, "precision")
				if intent != "pending" || state != "pending" || f.sender.sentCount() != 0 || attemptCount(t, f.db, "precision") != 0 {
					t.Fatalf("future intent=%s delivery=%s sends=%d attempts=%d", intent, state, f.sender.sentCount(), attemptCount(t, f.db, "precision"))
				}
				f.clock.Advance(tc.offset - 500*time.Millisecond)
				mustProcess(t, f.outbox)
			}
			intent, state := deliveryState(t, f.db, "precision")
			if intent != "sent" || state != "sent" || f.sender.sentCount() != 1 || attemptCount(t, f.db, "precision") != 1 {
				t.Fatalf("due intent=%s delivery=%s sends=%d attempts=%d", intent, state, f.sender.sentCount(), attemptCount(t, f.db, "precision"))
			}
			mustProcess(t, f.outbox)
			if f.sender.sentCount() != 1 {
				t.Fatalf("sent %d times, want once", f.sender.sentCount())
			}
		})
	}
}

func TestTransportAttemptDiagnostics(t *testing.T) {
	tests := []struct {
		name                                             string
		err                                              error
		state, reason, stage, class, transmission, retry string
	}{
		{"retry", delivery.Unreachable(errors.New("private")), "pending", "", "transport", "network_unavailable", "pre_transmission_failure", "retry_scheduled"},
		{"ambiguous", delivery.Ambiguous(errors.New("private")), "uncertain", "send_outcome_uncertain", "transport", "unknown", "acceptance_unknown", "no_retry_possible_acceptance"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t, fixtureOptions{users: []identity.UserID{1}, behaviour: []func() (delivery.SendResult, error){func() (delivery.SendResult, error) { return delivery.SendResult{}, tt.err }}})
			f.enqueue(t, "diagnostic", 1, nil)
			if _, err := f.outbox.ProcessOnce(context.Background()); err != nil {
				t.Fatal(err)
			}
			var state, stage, class, transmission, retry string
			var reason sql.NullString
			var httpStatus, apiStatus sql.NullInt64
			err := f.db.QueryRow(`SELECT d.state,d.terminal_reason_code,a.transport_stage,a.transport_class,a.transmission_knowledge,a.retry_disposition,a.http_status,a.api_status FROM deliveries d JOIN delivery_attempts a ON a.delivery_id=d.id`).Scan(&state, &reason, &stage, &class, &transmission, &retry, &httpStatus, &apiStatus)
			if err != nil {
				t.Fatal(err)
			}
			if state != tt.state || reason.String != tt.reason || stage != tt.stage || class != tt.class || transmission != tt.transmission || retry != tt.retry || httpStatus.Valid || apiStatus.Valid {
				t.Fatalf("got %q %q %q %q %q %q status %v/%v", state, reason.String, stage, class, transmission, retry, httpStatus, apiStatus)
			}
			if tt.state == "uncertain" {
				f.clock.Advance(24 * time.Hour)
				if _, err := f.outbox.ProcessOnce(context.Background()); err != nil {
					t.Fatal(err)
				}
				if f.sender.sentCount() != 1 {
					t.Fatalf("uncertain send repeated")
				}
			}
		})
	}
}

func TestTransportObservedResponseStatus(t *testing.T) {
	apiErr := &telegram.APIError{HTTPStatus: 429, Code: 429, CodeFromAPI: true}
	f := newFixture(t, fixtureOptions{users: []identity.UserID{1}, behaviour: []func() (delivery.SendResult, error){
		func() (delivery.SendResult, error) {
			return delivery.SendResult{}, delivery.FromStatus(apiErr.Code, "", time.Second, apiErr)
		},
	}})
	f.enqueue(t, "response", 1, nil)
	if _, err := f.outbox.ProcessOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	var httpStatus, apiStatus sql.NullInt64
	if err := f.db.QueryRow(`SELECT http_status,api_status FROM delivery_attempts`).Scan(&httpStatus, &apiStatus); err != nil {
		t.Fatal(err)
	}
	if !httpStatus.Valid || httpStatus.Int64 != 429 || !apiStatus.Valid || apiStatus.Int64 != 429 {
		t.Fatalf("observed statuses = %v/%v", httpStatus, apiStatus)
	}
}

// TestAttemptFactsUseOnlyObservedTransportEvidence pins the attempt diagnostic
// contract: a received Bot API response is the only evidence for
// response_received, a locally decided rejection never claims one, and a
// timeout or reset leaves acceptance unknown rather than inventing a response.
func TestAttemptFactsUseOnlyObservedTransportEvidence(t *testing.T) {
	observedReject := &telegram.APIError{HTTPStatus: 400, Code: 400, CodeFromAPI: true}
	observedGateway := &telegram.APIError{HTTPStatus: 502}
	observedLimit := &telegram.APIError{HTTPStatus: 429, Code: 429, CodeFromAPI: true, RetryAfter: time.Second}

	tests := []struct {
		name                              string
		err                               error
		state, reason                     string
		stage, class, transmission, retry string
		httpStatus, apiStatus             int
	}{
		{
			name:  "local permanent rejection is pre-transmission",
			err:   delivery.Permanent(errors.New("locally rejected")),
			state: "failed", reason: "delivery_rejected",
			stage: "transport", class: "none", transmission: "pre_transmission_failure", retry: "no_retry_known_failure",
		},
		{
			name:  "local message-too-long rejection is pre-transmission",
			err:   delivery.Permanent(fmt.Errorf("oversized: %w", telegram.ErrMessageTooLong)),
			state: "failed", reason: "delivery_rejected",
			stage: "transport", class: "none", transmission: "pre_transmission_failure", retry: "no_retry_known_failure",
		},
		{
			name:  "observed API rejection reports response and codes",
			err:   delivery.FromStatus(observedReject.Code, "", 0, observedReject),
			state: "failed", reason: "delivery_rejected",
			stage: "response", class: "api_rejection", transmission: "response_received", retry: "no_retry_known_failure",
			httpStatus: 400, apiStatus: 400,
		},
		{
			name:  "observed HTTP status without an API code reports http_response",
			err:   delivery.FromStatus(observedGateway.HTTPStatus, "", 0, observedGateway),
			state: "uncertain", reason: "send_outcome_uncertain",
			stage: "response", class: "http_response", transmission: "response_received", retry: "no_retry_possible_acceptance",
			httpStatus: 502,
		},
		{
			name:  "timeout leaves acceptance unknown",
			err:   fmt.Errorf("send: %w", context.DeadlineExceeded),
			state: "uncertain", reason: "send_outcome_uncertain",
			stage: "transport", class: "timeout", transmission: "acceptance_unknown", retry: "no_retry_possible_acceptance",
		},
		{
			name:  "reset leaves acceptance unknown",
			err:   fmt.Errorf("send: %w", syscall.ECONNRESET),
			state: "uncertain", reason: "send_outcome_uncertain",
			stage: "transport", class: "connection_reset", transmission: "acceptance_unknown", retry: "no_retry_possible_acceptance",
		},
		{
			name:  "observed rate limit records a scheduled retry",
			err:   delivery.FromStatus(observedLimit.Code, "", time.Second, observedLimit),
			state: "pending",
			stage: "response", class: "api_rejection", transmission: "response_received", retry: "retry_scheduled",
			httpStatus: 429, apiStatus: 429,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			f := newFixture(t, fixtureOptions{users: []identity.UserID{1}, behaviour: []func() (delivery.SendResult, error){
				func() (delivery.SendResult, error) { return delivery.SendResult{}, test.err },
			}})
			f.enqueue(t, "attempt-facts", 1, nil)
			if _, err := f.outbox.ProcessOnce(context.Background()); err != nil {
				t.Fatal(err)
			}
			var state string
			var reason sql.NullString
			var stage, class, transmission, retry string
			var httpStatus, apiStatus sql.NullInt64
			if err := f.db.QueryRow(`
SELECT d.state, d.terminal_reason_code, a.transport_stage, a.transport_class, a.transmission_knowledge, a.retry_disposition, a.http_status, a.api_status
FROM intents i JOIN deliveries d ON d.intent_id=i.id JOIN delivery_attempts a ON a.delivery_id=d.id
WHERE i.dedup_key='attempt-facts'`).Scan(&state, &reason, &stage, &class, &transmission, &retry, &httpStatus, &apiStatus); err != nil {
				t.Fatal(err)
			}
			if state != test.state || reason.String != test.reason || stage != test.stage || class != test.class ||
				transmission != test.transmission || retry != test.retry {
				t.Fatalf("facts = %q %q %q %q %q %q, want %q %q %q %q %q %q",
					state, reason.String, stage, class, transmission, retry,
					test.state, test.reason, test.stage, test.class, test.transmission, test.retry)
			}
			if got := int(httpStatus.Int64); got != test.httpStatus || httpStatus.Valid != (test.httpStatus != 0) {
				t.Fatalf("http status = %v (%v), want %d", httpStatus.Int64, httpStatus.Valid, test.httpStatus)
			}
			if got := int(apiStatus.Int64); got != test.apiStatus || apiStatus.Valid != (test.apiStatus != 0) {
				t.Fatalf("api status = %v (%v), want %d", apiStatus.Int64, apiStatus.Valid, test.apiStatus)
			}
		})
	}
}

// TestRetryableAttemptStaysNonterminalUntilAccepted proves the retry path keeps
// the first attempt's observed facts, assigns no terminal reason while the
// delivery is pending, and records a second accepted attempt only after the
// retry succeeds.
func TestRetryableAttemptStaysNonterminalUntilAccepted(t *testing.T) {
	limit := &telegram.APIError{HTTPStatus: 429, Code: 429, CodeFromAPI: true, RetryAfter: time.Second}
	f := newFixture(t, fixtureOptions{users: []identity.UserID{1}, behaviour: []func() (delivery.SendResult, error){
		func() (delivery.SendResult, error) {
			return delivery.SendResult{}, delivery.FromStatus(429, "", time.Second, limit)
		},
	}})
	f.enqueue(t, "retry-facts", 1, nil)
	if _, err := f.outbox.ProcessOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	var state string
	var reason sql.NullString
	var outcome, retry string
	if err := f.db.QueryRow(`
SELECT d.state, d.terminal_reason_code, a.outcome, a.retry_disposition
FROM intents i JOIN deliveries d ON d.intent_id=i.id JOIN delivery_attempts a ON a.delivery_id=d.id
WHERE i.dedup_key='retry-facts' AND a.attempt=1`).Scan(&state, &reason, &outcome, &retry); err != nil {
		t.Fatal(err)
	}
	if state != "pending" || reason.Valid || outcome != "undelivered" || retry != "retry_scheduled" {
		t.Fatalf("retry attempt = %q reason=%v outcome=%q retry=%q, want pending with no terminal reason", state, reason, outcome, retry)
	}

	f.clock.Advance(3 * time.Second)
	if _, err := f.outbox.ProcessOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	var secondRetry, secondOutcome string
	if err := f.db.QueryRow(`
SELECT a.outcome, a.retry_disposition FROM intents i JOIN deliveries d ON d.intent_id=i.id
JOIN delivery_attempts a ON a.delivery_id=d.id WHERE i.dedup_key='retry-facts' AND a.attempt=2`).
		Scan(&secondOutcome, &secondRetry); err != nil {
		t.Fatal(err)
	}
	if secondOutcome != "accepted" || secondRetry != "not_applicable" {
		t.Fatalf("accepted attempt = %q/%q", secondOutcome, secondRetry)
	}
	if f.sender.sentCount() != 2 {
		t.Fatalf("sender calls = %d, want the original and one retry", f.sender.sentCount())
	}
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

func deliveryIDForKey(t *testing.T, db *sql.DB, key string) string {
	t.Helper()
	var id string
	if err := db.QueryRow(`SELECT d.id FROM deliveries d JOIN intents i ON i.id=d.intent_id WHERE i.dedup_key=?`, key).
		Scan(&id); err != nil {
		t.Fatalf("read delivery id for %s: %v", key, err)
	}
	return id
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
	if logged := f.logs.String(); logged != "" {
		t.Fatalf("a successful send wrote a delivery record:\n%s", logged)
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
	if suppressions != 0 {
		t.Fatalf("recorded suppressions = %d, want 0", suppressions)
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
	var terminalReason sql.NullString
	if err := f.db.QueryRow(`SELECT d.terminal_reason_code FROM deliveries d JOIN intents i ON i.id=d.intent_id WHERE i.dedup_key='budget-spent'`).Scan(&terminalReason); err != nil {
		t.Fatal(err)
	}
	if !terminalReason.Valid || terminalReason.String != "retry_exhausted" {
		t.Fatalf("terminal reason = %v, want retry_exhausted", terminalReason)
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
		var reason sql.NullString
		if err := f.db.QueryRow(`SELECT d.terminal_reason_code FROM deliveries d JOIN intents i ON i.id=d.intent_id WHERE i.dedup_key=?`, key).Scan(&reason); err != nil {
			t.Fatal(err)
		}
		if !reason.Valid || reason.String != "recipient_blocked" {
			t.Fatalf("%s terminal reason = %v, want recipient_blocked", key, reason)
		}
	}
	if f.sender.sentCount() != 1 {
		t.Fatalf("sender calls = %d, want 1", f.sender.sentCount())
	}
	logged := captureLogs(f)
	if got := strings.Count(logged, "delivery terminal failure"); got != 2 {
		t.Fatalf("terminal entries = %d, want one per blocked delivery:\n%s", got, logged)
	}
	if got := strings.Count(logged, "cleanup failed"); got != 0 {
		t.Fatalf("cleanup entries = %d, want none after a successful cleanup:\n%s", got, logged)
	}
}

// TestBlockedRecipientCleanupFailureKeepsCommittedOutcome pins the independence
// of the committed blocked outcome from the recipient-store cleanup: the
// terminal blocked record is written from the committed transition even when
// MarkBlocked fails, and the cleanup failure gets its own record without
// changing the returned error.
func TestBlockedRecipientCleanupFailureKeepsCommittedOutcome(t *testing.T) {
	errMarkBlocked := errors.New("recipient store unavailable")
	f := newFixture(t, fixtureOptions{
		users: []identity.UserID{7},
		behaviour: []func() (delivery.SendResult, error){
			func() (delivery.SendResult, error) {
				return delivery.SendResult{}, delivery.FromStatus(403, "Forbidden: bot was blocked by the user", 0, errors.New("403"))
			},
		},
	})
	f.recipients.blockErr = errMarkBlocked
	f.enqueue(t, "blocked-cleanup", 7, nil)

	if _, err := f.outbox.ProcessOnce(context.Background()); !errors.Is(err, errMarkBlocked) {
		t.Fatalf("process error = %v, want the MarkBlocked failure", err)
	}
	if intent, delivery := deliveryState(t, f.db, "blocked-cleanup"); intent != "blocked" || delivery != "blocked" {
		t.Fatalf("states = %s/%s, want the committed blocked outcome", intent, delivery)
	}

	logged := captureLogs(f)
	if got := strings.Count(logged, "delivery terminal failure"); got != 1 {
		t.Fatalf("terminal entries = %d, want 1:\n%s", got, logged)
	}
	if got := strings.Count(logged, "cleanup failed"); got != 1 {
		t.Fatalf("cleanup entries = %d, want 1:\n%s", got, logged)
	}
	for _, required := range []string{"delivery_state=blocked", "reason=recipient_blocked"} {
		if !strings.Contains(logged, required) {
			t.Fatalf("terminal record missing %q:\n%s", required, logged)
		}
	}
	for _, required := range []string{"reason=cleanup_failed", "error_class=internal", "stage=persist"} {
		if !strings.Contains(logged, required) {
			t.Fatalf("cleanup record missing %q:\n%s", required, logged)
		}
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

type failingPacer struct{ err error }

func (p failingPacer) Wait(context.Context, identity.ChatID) error { return p.err }

func TestPacingFailurePreservesPrimaryAndCleanupError(t *testing.T) {
	primary := errors.New("pacing interrupted")
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}, pacer: failingPacer{err: primary}})
	f.enqueue(t, "pacing-failure", 7, nil)
	if _, err := f.db.Exec(`CREATE TRIGGER fail_release BEFORE UPDATE OF state ON deliveries WHEN NEW.state='cancelled' BEGIN SELECT RAISE(ABORT, 'cleanup injected'); END`); err != nil {
		t.Fatal(err)
	}
	_, err := f.outbox.ProcessOnce(context.Background())
	if !errors.Is(err, primary) || !strings.Contains(fmt.Sprint(err), "cleanup injected") {
		t.Fatalf("expected primary and cleanup errors, got %v", err)
	}
	if f.sender.sentCount() != 0 {
		t.Fatal("transport called after pacing failure")
	}
}

func TestSendStartAndSettlementStorageFailures(t *testing.T) {
	for _, tc := range []struct {
		name       string
		trigger    string
		wantSends  int
		settlement bool
		sendErr    error
	}{
		{"send_start", `CREATE TRIGGER inject_failure BEFORE UPDATE OF send_started_at ON intents WHEN NEW.send_started_at IS NOT NULL BEGIN SELECT RAISE(ABORT, 'injected'); END`, 0, false, nil},
		{"accepted_attempt", `CREATE TRIGGER inject_failure BEFORE UPDATE OF outcome ON delivery_attempts WHEN NEW.outcome='accepted' BEGIN SELECT RAISE(ABORT, 'injected'); END`, 1, true, nil},
		{"accepted_terminal", `CREATE TRIGGER inject_failure BEFORE UPDATE OF state ON intents WHEN NEW.state='sent' BEGIN SELECT RAISE(ABORT, 'injected'); END`, 1, true, nil},
		{"unknown_timeout", `CREATE TRIGGER inject_failure BEFORE UPDATE OF outcome ON delivery_attempts WHEN NEW.outcome='uncertain' BEGIN SELECT RAISE(ABORT, 'injected'); END`, 1, true, context.DeadlineExceeded},
		{"cancelled_transport", `CREATE TRIGGER inject_failure BEFORE UPDATE OF outcome ON delivery_attempts WHEN NEW.outcome='uncertain' BEGIN SELECT RAISE(ABORT, 'injected'); END`, 1, true, context.Canceled},
		{"rejected_response", `CREATE TRIGGER inject_failure BEFORE UPDATE OF outcome ON delivery_attempts WHEN NEW.outcome='rejected' BEGIN SELECT RAISE(ABORT, 'injected'); END`, 1, true, delivery.Permanent(errors.New("rejected"))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
			if tc.sendErr != nil {
				f.sender.behaviour = []func() (delivery.SendResult, error){func() (delivery.SendResult, error) { return delivery.SendResult{}, tc.sendErr }}
			}
			f.enqueue(t, "fault", 7, nil)
			if _, err := f.db.Exec(tc.trigger); err != nil {
				t.Fatal(err)
			}
			_, err := f.outbox.ProcessOnce(context.Background())
			if err == nil {
				t.Fatal("expected storage failure")
			}
			var storage interface{ DiagnosticStorageFailure() }
			var settlement interface{ SettlementFailure() }
			if tc.settlement {
				if !errors.As(err, &settlement) {
					t.Fatalf("expected typed settlement error, got %v", err)
				}
			} else if !errors.As(err, &storage) {
				t.Fatalf("expected typed storage error, got %v", err)
			}
			if got := f.sender.sentCount(); got != tc.wantSends {
				t.Fatalf("sends=%d, want %d", got, tc.wantSends)
			}
			if tc.settlement {
				if intent, state := deliveryState(t, f.db, "fault"); intent != "sending" || state != "in_flight" {
					t.Fatalf("states=%s/%s", intent, state)
				}
				if _, err := f.db.Exec(`DROP TRIGGER inject_failure`); err != nil {
					t.Fatal(err)
				}
				restarted := f.restart(t)
				if _, err := restarted.Recover(context.Background()); err != nil {
					t.Fatal(err)
				}
				mustProcess(t, restarted)
				if intent, state := deliveryState(t, f.db, "fault"); intent != "uncertain" || state != "uncertain" {
					t.Fatalf("recovered states=%s/%s", intent, state)
				}
				if got := f.sender.sentCount(); got != 1 {
					t.Fatalf("resent: %d sends", got)
				}
			}
		})
	}
}

type failingLogWriter struct{}

func (failingLogWriter) Write([]byte) (int, error) {
	return 0, errors.New("injected log failure")
}

func TestTerminalLogFailureDoesNotChangeOutcomeOrRepeatSend(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(failingLogWriter{}, nil))
	f := newFixture(t, fixtureOptions{
		users:  []identity.UserID{7},
		logger: logger,
		behaviour: []func() (delivery.SendResult, error){func() (delivery.SendResult, error) {
			return delivery.SendResult{}, delivery.Permanent(errors.New("rejected"))
		}},
	})
	f.enqueue(t, "log-failure", 7, nil)
	mustProcess(t, f.outbox)
	restarted := f.restart(t)
	if _, err := restarted.Recover(context.Background()); err != nil {
		t.Fatal(err)
	}
	mustProcess(t, restarted)
	if intent, state := deliveryState(t, f.db, "log-failure"); intent != "failed" || state != "failed" {
		t.Fatalf("states=%s/%s, want failed/failed", intent, state)
	}
	if got := f.sender.sentCount(); got != 1 {
		t.Fatalf("transport calls=%d, want 1", got)
	}
}

func TestCancellationDuringTransportDoesNotRepeatAfterShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
	f.sender.onSend = cancel
	f.sender.behaviour = []func() (delivery.SendResult, error){func() (delivery.SendResult, error) {
		return delivery.SendResult{}, context.Canceled
	}}
	f.enqueue(t, "cancel-during-send", 7, nil)
	_, err := f.outbox.ProcessOnce(ctx)
	var settlement *delivery.SettlementError
	if !errors.As(err, &settlement) {
		t.Fatalf("expected settlement failure on cancelled context, got %v", err)
	}
	if intent, state := deliveryState(t, f.db, "cancel-during-send"); intent != "sending" || state != "in_flight" {
		t.Fatalf("states=%s/%s, want sending/in_flight", intent, state)
	}
	restarted := f.restart(t)
	if _, err := restarted.Recover(context.Background()); err != nil {
		t.Fatal(err)
	}
	mustProcess(t, restarted)
	if intent, state := deliveryState(t, f.db, "cancel-during-send"); intent != "uncertain" || state != "uncertain" {
		t.Fatalf("states=%s/%s, want uncertain/uncertain", intent, state)
	}
	if got := f.sender.sentCount(); got != 1 {
		t.Fatalf("transport calls=%d, want 1", got)
	}
}

var errSafetyCommit = errors.New("injected applied commit failure")
var errSafetyRollback = errors.New("injected rollback failure")

type safetyConnector struct {
	base     driver.Connector
	match    string
	rollback bool
}

func (c safetyConnector) Driver() driver.Driver { return c.base.Driver() }
func (c safetyConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.base.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return &safetyConn{Conn: conn, match: c.match, rollback: c.rollback}, nil
}

type safetyConn struct {
	driver.Conn
	match    string
	rollback bool
	matched  bool
}

func (c *safetyConn) Prepare(query string) (driver.Stmt, error) {
	if strings.Contains(query, c.match) {
		c.matched = true
	}
	return c.Conn.Prepare(query)
}

func (c *safetyConn) Begin() (driver.Tx, error) {
	tx, err := c.Conn.Begin()
	if err != nil {
		return nil, err
	}
	c.matched = false
	return &safetyTx{Tx: tx, conn: c}, nil
}

type safetyTx struct {
	driver.Tx
	conn *safetyConn
}

func (t *safetyTx) Commit() error {
	if err := t.Tx.Commit(); err != nil {
		return err
	}
	if t.conn.matched && !t.conn.rollback {
		return errSafetyCommit
	}
	return nil
}

func (t *safetyTx) Rollback() error {
	err := t.Tx.Rollback()
	if t.conn.matched && t.conn.rollback {
		return errors.Join(err, errSafetyRollback)
	}
	return err
}

func safetyFaultOutbox(t *testing.T, f *fixture, match string, rollback bool) *delivery.Outbox {
	t.Helper()
	var path string
	if err := f.db.QueryRow(`SELECT file FROM pragma_database_list WHERE name='main'`).Scan(&path); err != nil {
		t.Fatal(err)
	}
	base, err := turso.NewConnector(path + "?_busy_timeout=5000")
	if err != nil {
		t.Fatal(err)
	}
	db := sql.OpenDB(safetyConnector{base: base, match: match, rollback: rollback})
	t.Cleanup(func() { _ = db.Close() })
	outbox, err := delivery.NewOutbox(db, delivery.Options{Clock: f.clock, Sender: f.sender, Recipients: f.recipients, Pacer: unlimitedPacer{}, Config: delivery.Config{Location: kyivLocation(t)}})
	if err != nil {
		t.Fatal(err)
	}
	return outbox
}

func TestSendStartAppliedCommitErrorNeverCallsTransport(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
	f.enqueue(t, "send-start-applied", 7, nil)
	outbox := safetyFaultOutbox(t, f, "UPDATE intents SET state='sending', send_started_at=", false)
	_, err := outbox.ProcessOnce(context.Background())
	var storage *delivery.DiagnosticStorageError
	if !errors.As(err, &storage) || !errors.Is(err, errSafetyCommit) {
		t.Fatalf("expected diagnostic commit error, got %v", err)
	}
	if f.sender.sentCount() != 0 {
		t.Fatal("transport called after indeterminate send-start commit")
	}
	restarted := f.restart(t)
	if _, err := restarted.Recover(context.Background()); err != nil {
		t.Fatal(err)
	}
	mustProcess(t, restarted)
	if f.sender.sentCount() != 0 {
		t.Fatal("transport called after recovery of indeterminate send-start")
	}
}

func TestAcceptedSettlementAppliedCommitErrorDoesNotRepeat(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
	f.enqueue(t, "accepted-applied", 7, nil)
	outbox := safetyFaultOutbox(t, f, "UPDATE deliveries SET state=?,diagnostic_version=1,terminal_at=?", false)
	_, err := outbox.ProcessOnce(context.Background())
	var settlement *delivery.SettlementError
	if !errors.As(err, &settlement) || !errors.Is(err, errSafetyCommit) {
		t.Fatalf("expected settlement commit error, got %v", err)
	}
	restarted := f.restart(t)
	if _, err := restarted.Recover(context.Background()); err != nil {
		t.Fatal(err)
	}
	mustProcess(t, restarted)
	if intent, state := deliveryState(t, f.db, "accepted-applied"); intent != "sent" || state != "sent" {
		t.Fatalf("states=%s/%s, want sent/sent", intent, state)
	}
	if got := f.sender.sentCount(); got != 1 {
		t.Fatalf("transport calls=%d, want 1", got)
	}
}

func TestSendStartWriteAndRollbackErrorsAreBothPreserved(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
	f.enqueue(t, "send-start-rollback", 7, nil)
	if _, err := f.db.Exec(`CREATE TRIGGER fail_start BEFORE UPDATE OF send_started_at ON intents WHEN NEW.send_started_at IS NOT NULL BEGIN SELECT RAISE(ABORT, 'primary start failure'); END`); err != nil {
		t.Fatal(err)
	}
	outbox := safetyFaultOutbox(t, f, "UPDATE intents SET state='sending', send_started_at=", true)
	_, err := outbox.ProcessOnce(context.Background())
	var storage *delivery.DiagnosticStorageError
	if !errors.As(err, &storage) || !errors.Is(err, errSafetyRollback) || !strings.Contains(fmt.Sprint(err), "primary start failure") {
		t.Fatalf("expected primary and rollback errors, got %v", err)
	}
	if f.sender.sentCount() != 0 {
		t.Fatal("transport called after failed send-start")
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

func TestPreflightBatchReasonMapping(t *testing.T) {
	for _, tc := range []struct{ input, want string }{
		{"missing_authoritative_snapshot", "missing_fetch"},
		{"stale_schedule", "stale_schedule"},
		{"unusable_schedule", "source_unusable"},
		{"urgent_only", "urgent_only"},
		{"emergency", "emergency_active"},
		{"digest_no_net_changes", "digest_no_net_changes"},
		{"batch_not_reserved", "batch_reserved"},
		{"settings_off", "batch_settings_off"},
		{"batch_closed", "batch_closed"},
		{"no_network", "batch_no_network"},
		{"noop", "digest_no_net_changes"},
		{"unknown_applicability", "applicability_unknown"},
		{"stale_fetch", "stale_schedule"},
		{"not_due", "boundary_timing_invalid"},
		{"cancelled", "shutdown"},
		{"scope_changed", "scope_changed"},
	} {
		t.Run(tc.input, func(t *testing.T) {
			f := newBatchFixture(t, &fakeBatchHook{prepared: delivery.BatchPrepare{Suppress: true, Reason: tc.input}})
			outbox := f.outbox(t)
			enqueueBatch(t, outbox)
			mustProcess(t, outbox)
			var reason, started sql.NullString
			if err := f.db.QueryRow(`SELECT d.terminal_reason_code,i.send_started_at FROM deliveries d JOIN intents i ON i.id=d.intent_id WHERE i.dedup_key='batch:1'`).Scan(&reason, &started); err != nil {
				t.Fatal(err)
			}
			if !reason.Valid || reason.String != tc.want || started.Valid || f.sender.sentCount() != 0 {
				t.Fatalf("reason=%v started=%v sends=%d, want %q without send-start or transport", reason, started, f.sender.sentCount(), tc.want)
			}
		})
	}
}

func TestMissingBatchHookHasTerminalReason(t *testing.T) {
	f := newBatchFixture(t, nil)
	outbox := f.outbox(t)
	enqueueBatch(t, outbox)
	mustProcess(t, outbox)
	var reason string
	var started sql.NullString
	if err := f.db.QueryRow(`SELECT d.terminal_reason_code,i.send_started_at FROM deliveries d JOIN intents i ON i.id=d.intent_id WHERE i.dedup_key='batch:1'`).Scan(&reason, &started); err != nil {
		t.Fatal(err)
	}
	if reason != "batch_hook_missing" || started.Valid || f.sender.sentCount() != 0 {
		t.Fatalf("reason=%q started=%v sends=%d, want batch_hook_missing and no send", reason, started, f.sender.sentCount())
	}
}

func TestSendStartRevalidatesRecipientAfterPacing(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
	f.enqueue(t, "send-start-recipient", 7, nil)
	reads := 0
	f.recipients.onRead = func() {
		reads++
		if reads == 2 {
			f.recipients.set(7, func(r *delivery.Recipient) { r.DeletionRequested = true })
		}
	}
	mustProcess(t, f.outbox)
	var reason string
	if err := f.db.QueryRow(`SELECT d.terminal_reason_code FROM deliveries d JOIN intents i ON i.id=d.intent_id WHERE i.dedup_key=?`, "send-start-recipient").Scan(&reason); err != nil {
		t.Fatal(err)
	}
	if reason != "deletion_requested" || f.sender.sentCount() != 0 {
		t.Fatalf("reason=%q sends=%d, want deletion_requested and no send", reason, f.sender.sentCount())
	}
}

func TestTransportObservesCommittedSendStart(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
	f.enqueue(t, "committed-send-start", 7, nil)
	f.sender.onSend = func() {
		var state string
		var started sql.NullString
		if err := f.db.QueryRow(`SELECT state, send_started_at FROM intents WHERE dedup_key=?`, "committed-send-start").Scan(&state, &started); err != nil {
			t.Errorf("read send-start from independent connection: %v", err)
			return
		}
		if state != "sending" || !started.Valid {
			t.Errorf("transport observed state=%q started=%v", state, started)
		}
	}
	mustProcess(t, f.outbox)
	if f.sender.sentCount() != 1 {
		t.Fatalf("sends=%d, want 1", f.sender.sentCount())
	}
}

func TestPreflightTerminalReasons(t *testing.T) {
	tests := []struct {
		name   string
		reason string
		setup  func(*testing.T, *fixture)
	}{
		{"blocked recipient", "recipient_blocked", func(_ *testing.T, f *fixture) {
			f.recipients.set(7, func(r *delivery.Recipient) { r.Blocked = true })
		}},
		{"disabled", "manual_pause", func(_ *testing.T, f *fixture) {
			f.recipients.set(7, func(r *delivery.Recipient) { r.NotificationsEnabled = false })
		}},
		{"deletion", "deletion_requested", func(_ *testing.T, f *fixture) {
			f.recipients.set(7, func(r *delivery.Recipient) { r.DeletionRequested = true })
		}},
		{"missing recipient", "recipient_missing", func(_ *testing.T, f *fixture) {
			f.recipients.set(7, func(r *delivery.Recipient) { r.Found = false })
		}},
		{"quiet hours", "quiet_hours", func(_ *testing.T, f *fixture) {
			f.recipients.set(7, func(r *delivery.Recipient) {
				r.QuietHours = &delivery.QuietWindow{StartMinute: 11 * 60, EndMinute: 13 * 60}
			})
		}},
		{"pause with defer", "manual_pause", func(t *testing.T, f *fixture) {
			f.recipients.set(7, func(r *delivery.Recipient) { r.NotificationsEnabled = false })
			if _, err := f.db.Exec(`UPDATE intents SET payload=json_set(payload,'$.quiet','defer') WHERE dedup_key='reason'`); err != nil {
				t.Fatal(err)
			}
		}},
		{"expiry before quiet end", "expired_before_window_end", func(t *testing.T, f *fixture) {
			f.recipients.set(7, func(r *delivery.Recipient) {
				r.QuietHours = &delivery.QuietWindow{StartMinute: 11 * 60, EndMinute: 17 * 60}
			})
			if _, err := f.db.Exec(`UPDATE intents SET payload=json_set(payload,'$.quiet','defer') WHERE dedup_key='reason'`); err != nil {
				t.Fatal(err)
			}
		}},
		{"expired", "expired", func(_ *testing.T, f *fixture) { f.clock.Advance(5 * time.Hour) }},
		{"stale schedule", "stale_schedule", func(t *testing.T, f *fixture) {
			if _, err := f.db.Exec(`UPDATE intents SET payload=json_set(payload,'$.requires_fresh_schedule',json('true')) WHERE dedup_key='reason'`); err != nil {
				t.Fatal(err)
			}
		}},
		{"malformed", "malformed_payload", func(t *testing.T, f *fixture) {
			if _, err := f.db.Exec(`UPDATE intents SET payload='{' WHERE dedup_key='reason'`); err != nil {
				t.Fatal(err)
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			opts := fixtureOptions{users: []identity.UserID{7}}
			if tt.name == "stale schedule" {
				opts.schedule = &fakeSchedule{usable: false}
			}
			f := newFixture(t, opts)
			f.enqueue(t, "reason", 7, nil)
			tt.setup(t, f)
			mustProcess(t, f.outbox)
			var reason sql.NullString
			var started sql.NullString
			if err := f.db.QueryRow(`SELECT d.terminal_reason_code,i.send_started_at FROM deliveries d JOIN intents i ON i.id=d.intent_id WHERE i.dedup_key='reason'`).Scan(&reason, &started); err != nil {
				t.Fatal(err)
			}
			if !reason.Valid || reason.String != tt.reason {
				t.Fatalf("reason = %v, want %s", reason, tt.reason)
			}
			if started.Valid || f.sender.sentCount() != 0 {
				t.Fatal("preflight failure reached send-start or transport")
			}
		})
	}
}

func TestStrictSchedulePreflightReasons(t *testing.T) {
	for _, tc := range []struct {
		name       string
		validation delivery.ScheduleValidation
		err        error
		want       string
	}{
		{"unusable", delivery.ScheduleValidation{}, nil, "source_unusable"},
		{"incompatible", delivery.ScheduleValidation{Reason: delivery.ScheduleFailureIncompatible}, nil, "incompatible_source"},
		{"applicability", delivery.ScheduleValidation{Reason: delivery.ScheduleFailureUnknownApplicability}, nil, "applicability_unknown"},
		{"scope", delivery.ScheduleValidation{Usable: true}, nil, "scope_mismatch"},
		{"missing fetch", delivery.ScheduleValidation{Usable: true, RegionID: "r", OperatorID: "o", QueueKey: "q"}, nil, "missing_fetch"},
		{"future fetch", delivery.ScheduleValidation{Usable: true, RegionID: "r", OperatorID: "o", QueueKey: "q", FetchedAt: time.Date(2099, 1, 1, 0, 0, 0, 0, time.UTC)}, nil, "future_fetch"},
		{"stale fetch", delivery.ScheduleValidation{Usable: true, RegionID: "r", OperatorID: "o", QueueKey: "q", FetchedAt: time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)}, nil, "stale_schedule"},
		{"validation error", delivery.ScheduleValidation{}, errors.New("validation failed"), "validation_error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
			outbox, err := delivery.NewOutbox(f.db, delivery.Options{
				Clock: f.clock, Sender: f.sender, Recipients: f.recipients,
				StrictSchedule: reasonSchedule{validation: tc.validation, err: tc.err},
				Config: delivery.Config{Location: kyivLocation(t)}, Pacer: unlimitedPacer{},
			})
			if err != nil {
				t.Fatal(err)
			}
			f.outbox = outbox
			f.enqueue(t, "strict-reason", 7, func(req *delivery.EnqueueRequest) { req.RequiresFreshSchedule = true })
			mustProcess(t, outbox)
			var reason string
			var started sql.NullString
			if err := f.db.QueryRow(`SELECT d.terminal_reason_code,i.send_started_at FROM deliveries d JOIN intents i ON i.id=d.intent_id WHERE i.dedup_key='strict-reason'`).Scan(&reason, &started); err != nil {
				t.Fatal(err)
			}
			if reason != tc.want || started.Valid || f.sender.sentCount() != 0 {
				t.Fatalf("reason=%q started=%v sends=%d, want %q without send-start", reason, started, f.sender.sentCount(), tc.want)
			}
		})
	}
}

func TestSendStartRevalidationReasons(t *testing.T) {
	for _, tc := range []struct {
		name, reason, update string
	}{
		{"scope changed", "scope_changed", `UPDATE intents SET kind='other' WHERE dedup_key='revalidate'`},
		{"not due", "boundary_timing_invalid", `UPDATE intents SET not_before='2099-01-01T00:00:00Z' WHERE dedup_key='revalidate'`},
		{"malformed live payload", "source_unusable", `UPDATE intents SET payload='{' WHERE dedup_key='revalidate'`},
		{"expired", "expired", `UPDATE intents SET expires_at='2000-01-01T00:00:00Z' WHERE dedup_key='revalidate'`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
			f.enqueue(t, "revalidate", 7, nil)
			reads := 0
			f.recipients.onRead = func() {
				reads++
				if reads == 2 {
					if _, err := f.db.Exec(tc.update); err != nil {
						t.Fatalf("change intent before send-start: %v", err)
					}
				}
			}
			mustProcess(t, f.outbox)
			var reason string
			var started sql.NullString
			if err := f.db.QueryRow(`SELECT d.terminal_reason_code,i.send_started_at FROM deliveries d JOIN intents i ON i.id=d.intent_id WHERE i.dedup_key='revalidate'`).Scan(&reason, &started); err != nil {
				t.Fatal(err)
			}
			if reason != tc.reason || started.Valid || f.sender.sentCount() != 0 {
				t.Fatalf("reason=%q started=%v sends=%d, want %q and no send-start or transport", reason, started, f.sender.sentCount(), tc.reason)
			}
		})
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
	for _, required := range []string{"delivery_id=", "attempt=1", "error_class=ambiguous", "delivery_state=uncertain"} {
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
	var version, descriptionVersion int
	var reason string
	if err := f.db.QueryRow(`SELECT d.diagnostic_version,d.terminal_reason_code,d.terminal_description_version
FROM deliveries d JOIN intents i ON i.id=d.intent_id WHERE i.dedup_key='cancel-1'`).Scan(&version, &reason, &descriptionVersion); err != nil {
		t.Fatalf("read cancellation facts: %v", err)
	}
	if version != 1 || reason != "cancelled_at_dispatch" || descriptionVersion != 1 {
		t.Fatalf("cancellation facts = %d/%s/%d", version, reason, descriptionVersion)
	}
}

func TestCancelPreservesPendingDeliveryWithSendStart(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
	f.enqueue(t, "cancel-started", 7, nil)
	if _, err := f.db.Exec(`UPDATE intents SET send_started_at=? WHERE dedup_key='cancel-started'`, time.Now().UTC().Format(time.RFC3339)); err != nil {
		t.Fatal(err)
	}
	cancelled, err := f.outbox.Cancel(context.Background(), "cancel-started")
	if err != nil || cancelled {
		t.Fatalf("cancel = %v, %v; want protected send-start", cancelled, err)
	}
	if intent, delivery := deliveryState(t, f.db, "cancel-started"); intent != "pending" || delivery != "pending" {
		t.Fatalf("states = %s/%s, want unchanged", intent, delivery)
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
