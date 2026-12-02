package delivery_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/delivery"
	"energy-mk/internal/identity"
)

type fakeBatchHook struct {
	prepared     delivery.BatchPrepare
	prepareErr   error
	batchID      int64
	prepareCalls int
	onPrepare    func(call int, request delivery.BatchRequest) (delivery.BatchPrepare, error)
	terminals    []string
	terminalErr  error
}

func (f *fakeBatchHook) Prepare(_ context.Context, _ *sql.Tx, request delivery.BatchRequest) (delivery.BatchPrepare, error) {
	f.prepareCalls++
	f.batchID = request.BatchID
	if f.onPrepare != nil {
		return f.onPrepare(f.prepareCalls, request)
	}
	if f.prepareErr != nil {
		return delivery.BatchPrepare{}, f.prepareErr
	}
	return f.prepared, nil
}

func (f *fakeBatchHook) Terminal(_ context.Context, _ *sql.Tx, _ int64, outcome string) error {
	f.terminals = append(f.terminals, outcome)
	return f.terminalErr
}

type batchFixture struct {
	db         *sql.DB
	clock      *clock.FakeClock
	sender     *fakeSender
	recipients *fakeRecipients
	hook       delivery.BatchHook
	user       identity.UserID
}

func newBatchFixture(t *testing.T, hook delivery.BatchHook) *batchFixture {
	t.Helper()
	db := testDB(t)
	user := identity.UserID(81)
	seedUser(t, db, user)
	seedBatchProfile(t, db, user)
	return &batchFixture{
		db:         db,
		clock:      clock.NewFakeClock(kyivTime(t, "2026-11-17 12:00")),
		sender:     &fakeSender{active: map[int64]int{}, maxActive: map[int64]int{}},
		recipients: newFakeRecipients(user),
		hook:       hook,
		user:       user,
	}
}

func (f *batchFixture) outbox(t *testing.T) *delivery.Outbox {
	t.Helper()
	outbox, err := delivery.NewOutbox(f.db, delivery.Options{
		Clock:      f.clock,
		Sender:     f.sender,
		Recipients: f.recipients,
		Batch:      f.hook,
		Logger:     slog.New(slog.DiscardHandler),
		Config:     delivery.Config{Location: kyivTime(t, "2026-11-17 12:00").Location()},
		Pacer:      unlimitedPacer{},
	})
	if err != nil {
		t.Fatalf("new outbox: %v", err)
	}
	return outbox
}

func newBatchOutbox(t *testing.T, hook delivery.BatchHook) (*delivery.Outbox, *fakeSender) {
	t.Helper()
	fixture := newBatchFixture(t, hook)
	return fixture.outbox(t), fixture.sender
}

func seedBatchProfile(t *testing.T, db *sql.DB, user identity.UserID) {
	t.Helper()
	now := kyivTime(t, "2026-11-17 12:00").UTC().Format(time.RFC3339)
	statements := []struct {
		query string
		args  []any
	}{
		{`INSERT INTO regions(id,name) VALUES ('mk','Mykolaiv')`, nil},
		{`INSERT INTO operators(id,region_id,name) VALUES ('obl','mk','Operator')`, nil},
		{`INSERT INTO queues(region_id,operator_id,queue_key) VALUES ('mk','obl','1.1')`, nil},
		{`INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,created_at,updated_at) VALUES ('p',?,'mk','obl','1.1',?,?)`, []any{int64(user), now, now}},
	}
	for _, statement := range statements {
		if _, err := db.Exec(statement.query, statement.args...); err != nil {
			t.Fatalf("seed batch catalog: %v", err)
		}
	}
}

func enqueueBatch(t *testing.T, outbox *delivery.Outbox) {
	t.Helper()
	user := identity.UserID(81)
	now := kyivTime(t, "2026-11-17 12:00")
	result, err := outbox.Enqueue(context.Background(), delivery.EnqueueRequest{
		Key:       "batch:1",
		UserID:    user,
		ChatID:    identity.ChatID(user),
		ProfileID: "p",
		Kind:      "digest",
		Text:      "frozen at creation",
		NotBefore: now,
		ExpiresAt: now.Add(time.Hour),
	})
	if err != nil || result.Duplicate {
		t.Fatalf("enqueue: %+v err=%v", result, err)
	}
}

func TestBatchIntentSuppressesWithoutHook(t *testing.T) {
	outbox, sender := newBatchOutbox(t, nil)
	enqueueBatch(t, outbox)
	if _, err := outbox.ProcessOnce(context.Background()); err != nil {
		t.Fatalf("process: %v", err)
	}
	if sender.sentCount() != 0 {
		t.Fatal("digest must never send without the pre-send hook")
	}
}

func TestBatchIntentSendsFreshTextAndClosesGeneration(t *testing.T) {
	hook := &fakeBatchHook{prepared: delivery.BatchPrepare{Text: "fresh windows"}}
	outbox, sender := newBatchOutbox(t, hook)
	enqueueBatch(t, outbox)
	if _, err := outbox.ProcessOnce(context.Background()); err != nil {
		t.Fatalf("process: %v", err)
	}
	if sender.sentCount() != 1 {
		t.Fatalf("sent %d messages, want 1", sender.sentCount())
	}
	if sender.sent[0].Text != "fresh windows" {
		t.Fatalf("sent text = %q, want the freshly rendered text", sender.sent[0].Text)
	}
	if hook.batchID != 1 {
		t.Fatalf("prepare batch id = %d, want 1", hook.batchID)
	}
	if len(hook.terminals) != 1 || hook.terminals[0] != "sent" {
		t.Fatalf("terminal outcomes = %v, want [sent]", hook.terminals)
	}
}

func TestBatchPrepareSuppressionSkipsAndCloses(t *testing.T) {
	hook := &fakeBatchHook{prepared: delivery.BatchPrepare{Suppress: true, Reason: "unusable_schedule"}}
	outbox, sender := newBatchOutbox(t, hook)
	enqueueBatch(t, outbox)
	if _, err := outbox.ProcessOnce(context.Background()); err != nil {
		t.Fatalf("process: %v", err)
	}
	if sender.sentCount() != 0 {
		t.Fatal("suppressed digest must not send")
	}
	if len(hook.terminals) != 1 || hook.terminals[0] != "skipped" {
		t.Fatalf("terminal outcomes = %v, want [skipped]", hook.terminals)
	}
}

func TestBatchPrepareErrorLeavesAttemptForRetry(t *testing.T) {
	hook := &fakeBatchHook{prepareErr: errors.New("journal unavailable")}
	outbox, sender := newBatchOutbox(t, hook)
	enqueueBatch(t, outbox)
	if _, err := outbox.ProcessOnce(context.Background()); err == nil {
		t.Fatal("prepare failure must abort the attempt")
	}
	if sender.sentCount() != 0 {
		t.Fatal("failed prepare must not send")
	}
	if len(hook.terminals) != 0 {
		t.Fatal("failed prepare must not close the generation")
	}
}

func TestBatchSuppressionNeverSendsFallbackText(t *testing.T) {
	for _, reason := range []string{"unusable_schedule", "stale_schedule", "missing_authoritative_snapshot", "noop", "urgent_only"} {
		t.Run(reason, func(t *testing.T) {
			hook := &fakeBatchHook{prepared: delivery.BatchPrepare{Suppress: true, Reason: reason}}
			fixture := newBatchFixture(t, hook)
			outbox := fixture.outbox(t)
			enqueueBatch(t, outbox)
			if _, err := outbox.ProcessOnce(context.Background()); err != nil {
				t.Fatalf("process: %v", err)
			}
			if fixture.sender.sentCount() != 0 {
				t.Fatalf("suppressed digest sent %d fallback messages", fixture.sender.sentCount())
			}
			if intent, delivery := deliveryState(t, fixture.db, "batch:1"); intent != "skipped" || delivery != "skipped" {
				t.Fatalf("states = %s/%s, want skipped/skipped", intent, delivery)
			}
			if len(hook.terminals) != 1 || hook.terminals[0] != "skipped" {
				t.Fatalf("terminal outcomes = %v, want [skipped]", hook.terminals)
			}
		})
	}
}

func TestBatchRetryRendersFreshTextWithoutRewritingIntent(t *testing.T) {
	hook := &fakeBatchHook{onPrepare: func(call int, _ delivery.BatchRequest) (delivery.BatchPrepare, error) {
		return delivery.BatchPrepare{Text: fmt.Sprintf("fresh render %d", call)}, nil
	}}
	fixture := newBatchFixture(t, hook)
	fixture.sender.behaviour = []func() (delivery.SendResult, error){
		func() (delivery.SendResult, error) {
			return delivery.SendResult{}, delivery.RateLimited(2*time.Second, errors.New("429"))
		},
	}
	outbox := fixture.outbox(t)
	enqueueBatch(t, outbox)
	if batch := mustProcess(t, outbox); batch.Retried != 1 {
		t.Fatalf("first pass retried = %d, want 1", batch.Retried)
	}
	if fixture.sender.sentCount() != 1 || fixture.sender.sent[0].Text != "fresh render 1" {
		t.Fatalf("first attempt sent %+v, want freshly rendered text", fixture.sender.sent)
	}
	fixture.clock.Advance(3 * time.Second)
	if batch := mustProcess(t, outbox); batch.Sent != 1 {
		t.Fatalf("retry sent = %d, want 1", batch.Sent)
	}
	if fixture.sender.sentCount() != 2 || fixture.sender.sent[1].Text != "fresh render 2" {
		t.Fatalf("retry sent %+v, want a second fresh render", fixture.sender.sent)
	}
	for _, sent := range fixture.sender.sent {
		if strings.Contains(sent.Text, "frozen at creation") {
			t.Fatalf("digest sent frozen payload text %q", sent.Text)
		}
	}
	if hook.prepareCalls != 2 {
		t.Fatalf("prepare calls = %d, want one per attempt", hook.prepareCalls)
	}
	var raw string
	if err := fixture.db.QueryRow(`SELECT payload FROM intents WHERE dedup_key='batch:1'`).Scan(&raw); err != nil {
		t.Fatalf("read intent payload: %v", err)
	}
	if !strings.Contains(raw, "frozen at creation") || strings.Contains(raw, "fresh render") {
		t.Fatalf("intent payload was rewritten with rendered text: %s", raw)
	}
	if len(hook.terminals) != 1 || hook.terminals[0] != "sent" {
		t.Fatalf("terminal outcomes = %v, want only the final [sent]", hook.terminals)
	}
}

func TestBatchTerminalOutcomesCloseGeneration(t *testing.T) {
	cases := []struct {
		name         string
		prepare      delivery.BatchPrepare
		mutate       func(*testing.T, *batchFixture)
		behaviour    []func() (delivery.SendResult, error)
		wantTerminal string
		wantIntent   string
		wantDelivery string
		wantSent     int
	}{
		{name: "sent", prepare: delivery.BatchPrepare{Text: "fresh"}, wantTerminal: "sent", wantIntent: "sent", wantDelivery: "sent", wantSent: 1},
		{name: "failed", prepare: delivery.BatchPrepare{Text: "fresh"}, wantTerminal: "failed", wantIntent: "failed", wantDelivery: "failed", wantSent: 1,
			behaviour: []func() (delivery.SendResult, error){func() (delivery.SendResult, error) {
				return delivery.SendResult{}, delivery.Permanent(errors.New("400"))
			}}},
		{name: "uncertain", prepare: delivery.BatchPrepare{Text: "fresh"}, wantTerminal: "uncertain", wantIntent: "uncertain", wantDelivery: "uncertain", wantSent: 1,
			behaviour: []func() (delivery.SendResult, error){func() (delivery.SendResult, error) {
				return delivery.SendResult{}, delivery.FromStatus(500, "internal", 0, errors.New("500"))
			}}},
		{name: "blocked", prepare: delivery.BatchPrepare{Text: "fresh"}, wantTerminal: "blocked", wantIntent: "blocked", wantDelivery: "blocked", wantSent: 1,
			behaviour: []func() (delivery.SendResult, error){func() (delivery.SendResult, error) {
				return delivery.SendResult{}, delivery.FromStatus(403, "Forbidden: bot was blocked by the user", 0, errors.New("403"))
			}}},
		{name: "expired", prepare: delivery.BatchPrepare{Text: "fresh"}, wantTerminal: "expired", wantIntent: "expired", wantDelivery: "skipped", wantSent: 0,
			mutate: func(_ *testing.T, fixture *batchFixture) { fixture.clock.Advance(2 * time.Hour) }},
		{name: "cancelled", prepare: delivery.BatchPrepare{Text: "fresh"}, wantTerminal: "cancelled", wantIntent: "cancelled", wantDelivery: "cancelled", wantSent: 0,
			mutate: func(_ *testing.T, fixture *batchFixture) {
				fixture.recipients.set(fixture.user, func(recipient *delivery.Recipient) { recipient.DeletionRequested = true })
			}},
		{name: "suppressed", prepare: delivery.BatchPrepare{Suppress: true, Reason: "unusable_schedule"}, wantTerminal: "skipped", wantIntent: "skipped", wantDelivery: "skipped", wantSent: 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			hook := &fakeBatchHook{prepared: tc.prepare}
			fixture := newBatchFixture(t, hook)
			fixture.sender.behaviour = tc.behaviour
			outbox := fixture.outbox(t)
			enqueueBatch(t, outbox)
			if tc.mutate != nil {
				tc.mutate(t, fixture)
			}
			if _, err := outbox.ProcessOnce(context.Background()); err != nil {
				t.Fatalf("process: %v", err)
			}
			if fixture.sender.sentCount() != tc.wantSent {
				t.Fatalf("sends = %d, want %d", fixture.sender.sentCount(), tc.wantSent)
			}
			if intent, delivery := deliveryState(t, fixture.db, "batch:1"); intent != tc.wantIntent || delivery != tc.wantDelivery {
				t.Fatalf("states = %s/%s, want %s/%s", intent, delivery, tc.wantIntent, tc.wantDelivery)
			}
			if len(hook.terminals) != 1 || hook.terminals[0] != tc.wantTerminal {
				t.Fatalf("terminal outcomes = %v, want [%s]", hook.terminals, tc.wantTerminal)
			}
		})
	}
}

func TestBatchRecoveryClosesGenerationUncertainWithoutResend(t *testing.T) {
	hook := &fakeBatchHook{prepared: delivery.BatchPrepare{Text: "fresh"}}
	fixture := newBatchFixture(t, hook)
	outbox := fixture.outbox(t)
	enqueueBatch(t, outbox)
	now := kyivTime(t, "2026-11-17 12:00").UTC().Format(time.RFC3339)
	var deliveryID string
	if err := fixture.db.QueryRow(`SELECT id FROM deliveries`).Scan(&deliveryID); err != nil {
		t.Fatalf("read delivery: %v", err)
	}
	if _, err := fixture.db.Exec(`UPDATE deliveries SET state='in_flight', claimed_by='crashed', claimed_until=?`, now); err != nil {
		t.Fatalf("simulate post-checkpoint crash: %v", err)
	}
	if _, err := fixture.db.Exec(`UPDATE intents SET state='processing'`); err != nil {
		t.Fatalf("simulate intent crash: %v", err)
	}
	if _, err := fixture.db.Exec(`INSERT INTO delivery_attempts(id,delivery_id,attempt,started_at,outcome) VALUES ('attempt-1',?,1,?,'in_flight')`, deliveryID, now); err != nil {
		t.Fatalf("simulate attempt: %v", err)
	}
	restarted := fixture.outbox(t)
	if recovered, err := restarted.Recover(context.Background()); err != nil || recovered != 1 {
		t.Fatalf("recover = %d, err=%v, want 1", recovered, err)
	}
	if len(hook.terminals) != 1 || hook.terminals[0] != "uncertain" {
		t.Fatalf("terminal outcomes = %v, want [uncertain]", hook.terminals)
	}
	if intent, delivery := deliveryState(t, fixture.db, "batch:1"); intent != "uncertain" || delivery != "uncertain" {
		t.Fatalf("states = %s/%s, want uncertain/uncertain", intent, delivery)
	}
	mustProcess(t, restarted)
	if fixture.sender.sentCount() != 0 {
		t.Fatalf("recovered digest was resent: %d sends", fixture.sender.sentCount())
	}
}

func simulateCrash(t *testing.T, fixture *batchFixture, attemptID string) {
	t.Helper()
	now := kyivTime(t, "2026-11-17 12:00").UTC().Format(time.RFC3339)
	var deliveryID string
	if err := fixture.db.QueryRow(`SELECT id FROM deliveries`).Scan(&deliveryID); err != nil {
		t.Fatalf("read delivery: %v", err)
	}
	if _, err := fixture.db.Exec(`UPDATE deliveries SET state='in_flight', claimed_by='crashed', claimed_until=?`, now); err != nil {
		t.Fatalf("simulate post-checkpoint crash: %v", err)
	}
	if _, err := fixture.db.Exec(`UPDATE intents SET state='processing'`); err != nil {
		t.Fatalf("simulate intent crash: %v", err)
	}
	if _, err := fixture.db.Exec(`INSERT INTO delivery_attempts(id,delivery_id,attempt,started_at,outcome) VALUES (?,?,1,?,'in_flight')`, attemptID, deliveryID, now); err != nil {
		t.Fatalf("simulate attempt: %v", err)
	}
}

func TestBatchRecoveryCloseFailureLeavesAttemptInterrupted(t *testing.T) {
	hook := &fakeBatchHook{
		prepared:    delivery.BatchPrepare{Text: "fresh"},
		terminalErr: errors.New("journal unavailable"),
	}
	fixture := newBatchFixture(t, hook)
	outbox := fixture.outbox(t)
	enqueueBatch(t, outbox)
	simulateCrash(t, fixture, "attempt-1")

	restarted := fixture.outbox(t)
	if _, err := restarted.Recover(context.Background()); err == nil {
		t.Fatal("recovery must surface the generation close failure")
	}
	if intent, delivery := deliveryState(t, fixture.db, "batch:1"); intent != "processing" || delivery != "in_flight" {
		t.Fatalf("states after aborted recovery = %s/%s, want the interrupted claim preserved", intent, delivery)
	}
	var outcome string
	var finished sql.NullString
	if err := fixture.db.QueryRow(`SELECT outcome, finished_at FROM delivery_attempts WHERE id='attempt-1'`).Scan(&outcome, &finished); err != nil {
		t.Fatalf("read attempt: %v", err)
	}
	if outcome != "in_flight" || finished.Valid {
		t.Fatalf("attempt after aborted recovery = %q/%v, want the open in-flight attempt", outcome, finished)
	}

	hook.terminalErr = nil
	if recovered, err := restarted.Recover(context.Background()); err != nil || recovered != 1 {
		t.Fatalf("retried recover = %d, err=%v, want 1", recovered, err)
	}
	if intent, delivery := deliveryState(t, fixture.db, "batch:1"); intent != "uncertain" || delivery != "uncertain" {
		t.Fatalf("states after retried recovery = %s/%s, want uncertain/uncertain", intent, delivery)
	}
	if len(hook.terminals) != 2 || hook.terminals[0] != "uncertain" || hook.terminals[1] != "uncertain" {
		t.Fatalf("terminal outcomes = %v, want [uncertain uncertain]", hook.terminals)
	}
	mustProcess(t, restarted)
	if fixture.sender.sentCount() != 0 {
		t.Fatalf("recovered digest was resent: %d sends", fixture.sender.sentCount())
	}
}

func TestBatchCancelCloseFailureRollsBackCancellation(t *testing.T) {
	hook := &fakeBatchHook{terminalErr: errors.New("journal unavailable")}
	fixture := newBatchFixture(t, hook)
	outbox := fixture.outbox(t)
	enqueueBatch(t, outbox)

	cancelled, err := outbox.Cancel(context.Background(), "batch:1")
	if err == nil {
		t.Fatal("cancel must surface the generation close failure")
	}
	if cancelled {
		t.Fatal("cancellation was reported before the generation close committed")
	}
	if intent, delivery := deliveryState(t, fixture.db, "batch:1"); intent != "pending" || delivery != "pending" {
		t.Fatalf("states after aborted cancel = %s/%s, want pending/pending", intent, delivery)
	}

	hook.terminalErr = nil
	cancelled, err = outbox.Cancel(context.Background(), "batch:1")
	if err != nil || !cancelled {
		t.Fatalf("retried cancel = %v, err=%v, want cancelled", cancelled, err)
	}
	if intent, delivery := deliveryState(t, fixture.db, "batch:1"); intent != "cancelled" || delivery != "cancelled" {
		t.Fatalf("states after retried cancel = %s/%s, want cancelled/cancelled", intent, delivery)
	}
	if len(hook.terminals) != 2 || hook.terminals[1] != "cancelled" {
		t.Fatalf("terminal outcomes = %v, want the close attempt then a committed [cancelled]", hook.terminals)
	}
}

func TestBatchCancelLeavesClaimedGenerationOpen(t *testing.T) {
	hook := &fakeBatchHook{prepared: delivery.BatchPrepare{Text: "fresh"}}
	fixture := newBatchFixture(t, hook)
	outbox := fixture.outbox(t)
	enqueueBatch(t, outbox)

	// A concurrent claim can commit between this cancellation reading its
	// candidates and the guarded transition that would cancel them. This trigger
	// reproduces that interleaving deterministically: the claim wins and the
	// cancellation's UPDATE OF state matches no row.
	if _, err := fixture.db.Exec(`CREATE TRIGGER claim_wins_cancel BEFORE UPDATE OF state ON intents
WHEN OLD.state='pending' AND NEW.state='cancelled'
BEGIN
  UPDATE intents SET state='processing' WHERE id=OLD.id;
  UPDATE deliveries SET state='in_flight', claimed_by='racer', claimed_until=NULL WHERE intent_id=OLD.id AND state='pending';
  SELECT RAISE(IGNORE);
END`); err != nil {
		t.Fatalf("install claim trigger: %v", err)
	}

	cancelled, err := outbox.Cancel(context.Background(), "batch:1")
	if err != nil {
		t.Fatalf("cancel: %v", err)
	}
	if cancelled {
		t.Fatal("cancellation reported although the claim won the transition")
	}
	if len(hook.terminals) != 0 {
		t.Fatalf("generation closed for an in-flight claim: %v", hook.terminals)
	}
	if intent, delivery := deliveryState(t, fixture.db, "batch:1"); intent != "processing" || delivery != "in_flight" {
		t.Fatalf("states = %s/%s, want the winning claim preserved", intent, delivery)
	}
}
