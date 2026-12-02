package app

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"energy-mk/internal/delivery"
)

// blockedGateSender parks one transport call so a test can observe the exact
// window in which the durable send-start has committed but no outcome exists.
type blockedGateSender struct {
	entered chan struct{}
	release chan struct{}
	failure error
	calls   int
}

func (s *blockedGateSender) Send(context.Context, delivery.SendRequest) (delivery.SendResult, error) {
	s.calls++
	close(s.entered)
	<-s.release
	if s.failure != nil {
		return delivery.SendResult{}, s.failure
	}
	return delivery.SendResult{MessageID: 1}, nil
}

// TestConcurrentInsertWhileOldSendStartedUnresolved covers task 6.2's
// new-source insert against a started-unresolved previous-source send. The old
// intent holds a committed send-start while its transport call is still in
// flight. A miyinvertor candidate inserted in that window must persist held and
// non-dispatchable, and the transaction that records either accepted outcome
// (`sent`) or the crash-ambiguous outcome (`uncertain`) must settle it as
// skipped without a second send.
func TestConcurrentInsertWhileOldSendStartedUnresolved(t *testing.T) {
	for _, outcome := range []string{"sent", "uncertain"} {
		t.Run(outcome, func(t *testing.T) {
			f := newGateFixture(t)
			f.activate("ranok", 1)
			const subject = "start-1.1-2026-11-23T07:30"
			f.seedIntent("ranok-started", "ranok", subject, "pending", false, "")

			sender := &blockedGateSender{entered: make(chan struct{}), release: make(chan struct{})}
			if outcome == "uncertain" {
				sender.failure = delivery.Ambiguous(errors.New("connection reset"))
			}
			location, err := time.LoadLocation("Europe/Kyiv")
			if err != nil {
				t.Fatalf("load Kyiv: %v", err)
			}
			outbox, err := delivery.NewOutbox(f.db, delivery.Options{
				Clock:      f.now,
				Sender:     sender,
				Recipients: alwaysRecipient{},
				Logger:     slog.New(slog.DiscardHandler),
				Config:     delivery.Config{Location: location},
				Pacer:      immediatePacer{},
				Jitter:     func() float64 { return 0.5 },
			})
			if err != nil {
				t.Fatalf("new outbox: %v", err)
			}

			done := make(chan error, 1)
			go func() {
				_, err := outbox.ProcessOnce(context.Background())
				done <- err
			}()
			select {
			case <-sender.entered:
			case <-time.After(5 * time.Second):
				t.Fatal("old send never reached the transport call")
			}

			// The old send-start is durable and its outcome is unresolved.
			if state, _, _, started := f.intentState("ranok-started"); state != "sending" || !started {
				t.Fatalf("old intent = (%q, started=%t), want (sending, true)", state, started)
			}

			created, err := f.intents().Insert(context.Background(), gateCandidate("candidate", "miyinvertor", subject))
			if err != nil {
				t.Fatalf("insert candidate while the old send is unresolved: %v", err)
			}
			if !created {
				t.Fatal("candidate was suppressed, want held persistence")
			}
			state, _, blocking, _ := f.intentState("candidate")
			if state != string(intentStateHeld) || blocking != "ranok-started" {
				t.Fatalf("candidate = (%q, blocker=%q), want (%q, ranok-started)", state, blocking, intentStateHeld)
			}
			if got := f.count(`
SELECT COUNT(*) FROM deliveries d JOIN intents i ON i.id = d.intent_id
WHERE d.state = 'pending' AND i.state = 'pending'`); got != 0 {
				t.Fatalf("claimable deliveries while the old send is unresolved = %d, want 0", got)
			}

			close(sender.release)
			if err := <-done; err != nil {
				t.Fatalf("old dispatch: %v", err)
			}
			if oldState, _, _, _ := f.intentState("ranok-started"); oldState != outcome {
				t.Fatalf("old intent outcome = %q, want %q", oldState, outcome)
			}
			if state, _, _, _ := f.intentState("candidate"); state != "skipped" {
				t.Fatalf("candidate after a %s blocker = %q, want skipped", outcome, state)
			}
			if got := f.count(`SELECT COUNT(*) FROM deliveries WHERE intent_id = 'intent-candidate' AND state = 'skipped'`); got != 1 {
				t.Fatalf("candidate skipped deliveries = %d, want 1", got)
			}
			if sender.calls != 1 {
				t.Fatalf("transport calls = %d, want exactly the old send", sender.calls)
			}

			// A later dispatch pass must not resurrect or send the suppressed
			// duplicate.
			if _, err := outbox.ProcessOnce(context.Background()); err != nil {
				t.Fatalf("later dispatch pass: %v", err)
			}
			if sender.calls != 1 {
				t.Fatalf("transport calls after a later pass = %d, want 1", sender.calls)
			}
		})
	}
}
