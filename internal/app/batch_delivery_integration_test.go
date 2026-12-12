package app

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/clock"
	"energy-mk/internal/delivery"
	"energy-mk/internal/identity"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/schedule/status"
)

// TestBatchOutboxRetryRendersFromEachAttemptSnapshot covers change tasks 4.3
// and 4.4 end to end on the real delivery outbox with the real application
// hook: a retryable send failure leaves the generation open, and the retry
// re-runs Prepare and renders the windows and footer of its own pre-send
// snapshot rather than resending the first attempt's rendered string. The
// derived digest text is never written back onto the intent.
func TestBatchOutboxRetryRendersFromEachAttemptSnapshot(t *testing.T) {
	location, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		t.Fatalf("load Kyiv: %v", err)
	}
	now := time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)
	first := prepareInterval("iv-1", now.Add(4*time.Hour), now.Add(5*time.Hour)) // 18:00–19:00 Kyiv
	db := seedBatchPrepareFixture(t, now, nil, []model.Interval{first}, status.ChangeAdded, 1, 1)
	// The fixture's reserved generation is already bound to a digest intent and
	// its delivery; make that pair claimable instead of pre-claimed.
	at := now.Format(time.RFC3339)
	execBatchSQL(t, db, `UPDATE intents SET state='pending', not_before=?, expires_at=? WHERE id='intent-1'`,
		at, now.Add(2*time.Hour).Format(time.RFC3339))
	execBatchSQL(t, db, `UPDATE deliveries SET state='pending' WHERE id='delivery-1'`)
	insertPrepareSnapshot(t, db, prepareSnapshot{
		id: "snap-old", fetchedAt: now.Add(-2 * time.Hour), windows: []model.Interval{first},
	})
	execBatchSQL(t, db, `UPDATE snapshots SET published_at=?, has_published_at=1 WHERE id='snap-old'`,
		time.Date(2026, 11, 23, 9, 0, 0, 0, time.UTC).Format(time.RFC3339))

	sender := &retryingBatchSender{}
	fake := clock.NewFakeClock(now)
	outbox, err := delivery.NewOutbox(db, delivery.Options{
		Clock:      fake,
		Sender:     sender,
		Recipients: alwaysRecipient{},
		Batch:      &batchHook{db: db, clock: fake, config: alert.Config{}},
		Logger:     slog.New(slog.DiscardHandler),
		Config:     delivery.Config{Location: location},
		Pacer:      immediatePacer{},
		Jitter:     func() float64 { return 0 },
	})
	if err != nil {
		t.Fatalf("new outbox: %v", err)
	}

	firstPass, err := outbox.ProcessOnce(context.Background())
	if err != nil {
		t.Fatalf("first dispatch pass: %v", err)
	}
	if firstPass.Retried != 1 {
		t.Fatalf("first pass retried = %d, want 1", firstPass.Retried)
	}
	firstText := sender.text(0)
	if !strings.Contains(firstText, "18:00–19:00") {
		t.Fatalf("first attempt did not render the old snapshot windows: %q", firstText)
	}
	if !strings.HasSuffix(firstText, "\n\nОновлено: 11:00") {
		t.Fatalf("first attempt did not render the old publication footer: %q", firstText)
	}

	// A newer usable snapshot with a different publication time arrives before
	// the retry, and the retry must render that attempt's snapshot instead of
	// replaying the previous attempt's text.
	second := prepareInterval("iv-1", now.Add(8*time.Hour), now.Add(9*time.Hour)) // 22:00–23:00 Kyiv
	insertPrepareSnapshot(t, db, prepareSnapshot{
		id: "snap-new", fetchedAt: now.Add(-time.Minute), windows: []model.Interval{second},
	})
	execBatchSQL(t, db, `UPDATE snapshots SET published_at=?, has_published_at=1 WHERE id='snap-new'`,
		time.Date(2026, 11, 23, 11, 30, 0, 0, time.UTC).Format(time.RFC3339))

	fake.Advance(5 * time.Second)
	retryPass, err := outbox.ProcessOnce(context.Background())
	if err != nil {
		t.Fatalf("retry dispatch pass: %v", err)
	}
	if retryPass.Sent != 1 {
		t.Fatalf("retry sent = %d, want 1", retryPass.Sent)
	}
	secondText := sender.text(1)
	if secondText == firstText || !strings.Contains(secondText, "22:00–23:00") {
		t.Fatalf("retry reused the first attempt's rendered text: %q", secondText)
	}
	if strings.Contains(secondText, "18:00–19:00") {
		t.Fatalf("retry mixed in the previous snapshot's windows: %q", secondText)
	}
	if !strings.HasSuffix(secondText, "\n\nОновлено: 13:30") {
		t.Fatalf("retry did not render its own publication footer: %q", secondText)
	}
	if sender.count() != 2 {
		t.Fatalf("send attempts = %d, want one per dispatch attempt", sender.count())
	}

	var raw string
	if err := db.QueryRow(`SELECT payload FROM intents WHERE id='intent-1'`).Scan(&raw); err != nil {
		t.Fatalf("read intent payload: %v", err)
	}
	if raw != "{}" {
		t.Fatalf("intent payload was rewritten with rendered digest text: %s", raw)
	}
	if got := countRows(t, db, `SELECT COUNT(*) FROM change_batches WHERE id=1 AND state='closed'`); got != 1 {
		t.Fatalf("generation was not closed after the successful retry")
	}
}

func TestBatchOutboxNoNetChangesSkipsWithExactReason(t *testing.T) {
	now := time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)
	window := prepareInterval("iv-1", now.Add(4*time.Hour), now.Add(5*time.Hour))
	db := seedBatchPrepareFixture(t, now, []model.Interval{window}, []model.Interval{window}, status.ChangeAdded, 1, 1)
	execBatchSQL(t, db, `UPDATE intents SET state='pending',not_before=?,expires_at=? WHERE id='intent-1'`,
		now.Format(time.RFC3339), now.Add(2*time.Hour).Format(time.RFC3339))
	execBatchSQL(t, db, `UPDATE deliveries SET state='pending' WHERE id='delivery-1'`)
	insertPrepareSnapshot(t, db, prepareSnapshot{
		id: "snap", fetchedAt: now.Add(-time.Hour), windows: []model.Interval{window},
	})
	sender := &retryingBatchSender{}
	fake := clock.NewFakeClock(now)
	outbox, err := delivery.NewOutbox(db, delivery.Options{
		Clock: fake, Sender: sender, Recipients: alwaysRecipient{},
		Batch:  &batchHook{db: db, clock: fake, config: alert.Config{}},
		Logger: slog.New(slog.DiscardHandler), Config: delivery.Config{Location: time.UTC},
		Pacer: immediatePacer{}, Jitter: func() float64 { return 0 },
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := outbox.ProcessOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if sender.count() != 0 {
		t.Fatal("netted-out digest reached transport")
	}
	var state, reason string
	if err := db.QueryRow(`SELECT state,terminal_reason_code FROM deliveries WHERE id='delivery-1'`).Scan(&state, &reason); err != nil {
		t.Fatal(err)
	}
	if state != "skipped" || reason != "digest_no_net_changes" {
		t.Fatalf("terminal = %q/%q, want skipped/digest_no_net_changes", state, reason)
	}
	if got := countRows(t, db, `SELECT COUNT(*) FROM change_batches WHERE id=1 AND state='closed'`); got != 1 {
		t.Fatal("skipped digest did not close its generation")
	}
}

// TestBatchPrepareSuppressionDecisionsStayErrorFree covers the eligibility
// suppressions that are skip decisions rather than render errors: an
// unreserved generation, a fully netted-out edit set (CloseNoop), and an edit
// set whose every window is already urgent (CloseUrgentOnly). Each returns a
// suppression with no error and no text, so the outbox records a skip instead
// of treating the render as failed.
func TestBatchPrepareSuppressionDecisionsStayErrorFree(t *testing.T) {
	now := time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)
	window := prepareInterval("iv-1", now.Add(4*time.Hour), now.Add(5*time.Hour))
	urgent := prepareInterval("iv-urgent", now.Add(10*time.Minute), now.Add(70*time.Minute))

	cases := []struct {
		name   string
		seed   func(t *testing.T) *sql.DB
		reason string
	}{
		{
			name: "batch not reserved",
			seed: func(t *testing.T) *sql.DB {
				db := seedBatchPrepareFixture(t, now, nil, []model.Interval{window}, status.ChangeAdded, 1, 1)
				execBatchSQL(t, db, `UPDATE change_batches SET state='closed' WHERE id=1`)
				return db
			},
			reason: "batch_not_reserved",
		},
		{
			name: "noop",
			seed: func(t *testing.T) *sql.DB {
				db := seedBatchPrepareFixture(t, now,
					[]model.Interval{window}, []model.Interval{window}, status.ChangeAdded, 1, 1)
				insertPrepareSnapshot(t, db, prepareSnapshot{
					id: "snap", fetchedAt: now.Add(-time.Hour), windows: []model.Interval{window},
				})
				return db
			},
			reason: "digest_no_net_changes",
		},
		{
			name: "urgent only",
			seed: func(t *testing.T) *sql.DB {
				db := seedBatchPrepareFixture(t, now, nil, []model.Interval{urgent}, status.ChangeAdded, 1, 1)
				insertPrepareSnapshot(t, db, prepareSnapshot{
					id: "snap", fetchedAt: now.Add(-time.Hour), windows: []model.Interval{urgent},
				})
				return db
			},
			reason: "urgent_only",
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			db := testCase.seed(t)
			got := runBatchPrepare(t, db, now)
			if !got.Suppress {
				t.Fatalf("prepare did not suppress: %+v", got)
			}
			if got.Reason != testCase.reason {
				t.Fatalf("suppression reason = %q, want %q", got.Reason, testCase.reason)
			}
			if got.Text != "" {
				t.Fatalf("suppression produced fallback text: %q", got.Text)
			}
		})
	}
}

type retryingBatchSender struct {
	mu   sync.Mutex
	sent []string
}

func (s *retryingBatchSender) Send(_ context.Context, req delivery.SendRequest) (delivery.SendResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sent = append(s.sent, req.Text)
	if len(s.sent) == 1 {
		return delivery.SendResult{}, delivery.RateLimited(2*time.Second, errors.New("429"))
	}
	return delivery.SendResult{MessageID: int64(len(s.sent))}, nil
}

func (s *retryingBatchSender) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.sent)
}

func (s *retryingBatchSender) text(index int) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if index >= len(s.sent) {
		return ""
	}
	return s.sent[index]
}

type immediatePacer struct{}

func (immediatePacer) Wait(context.Context, identity.ChatID) error { return nil }
