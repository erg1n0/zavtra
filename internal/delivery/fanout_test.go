package delivery_test

import (
	"context"
	"database/sql"
	"log/slog"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/delivery"
	"energy-mk/internal/identity"
)

func seedAnnouncement(t *testing.T, db *sql.DB, id string) {
	t.Helper()
	now := time.Now().UTC().Format(time.RFC3339)
	if _, err := db.Exec(`INSERT INTO admin_users(id,username,password_hash,totp_secret_encrypted,created_at,updated_at) VALUES ('admin-1','admin','hash',x'00',?,?)`, now, now); err != nil {
		t.Fatalf("seed admin: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO announcements(id,body,audience,created_by,created_at,updated_at) VALUES (?,?,'{"kind":"all"}','admin-1',?,?)`, id, "announcement body", now, now); err != nil {
		t.Fatalf("seed announcement: %v", err)
	}
}
func TestFanoutPersistsAnnouncementPlanWithoutScheduleScope(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{1}})
	seedAnnouncement(t, f.db, "ann-plan")
	fanout, err := delivery.NewFanout(f.db, delivery.FanoutOptions{Clock: f.clock, Recipients: f.recipients})
	if err != nil {
		t.Fatal(err)
	}
	_, err = fanout.Dispatch(context.Background(), delivery.FanoutRequest{
		AnnouncementID: "ann-plan", Recipients: []identity.UserID{1}, Kind: "announcement",
		Text: "notice", ExpiresAt: f.clock.Now().Add(time.Hour),
	})
	if err != nil {
		t.Fatal(err)
	}
	var version int
	var trigger, basis string
	var source, region, operator, queue, date sql.NullString
	err = f.db.QueryRow(`SELECT diagnostic_version,trigger_code,trigger_basis,schedule_source,schedule_region,schedule_operator,schedule_queue,schedule_date FROM intents WHERE kind='announcement'`).Scan(&version, &trigger, &basis, &source, &region, &operator, &queue, &date)
	if err != nil {
		t.Fatal(err)
	}
	if version != 1 || trigger != "announcement_dispatch" || basis != "dispatch_now" || source.Valid || region.Valid || operator.Valid || queue.Valid || date.Valid {
		t.Fatalf("unexpected announcement plan: version=%d trigger=%s basis=%s scope=%v %v %v %v %v", version, trigger, basis, source, region, operator, queue, date)
	}
}
func TestFanoutStorageFailureDoesNotReportRolledBackRecipients(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{1, 2}})
	seedAnnouncement(t, f.db, "ann-fail")
	_, err := f.db.Exec(`CREATE TRIGGER fail_second_plan BEFORE INSERT ON deliveries WHEN NEW.user_id=2 BEGIN SELECT RAISE(ABORT,'injected'); END`)
	if err != nil {
		t.Fatal(err)
	}
	fanout, err := delivery.NewFanout(f.db, delivery.FanoutOptions{Clock: f.clock, Recipients: f.recipients})
	if err != nil {
		t.Fatal(err)
	}
	report, err := fanout.Dispatch(context.Background(), delivery.FanoutRequest{AnnouncementID: "ann-fail", Recipients: []identity.UserID{1, 2}, Kind: "announcement", Text: "notice", ExpiresAt: f.clock.Now().Add(time.Hour)})
	if err == nil || report.Created != 0 {
		t.Fatalf("report=%+v err=%v", report, err)
	}
	var intents, ledgers int
	if err := f.db.QueryRow(`SELECT (SELECT count(*) FROM intents), (SELECT count(*) FROM announcement_recipients)`).Scan(&intents, &ledgers); err != nil {
		t.Fatal(err)
	}
	if intents != 0 || ledgers != 0 {
		t.Fatalf("rolled back intents=%d ledgers=%d", intents, ledgers)
	}
	mustProcess(t, f.outbox)
	if f.sender.sentCount() != 0 {
		t.Fatal("sent a rolled-back plan")
	}
}

func TestFanoutIsResumableAndIdempotent(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{1, 2, 3}})
	seedAnnouncement(t, f.db, "ann-1")
	fanout, err := delivery.NewFanout(f.db, delivery.FanoutOptions{Clock: f.clock, Recipients: f.recipients})
	if err != nil {
		t.Fatalf("new fanout: %v", err)
	}
	request := delivery.FanoutRequest{
		AnnouncementID: "ann-1",
		Recipients:     []identity.UserID{1, 2, 3},
		Kind:           "announcement",
		Text:           "planned maintenance notice",
		ExpiresAt:      f.clock.Now().Add(4 * time.Hour),
		ChunkSize:      2,
	}
	report, err := fanout.Dispatch(context.Background(), request)
	if err != nil {
		t.Fatalf("dispatch: %v", err)
	}
	if report.Created != 3 {
		t.Fatalf("created = %d, want 3", report.Created)
	}
	progress, err := fanout.Progress(context.Background(), "ann-1")
	if err != nil {
		t.Fatalf("progress: %v", err)
	}
	if progress.Total != 3 || progress.Pending != 3 {
		t.Fatalf("progress = %+v, want 3 pending", progress)
	}

	// A restart resumes the same dispatch without enqueueing anyone twice.
	again, err := fanout.Dispatch(context.Background(), request)
	if err != nil {
		t.Fatalf("resume dispatch: %v", err)
	}
	if again.Created != 0 || again.Existing != 3 {
		t.Fatalf("resume report = %+v, want 0 created and 3 existing", again)
	}
	var intents int
	if err := f.db.QueryRow(`SELECT COUNT(*) FROM intents`).Scan(&intents); err != nil {
		t.Fatalf("count intents: %v", err)
	}
	if intents != 3 {
		t.Fatalf("intents = %d, want 3", intents)
	}
}

func TestFanoutSkipsBlockedRecipientAndCancelsUnsent(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{1, 2, 3}})
	seedAnnouncement(t, f.db, "ann-2")
	f.recipients.set(2, func(recipient *delivery.Recipient) { recipient.Blocked = true })
	fanout, err := delivery.NewFanout(f.db, delivery.FanoutOptions{Clock: f.clock, Recipients: f.recipients})
	if err != nil {
		t.Fatalf("new fanout: %v", err)
	}
	request := delivery.FanoutRequest{
		AnnouncementID: "ann-2",
		Recipients:     []identity.UserID{1, 2, 3},
		Kind:           "announcement",
		Text:           "planned maintenance notice",
		ExpiresAt:      f.clock.Now().Add(4 * time.Hour),
	}
	report, err := fanout.Dispatch(context.Background(), request)
	if err != nil {
		t.Fatalf("dispatch: %v", err)
	}
	if report.Created != 2 || report.Skipped != 1 {
		t.Fatalf("report = %+v, want 2 created and 1 skipped", report)
	}
	cancelled, err := fanout.Cancel(context.Background(), "ann-2")
	if err != nil {
		t.Fatalf("cancel: %v", err)
	}
	if cancelled != 2 {
		t.Fatalf("cancelled = %d, want 2", cancelled)
	}
	progress, err := fanout.Progress(context.Background(), "ann-2")
	if err != nil {
		t.Fatalf("progress: %v", err)
	}
	if progress.Pending != 0 || progress.Cancelled != 2 || progress.Skipped != 1 {
		t.Fatalf("progress = %+v, want 2 cancelled and 1 skipped", progress)
	}
}

func TestFanoutCancelPersistsReasonAndLedgerAtomically(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{1, 2}})
	seedAnnouncement(t, f.db, "ann-reason")
	fanout, err := delivery.NewFanout(f.db, delivery.FanoutOptions{Clock: f.clock, Recipients: f.recipients, Logger: slog.New(slog.NewTextHandler(f.logs, nil))})
	if err != nil {
		t.Fatal(err)
	}
	_, err = fanout.Dispatch(context.Background(), delivery.FanoutRequest{AnnouncementID: "ann-reason", Recipients: []identity.UserID{1, 2}, Kind: "announcement", Text: "private announcement", ExpiresAt: f.clock.Now().Add(time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.db.Exec(`UPDATE intents SET send_started_at='2026-01-01T00:00:00Z' WHERE user_id=2`)
	if err != nil {
		t.Fatal(err)
	}
	n, err := fanout.Cancel(context.Background(), "ann-reason")
	if err != nil || n != 1 {
		t.Fatalf("cancelled=%d err=%v, want one changed delivery", n, err)
	}
	var reason, state, ledger string
	if err := f.db.QueryRow(`SELECT d.terminal_reason_code,d.state,a.state FROM deliveries d JOIN announcement_recipients a ON a.intent_id=d.intent_id WHERE d.user_id=1`).Scan(&reason, &state, &ledger); err != nil {
		t.Fatal(err)
	}
	if reason != "announcement_cancelled" || state != "cancelled" || ledger != "cancelled" {
		t.Fatalf("reason=%q state=%q ledger=%q", reason, state, ledger)
	}
	if err := f.db.QueryRow(`SELECT d.state,a.state FROM deliveries d JOIN announcement_recipients a ON a.intent_id=d.intent_id WHERE d.user_id=2`).Scan(&state, &ledger); err != nil {
		t.Fatal(err)
	}
	if state != "pending" || ledger != "pending" {
		t.Fatalf("send-start row changed: delivery=%q ledger=%q", state, ledger)
	}
	var suppressions int
	if err := f.db.QueryRow(`SELECT count(*) FROM notification_suppressions`).Scan(&suppressions); err != nil || suppressions != 0 {
		t.Fatalf("suppressions=%d err=%v", suppressions, err)
	}
	if n, err := fanout.Cancel(context.Background(), "ann-reason"); err != nil || n != 0 {
		t.Fatalf("repeat cancellation=%d err=%v", n, err)
	}
	var cancelledID, protectedID string
	if err := f.db.QueryRow(`SELECT id FROM deliveries WHERE user_id=1`).Scan(&cancelledID); err != nil {
		t.Fatal(err)
	}
	if err := f.db.QueryRow(`SELECT id FROM deliveries WHERE user_id=2`).Scan(&protectedID); err != nil {
		t.Fatal(err)
	}
	logged := f.logs.String()
	if strings.Count(logged, "delivery terminal cancellation") != 1 || !strings.Contains(logged, cancelledID) || strings.Contains(logged, protectedID) {
		t.Fatalf("cancellation records must name only the changed delivery: %s", logged)
	}
	if strings.Contains(f.logs.String(), "private announcement") {
		t.Fatal("announcement text leaked into diagnostics")
	}
}

func TestFanoutEligibilityPersistsRecipientReasons(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{1, 2, 3, 4}})
	seedAnnouncement(t, f.db, "ann-eligibility")
	f.recipients.set(1, func(r *delivery.Recipient) { r.Blocked = true })
	f.recipients.set(2, func(r *delivery.Recipient) { r.DeletionRequested = true })
	f.recipients.set(3, func(r *delivery.Recipient) { r.Found = false })
	f.recipients.set(4, func(r *delivery.Recipient) { r.ChatID = 0 })
	fanout, err := delivery.NewFanout(f.db, delivery.FanoutOptions{Clock: f.clock, Recipients: f.recipients})
	if err != nil {
		t.Fatal(err)
	}
	report, err := fanout.Dispatch(context.Background(), delivery.FanoutRequest{AnnouncementID: "ann-eligibility", Recipients: []identity.UserID{1, 2, 3, 4}, Kind: "announcement", Text: "private announcement", ExpiresAt: f.clock.Now().Add(time.Hour)})
	if err != nil || report.Skipped != 4 {
		t.Fatalf("report=%+v err=%v", report, err)
	}
	for user, want := range map[int]string{1: "recipient_blocked", 2: "deletion_requested", 3: "announcement_recipient_ineligible", 4: "announcement_recipient_ineligible"} {
		var reason, ledger string
		if err := f.db.QueryRow(`SELECT d.terminal_reason_code,a.state FROM deliveries d JOIN announcement_recipients a ON a.intent_id=d.intent_id WHERE d.user_id=?`, user).Scan(&reason, &ledger); err != nil {
			t.Fatalf("user %d: %v", user, err)
		}
		if reason != want || ledger != "skipped" {
			t.Errorf("user %d: reason=%q ledger=%q, want %q/skipped", user, reason, ledger, want)
		}
	}
	var suppressions int
	if err := f.db.QueryRow(`SELECT count(*) FROM notification_suppressions`).Scan(&suppressions); err != nil || suppressions != 0 {
		t.Fatalf("suppressions=%d err=%v", suppressions, err)
	}
}

func TestFanoutExpiredRecipientDecision(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{1}})
	seedAnnouncement(t, f.db, "ann-expired")
	fanout, err := delivery.NewFanout(f.db, delivery.FanoutOptions{Clock: f.clock, Recipients: f.recipients})
	if err != nil {
		t.Fatal(err)
	}
	report, err := fanout.Dispatch(context.Background(), delivery.FanoutRequest{AnnouncementID: "ann-expired", Recipients: []identity.UserID{1}, Kind: "announcement", Text: "private announcement", ExpiresAt: f.clock.Now()})
	if err != nil || report.Skipped != 1 {
		t.Fatalf("report=%+v err=%v", report, err)
	}
	var reason, state string
	if err := f.db.QueryRow(`SELECT d.terminal_reason_code,a.state FROM deliveries d JOIN announcement_recipients a ON a.intent_id=d.intent_id`).Scan(&reason, &state); err != nil {
		t.Fatal(err)
	}
	if reason != "expired" || state != "skipped" {
		t.Fatalf("reason=%q ledger=%q", reason, state)
	}
}

func TestFanoutCancelRollsBackLedgerFailure(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{1}})
	seedAnnouncement(t, f.db, "ann-rollback")
	fanout, err := delivery.NewFanout(f.db, delivery.FanoutOptions{Clock: f.clock, Recipients: f.recipients})
	if err != nil {
		t.Fatal(err)
	}
	_, err = fanout.Dispatch(context.Background(), delivery.FanoutRequest{AnnouncementID: "ann-rollback", Recipients: []identity.UserID{1}, Kind: "announcement", Text: "private announcement", ExpiresAt: f.clock.Now().Add(time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.Exec(`CREATE TRIGGER fail_cancel_ledger BEFORE UPDATE OF state ON announcement_recipients WHEN NEW.state='cancelled' BEGIN SELECT RAISE(ABORT,'injected'); END`); err != nil {
		t.Fatal(err)
	}
	if n, err := fanout.Cancel(context.Background(), "ann-rollback"); err == nil || n != 0 {
		t.Fatalf("cancelled=%d err=%v, want rollback", n, err)
	}
	var deliveryState, intentState, ledgerState string
	var reason sql.NullString
	if err := f.db.QueryRow(`SELECT d.state,i.state,a.state,d.terminal_reason_code FROM deliveries d JOIN intents i ON i.id=d.intent_id JOIN announcement_recipients a ON a.intent_id=i.id`).Scan(&deliveryState, &intentState, &ledgerState, &reason); err != nil {
		t.Fatal(err)
	}
	if deliveryState != "pending" || intentState != "pending" || ledgerState != "pending" || reason.Valid {
		t.Fatalf("delivery=%q intent=%q ledger=%q reason=%v", deliveryState, intentState, ledgerState, reason)
	}
}

func TestFanoutNoResendAfterUncertainOutcome(t *testing.T) {
	f := newFixture(t, fixtureOptions{
		users: []identity.UserID{1},
		behaviour: []func() (delivery.SendResult, error){
			func() (delivery.SendResult, error) { return delivery.SendResult{}, delivery.Ambiguous(nil) },
		},
	})
	seedAnnouncement(t, f.db, "ann-3")
	fanout, err := delivery.NewFanout(f.db, delivery.FanoutOptions{Clock: f.clock, Recipients: f.recipients})
	if err != nil {
		t.Fatalf("new fanout: %v", err)
	}
	request := delivery.FanoutRequest{
		AnnouncementID: "ann-3",
		Recipients:     []identity.UserID{1},
		Kind:           "announcement",
		Text:           "planned maintenance notice",
		ExpiresAt:      f.clock.Now().Add(4 * time.Hour),
	}
	if _, err := fanout.Dispatch(context.Background(), request); err != nil {
		t.Fatalf("dispatch: %v", err)
	}
	mustProcess(t, f.outbox)
	if _, err := fanout.Dispatch(context.Background(), request); err != nil {
		t.Fatalf("resume: %v", err)
	}
	mustProcess(t, f.outbox)
	if f.sender.sentCount() != 1 {
		t.Fatalf("sender calls = %d, want exactly 1", f.sender.sentCount())
	}
	progress, err := fanout.Progress(context.Background(), "ann-3")
	if err != nil {
		t.Fatalf("progress: %v", err)
	}
	if progress.Uncertain != 1 || progress.Pending != 0 {
		t.Fatalf("progress = %+v, want one uncertain and no pending", progress)
	}
}

var _ = clock.SystemClock{}
