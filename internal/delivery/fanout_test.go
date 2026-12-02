package delivery_test

import (
	"context"
	"database/sql"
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
