package app

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"energy-mk/internal/store"
)

func TestValidateScheduleReadsCallerTransaction(t *testing.T) {
	f := newPipelineFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := f.pipe.PollRound(ctx); err != nil {
		t.Fatalf("poll round: %v", err)
	}
	// Current-status circles and dispatch usability require trustworthy
	// previous-day coverage, so give the baseline a published clear day.
	seedDayBoundarySnapshot(t, f.db, "contract-prev-day", "2026-11-22", "no_scheduled_outages", f.now.Now(), nil)
	validity := &scheduleValidity{pipeline: f.pipe}
	fresh, err := validity.ValidateSchedule(ctx, nil, "profile-4242", "miyinvertor", f.now.Now())
	if err != nil {
		t.Fatalf("fresh validation: %v", err)
	}
	if !fresh.Usable || fresh.StatusIcon == "" {
		t.Fatalf("fresh validation = %+v", fresh)
	}

	tx, err := f.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin transaction: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE snapshots SET unavailable_reason = 'schedule_may_not_apply' WHERE region_id = 'mykolaiv'`); err != nil {
		tx.Rollback()
		t.Fatalf("mark unknown applicability: %v", err)
	}
	inside, err := validity.ValidateSchedule(ctx, tx, "profile-4242", "miyinvertor", f.now.Now())
	if err != nil {
		tx.Rollback()
		t.Fatalf("transaction validation: %v", err)
	}
	if inside.Usable || inside.Reason != "unknown_applicability" {
		tx.Rollback()
		t.Fatalf("uncommitted applicability validation = %+v", inside)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("rollback: %v", err)
	}
	after, err := validity.ValidateSchedule(ctx, nil, "profile-4242", "miyinvertor", f.now.Now())
	if err != nil || !after.Usable {
		t.Fatalf("post-rollback validation = %+v err=%v", after, err)
	}
}

func TestRecipientTxReadsCallerTransaction(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "recipient-tx.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `INSERT INTO users(id,chat_id,blocked,created_at,updated_at) VALUES (9,99,0,'now','now')`); err != nil {
		t.Fatal(err)
	}
	got, err := (&deliveryRecipients{db: db}).RecipientTx(ctx, tx, 9, "")
	if err != nil || !got.Found || got.ChatID != 99 {
		t.Fatalf("transactional recipient = %+v err=%v", got, err)
	}
}
