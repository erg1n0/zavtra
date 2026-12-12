package delivery_test

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"energy-mk/internal/delivery"
	"energy-mk/internal/identity"
	"energy-mk/internal/store"
)

func TestFinalTransactionalFailureCategories(t *testing.T) {
	for _, tc := range []struct {
		name         string
		validation   func(time.Time) delivery.ScheduleValidation
		want         string
		storageError bool
	}{
		{"unusable", func(time.Time) delivery.ScheduleValidation { return delivery.ScheduleValidation{} }, "source_unusable", false},
		{"incompatible", func(time.Time) delivery.ScheduleValidation {
			return delivery.ScheduleValidation{Reason: delivery.ScheduleFailureIncompatible}
		}, "incompatible_source", false},
		{"unknown applicability", func(time.Time) delivery.ScheduleValidation {
			return delivery.ScheduleValidation{Reason: delivery.ScheduleFailureUnknownApplicability}
		}, "applicability_unknown", false},
		{"scope mismatch", func(now time.Time) delivery.ScheduleValidation {
			return delivery.ScheduleValidation{ProfileID: "other", RegionID: "r", OperatorID: "o", QueueKey: "q", FetchedAt: now, Usable: true}
		}, "scope_mismatch", false},
		{"missing fetch", func(time.Time) delivery.ScheduleValidation {
			return delivery.ScheduleValidation{RegionID: "r", OperatorID: "o", QueueKey: "q", Usable: true}
		}, "missing_fetch", false},
		{"future fetch", func(now time.Time) delivery.ScheduleValidation {
			return delivery.ScheduleValidation{RegionID: "r", OperatorID: "o", QueueKey: "q", FetchedAt: now.Add(time.Second), Usable: true}
		}, "future_fetch", false},
		{"stale fetch", func(now time.Time) delivery.ScheduleValidation {
			return delivery.ScheduleValidation{RegionID: "r", OperatorID: "o", QueueKey: "q", FetchedAt: now.Add(-5 * time.Minute), Usable: true}
		}, "stale_schedule", false},
		{"source epoch changed", func(time.Time) delivery.ScheduleValidation {
			return delivery.ScheduleValidation{Reason: delivery.ScheduleFailureSourceEpochChanged}
		}, "source_epoch_changed", false},
		{"validation error category", func(time.Time) delivery.ScheduleValidation {
			return delivery.ScheduleValidation{Reason: delivery.ScheduleFailureValidationError}
		}, "validation_error", false},
		{"refresh unavailable", func(time.Time) delivery.ScheduleValidation {
			return delivery.ScheduleValidation{Reason: delivery.ScheduleFailureRefreshUnavailable}
		}, "refresh_unavailable", false},
		{"refresh conflict", func(time.Time) delivery.ScheduleValidation {
			return delivery.ScheduleValidation{Reason: delivery.ScheduleFailureRefreshConflict}
		}, "refresh_conflict", false},
		{"lease lost", func(time.Time) delivery.ScheduleValidation {
			return delivery.ScheduleValidation{Reason: delivery.ScheduleFailureLeaseLost}
		}, "refresh_lease_lost", false},
		{"cancelled", func(time.Time) delivery.ScheduleValidation {
			return delivery.ScheduleValidation{Reason: delivery.ScheduleFailureCancelled}
		}, "shutdown", false},
		{"unknown category", func(time.Time) delivery.ScheduleValidation {
			return delivery.ScheduleValidation{Reason: "not_in_catalogue"}
		}, "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
			s := &stagedMatrixSchedule{final: tc.validation(f.clock.Now())}
			outbox, err := delivery.NewOutbox(f.db, delivery.Options{Clock: f.clock, Sender: f.sender, Recipients: f.recipients, StrictSchedule: s, Config: delivery.Config{Location: kyivLocation(t)}, Pacer: unlimitedPacer{}})
			if err != nil {
				t.Fatal(err)
			}
			f.enqueue(t, "failure-boundary", 7, func(req *delivery.EnqueueRequest) { req.RequiresFreshSchedule = true })
			_, err = outbox.ProcessOnce(context.Background())
			if tc.storageError {
				var mapping *store.DecisionMappingError
				if !errors.As(err, &mapping) || mapping.Field != "reason" {
					t.Fatalf("error=%v, want reason mapping error", err)
				}
				assertUnstartedClaim(t, f.db, "failure-boundary", f.sender)
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			assertGatedDecision(t, f, "failure-boundary", tc.want)
		})
	}
}

func TestFinalTransactionalFreshScheduleCommitsBeforeSend(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
	s := &stagedMatrixSchedule{final: delivery.ScheduleValidation{
		RegionID: "r", OperatorID: "o", QueueKey: "q", FetchedAt: f.clock.Now(), Usable: true,
	}}
	outbox, err := delivery.NewOutbox(f.db, delivery.Options{Clock: f.clock, Sender: f.sender, Recipients: f.recipients, StrictSchedule: s, Config: delivery.Config{Location: kyivLocation(t)}, Pacer: unlimitedPacer{}})
	if err != nil {
		t.Fatal(err)
	}
	f.enqueue(t, "fresh-boundary", 7, func(req *delivery.EnqueueRequest) { req.RequiresFreshSchedule = true })
	f.sender.onSend = func() {
		var started sql.NullString
		if err := f.db.QueryRow(`SELECT send_started_at FROM intents WHERE dedup_key='fresh-boundary'`).Scan(&started); err != nil || !started.Valid {
			t.Errorf("send-start=%v err=%v", started, err)
		}
	}
	mustProcess(t, outbox)
	if f.sender.sentCount() != 1 {
		t.Fatalf("sends=%d, want 1", f.sender.sentCount())
	}
}
