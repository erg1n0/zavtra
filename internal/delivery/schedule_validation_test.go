package delivery

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/identity"
)

type strictTestSchedule struct {
	mu          sync.Mutex
	validation  ScheduleValidation
	validateErr error
	refreshErr  error
	refreshHook func(context.Context) error
	calls       int
	txSeen      []bool
}

func (s *strictTestSchedule) ValidateSchedule(_ context.Context, tx *sql.Tx, _, _ string, _ time.Time) (ScheduleValidation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.txSeen = append(s.txSeen, tx != nil)
	return s.validation, s.validateErr
}

func (s *strictTestSchedule) RefreshSchedule(ctx context.Context, _, _ string) error {
	s.mu.Lock()
	s.calls++
	hook, err := s.refreshHook, s.refreshErr
	s.mu.Unlock()
	if hook != nil {
		return hook(ctx)
	}
	return err
}

func (s *strictTestSchedule) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

type strictTestRecipients struct{ value Recipient }

func (s *strictTestRecipients) Recipient(context.Context, identity.UserID, string) (Recipient, error) {
	return s.value, nil
}
func (s *strictTestRecipients) RecipientTx(context.Context, *sql.Tx, identity.UserID, string) (Recipient, error) {
	return s.value, nil
}
func (s *strictTestRecipients) MarkBlocked(context.Context, identity.UserID) error { return nil }

func TestScheduleValidationStrictFetchAge(t *testing.T) {
	now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name    string
		fetched time.Time
		want    bool
	}{
		{"just under", now.Add(-5*time.Minute + time.Nanosecond), true},
		{"exactly five minutes", now.Add(-5 * time.Minute), false},
		{"over five minutes", now.Add(-5*time.Minute - time.Nanosecond), false},
		{"future", now.Add(time.Nanosecond), false},
		{"missing", time.Time{}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := ScheduleValidation{ProfileID: "p", SourceID: "s", RegionID: "r", OperatorID: "o", QueueKey: "q", FetchedAt: tc.fetched, Usable: true}
			if got := v.FreshFor("p", "s", now); got != tc.want {
				t.Fatalf("fresh = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestScheduleRefreshCoalescesAndBoundsBoundaries(t *testing.T) {
	coordinator := newScheduleRefreshCoordinator()
	scope := refreshScope("p", "s")

	call, owner, ok := coordinator.join("claim-1", refreshBeforePacing, scope)
	if !ok || !owner {
		t.Fatal("first refresh did not become owner")
	}
	joined, owner, ok := coordinator.join("claim-2", refreshBeforePacing, scope)
	if !ok || owner || joined != call {
		t.Fatal("concurrent attempt did not join the same refresh")
	}
	if _, _, ok := coordinator.join("claim-1", refreshBeforePacing, scope); ok {
		t.Fatal("same boundary was granted twice")
	}
	coordinator.finish(scope, call, errors.New("lease lost"))
	<-call.done
	if _, owner, ok := coordinator.join("claim-1", refreshAfterPacing, scope); !ok || !owner {
		t.Fatal("post-pacing boundary was not independent")
	}
}

func TestScheduleRefreshFinalGuardSuppressesCategories(t *testing.T) {
	for _, tc := range []struct {
		name       string
		validation ScheduleValidation
		want       ScheduleFailure
	}{
		{"unknown applicability", ScheduleValidation{ProfileID: "", SourceID: "", Usable: false, Reason: ScheduleFailureUnknownApplicability}, ScheduleFailureUnknownApplicability},
		{"stale", ScheduleValidation{ProfileID: "", SourceID: "", RegionID: "r", OperatorID: "o", QueueKey: "q", FetchedAt: time.Date(2026, 11, 23, 11, 55, 0, 0, time.UTC), Usable: true}, ScheduleFailureStaleFetch},
		{"future", ScheduleValidation{ProfileID: "", SourceID: "", RegionID: "r", OperatorID: "o", QueueKey: "q", FetchedAt: time.Date(2026, 11, 23, 12, 0, 1, 0, time.UTC), Usable: true}, ScheduleFailureFutureFetch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			outbox, db, now := activationFixture(t)
			insertTransitionIntent(t, db, now, transitionIntent{id: "st-" + tc.name, key: "st-" + tc.name, state: "processing", claimedBy: "delivery-worker"})
			if _, err := db.Exec(`UPDATE intents SET payload='{"text":"body","requires_fresh_schedule":true}' WHERE id=?`, "st-"+tc.name); err != nil {
				t.Fatal(err)
			}
			outbox.strictSchedule = &strictTestSchedule{validation: tc.validation}
			decision, err := outbox.commitSendStart(context.Background(), claimed{
				IntentID: "st-" + tc.name, DeliveryID: "delivery-st-" + tc.name, Key: "st-" + tc.name,
				Kind: "start", ClaimToken: "delivery-worker",
			})
			if err != nil {
				t.Fatalf("final guard: %v", err)
			}
			if decision.Allowed || decision.Failure != tc.want {
				t.Fatalf("decision = %+v, want suppressed as %s", decision, tc.want)
			}
		})
	}
}

func TestScheduleStatusIsAttemptLocalAndFrozenTextIsUnchanged(t *testing.T) {
	outbox, db, now := activationFixture(t)
	insertTransitionIntent(t, db, now, transitionIntent{id: "st-pre", key: "st-pre", state: "processing", claimedBy: "delivery-worker"})
	const frozen = `{"text":"<b>🔔 Наближається відключення</b>\nbody","requires_fresh_schedule":true}`
	if _, err := db.Exec(`UPDATE intents SET kind='prewarning', payload=? WHERE id='st-pre'`, frozen); err != nil {
		t.Fatal(err)
	}
	outbox.strictSchedule = &strictTestSchedule{validation: ScheduleValidation{
		ProfileID: "", SourceID: "", RegionID: "r", OperatorID: "o", QueueKey: "q",
		FetchedAt: now, Usable: true, StatusIcon: StatusCircleClear,
	}}
	outbox.attemptStatus = func(kind, text, circle string) (string, bool) {
		if kind != "prewarning" || circle != StatusCircleClear {
			return "", false
		}
		return "<b>" + circle + " Наближається відключення</b>\nbody", true
	}
	decision, err := outbox.commitSendStart(context.Background(), claimed{
		IntentID: "st-pre", DeliveryID: "delivery-st-pre", Key: "st-pre",
		Kind: "prewarning", ClaimToken: "delivery-worker",
	})
	if err != nil {
		t.Fatalf("final guard: %v", err)
	}
	if !decision.Allowed || decision.Text != "<b>🟢 Наближається відключення</b>\nbody" {
		t.Fatalf("decision = %+v", decision)
	}
	var stored string
	if err := db.QueryRow(`SELECT payload FROM intents WHERE id='st-pre'`).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if stored != frozen {
		t.Fatalf("frozen payload was rewritten: %q", stored)
	}
}

func TestScheduleRefreshErrorCategories(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want ScheduleFailure
	}{
		{"conflict", ErrScheduleRefreshConflict, ScheduleFailureRefreshConflict},
		{"unavailable", errors.New("provider down"), ScheduleFailureRefreshUnavailable},
		{"cancelled", context.Canceled, ScheduleFailureCancelled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := failureOf(&scheduleFailureError{failure: tc.want, err: tc.err}); got != tc.want {
				t.Fatalf("failure = %s, want %s", got, tc.want)
			}
		})
	}
}

// TestScheduleRefreshClassifiesAppSentinels drives the real refresh path and
// checks that the app refresh service's typed sentinels keep their distinct
// actionable categories while the wrapped cause stays inspectable.
func TestScheduleRefreshClassifiesAppSentinels(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want ScheduleFailure
	}{
		{
			name: "app conflict",
			err:  fmt.Errorf("refresh already running: %w", apperr.ErrRefreshConflict),
			want: ScheduleFailureRefreshConflict,
		},
		{
			name: "app lease lost",
			err:  fmt.Errorf("lease generation lost: %w", apperr.ErrLeaseLost),
			want: ScheduleFailureLeaseLost,
		},
		{
			name: "generic",
			err:  errors.New("provider down"),
			want: ScheduleFailureRefreshUnavailable,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			outbox, db, now := activationFixture(t)
			id := "refresh-" + tc.name
			insertTransitionIntent(t, db, now, transitionIntent{
				id: id, key: id, state: "processing", claimedBy: "delivery-worker",
			})
			if _, err := db.Exec(`UPDATE deliveries SET claimed_until=? WHERE id=?`,
				now.Add(time.Hour).Format(time.RFC3339), "delivery-"+id); err != nil {
				t.Fatalf("extend claim: %v", err)
			}
			outbox.strictSchedule = &strictTestSchedule{refreshErr: tc.err}
			item := claimed{
				DeliveryID: "delivery-" + id, IntentID: id, Key: id,
				ProfileID: "profile", SourceID: "miyinvertor",
				ClaimToken: "delivery-worker",
				Payload:    intentPayload{RequiresFreshSchedule: true},
			}
			err := outbox.refreshScheduleIfStale(context.Background(), item, refreshBeforePacing)
			if err == nil {
				t.Fatal("refresh error was swallowed")
			}
			if got := failureOf(err); got != tc.want {
				t.Fatalf("failureOf = %q, want %q", got, tc.want)
			}
			if !errors.Is(err, tc.err) {
				t.Fatalf("refresh error %v does not preserve its cause %v", err, tc.err)
			}
		})
	}
}

// refreshTestItem is the claimed attempt the production refresh path receives
// once eligibility has decided a fresh schedule is required.
func refreshTestItem(id string) claimed {
	return claimed{
		DeliveryID: "delivery-" + id, IntentID: id, Key: id,
		ProfileID: "profile", SourceID: "miyinvertor",
		ClaimToken: "delivery-worker",
		Payload:    intentPayload{RequiresFreshSchedule: true},
	}
}

// seededRefreshItem inserts the live claim the bounded budget reads. The
// default fixture claim is already expired, so the attempt would never refresh.
func seededRefreshItem(t *testing.T, db *sql.DB, now time.Time, id string) claimed {
	t.Helper()
	insertTransitionIntent(t, db, now, transitionIntent{
		id: id, key: id, state: "processing", claimedBy: "delivery-worker",
	})
	if _, err := db.Exec(`UPDATE deliveries SET claimed_until=? WHERE id=?`,
		now.Add(time.Hour).Format(time.RFC3339), "delivery-"+id); err != nil {
		t.Fatalf("extend claim: %v", err)
	}
	return refreshTestItem(id)
}

// TestScheduleRefreshRejectsNilReturnAfterBoundedContextEnd covers the refresh
// service reporting an expected cancellation as a nil return. A nil return
// after the bounded context ended performed no refresh, so it must suppress
// with the bounded cause preserved for errors.Is and classified by category;
// a successful live refresh must still pass, and a returned error must win.
func TestScheduleRefreshRejectsNilReturnAfterBoundedContextEnd(t *testing.T) {
	t.Run("cancelled", func(t *testing.T) {
		outbox, db, now := activationFixture(t)
		item := seededRefreshItem(t, db, now, "refresh-cancel")
		entered := make(chan struct{})
		outbox.strictSchedule = &strictTestSchedule{refreshHook: func(ctx context.Context) error {
			close(entered)
			<-ctx.Done()
			return nil
		}}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			done <- outbox.refreshScheduleIfStale(ctx, item, refreshBeforePacing)
		}()
		select {
		case <-entered:
		case <-time.After(time.Second):
			t.Fatal("refresh was never attempted")
		}
		cancel()

		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("refresh error = %v, want context.Canceled cause", err)
			}
			if got := failureOf(err); got != ScheduleFailureCancelled {
				t.Fatalf("failureOf = %q, want %q", got, ScheduleFailureCancelled)
			}
		case <-time.After(time.Second):
			t.Fatal("refresh did not stop after cancellation")
		}
	})

	t.Run("deadline", func(t *testing.T) {
		outbox, db, now := activationFixture(t)
		item := seededRefreshItem(t, db, now, "refresh-deadline")
		outbox.cfg.SendTimeout = 40 * time.Millisecond
		outbox.strictSchedule = &strictTestSchedule{refreshHook: func(ctx context.Context) error {
			<-ctx.Done()
			return nil
		}}

		err := outbox.refreshScheduleIfStale(context.Background(), item, refreshBeforePacing)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("refresh error = %v, want deadline cause", err)
		}
		if got := failureOf(err); got != ScheduleFailureRefreshUnavailable {
			t.Fatalf("failureOf = %q, want %q", got, ScheduleFailureRefreshUnavailable)
		}
	})

	t.Run("successful", func(t *testing.T) {
		outbox, db, now := activationFixture(t)
		item := seededRefreshItem(t, db, now, "refresh-success")
		outbox.strictSchedule = &strictTestSchedule{refreshHook: func(ctx context.Context) error {
			if err := ctx.Err(); err != nil {
				return fmt.Errorf("refresh context already ended: %w", err)
			}
			return nil
		}}

		if err := outbox.refreshScheduleIfStale(context.Background(), item, refreshBeforePacing); err != nil {
			t.Fatalf("successful refresh: %v", err)
		}
	})

	t.Run("returned error wins", func(t *testing.T) {
		outbox, db, now := activationFixture(t)
		item := seededRefreshItem(t, db, now, "refresh-primary")
		outbox.cfg.SendTimeout = 40 * time.Millisecond
		primary := fmt.Errorf("lease generation lost: %w", apperr.ErrLeaseLost)
		outbox.strictSchedule = &strictTestSchedule{refreshHook: func(ctx context.Context) error {
			<-ctx.Done()
			return primary
		}}

		err := outbox.refreshScheduleIfStale(context.Background(), item, refreshBeforePacing)
		if !errors.Is(err, primary) {
			t.Fatalf("refresh error = %v, want the returned cause", err)
		}
		if got := failureOf(err); got != ScheduleFailureLeaseLost {
			t.Fatalf("failureOf = %q, want %q", got, ScheduleFailureLeaseLost)
		}
	})
}
