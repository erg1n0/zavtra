package scheduler_test

import (
	"context"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/scheduler"
)

// owningJob manages its own fenced lease, like the app refresh service.
type owningJob struct{ runs chan struct{} }

func (j owningJob) Run(context.Context, scheduler.Cycle) error {
	j.runs <- struct{}{}
	return nil
}

func (j owningJob) OwnsLease() bool { return true }

func TestSchedulerDoesNotAcquireLeaseForOwningJob(t *testing.T) {
	db := openDB(t)
	_, logger := newLogger(t)
	job := owningJob{runs: make(chan struct{}, 1)}
	sched, err := scheduler.New(scheduler.Options{
		DB:     db,
		Poller: job,
		Logger: logger,
		Owner:  "owning-test",
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- sched.Run(ctx) }()
	defer func() {
		cancel()
		<-done
	}()

	select {
	case <-job.runs:
	case <-time.After(2 * time.Second):
		t.Fatal("scheduler did not run the owning job")
	}
	var count int
	if err := db.QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM scheduler_leases WHERE name = ?`, scheduler.LeaseSourcePoll).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatal("scheduler acquired a lease for a lease-owning job")
	}
}

func TestStartupCadenceAnchorsToProcessStartAndIgnoresAdminRefresh(t *testing.T) {
	start := time.Date(2026, 11, 30, 12, 7, 0, 0, time.UTC)
	fake := clock.NewFakeClock(start)
	poller := newRecorder()
	timers := &notifyingTimers{clock: fake, armed: make(chan time.Duration, 8)}
	_, logger := newLogger(t)
	sched, err := scheduler.New(scheduler.Options{
		DB:           openDB(t),
		Poller:       poller,
		Clock:        fake,
		Timers:       timers,
		Logger:       logger,
		Owner:        "cadence-test",
		PollInterval: 5 * time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- sched.Run(ctx) }()
	defer func() {
		cancel()
		<-done
	}()

	// Startup polls immediately and arms the next process-local tick at 12:12.
	poller.wait(t, 1)
	select {
	case armed := <-timers.armed:
		if armed != 5*time.Minute {
			t.Fatalf("startup armed %s, want 5m", armed)
		}
	case <-time.After(time.Second):
		t.Fatal("startup did not arm the next cadence")
	}
	fake.Advance(5 * time.Minute)
	poller.wait(t, 2)
	select {
	case armed := <-timers.armed:
		if armed != 5*time.Minute {
			t.Fatalf("12:12 tick armed %s, want 5m", armed)
		}
	case <-time.After(time.Second):
		t.Fatal("12:12 tick did not arm the next cadence")
	}

	// An out-of-band administrator refresh at 12:13 neither polls on cadence
	// nor re-anchors the 12:17 tick.
	fake.Advance(time.Minute)
	if err := poller.Run(context.Background(), scheduler.Cycle{}); err != nil {
		t.Fatal(err)
	}
	poller.wait(t, 3)
	select {
	case armed := <-timers.armed:
		t.Fatalf("admin refresh re-armed the cadence with %s", armed)
	case <-time.After(50 * time.Millisecond):
	}

	fake.Advance(4 * time.Minute)
	poller.wait(t, 4)
	cycles := poller.cycles()
	if got := cycles[3].StartedAt.UTC(); !got.Equal(time.Date(2026, 11, 30, 12, 17, 0, 0, time.UTC)) {
		t.Fatalf("cadence poll started at %s, want 12:17", got)
	}
}
