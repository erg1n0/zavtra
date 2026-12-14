package scheduler_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/logging"
	"energy-mk/internal/scheduler"
	"energy-mk/internal/store"
)

// recorder is a Job that records every round and lets tests wait for progress.
type recorder struct {
	mu      sync.Mutex
	runs    []scheduler.Cycle
	signal  chan struct{}
	err     error
	panicAt string
	block   bool
}

func newRecorder() *recorder {
	return &recorder{signal: make(chan struct{}, 64)}
}

func (r *recorder) Run(ctx context.Context, cycle scheduler.Cycle) error {
	r.mu.Lock()
	r.runs = append(r.runs, cycle)
	r.mu.Unlock()
	select {
	case r.signal <- struct{}{}:
	default:
	}
	if r.panicAt != "" {
		panic(r.panicAt)
	}
	if r.block {
		<-ctx.Done()
		return ctx.Err()
	}
	return r.err
}

func (r *recorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.runs)
}

func (r *recorder) cycles() []scheduler.Cycle {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]scheduler.Cycle(nil), r.runs...)
}

func (r *recorder) wait(t *testing.T, want int) {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		if r.count() >= want {
			return
		}
		select {
		case <-r.signal:
		case <-deadline:
			t.Fatalf("timed out waiting for %d rounds, have %d", want, r.count())
		}
	}
}

func openDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "scheduler.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func newLogger(t *testing.T) (*bytes.Buffer, *slog.Logger) {
	t.Helper()
	buf := &bytes.Buffer{}
	log, err := logging.New(buf, "debug")
	if err != nil {
		t.Fatal(err)
	}
	return buf, log
}

type targetedRecorder struct {
	*recorder
	clock  *clock.FakeClock
	target time.Time
}

func (r *targetedRecorder) NextWake() time.Time {
	if r.clock.Now().Before(r.target) {
		return r.target
	}
	return time.Time{}
}

type notifyingTimers struct {
	clock *clock.FakeClock
	armed chan time.Duration
}

func (t *notifyingTimers) After(d time.Duration) <-chan time.Time {
	ch := t.clock.After(d)
	t.armed <- d
	return ch
}

func TestSchedulerWakesForObservedEndBeforeCadence(t *testing.T) {
	start := time.Date(2026, 11, 23, 20, 59, 50, 0, time.UTC)
	fake := clock.NewFakeClock(start)
	evaluator := &targetedRecorder{recorder: newRecorder(), clock: fake, target: start.Add(10 * time.Second)}
	timers := &notifyingTimers{clock: fake, armed: make(chan time.Duration, 8)}
	_, logger := newLogger(t)
	sched, err := scheduler.New(scheduler.Options{DB: openDB(t), Evaluator: evaluator, Clock: fake, Timers: timers, Logger: logger, Owner: "target-test", EvalInterval: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- sched.Run(ctx) }()
	defer func() { cancel(); <-done }()
	evaluator.wait(t, 1)
	select {
	case duration := <-timers.armed:
		if duration != 10*time.Second {
			t.Fatalf("armed for %s, want observed end in 10 seconds", duration)
		}
	case <-time.After(time.Second):
		t.Fatal("scheduler did not arm targeted end")
	}
	fake.Advance(10 * time.Second)
	evaluator.wait(t, 2)
}

func TestSchedulerRunsOneRoundPerCadence(t *testing.T) {
	fake := clock.NewFakeClock(time.Now().UTC().Truncate(time.Second))
	poller, evaluator := newRecorder(), newRecorder()
	buf, logger := newLogger(t)
	health := logging.NewHealth()

	sched, err := scheduler.New(scheduler.Options{
		DB:           openDB(t),
		Poller:       poller,
		Evaluator:    evaluator,
		PollInterval: 5 * time.Minute,
		EvalInterval: time.Minute,
		Owner:        "test-owner",
		Logger:       logger,
		Health:       health,
		Clock:        fake,
		Timers:       fake,
		GracePeriod:  time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- sched.Run(ctx) }()

	poller.wait(t, 1)
	evaluator.wait(t, 1)

	for i := range 4 {
		fake.Advance(time.Minute)
		evaluator.wait(t, i+2)
		if got, want := evaluator.count(), i+2; got != want {
			t.Fatalf("evaluation rounds after %d advances = %d, want %d", i+1, got, want)
		}
		if got := poller.count(); got != 1 {
			t.Fatalf("poll rounds before five minutes = %d, want 1", got)
		}
	}
	fake.Advance(time.Minute)
	poller.wait(t, 2)
	if got := poller.count(); got != 2 {
		t.Fatalf("poll rounds after five minutes = %d, want 2", got)
	}

	cycle := poller.cycles()[0]
	if cycle.JobID == "" || cycle.Lease != "source_poll" {
		t.Fatalf("cycle metadata = %+v", cycle)
	}
	if !cycle.StartedAt.Equal(fake.Now().Add(-5 * time.Minute)) {
		t.Fatalf("cycle start = %v, fake now = %v", cycle.StartedAt, fake.Now())
	}
	if cycle.JobID == poller.cycles()[1].JobID {
		t.Fatal("rounds share a job id")
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run returned error on shutdown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not stop after cancellation")
	}
	if !health.Healthy() {
		t.Fatalf("healthy rounds marked degraded: %+v", health.Degraded())
	}
	_ = buf
}

func TestSchedulerSkipsRoundsWhileCrashedInstanceLeaseIsLive(t *testing.T) {
	ctx := context.Background()
	db := openDB(t)
	// A crashed instance left a live lease behind. Lease timestamps use the
	// wall clock, so keep this TTL well beyond the test runtime.
	if err := store.WithTx(ctx, db, func(tx *sql.Tx) error {
		ok, err := store.Acquire(ctx, tx, "source_poll", "crashed", 10*time.Minute)
		if !ok {
			t.Fatal("setup could not acquire lease")
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}

	fake := clock.NewFakeClock(time.Now().UTC().Truncate(time.Second))
	poller, evaluator := newRecorder(), newRecorder()
	_, logger := newLogger(t)
	sched, err := scheduler.New(scheduler.Options{
		DB:           db,
		Poller:       poller,
		Evaluator:    evaluator,
		PollInterval: 5 * time.Minute,
		EvalInterval: time.Minute,
		Owner:        "restarted",
		Logger:       logger,
		Clock:        fake,
		Timers:       fake,
	})
	if err != nil {
		t.Fatal(err)
	}

	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- sched.Run(runCtx) }()
	evaluator.wait(t, 1)
	if got := poller.count(); got != 0 {
		t.Fatalf("poller ran %d rounds while a live lease belonged to another instance", got)
	}

	// The crashed lease is released once it expires; the restarted instance
	// then runs its own single round on the next cadence.
	if err := store.WithTx(ctx, db, func(tx *sql.Tx) error {
		return store.Release(ctx, tx, "source_poll", "crashed")
	}); err != nil {
		t.Fatal(err)
	}
	fake.Advance(5 * time.Minute)
	poller.wait(t, 1)

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run returned error: %v", err)
	}
}

func TestSchedulerRecoversPanicAndKeepsRunning(t *testing.T) {
	fake := clock.NewFakeClock(time.Now().UTC().Truncate(time.Second))
	poller := newRecorder()
	poller.panicAt = "broken invariant"
	buf, logger := newLogger(t)
	health := logging.NewHealth()
	sched, err := scheduler.New(scheduler.Options{
		DB:           openDB(t),
		Poller:       poller,
		PollInterval: 5 * time.Minute,
		Owner:        "test-owner",
		Logger:       logger,
		Health:       health,
		Clock:        fake,
		Timers:       fake,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- sched.Run(ctx) }()
	poller.wait(t, 1)

	deadline := time.After(5 * time.Second)
	for health.Healthy() {
		select {
		case <-deadline:
			t.Fatal("poller stayed healthy after recovered panic")
		case <-time.After(5 * time.Millisecond):
		}
	}
	if states := health.Degraded(); len(states) != 1 || states[0].Component != logging.ComponentPoller {
		t.Fatalf("degraded states = %+v", states)
	}

	fake.Advance(5 * time.Minute)
	poller.wait(t, 2)
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run returned error: %v", err)
	}

	entries := decodeLog(t, buf)
	var panics int
	for _, entry := range entries {
		if entry["msg"] == "panic recovered" {
			panics++
			if entry[logging.AttrComponent] != logging.ComponentPoller {
				t.Fatalf("panic entry component = %v", entry[logging.AttrComponent])
			}
			if !strings.Contains(entry[logging.AttrStack].(string), "scheduler_test.go") {
				t.Fatalf("panic entry lacks stack: %v", entry)
			}
		}
	}
	if panics != 2 {
		t.Fatalf("panic log entries = %d, want 2", panics)
	}
}

// panicOnceJob panics on its first round and succeeds afterwards, so a later
// healthy round can be checked against the sticky degradation contract.
type panicOnceJob struct {
	inner    *recorder
	mu       sync.Mutex
	panicked bool
}

func (j *panicOnceJob) Run(ctx context.Context, cycle scheduler.Cycle) error {
	j.mu.Lock()
	first := !j.panicked
	j.panicked = true
	j.mu.Unlock()
	if first {
		panic("sticky probe with SECRET-WORKER-VALUE")
	}
	return j.inner.Run(ctx, cycle)
}

func TestSchedulerRecoveredPanicStaysDegradedAcrossHealthyRounds(t *testing.T) {
	fake := clock.NewFakeClock(time.Now().UTC().Truncate(time.Second))
	inner := newRecorder()
	job := &panicOnceJob{inner: inner}
	buf, logger := newLogger(t)
	health := logging.NewHealth()
	sched, err := scheduler.New(scheduler.Options{
		DB:           openDB(t),
		Poller:       job,
		PollInterval: 5 * time.Minute,
		Owner:        "sticky-owner",
		Logger:       logger,
		Health:       health,
		Clock:        fake,
		Timers:       fake,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- sched.Run(ctx) }()

	deadline := time.After(5 * time.Second)
	for health.Healthy() {
		select {
		case <-deadline:
			t.Fatal("poller stayed healthy after recovered panic")
		case <-time.After(5 * time.Millisecond):
		}
	}

	// The next cadence runs a successful round. Degradation must remain sticky.
	fake.Advance(5 * time.Minute)
	inner.wait(t, 1)
	if health.Healthy() {
		t.Fatal("a later successful round cleared the sticky degradation")
	}
	states := health.Degraded()
	if len(states) != 1 || states[0].Component != logging.ComponentPoller || states[0].Reason != "panic:string" {
		t.Fatalf("degraded states = %+v, want sticky poller panic:string", states)
	}

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run returned error: %v", err)
	}

	var panics int
	for _, entry := range decodeLog(t, buf) {
		if entry["msg"] == logging.MsgPanicRecovered {
			panics++
			if entry[logging.AttrComponent] != logging.ComponentPoller {
				t.Fatalf("panic entry component = %v", entry[logging.AttrComponent])
			}
		}
	}
	if panics != 1 {
		t.Fatalf("panic log entries = %d, want exactly one", panics)
	}
	if strings.Contains(buf.String(), "SECRET-WORKER-VALUE") {
		t.Fatalf("raw panic value leaked: %s", buf.String())
	}
}

func TestSchedulerShutdownIsGracefulAndNotLoggedAsError(t *testing.T) {
	fake := clock.NewFakeClock(time.Now().UTC().Truncate(time.Second))
	poller, evaluator := newRecorder(), newRecorder()
	poller.block = true
	evaluator.block = true
	buf, logger := newLogger(t)
	sched, err := scheduler.New(scheduler.Options{
		DB:           openDB(t),
		Poller:       poller,
		Evaluator:    evaluator,
		PollInterval: 5 * time.Minute,
		EvalInterval: time.Minute,
		Owner:        "test-owner",
		Logger:       logger,
		Clock:        fake,
		Timers:       fake,
		GracePeriod:  time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- sched.Run(ctx) }()
	poller.wait(t, 1)
	evaluator.wait(t, 1)

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run returned error on graceful shutdown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after cancellation")
	}
	for _, entry := range decodeLog(t, buf) {
		if entry["level"] == "ERROR" {
			t.Fatalf("shutdown cancellation logged as error: %v", entry)
		}
	}
}

func decodeLog(t *testing.T, buf interface{ String() string }) []map[string]any {
	t.Helper()
	trimmed := strings.TrimSpace(buf.String())
	if trimmed == "" {
		return nil
	}
	var out []map[string]any
	for _, line := range strings.Split(trimmed, "\n") {
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatalf("log line is not JSON: %v (%q)", err, line)
		}
		out = append(out, entry)
	}
	return out
}
