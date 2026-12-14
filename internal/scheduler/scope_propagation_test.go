package scheduler_test

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/logging"
	"energy-mk/internal/scheduler"
)

// scopeProbeJob reports the typed scope the scheduler exposes to nested work,
// then emits child records through the context logger.
type scopeProbeJob struct {
	scopes chan logging.Scope
	seen   chan bool
	panics bool
}

func newScopeProbeJob(panics bool) *scopeProbeJob {
	return &scopeProbeJob{
		scopes: make(chan logging.Scope, 8),
		seen:   make(chan bool, 8),
		panics: panics,
	}
}

func (j *scopeProbeJob) Run(ctx context.Context, _ scheduler.Cycle) error {
	scope, ok := logging.ScopeFromContext(ctx)
	j.seen <- ok
	j.scopes <- scope
	fallback := slog.New(slog.DiscardHandler)
	logging.FromContext(ctx, fallback).Info("nested job record", "probe", "poll")
	logging.FromContext(ctx, fallback).With(logging.AttrJobID, "sibling-job-id").
		Info("forged nested record", "probe", "poll")
	if j.panics {
		panic("scope probe panic")
	}
	return nil
}

// lockedBuffer is a concurrency-safe log sink: the scheduler keeps writing
// from its own goroutine while tests take snapshots of the captured output.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func newScopeProbeScheduler(t *testing.T, job scheduler.Job) (*scheduler.Scheduler, *lockedBuffer) {
	t.Helper()
	fake := clock.NewFakeClock(time.Now().UTC().Truncate(time.Second))
	buf := &lockedBuffer{}
	logger, err := logging.New(buf, "debug")
	if err != nil {
		t.Fatal(err)
	}
	sched, err := scheduler.New(scheduler.Options{
		DB:     openDB(t),
		Poller: job,
		Owner:  "scope-owner",
		Logger: logger,
		Clock:  fake,
		Timers: fake,
	})
	if err != nil {
		t.Fatal(err)
	}
	return sched, buf
}

func TestSchedulerScopesNestedJobWork(t *testing.T) {
	job := newScopeProbeJob(false)
	sched, buf := newScopeProbeScheduler(t, job)
	cancel, _ := startScheduler(t, sched)

	var ok bool
	select {
	case ok = <-job.seen:
	case <-time.After(3 * time.Second):
		t.Fatal("scheduler job never ran")
	}
	if !ok {
		t.Fatal("nested job context carries no typed scope")
	}
	scope := <-job.scopes
	if scope.JobID == "" || scope.TraceID == "" {
		t.Fatalf("nested scope = %+v, want job and trace identifiers", scope)
	}
	cancel()

	entries := decodeLog(t, buf)
	for _, entry := range entries {
		if entry["msg"] != "nested job record" {
			continue
		}
		if entry[logging.AttrJobID] != scope.JobID || entry[logging.AttrTraceID] != scope.TraceID {
			t.Fatalf("nested record scope = %+v, want job %s trace %s",
				entry, scope.JobID, scope.TraceID)
		}
	}
	// A nested adapter cannot restamp the scope: the duplicate is dropped and
	// exactly one job_id remains on the record.
	for _, line := range strings.Split(buf.String(), "\n") {
		if !strings.Contains(line, "forged nested record") {
			continue
		}
		if got := strings.Count(line, `"job_id"`); got != 1 {
			t.Fatalf("forged record carries %d job_id stamps: %s", got, line)
		}
		if !strings.Contains(line, scope.JobID) {
			t.Fatalf("forged record lost the trusted job id: %s", line)
		}
	}
}

func TestSchedulerRecoveryUsesTheJobScope(t *testing.T) {
	job := newScopeProbeJob(true)
	sched, buf := newScopeProbeScheduler(t, job)
	cancel, _ := startScheduler(t, sched)
	select {
	case <-job.seen:
	case <-time.After(3 * time.Second):
		t.Fatal("scheduler job never ran")
	}
	scope := <-job.scopes
	deadline := time.Now().Add(3 * time.Second)
	for !strings.Contains(buf.String(), logging.MsgPanicRecovered) {
		if time.Now().After(deadline) {
			t.Fatalf("no recovery record captured: %s", buf.String())
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()

	entries := decodeLog(t, buf)
	for _, entry := range entries {
		if entry["msg"] != logging.MsgPanicRecovered {
			continue
		}
		if entry[logging.AttrJobID] != scope.JobID || entry[logging.AttrTraceID] != scope.TraceID {
			t.Fatalf("panic record scope = %+v, want job %s trace %s",
				entry, scope.JobID, scope.TraceID)
		}
		return
	}
	t.Fatal("no recovery record captured")
}
