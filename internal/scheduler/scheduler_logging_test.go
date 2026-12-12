package scheduler_test

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/clock"
	"energy-mk/internal/logging"
	"energy-mk/internal/scheduler"
	"energy-mk/internal/store"
)

// logEntry is one captured slog record with its bound attributes flattened.
type logEntry struct {
	level slog.Level
	msg   string
	attrs map[string]any
}

func (e logEntry) attr(key string) any { return e.attrs[key] }

// captureSink collects records from a captureHandler across goroutines.
type captureSink struct {
	mu      sync.Mutex
	entries []logEntry
}

func (s *captureSink) add(entry logEntry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.entries = append(s.entries, entry)
}

func (s *captureSink) snapshot() []logEntry {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]logEntry(nil), s.entries...)
}

// waitFor blocks until a matching record arrives, keeping the test deterministic
// without exposing the scheduler's timers.
func (s *captureSink) waitFor(t *testing.T, match func(logEntry) bool) logEntry {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		for _, entry := range s.snapshot() {
			if match(entry) {
				return entry
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for a matching log record; captured %+v", s.snapshot())
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// captureHandler records every entry, including logger-bound attributes.
type captureHandler struct {
	sink  *captureSink
	attrs map[string]any
}

func newCaptureHandler(sink *captureSink) *captureHandler {
	return &captureHandler{sink: sink, attrs: map[string]any{}}
}

func (h *captureHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *captureHandler) Handle(_ context.Context, record slog.Record) error {
	attrs := make(map[string]any, len(h.attrs)+record.NumAttrs())
	for key, value := range h.attrs {
		attrs[key] = value
	}
	record.Attrs(func(attr slog.Attr) bool {
		attrs[attr.Key] = attr.Value.Any()
		return true
	})
	h.sink.add(logEntry{level: record.Level, msg: record.Message, attrs: attrs})
	return nil
}

func (h *captureHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	clone := &captureHandler{sink: h.sink, attrs: make(map[string]any, len(h.attrs)+len(attrs))}
	for key, value := range h.attrs {
		clone.attrs[key] = value
	}
	for _, attr := range attrs {
		clone.attrs[attr.Key] = attr.Value.Any()
	}
	return clone
}

func (h *captureHandler) WithGroup(string) slog.Handler {
	clone := &captureHandler{sink: h.sink, attrs: make(map[string]any, len(h.attrs))}
	for key, value := range h.attrs {
		clone.attrs[key] = value
	}
	return clone
}

// startScheduler runs sched until cleanup cancels it and asserts graceful stop.
func startScheduler(t *testing.T, sched *scheduler.Scheduler) (context.CancelFunc, chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- sched.Run(ctx) }()
	stop := func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("Run returned error on shutdown: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("Run did not stop after cancellation")
		}
	}
	t.Cleanup(stop)
	return cancel, done
}

func errorEntries(entries []logEntry) []logEntry {
	var failures []logEntry
	for _, entry := range entries {
		if entry.level >= slog.LevelError {
			failures = append(failures, entry)
		}
	}
	return failures
}

func TestSchedulerSuccessfulRoundIsQuiet(t *testing.T) {
	fake := clock.NewFakeClock(time.Now().UTC().Truncate(time.Second))
	poller, evaluator := newRecorder(), newRecorder()
	sink := &captureSink{}
	sched, err := scheduler.New(scheduler.Options{
		DB:        openDB(t),
		Poller:    poller,
		Evaluator: evaluator,
		Owner:     "quiet-owner",
		Logger:    slog.New(newCaptureHandler(sink)),
		Clock:     fake,
		Timers:    fake,
	})
	if err != nil {
		t.Fatal(err)
	}
	cancel, _ := startScheduler(t, sched)
	poller.wait(t, 1)
	evaluator.wait(t, 1)
	cancel()

	for _, entry := range sink.snapshot() {
		if entry.level >= slog.LevelWarn {
			t.Fatalf("successful round wrote a failure record: %+v", entry)
		}
		if strings.HasPrefix(entry.msg, "internal ") || entry.msg == logging.MsgPanicRecovered {
			t.Fatalf("successful round wrote an operational record: %+v", entry)
		}
	}
}
func TestSchedulerRoundFailureLogsOneBoundedError(t *testing.T) {
	fake := clock.NewFakeClock(time.Now().UTC().Truncate(time.Second))
	const secret = "top-secret-token-value"
	poller := newRecorder()
	poller.err = fmt.Errorf("GET https://source.example.ua/x?token=%s: %w",
		secret, apperr.WrapSource("miyinvertor", "mykolaiv", "fetch", apperr.ErrSourceUnavailable))
	sink := &captureSink{}
	sched, err := scheduler.New(scheduler.Options{
		DB:     openDB(t),
		Poller: poller,
		Owner:  "round-failure-owner",
		Logger: slog.New(newCaptureHandler(sink)),
		Clock:  fake,
		Timers: fake,
	})
	if err != nil {
		t.Fatal(err)
	}
	cancel, _ := startScheduler(t, sched)
	entry := sink.waitFor(t, func(entry logEntry) bool { return entry.level >= slog.LevelError })
	cancel()

	if entry.msg != logging.MsgSchedulerRoundFailed {
		t.Fatalf("msg = %q, want %q", entry.msg, logging.MsgSchedulerRoundFailed)
	}
	if entry.attr("component") != "scheduler" {
		t.Fatalf("component = %v, want scheduler", entry.attr("component"))
	}
	if entry.attr("error_class") != "source_unavailable" {
		t.Fatalf("error_class = %v, want source_unavailable", entry.attr("error_class"))
	}
	if entry.attr("stage") != "job" || entry.attr("operation") != "fetch" {
		t.Fatalf("stage/operation = %v/%v, want job/fetch", entry.attr("stage"), entry.attr("operation"))
	}
	assertNoSecret(t, sink.snapshot(), secret)
	if failures := errorEntries(sink.snapshot()); len(failures) != 1 {
		t.Fatalf("error records = %d, want exactly one: %+v", len(failures), failures)
	}
}

func TestSchedulerRefreshContentionIsNotAnError(t *testing.T) {
	fake := clock.NewFakeClock(time.Now().UTC().Truncate(time.Second))
	poller := newRecorder()
	poller.err = apperr.ErrRefreshConflict
	sink := &captureSink{}
	sched, err := scheduler.New(scheduler.Options{
		DB:     openDB(t),
		Poller: poller,
		Owner:  "refresh-contention-owner",
		Logger: slog.New(newCaptureHandler(sink)),
		Clock:  fake,
		Timers: fake,
	})
	if err != nil {
		t.Fatal(err)
	}
	cancel, _ := startScheduler(t, sched)
	sink.waitFor(t, func(entry logEntry) bool {
		return entry.msg == "scheduler round skipped; refresh lease held elsewhere"
	})
	cancel()

	if entries := errorEntries(sink.snapshot()); len(entries) != 0 {
		t.Fatalf("refresh contention logged as error: %+v", entries)
	}
}

func TestSchedulerLeaseContentionIsNotAnError(t *testing.T) {
	ctx := context.Background()
	db := openDB(t)
	// A live lease belongs to another instance, so this scheduler skips.
	if err := store.WithTx(ctx, db, func(tx *sql.Tx) error {
		ok, err := store.Acquire(ctx, tx, scheduler.LeaseSourcePoll, "crashed", 10*time.Minute)
		if !ok {
			t.Fatal("setup could not acquire lease")
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}

	fake := clock.NewFakeClock(time.Now().UTC().Truncate(time.Second))
	poller := newRecorder()
	sink := &captureSink{}
	sched, err := scheduler.New(scheduler.Options{
		DB:     db,
		Poller: poller,
		Owner:  "contended-owner",
		Logger: slog.New(newCaptureHandler(sink)),
		Clock:  fake,
		Timers: fake,
	})
	if err != nil {
		t.Fatal(err)
	}
	cancel, _ := startScheduler(t, sched)
	sink.waitFor(t, func(entry logEntry) bool {
		return entry.msg == "scheduler lease held by another instance; skipping cycle"
	})
	cancel()

	if poller.count() != 0 {
		t.Fatalf("poller ran %d rounds under another owner's live lease", poller.count())
	}
	if entries := errorEntries(sink.snapshot()); len(entries) != 0 {
		t.Fatalf("expected lease contention logged as error: %+v", entries)
	}
}

func TestSchedulerLeaseAcquireFailureLogsOneStorageError(t *testing.T) {
	fake := clock.NewFakeClock(time.Now().UTC().Truncate(time.Second))
	db := openDB(t)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	poller := newRecorder()
	sink := &captureSink{}
	sched, err := scheduler.New(scheduler.Options{
		DB:     db,
		Poller: poller,
		Owner:  "acquire-failure-owner",
		Logger: slog.New(newCaptureHandler(sink)),
		Clock:  fake,
		Timers: fake,
	})
	if err != nil {
		t.Fatal(err)
	}
	cancel, _ := startScheduler(t, sched)
	entry := sink.waitFor(t, func(entry logEntry) bool { return entry.level >= slog.LevelError })
	cancel()

	if poller.count() != 0 {
		t.Fatalf("poller ran %d rounds without a lease", poller.count())
	}
	if entry.msg != logging.MsgSchedulerLeaseFailed {
		t.Fatalf("msg = %q, want %q", entry.msg, logging.MsgSchedulerLeaseFailed)
	}
	if entry.attr("component") != "scheduler" || entry.attr("stage") != "lease" {
		t.Fatalf("record boundary = %+v, want scheduler/lease", entry.attrs)
	}
	if entry.attr("error_class") != "internal" {
		t.Fatalf("error_class = %v, want internal", entry.attr("error_class"))
	}
	if _, ok := entry.attrs["error"]; ok {
		t.Fatalf("record carries raw error text: %+v", entry)
	}
	if failures := errorEntries(sink.snapshot()); len(failures) != 1 {
		t.Fatalf("error records = %d, want exactly one: %+v", len(failures), failures)
	}
}

// closingJob closes the database after its round, so the deferred lease release
// fails at the storage boundary.
type closingJob struct {
	db   *sql.DB
	done chan struct{}
}

func (j closingJob) Run(context.Context, scheduler.Cycle) error {
	select {
	case j.done <- struct{}{}:
	default:
	}
	return j.db.Close()
}

func TestSchedulerLeaseReleaseFailureLogsOneWarning(t *testing.T) {
	fake := clock.NewFakeClock(time.Now().UTC().Truncate(time.Second))
	db := openDB(t)
	cluster := closingJob{db: db, done: make(chan struct{}, 1)}
	sink := &captureSink{}
	sched, err := scheduler.New(scheduler.Options{
		DB:     db,
		Poller: cluster,
		Owner:  "release-failure-owner",
		Logger: slog.New(newCaptureHandler(sink)),
		Clock:  fake,
		Timers: fake,
	})
	if err != nil {
		t.Fatal(err)
	}
	cancel, _ := startScheduler(t, sched)
	entry := sink.waitFor(t, func(entry logEntry) bool {
		return entry.msg == logging.MsgSchedulerLeaseFailed
	})
	cancel()

	if entry.level != slog.LevelWarn {
		t.Fatalf("release failure level = %v, want warn", entry.level)
	}
	if entry.attr("component") != "scheduler" || entry.attr("error_class") != "internal" {
		t.Fatalf("record = %+v, want a bounded scheduler storage record", entry.attrs)
	}
	if entries := errorEntries(sink.snapshot()); len(entries) != 0 {
		t.Fatalf("release failure logged as error: %+v", entries)
	}
	var storage int
	for _, captured := range sink.snapshot() {
		if captured.msg == logging.MsgSchedulerLeaseFailed {
			storage++
		}
	}
	if storage != 1 {
		t.Fatalf("storage records = %d, want exactly one", storage)
	}
}

// assertNoSecret fails when any captured message, attribute value, or bound
// logger attribute contains the forbidden text.
func assertNoSecret(t *testing.T, entries []logEntry, secret string) {
	t.Helper()
	for _, entry := range entries {
		if strings.Contains(entry.msg, secret) {
			t.Fatalf("record message leaks %q: %+v", secret, entry)
		}
		for key, value := range entry.attrs {
			if strings.Contains(fmt.Sprint(value), secret) {
				t.Fatalf("record attribute %q leaks %q: %+v", key, secret, entry)
			}
		}
	}
}
