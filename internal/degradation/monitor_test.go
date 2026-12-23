package degradation

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/config"
	"energy-mk/internal/logging"
)

func testConfig() config.PerformanceConfig {
	return config.PerformanceConfig{
		CPUPercent:      80,
		Command:         2 * time.Second,
		PoolWait:        500 * time.Millisecond,
		TxHold:          time.Second,
		Evaluation:      10 * time.Second,
		Ingestion:       30 * time.Second,
		SummaryInterval: 15 * time.Minute,
	}
}

type syncBuffer struct {
	mu  sync.Mutex
	buf strings.Builder
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func (b *syncBuffer) Records(t *testing.T) []map[string]any {
	t.Helper()
	raw := strings.TrimSpace(b.String())
	if raw == "" {
		return nil
	}
	var out []map[string]any
	for _, line := range strings.Split(raw, "\n") {
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("invalid log line %q: %v", line, err)
		}
		out = append(out, record)
	}
	return out
}

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 12, 21, 10, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

type fakeCPUReader struct {
	mu    sync.Mutex
	value time.Duration
	err   error
}

func (r *fakeCPUReader) Read() (time.Duration, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.value, r.err
}

func (r *fakeCPUReader) Set(value time.Duration, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.value = value
	r.err = err
}

type fakeStats struct {
	mu    sync.Mutex
	stats sql.DBStats
}

func (s *fakeStats) Stats() sql.DBStats {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stats
}

func (s *fakeStats) Set(stats sql.DBStats) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stats = stats
}

type fakeTicker struct {
	ch      chan time.Time
	stopped chan struct{}
	once    sync.Once
}

func newFakeTicker() *fakeTicker {
	return &fakeTicker{ch: make(chan time.Time), stopped: make(chan struct{})}
}

func (t *fakeTicker) C() <-chan time.Time { return t.ch }
func (t *fakeTicker) Stop()               { t.once.Do(func() { close(t.stopped) }) }
func (t *fakeTicker) isStopped() bool {
	select {
	case <-t.stopped:
		return true
	default:
		return false
	}
}

type testEnv struct {
	t       *testing.T
	ctx     context.Context
	cancel  context.CancelFunc
	clock   *fakeClock
	reader  *fakeCPUReader
	stats   *fakeStats
	buf     *syncBuffer
	log     *slog.Logger
	factory TickerFactory
	mon     *monitor
}

func newTestEnv(t *testing.T, cfg config.PerformanceConfig) *testEnv {
	t.Helper()
	serviceCtx, cancel := context.WithCancel(context.Background())
	buf := &syncBuffer{}
	log, err := logging.New(buf, "info")
	if err != nil {
		t.Fatalf("logging.New: %v", err)
	}
	ctx := logging.WithLogger(serviceCtx, log)
	clock := newFakeClock()
	reader := &fakeCPUReader{}
	stats := &fakeStats{}
	factory := func(time.Duration) Ticker { return newFakeTicker() }
	mon := NewWithStats(ctx, stats.Stats, cfg, reader, clock, factory).(*monitor)
	return &testEnv{
		t: t, ctx: ctx, cancel: cancel, clock: clock, reader: reader,
		stats: stats, buf: buf, log: log, factory: factory, mon: mon,
	}
}

func (e *testEnv) stepAfter(d time.Duration) {
	e.clock.Advance(d)
	e.mon.step()
}

func (e *testEnv) records() []map[string]any {
	return e.buf.Records(e.t)
}

func (e *testEnv) recordsWithMsg(msg string) []map[string]any {
	var out []map[string]any
	for _, record := range e.records() {
		if record["msg"] == msg {
			out = append(out, record)
		}
	}
	return out
}

func (e *testEnv) requireSingle(msg string) map[string]any {
	e.t.Helper()
	got := e.recordsWithMsg(msg)
	if len(got) != 1 {
		e.t.Fatalf("%s records = %d, want 1; all=%v", msg, len(got), e.records())
	}
	return got[0]
}

func assertDegradationFields(t *testing.T, record map[string]any, signal string, level string, msg string) {
	t.Helper()
	if record["msg"] != msg {
		t.Fatalf("msg = %v, want %s", record["msg"], msg)
	}
	if record["level"] != level {
		t.Fatalf("level = %v, want %s", record["level"], level)
	}
	if record["component"] != "degradation" {
		t.Fatalf("component = %v, want degradation", record["component"])
	}
	if record["signal"] != signal {
		t.Fatalf("signal = %v, want %s", record["signal"], signal)
	}
	allowed := map[string]bool{
		"time": true, "level": true, "msg": true, "component": true,
		"signal": true, "window_count": true, "observed_ms": true,
		"peak_ms": true, "episode_ms": true,
	}
	for key := range record {
		if !allowed[key] {
			t.Fatalf("unexpected record field %q in %v", key, record)
		}
	}
}

func TestObserveIgnoresShutdownCancellationAndCountsCompletedWork(t *testing.T) {
	e := newTestEnv(t, testConfig())
	observer := e.mon.Observer()

	// One over window establishes streak 1.
	observer.Observe(SignalCommand, 3*time.Second, nil)
	e.stepAfter(10 * time.Second)
	if len(e.records()) != 0 {
		t.Fatalf("unexpected records after first window: %v", e.records())
	}

	// Expected shutdown cancellations contribute no sample and no streak change.
	e.cancel()
	if got := e.ctx.Err(); got == nil {
		t.Fatal("service context was not cancelled")
	}
	observer.Observe(SignalCommand, 9*time.Second, context.Canceled)
	observer.Observe(SignalCommand, 9*time.Second, fmt.Errorf("op: %w", context.Canceled))
	observer.Observe(SignalCommand, 9*time.Second, errors.Join(errors.New("cleanup"), context.Canceled))
	e.stepAfter(10 * time.Second) // empty window skipped, streak retained
	if len(e.records()) != 0 {
		t.Fatalf("cancellation records = %v, want none", e.records())
	}

	// A completed success concurrent with cancellation counts and opens after streak 2.
	observer.Observe(SignalCommand, 3*time.Second, nil)
	e.stepAfter(10 * time.Second)
	onset := e.requireSingle(logging.MsgDegradationOnset)
	assertDegradationFields(t, onset, "command", "WARN", logging.MsgDegradationOnset)
	if onset["window_count"] != float64(2) {
		t.Fatalf("onset window_count = %v, want 2", onset["window_count"])
	}
}

func TestObserveCountsHandledFailuresAndOperationLocalDeadlines(t *testing.T) {
	cases := []struct {
		name string
		err  error
	}{
		{"handled failure", errors.New("handled")},
		{"operation-local deadline", context.DeadlineExceeded},
		{"wrapped local cancellation", fmt.Errorf("op: %w", context.Canceled)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := newTestEnv(t, testConfig())
			observer := e.mon.Observer()
			observer.Observe(SignalCommand, 3*time.Second, tc.err)
			e.stepAfter(10 * time.Second)
			observer.Observe(SignalCommand, 3*time.Second, tc.err)
			e.stepAfter(10 * time.Second)
			onset := e.requireSingle(logging.MsgDegradationOnset)
			assertDegradationFields(t, onset, "command", "WARN", logging.MsgDegradationOnset)
		})
	}
}

func TestCommandSignalBoundaryEmptyWindowAndRecovery(t *testing.T) {
	e := newTestEnv(t, testConfig())
	observer := e.mon.Observer()

	// Exactly at threshold is at-or-below.
	observer.Observe(SignalCommand, 2*time.Second, nil)
	e.stepAfter(10 * time.Second)
	if len(e.records()) != 0 {
		t.Fatalf("unexpected records at threshold: %v", e.records())
	}

	// One over window, then an empty window retains the streak.
	observer.Observe(SignalCommand, 3*time.Second, nil)
	e.stepAfter(10 * time.Second)
	// Empty tick.
	e.stepAfter(10 * time.Second)
	if len(e.records()) != 0 {
		t.Fatalf("single spike opened episode: %v", e.records())
	}

	// Second consecutive classified over window opens exactly one onset.
	observer.Observe(SignalCommand, 3*time.Second, nil)
	e.stepAfter(10 * time.Second)
	onset := e.requireSingle(logging.MsgDegradationOnset)
	assertDegradationFields(t, onset, "command", "WARN", logging.MsgDegradationOnset)
	if onset["window_count"] != float64(2) {
		t.Fatalf("onset window_count = %v, want 2", onset["window_count"])
	}
	if onset["observed_ms"] != float64(3000) || onset["peak_ms"] != float64(3000) {
		t.Fatalf("onset durations = %v", onset)
	}

	// Further over windows while degraded emit no per-window record.
	observer.Observe(SignalCommand, 4*time.Second, nil)
	e.stepAfter(10 * time.Second)
	if len(e.records()) != 1 {
		t.Fatalf("per-window record emitted while degraded: %v", e.records())
	}

	// One at-or-below window is not enough; exact threshold counts at-or-below.
	observer.Observe(SignalCommand, 2*time.Second, nil)
	e.stepAfter(10 * time.Second)
	if len(e.recordsWithMsg(logging.MsgDegradationRecovery)) != 0 {
		t.Fatal("recovered after one under window")
	}
	observer.Observe(SignalCommand, time.Second, nil)
	e.stepAfter(10 * time.Second)
	recovery := e.requireSingle(logging.MsgDegradationRecovery)
	assertDegradationFields(t, recovery, "command", "INFO", logging.MsgDegradationRecovery)
	if recovery["episode_ms"] != float64(30000) {
		t.Fatalf("episode_ms = %v, want 30000", recovery["episode_ms"])
	}
	if recovery["peak_ms"] != float64(4000) {
		t.Fatalf("peak_ms = %v, want 4000", recovery["peak_ms"])
	}
	if len(e.records()) != 2 {
		t.Fatalf("records = %d, want onset+recovery only", len(e.records()))
	}

	// Re-entry after recovery requires a fresh two-window streak.
	observer.Observe(SignalCommand, 3*time.Second, nil)
	e.stepAfter(10 * time.Second)
	if len(e.recordsWithMsg(logging.MsgDegradationOnset)) != 1 {
		t.Fatal("re-entered after one window")
	}
	observer.Observe(SignalCommand, 3*time.Second, nil)
	e.stepAfter(10 * time.Second)
	if len(e.recordsWithMsg(logging.MsgDegradationOnset)) != 2 {
		t.Fatalf("re-entry onset count = %d, want 2", len(e.recordsWithMsg(logging.MsgDegradationOnset)))
	}
}

func TestSummaryCadenceRequiresNewOverWindows(t *testing.T) {
	cfg := testConfig()
	cfg.Command = 2 * time.Second
	cfg.SummaryInterval = 30 * time.Second
	e := newTestEnv(t, cfg)
	observer := e.mon.Observer()

	// Open episode at t=20s.
	observer.Observe(SignalCommand, 3*time.Second, nil)
	e.stepAfter(10 * time.Second)
	observer.Observe(SignalCommand, 3*time.Second, nil)
	e.stepAfter(10 * time.Second)
	e.requireSingle(logging.MsgDegradationOnset)

	// New over window (peak 4s), then two empty windows to reach 30s.
	observer.Observe(SignalCommand, 4*time.Second, nil)
	e.stepAfter(10 * time.Second)
	e.stepAfter(10 * time.Second)
	e.stepAfter(10 * time.Second)
	summary := e.requireSingle(logging.MsgDegradationSummary)
	assertDegradationFields(t, summary, "command", "WARN", logging.MsgDegradationSummary)
	if summary["window_count"] != float64(1) || summary["peak_ms"] != float64(4000) {
		t.Fatalf("first summary = %v", summary)
	}
	if summary["episode_ms"] != float64(30000) {
		t.Fatalf("first summary episode_ms = %v, want 30000", summary["episode_ms"])
	}

	// A full interval with no new over windows emits nothing.
	e.stepAfter(10 * time.Second)
	e.stepAfter(10 * time.Second)
	e.stepAfter(10 * time.Second)
	if len(e.recordsWithMsg(logging.MsgDegradationSummary)) != 1 {
		t.Fatalf("summary emitted without new over windows: %v", e.records())
	}

	// New over window, then another interval emits one aggregate.
	observer.Observe(SignalCommand, 5*time.Second, nil)
	e.stepAfter(10 * time.Second)
	e.stepAfter(10 * time.Second)
	e.stepAfter(10 * time.Second)
	summaries := e.recordsWithMsg(logging.MsgDegradationSummary)
	if len(summaries) != 2 {
		t.Fatalf("summaries = %d, want 2; records=%v", len(summaries), e.records())
	}
	second := summaries[1]
	assertDegradationFields(t, second, "command", "WARN", logging.MsgDegradationSummary)
	if second["window_count"] != float64(1) || second["peak_ms"] != float64(5000) {
		t.Fatalf("second summary = %v", second)
	}
	if second["episode_ms"] != float64(90000) {
		t.Fatalf("second summary episode_ms = %v, want 90000", second["episode_ms"])
	}

	// Two under windows recover once.
	observer.Observe(SignalCommand, time.Second, nil)
	e.stepAfter(10 * time.Second)
	observer.Observe(SignalCommand, time.Second, nil)
	e.stepAfter(10 * time.Second)
	recovery := e.requireSingle(logging.MsgDegradationRecovery)
	assertDegradationFields(t, recovery, "command", "INFO", logging.MsgDegradationRecovery)
	if recovery["peak_ms"] != float64(5000) {
		t.Fatalf("recovery peak_ms = %v, want 5000", recovery["peak_ms"])
	}
}

func TestSignalsAreIndependent(t *testing.T) {
	e := newTestEnv(t, testConfig())
	observer := e.mon.Observer()

	for range 2 {
		observer.Observe(SignalCommand, 3*time.Second, nil)
		observer.Observe(SignalEvaluation, 11*time.Second, nil)
		e.stepAfter(10 * time.Second)
	}
	onsets := e.recordsWithMsg(logging.MsgDegradationOnset)
	if len(onsets) != 2 {
		t.Fatalf("onsets = %d, want 2; records=%v", len(onsets), e.records())
	}
	seen := map[string]bool{}
	for _, record := range onsets {
		signal, _ := record["signal"].(string)
		seen[signal] = true
	}
	if !seen["command"] || !seen["evaluation"] {
		t.Fatalf("onset signals = %v", seen)
	}

	// Recover command only; evaluation stays degraded.
	for range 2 {
		observer.Observe(SignalCommand, time.Second, nil)
		observer.Observe(SignalEvaluation, 11*time.Second, nil)
		e.stepAfter(10 * time.Second)
	}
	recoveries := e.recordsWithMsg(logging.MsgDegradationRecovery)
	if len(recoveries) != 1 || recoveries[0]["signal"] != "command" {
		t.Fatalf("recoveries = %v, want only command", recoveries)
	}
	if len(e.recordsWithMsg(logging.MsgDegradationOnset)) != 2 {
		t.Fatal("unexpected re-entry onset")
	}
}

func TestPoolWaitBoundaryZeroNegativeAndRecovery(t *testing.T) {
	cfg := testConfig()
	cfg.PoolWait = 500 * time.Millisecond
	e := newTestEnv(t, cfg)

	// t=10s: first sample establishes baseline.
	e.stats.Set(sql.DBStats{WaitCount: 0, WaitDuration: 0})
	e.stepAfter(10 * time.Second)

	// WaitCount-only changes are ignored (zero WaitDuration delta).
	e.stats.Set(sql.DBStats{WaitCount: 100, WaitDuration: 0})
	e.stepAfter(10 * time.Second)
	e.stats.Set(sql.DBStats{WaitCount: 200, WaitDuration: 0})
	e.stepAfter(10 * time.Second)
	if len(e.records()) != 0 {
		t.Fatalf("WaitCount changes produced records: %v", e.records())
	}

	// Exactly threshold delta is at-or-below.
	e.stats.Set(sql.DBStats{WaitCount: 201, WaitDuration: 500 * time.Millisecond})
	e.stepAfter(10 * time.Second)
	// Two consecutive positive over-threshold deltas open.
	e.stats.Set(sql.DBStats{WaitCount: 202, WaitDuration: 1001 * time.Millisecond})
	e.stepAfter(10 * time.Second)
	e.stats.Set(sql.DBStats{WaitCount: 203, WaitDuration: 1502 * time.Millisecond})
	e.stepAfter(10 * time.Second)
	onset := e.requireSingle(logging.MsgDegradationOnset)
	assertDegradationFields(t, onset, "pool_wait", "WARN", logging.MsgDegradationOnset)
	if onset["window_count"] != float64(2) || onset["peak_ms"] != float64(501) {
		t.Fatalf("pool onset = %v", onset)
	}

	// Zero delta is no evidence and never recovers.
	e.stats.Set(sql.DBStats{WaitCount: 10000, WaitDuration: 1502 * time.Millisecond})
	e.stepAfter(10 * time.Second)
	if len(e.recordsWithMsg(logging.MsgDegradationRecovery)) != 0 {
		t.Fatal("zero delta recovered incident")
	}

	// Negative/reset delta is no evidence and does not recover.
	e.stats.Set(sql.DBStats{WaitCount: 1, WaitDuration: 100 * time.Millisecond})
	e.stepAfter(10 * time.Second)
	if len(e.recordsWithMsg(logging.MsgDegradationRecovery)) != 0 {
		t.Fatal("negative delta recovered incident")
	}

	// Two positive at-or-below deltas recover once.
	e.stats.Set(sql.DBStats{WaitCount: 2, WaitDuration: 500 * time.Millisecond})
	e.stepAfter(10 * time.Second)
	e.stats.Set(sql.DBStats{WaitCount: 3, WaitDuration: 900 * time.Millisecond})
	e.stepAfter(10 * time.Second)
	recovery := e.requireSingle(logging.MsgDegradationRecovery)
	assertDegradationFields(t, recovery, "pool_wait", "INFO", logging.MsgDegradationRecovery)
	if recovery["episode_ms"] != float64(40000) || recovery["peak_ms"] != float64(501) {
		t.Fatalf("pool recovery = %v", recovery)
	}
}

func TestCPUSustainedEpisodeAndSymmetricRecovery(t *testing.T) {
	cfg := testConfig()
	cfg.CPUPercent = 80
	e := newTestEnv(t, cfg)

	// t=10s: baseline sample, no classification.
	var cpu time.Duration
	e.reader.Set(cpu, nil)
	e.stepAfter(10 * time.Second)
	if len(e.records()) != 0 {
		t.Fatalf("baseline emitted records: %v", e.records())
	}

	// Six valid windows at 90% of one core (9s CPU per 10s wall).
	for range 5 {
		cpu += 9 * time.Second
		e.reader.Set(cpu, nil)
		e.stepAfter(10 * time.Second)
	}
	if len(e.records()) != 0 {
		t.Fatalf("opened before six windows: %v", e.records())
	}
	cpu += 9 * time.Second
	e.reader.Set(cpu, nil)
	e.stepAfter(10 * time.Second)
	onset := e.requireSingle(logging.MsgDegradationOnset)
	assertDegradationFields(t, onset, "cpu", "WARN", logging.MsgDegradationOnset)
	if onset["window_count"] != float64(6) {
		t.Fatalf("cpu onset window_count = %v, want 6", onset["window_count"])
	}

	// Exactly 80% is at-or-below; five such windows do not recover.
	for range 5 {
		cpu += 8 * time.Second
		e.reader.Set(cpu, nil)
		e.stepAfter(10 * time.Second)
	}
	if len(e.recordsWithMsg(logging.MsgDegradationRecovery)) != 0 {
		t.Fatal("recovered before six at-or-below windows")
	}
	cpu += 8 * time.Second
	e.reader.Set(cpu, nil)
	e.stepAfter(10 * time.Second)
	recovery := e.requireSingle(logging.MsgDegradationRecovery)
	assertDegradationFields(t, recovery, "cpu", "INFO", logging.MsgDegradationRecovery)
	if recovery["episode_ms"] != float64(60000) {
		t.Fatalf("cpu recovery episode_ms = %v, want 60000", recovery["episode_ms"])
	}
	if len(e.records()) != 2 {
		t.Fatalf("records = %d, want onset+recovery", len(e.records()))
	}
}

func TestCPUBoundaryStrictAndInvalidSamplesResetStreak(t *testing.T) {
	t.Run("exactly threshold is at-or-below", func(t *testing.T) {
		e := newTestEnv(t, testConfig())
		var cpu time.Duration
		e.reader.Set(cpu, nil)
		e.stepAfter(10 * time.Second)
		for range 7 {
			cpu += 8 * time.Second // exactly 80% per 10s window
			e.reader.Set(cpu, nil)
			e.stepAfter(10 * time.Second)
		}
		if len(e.records()) != 0 {
			t.Fatalf("exact threshold opened episode: %v", e.records())
		}
	})

	t.Run("missing sample resets streak and rebaselines", func(t *testing.T) {
		e := newTestEnv(t, testConfig())
		var cpu time.Duration
		e.reader.Set(cpu, nil)
		e.stepAfter(10 * time.Second)

		// Five over windows, then one unsupported/unreadable sample resets.
		for range 5 {
			cpu += 9 * time.Second
			e.reader.Set(cpu, nil)
			e.stepAfter(10 * time.Second)
		}
		e.reader.Set(cpu, ErrCPUSignalUnsupported)
		e.stepAfter(10 * time.Second)
		if len(e.records()) != 0 {
			t.Fatalf("missing sample emitted: %v", e.records())
		}

		// Next valid sample establishes baseline; five over windows still do not open.
		e.reader.Set(cpu, nil)
		e.stepAfter(10 * time.Second)
		for range 5 {
			cpu += 9 * time.Second
			e.reader.Set(cpu, nil)
			e.stepAfter(10 * time.Second)
		}
		if len(e.records()) != 0 {
			t.Fatalf("opened before six valid windows after reset: %v", e.records())
		}
		cpu += 9 * time.Second
		e.reader.Set(cpu, nil)
		e.stepAfter(10 * time.Second)
		e.requireSingle(logging.MsgDegradationOnset)
	})

	t.Run("negative delta resets streak", func(t *testing.T) {
		e := newTestEnv(t, testConfig())
		var cpu time.Duration
		e.reader.Set(cpu, nil)
		e.stepAfter(10 * time.Second)
		for range 5 {
			cpu += 9 * time.Second
			e.reader.Set(cpu, nil)
			e.stepAfter(10 * time.Second)
		}
		cpu -= time.Second // negative delta
		e.reader.Set(cpu, nil)
		e.stepAfter(10 * time.Second)
		for range 5 {
			cpu += 9 * time.Second
			e.reader.Set(cpu, nil)
			e.stepAfter(10 * time.Second)
		}
		if len(e.records()) != 0 {
			t.Fatalf("negative delta did not reset streak: %v", e.records())
		}
		cpu += 9 * time.Second
		e.reader.Set(cpu, nil)
		e.stepAfter(10 * time.Second)
		e.requireSingle(logging.MsgDegradationOnset)
	})

	t.Run("nonpositive wall resets streak", func(t *testing.T) {
		e := newTestEnv(t, testConfig())
		var cpu time.Duration
		e.reader.Set(cpu, nil)
		e.stepAfter(10 * time.Second)
		for range 5 {
			cpu += 9 * time.Second
			e.reader.Set(cpu, nil)
			e.stepAfter(10 * time.Second)
		}
		cpu += 9 * time.Second
		e.reader.Set(cpu, nil)
		e.mon.step() // same clock time, zero wall delta
		for range 5 {
			cpu += 9 * time.Second
			e.reader.Set(cpu, nil)
			e.stepAfter(10 * time.Second)
		}
		if len(e.records()) != 0 {
			t.Fatalf("nonpositive wall did not reset streak: %v", e.records())
		}
		cpu += 9 * time.Second
		e.reader.Set(cpu, nil)
		e.stepAfter(10 * time.Second)
		e.requireSingle(logging.MsgDegradationOnset)
	})
}

func TestCPURequiresSixtySecondsCumulativeWall(t *testing.T) {
	cfg := testConfig()
	cfg.CPUPercent = 80
	e := newTestEnv(t, cfg)
	var cpu time.Duration
	e.reader.Set(cpu, nil)
	e.stepAfter(5 * time.Second) // baseline

	// 11 over windows at 5s each = 55s: count reached 6 but wall < 60s.
	for range 11 {
		cpu += 4500 * time.Millisecond
		e.reader.Set(cpu, nil)
		e.stepAfter(5 * time.Second)
	}
	if len(e.records()) != 0 {
		t.Fatalf("opened before 60s cumulative wall: %v", e.records())
	}
	cpu += 4500 * time.Millisecond
	e.reader.Set(cpu, nil)
	e.stepAfter(5 * time.Second)
	e.requireSingle(logging.MsgDegradationOnset)

	// Symmetric recovery needs 12 at-or-below windows at 5s each.
	for range 11 {
		cpu += 4 * time.Second // exactly 80% of 5s
		e.reader.Set(cpu, nil)
		e.stepAfter(5 * time.Second)
	}
	if len(e.recordsWithMsg(logging.MsgDegradationRecovery)) != 0 {
		t.Fatal("cpu recovered before 60s cumulative wall")
	}
	cpu += 4 * time.Second
	e.reader.Set(cpu, nil)
	e.stepAfter(5 * time.Second)
	e.requireSingle(logging.MsgDegradationRecovery)
}

func TestCPUSummaryCadence(t *testing.T) {
	cfg := testConfig()
	cfg.SummaryInterval = 30 * time.Second
	e := newTestEnv(t, cfg)
	var cpu time.Duration
	e.reader.Set(cpu, nil)
	e.stepAfter(10 * time.Second) // baseline

	for range 6 {
		cpu += 9 * time.Second
		e.reader.Set(cpu, nil)
		e.stepAfter(10 * time.Second)
	}
	e.requireSingle(logging.MsgDegradationOnset)

	// Three over windows -> one summary at 30s.
	for range 3 {
		cpu += 9 * time.Second
		e.reader.Set(cpu, nil)
		e.stepAfter(10 * time.Second)
	}
	summary := e.requireSingle(logging.MsgDegradationSummary)
	assertDegradationFields(t, summary, "cpu", "WARN", logging.MsgDegradationSummary)
	if summary["window_count"] != float64(3) || summary["episode_ms"] != float64(30000) {
		t.Fatalf("cpu summary = %v", summary)
	}

	// Three under windows (below recovery threshold) with no new over windows
	// complete another interval without emitting.
	for range 3 {
		cpu += 8 * time.Second
		e.reader.Set(cpu, nil)
		e.stepAfter(10 * time.Second)
	}
	if len(e.recordsWithMsg(logging.MsgDegradationSummary)) != 1 {
		t.Fatalf("cpu summary emitted without new over windows: %v", e.records())
	}
	if len(e.recordsWithMsg(logging.MsgDegradationRecovery)) != 0 {
		t.Fatal("cpu recovered too early")
	}
}

func TestAtomicObserveMaxAndSingleSwapUnderConcurrency(t *testing.T) {
	cfg := testConfig()
	cfg.Command = time.Second
	e := newTestEnv(t, cfg)
	observer := e.mon.Observer()

	// Window 1: concurrent observations including the maximum 1234ms.
	var wg sync.WaitGroup
	for i := 1; i <= 100; i++ {
		wg.Add(1)
		go func(ms int) {
			defer wg.Done()
			observer.Observe(SignalCommand, time.Duration(ms)*time.Millisecond, nil)
		}(i)
	}
	wg.Wait()
	observer.Observe(SignalCommand, 1234*time.Millisecond, nil)
	e.stepAfter(10 * time.Second)
	if got := e.mon.command.Load(); got != 0 {
		t.Fatalf("command slot after tick = %d, want 0", got)
	}

	// Window 2: another concurrent wave including the maximum 2345ms opens
	// the episode with the exact concurrent maximum.
	for i := 1; i <= 100; i++ {
		wg.Add(1)
		go func(ms int) {
			defer wg.Done()
			observer.Observe(SignalCommand, time.Duration(ms)*time.Millisecond, nil)
		}(i * 10)
	}
	wg.Wait()
	observer.Observe(SignalCommand, 2345*time.Millisecond, nil)
	e.stepAfter(10 * time.Second)
	onset := e.requireSingle(logging.MsgDegradationOnset)
	assertDegradationFields(t, onset, "command", "WARN", logging.MsgDegradationOnset)
	if onset["peak_ms"] != float64(2345) || onset["observed_ms"] != float64(2345) {
		t.Fatalf("onset peak = %v, want 2345", onset)
	}
	if e.mon.command.Load() != 0 {
		t.Fatal("command slot was not swapped once")
	}
}

func TestConcurrentObserveAndSwapDoesNotDoubleCountOrLoseMaximum(t *testing.T) {
	cfg := testConfig()
	cfg.Command = 100 * time.Millisecond
	e := newTestEnv(t, cfg)
	observer := e.mon.Observer()
	// Establish an incident.
	for range 2 {
		observer.Observe(SignalCommand, 500*time.Millisecond, nil)
		e.stepAfter(10 * time.Second)
	}
	e.requireSingle(logging.MsgDegradationOnset)

	var wg sync.WaitGroup
	stop := make(chan struct{})
	stepperDone := make(chan struct{})
	// Concurrent sampler ticks.
	go func() {
		defer close(stepperDone)
		for {
			select {
			case <-stop:
				return
			default:
				e.stepAfter(10 * time.Second)
			}
		}
	}()
	// Concurrent observers including the global maximum 900ms.
	for g := range 16 {
		wg.Add(1)
		go func(base int) {
			defer wg.Done()
			for i := range 200 {
				ms := 200 + (base+i)%400
				observer.Observe(SignalCommand, time.Duration(ms)*time.Millisecond, nil)
			}
		}(g)
	}
	wg.Wait()
	close(stop)
	<-stepperDone
	observer.Observe(SignalCommand, 900*time.Millisecond, nil)
	e.stepAfter(10 * time.Second)
	// Recover so the episode peak can be inspected.
	for range 2 {
		observer.Observe(SignalCommand, 50*time.Millisecond, nil)
		e.stepAfter(10 * time.Second)
	}
	recovery := e.requireSingle(logging.MsgDegradationRecovery)
	if recovery["peak_ms"] != float64(900) {
		t.Fatalf("recovery peak_ms = %v, want 900", recovery["peak_ms"])
	}
}

func TestSinkFailureDoesNotBlockOrPanicSampler(t *testing.T) {
	// A handler that panics on every write; the monitor must isolate it.
	panics := &panickingHandler{}
	log := slog.New(panics)
	serviceCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx := logging.WithLogger(serviceCtx, log)
	clock := newFakeClock()
	reader := &fakeCPUReader{}
	stats := &fakeStats{}
	factory := func(time.Duration) Ticker { return newFakeTicker() }
	mon := NewWithStats(ctx, stats.Stats, testConfig(), reader, clock, factory).(*monitor)
	observer := mon.Observer()

	observer.Observe(SignalCommand, 3*time.Second, nil)
	clock.Advance(10 * time.Second)
	mon.step()
	observer.Observe(SignalCommand, 3*time.Second, nil)
	clock.Advance(10 * time.Second)
	mon.step() // onset emitted through panicking handler, must be contained
	if got := panics.calls(); got == 0 {
		t.Fatal("handler was never called")
	}
	// State machine still progressed: two under windows recover.
	observer.Observe(SignalCommand, time.Second, nil)
	clock.Advance(10 * time.Second)
	mon.step()
	observer.Observe(SignalCommand, time.Second, nil)
	clock.Advance(10 * time.Second)
	mon.step()
}

func TestObserveShutdownClassificationForEveryOperationSignal(t *testing.T) {
	signals := []struct {
		signal Signal
		over   time.Duration
	}{
		{SignalCommand, 3 * time.Second},
		{SignalTxHold, 2 * time.Second},
		{SignalEvaluation, 11 * time.Second},
		{SignalIngestion, 31 * time.Second},
	}
	for _, tc := range signals {
		t.Run(string(tc.signal)+"_shutdown", func(t *testing.T) {
			e := newTestEnv(t, testConfig())
			observer := e.mon.Observer()
			observer.Observe(tc.signal, tc.over, nil)
			e.stepAfter(10 * time.Second)

			// Service shutdown cancellation contributes no sample or streak change.
			e.cancel()
			observer.Observe(tc.signal, tc.over*2, context.Canceled)
			e.stepAfter(10 * time.Second)
			if len(e.records()) != 0 {
				t.Fatalf("shutdown cancellation changed state: %v", e.records())
			}

			// A completed success concurrent with cancellation counts.
			observer.Observe(tc.signal, tc.over, nil)
			e.stepAfter(10 * time.Second)
			onset := e.requireSingle(logging.MsgDegradationOnset)
			assertDegradationFields(t, onset, string(tc.signal), "WARN", logging.MsgDegradationOnset)
		})
		t.Run(string(tc.signal)+"_handled_failure_and_local_deadline", func(t *testing.T) {
			e := newTestEnv(t, testConfig())
			observer := e.mon.Observer()
			observer.Observe(tc.signal, tc.over, errors.New("handled"))
			e.stepAfter(10 * time.Second)
			observer.Observe(tc.signal, tc.over, context.DeadlineExceeded)
			e.stepAfter(10 * time.Second)
			onset := e.requireSingle(logging.MsgDegradationOnset)
			assertDegradationFields(t, onset, string(tc.signal), "WARN", logging.MsgDegradationOnset)
		})
	}
}

func TestCPUMultiCoreRateOpens(t *testing.T) {
	cfg := testConfig()
	cfg.CPUPercent = 80
	e := newTestEnv(t, cfg)
	var cpu time.Duration
	e.reader.Set(cpu, nil)
	e.stepAfter(10 * time.Second) // baseline
	for range 6 {
		cpu += 18 * time.Second // 180% of one core over 10s
		e.reader.Set(cpu, nil)
		e.stepAfter(10 * time.Second)
	}
	onset := e.requireSingle(logging.MsgDegradationOnset)
	assertDegradationFields(t, onset, "cpu", "WARN", logging.MsgDegradationOnset)
}

func TestPoolWaitSummaryCadence(t *testing.T) {
	cfg := testConfig()
	cfg.SummaryInterval = 30 * time.Second
	e := newTestEnv(t, cfg)
	e.stats.Set(sql.DBStats{})
	e.stepAfter(10 * time.Second) // baseline
	e.stats.Set(sql.DBStats{WaitDuration: 501 * time.Millisecond})
	e.stepAfter(10 * time.Second) // over 1
	e.stats.Set(sql.DBStats{WaitDuration: 1002 * time.Millisecond})
	e.stepAfter(10 * time.Second) // over 2 -> onset
	e.requireSingle(logging.MsgDegradationOnset)
	e.stats.Set(sql.DBStats{WaitDuration: 1503 * time.Millisecond})
	e.stepAfter(10 * time.Second) // new over window
	e.stepAfter(10 * time.Second) // zero delta, no evidence
	e.stepAfter(10 * time.Second) // summary interval elapsed
	summary := e.requireSingle(logging.MsgDegradationSummary)
	assertDegradationFields(t, summary, "pool_wait", "WARN", logging.MsgDegradationSummary)
	if summary["window_count"] != float64(1) || summary["peak_ms"] != float64(501) || summary["episode_ms"] != float64(30000) {
		t.Fatalf("pool summary = %v", summary)
	}
}

type panickingHandler struct {
	mu sync.Mutex
	n  int
}

func (h *panickingHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *panickingHandler) Handle(context.Context, slog.Record) error {
	h.mu.Lock()
	h.n++
	h.mu.Unlock()
	panic("sink failed")
}
func (h *panickingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *panickingHandler) WithGroup(string) slog.Handler      { return h }
func (h *panickingHandler) calls() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.n
}
