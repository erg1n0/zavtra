package degradation

import (
	"context"
	"database/sql"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"energy-mk/internal/config"
	"energy-mk/internal/logging"
)

func TestRunUsesInjectedTickerAndStopsOnCancellation(t *testing.T) {
	serviceCtx, cancelService := context.WithCancel(context.Background())
	defer cancelService()
	buf := &syncBuffer{}
	log, err := logging.New(buf, "info")
	if err != nil {
		t.Fatalf("logging.New: %v", err)
	}
	ctx := logging.WithLogger(serviceCtx, log)
	clock := newFakeClock()
	reader := &fakeCPUReader{}
	stats := &fakeStats{}
	created := make(chan *fakeTicker, 1)
	var gotDuration atomic.Int64
	factory := func(d time.Duration) Ticker {
		gotDuration.Store(int64(d))
		ticker := newFakeTicker()
		created <- ticker
		return ticker
	}
	mon := NewWithStats(ctx, stats.Stats, testConfig(), reader, clock, factory).(*monitor)

	runCtx, cancelRun := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		mon.Run(runCtx)
		close(done)
	}()

	var ticker *fakeTicker
	select {
	case ticker = <-created:
	case <-done:
		t.Fatal("Run exited before creating ticker")
	}
	if got := time.Duration(gotDuration.Load()); got != 10*time.Second {
		t.Fatalf("ticker duration = %v, want 10s", got)
	}

	// A service-context cancellation alone does not stop the sampler lifetime.
	cancelService()
	clock.Advance(10 * time.Second)
	ticker.ch <- time.Time{}
	// Send a second tick; on the unbuffered channel this returns only after the
	// first tick has been processed and Run is selecting again.
	clock.Advance(10 * time.Second)
	ticker.ch <- time.Time{}
	// Now cancel the sampler lifetime and join it.
	cancelRun()
	<-done
	if !ticker.isStopped() {
		t.Fatal("ticker was not stopped when Run exited")
	}
}

func TestRunRecoversPanicWithOneMonitorError(t *testing.T) {
	serviceCtx, cancelService := context.WithCancel(context.Background())
	defer cancelService()
	buf := &syncBuffer{}
	log, err := logging.New(buf, "info")
	if err != nil {
		t.Fatalf("logging.New: %v", err)
	}
	ctx := logging.WithLogger(serviceCtx, log)
	clock := newFakeClock()
	reader := &fakeCPUReader{}
	stats := func() sql.DBStats { panic("stats exploded") }
	created := make(chan *fakeTicker, 1)
	factory := func(time.Duration) Ticker {
		ticker := newFakeTicker()
		created <- ticker
		return ticker
	}
	mon := NewWithStats(ctx, stats, testConfig(), reader, clock, factory).(*monitor)

	runCtx, cancelRun := context.WithCancel(context.Background())
	defer cancelRun()
	done := make(chan struct{})
	go func() {
		mon.Run(runCtx)
		close(done)
	}()
	ticker := <-created
	clock.Advance(10 * time.Second)
	ticker.ch <- time.Time{}
	<-done
	if !ticker.isStopped() {
		t.Fatal("ticker was not stopped after recovered panic")
	}
	records := buf.Records(t)
	if len(records) != 1 {
		t.Fatalf("records = %v, want exactly one monitor error", records)
	}
	record := records[0]
	if record["msg"] != logging.MsgDegradationMonitorError || record["level"] != "ERROR" {
		t.Fatalf("monitor error record = %v", record)
	}
	if record["component"] != "degradation" {
		t.Fatalf("component = %v, want degradation", record["component"])
	}
}

func TestRunSamplesTicksThroughOneSampler(t *testing.T) {
	serviceCtx, cancelService := context.WithCancel(context.Background())
	defer cancelService()
	buf := &syncBuffer{}
	log, err := logging.New(buf, "info")
	if err != nil {
		t.Fatalf("logging.New: %v", err)
	}
	ctx := logging.WithLogger(serviceCtx, log)
	clock := newFakeClock()
	reader := &fakeCPUReader{}
	stats := &blockingStats{stats: sql.DBStats{}, called: make(chan struct{})}
	created := make(chan *fakeTicker, 1)
	factory := func(time.Duration) Ticker {
		ticker := newFakeTicker()
		created <- ticker
		return ticker
	}
	cfg := testConfig()
	cfg.Command = 2 * time.Second
	cfg.SummaryInterval = time.Hour
	mon := NewWithStats(ctx, stats.Stats, cfg, reader, clock, factory).(*monitor)
	observer := mon.Observer()

	runCtx, cancelRun := context.WithCancel(context.Background())
	defer cancelRun()
	done := make(chan struct{})
	go func() {
		mon.Run(runCtx)
		close(done)
	}()
	ticker := <-created

	// First window: over streak 1.
	observer.Observe(SignalCommand, 3*time.Second, nil)
	clock.Advance(10 * time.Second)
	ticker.ch <- time.Time{}
	<-stats.called

	// Second window: opens exactly one onset.
	observer.Observe(SignalCommand, 3*time.Second, nil)
	clock.Advance(10 * time.Second)
	ticker.ch <- time.Time{}
	<-stats.called

	cancelRun()
	<-done
	records := buf.Records(t)
	if len(records) != 1 {
		t.Fatalf("records = %v, want one onset", records)
	}
	if records[0]["msg"] != logging.MsgDegradationOnset || records[0]["signal"] != "command" {
		t.Fatalf("onset record = %v", records[0])
	}
}

type blockingStats struct {
	stats  sql.DBStats
	called chan struct{}
}

func (s *blockingStats) Stats() sql.DBStats {
	s.called <- struct{}{}
	return s.stats
}

func TestNewWithStatsDefaultsDoNotPanic(t *testing.T) {
	// New with a nil DB still constructs a monitor whose observer ignores
	// unsupported signals and whose Run can be joined.
	mon := New(context.Background(), nil, config.PerformanceConfig{
		CPUPercent:      80,
		Command:         time.Second,
		PoolWait:        time.Millisecond,
		TxHold:          time.Second,
		Evaluation:      time.Second,
		Ingestion:       time.Second,
		SummaryInterval: time.Minute,
	}, &fakeCPUReader{}, newFakeClock(), func(time.Duration) Ticker { return newFakeTicker() })
	if mon == nil || mon.Observer() == nil {
		t.Fatal("New returned nil monitor or observer")
	}
	mon.Observer().Observe(Signal("unknown"), time.Second, errors.New("ignored"))
}
