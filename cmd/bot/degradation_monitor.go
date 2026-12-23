package main

import (
	"context"
	"database/sql"
	"log/slog"
	"time"

	"energy-mk/internal/config"
	"energy-mk/internal/degradation"
	"energy-mk/internal/logging"
)

// wallClock adapts time.Now to the degradation sampler clock.
type wallClock struct{}

func (wallClock) Now() time.Time { return time.Now() }

// newDegradationMonitor builds the single context-owned degradation sampler.
// Tests replace it to inject clocks, tickers, readers and simulated failures.
var newDegradationMonitor = degradation.New

func constructDegradationMonitor(
	ctx context.Context,
	db *sql.DB,
	cfg config.PerformanceConfig,
	log *slog.Logger,
) (monitor degradation.Monitor, observer degradation.Observer) {
	ok := false
	defer func() {
		if recover() != nil || !ok {
			monitor, observer = nil, nil
			logDegradationStartupFailure(log)
		}
	}()
	monitor = newDegradationMonitor(ctx, db, cfg,
		degradation.NewCPUReader(),
		wallClock{},
		degradation.NewTicker,
	)
	if monitor == nil {
		return nil, nil
	}
	observer = monitor.Observer()
	ok = true
	return monitor, observer
}

// logDegradationStartupFailure records one bounded warning when the optional
// degradation monitor cannot be constructed. Monitoring is skipped without
// changing startup or readiness.
func logDegradationStartupFailure(log *slog.Logger) {
	logging.Emit(log, slog.LevelWarn, logging.MsgServiceFailed,
		logging.Component("bot"),
		logging.Stage("startup"),
		logging.Operation("open"),
		logging.ErrorClass("internal"),
	)
}
