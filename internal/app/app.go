package app

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/config"
	"energy-mk/internal/store"
)

// App is the composed service: the serving pipeline, the administration
// console, and the database both share. New owns the database; the caller must
// call Close once the process stops serving.
type App struct {
	Pipeline *Pipeline
	Admin    http.Handler

	db *sql.DB
}

// New opens and migrates the database, then wires the pipeline and the console
// against that single database handle. A failure while composing either
// surface closes the database before returning.
func New(ctx context.Context, cfg config.Config, logger *slog.Logger) (*App, error) {
	db, err := store.Open(ctx, cfg.DBPath, store.WithLogger(logger))
	if err != nil {
		return nil, fmt.Errorf("app: open database: %w", err)
	}

	now := clock.SystemClock{}
	httpClient := &http.Client{Timeout: 30 * time.Second}
	dispatchLock := &sync.Mutex{}

	pipeline, err := NewPipeline(ctx, PipelineDeps{
		DispatchLock: dispatchLock,
		Config:     cfg,
		DB:         db,
		Clock:      now,
		HTTPClient: httpClient,
		Logger:     logger,
	})
	if err != nil {
		return nil, closeOnFailure(db, fmt.Errorf("app: build pipeline: %w", err))
	}

	admin, err := NewConsole(ctx, ConsoleDeps{
		DispatchLock: dispatchLock,
		Config:       cfg,
		DB:           db,
		Clock:        now,
		HTTPClient:   httpClient,
		Refresh:      &pipelineRefresh{runner: pipeline},
		RefreshAudit: &consoleRefreshAudit{db: db},
	})
	if err != nil {
		closeErr := pipeline.Close()
		return nil, closeOnFailure(db, errors.Join(fmt.Errorf("app: build console: %w", err), closeErr))
	}

	return &App{Pipeline: pipeline, Admin: admin, db: db}, nil
}

// DB returns the database the application opened and migrated. The App retains
// ownership; callers borrow the handle for scheduler leases and readiness
// probes and must not close it.
func (a *App) DB() *sql.DB {
	if a == nil {
		return nil
	}
	return a.db
}

// Close stops the pipeline and closes the database. It is safe to call more
// than once.
func (a *App) Close() error {
	if a == nil {
		return nil
	}
	var errs []error
	if a.Pipeline != nil {
		if err := a.Pipeline.Close(); err != nil {
			errs = append(errs, fmt.Errorf("app: close pipeline: %w", err))
		}
		a.Pipeline = nil
	}
	if a.db != nil {
		if err := a.db.Close(); err != nil {
			errs = append(errs, fmt.Errorf("app: close database: %w", err))
		}
		a.db = nil
	}
	return errors.Join(errs...)
}

// closeOnFailure joins a composition failure with the result of closing the
// already-opened database, so a failed startup never leaks a connection.
func closeOnFailure(db *sql.DB, cause error) error {
	if err := db.Close(); err != nil {
		return errors.Join(cause, fmt.Errorf("app: close database after startup failure: %w", err))
	}
	return cause
}
