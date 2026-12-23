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
	"energy-mk/internal/telegram"
)

// App is the composed service: the serving pipeline, the administration
// console, and the database both share. New owns the database; the caller must
// call Close once the process stops serving.
type App struct {
	Pipeline *Pipeline
	Admin    http.Handler

	db       *sql.DB
	readOnly *store.ReadOnlyDB
}

// openReadOnlyStore is the verified read-only opener. Tests replace it only to
// inject startup failures and observe handle closure.
var openReadOnlyStore = store.OpenReadOnly

// Option configures composition without changing the initialized deployment
// contract.
type Option func(*options)

type options struct {
	pollSuccess telegram.PollSuccessObserver
}

// WithPollSuccessObserver binds the process-bound poll success observation to
// the Telegram poller. It changes no polling or delivery behavior.
func WithPollSuccessObserver(observer telegram.PollSuccessObserver) Option {
	return func(opts *options) { opts.pollSuccess = observer }
}

// New opens and migrates the database, then wires the pipeline and the console
// against that single database handle. A failure while composing either
// surface closes the database before returning.
func New(ctx context.Context, cfg config.Config, logger *slog.Logger, applied ...Option) (*App, error) {
	var opts options
	for _, apply := range applied {
		if apply != nil {
			apply(&opts)
		}
	}
	db, err := store.OpenBot(ctx, cfg.DBPath, store.WithLogger(logger))
	if err != nil {
		return nil, fmt.Errorf("app: open database: %w", err)
	}
	readOnly, err := openReadOnlyStore(ctx, cfg.DBPath)
	if err != nil {
		return nil, closeOnFailure(db, nil, fmt.Errorf("app: open read-only database: %w", err))
	}

	now := clock.SystemClock{}
	httpClient := &http.Client{Timeout: 30 * time.Second}
	dispatchLock := &sync.Mutex{}

	pipeline, err := NewPipeline(ctx, PipelineDeps{
		DispatchLock:        dispatchLock,
		Config:              cfg,
		DB:                  db,
		CommandReader:       readOnly.Conn,
		Clock:               now,
		HTTPClient:          httpClient,
		Logger:              logger,
		PollSuccessObserver: opts.pollSuccess,
	})
	if err != nil {
		return nil, closeOnFailure(db, readOnly, fmt.Errorf("app: build pipeline: %w", err))
	}

	admin, err := NewConsole(ctx, ConsoleDeps{
		DispatchLock: dispatchLock,
		Config:       cfg,
		DB:           db,
		Clock:        now,
		HTTPClient:   httpClient,
		Refresh:         &pipelineRefresh{runner: pipeline},
		RefreshAudit:    &consoleRefreshAudit{db: db},
		SvitloAuthority: pipeline.svitlo,
	})
	if err != nil {
		closeErr := pipeline.Close()
		return nil, closeOnFailure(db, readOnly, errors.Join(fmt.Errorf("app: build console: %w", err), closeErr))
	}

	return &App{Pipeline: pipeline, Admin: admin, db: db, readOnly: readOnly}, nil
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
	if a.readOnly != nil {
		if err := a.readOnly.Close(); err != nil {
			errs = append(errs, fmt.Errorf("app: close read-only database: %w", err))
		}
		a.readOnly = nil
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
// already-opened handles, so a failed startup never leaks a connection. The
// primary error is always preserved.
func closeOnFailure(db *sql.DB, readOnly *store.ReadOnlyDB, cause error) error {
	var errs []error
	if readOnly != nil {
		if err := readOnly.Close(); err != nil {
			errs = append(errs, fmt.Errorf("app: close read-only database after startup failure: %w", err))
		}
	}
	if db != nil {
		if err := db.Close(); err != nil {
			errs = append(errs, fmt.Errorf("app: close database after startup failure: %w", err))
		}
	}
	if len(errs) == 0 {
		return cause
	}
	return errors.Join(append([]error{cause}, errs...)...)
}
