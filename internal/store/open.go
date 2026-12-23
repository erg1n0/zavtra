// Package store provides the embedded SQL database boundary.
package store

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"log/slog"
	"os"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/logging"

	tursogo "turso.tech/database/tursogo"
)

//go:embed migrations/*.sql
var migrations embed.FS

// Option configures the storage boundary.
type Option func(*options)

type options struct {
	logger *slog.Logger
}

// WithLogger injects the operational logger. A nil logger is safe: records are
// discarded.
func WithLogger(log *slog.Logger) Option {
	return func(o *options) { o.logger = log }
}

func newOptions(opts []Option) options {
	var configured options
	for _, opt := range opts {
		if opt != nil {
			opt(&configured)
		}
	}
	return configured
}

// Initialize reserves an absent target and keeps it reserved until the
// verified writer has closed. Failure never removes or replaces artifacts.
func Initialize(ctx context.Context, path string, opts ...Option) (err error) {
	log := newOptions(opts).logger
	defer func() {
		if err != nil {
			stage, position, ok := storagePhase(err)
			if !ok {
				stage = "migrate"
			}
			emitStorageFaultAt(log, stage, "migrate", StorageClass(err), position)
		}
	}()
	path, err = localPath(ctx, path, true)
	if err != nil {
		return withStoragePhase("open", err)
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		return withStoragePhase("open", err)
	}
	defer func() {
		if closeErr := f.Close(); closeErr != nil {
			err = errors.Join(err, withStoragePhase("open", closeErr))
		}
	}()
	db, err := connect(ctx, path, true, true, log)
	if err != nil {
		return err
	}
	if err := db.Close(); err != nil {
		return withStoragePhase("open", err)
	}
	return nil
}

// Open requires the current schema and never creates or upgrades a store.
func Open(ctx context.Context, path string, opts ...Option) (*sql.DB, error) {
	return existing(ctx, path, false, newOptions(opts).logger)
}

// ErrStartupReported marks a storage failure already emitted by the bot opener.
var ErrStartupReported = errors.New("database startup failed; check storage diagnostic")

// OpenBot is the only existing-store opener allowed to apply a verified suffix.
func OpenBot(ctx context.Context, path string, opts ...Option) (*sql.DB, error) {
	db, err := existing(ctx, path, true, newOptions(opts).logger)
	if err != nil {
		return nil, errors.Join(ErrStartupReported, err)
	}
	return db, nil
}

type databaseOpener func(dsn string) (*sql.DB, error)

func openDatabase(dsn string) (*sql.DB, error) { return sql.Open("turso", dsn) }

func existing(ctx context.Context, path string, upgrade bool, log *slog.Logger) (*sql.DB, error) {
	return existingWith(ctx, path, upgrade, log, openDatabase)
}

func existingWith(ctx context.Context, path string, upgrade bool, log *slog.Logger, open databaseOpener) (db *sql.DB, err error) {
	event := logging.PersistenceEvent{Operation: "open", Stage: "open"}
	start := time.Now()
	debug := logging.PersistenceEnabled(ctx, log, slog.LevelDebug)
	defer func() {
		if err != nil {
			stage, position, ok := storagePhase(err)
			if !ok {
				stage = "open"
			}
			event.Stage = stage
			if debug {
				finishInitialization(ctx, log, &event, start, &err)
			}
			emitStorageFaultAt(log, stage, "open", StorageClass(err), position)
			return
		}
		if debug {
			finishInitialization(ctx, log, &event, start, &err)
		}
	}()
	path, err = existingPath(ctx, path)
	if err != nil {
		return nil, withStoragePhase("open", err)
	}
	db, err = connectWith(ctx, path, false, upgrade, log, open)
	if err == nil {
		event.Outcome = "success"
	}
	return db, err
}
func connect(ctx context.Context, path string, fresh, upgrade bool, log *slog.Logger) (*sql.DB, error) {
	return connectWith(ctx, path, fresh, upgrade, log, openDatabase)
}
func connectWith(ctx context.Context, path string, fresh, upgrade bool, log *slog.Logger, open databaseOpener) (result *sql.DB, err error) {
	c, err := embeddedChain()
	if err != nil {
		return nil, withStoragePhase("manifest", err)
	}
	return c.connectWith(ctx, path, fresh, upgrade, log, open)
}
func (c chain) connect(ctx context.Context, path string, fresh, upgrade bool, log *slog.Logger) (*sql.DB, error) {
	return c.connectWith(ctx, path, fresh, upgrade, log, openDatabase)
}
func (c chain) connectWith(ctx context.Context, path string, fresh, upgrade bool, log *slog.Logger, open databaseOpener) (result *sql.DB, err error) {
	db, err := open(path + "?_busy_timeout=5000")
	if err != nil {
		return nil, withStoragePhase("connect", err)
	}
	defer func() {
		if result == nil {
			err = errors.Join(err, db.Close())
		}
	}()
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	n := 0
	if !fresh {
		n, err = c.prefix(ctx, db)
		if err != nil {
			return nil, err
		}
		if !upgrade && n != len(c) {
			return nil, withStoragePhase("ledger", ErrLedger)
		}
	}
	if fresh {
		if _, err = db.ExecContext(ctx, "PRAGMA journal_mode=WAL"); err != nil {
			return nil, withStoragePhase("settings", err)
		}
	}
	if _, err = db.ExecContext(ctx, "PRAGMA busy_timeout=5000; PRAGMA foreign_keys=ON"); err != nil {
		return nil, withStoragePhase("settings", err)
	}
	for key, want := range map[string]string{"journal_mode": "wal", "foreign_keys": "1", "busy_timeout": "5000"} {
		var got string
		if err := db.QueryRowContext(ctx, "PRAGMA "+key).Scan(&got); err != nil {
			return nil, withStoragePhase("settings", err)
		}
		if got != want {
			return nil, withStoragePhase("settings", ErrSchema)
		}
	}
	counts := logging.MigrationCounts{Scanned: int64(len(c)), Skipped: int64(n)}
	if logging.PersistenceEnabled(ctx, log, slog.LevelDebug) {
		start := time.Now()
		defer func() {
			outcome := "failed"
			if result != nil {
				outcome = "success"
			}
			logging.PersistenceEvent{Operation: "migrate", Stage: "migrate", Outcome: outcome, Duration: time.Since(start), Migrations: &counts}.Emit(ctx, log, logging.MsgStoreOpenSummary)
		}()
	}
	for i := n; i < len(c); i++ {
		if err := c.apply(ctx, db, i, log); err != nil {
			return nil, err
		}
		counts.Applied++
	}
	if n < len(c) {
		if err := c.verify(ctx, db); err != nil {
			return nil, err
		}
	}
	return db, nil
}
func finishInitialization(ctx context.Context, log *slog.Logger, event *logging.PersistenceEvent, start time.Time, err *error) {
	event.Duration = time.Since(start)
	if *err != nil {
		event.Outcome, event.Class = "failed", StorageClass(*err)
	}
	event.Emit(ctx, log, logging.MsgDatabaseInitialization)
}

type storagePhaseError struct {
	stage    string
	position int
	err      error
}

func (e *storagePhaseError) Error() string { return e.err.Error() }
func (e *storagePhaseError) Unwrap() error { return e.err }

func withStoragePhase(stage string, err error) error {
	if err == nil {
		return nil
	}
	if _, _, ok := storagePhase(err); ok {
		return err
	}
	return &storagePhaseError{stage: stage, err: err}
}

func withMigrationPhase(stage string, position int, err error) error {
	if err == nil {
		return nil
	}
	return &storagePhaseError{stage: stage, position: position, err: err}
}

func storagePhase(err error) (stage string, position int, ok bool) {
	var phased *storagePhaseError
	if errors.As(err, &phased) {
		return phased.stage, phased.position, true
	}
	return "", 0, false
}

func emitStorageFaultAt(log *slog.Logger, stage, operation, class string, position int) {
	if log == nil {
		return
	}
	// Injected handlers may not have the application's isolation wrapper.
	log = slog.New(logging.IsolateHandler(log.Handler()))
	fields := []logging.Field{
		logging.Component("storage"),
		logging.Stage(stage),
		logging.Operation(operation),
		logging.ErrorClass(class),
	}
	if (stage == "migrate" || stage == "commit") && position > 0 {
		fields = append(fields, logging.MigrationPosition(position))
	}
	logging.Emit(log, slog.LevelError, logging.MsgInternalStorageFault, fields...)
}

func emitStorageFault(log *slog.Logger, stage, operation, class string) {
	emitStorageFaultAt(log, stage, operation, class, 0)
}
func StorageClass(err error) string {
	switch {
	// A timeout or busy cause does not prove that commit failed.
	case errors.Is(err, ErrUncertainCommit):
		return "uncertain_commit"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline_exceeded"
	case errors.Is(err, tursogo.ErrTursoBusy):
		return "busy"
	case errors.Is(err, apperr.ErrLeaseLost):
		return "lease_lost"
	case errors.Is(err, ErrAbsent):
		return "absent"
	case errors.Is(err, ErrLegacy):
		return "legacy"
	case errors.Is(err, ErrLedger):
		return "ledger"
	case errors.Is(err, ErrSchema):
		return "schema"
	case errors.Is(err, ErrHeader), errors.Is(err, ErrUnsafePath):
		return "incompatible"
	case errors.Is(err, os.ErrExist):
		return "conflict"
	case errors.Is(err, os.ErrPermission), errors.Is(err, os.ErrNotExist), errors.Is(err, tursogo.ErrTursoReadOnly), errors.Is(err, tursogo.ErrTursoDatabaseFull):
		return "read_write"
	default:
		return "internal"
	}
}
