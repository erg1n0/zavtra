// Package store provides the embedded SQL database boundary.
package store

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"log/slog"
	"sort"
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

// Open connects to a local database, configures its single connection and applies
// migrations. The caller owns Close; failed startup always closes the database.
func Open(ctx context.Context, dbPath string, opts ...Option) (result *sql.DB, err error) {
	configured := newOptions(opts)
	event := logging.PersistenceEvent{Operation: "open", Stage: "open"}
	if logging.PersistenceEnabled(ctx, configured.logger, slog.LevelDebug) {
		defer finishInitialization(ctx, configured.logger, &event, time.Now(), &err)
	}
	if dbPath == "" {
		err := fmt.Errorf("open database: empty path")
		emitStorageFault(configured.logger, "open", "open", StorageClass(err))
		return nil, err
	}
	dsn := dbPath + "?_busy_timeout=5000"
	db, err := sql.Open("turso", dsn)
	if err != nil {
		emitStorageFault(configured.logger, "open", "open", StorageClass(err))
		return nil, fmt.Errorf("open database: %w", err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	fail := func(err error) (*sql.DB, error) {
		if closeErr := db.Close(); closeErr != nil {
			err = errors.Join(err, fmt.Errorf("close database after startup failure: %w", closeErr))
		}
		return nil, err
	}
	event.Stage = "ping"
	if err := db.PingContext(ctx); err != nil {
		wrapped := fmt.Errorf("connect database: %w", err)
		emitStorageFault(configured.logger, "open", "open", StorageClass(err))
		return fail(wrapped)
	}
	event.Stage = "configure"
	for _, pragma := range []string{"PRAGMA journal_mode=WAL", "PRAGMA busy_timeout=5000", "PRAGMA foreign_keys=ON"} {
		if _, err := db.ExecContext(ctx, pragma); err != nil {
			wrapped := fmt.Errorf("configure database: %w", err)
			emitStorageFault(configured.logger, "open", "open", StorageClass(err))
			return fail(wrapped)
		}
	}
	event.Stage = "migrate"
	if err := migrate(ctx, db, configured.logger); err != nil {
		return fail(err)
	}
	event.Outcome = "success"
	return db, nil
}

func finishInitialization(ctx context.Context, log *slog.Logger, event *logging.PersistenceEvent, start time.Time, err *error) {
	event.Duration = time.Since(start)
	if *err != nil {
		event.Outcome, event.Class = "failed", StorageClass(*err)
	}
	event.Emit(ctx, log, logging.MsgDatabaseInitialization)
}

// Migrate atomically applies each numbered embedded migration once. The ledger
// is updated in the same transaction as its schema changes.
func Migrate(ctx context.Context, db *sql.DB, opts ...Option) error {
	return migrate(ctx, db, newOptions(opts).logger)
}

type migrationPass struct {
	logging.MigrationCounts
	log *slog.Logger
}

func migrate(ctx context.Context, db *sql.DB, log *slog.Logger) (err error) {
	pass := migrationPass{log: log}
	stage := "ledger"
	if logging.PersistenceEnabled(ctx, log, slog.LevelDebug) {
		start := time.Now()
		defer func() {
			outcome := "failed"
			if err == nil && pass.Scanned == pass.Skipped+pass.Applied {
				outcome = "success"
			}
			logging.PersistenceEvent{Operation: "migrate", Stage: stage, Outcome: outcome, Duration: time.Since(start), Migrations: &pass.MigrationCounts}.Emit(ctx, log, logging.MsgStoreOpenSummary)
		}()
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (version TEXT PRIMARY KEY, applied_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')))`); err != nil {
		emitStorageFault(log, "ledger", "migrate", StorageClass(err))
		return fmt.Errorf("create migration ledger: %w", err)
	}
	stage = "migrate"
	names, err := migrations.ReadDir("migrations")
	if err != nil {
		emitStorageFault(log, "migrate", "migrate", StorageClass(err))
		return fmt.Errorf("read migrations: %w", err)
	}
	sort.Slice(names, func(i, j int) bool { return names[i].Name() < names[j].Name() })
	for _, entry := range names {
		if entry.IsDir() {
			continue
		}
		pass.Scanned++
		body, err := migrations.ReadFile("migrations/" + entry.Name())
		if err != nil {
			emitStorageFault(log, "migrate", "migrate", StorageClass(err))
			return fmt.Errorf("read migration %s: %w", entry.Name(), err)
		}
		if err := pass.applyMigration(ctx, db, entry.Name(), string(body)); err != nil {
			emitStorageFault(log, "migrate", "migrate", StorageClass(err))
			return err
		}
	}
	return nil
}

func emitStorageFault(log *slog.Logger, stage, operation, class string) {
	logging.Emit(log, slog.LevelError, logging.MsgInternalStorageFault,
		logging.Component("storage"),
		logging.Stage(stage),
		logging.Operation(operation),
		logging.ErrorClass(class),
	)
}

// StorageClass classifies storage diagnostics by error identity, not driver text.
func StorageClass(err error) string {
	switch {
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline_exceeded"
	case errors.Is(err, tursogo.ErrTursoBusy):
		return "busy"
	case errors.Is(err, apperr.ErrLeaseLost):
		return "lease_lost"
	default:
		return "internal"
	}
}

func (pass *migrationPass) applyMigration(ctx context.Context, db *sql.DB, version, body string) (err error) {
	obs := logging.ObserveTransaction(ctx, pass.log, "migration", "begin", StorageClass)
	defer obs.Finish(ctx, &err)
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin migration %s: %w", version, err)
	}
	defer func() {
		obs.Primary(err)
		rollbackErr := tx.Rollback()
		obs.RecordRollback(rollbackErr)
		if rollbackErr != nil && !errors.Is(rollbackErr, sql.ErrTxDone) {
			err = errors.Join(err, fmt.Errorf("rollback migration %s: %w", version, rollbackErr))
		}
	}()
	obs.Stage = "ledger"
	var exists int
	if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM schema_migrations WHERE version = ?", version).Scan(&exists); err != nil {
		return fmt.Errorf("lookup migration %s: %w", version, err)
	}
	if exists != 0 {
		pass.Skipped++
		obs.Outcome = "skipped"
		return nil
	}
	obs.Stage = "migrate"
	// Migration 010 is data-only and implemented by the Go backfill below.
	const provenanceUpgrade = "010_legacy_intent_provenance.sql"
	if version != provenanceUpgrade {
		if _, err := tx.ExecContext(ctx, body); err != nil {
			return fmt.Errorf("apply migration %s: %w", version, err)
		}
	}
	if version == "008_source_scoping.sql" || version == provenanceUpgrade {
		if err := backfillLegacyIntentProvenance(ctx, tx, version == provenanceUpgrade); err != nil {
			return fmt.Errorf("backfill migration %s: %w", version, err)
		}
	}
	obs.Stage = "ledger"
	if _, err := tx.ExecContext(ctx, "INSERT INTO schema_migrations(version) VALUES (?)", version); err != nil {
		return fmt.Errorf("record migration %s: %w", version, err)
	}
	obs.Stage = "commit"
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit migration %s: %w", version, err)
	}
	pass.Applied++
	obs.Outcome = "committed"
	return nil
}
