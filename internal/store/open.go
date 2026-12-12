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

	"energy-mk/internal/logging"

	_ "turso.tech/database/tursogo"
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
func Open(ctx context.Context, dbPath string, opts ...Option) (*sql.DB, error) {
	configured := newOptions(opts)
	if dbPath == "" {
		err := fmt.Errorf("open database: empty path")
		emitStorageFault(configured.logger, "open", "open", storageClass(err))
		return nil, err
	}
	dsn := dbPath + "?_busy_timeout=5000"
	db, err := sql.Open("turso", dsn)
	if err != nil {
		emitStorageFault(configured.logger, "open", "open", storageClass(err))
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
	if err := db.PingContext(ctx); err != nil {
		wrapped := fmt.Errorf("connect database: %w", err)
		emitStorageFault(configured.logger, "open", "open", storageClass(err))
		return fail(wrapped)
	}
	for _, pragma := range []string{"PRAGMA journal_mode=WAL", "PRAGMA busy_timeout=5000", "PRAGMA foreign_keys=ON"} {
		if _, err := db.ExecContext(ctx, pragma); err != nil {
			wrapped := fmt.Errorf("configure database: %w", err)
			emitStorageFault(configured.logger, "open", "open", storageClass(err))
			return fail(wrapped)
		}
	}
	if err := migrate(ctx, db, configured.logger); err != nil {
		return fail(err)
	}
	return db, nil
}

// Migrate atomically applies each numbered embedded migration once. The ledger
// is updated in the same transaction as its schema changes.
func Migrate(ctx context.Context, db *sql.DB, opts ...Option) error {
	return migrate(ctx, db, newOptions(opts).logger)
}

func migrate(ctx context.Context, db *sql.DB, log *slog.Logger) error {
	if _, err := db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (version TEXT PRIMARY KEY, applied_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')))`); err != nil {
		emitStorageFault(log, "ledger", "migrate", storageClass(err))
		return fmt.Errorf("create migration ledger: %w", err)
	}
	names, err := migrations.ReadDir("migrations")
	if err != nil {
		emitStorageFault(log, "migrate", "migrate", storageClass(err))
		return fmt.Errorf("read migrations: %w", err)
	}
	sort.Slice(names, func(i, j int) bool { return names[i].Name() < names[j].Name() })
	var scanned int64
	for _, entry := range names {
		if entry.IsDir() {
			continue
		}
		scanned++
		body, err := migrations.ReadFile("migrations/" + entry.Name())
		if err != nil {
			emitStorageFault(log, "migrate", "migrate", storageClass(err))
			return fmt.Errorf("read migration %s: %w", entry.Name(), err)
		}
		if err := applyMigration(ctx, db, entry.Name(), string(body)); err != nil {
			emitStorageFault(log, "migrate", "migrate", storageClass(err))
			return err
		}
	}
	if log != nil && log.Enabled(ctx, slog.LevelDebug) {
		logging.EmitContext(ctx, log, slog.LevelDebug, logging.MsgStoreOpenSummary,
			logging.Component("storage"), logging.Stage("migrate"), logging.Count(scanned))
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

func storageClass(err error) string {
	switch {
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline_exceeded"
	default:
		return "internal"
	}
}

func applyMigration(ctx context.Context, db *sql.DB, version, body string) (err error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin migration %s: %w", version, err)
	}
	defer func() {
		if rollbackErr := tx.Rollback(); rollbackErr != nil && !errors.Is(rollbackErr, sql.ErrTxDone) {
			err = errors.Join(err, fmt.Errorf("rollback migration %s: %w", version, rollbackErr))
		}
	}()
	var exists int
	if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM schema_migrations WHERE version = ?", version).Scan(&exists); err != nil {
		return fmt.Errorf("lookup migration %s: %w", version, err)
	}
	if exists != 0 {
		return nil
	}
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
	if _, err := tx.ExecContext(ctx, "INSERT INTO schema_migrations(version) VALUES (?)", version); err != nil {
		return fmt.Errorf("record migration %s: %w", version, err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit migration %s: %w", version, err)
	}
	return nil
}
