package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"energy-mk/internal/logging"
)

// ErrReadOnlyUnavailable means the engine could not establish verified query_only.
var ErrReadOnlyUnavailable = errors.New("verified read-only database unavailable")

// ReadOnlyDB pins every preview statement to Conn. Callers must use only SELECT
// statements and Check immediately before and after the read phase. Never return
// Conn to the pool independently; Close owns both connection and database.
type ReadOnlyDB struct {
	Conn *sql.Conn
	db   *sql.DB
}

// readOnlyOpener builds the database handle for an open. Production always
// selects the turso driver; focused tests inject an alternative engine to
// prove an unhonoured read-only setting fails closed and to audit the exact
// statements issued on the dedicated connection.
type readOnlyOpener func(dsn string) (*sql.DB, error)

func OpenReadOnly(ctx context.Context, path string) (*ReadOnlyDB, error) {
	return openReadOnly(ctx, path, func(dsn string) (*sql.DB, error) { return sql.Open("turso", dsn) })
}

func openReadOnly(ctx context.Context, path string, open readOnlyOpener) (result *ReadOnlyDB, err error) {
	log := logging.PersistenceLogger(ctx, nil)
	event := logging.PersistenceEvent{Operation: "preview", Stage: "open"}
	defer func() {
		if err != nil {
			stage := "open"
			if event.Stage == "ledger" {
				stage = "ledger"
			}
			emitStorageFault(log, stage, "open", StorageClass(err))
		}
	}()
	debug := logging.PersistenceEnabled(ctx, log, slog.LevelDebug)
	if debug {
		defer finishInitialization(ctx, log, &event, time.Now(), &err)
	}
	path, err = existingPath(ctx, path)
	if err != nil {
		return nil, err
	}
	db, err := open(path + "?_busy_timeout=5000")
	if err != nil {
		return nil, fmt.Errorf("open read-only database: %w", err)
	}
	event.Stage = "acquire"
	var start time.Time
	if debug {
		start = time.Now()
	}
	conn, err := db.Conn(ctx)
	if debug {
		wait := time.Since(start)
		event.Wait = &wait
	}
	if err != nil {
		return nil, errors.Join(ErrReadOnlyUnavailable, fmt.Errorf("open read-only connection: %w", err), db.Close())
	}
	ro := &ReadOnlyDB{Conn: conn, db: db}
	event.Stage = "configure"
	if _, err := conn.ExecContext(ctx, "PRAGMA query_only=1"); err != nil {
		return nil, errors.Join(ErrReadOnlyUnavailable, fmt.Errorf("enable read-only database: %w", err), ro.Close())
	}
	event.Stage = "verify"
	if err := ro.Check(ctx); err != nil {
		return nil, errors.Join(ErrReadOnlyUnavailable, err, ro.Close())
	}
	event.Stage = "ledger"
	c, err := embeddedChain()
	if err == nil {
		err = c.current(ctx, conn)
	}
	if err != nil {
		return nil, errors.Join(err, ro.Close())
	}
	event.Outcome = "success"
	return ro, nil
}

// Check verifies the actual dedicated connection remains read-only.
func (r *ReadOnlyDB) Check(ctx context.Context) error {
	var enabled int
	if err := r.Conn.QueryRowContext(ctx, "SELECT query_only FROM pragma_query_only").Scan(&enabled); err != nil {
		return fmt.Errorf("verify read-only database: %w", err)
	}
	if enabled != 1 {
		return errors.New("database did not honor query_only")
	}
	return nil
}

func (r *ReadOnlyDB) Close() error {
	return errors.Join(r.Conn.Close(), r.db.Close())
}
