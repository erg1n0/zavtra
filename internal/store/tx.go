package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// WithTx commits a successful callback and rolls back on error or panic.
// Callbacks must keep transactions short and avoid external I/O. When ctx
// carries a fenced lease, the commit rechecks that the caller still owns it
// under the same generation and unexpired deadline; otherwise it fails with
// apperr.ErrLeaseLost before writing anything.
func WithTx(ctx context.Context, db *sql.DB, fn func(*sql.Tx) error) (err error) {
	conn, err := db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("acquire transaction connection: %w", err)
	}
	defer conn.Close()
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	defer func() {
		if rollbackErr := tx.Rollback(); rollbackErr != nil && !errors.Is(rollbackErr, sql.ErrTxDone) {
			err = errors.Join(err, fmt.Errorf("rollback transaction: %w", rollbackErr))
		}
	}()
	if err = fn(tx); err != nil {
		return err
	}
	if lease, ok := leaseFromContext(ctx); ok {
		if err = checkLease(ctx, tx, lease); err != nil {
			return err
		}
	}
	if err = tx.Commit(); err != nil {
		// database/sql marks Tx done even when the driver's COMMIT fails.
		// SQLite can leave that transaction open (e.g. deferred constraints).
		// Keep the connection pinned until its pending writes are rolled back.
		if _, rollbackErr := conn.ExecContext(context.WithoutCancel(ctx), "ROLLBACK"); rollbackErr != nil {
			err = errors.Join(err, fmt.Errorf("rollback failed commit: %w", rollbackErr))
		}
		return fmt.Errorf("commit transaction: %w", err)
	}
	return nil
}
