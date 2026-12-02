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
	tx, err := db.BeginTx(ctx, nil)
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
		return fmt.Errorf("commit transaction: %w", err)
	}
	return nil
}
