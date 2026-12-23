package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"energy-mk/internal/degradation"
	"energy-mk/internal/logging"
)

// WithTx commits a successful callback and rolls back on error or panic.
// Callbacks must keep transactions short and avoid external I/O. When ctx
// carries a fenced lease, the commit rechecks that the caller still owns it
// under the same generation and unexpired deadline; otherwise it fails with
// apperr.ErrLeaseLost before writing anything. A Commit error wraps
// ErrUncertainCommit because the durable outcome must be reconciled.
func WithTx(ctx context.Context, db *sql.DB, fn func(*sql.Tx) error) (err error) {
	obs := logging.ObserveTransaction(ctx, nil, "transaction", "acquire", StorageClass)
	defer obs.Finish(ctx, &err)
	conn, err := db.Conn(ctx)
	obs.Acquired()
	if err != nil {
		return fmt.Errorf("acquire transaction connection: %w", err)
	}
	if observer := degradation.ObserverFrom(ctx); observer != nil {
		started := time.Now()
		defer func() {
			observer.Observe(degradation.SignalTxHold, time.Since(started), err)
		}()
	}
	defer conn.Close()
	obs.Stage = "begin"
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	defer func() {
		obs.Primary(err)
		rollbackErr := tx.Rollback()
		obs.RecordRollback(rollbackErr)
		if rollbackErr != nil && !errors.Is(rollbackErr, sql.ErrTxDone) {
			err = errors.Join(err, fmt.Errorf("rollback transaction: %w", rollbackErr))
		}
	}()
	obs.Stage = "callback"
	if err = fn(tx); err != nil {
		return err
	}
	if lease, ok := leaseFromContext(ctx); ok {
		obs.Stage = "fence"
		if err = checkLease(ctx, tx, lease); err != nil {
			return err
		}
	}
	obs.Stage = "commit"
	if err = tx.Commit(); err != nil {
		// database/sql marks Tx done even when the driver's COMMIT fails.
		// SQLite can leave that transaction open (e.g. deferred constraints).
		// Keep the connection pinned until its pending writes are rolled back.
		obs.Primary(err)
		_, rollbackErr := conn.ExecContext(context.WithoutCancel(ctx), "ROLLBACK")
		obs.RecordRollback(rollbackErr)
		if rollbackErr != nil {
			err = errors.Join(err, fmt.Errorf("rollback failed commit: %w", rollbackErr))
		}
		return fmt.Errorf("commit transaction: %w", errors.Join(ErrUncertainCommit, err))
	}
	obs.Outcome = "committed"
	return nil
}
