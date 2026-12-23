package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
)

// InitializeAtPrefixForTest creates a disposable database migrated only through
// the first prefix embedded migrations. It exists so upgrade tests can produce
// a genuine pre-upgrade database without hand-editing a current schema.
func InitializeAtPrefixForTest(ctx context.Context, path string, prefix int) (err error) {
	c, err := embeddedChain()
	if err != nil {
		return err
	}
	if prefix < 1 || prefix > len(c) {
		return ErrLedger
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	db, err := sql.Open("turso", path)
	if err != nil {
		return err
	}
	defer func() {
		closeErr := db.Close()
		if err == nil {
			err = closeErr
		} else if closeErr != nil {
			err = errors.Join(err, closeErr)
		}
	}()
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	if _, err = db.ExecContext(ctx, `PRAGMA journal_mode=WAL; PRAGMA foreign_keys=ON; PRAGMA busy_timeout=5000`); err != nil {
		return fmt.Errorf("prepare prefix database: %w", err)
	}
	for i := range prefix {
		if err = c.apply(ctx, db, i, nil); err != nil {
			return fmt.Errorf("apply prefix migration %d: %w", i+1, err)
		}
	}
	return nil
}
