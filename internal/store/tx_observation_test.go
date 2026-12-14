package store_test

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"testing"

	"energy-mk/internal/apperr"
	"energy-mk/internal/logging"
	"energy-mk/internal/store"
)

// faultConn is a per-test, in-memory database/sql connector. Only the pinned
// rollback may reach ExecContext; no driver registration or files are used.
type faultConn struct {
	driver.Conn
	acquire, begin, commit, rollback error
	pinned                           int
}

func (c *faultConn) Driver() driver.Driver { return nil }
func (c *faultConn) Connect(context.Context) (driver.Conn, error) {
	if c.acquire != nil {
		return nil, c.acquire
	}
	return c, nil
}
func (c *faultConn) Close() error { return nil }
func (c *faultConn) Begin() (driver.Tx, error) {
	if c.begin != nil {
		return nil, c.begin
	}
	return c, nil
}
func (c *faultConn) Commit() error   { return c.commit }
func (c *faultConn) Rollback() error { return c.rollback }
func (c *faultConn) ExecContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Result, error) {
	if query != "ROLLBACK" {
		panic("unexpected statement")
	}
	c.pinned++
	return nil, c.rollback
}

type txFault struct{}

func (*txFault) Error() string { return "private-canary" }

func TestTransactionFaultObservation(t *testing.T) {
	for _, mode := range []string{"acquire", "begin", "callback", "commit", "pinned_failure", "done"} {
		transactionMatrix(t, mode, func(t *testing.T, level, format string) txReport {
			primary := &txFault{}
			cleanup := errors.New("private-cleanup")
			c := &faultConn{}
			stage, rollback := mode, ""
			var callback error
			switch mode {
			case "acquire":
				c.acquire = primary
			case "begin":
				c.begin = primary
			case "callback":
				callback, c.rollback, rollback = primary, cleanup, "failed"
			case "done":
				callback, c.rollback, stage, rollback = primary, sql.ErrTxDone, "callback", "unknown"
			case "commit":
				c.commit, rollback = primary, "rolled_back"
			case "pinned_failure":
				c.commit, c.rollback, stage, rollback = primary, cleanup, "commit", "failed"
			}
			db := sql.OpenDB(c)
			defer db.Close()
			out := &releasedOutput{db: db}
			log, err := logging.New(out, level, format)
			if err != nil {
				t.Fatal(err)
			}
			err = store.WithTx(logging.WithLogger(context.Background(), log), db, func(*sql.Tx) error {
				if callback != nil {
					return fmt.Errorf("wrapped: %w", callback)
				}
				return nil
			})
			var typed *txFault
			if !errors.As(err, &typed) || typed != primary || !errors.Is(err, primary) || errors.Is(err, cleanup) != (rollback == "failed") {
				t.Fatal("changed error chain")
			}
			if out.held || bytes.Contains(out.Bytes(), []byte("private-")) || stage == "commit" && c.pinned != 1 || stage != "commit" && c.pinned != 0 {
				t.Fatal("release, redaction or pinned cleanup mismatch")
			}
			return txReport{output: out.String(), stage: stage, outcome: "failed", rollback: rollback}
		})
	}
}

type releasedOutput struct {
	bytes.Buffer
	db   *sql.DB
	held bool
}

func (w *releasedOutput) Write(p []byte) (int, error) {
	w.held = w.held || w.db.Stats().InUse != 0
	return w.Buffer.Write(p)
}

func TestTransactionObservation(t *testing.T) {
	db := openSchema(t)
	for _, mode := range []string{"commit", "callback", "panic", "fence"} {
		transactionMatrix(t, mode, func(t *testing.T, level, format string) txReport {
			out := &releasedOutput{db: db}
			log, err := logging.New(out, level, format)
			if err != nil {
				t.Fatal(err)
			}
			ctx := logging.WithLogger(context.Background(), log)
			boom := errors.New("private-canary")
			if mode == "fence" {
				ctx = store.WithLease(ctx, store.Lease{Name: "private-canary", Owner: "owner", Generation: 1})
			}
			var caught any
			func() {
				defer func() { caught = recover() }()
				err = store.WithTx(ctx, db, func(*sql.Tx) error {
					switch mode {
					case "panic":
						panic(boom)
					case "callback":
						return boom
					}
					return nil
				})
			}()
			stage, outcome, rollback := "commit", "committed", ""
			switch mode {
			case "panic":
				stage, outcome, rollback = "callback", "panic", "rolled_back"
				if caught != boom {
					t.Fatal("panic changed")
				}
			case "callback":
				stage, outcome, rollback = "callback", "failed", "rolled_back"
				if !errors.Is(err, boom) {
					t.Fatal("lost callback error")
				}
			case "fence":
				stage, outcome, rollback = "fence", "failed", "rolled_back"
				if !errors.Is(err, apperr.ErrLeaseLost) {
					t.Fatal("lost lease error")
				}
			default:
				if err != nil {
					t.Fatal(err)
				}
			}
			if mode != "panic" && caught != nil {
				t.Fatal("unexpected panic")
			}
			if out.held || bytes.Contains(out.Bytes(), []byte("private-canary")) {
				t.Fatal("transaction logged before release or leaked private data")
			}
			return txReport{output: out.String(), stage: stage, outcome: outcome, rollback: rollback}
		})
	}
}
