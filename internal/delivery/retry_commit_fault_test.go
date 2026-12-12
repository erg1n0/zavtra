package delivery_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/delivery"
	"energy-mk/internal/identity"
	turso "turso.tech/database/tursogo"
)

var errAppliedCommit = errors.New("injected error after commit")

type retryCommitConnector struct {
	base        driver.Connector
	disposition bool
}

func (c retryCommitConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.base.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return &retryCommitConn{Conn: conn, disposition: c.disposition}, nil
}
func (c retryCommitConnector) Driver() driver.Driver { return c.base.Driver() }

type retryCommitConn struct {
	driver.Conn
	retry       bool
	disposition bool
}

func (c *retryCommitConn) Prepare(query string) (driver.Stmt, error) {
	if (!c.disposition && strings.Contains(query, "UPDATE deliveries SET state='pending', claimed_by=NULL")) ||
		(c.disposition && strings.Contains(query, "UPDATE deliveries SET next_attempt_at=?, updated_at=?")) {
		c.retry = true
	}
	return c.Conn.Prepare(query)
}
func (c *retryCommitConn) Begin() (driver.Tx, error) {
	tx, err := c.Conn.Begin()
	if err != nil {
		return nil, err
	}
	c.retry = false
	return &retryCommitTx{Tx: tx, conn: c}, nil
}

type retryCommitTx struct {
	driver.Tx
	conn *retryCommitConn
}

func (t *retryCommitTx) Commit() error {
	if err := t.Tx.Commit(); err != nil {
		return err
	}
	if t.conn.retry {
		return errAppliedCommit
	}
	return nil
}

func TestRetryReleaseCommitAppliedButErrorAllowsScheduledRetry(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}, behaviour: []func() (delivery.SendResult, error){func() (delivery.SendResult, error) {
		return delivery.SendResult{}, delivery.RateLimited(time.Second, errors.New("rate limited"))
	}}})
	f.enqueue(t, "retry-commit-fault", 7, nil)
	var path string
	if err := f.db.QueryRow(`SELECT file FROM pragma_database_list WHERE name='main'`).Scan(&path); err != nil {
		t.Fatal(err)
	}
	base, err := turso.NewConnector(path + "?_busy_timeout=5000")
	if err != nil {
		t.Fatal(err)
	}
	db := sql.OpenDB(retryCommitConnector{base: base})
	t.Cleanup(func() { _ = db.Close() })
	outbox, err := delivery.NewOutbox(db, delivery.Options{Clock: f.clock, Sender: f.sender, Recipients: f.recipients, Pacer: unlimitedPacer{}, Config: delivery.Config{Location: kyivLocation(t)}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = outbox.ProcessOnce(context.Background())
	if !errors.Is(err, errAppliedCommit) {
		t.Fatalf("expected applied commit error, got %v", err)
	}
	restarted := f.restart(t)
	if _, err := restarted.Recover(context.Background()); err != nil {
		t.Fatal(err)
	}
	mustProcess(t, restarted)
	if got := f.sender.sentCount(); got != 1 {
		t.Fatalf("transport calls during reconciliation = %d, want 1", got)
	}
	f.clock.Advance(time.Hour)
	mustProcess(t, restarted)
	if got := f.sender.sentCount(); got != 2 {
		t.Fatalf("transport calls after retry eligibility = %d, want 2", got)
	}
}

func TestRetryDispositionCommitAppliedButErrorRecoversScheduledRetry(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}, behaviour: []func() (delivery.SendResult, error){func() (delivery.SendResult, error) {
		return delivery.SendResult{}, delivery.RateLimited(time.Second, errors.New("rate limited"))
	}}})
	f.enqueue(t, "retry-disposition-fault", 7, nil)
	var path string
	if err := f.db.QueryRow(`SELECT file FROM pragma_database_list WHERE name='main'`).Scan(&path); err != nil {
		t.Fatal(err)
	}
	base, err := turso.NewConnector(path + "?_busy_timeout=5000")
	if err != nil {
		t.Fatal(err)
	}
	db := sql.OpenDB(retryCommitConnector{base: base, disposition: true})
	t.Cleanup(func() { _ = db.Close() })
	outbox, err := delivery.NewOutbox(db, delivery.Options{Clock: f.clock, Sender: f.sender, Recipients: f.recipients, Pacer: unlimitedPacer{}, Config: delivery.Config{Location: kyivLocation(t)}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := outbox.ProcessOnce(context.Background()); !errors.Is(err, errAppliedCommit) {
		t.Fatalf("expected applied commit error, got %v", err)
	}
	restarted := f.restart(t)
	if _, err := restarted.Recover(context.Background()); err != nil {
		t.Fatal(err)
	}
	mustProcess(t, restarted)
	if got := f.sender.sentCount(); got != 1 {
		t.Fatalf("transport calls during reconciliation = %d, want 1", got)
	}
	f.clock.Advance(time.Hour)
	mustProcess(t, restarted)
	if got := f.sender.sentCount(); got != 2 {
		t.Fatalf("transport calls after retry eligibility = %d, want 2", got)
	}
}
