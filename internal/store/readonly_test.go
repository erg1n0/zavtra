package store_test

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"energy-mk/internal/store"
)

// snapshotReadOnlyDBFiles captures the database and its WAL so the disposable
// write probe can prove it changed neither. A transient -shm file carries no
// database content and is deliberately not compared.
func snapshotReadOnlyDBFiles(t *testing.T, path string) map[string][]byte {
	t.Helper()
	files := make(map[string][]byte, 2)
	for _, suffix := range []string{"", "-wal"} {
		name := path + suffix
		body, err := os.ReadFile(name)
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		files[name] = body
	}
	return files
}

func TestReadOnlyRejectsWritesWithoutChangingDatabase(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "isolated.db")
	db, err := store.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, `CREATE TABLE scratch(value TEXT)`); err != nil {
		t.Fatal(err)
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	// This is a disposable WAL-mode copy: the rejected write must leave the
	// database file and its WAL byte-identical.
	before := snapshotReadOnlyDBFiles(t, path)
	ro, err := store.OpenReadOnly(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	if err = ro.Check(ctx); err != nil {
		t.Fatal(err)
	}
	// The probe is an explicit transaction that is always rolled back; no
	// write is attempted against a live database.
	if _, err = ro.Conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		t.Fatal(err)
	}
	if _, err = ro.Conn.ExecContext(ctx, `INSERT INTO scratch VALUES('forbidden')`); err == nil {
		t.Fatal("write succeeded")
	}
	if _, err = ro.Conn.ExecContext(ctx, "ROLLBACK"); err != nil {
		t.Fatal(err)
	}
	if err = ro.Check(ctx); err != nil {
		t.Fatal(err)
	}
	if err = ro.Close(); err != nil {
		t.Fatal(err)
	}
	after := snapshotReadOnlyDBFiles(t, path)
	for name, body := range before {
		if !bytes.Equal(body, after[name]) {
			t.Fatalf("%s bytes changed after the rejected write", name)
		}
	}
}

func TestReadOnlyCheckDetectsConnectionState(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "isolated.db")
	db, err := store.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	first, err := store.OpenReadOnly(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := first.Close(); err != nil {
			t.Error(err)
		}
	})
	second, err := store.OpenReadOnly(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	if err = first.Check(ctx); err != nil {
		t.Fatal(err)
	}
	if err = second.Check(ctx); err != nil {
		t.Fatal(err)
	}
	// Only disposable fixture connections may have their protection disabled.
	if _, err = first.Conn.ExecContext(ctx, "PRAGMA query_only=0"); err != nil {
		t.Fatal(err)
	}
	if err = first.Check(ctx); err == nil {
		t.Fatal("readback accepted a writable connection")
	}
	if err = second.Check(ctx); err != nil {
		t.Fatalf("changing another connection affected the dedicated connection: %v", err)
	}
	if err = second.Close(); err != nil {
		t.Fatal(err)
	}
	if err = second.Check(ctx); err == nil {
		t.Fatal("readback accepted an unavailable connection")
	}
}

func TestReadOnlyOpenFailsClosedWhenConnectionUnavailable(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	ro, err := store.OpenReadOnly(ctx, filepath.Join(t.TempDir(), "isolated.db"))
	if ro != nil {
		if closeErr := ro.Close(); closeErr != nil {
			t.Error(closeErr)
		}
		t.Fatal("unverified connection returned")
	}
	if err == nil {
		t.Fatal("opening an unavailable connection succeeded")
	}
}

// TestReadOnlyTursoHonoursQueryOnly pins the real engine's two halves of the
// read-only contract: the connection-scoped pragma is accepted and its own
// readback table reports it as enabled on that same connection.
func TestReadOnlyTursoHonoursQueryOnly(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "isolated.db")
	db, err := store.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	ro, err := store.OpenReadOnly(ctx, path)
	if err != nil {
		t.Fatalf("OpenReadOnly: %v", err)
	}
	t.Cleanup(func() {
		if err := ro.Close(); err != nil {
			t.Error(err)
		}
	})
	var enabled int
	if err := ro.Conn.QueryRowContext(ctx, "SELECT query_only FROM pragma_query_only").Scan(&enabled); err != nil {
		t.Fatalf("query-only readback: %v", err)
	}
	if enabled != 1 {
		t.Fatalf("query_only readback = %d, want 1", enabled)
	}
	if err := ro.Check(ctx); err != nil {
		t.Fatalf("Check: %v", err)
	}
}

// fakeQueryOnlyDriver models an engine that accepts the pragma but either
// ignores it or cannot answer the readback. The preview must treat both as
// unusable rather than falling back to a writable connection.
type fakeQueryOnlyDriver struct {
	readback int
	readErr  error
}

func (d fakeQueryOnlyDriver) Open(string) (driver.Conn, error) { return &fakeQueryOnlyConn{d: d}, nil }

type fakeQueryOnlyConnector struct{ d fakeQueryOnlyDriver }

func (c fakeQueryOnlyConnector) Connect(context.Context) (driver.Conn, error) {
	return c.d.Open("")
}

func (c fakeQueryOnlyConnector) Driver() driver.Driver { return c.d }

type fakeQueryOnlyConn struct{ d fakeQueryOnlyDriver }

func (c *fakeQueryOnlyConn) Prepare(query string) (driver.Stmt, error) {
	return &fakeQueryOnlyStmt{d: c.d, query: query}, nil
}
func (c *fakeQueryOnlyConn) Close() error { return nil }
func (c *fakeQueryOnlyConn) Begin() (driver.Tx, error) {
	return nil, errors.New("transactions unsupported")
}

type fakeQueryOnlyStmt struct {
	d     fakeQueryOnlyDriver
	query string
}

func (s *fakeQueryOnlyStmt) Close() error  { return nil }
func (s *fakeQueryOnlyStmt) NumInput() int { return -1 }
func (s *fakeQueryOnlyStmt) Exec([]driver.Value) (driver.Result, error) {
	if s.query == "PRAGMA query_only=1" {
		return driver.RowsAffected(0), nil
	}
	return nil, errors.New("unexpected statement " + s.query)
}
func (s *fakeQueryOnlyStmt) Query([]driver.Value) (driver.Rows, error) {
	if s.d.readErr != nil {
		return nil, s.d.readErr
	}
	if s.query == "SELECT query_only FROM pragma_query_only" {
		return &fakeQueryOnlyRows{value: s.d.readback}, nil
	}
	return nil, errors.New("unexpected readback " + s.query)
}

type fakeQueryOnlyRows struct {
	value int
	done  bool
}

func (r *fakeQueryOnlyRows) Columns() []string { return []string{"query_only"} }
func (r *fakeQueryOnlyRows) Close() error      { return nil }
func (r *fakeQueryOnlyRows) Next(dest []driver.Value) error {
	if r.done {
		return io.EOF
	}
	r.done = true
	dest[0] = int64(r.value)
	return nil
}

func TestReadOnlyCheckFailsClosedOnUnhonouredOrUnreadableEngine(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name     string
		readback int
		readErr  error
	}{
		{name: "pragma accepted but ignored", readback: 0},
		{name: "readback unreadable", readback: 1, readErr: errors.New("no pragma table")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := sql.OpenDB(fakeQueryOnlyConnector{
				d: fakeQueryOnlyDriver{readback: tc.readback, readErr: tc.readErr},
			})
			conn, err := db.Conn(ctx)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				_ = conn.Close()
				_ = db.Close()
			})
			ro := &store.ReadOnlyDB{Conn: conn}
			if err := ro.Check(ctx); err == nil {
				t.Fatal("readback accepted an engine without verified query_only")
			}
		})
	}
}
