package store

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"io"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"energy-mk/internal/logging"

	turso "turso.tech/database/tursogo"
)

// --- fake engine: accepts the pragma but may ignore it or lose the readback ---
// It exercises the actual OpenReadOnly sequence, not just ReadOnlyDB.Check.

type previewFakeDriver struct {
	readback  int
	pragmaErr error
	readErr   error
	log       *[]string
}

func (d *previewFakeDriver) Open(string) (driver.Conn, error) { return &previewFakeConn{d: d}, nil }

type previewFakeConnector struct{ d *previewFakeDriver }

func (c previewFakeConnector) Connect(context.Context) (driver.Conn, error) {
	return c.d.Open("")
}

func (c previewFakeConnector) Driver() driver.Driver { return c.d }

type previewFakeConn struct{ d *previewFakeDriver }

func (c *previewFakeConn) Prepare(query string) (driver.Stmt, error) {
	*c.d.log = append(*c.d.log, query)
	return &previewFakeStmt{d: c.d, query: query}, nil
}
func (c *previewFakeConn) Close() error { return nil }
func (c *previewFakeConn) Begin() (driver.Tx, error) {
	return nil, errors.New("transactions unsupported")
}

type previewFakeStmt struct {
	d     *previewFakeDriver
	query string
}

func (s *previewFakeStmt) Close() error  { return nil }
func (s *previewFakeStmt) NumInput() int { return -1 }
func (s *previewFakeStmt) Exec([]driver.Value) (driver.Result, error) {
	if s.query != "PRAGMA query_only=1" {
		return nil, errors.New("unexpected statement " + s.query)
	}
	if s.d.pragmaErr != nil {
		return nil, s.d.pragmaErr
	}
	return driver.RowsAffected(0), nil
}
func (s *previewFakeStmt) Query([]driver.Value) (driver.Rows, error) {
	if s.query != "SELECT query_only FROM pragma_query_only" {
		return nil, errors.New("unexpected statement " + s.query)
	}
	if s.d.readErr != nil {
		return nil, s.d.readErr
	}
	return &previewFakeRows{value: s.d.readback}, nil
}

type previewFakeRows struct {
	value int
	done  bool
}

func (r *previewFakeRows) Columns() []string { return []string{"query_only"} }
func (r *previewFakeRows) Close() error      { return nil }
func (r *previewFakeRows) Next(dest []driver.Value) error {
	if r.done {
		return io.EOF
	}
	r.done = true
	dest[0] = int64(r.value)
	return nil
}

// TestOpenReadOnlyFailsClosedOnUnhonouredQueryOnly pins task 6.2 at the open
// boundary: an engine that accepts the pragma but reads back 0, cannot answer
// the readback, or rejects the pragma must produce no usable read-only handle.
// Only a verified readback of exactly 1 is accepted. The recorded statements
// also audit the open phase: the pragma and its own readback, nothing else.
func TestOpenReadOnlyFailsClosedOnUnhonouredQueryOnly(t *testing.T) {
	ctx := context.Background()
	pragma := "PRAGMA query_only=1"
	readback := "SELECT query_only FROM pragma_query_only"
	for _, tc := range []struct {
		name      string
		readback  int
		pragmaErr error
		readErr   error
		wantOK    bool
		wantLog   []string
	}{
		{"honoured", 1, nil, nil, true, []string{pragma, readback}},
		{"accepted but ignored", 0, nil, nil, false, []string{pragma, readback}},
		{"readback unreadable", 1, nil, errors.New("no pragma table"), false, []string{pragma, readback}},
		{"pragma rejected", 1, errors.New("pragma rejected"), nil, false, []string{pragma}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var log []string
			d := &previewFakeDriver{
				readback: tc.readback, pragmaErr: tc.pragmaErr,
				readErr: tc.readErr, log: &log,
			}
			path := filepath.Join(t.TempDir(), "preview.db")
			ro, err := openReadOnly(ctx, path, func(string) (*sql.DB, error) {
				return sql.OpenDB(previewFakeConnector{d: d}), nil
			})
			if tc.wantOK {
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				if ro == nil {
					t.Fatal("verified engine returned no handle")
				}
				if err := ro.Close(); err != nil {
					t.Fatalf("close: %v", err)
				}
			} else {
				if ro != nil {
					_ = ro.Close()
					t.Fatal("unverified engine returned a usable handle")
				}
				if err == nil {
					t.Fatal("unverified engine opened without error")
				}
				if !errors.Is(err, ErrReadOnlyUnavailable) {
					t.Fatalf("error %v does not carry ErrReadOnlyUnavailable", err)
				}
			}
			if !reflect.DeepEqual(log, tc.wantLog) {
				t.Fatalf("statements = %q, want %q", log, tc.wantLog)
			}
		})
	}
}

// --- statement-auditing connector around the real engine ---

type auditConnector struct {
	base driver.Connector
	log  *[]string
}

func (c auditConnector) Connect(ctx context.Context) (driver.Conn, error) {
	base, err := c.base.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return &auditConn{Conn: base, log: c.log}, nil
}
func (c auditConnector) Driver() driver.Driver { return c.base.Driver() }

type auditConn struct {
	driver.Conn
	log *[]string
}

func (c *auditConn) Prepare(query string) (driver.Stmt, error) {
	*c.log = append(*c.log, query)
	return c.Conn.Prepare(query)
}

// TestOpenReadOnlyConnectionStatementAudit records every statement the real
// turso connection executes during the open, both read-backs and a schedule
// read. Task 6.2 forbids anything except SELECT statements and the single
// connection-scoped PRAGMA query_only=1; no write probe, WAL pragma, or
// migration statement may appear on the preview connection.
func TestOpenReadOnlyConnectionStatementAudit(t *testing.T) {
	var buf bytes.Buffer
	logWriter, err := logging.New(&buf, "debug")
	if err != nil {
		t.Fatal(err)
	}
	ctx := logging.WithLogger(context.Background(), logWriter)
	path := filepath.Join(t.TempDir(), "audited.db")
	db, err := Open(ctx, path, WithLogger(logWriter))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, `CREATE TABLE scratch(value TEXT)`); err != nil {
		t.Fatal(err)
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}

	if !strings.Contains(buf.String(), `"operation":"open"`) {
		t.Fatal("no writer initialization")
	}
	buf.Reset()
	var log []string
	base, err := turso.NewConnector(path + "?_busy_timeout=5000")
	if err != nil {
		t.Fatal(err)
	}
	ro, err := openReadOnly(ctx, path, func(string) (*sql.DB, error) {
		return sql.OpenDB(auditConnector{base: base, log: &log}), nil
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() {
		if err := ro.Close(); err != nil {
			t.Error(err)
		}
	})
	if err := ro.Check(ctx); err != nil {
		t.Fatalf("pre-read check: %v", err)
	}
	var count int
	if err := ro.Conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM scratch`).Scan(&count); err != nil {
		t.Fatalf("schedule read: %v", err)
	}
	if err := ro.Check(ctx); err != nil {
		t.Fatalf("post-read check: %v", err)
	}

	var event map[string]any
	if err := json.Unmarshal(buf.Bytes(), &event); err != nil || event["operation"] != "preview" || event["stage"] != "verify" || event["duration_ms"] == nil || event["wait_ms"] == nil || event["scanned"] != nil {
		t.Fatalf("preview summary: %v, %v", event, err)
	}
	pragmaCount := 0
	if len(log) != 5 {
		t.Fatalf("audit recorded %d statements, want 5", len(log))
	}
	for _, query := range log {
		lower := strings.ToLower(strings.TrimSpace(query))
		switch {
		case lower == "pragma query_only=1":
			pragmaCount++
		case strings.HasPrefix(lower, "select "):
		default:
			t.Fatalf("preview connection issued a non-read statement %q", query)
		}
	}
	if pragmaCount != 1 {
		t.Fatalf("PRAGMA query_only=1 issued %d times, want exactly 1: %q", pragmaCount, log)
	}
	if log[0] != "PRAGMA query_only=1" || log[1] != "SELECT query_only FROM pragma_query_only" {
		t.Fatalf("open did not establish and verify read-only first: %q", log)
	}
	if log[len(log)-1] != "SELECT query_only FROM pragma_query_only" {
		t.Fatalf("read phase was not followed by a read-back: %q", log)
	}
}
