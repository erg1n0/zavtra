package store_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"

	"energy-mk/internal/store"
)

const storageFaultMessage = "internal storage failure"

// captureOperational installs a JSON slog handler so tests can assert the exact
// bounded record set and that no raw error text, SQL, DSN, or path leaks.
func captureOperational(t *testing.T) (*slog.Logger, *bytes.Buffer) {
	t.Helper()
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, nil))
	return logger, &buf
}

func storageFaultRecords(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()
	var records []map[string]any
	decoder := json.NewDecoder(buf)
	for decoder.More() {
		var record map[string]any
		if err := decoder.Decode(&record); err != nil {
			t.Fatalf("decode captured log record: %v", err)
		}
		if record["msg"] == storageFaultMessage {
			records = append(records, record)
		}
	}
	return records
}

func TestOpenAndMigrateSuccessEmitNoOperationalRecord(t *testing.T) {
	ctx := context.Background()
	logger, buf := captureOperational(t)
	path := filepath.Join(t.TempDir(), "quiet.db")

	db, err := store.Open(ctx, path, store.WithLogger(logger))
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	defer db.Close()
	if err := store.Migrate(ctx, db, store.WithLogger(logger)); err != nil {
		t.Fatalf("migrate database: %v", err)
	}

	// Ordinary reads and writes are not operational failures.
	if _, err := db.ExecContext(ctx, `INSERT INTO regions(id,name,enabled) VALUES ('mk','Миколаївщина',1)`); err != nil {
		t.Fatalf("insert region: %v", err)
	}
	var name string
	if err := db.QueryRowContext(ctx, `SELECT name FROM regions WHERE id='mk'`).Scan(&name); err != nil {
		t.Fatalf("read region: %v", err)
	}
	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("ping database: %v", err)
	}

	if got := storageFaultRecords(t, buf); len(got) != 0 {
		t.Fatalf("successful open/migrate/read/write emitted %d storage faults: %v", len(got), got)
	}
	if buf.Len() != 0 {
		t.Fatalf("successful storage operations emitted logs: %q", buf.String())
	}
}

func TestOpenPingFailureEmitsOneBoundedRecord(t *testing.T) {
	ctx := context.Background()
	logger, buf := captureOperational(t)
	// A directory cannot serve as a database file, so the connection fails.
	path := t.TempDir()

	db, err := store.Open(ctx, path, store.WithLogger(logger))
	if err == nil || db != nil {
		t.Fatalf("Open returned %v, %v; want nil database and error", db, err)
	}

	records := storageFaultRecords(t, buf)
	if len(records) != 1 {
		t.Fatalf("storage faults = %d, want 1; captured %q", len(records), buf.String())
	}
	record := records[0]
	if record["component"] != "storage" || record["stage"] != "open" || record["operation"] != "open" {
		t.Fatalf("record fields = %v, want component=storage stage=open operation=open", record)
	}
	if record["error_class"] != "internal" {
		t.Fatalf("error_class = %v, want internal", record["error_class"])
	}
	assertNoLeak(t, buf.String(), path, "_busy_timeout", "PRAGMA")
}

func TestOpenCanceledContextEmitsOneClassifiedRecord(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	logger, buf := captureOperational(t)

	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "canceled.db"), store.WithLogger(logger))
	if err == nil || db != nil {
		t.Fatalf("Open returned %v, %v; want nil database and error", db, err)
	}

	records := storageFaultRecords(t, buf)
	if len(records) != 1 {
		t.Fatalf("storage faults = %d, want 1; captured %q", len(records), buf.String())
	}
	if records[0]["error_class"] != "canceled" {
		t.Fatalf("error_class = %v, want canceled", records[0]["error_class"])
	}
	assertNoLeak(t, buf.String(), "context canceled", "canceled.db")
}

func TestMigrateClosedDatabaseEmitsOneLedgerRecord(t *testing.T) {
	ctx := context.Background()
	logger, buf := captureOperational(t)
	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "closed.db"))
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close database: %v", err)
	}

	if err := store.Migrate(ctx, db, store.WithLogger(logger)); err == nil {
		t.Fatal("Migrate on a closed database returned nil error")
	}

	records := storageFaultRecords(t, buf)
	if len(records) != 1 {
		t.Fatalf("storage faults = %d, want 1; captured %q", len(records), buf.String())
	}
	record := records[0]
	if record["component"] != "storage" || record["stage"] != "ledger" || record["operation"] != "migrate" {
		t.Fatalf("record fields = %v, want component=storage stage=ledger operation=migrate", record)
	}
	if record["error_class"] != "internal" {
		t.Fatalf("error_class = %v, want internal", record["error_class"])
	}
	assertNoLeak(t, buf.String(), "schema_migrations", "database is closed")
}

func TestOpenMigrationFailureEmitsOneRecordAndCloses(t *testing.T) {
	ctx := context.Background()
	logger, buf := captureOperational(t)
	path := filepath.Join(t.TempDir(), "conflict.db")
	raw, err := sql.Open("turso", path)
	if err != nil {
		t.Fatalf("open raw database: %v", err)
	}
	defer raw.Close()
	if _, err := raw.ExecContext(ctx, `CREATE TABLE queues(conflict TEXT)`); err != nil {
		t.Fatalf("seed conflicting schema: %v", err)
	}

	db, err := store.Open(ctx, path, store.WithLogger(logger))
	if err == nil || db != nil {
		t.Fatalf("Open returned %v, %v; want nil database and migration error", db, err)
	}

	records := storageFaultRecords(t, buf)
	if len(records) != 1 {
		t.Fatalf("storage faults = %d, want 1; captured %q", len(records), buf.String())
	}
	record := records[0]
	if record["component"] != "storage" || record["stage"] != "migrate" || record["operation"] != "migrate" {
		t.Fatalf("record fields = %v, want component=storage stage=migrate operation=migrate", record)
	}
	if record["error_class"] != "internal" {
		t.Fatalf("error_class = %v, want internal", record["error_class"])
	}
	if !strings.Contains(err.Error(), "migration") {
		t.Fatalf("returned error %q lost the migration context", err)
	}
	assertNoLeak(t, buf.String(), path, "CREATE TABLE", "CREATE INDEX", "schema_migrations")
}

func TestOpenEmptyPathEmitsOneRecord(t *testing.T) {
	logger, buf := captureOperational(t)
	db, err := store.Open(context.Background(), "", store.WithLogger(logger))
	if err == nil || db != nil {
		t.Fatalf("Open returned %v, %v; want nil database and error", db, err)
	}
	records := storageFaultRecords(t, buf)
	if len(records) != 1 {
		t.Fatalf("storage faults = %d, want 1; captured %q", len(records), buf.String())
	}
}

func assertNoLeak(t *testing.T, captured, path string, forbidden ...string) {
	t.Helper()
	if path != "" && strings.Contains(captured, path) {
		t.Fatalf("captured record leaked the database path %q: %s", path, captured)
	}
	for _, value := range forbidden {
		if strings.Contains(captured, value) {
			t.Fatalf("captured record leaked raw text %q: %s", value, captured)
		}
	}
}
