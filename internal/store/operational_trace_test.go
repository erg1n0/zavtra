package store

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"log/slog"
	"path/filepath"
	"testing"

	"energy-mk/internal/logging"
)

func TestOpenReportsEmbeddedMigrationScanAtDebug(t *testing.T) {
	entries, err := migrations.ReadDir("migrations")
	if err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&output, &slog.HandlerOptions{Level: slog.LevelDebug}))
	db, err := Open(context.Background(), filepath.Join(t.TempDir(), "test.db"), WithLogger(log))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	var record map[string]any
	if err := json.Unmarshal(output.Bytes(), &record); err != nil {
		t.Fatalf("summary: %q: %v", output.String(), err)
	}
	if record["msg"] != "storage open summary" || record["level"] != "DEBUG" || record["component"] != "storage" || record["count"] != float64(len(entries)) {
		t.Fatalf("unexpected summary: %s", output.String())
	}
}

func TestOpenMigrationFailureDoesNotReportSuccess(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "conflict.db")
	raw, err := sql.Open("turso", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = raw.Close() })
	if _, err := raw.ExecContext(ctx, `CREATE TABLE queues(conflict TEXT)`); err != nil {
		t.Fatal(err)
	}

	var output bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&output, &slog.HandlerOptions{Level: slog.LevelDebug}))
	db, err := Open(ctx, path, WithLogger(log))
	if err == nil || db != nil {
		if db != nil {
			_ = db.Close()
		}
		t.Fatalf("Open returned database=%v error=%v; want migration failure", db, err)
	}

	decoder := json.NewDecoder(&output)
	var records []map[string]any
	for decoder.More() {
		var record map[string]any
		if err := decoder.Decode(&record); err != nil {
			t.Fatal(err)
		}
		if record["msg"] == logging.MsgStoreOpenSummary {
			t.Fatal("failed migration emitted a success summary")
		}
		records = append(records, record)
	}
	if len(records) != 1 || records[0]["msg"] != logging.MsgInternalStorageFault ||
		records[0]["level"] != "ERROR" || records[0]["stage"] != "migrate" ||
		records[0]["operation"] != "migrate" || records[0]["error_class"] != "internal" {
		t.Fatalf("unexpected migration failure records: %#v", records)
	}
	var count int
	if err := raw.QueryRowContext(ctx, `SELECT COUNT(*) FROM schema_migrations`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatal("failed migration recorded as applied")
	}
	if err := raw.QueryRowContext(ctx, `SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='users'`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatal("failed migration left partial core tables")
	}
}

func TestJournalGapDoesNotExposeScope(t *testing.T) {
	db, ctx := batchTestDB(t)
	insertWatermark(t, db, ctx, 4, nil)
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	var output bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&output, nil))
	result, err := ConsumeJournal(ctx, tx, BatchScope{ProfileID: "p", Source: "ranok", Region: "r", Operator: "o", Queue: "q", DateLabel: "2026-11-23"}, log, nil)
	if err != nil || !result.Gap {
		t.Fatalf("gap=%v error=%v", result.Gap, err)
	}
	var record map[string]any
	if err := json.Unmarshal(output.Bytes(), &record); err != nil {
		t.Fatal(err)
	}
	if record["msg"] != "batch journal history gap" || record["component"] != "storage" || record["stage"] != "ledger" || record["reason"] != "storage_fault" || record["scope"] != nil {
		t.Fatalf("unsafe gap record: %s", output.String())
	}
}
