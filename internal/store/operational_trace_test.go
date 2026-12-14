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

// Upgrade fixtures apply individual units to reproduce historical schemas.
func applyMigration(ctx context.Context, db *sql.DB, version, body string) error {
	var pass migrationPass
	return pass.applyMigration(ctx, db, version, body)
}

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
	if err := Migrate(context.Background(), db, WithLogger(log)); err != nil {
		t.Fatal(err)
	}
	n := float64(len(entries))
	var passes, committed, skipped int
	dec := json.NewDecoder(&output)
	for dec.More() {
		var record map[string]any
		if err := dec.Decode(&record); err != nil {
			t.Fatal(err)
		}
		if record["msg"] == "database transaction" {
			if record["operation"] != "migration" || record["duration_ms"] == nil || record["wait_ms"] != nil {
				t.Fatalf("migration observation %v", record)
			}
			switch record["outcome"] {
			case "committed":
				if record["affected_rows"] != nil || passes != 0 {
					t.Fatalf("unproven migration count or repeated commit: %v", record)
				}
				committed++
			case "skipped":
				if record["affected_rows"] != float64(0) || record["rollback"] != "rolled_back" || passes != 1 {
					t.Fatalf("bad migration skip: %v", record)
				}
				skipped++
			}
		}
		if record["msg"] != logging.MsgStoreOpenSummary {
			continue
		}
		if passes > 1 || record["scanned"] != n || record["applied"] != n*float64(1-passes) || record["skipped"] != n*float64(passes) || record["duration_ms"] == nil || record["outcome"] != "success" || record["component"] != "storage" {
			t.Fatalf("unexpected pass %d: %v", passes, record)
		}
		passes++
	}
	if committed != len(entries) || skipped != len(entries) {
		t.Fatalf("migration units committed=%d skipped=%d", committed, skipped)
	}
	if passes != 2 {
		t.Fatalf("migration passes: %d", passes)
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
	var summaries, failed int
	for decoder.More() {
		var record map[string]any
		if err := decoder.Decode(&record); err != nil {
			t.Fatal(err)
		}
		if record["msg"] == logging.MsgStoreOpenSummary {
			summaries++
			if record["outcome"] != "failed" || record["applied"] != float64(0) || record["scanned"] != float64(1) {
				t.Fatalf("unexpected failure summary %v", record)
			}
		} else if record["msg"] == "database transaction" {
			if record["stage"] != "migrate" || record["outcome"] != "failed" || record["rollback"] != "rolled_back" {
				t.Fatalf("bad failed unit: %v", record)
			}
			failed++
		} else if record["level"] != "DEBUG" {
			records = append(records, record)
		}
	}
	if failed != 1 {
		t.Fatalf("failed unit count %d", failed)
	}
	if summaries != 1 {
		t.Fatalf("failure summaries: %d", summaries)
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
