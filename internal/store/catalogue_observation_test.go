package store

import (
	"context"
	"database/sql"
	"path/filepath"
	"sort"
	"testing"
	"time"
)

func TestCatalogueLastObservedMigration(t *testing.T) {
	ctx := context.Background()
	// Explicit disposable path; no application configuration or environment DSN.
	db, err := sql.Open("turso", filepath.Join(t.TempDir(), "before015.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err := db.ExecContext(ctx, `CREATE TABLE schema_migrations(version TEXT PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	entries, err := migrations.ReadDir("migrations")
	if err != nil {
		t.Fatal(err)
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
	for _, entry := range entries {
		if entry.Name() >= "015_" {
			break
		}
		body, err := migrations.ReadFile("migrations/" + entry.Name())
		if err != nil {
			t.Fatal(err)
		}
		if err := applyMigration(ctx, db, entry.Name(), string(body)); err != nil {
			t.Fatalf("%s: %v", entry.Name(), err)
		}
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO snapshot_observations VALUES ('official','mykolaiv','mk','GAV','primary','digest','2026-12-01T10:00:00Z')`); err != nil {
		t.Fatal(err)
	}
	body, err := migrations.ReadFile("migrations/015_catalogue_last_observed.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, string(body)); err != nil {
		t.Fatal(err)
	}
	var first, last string
	if err := db.QueryRowContext(ctx, `SELECT first_observed_at,last_observed_at FROM snapshot_observations`).Scan(&first, &last); err != nil {
		t.Fatal(err)
	}
	if first != "2026-12-01T10:00:00Z" || last != first {
		t.Fatalf("backfill = %q, %q", first, last)
	}
	if _, err := db.ExecContext(ctx, `UPDATE snapshot_observations SET last_observed_at=NULL`); err != nil {
		t.Fatalf("nullable column: %v", err)
	}
}

func TestRecordCatalogueEvidenceRefresh(t *testing.T) {
	db, ctx := openEmergencyDB(t)
	at := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	clear := EmergencyCatalogue{State: EmergencyClear, Digest: "clear"}
	evidence := emergencyObservation(at, clear, clear)
	observation := CatalogueObservation{Source: evidence.Source, Region: evidence.Region, Operator: evidence.Operator, Role: "primary", Kind: "GAV", Digest: "clear", ObservedAt: at}
	for _, offset := range []time.Duration{0, time.Hour, time.Hour, 0, -time.Hour} {
		observation.ObservedAt = at.Add(offset)
		if _, err := RecordCatalogueEvidence(ctx, db, []CatalogueObservation{observation}, evidence); err != nil {
			t.Fatal(err)
		}
	}
	var first, last string
	if err := db.QueryRowContext(ctx, `SELECT first_observed_at,last_observed_at FROM snapshot_observations`).Scan(&first, &last); err != nil {
		t.Fatal(err)
	}
	if first != formatEmergencyTime(at) || last != formatEmergencyTime(at.Add(time.Hour)) {
		t.Fatalf("first,last = %q,%q", first, last)
	}
}
