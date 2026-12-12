package store

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"
)

func TestSuppressionDateReasonAndDeletionBounds(t *testing.T) {
	db := suppressionDB(t)
	f := suppressionFact()
	// Kyiv day is already Dec 11 while UTC remains Dec 10.
	f.DecidedAt = time.Date(2026, 12, 10, 23, 30, 0, 0, time.UTC)
	for _, date := range []string{"2026-12-10", "2026-12-11", "2026-12-12"} {
		f.TargetDate = date
		if _, inserted, err := admitSuppression(db, f); err != nil || !inserted {
			t.Fatalf("allowed date %s: %v %v", date, inserted, err)
		}
	}
	for _, date := range []string{"2026-12-09", "2026-12-13", "2026-02-30"} {
		f.TargetDate = date
		var mapping *DecisionMappingError
		if _, _, err := admitSuppression(db, f); !errors.As(err, &mapping) {
			t.Fatalf("invalid date accepted: %v", err)
		}
	}
	f = suppressionFact()
	f.Reason = "delivery_rejected"
	var mapping *DecisionMappingError
	if _, _, err := admitSuppression(db, f); !errors.As(err, &mapping) {
		t.Fatalf("terminal-only reason accepted: %v", err)
	}
	f = suppressionFact()
	f.UserID = 2
	if _, inserted, err := admitSuppression(db, f); err != nil || inserted {
		t.Fatalf("wrong owner: %v %v", inserted, err)
	}
	if _, err := db.Exec(`UPDATE users SET deletion_requested=1 WHERE id=1`); err != nil {
		t.Fatal(err)
	}
	f = suppressionFact()
	if _, inserted, err := admitSuppression(db, f); err != nil || inserted {
		t.Fatalf("deletion admission: %v %v", inserted, err)
	}
	if _, err := db.Exec(`DELETE FROM users WHERE id=1`); err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{`SELECT count(*) FROM notification_suppressions`, `SELECT row_count FROM notification_suppression_totals WHERE singleton=1`, `SELECT count(*) FROM notification_suppression_profile_counts`, `SELECT count(*) FROM notification_suppression_day_counts`} {
		var count int
		if err := db.QueryRow(q).Scan(&count); err != nil || count != 0 {
			t.Fatalf("cascade accounting %d: %v", count, err)
		}
	}
}

func TestSuppressionFractionalExpiryAndRollback(t *testing.T) {
	db := suppressionDB(t)
	f := suppressionFact()
	f.ExpiresAt = f.DecidedAt.Add(time.Millisecond)
	if _, inserted, err := admitSuppression(db, f); err != nil || !inserted {
		t.Fatalf("fractional expiry: %v %v", inserted, err)
	}
	rollback := errors.New("fixture rollback")
	f.TriggerSlot = f.TriggerSlot.Add(time.Hour)
	err := WithTx(context.Background(), db, func(tx *sql.Tx) error {
		if _, _, err := AdmitSuppressionTx(context.Background(), tx, f); err != nil {
			return err
		}
		return rollback
	})
	if !errors.Is(err, rollback) {
		t.Fatal(err)
	}
	var count int
	if err := db.QueryRow(`SELECT row_count FROM notification_suppression_totals WHERE singleton=1`).Scan(&count); err != nil || count != 1 {
		t.Fatalf("rollback count %d %v", count, err)
	}
}

func TestSuppressionUpgradeFrom018(t *testing.T) {
	ctx := context.Background()
	db, err := sql.Open("turso", filepath.Join(t.TempDir(), "prior.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(`PRAGMA foreign_keys=ON`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE schema_migrations(version TEXT PRIMARY KEY,applied_at TEXT NOT NULL DEFAULT '')`); err != nil {
		t.Fatal(err)
	}
	entries, err := migrations.ReadDir("migrations")
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.Name() >= "019" {
			continue
		}
		body, err := migrations.ReadFile("migrations/" + entry.Name())
		if err != nil {
			t.Fatal(err)
		}
		if err := applyMigration(ctx, db, entry.Name(), string(body)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Exec(`INSERT INTO users(id,chat_id,created_at,updated_at) VALUES(1,1,'now','now')`); err != nil {
		t.Fatal(err)
	}
	if err := Migrate(ctx, db); err != nil {
		t.Fatal(err)
	}
	if err := Migrate(ctx, db); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := db.QueryRow(`SELECT count(*) FROM users`).Scan(&count); err != nil || count != 1 {
		t.Fatalf("upgrade data %d %v", count, err)
	}
	if err := db.QueryRow(`SELECT row_count FROM notification_suppression_totals WHERE singleton=1`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("upgrade counter %d %v", count, err)
	}
}
