package store

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"
)

func suppressionDB(t *testing.T) *sql.DB {
	t.Helper()
	// Owned disposable file; no application configuration or environment is read.
	db, err := Open(context.Background(), filepath.Join(t.TempDir(), "suppressions.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	for _, q := range []string{
		`INSERT INTO users(id,chat_id,created_at,updated_at) VALUES(1,1,'now','now')`,
		`INSERT INTO regions(id,name) VALUES('r','region')`,
		`INSERT INTO operators(id,region_id,name) VALUES('o','r','operator')`,
		`INSERT INTO queues(region_id,operator_id,queue_key) VALUES('r','o','1.1')`,
		`INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,created_at,updated_at) VALUES('p',1,'r','o','1.1','now','now')`,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	return db
}

func suppressionFact() Suppression {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	return Suppression{UserID: 1, ProfileID: "p", Kind: "quiet_prewindow", BoundaryKind: "pre", TargetDate: "2026-12-11", TriggerSlot: now, Source: "official", Region: "r", Operator: "o", Queue: "1.1", SourceEpoch: 1, Reason: "snapshot_absent", DecidedAt: now, ExpiresAt: now.Add(180 * 24 * time.Hour)}
}

func admitSuppression(db *sql.DB, f Suppression) (string, bool, error) {
	var id string
	var inserted bool
	err := WithTx(context.Background(), db, func(tx *sql.Tx) error {
		var err error
		id, inserted, err = AdmitSuppressionTx(context.Background(), tx, f)
		return err
	})
	return id, inserted, err
}

func TestSuppressionIdentityAndImmutableReason(t *testing.T) {
	db := suppressionDB(t)
	f := suppressionFact()
	id, inserted, err := admitSuppression(db, f)
	if err != nil || !inserted || len(id) != 32 {
		t.Fatalf("insert: %q %v %v", id, inserted, err)
	}
	f.Reason = "snapshot_stale"
	f.SourceEpoch = 2
	f.DecidedAt = f.DecidedAt.Add(time.Minute)
	again, inserted, err := admitSuppression(db, f)
	if err != nil || inserted || again != id {
		t.Fatalf("duplicate: %q %v %v", again, inserted, err)
	}
	var reason string
	if err := db.QueryRow(`SELECT reason_code FROM notification_suppressions WHERE id=?`, id).Scan(&reason); err != nil || reason != "snapshot_absent" {
		t.Fatalf("persisted reason %q: %v", reason, err)
	}
}

func TestSuppressionCaps(t *testing.T) {
	for _, scope := range []string{"profile_day", "profile", "global"} {
		t.Run(scope, func(t *testing.T) {
			db := suppressionDB(t)
			f := suppressionFact()
			// Seed only the global boundary; smaller bounds use actual rows.
			count := 16
			if scope == "profile" {
				count = 512
			}
			if scope == "global" {
				count = 1
				if _, err := db.Exec(`UPDATE notification_suppression_totals SET row_count=99999 WHERE singleton=1`); err != nil {
					t.Fatal(err)
				}
			}
			var firstID string
			err := WithTx(context.Background(), db, func(tx *sql.Tx) error {
				for i := range count {
					candidate := f
					candidate.DecidedAt = f.DecidedAt.AddDate(0, 0, i/16)
					candidate.TargetDate = candidate.DecidedAt.Format(time.DateOnly)
					candidate.TriggerSlot = f.TriggerSlot.Add(time.Duration(i) * time.Minute)
					id, inserted, err := AdmitSuppressionTx(context.Background(), tx, candidate)
					if err != nil {
						return err
					}
					if !inserted {
						t.Fatal("candidate not inserted")
					}
					if i == 0 {
						firstID = id
					}
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			extra := f
			extra.TargetDate = f.DecidedAt.Format(time.DateOnly)
			extra.TriggerSlot = f.TriggerSlot.Add(999 * time.Minute)
			if scope == "profile" {
				extra.DecidedAt = f.DecidedAt.AddDate(0, 0, 33)
				extra.TargetDate = extra.DecidedAt.Format(time.DateOnly)
			}
			_, inserted, err := admitSuppression(db, extra)
			var capErr *SuppressionCapacityError
			if inserted || !errors.As(err, &capErr) || capErr.Scope != scope {
				t.Fatalf("capacity %v %v", inserted, err)
			}
			// A duplicate remains idempotent even at capacity.
			original := f
			original.TargetDate = f.DecidedAt.Format(time.DateOnly)
			id, inserted, err := admitSuppression(db, original)
			if err != nil || inserted || id != firstID {
				t.Fatalf("duplicate at capacity %q %v %v", id, inserted, err)
			}
			if _, err := db.Exec(`DELETE FROM notification_suppressions WHERE id=?`, firstID); err != nil {
				t.Fatal(err)
			}
			if _, inserted, err := admitSuppression(db, extra); err != nil || !inserted {
				t.Fatalf("capacity released: %v %v", inserted, err)
			}
		})
	}
}
