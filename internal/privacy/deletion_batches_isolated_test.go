package privacy_test

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"

	"energy-mk/internal/privacy"
)

func TestBoundDeletionSettlesAllProfilesBeforeCommit(t *testing.T) {
	ctx := context.Background()
	db, err := sql.Open("turso", filepath.Join(t.TempDir(), "deletion.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	for _, q := range []string{
		`CREATE TABLE users(id INTEGER PRIMARY KEY, deletion_requested INTEGER DEFAULT 0, updated_at TEXT)`,
		`CREATE TABLE profiles(id INTEGER PRIMARY KEY, user_id INTEGER, deletion_requested INTEGER DEFAULT 0, updated_at TEXT)`,
		`CREATE TABLE deletion_requests(id TEXT PRIMARY KEY, user_id INTEGER UNIQUE, requested_at TEXT, state TEXT)`,
		`CREATE TABLE audit_log(id TEXT PRIMARY KEY, actor TEXT, action TEXT, outcome TEXT, subject_ref TEXT, created_at TEXT)`,
		`CREATE TABLE notification_suppressions(user_id INTEGER)`,
		`CREATE TABLE notification_reason_catalogue(code TEXT, description_version INTEGER, description TEXT)`,
		`CREATE TABLE intents(id TEXT PRIMARY KEY, profile_id INTEGER, kind TEXT, state TEXT, send_started_at TEXT, updated_at TEXT)`,
		`CREATE TABLE deliveries(id TEXT PRIMARY KEY, intent_id TEXT, user_id INTEGER, state TEXT, diagnostic_version INTEGER, terminal_at TEXT, terminal_reason_code TEXT, terminal_description_version INTEGER, terminal_attempt INTEGER, retry_disposition TEXT, claimed_by TEXT, claimed_until TEXT, next_attempt_at TEXT, telegram_message_id INTEGER, sent_at TEXT, updated_at TEXT)`,
		`CREATE TABLE announcement_recipients(intent_id TEXT, state TEXT, updated_at TEXT)`,
		`INSERT INTO notification_reason_catalogue VALUES('deletion_requested',1,'Deletion requested')`,
		`INSERT INTO users(id) VALUES(7),(8)`,
		`INSERT INTO profiles(id,user_id) VALUES(1,7),(2,7),(3,8)`,
		`WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n<201)
		 INSERT INTO intents(id,profile_id,kind,state) SELECT printf('%03d',n),CASE WHEN n<=100 THEN 1 ELSE 2 END,'start','pending' FROM seq`,
		`INSERT INTO intents(id,profile_id,kind,state,send_started_at) VALUES ('claimed',1,'start','processing',NULL),('started',2,'start','processing','now'),('other',3,'start','pending',NULL)`,
		`INSERT INTO deliveries(id,intent_id,user_id,state,claimed_by) SELECT id,id,CASE WHEN profile_id=3 THEN 8 ELSE 7 END,CASE WHEN id IN ('201','claimed','started') THEN 'in_flight' ELSE 'pending' END,CASE WHEN id='claimed' THEN 'worker' END FROM intents`,
		`CREATE TRIGGER reject_second_batch BEFORE UPDATE ON deliveries WHEN OLD.id='101' BEGIN SELECT RAISE(ABORT,'settlement failed'); END`,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	svc, err := privacy.New(db, privacy.Options{})
	if err != nil {
		t.Fatal(err)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := svc.WithTx(tx).RequestDeletion(ctx, 7); err == nil {
		t.Fatal("second-batch failure not propagated")
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`DROP TRIGGER reject_second_batch`); err != nil {
		t.Fatal(err)
	}
	tx, err = db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if countTx(t, tx, `SELECT count(*) FROM deletion_requests`) != 0 || countTx(t, tx, `SELECT count(*) FROM deliveries WHERE state='cancelled'`) != 0 {
		t.Fatal("rollback left a partial deletion")
	}
	if _, err := svc.WithTx(tx).RequestDeletion(ctx, 7); err != nil {
		t.Fatal(err)
	}
	const cancelled = `SELECT count(*) FROM deliveries d JOIN intents i ON d.intent_id=i.id WHERE d.user_id=7 AND d.state='cancelled' AND i.state='cancelled' AND d.terminal_reason_code='deletion_requested' AND d.terminal_description_version=1 AND d.diagnostic_version=1 AND d.retry_disposition='not_applicable' AND d.terminal_at IS NOT NULL`
	if got := countTx(t, tx, cancelled); got != 201 {
		t.Fatalf("before commit: %d cancellations, want 201", got)
	}
	if countTx(t, tx, `SELECT count(*) FROM profiles WHERE user_id=7 AND deletion_requested=1`) != 2 || countTx(t, tx, `SELECT count(*) FROM deliveries WHERE terminal_reason_code IS NULL AND ((id IN ('claimed','started') AND state='in_flight') OR (id='other' AND state='pending'))`) != 3 {
		t.Fatal("incorrect profile or delivery scope")
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	var persisted int
	if err := db.QueryRow(cancelled).Scan(&persisted); err != nil || persisted != 201 {
		t.Fatalf("committed deletion reasons=%d err=%v", persisted, err)
	}
}
