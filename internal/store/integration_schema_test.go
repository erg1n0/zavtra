package store_test

import (
	"context"
	"testing"
)

func TestIntegrationSchemaPreservesDurableObservationsAndAuditHistory(t *testing.T) {
	db := openSchema(t)
	const observation = `INSERT INTO snapshot_observations(source_id,region_id,operator_id,queue_key,date_label,digest,first_observed_at) VALUES ('ranok','mk','obl','1.1','2026-11-17',?,?)`
	execSQL(t, db, observation, "digest-a", "2026-11-17T00:00:00Z")
	rejectSQL(t, db, observation, "digest-a", "2026-11-17T01:00:00Z")
	execSQL(t, db, observation, "digest-b", "2026-11-17T01:00:00Z")
	rejectSQL(t, db, observation, "digest-c", nil)
	var observed string
	if err := db.QueryRowContext(context.Background(), `SELECT first_observed_at FROM snapshot_observations WHERE digest='digest-a'`).Scan(&observed); err != nil {
		t.Fatal(err)
	}
	if observed != "2026-11-17T00:00:00Z" {
		t.Fatalf("first observation = %q", observed)
	}
	seedQueue(t, db)
	seedUser(t, db)
	execSQL(t, db, `INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,created_at,updated_at) VALUES ('p',1,'mk','obl','1.1','now','now')`)
	var cleared *string
	if err := db.QueryRowContext(context.Background(), `SELECT pause_cleared_at FROM profiles WHERE id='p'`).Scan(&cleared); err != nil {
		t.Fatal(err)
	}
	if cleared != nil {
		t.Fatal("new profile has pause clearance")
	}
	execSQL(t, db, `UPDATE profiles SET pause_cleared_at='2026-11-17T01:00:00Z' WHERE id='p'`)
	execSQL(t, db, `INSERT INTO audit_log(id,actor,action,outcome,created_at,content_hash,previous_content_hash) VALUES ('a','admin','edit','ok','now','new','old')`)
	var previous string
	if err := db.QueryRowContext(context.Background(), `SELECT previous_content_hash FROM audit_log WHERE id='a'`).Scan(&previous); err != nil {
		t.Fatal(err)
	}
	if previous != "old" {
		t.Fatalf("previous hash = %q", previous)
	}
	rejectSQL(t, db, `UPDATE audit_log SET previous_content_hash='changed' WHERE id='a'`)
	rejectSQL(t, db, `DELETE FROM audit_log WHERE id='a'`)
	execSQL(t, db, `INSERT INTO inbox_updates(update_id,payload,received_at) VALUES (1,'{}','now')`)
	var failed, reason *string
	if err := db.QueryRowContext(context.Background(), `SELECT failed_at,failure_reason FROM inbox_updates WHERE update_id=1`).Scan(&failed, &reason); err != nil {
		t.Fatal(err)
	}
	if failed != nil || reason != nil {
		t.Fatal("new update marked failed")
	}
}
