package store_test

import (
	"context"
	"database/sql"
	"path/filepath"
	"strings"
	"testing"

	"energy-mk/internal/store"
)

func openSchema(t *testing.T) *sql.DB {
	t.Helper()
	db, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "schema.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	return db
}
func execSQL(t *testing.T, db *sql.DB, query string, args ...any) {
	t.Helper()
	if _, err := db.ExecContext(context.Background(), query, args...); err != nil {
		t.Fatal(err)
	}
}
func rejectSQL(t *testing.T, db *sql.DB, query string, args ...any) {
	t.Helper()
	if _, err := db.ExecContext(context.Background(), query, args...); err == nil {
		t.Fatalf("accepted invalid write: %s", query)
	}
}
func seedQueue(t *testing.T, db *sql.DB) {
	t.Helper()
	execSQL(t, db, `INSERT INTO regions(id,name) VALUES ('mk','Mykolaiv')`)
	execSQL(t, db, `INSERT INTO operators(id,region_id,name) VALUES ('obl','mk','Operator')`)
	execSQL(t, db, `INSERT INTO queues(region_id,operator_id,queue_key) VALUES ('mk','obl','1.1')`)
}
func seedUser(t *testing.T, db *sql.DB) {
	t.Helper()
	execSQL(t, db, `INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (1,123,'2026-11-17T00:00:00Z','2026-11-17T00:00:00Z')`)
}

const snapshotSQL = `INSERT INTO snapshots(id,source_id,region_id,operator_id,queue_key,date_label,publication_state,fetched_at,first_observed_at,payload_version,canonical_digest) VALUES (?,'ranok','mk','obl','1.1','2026-11-17',?,'2026-11-16T22:00:00Z','2026-11-16T22:00:00Z','v1',?)`

func TestMigrationsCreateEveryContractTable(t *testing.T) {
	db := openSchema(t)
	tables := []string{"users", "profiles", "regions", "operators", "queues", "queue_mappings", "snapshots", "intervals", "source_health", "scheduler_leases", "intents", "deliveries", "delivery_attempts", "announcements", "announcement_recipients", "announcement_templates", "admin_users", "recovery_codes", "sessions", "audit_log", "audit_subject_map", "deletion_requests", "settings", "aggregates", "inbox_updates", "telegram_offset"}
	for _, table := range tables {
		var name string
		if err := db.QueryRowContext(context.Background(), `SELECT name FROM sqlite_master WHERE type='table' AND name=?`, table).Scan(&name); err != nil {
			t.Errorf("missing table %s: %v", table, err)
		}
	}
	var foreignKeys, busyTimeout int
	if err := db.QueryRowContext(context.Background(), `PRAGMA foreign_keys`).Scan(&foreignKeys); err != nil {
		t.Fatal(err)
	}
	if foreignKeys != 1 {
		t.Fatal("foreign keys not enabled")
	}
	if err := db.QueryRowContext(context.Background(), `PRAGMA busy_timeout`).Scan(&busyTimeout); err != nil {
		t.Fatal(err)
	}
	if busyTimeout != 5000 {
		t.Fatalf("busy timeout = %d", busyTimeout)
	}
}

func TestCoreConstraintsRejectConflictingProfilesAndMappings(t *testing.T) {
	db := openSchema(t)
	seedQueue(t, db)
	seedUser(t, db)
	const profile = `INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,active,created_at,updated_at) VALUES (?,1,'mk','obl','1.1',?,'2026-11-17T00:00:00Z','2026-11-17T00:00:00Z')`
	execSQL(t, db, profile, "p1", 1)
	rejectSQL(t, db, profile, "p2", 1)
	execSQL(t, db, profile, "p2", 0)
	const mapping = `INSERT INTO queue_mappings(source_id,region_id,operator_id,external_id,queue_key,verified_at) VALUES ('ranok','mk','obl','external-1','1.1','2026-11-17T00:00:00Z')`
	execSQL(t, db, mapping)
	rejectSQL(t, db, mapping)
	rejectSQL(t, db, `INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,created_at,updated_at) VALUES ('orphan',999,'mk','obl','1.1','now','now')`)
}

func TestSnapshotsPreserveIdentityStatesAndProvenance(t *testing.T) {
	db := openSchema(t)
	seedQueue(t, db)
	for i, state := range []string{"scheduled", "no_scheduled_outages", "unpublished", "unknown"} {
		execSQL(t, db, snapshotSQL, state, state, state)
		var gotState, date string
		if err := db.QueryRowContext(context.Background(), `SELECT publication_state,date_label FROM snapshots WHERE id=?`, state).Scan(&gotState, &date); err != nil {
			t.Fatal(err)
		}
		if gotState != state || date != "2026-11-17" {
			t.Fatalf("snapshot %d lost literal state/date", i)
		}
	}
	rejectSQL(t, db, snapshotSQL, "duplicate", "scheduled", "scheduled")
	rejectSQL(t, db, snapshotSQL, "invalid", "empty", "other")
	rejectSQL(t, db, `UPDATE snapshots SET has_published_at=1 WHERE id='scheduled'`)
	execSQL(t, db, `UPDATE snapshots SET has_published_at=1,published_at='2026-11-16T20:00:00Z',stale=1,offset_mismatch=1 WHERE id='scheduled'`)
	var published, observed, version, digest string
	var has, stale, offset int
	if err := db.QueryRowContext(context.Background(), `SELECT published_at,has_published_at,first_observed_at,payload_version,canonical_digest,stale,offset_mismatch FROM snapshots WHERE id='scheduled'`).Scan(&published, &has, &observed, &version, &digest, &stale, &offset); err != nil {
		t.Fatal(err)
	}
	if published != "2026-11-16T20:00:00Z" || has != 1 || observed != "2026-11-16T22:00:00Z" || version != "v1" || digest != "scheduled" || stale != 1 || offset != 1 {
		t.Fatal("provenance not preserved")
	}
}

func TestIntervalsRequireUTCAndKeepIdentityAcrossCertaintyChanges(t *testing.T) {
	db := openSchema(t)
	seedQueue(t, db)
	execSQL(t, db, snapshotSQL, "s1", "scheduled", "one")
	execSQL(t, db, snapshotSQL, "s2", "scheduled", "two")
	const insert = `INSERT INTO intervals(snapshot_id,interval_id,queue_key,date_label,start_utc,end_utc,certainty) VALUES (?,'stable-1','1.1','2026-11-17',?,? ,?)`
	execSQL(t, db, insert, "s1", "2026-11-17T21:00:00Z", "2026-11-18T01:00:00Z", "definite")
	execSQL(t, db, insert, "s2", "2026-11-17T21:00:00Z", "2026-11-18T01:00:00Z", "possible")
	rejectSQL(t, db, insert, "s1", "2026-11-17T21:00:00Z", "2026-11-18T01:00:00Z", "possible")
	execSQL(t, db, `DELETE FROM intervals WHERE snapshot_id='s2'`)
	rejectSQL(t, db, insert, "s2", "2026-11-17T23:00:00+02:00", "2026-11-18T03:00:00+02:00", "definite")
	rejectSQL(t, db, insert, "s2", "2026-11-18T01:00:00Z", "2026-11-17T21:00:00Z", "definite")
	var start, end string
	if err := db.QueryRowContext(context.Background(), `SELECT start_utc,end_utc FROM intervals WHERE snapshot_id='s1'`).Scan(&start, &end); err != nil {
		t.Fatal(err)
	}
	if start != "2026-11-17T21:00:00Z" || end != "2026-11-18T01:00:00Z" {
		t.Fatalf("stored instants = %s, %s", start, end)
	}
}

func TestIntentDeduplicationAndAuditPrivacy(t *testing.T) {
	db := openSchema(t)
	seedUser(t, db)
	const intent = `INSERT INTO intents(id,dedup_key,user_id,kind,payload,not_before,expires_at,created_at,updated_at) VALUES (?,'dedup',1,'start','{}','2026-11-17T00:00:00Z','2026-11-17T00:15:00Z','2026-11-17T00:00:00Z','2026-11-17T00:00:00Z')`
	execSQL(t, db, intent, "i1")
	rejectSQL(t, db, intent, "i2")
	rows, err := db.QueryContext(context.Background(), `PRAGMA table_info(audit_log)`)
	if err != nil {
		t.Fatal(err)
	}
	allowed := map[string]bool{"id": true, "actor": true, "action": true, "outcome": true, "subject_ref": true, "created_at": true, "content_hash": true, "previous_content_hash": true, "audience": true, "delivered_count": true, "failed_count": true, "skipped_count": true, "cancelled_count": true}
	for rows.Next() {
		var cid, notnull, pk int
		var name, typ string
		var def any
		if err := rows.Scan(&cid, &name, &typ, &notnull, &def, &pk); err != nil {
			t.Fatal(err)
		}
		if !allowed[name] {
			t.Errorf("unapproved audit column %q", name)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	rows.Close()
	execSQL(t, db, `INSERT INTO audit_subject_map(subject_ref,user_id) VALUES ('opaque',1)`)
	rejectSQL(t, db, `INSERT INTO audit_subject_map(subject_ref,user_id) VALUES ('other',1)`)
	execSQL(t, db, `INSERT INTO audit_log(id,actor,action,outcome,subject_ref,created_at) VALUES ('a1','admin','support_view','ok','opaque','2026-11-17T00:00:00Z')`)
	rejectSQL(t, db, `UPDATE audit_log SET outcome='changed' WHERE id='a1'`)
	rejectSQL(t, db, `DELETE FROM audit_log WHERE id='a1'`)
	execSQL(t, db, `DELETE FROM audit_subject_map WHERE user_id=1`)
	var count int
	if err := db.QueryRowContext(context.Background(), `SELECT COUNT(*) FROM audit_log WHERE subject_ref='opaque'`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatal("audit row did not survive subject unlink")
	}
}

func TestMigrateFailsWithoutPartialSchemaWhenLedgerIsInvalid(t *testing.T) {
	db := openSchema(t)
	execSQL(t, db, `DROP TABLE schema_migrations`)
	execSQL(t, db, `CREATE TABLE schema_migrations(broken TEXT)`)
	err := store.Migrate(context.Background(), db)
	if err == nil || !strings.Contains(err.Error(), "lookup migration") {
		t.Fatalf("migration error = %v", err)
	}
}

func TestDeliverySupportsTerminalOutcomesAndPayloadHash(t *testing.T) {
	db := openSchema(t)
	seedUser(t, db)
	execSQL(t, db, `INSERT INTO intents(id,dedup_key,user_id,kind,payload,payload_hash,not_before,expires_at,created_at,updated_at) VALUES ('i','k',1,'start','{}','hash','2026-11-17T00:00:00Z','2026-11-17T00:15:00Z','2026-11-17T00:00:00Z','2026-11-17T00:00:00Z')`)
	execSQL(t, db, `INSERT INTO deliveries(id,intent_id,user_id,chat_id,state,created_at,updated_at) VALUES ('d','i',1,123,'skipped','2026-11-17T00:00:00Z','2026-11-17T00:00:00Z')`)
	execSQL(t, db, `UPDATE deliveries SET state='blocked' WHERE id='d'`)
	execSQL(t, db, `UPDATE intents SET state='blocked' WHERE id='i'`)
}
