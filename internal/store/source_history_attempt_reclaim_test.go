package store

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"
)

func directHistoryDB(t *testing.T, ddl ...string) *sql.DB {
	t.Helper()
	db, err := sql.Open("turso", filepath.Join(t.TempDir(), "history.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	db.SetMaxOpenConns(1)
	for _, q := range ddl {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	return db
}

func TestAttemptPressureReclaimsEligibleGroupNotRetainedBody(t *testing.T) {
	db := directHistoryDB(t,
		`CREATE TABLE source_storage_usage(id INTEGER PRIMARY KEY, attempts INTEGER CHECK(attempts<=100000), bodies INTEGER, compressed_bytes INTEGER, cleanup_group TEXT, cleanup_digest BLOB, cleanup_reason TEXT)`,
		`CREATE TABLE source_attempts(attempt_id TEXT PRIMARY KEY, fetch_group_id TEXT, source_id TEXT, region_id TEXT, endpoint_id TEXT, ordinal INTEGER, started_at INTEGER, expires_at INTEGER, protected_until INTEGER, coordinator INTEGER, evicting INTEGER DEFAULT 0)`,
		`CREATE INDEX source_attempt_expiry ON source_attempts(expires_at) WHERE coordinator=1`,
		`CREATE TABLE source_bodies(digest BLOB PRIMARY KEY, created_at INTEGER, expires_at INTEGER, gzip_bytes INTEGER, evicting INTEGER)`,
		`CREATE TABLE source_results(result_id TEXT,fetch_group_id TEXT)`,
		`CREATE TABLE source_result_attempts(result_id TEXT)`,
		`CREATE TABLE source_result_bodies(result_id TEXT,digest BLOB,availability TEXT)`,
		`CREATE TABLE source_publication_bodies(result_id TEXT,digest BLOB)`,
		`INSERT INTO source_attempts(attempt_id,fetch_group_id,started_at,expires_at,protected_until,coordinator) VALUES ('protected','p',1,900000,600000,1),('old','g',2,900000,2,1),('member','g',3,900000,3,0),('next','h',4,900000,4,1)`,
		`INSERT INTO source_bodies VALUES(zeroblob(32),1,900000,42,0)`,
		`INSERT INTO source_storage_usage VALUES(1,100000,1,42,NULL,NULL,NULL)`,
		`CREATE TRIGGER count_attempt AFTER INSERT ON source_attempts BEGIN UPDATE source_storage_usage SET attempts=attempts+1 WHERE id=1; END`,
	)
	err := ReserveSourceHistoryAttempt(context.Background(), db, SourceHistoryAttempt{ID: "new", GroupID: "fresh", Source: "official", Region: "mykolaiv", Endpoint: "gpv", Ordinal: 1, StartedAt: time.UnixMilli(500000), Coordinator: true})
	if err != nil {
		t.Fatalf("reserve at attempt cap: %v", err)
	}
	var attempts, kept, bodies int
	if err := db.QueryRow(`SELECT attempts,(SELECT count(*) FROM source_attempts WHERE attempt_id IN ('protected','next','new')),(SELECT count(*) FROM source_bodies WHERE digest=zeroblob(32) AND evicting=0) FROM source_storage_usage WHERE bodies=1 AND compressed_bytes=42 AND cleanup_group IS NULL`).Scan(&attempts, &kept, &bodies); err != nil {
		t.Fatal(err)
	}
	if attempts != 99999 || kept != 3 || bodies != 1 {
		t.Fatalf("attempt counter=%d retained attempts=%d bodies=%d", attempts, kept, bodies)
	}
}
