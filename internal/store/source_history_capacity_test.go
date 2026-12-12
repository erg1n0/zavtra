package store

import (
	"context"
	"path/filepath"
	"testing"
)

// Counter seeding isolates admission boundaries without creating 100,000 rows.
// Each mutation is rolled back; these are private disposable databases only.
func TestSourceHistoryGlobalCapacityRejectsIgnoreWithoutSideEffects(t *testing.T) {
	db, err := Open(context.Background(), filepath.Join(t.TempDir(), "capacity.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, tc := range []struct{ name, seed, insert string }{
		{"attempts", `UPDATE source_storage_usage SET attempts=100000`, `INSERT OR IGNORE INTO source_attempts(attempt_id,fetch_group_id,source_id,region_id,endpoint_id,ordinal,started_at,expires_at,protected_until,coordinator) VALUES('a','g','official','mykolaiv','gpv',1,0,2592000000,0,1)`},
		{"bodies", `UPDATE source_storage_usage SET bodies=100000`, `INSERT OR IGNORE INTO source_bodies(digest,format,raw_bytes,gzip_bytes,gzip,created_at,expires_at) VALUES(zeroblob(32),'json',1,1,zeroblob(1),0,1)`},
		{"compressed bytes", `UPDATE source_storage_usage SET compressed_bytes=67108864`, `INSERT OR IGNORE INTO source_bodies(digest,format,raw_bytes,gzip_bytes,gzip,created_at,expires_at) VALUES(zeroblob(32),'json',1,1,zeroblob(1),0,1)`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tx, err := db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			if _, err := tx.Exec(tc.seed); err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec(tc.insert); err == nil {
				t.Fatal("capacity bypassed with OR IGNORE")
			}
			var rows int
			if err := tx.QueryRow(`SELECT (SELECT count(*) FROM source_attempts)+(SELECT count(*) FROM source_bodies)`).Scan(&rows); err != nil || rows != 0 {
				t.Fatalf("partial admission %d: %v", rows, err)
			}
		})
	}
}

func TestSourceHistoryBodySizesAndIdentityAreImmutable(t *testing.T) {
	db, err := Open(context.Background(), filepath.Join(t.TempDir(), "body.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`INSERT INTO source_bodies(digest,format,raw_bytes,gzip_bytes,gzip,created_at,expires_at) VALUES(zeroblob(32),'json',1,1,zeroblob(1),0,1)`); err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		`UPDATE source_bodies SET raw_bytes=2`,
		`UPDATE source_bodies SET gzip_bytes=2,gzip=zeroblob(2)`,
		`UPDATE source_bodies SET expires_at=2`,
		`UPDATE source_bodies SET format='html'`,
		`INSERT INTO source_bodies(digest,format,raw_bytes,gzip_bytes,gzip,created_at,expires_at) VALUES(randomblob(32),'json',4194305,1,zeroblob(1),0,1)`,
		`INSERT INTO source_bodies(digest,format,raw_bytes,gzip_bytes,gzip,created_at,expires_at) VALUES(randomblob(32),'json',1,2,zeroblob(1),0,1)`,
	} {
		if _, err := db.Exec(q); err == nil {
			t.Fatalf("invalid body mutation admitted: %s", q)
		}
	}
	var bodies, bytes int
	if err := db.QueryRow(`SELECT bodies,compressed_bytes FROM source_storage_usage`).Scan(&bodies, &bytes); err != nil || bodies != 1 || bytes != 1 {
		t.Fatalf("usage %d %d: %v", bodies, bytes, err)
	}
}
