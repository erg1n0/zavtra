package store

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
)

func TestRegionActivationMigrationPreservesLegacyHistory(t *testing.T) {
	ctx := context.Background()
	// The target is a new, test-owned local file; no application configuration is read.
	db, err := sql.Open("turso", filepath.Join(t.TempDir(), "region-upgrade.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, q, args...); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	assert := func(q, want string) {
		t.Helper()
		var got string
		if err := db.QueryRowContext(ctx, q).Scan(&got); err != nil {
			t.Fatal(err)
		}
		if got != want {
			t.Fatalf("%s = %q, want %q", q, got, want)
		}
	}
	exec(`PRAGMA foreign_keys=ON`)
	exec(`CREATE TABLE schema_migrations(version TEXT PRIMARY KEY, applied_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)`)
	entries, err := migrations.ReadDir("migrations")
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.IsDir() || entry.Name() >= "012" {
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
	assert(`SELECT count(*) FROM schema_migrations`, "11")
	exec(`INSERT INTO regions(id,name) VALUES ('r','R'),('s','S')`)
	exec(`INSERT INTO operators(id,region_id,name) VALUES ('o','r','O'),('os','s','OS')`)
	exec(`INSERT INTO queues(region_id,operator_id,queue_key) VALUES ('r','o','q'),('s','os','q')`)
	exec(`INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (1,1,'old','old')`)
	exec(`INSERT INTO profiles(id,user_id,profile_name,region_id,operator_id,queue_key,created_at,updated_at) VALUES ('p',1,'home','r','o','q','old','old'),('ps',1,'work','s','os','q','old','old')`)
	exec(`INSERT INTO publication_journal(source,region,operator,queue,date_label,state,intervals_json,digest,fetched_at,last_seen_at,created_at) VALUES
 ('legacy','r','o','q','2026-11-30','scheduled','[]','legacy-r','old','old','old'),
 ('legacy','s','os','q','2026-11-30','scheduled','[]','legacy-s','old','old','old'),
 ('official','r','o','q','2026-11-30','scheduled','[]','official-r','old','old','old'),
 ('official','s','os','q','2026-11-30','scheduled','[]','official-s','old','old','old')`)
	exec(`INSERT INTO source_activation VALUES (1,'legacy','activation-time',7)`)
	if err := Migrate(ctx, db); err != nil {
		t.Fatal(err)
	}
	assert(`SELECT region_id||':'||source_id||':'||activated_at||':'||epoch FROM source_activation WHERE id=1`, ":legacy:activation-time:7")
	assert(`SELECT count(*) FROM publication_journal`, "4")
	assert(`SELECT count(*) FROM scope_watermarks WHERE source='legacy' AND baseline_at='activation-time'`, "2")
	exec(`INSERT INTO source_activation(region_id,source_id,activated_at,epoch) VALUES ('r','official','regional-time',1)`)
	assert(`SELECT group_concat(digest,',') FROM (SELECT digest FROM active_usable_publications ORDER BY region)`, "official-r,legacy-s")
	assert(`SELECT count(*) FROM scope_watermarks WHERE source='official' AND region='r' AND baseline_at='regional-time'`, "1")
	assert(`SELECT count(*) FROM scope_watermarks WHERE source='official' AND region='s'`, "0")
	// Updating the fallback must not reset a region with an explicit activation.
	exec(`UPDATE source_activation SET source_id='official',activated_at='global-time',epoch=8 WHERE region_id=''`)
	assert(`SELECT baseline_at FROM scope_watermarks WHERE profile_id='p' AND source='official'`, "regional-time")
	assert(`SELECT baseline_at FROM scope_watermarks WHERE profile_id='ps' AND source='official'`, "global-time")
	exec(`UPDATE profiles SET active=0 WHERE id='p'`)
	assert(`SELECT count(*) FROM scope_watermarks WHERE profile_id='p' AND source='official'`, "0")
	exec(`UPDATE profiles SET active=1,updated_at='reactivated' WHERE id='p'`)
	assert(`SELECT baseline_at FROM scope_watermarks WHERE profile_id='p' AND source='official'`, "reactivated")
	exec(`INSERT INTO publication_journal(source,region,operator,queue,date_label,state,intervals_json,digest,fetched_at,last_seen_at,created_at,unavailable_reason) VALUES ('official','r','o','q','2026-11-30','unpublished','[]','suspended','new','new','new','suspended')`)
	assert(`SELECT count(*) FROM active_usable_publications WHERE region='r'`, "0")
	assert(`SELECT count(*) FROM scope_watermarks WHERE profile_id='p' AND source='official'`, "0")
	assert(`SELECT count(*) FROM scope_watermarks WHERE profile_id='ps' AND source='official'`, "1")
	if err := Migrate(ctx, db); err != nil {
		t.Fatal(err)
	}
	assert(`SELECT count(*) FROM schema_migrations`, "14")
}
