package store

import (
	"context"
	"database/sql"
	"io/fs"
	"path/filepath"
	"testing"
	"time"
)

func TestChangeBatchMigrationSeedsCurrentState(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "upgrade.db")
	db, err := sql.Open("turso", path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { db.Close() }()
	db.SetMaxOpenConns(1)
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`CREATE TABLE schema_migrations(version TEXT PRIMARY KEY)`)
	names, err := fs.Glob(migrations, "migrations/00[1-6]_*.sql")
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range names {
		body, err := migrations.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		if err := applyMigration(ctx, db, filepath.Base(name), string(body)); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (7,7,'old','old')`)
	exec(`INSERT INTO regions(id,name) VALUES ('r','Region')`)
	exec(`INSERT INTO operators(id,region_id,name) VALUES ('o','r','Operator')`)
	exec(`INSERT INTO queues(region_id,operator_id,queue_key) VALUES ('r','o','q')`)
	exec(`INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,dnd_start,dnd_end,notifications_enabled,created_at,updated_at)
VALUES ('p',7,'r','o','q','22:00','07:00',0,'old','old')`)
	exec(`INSERT INTO snapshots(id,source_id,region_id,operator_id,queue_key,date_label,publication_state,fetched_at,first_observed_at,payload_version,canonical_digest)
VALUES ('old','ranok','r','o','q','2026-11-23','no_scheduled_outages','2026-11-23T08:00:00Z','2026-11-23T08:00:00Z','1','old'),
       ('current','ranok','r','o','q','2026-11-23','scheduled','2026-11-23T09:00:00Z','2026-11-23T09:00:00Z','1','current')`)
	exec(`INSERT INTO intervals(snapshot_id,interval_id,queue_key,date_label,start_utc,end_utc,certainty)
VALUES ('current','i','q','2026-11-23','2026-11-23T12:00:00Z','2026-11-23T13:00:00Z','definite')`)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	for _, query := range []string{
		`SELECT seq,source,region,operator,queue,date_label,state,intervals_json,digest,fetched_at,published_at,last_seen_at,created_at FROM publication_journal LIMIT 0`,
		`SELECT id,user_id,kind,effective_from,effective_to,payload,captured_at FROM profile_policy_history LIMIT 0`,
		`SELECT profile_id,region,operator,queue,date_label,journal_seq,windows_json,baseline_seq,updated_at FROM scope_watermarks LIMIT 0`,
		`SELECT profile_id,region,operator,queue,date_label,event_key,observed_at,source_revision,kind,old_window,new_window,route,routed_intent_key,consumed_by FROM batch_events LIMIT 0`,
		`SELECT id,profile_id,region,operator,queue,date_label,source,state,baseline_seq,baseline_windows,first_edit_at,deadline,reserved_seq,reserved_windows,close_reason,suppressed_at,suppress_reason FROM change_batches LIMIT 0`,
	} {
		exec(query)
	}
	assertCount := func(query string, want int) {
		t.Helper()
		var got int
		if err := db.QueryRowContext(ctx, query).Scan(&got); err != nil || got != want {
			t.Fatalf("%s: got %d, want %d, err %v", query, got, want, err)
		}
	}
	assertCount(`SELECT COUNT(*) FROM publication_journal`, 1)
	assertCount(`SELECT COUNT(*) FROM scope_watermarks`, 1)
	assertCount(`SELECT COUNT(*) FROM profile_policy_history`, 2)
	assertCount(`SELECT COUNT(*) FROM batch_events`, 0)
	assertCount(`SELECT COUNT(*) FROM change_batches`, 0)
	var digest, windows, baselineWindows string
	var seq, baseline, consumed int64
	if err := db.QueryRowContext(ctx, `SELECT j.digest,j.intervals_json,j.seq,w.baseline_seq,w.journal_seq,w.windows_json
FROM scope_watermarks w JOIN publication_journal j ON j.seq=w.baseline_seq
WHERE w.profile_id='p' AND w.region='r' AND w.operator='o' AND w.queue='q' AND w.date_label='2026-11-23'`).Scan(&digest, &windows, &seq, &baseline, &consumed, &baselineWindows); err != nil {
		t.Fatal(err)
	}
	if digest != "current" || windows != `[{"start":"2026-11-23T12:00:00Z","end":"2026-11-23T13:00:00Z","certainty":"definite"}]` || baselineWindows != windows || seq <= 0 || baseline != seq || consumed != seq {
		t.Fatalf("incorrect baseline: %q %q %q %d/%d/%d", digest, windows, baselineWindows, seq, baseline, consumed)
	}
	var captured string
	if err := db.QueryRowContext(ctx, `SELECT captured_at FROM profile_policy_history WHERE user_id=7 AND kind='quiet' AND effective_from=captured_at AND effective_to IS NULL`).Scan(&captured); err != nil {
		t.Fatal(err)
	}
	if _, err := time.Parse(time.RFC3339Nano, captured); err != nil {
		t.Fatal(err)
	}
	assertCount(`SELECT COUNT(*) FROM sqlite_schema WHERE type='index' AND tbl_name='change_batches' AND sql LIKE '%WHERE state != ''closed''%'`, 1)
	assertCount(`SELECT COUNT(*) FROM sqlite_schema WHERE type='index' AND tbl_name='change_batches' AND sql LIKE '%(state, deadline)%'`, 1)
}
