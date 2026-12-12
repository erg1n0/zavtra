package store

import (
	"context"
	"database/sql"
	"errors"
	"io/fs"
	"path/filepath"
	"testing"
	"time"

	"energy-mk/internal/schedule/model"
)

func TestSourceScopingMigrationPreservesHistory(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "upgrade.db")
	db, err := sql.Open("turso", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if db != nil {
			if err := db.Close(); err != nil {
				t.Error(err)
			}
		}
	})
	db.SetMaxOpenConns(1)
	exec := func(query string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	exec(`PRAGMA foreign_keys=ON`)
	exec(`CREATE TABLE schema_migrations(version TEXT PRIMARY KEY)`)
	names, err := fs.Glob(migrations, "migrations/00[1-7]_*.sql")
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
	exec(`INSERT INTO regions(id,name) VALUES ('dnipro','Dnipro')`)
	exec(`INSERT INTO operators(id,region_id,name) VALUES ('dnem','dnipro','ДнЕМ'),('tsek','dnipro','ЦЕК')`)
	exec(`INSERT INTO queues(region_id,operator_id,queue_key) VALUES ('dnipro','dnem','3.1'),('dnipro','tsek','3.1')`)
	exec(`INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (7,7,'old','old')`)
	exec(`INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,created_at,updated_at) VALUES ('p',7,'dnipro','dnem','3.1','old','old')`)
	exec(`INSERT INTO snapshots(id,source_id,region_id,operator_id,queue_key,date_label,publication_state,fetched_at,first_observed_at,payload_version,canonical_digest) VALUES
 ('a','ranok','dnipro','dnem','3.1','2026-11-23','scheduled','old','old','1','shared'),
 ('b','ranok','dnipro','tsek','3.1','2026-11-23','scheduled','old','old','1','shared'),
 ('c','ranok','dnipro','dnem','3.1','2026-11-23','scheduled','old','old','1','unique')`)
	exec(`INSERT INTO snapshot_observations VALUES ('ranok','dnipro','3.1','2026-11-23','shared','old'),('ranok','dnipro','3.1','2026-11-23','unique','unique-old')`)
	exec(`INSERT INTO publication_journal(source,region,operator,queue,date_label,state,intervals_json,digest,fetched_at,last_seen_at,created_at) VALUES ('ranok','dnipro','dnem','3.1','2026-11-23','scheduled','[]','r','old','old','old')`)
	exec(`INSERT INTO publication_journal(seq,source,region,operator,queue,date_label,state,intervals_json,digest,fetched_at,last_seen_at,created_at) VALUES
 (100,'ranok','dnipro','dnem','3.1','2026-11-22','scheduled','[]','legacy-first','accepted','accepted','accepted'),
 (101,'ranok','dnipro','dnem','3.1','2026-11-22','scheduled','[]','legacy-edit','edited','edited','edited')`)
	exec(`UPDATE scope_watermarks SET journal_seq=101,updated_at='consumed' WHERE profile_id='p' AND date_label='2026-11-22'`)
	exec(`INSERT INTO source_health(source_id,region_id,last_success_at) VALUES ('ranok','dnipro','old')`)
	exec(`INSERT INTO intents(id,dedup_key,user_id,profile_id,kind,payload,state,not_before,expires_at,created_at,updated_at) VALUES ('i','old-key',7,'p','start','{"source":"ranok","kind":"start","region":"dnipro","operator":"dnem","queue":"3.1","date_label":"2026-11-23","primary":{"start":"2026-11-23T10:00:00Z","end":"2026-11-23T11:00:00Z"}}','processing','old','old','old','old')`)
	exec(`INSERT INTO deliveries(id,intent_id,user_id,chat_id,state,created_at,updated_at) VALUES ('d','i',7,7,'in_flight','old','old')`)
	exec(`INSERT INTO delivery_attempts(id,delivery_id,attempt,started_at,outcome) VALUES ('a','d',1,'old','started')`)
	exec(`INSERT INTO intents(id,dedup_key,user_id,profile_id,kind,payload,state,not_before,expires_at,created_at,updated_at) VALUES
 ('incomplete','incomplete-key',7,'p','start','{"source":"ranok","kind":"start","region":"dnipro","date_label":"2026-11-23"}','pending','old','old','old','old')`)
	exec(`INSERT INTO change_batches(id,profile_id,region,operator,queue,date_label,source,state,baseline_seq,baseline_windows,first_edit_at,deadline,reserved_seq,reserved_windows)
VALUES (8,'p','dnipro','dnem','3.1','2026-11-22','ranok','reserved',100,'[]','old','old',101,'[]'),
 (7,'p','dnipro','dnem','3.1','2026-11-22','ranok','closed',100,'[]','old','old',101,'[]')`)
	// SQL NULL is forbidden by the legacy schema; JSON null is a valid stored payload.
	exec(`INSERT INTO intents(id,dedup_key,user_id,profile_id,kind,payload,state,not_before,expires_at,created_at,updated_at) VALUES
 ('digest','batch:8',7,'p','digest','{"kind":"digest","profile_id":"p","source":"ranok","region":"dnipro","operator":"dnem","queue":"3.1","date_label":"2026-11-22","text":""}','pending','old','old','old','old'),
 ('accepted-digest','batch:7',7,'p','digest','{"kind":"digest","profile_id":"p","source":"wrong","region":"wrong","operator":"wrong","queue":"wrong","date_label":"2026-11-24","text":""}','sent','old','old','old','old'),
 ('missing-batch','batch:999',7,'p','digest','{"batch_id":8,"source":"ranok"}','pending','old','old','old','old'),
 ('offset','offset-key',7,'p','change','{"kind":"change","profile_id":"p","source":"ranok","region":"dnipro","operator":"dnem","queue":"3.1","date_label":"2026-11-23","primary":{"start":"2026-11-23T12:00:00.9999+02:00","end":"2026-11-23T13:00:00.9999+02:00"},"text":""}','sent','old','old','old','old'),
 ('quiet-pre','quiet-pre-key',7,'p','quiet_prewindow','{"kind":"quiet_prewindow","profile_id":"p","source":"ranok","region":"dnipro","operator":"dnem","queue":"3.1","date_label":"2026-11-23","quiet_window_start":"2026-11-23T22:00:00.9999+02:00","quiet_window_end":"2026-11-24T07:00:00.9999+02:00","text":""}','uncertain','old','old','old','old'),
 ('quiet-post','quiet-post-key',7,'p','quiet_postwindow','{"kind":"quiet_postwindow","profile_id":"p","source":"ranok","region":"dnipro","operator":"dnem","queue":"3.1","date_label":"2026-11-24","quiet_window_start":"2026-11-23T22:00:00+02:00","quiet_window_end":"2026-11-24T07:00:00+02:00","text":""}','sent','old','old','old','old'),
 ('malformed','malformed-key',7,'p','start','{"source":','uncertain','old','old','old','old'),
 ('null-alert','null-alert-key',7,'p','change','null','sent','old','old','old','old'),
 ('null-other','null-other-key',7,NULL,'announcement','null','pending','old','old','old','old'),
 ('malformed-other','malformed-other-key',7,'p','unrecognized','{','pending','old','old','old','old')`)
	exec(`INSERT INTO deliveries(id,intent_id,user_id,chat_id,state,created_at,updated_at) VALUES
 ('accepted-digest-delivery','accepted-digest',7,7,'sent','old','old'),
 ('offset-delivery','offset',7,7,'sent','old','old'),
 ('quiet-pre-delivery','quiet-pre',7,7,'uncertain','old','old'),
 ('quiet-post-delivery','quiet-post',7,7,'sent','old','old')`)
	if err := Migrate(ctx, db); err != nil {
		t.Fatal(err)
	}
	assertCount := func(query string, want int) {
		t.Helper()
		var got int
		if err := db.QueryRowContext(ctx, query).Scan(&got); err != nil || got != want {
			t.Errorf("%s: got %d, want %d, err %v", query, got, want, err)
		}
	}
	assertCount(`SELECT count(*) FROM snapshot_observations WHERE digest='shared' AND operator_id='unattributed' AND first_observed_at='old'`, 1)
	assertCount(`SELECT count(*) FROM snapshot_observations WHERE digest='shared' AND operator_id IN ('dnem','tsek')`, 0)
	assertCount(`SELECT count(*) FROM snapshot_observations WHERE digest='unique' AND operator_id='dnem' AND first_observed_at='unique-old'`, 1)
	assertCount(`SELECT count(*) FROM scope_watermarks WHERE source='ranok' AND profile_id='p' AND baseline_seq=1`, 1)
	assertCount(`SELECT count(*) FROM scope_watermarks WHERE source='ranok' AND profile_id='p' AND date_label='2026-11-22'
 AND baseline_seq=100 AND journal_seq=101 AND updated_at='consumed' AND baseline_at=''`, 1)
	assertCount(`SELECT count(*) FROM source_health WHERE source_id='ranok' AND operator_id='unattributed' AND last_success_at='old'`, 1)
	assertCount(`SELECT count(*) FROM intents i JOIN deliveries d ON d.intent_id=i.id JOIN delivery_attempts a ON a.delivery_id=d.id
WHERE i.dedup_key='old-key' AND i.state='processing' AND d.state='in_flight' AND a.outcome='started'
AND i.source_id='ranok' AND i.source_epoch=0 AND i.provenance_origin='payload' AND i.send_started_at IS NULL
AND i.semantic_subject='["dnipro","dnem","3.1","2026-11-23","2026-11-23T10:00:00Z","2026-11-23T11:00:00Z"]'`, 1)
	assertLegacyProvenance := func() {
		t.Helper()
		assertCount(`SELECT count(*) FROM intents WHERE id='digest' AND provenance_origin='batch' AND source_id='ranok'
AND source_epoch=0 AND send_started_at IS NULL AND state='pending'
AND semantic_subject='["dnipro","dnem","3.1","2026-11-22"]'`, 1)
		assertCount(`SELECT count(*) FROM intents WHERE id='accepted-digest' AND state='sent' AND provenance_origin='batch' AND source_id='ranok'
AND semantic_subject='["dnipro","dnem","3.1","2026-11-22"]'`, 1)
		assertCount(`SELECT count(*) FROM intents WHERE id='offset' AND state='sent' AND provenance_origin='payload' AND source_id='ranok'
AND semantic_subject='["dnipro","dnem","3.1","2026-11-23","2026-11-23T10:00:00Z","2026-11-23T11:00:00Z"]'`, 1)
		assertCount(`SELECT count(*) FROM intents WHERE id='quiet-pre' AND state='uncertain' AND provenance_origin='payload' AND source_id='ranok'
AND semantic_subject='["dnipro","dnem","3.1","2026-11-23","2026-11-23T20:00:00Z","2026-11-24T05:00:00Z"]'`, 1)
		assertCount(`SELECT count(*) FROM intents WHERE id='quiet-post' AND state='sent' AND provenance_origin='payload' AND source_id='ranok'
AND semantic_subject='["dnipro","dnem","3.1","2026-11-24","2026-11-23T20:00:00Z","2026-11-24T05:00:00Z"]'`, 1)
		assertCount(`SELECT count(*) FROM deliveries d JOIN intents i ON d.intent_id=i.id
WHERE i.id IN ('accepted-digest','offset','quiet-pre','quiet-post') AND d.state=i.state`, 4)
		assertCount(`SELECT count(*) FROM change_batches WHERE id=8 AND state='reserved' AND reserved_seq=101`, 1)
		for _, predicate := range []string{
			`id='incomplete' AND provenance_origin='inferred' AND state='pending'`,
			`id='missing-batch' AND provenance_origin='inferred' AND state='pending'`,
			`id='malformed' AND provenance_origin='inferred' AND state='uncertain' AND payload='{"source":'`,
			`id='null-alert' AND provenance_origin='inferred' AND state='sent' AND payload='null'`,
			`id='null-other' AND provenance_origin='unknown' AND state='pending' AND payload='null'`,
			`id='malformed-other' AND provenance_origin='unknown' AND state='pending' AND payload='{'`,
		} {
			assertCount(`SELECT count(*) FROM intents WHERE source_id='' AND source_epoch=0
AND send_started_at IS NULL AND semantic_subject IS NULL AND `+predicate, 1)
		}
	}
	assertLegacyProvenance()
	exec(`INSERT INTO source_activation(id,source_id,activated_at,epoch) VALUES (1,'miyinvertor','now',1)`)
	// Even an unattributed row in the active stream cannot age either operator's snapshot.
	exec(`INSERT INTO snapshot_observations (source_id,region_id,operator_id,queue_key,date_label,digest,first_observed_at) VALUES ('miyinvertor','dnipro','unattributed','3.1','2026-11-23','shared','old')`)
	exec(`INSERT INTO snapshot_observations (source_id,region_id,operator_id,queue_key,date_label,digest,first_observed_at) VALUES
 ('miyinvertor','dnipro','dnem','3.1','2026-11-23','shared','first-dnem'),
 ('miyinvertor','dnipro','tsek','3.1','2026-11-23','shared','first-tsek')
 ON CONFLICT(source_id,region_id,operator_id,queue_key,date_label,digest) DO NOTHING`)
	exec(`INSERT INTO snapshot_observations (source_id,region_id,operator_id,queue_key,date_label,digest,first_observed_at) VALUES ('miyinvertor','dnipro','dnem','3.1','2026-11-23','shared','refetched')
 ON CONFLICT(source_id,region_id,operator_id,queue_key,date_label,digest) DO NOTHING`)
	assertCount(`SELECT count(*) FROM snapshot_observations WHERE source_id='miyinvertor' AND region_id='dnipro' AND queue_key='3.1' AND date_label='2026-11-23' AND digest='shared' AND
 ((operator_id='dnem' AND first_observed_at='first-dnem') OR (operator_id='tsek' AND first_observed_at='first-tsek'))`, 2)
	exec(`INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (8,8,'now','now'),(9,9,'now','now')`)
	exec(`INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,created_at,updated_at) VALUES ('cek',8,'dnipro','tsek','3.1','now','now')`)
	exec(`INSERT INTO publication_journal(seq,source,region,operator,queue,date_label,state,intervals_json,digest,fetched_at,last_seen_at,created_at,unavailable_reason) VALUES
 (2,'miyinvertor','dnipro','tsek','3.1','2026-11-23','scheduled','[]','cek','now','now','now',''),
 (3,'miyinvertor','dnipro','dnem','3.1','2026-11-23','unpublished','[]','dnem','now','now','now','')`)
	assertCount(`SELECT count(*) FROM scope_watermarks WHERE source='miyinvertor' AND profile_id='p'`, 0)
	exec(`INSERT INTO publication_journal(seq,source,region,operator,queue,date_label,state,intervals_json,digest,fetched_at,last_seen_at,created_at,unavailable_reason) VALUES
 (4,'miyinvertor','dnipro','dnem','3.1','2026-11-23','unknown','[]','dnem','now','now','now','suspended')`)
	assertCount(`SELECT count(*) FROM scope_watermarks WHERE source='miyinvertor' AND profile_id='p'`, 0)
	assertCount(`SELECT count(*) FROM scope_watermarks WHERE source='miyinvertor' AND profile_id='cek' AND baseline_seq=2`, 1)
	recordFirst := func(commit bool) {
		t.Helper()
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := tx.Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
				t.Error(err)
			}
		}()
		if _, err := tx.ExecContext(ctx, `INSERT INTO snapshots(id,source_id,region_id,operator_id,queue_key,date_label,publication_state,fetched_at,first_observed_at,payload_version,canonical_digest)
 VALUES ('first','miyinvertor','dnipro','dnem','3.1','2026-11-23','scheduled','now','now','1','next')`); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO intervals(snapshot_id,interval_id,queue_key,date_label,start_utc,end_utc,certainty)
VALUES ('first','first-window','3.1','2026-11-23','2026-11-23T10:00:00Z','2026-11-23T11:00:00Z','definite')`); err != nil {
			t.Fatal(err)
		}
		if err := RecordPublication(ctx, tx, "first"); err != nil {
			t.Fatal(err)
		}
		if commit {
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
		}
	}
	recordFirst(false)
	assertCount(`SELECT count(*) FROM snapshots WHERE id='first'`, 0)
	assertCount(`SELECT count(*) FROM publication_journal WHERE source='miyinvertor' AND digest='next'`, 0)
	assertCount(`SELECT count(*) FROM scope_watermarks WHERE source='miyinvertor' AND profile_id='p'`, 0)
	recordFirst(true)
	exec(`INSERT INTO publication_journal(seq,source,region,operator,queue,date_label,state,intervals_json,digest,fetched_at,last_seen_at,created_at) VALUES
 (103,'miyinvertor','dnipro','dnem','3.1','2026-11-23','scheduled','[]','latest','now','now','now')`)
	assertCount(`SELECT count(*) FROM scope_watermarks WHERE source='miyinvertor' AND profile_id='cek' AND baseline_seq=2 AND journal_seq=2`, 1)
	assertCount(`SELECT count(*) FROM scope_watermarks WHERE source='miyinvertor' AND profile_id='p' AND baseline_seq=102`, 1)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	assertLegacyProvenance()
	scope := BatchScope{ProfileID: "p", Source: "miyinvertor", Region: "dnipro", Operator: "dnem", Queue: "3.1", DateLabel: "2026-11-23"}
	for _, expected := range []JournalConsumption{{BaselineSeq: 102, FromSeq: 102, Watermark: 103, Revisions: 1}, {BaselineSeq: 102, FromSeq: 103, Watermark: 103}} {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		result, err := ConsumeJournal(ctx, tx, scope, nil, func(rev JournalRevision, previous []model.Interval) error {
			if rev.Seq != 103 {
				t.Errorf("routed seq %d, want 103", rev.Seq)
			}
			if len(previous) != 1 || previous[0].Start.Format("15:04") != "10:00" {
				t.Errorf("prior windows = %+v, want first miyinvertor publication's window", previous)
			}
			return nil
		})
		if err != nil || result.BaselineSeq != expected.BaselineSeq || result.FromSeq != expected.FromSeq || result.Watermark != expected.Watermark || result.Revisions != expected.Revisions {
			if rollbackErr := tx.Rollback(); rollbackErr != nil {
				t.Error(rollbackErr)
			}
			t.Fatalf("consume got %+v, want %+v, err %v", result, expected, err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	assertCount(`SELECT count(*) FROM scope_watermarks WHERE source='ranok' AND profile_id='p' AND journal_seq=1`, 1)
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	historical := scope
	historical.Source = "ranok"
	_, consumeErr := ConsumeJournal(ctx, tx, historical, nil, func(JournalRevision, []model.Interval) error {
		t.Error("routed a revision for the inactive source")
		return nil
	})
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if consumeErr == nil {
		t.Fatal("inactive source could consume its historical watermark")
	}
	exec(`INSERT INTO change_batches(id,profile_id,region,operator,queue,date_label,source,state,baseline_seq,baseline_windows,first_edit_at,deadline,reserved_seq,reserved_windows)
VALUES (9,'p','dnipro','dnem','3.1','2026-11-23','miyinvertor','reserved',102,'[]','now','now',102,'[]')`)
	exec(`INSERT INTO batch_events(event_key,profile_id,region,operator,queue,date_label,kind,source_revision,observed_at,route)
VALUES ('held-before-suspension','p','dnipro','dnem','3.1','2026-11-23','removed',103,'2026-11-23T10:00:00Z','held')`)
	exec(`INSERT INTO publication_journal(seq,source,region,operator,queue,date_label,state,intervals_json,digest,fetched_at,last_seen_at,created_at,unavailable_reason) VALUES
 (104,'miyinvertor','dnipro','dnem','3.1','2026-11-23','unknown','[]','suspension','now','now','now','suspended'),
 (105,'miyinvertor','dnipro','dnem','3.1','2026-11-23','unpublished','[]','unpublished','now','now','now','')`)
	assertCount(`SELECT count(*) FROM change_batches WHERE id=9 AND state='closed' AND close_reason='suspended' AND reserved_seq=102`, 1)
	exec(`INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,created_at,updated_at) VALUES ('new',9,'dnipro','dnem','3.1','now','now')`)
	exec(`UPDATE profiles SET active=0 WHERE id='p'`)
	exec(`UPDATE profiles SET active=1 WHERE id='p'`)
	assertCount(`SELECT count(*) FROM scope_watermarks WHERE source='miyinvertor' AND operator='dnem'`, 0)
	exec(`INSERT INTO publication_journal(seq,source,region,operator,queue,date_label,state,intervals_json,digest,fetched_at,last_seen_at,created_at) VALUES
 (106,'miyinvertor','dnipro','dnem','3.1','2026-11-23','scheduled','[]','recovered','now','now','now')`)
	assertCount(`SELECT count(*) FROM scope_watermarks WHERE source='miyinvertor' AND operator='dnem' AND journal_seq=106 AND baseline_seq=106`, 2)
	assertCount(`SELECT count(*) FROM scope_watermarks WHERE source='ranok' AND profile_id='p' AND journal_seq=1`, 1)
	tx, err = db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := tx.Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
			t.Error(err)
		}
	}()
	state, err := ReadBatchState(ctx, tx, scope)
	if err != nil || state.Seq != 106 || state.Generation != nil || state.LastReservation != nil || len(state.Events) != 0 || len(state.Entries) != 0 {
		t.Fatalf("recovery must expose only the new baseline: state=%+v, err=%v", state, err)
	}
	generation, inserted, err := OpenBatchGeneration(ctx, tx, scope, OpenGenerationRequest{BaselineSeq: 106})
	if err != nil || !inserted || generation.BaselineSeq != 106 {
		t.Fatalf("new generation inherited a pre-suspension baseline: generation=%+v, inserted=%v, err=%v", generation, inserted, err)
	}
	state, err = ReadBatchState(ctx, tx, scope)
	if err != nil || len(state.Events) != 0 {
		t.Fatalf("new generation inherited pre-suspension events: state=%+v, err=%v", state, err)
	}
}

func TestLegacyProvenanceUpgrade(t *testing.T) {
	for _, previous := range []string{"008_source_scoping.sql", "009_scope_baseline_time.sql"} {
		t.Run(previous, func(t *testing.T) {
			ctx := context.Background()
			path := filepath.Join(t.TempDir(), "legacy.db")
			db, err := sql.Open("turso", path)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := db.Close(); err != nil {
					t.Error(err)
				}
			})
			db.SetMaxOpenConns(1)
			execSQL := func(t *testing.T, db *sql.DB, statement string) {
				t.Helper()
				if _, err := db.ExecContext(ctx, statement); err != nil {
					t.Fatal(err)
				}
			}
			execSQL(t, db, `PRAGMA foreign_keys=ON`)
			execSQL(t, db, `CREATE TABLE schema_migrations(version TEXT PRIMARY KEY)`)
			entries, err := migrations.ReadDir("migrations")
			if err != nil {
				t.Fatal(err)
			}
			for _, entry := range entries {
				name := entry.Name()
				body, err := migrations.ReadFile("migrations/" + name)
				if err != nil {
					t.Fatal(err)
				}
				if err := applyMigration(ctx, db, name, string(body)); err != nil {
					t.Fatal(err)
				}
				if name == previous {
					break
				}
			}
			execSQL(t, db, `INSERT INTO regions(id,name) VALUES ('dnipro','Dnipro')`)
			execSQL(t, db, `INSERT INTO operators(id,region_id,name) VALUES ('dnem','dnipro','ДнЕМ')`)
			execSQL(t, db, `INSERT INTO queues(region_id,operator_id,queue_key) VALUES ('dnipro','dnem','3.1')`)
			execSQL(t, db, `INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (7,7,'old','old')`)
			execSQL(t, db, `INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,created_at,updated_at) VALUES ('p',7,'dnipro','dnem','3.1','old','old')`)
			execSQL(t, db, `INSERT INTO source_activation VALUES (1,'miyinvertor','now',1)`)
			execSQL(t, db, `INSERT INTO change_batches(id,profile_id,region,operator,queue,date_label,source,state,baseline_seq,baseline_windows,first_edit_at,deadline)
VALUES (7,'p','dnipro','dnem','3.1','2026-11-22','ranok','closed',1,'[]','old','old')`)
			// Simulate persisted outputs of the former 008 backfill, alongside live records.
			execSQL(t, db, `INSERT INTO intents(id,dedup_key,user_id,profile_id,kind,payload,state,not_before,expires_at,created_at,updated_at,source_id,source_epoch,semantic_subject,provenance_origin,send_started_at) VALUES
 ('digest','batch:7',7,'p','digest','{"source":"wrong","kind":"digest"}','sent','old','old','old','old','',0,NULL,'inferred',NULL),
 ('edit','old-edit',7,'p','change','{"source":"ranok","kind":"change","region":"dnipro","operator":"dnem","queue":"3.1","date_label":"2026-11-23","primary":{"start":"2026-11-23T12:00:00.9999+02:00","end":"2026-11-23T13:00:00.9999+02:00"}}','uncertain','old','old','old','old','ranok',0,'["dnipro","dnem","3.1","2026-11-23","2026-11-23T10:00:01Z","2026-11-23T11:00:01Z"]','payload',NULL),
 ('active','active-key',7,'p','change','{"source":"ranok","kind":"change"}','pending','now','later','now','now','miyinvertor',1,'active-subject','unknown',NULL),
 ('active-sent','active-sent-key',7,'p','change','{"source":"ranok","kind":"change","region":"dnipro","operator":"dnem","queue":"3.1","date_label":"2026-11-23","primary":{"start":"2026-11-23T10:00:00Z","end":"2026-11-23T11:00:00Z"}}','sent','now','later','now','now','miyinvertor',1,'active-sent-subject','payload','now'),
 ('unmarked','unmarked-key',7,'p','change','{"source":"ranok","kind":"change","region":"dnipro","operator":"dnem","queue":"3.1","date_label":"2026-11-23","primary":{"start":"2026-11-23T10:00:00Z","end":"2026-11-23T11:00:00Z"}}','pending','now','later','now','now','',0,NULL,'unknown',NULL),
 ('missing','batch:007',7,'p','digest','{"batch_id":7}','uncertain','old','old','old','old','ranok',0,'existing-subject','batch',NULL)`)
			execSQL(t, db, `INSERT INTO deliveries(id,intent_id,user_id,chat_id,state,created_at,updated_at,telegram_message_id,sent_at) VALUES
 ('sent-delivery','digest',7,7,'sent','old','old',42,'old'), ('uncertain-delivery','edit',7,7,'uncertain','old','old',NULL,NULL)`)
			execSQL(t, db, `INSERT INTO delivery_attempts(id,delivery_id,attempt,started_at,outcome) VALUES
 ('legacy-attempt','uncertain-delivery',1,'old','uncertain')`)

			for range 2 {
				if err := Migrate(ctx, db); err != nil {
					t.Fatal(err)
				}
				for _, query := range []string{
					`SELECT count(*) FROM intents i JOIN deliveries d ON d.intent_id=i.id WHERE i.id='digest' AND i.dedup_key='batch:7' AND i.source_id='ranok' AND i.provenance_origin='batch' AND i.semantic_subject='["dnipro","dnem","3.1","2026-11-22"]' AND i.source_epoch=0 AND i.updated_at='old' AND i.state='sent' AND d.state='sent' AND d.telegram_message_id=42 AND d.sent_at='old'`,
					`SELECT count(*) FROM intents i JOIN deliveries d ON d.intent_id=i.id JOIN delivery_attempts a ON a.delivery_id=d.id WHERE i.id='edit' AND i.dedup_key='old-edit' AND i.source_id='ranok' AND i.provenance_origin='payload' AND i.semantic_subject='["dnipro","dnem","3.1","2026-11-23","2026-11-23T10:00:00Z","2026-11-23T11:00:00Z"]' AND i.state='uncertain' AND d.state='uncertain' AND a.outcome='uncertain'`,
					`SELECT count(*) FROM intents WHERE id='active' AND source_id='miyinvertor' AND source_epoch=1 AND semantic_subject='active-subject' AND state='pending' AND provenance_origin='unknown'`,
					`SELECT count(*) FROM intents WHERE id='active-sent' AND source_id='miyinvertor' AND source_epoch=1 AND semantic_subject='active-sent-subject' AND state='sent' AND send_started_at='now' AND provenance_origin='payload'`,
					`SELECT count(*) FROM intents WHERE id='unmarked' AND source_id='' AND source_epoch=0 AND semantic_subject IS NULL AND provenance_origin='unknown'`,
					`SELECT count(*) FROM intents WHERE id='missing' AND dedup_key='batch:007' AND source_id='ranok' AND semantic_subject='existing-subject' AND state='uncertain' AND provenance_origin='batch'`,
				} {
					var count int
					if err := db.QueryRowContext(ctx, query).Scan(&count); err != nil || count != 1 {
						t.Errorf("%s: count=%d, err=%v", query, count, err)
					}
				}
			}
		})
	}
}

func TestSourceActivationSeedsNewestUsableBaseline(t *testing.T) {
	db, ctx := batchTestDB(t)
	if _, err := db.ExecContext(ctx, `INSERT INTO publication_journal(source,region,operator,queue,date_label,state,intervals_json,digest,fetched_at,last_seen_at,created_at) VALUES
 ('miyinvertor','r','o','q','2026-11-24','scheduled','[]','usable','2026-11-24T07:00:00Z','2026-11-24T07:00:00Z','2026-11-24T07:00:00Z'),
 ('miyinvertor','r','o','q','2026-11-25','scheduled','[]','older','old','old','old'),
 ('miyinvertor','r','o','q','2026-11-25','unpublished','[]','unusable','old','old','old')`); err != nil {
		t.Fatal(err)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	const activate = `INSERT INTO source_activation(id,source_id,activated_at,epoch) VALUES (1,'miyinvertor','2026-11-24T10:00:00Z',2)
ON CONFLICT(id) DO UPDATE SET source_id=excluded.source_id, activated_at=excluded.activated_at, epoch=excluded.epoch`
	if _, err := tx.ExecContext(ctx, activate); err != nil {
		t.Error(err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM scope_watermarks WHERE source='miyinvertor'`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("rolled-back activation left %d watermarks: %v", count, err)
	}
	if _, err := db.ExecContext(ctx, activate); err != nil {
		t.Fatal(err)
	}
	var digest, baselineAt string
	if err := db.QueryRowContext(ctx, `SELECT j.digest,w.baseline_at FROM scope_watermarks w JOIN publication_journal j ON j.seq=w.baseline_seq
WHERE w.profile_id='p' AND w.source='miyinvertor' AND w.date_label='2026-11-24' AND w.journal_seq=j.seq`).Scan(&digest, &baselineAt); err != nil ||
		digest != "usable" || baselineAt != "2026-11-24T10:00:00Z" {
		t.Fatalf("baseline = %q at %q, err %v", digest, baselineAt, err)
	}
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM scope_watermarks WHERE source='miyinvertor' AND date_label='2026-11-25'`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("unusable newest revision left %d watermarks: %v", count, err)
	}
	// A profile reactivated against the same revision gets its own baseline time.
	for _, statement := range []string{
		`UPDATE profiles SET active=0, updated_at='2026-11-24T11:00:00Z' WHERE id='p'`,
		`UPDATE profiles SET active=1, updated_at='2026-11-24T12:00:00Z' WHERE id='p'`,
		`INSERT INTO publication_journal(source,region,operator,queue,date_label,state,intervals_json,digest,fetched_at,last_seen_at,created_at) VALUES
 ('miyinvertor','r','o','q','2026-11-24','scheduled','[]','edit','2026-11-24T13:00:00Z','2026-11-24T13:00:00Z','2026-11-24T13:00:00Z')`,
	} {
		if _, err := db.ExecContext(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	scope := BatchScope{ProfileID: "p", Source: "miyinvertor", Region: "r", Operator: "o", Queue: "q", DateLabel: "2026-11-24"}
	tx, err = db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	result, err := ConsumeJournal(ctx, tx, scope, nil, func(JournalRevision, []model.Interval) error { return nil })
	if err != nil || result.Revisions != 1 {
		if rollbackErr := tx.Rollback(); rollbackErr != nil {
			t.Error(rollbackErr)
		}
		t.Fatalf("consume post-baseline edit: %+v, err %v", result, err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRowContext(ctx, `SELECT j.digest,w.baseline_at FROM scope_watermarks w JOIN publication_journal j ON j.seq=w.baseline_seq
WHERE w.profile_id='p' AND w.source='miyinvertor' AND w.date_label='2026-11-24' AND w.journal_seq>j.seq`).Scan(&digest, &baselineAt); err != nil ||
		digest != "usable" || baselineAt != "2026-11-24T12:00:00Z" {
		t.Fatalf("reactivated baseline after consumption = %q at %q, err %v", digest, baselineAt, err)
	}
}

func TestConcurrentFirstPublicationsRecoverBaselineAfterRollback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "baseline.db")
	db, err := Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	const firstAt = "2026-11-24T10:00:00Z"
	const retryAt = "2026-11-24T11:00:00Z"
	for _, query := range []string{
		`INSERT INTO regions(id,name) VALUES ('dnipro','Dnipro')`,
		`INSERT INTO operators(id,region_id,name) VALUES ('dnem','dnipro','Dnem'),('tsek','dnipro','Tsek')`,
		`INSERT INTO queues(region_id,operator_id,queue_key) VALUES ('dnipro','dnem','3.1'),('dnipro','tsek','3.1')`,
		`INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (1,1,'old','old'),(2,2,'old','old')`,
		`INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,created_at,updated_at)
VALUES ('dnem-profile',1,'dnipro','dnem','3.1','old','old'),('tsek-profile',2,'dnipro','tsek','3.1','old','old')`,
		`INSERT INTO source_activation(id,source_id,activated_at,epoch) VALUES (1,'miyinvertor','2026-11-24T09:00:00Z',1)
ON CONFLICT(id) DO UPDATE SET source_id=excluded.source_id,activated_at=excluded.activated_at,epoch=excluded.epoch`,
	} {
		if _, err := db.ExecContext(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	record := func(tx *sql.Tx, id, operator, state, observed string) error {
		if _, err := tx.ExecContext(ctx, `INSERT INTO snapshots
(id,source_id,region_id,operator_id,queue_key,date_label,publication_state,fetched_at,first_observed_at,payload_version,canonical_digest)
VALUES (?,'miyinvertor','dnipro',?,'3.1','2026-11-24',?,?,?,'1',?)`, id, operator, state, observed, observed, id); err != nil {
			return err
		}
		return RecordPublication(ctx, tx, id)
	}
	transact := func(id, operator, state, observed string) error {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		if err := record(tx, id, operator, state, observed); err != nil {
			return err
		}
		return tx.Commit()
	}
	// Release both writers together against the production single-connection pool.
	start := make(chan struct{})
	results := make(chan error, 2)
	go func() {
		<-start
		results <- transact("dnem-first", "dnem", "scheduled", firstAt)
	}()
	go func() {
		<-start
		results <- transact("tsek-first", "tsek", "unpublished", firstAt)
	}()
	close(start)
	if err := errors.Join(<-results, <-results); err != nil {
		t.Fatal(err)
	}

	type queryer interface {
		QueryRowContext(context.Context, string, ...any) *sql.Row
	}
	assertBaseline := func(q queryer, operator, digest, at string) {
		t.Helper()
		var count, matching int
		err := q.QueryRowContext(ctx, `SELECT count(*),count(CASE WHEN
 w.profile_id=? AND w.source='miyinvertor' AND w.region='dnipro' AND w.queue='3.1' AND w.date_label='2026-11-24'
 AND w.baseline_at=? AND w.journal_seq=w.baseline_seq AND w.windows_json=j.intervals_json
 AND (j.source,j.region,j.operator,j.queue,j.date_label)=(w.source,w.region,w.operator,w.queue,w.date_label)
 AND j.digest=? THEN 1 END)
FROM scope_watermarks w LEFT JOIN publication_journal j ON j.seq=w.baseline_seq WHERE w.operator=?`,
			operator+"-profile", at, digest, operator).Scan(&count, &matching)
		want := 1
		if digest == "" {
			want = 0
		}
		if err != nil || count != want || matching != want {
			t.Fatalf("%s baseline %q at %q: total=%d matching=%d, want %d each, err %v", operator, digest, at, count, matching, want, err)
		}
	}
	assertJournal := func(q queryer, digest, operator, state string, want int) {
		t.Helper()
		var count int
		if err := q.QueryRowContext(ctx, `SELECT count(*) FROM publication_journal
WHERE source='miyinvertor' AND region='dnipro' AND operator=? AND queue='3.1' AND date_label='2026-11-24' AND digest=? AND state=?`,
			operator, digest, state).Scan(&count); err != nil || count != want {
			t.Fatalf("journal %s/%s/%s: got %d, want %d, err %v", operator, digest, state, count, want, err)
		}
	}
	assertJournal(db, "dnem-first", "dnem", "scheduled", 1)
	assertBaseline(db, "dnem", "dnem-first", firstAt)
	assertJournal(db, "tsek-first", "tsek", "unpublished", 1)
	assertBaseline(db, "tsek", "", "")

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if err := record(tx, "tsek-usable", "tsek", "scheduled", firstAt); err != nil {
		t.Fatal(err)
	}
	assertJournal(tx, "tsek-usable", "tsek", "scheduled", 1)
	assertBaseline(tx, "tsek", "tsek-usable", firstAt)
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	reopen := func() {
		t.Helper()
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		next, err := Open(ctx, path)
		if err != nil {
			t.Fatal(err)
		}
		db = next
	}
	reopen()
	assertBaseline(db, "dnem", "dnem-first", firstAt)
	assertJournal(db, "tsek-first", "tsek", "unpublished", 1)
	assertJournal(db, "tsek-usable", "tsek", "scheduled", 0)
	assertBaseline(db, "tsek", "", "")
	// Reusing the same snapshot ID also detects a snapshot leaked by rollback.
	if err := transact("tsek-usable", "tsek", "scheduled", retryAt); err != nil {
		t.Fatal(err)
	}
	reopen()
	assertJournal(db, "tsek-usable", "tsek", "scheduled", 1)
	assertBaseline(db, "tsek", "tsek-usable", retryAt)
	assertBaseline(db, "dnem", "dnem-first", firstAt)
}
