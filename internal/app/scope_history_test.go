package app

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/store"
)

// TestAlertSchedulesScopeHistorySurvivesSnapshotReplacement proves the app
// adapter reads previous revisions from the durable publication journal after
// the snapshot sink has replaced the older snapshot row, and exposes the
// per-scope baseline seeded by the watermark trigger.
func TestAlertSchedulesScopeHistorySurvivesSnapshotReplacement(t *testing.T) {
	ctx := context.Background()
	cfg := pipelineConfig(t)
	db := openTestDB(t, cfg)
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO regions(id,name) VALUES ('r','Region')`)
	exec(`INSERT INTO operators(id,region_id,name) VALUES ('o','r','Operator')`)
	exec(`INSERT INTO queues(region_id,operator_id,queue_key) VALUES ('r','o','q')`)
	exec(`INSERT INTO source_activation(id,source_id,activated_at,epoch) VALUES (1,'miyinvertor','2026-11-24T00:00:00Z',1)`)
	exec(`INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (1,1,'now','now')`)
	exec(`INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,created_at,updated_at)
VALUES ('p',1,'r','o','q','now','now')`)

	t0 := time.Date(2026, 11, 24, 10, 0, 0, 0, time.UTC)
	first := model.Snapshot{
		ID: "s", Source: "miyinvertor", Region: "r", Operator: "o", Queue: "q", DateLabel: "2026-11-24",
		State: model.StateScheduled,
		Intervals: []model.Interval{{
			ID: "q/2026-11-24/840-900", Queue: "q", DateLabel: "2026-11-24",
			Start: t0.Add(4 * time.Hour), End: t0.Add(5 * time.Hour), Certainty: model.CertaintyDefinite,
		}},
		Provenance: model.Provenance{
			Source: "miyinvertor", PayloadVersion: "1", Digest: "a",
			FetchedAt: t0, FirstObservedAt: t0,
		},
	}
	sink := snapshotSink{db: db}
	if err := sink.SaveSnapshots(ctx, []model.Snapshot{first}); err != nil {
		t.Fatalf("save first revision: %v", err)
	}

	second := first
	second.Provenance.FetchedAt = t0.Add(time.Minute)
	second.Provenance.FirstObservedAt = t0.Add(time.Minute)
	second.Provenance.Digest = "b"
	second.Intervals = []model.Interval{{
		ID: "q/2026-11-24/840-960", Queue: "q", DateLabel: "2026-11-24",
		Start: t0.Add(4 * time.Hour), End: t0.Add(6 * time.Hour), Certainty: model.CertaintyDefinite,
	}}
	if err := sink.SaveSnapshots(ctx, []model.Snapshot{second}); err != nil {
		t.Fatalf("save second revision: %v", err)
	}
	if got := countRows(t, db, `SELECT COUNT(*) FROM snapshots`); got != 1 {
		t.Fatalf("snapshot rows = %d, want 1 after replacement", got)
	}

	schedules := &alertSchedules{pipeline: &Pipeline{db: db, source: "miyinvertor"}}
	history, found, err := schedules.ScopeHistory(ctx, alert.Profile{
		ID: "p", Source: "miyinvertor", Region: "r", Operator: "o", Queue: "q",
	}, "2026-11-24")
	if err != nil {
		t.Fatalf("scope history: %v", err)
	}
	if !found {
		t.Fatal("scope history not found for a seeded watermark")
	}
	if history.BaselineSeq != 1 {
		t.Fatalf("baseline seq = %d, want 1", history.BaselineSeq)
	}
	if !history.BaselineAt.Equal(t0) {
		t.Fatalf("baseline instant = %s, want %s", history.BaselineAt, t0)
	}
	if len(history.Revisions) != 2 {
		t.Fatalf("revisions = %d, want 2 (journal outlives snapshot replacement)", len(history.Revisions))
	}
	if history.Revisions[0].Digest != "a" || history.Revisions[1].Digest != "b" {
		t.Fatalf("revision digests = %q,%q, want a,b", history.Revisions[0].Digest, history.Revisions[1].Digest)
	}
	if got := history.Revisions[0].Intervals; len(got) != 1 || !got[0].End.Equal(t0.Add(5*time.Hour)) {
		t.Fatalf("previous revision windows = %+v, want the 4-5h window", got)
	}
}

// TestAlertSchedulesScopeHistoryUsesActivationBaselineForLateProfile proves a
// profile activated after an existing publication takes its own activation
// instant as the scope baseline, not the earlier journal acceptance time.
func TestAlertSchedulesScopeHistoryUsesActivationBaselineForLateProfile(t *testing.T) {
	ctx := context.Background()
	cfg := pipelineConfig(t)
	db := openTestDB(t, cfg)
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO regions(id,name) VALUES ('r','Region')`)
	exec(`INSERT INTO operators(id,region_id,name) VALUES ('o','r','Operator')`)
	exec(`INSERT INTO queues(region_id,operator_id,queue_key) VALUES ('r','o','q')`)
	exec(`INSERT INTO source_activation(id,source_id,activated_at,epoch) VALUES (1,'miyinvertor','2026-11-24T06:00:00Z',1)`)
	exec(`INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (1,1,'now','now')`)

	accepted := time.Date(2026, 11, 24, 6, 30, 0, 0, time.UTC)
	snapshot := model.Snapshot{
		ID: "s", Source: "miyinvertor", Region: "r", Operator: "o", Queue: "q", DateLabel: "2026-11-24",
		State: model.StateScheduled,
		Intervals: []model.Interval{{
			ID: "q/2026-11-24/840-900", Queue: "q", DateLabel: "2026-11-24",
			Start: accepted.Add(4 * time.Hour), End: accepted.Add(5 * time.Hour), Certainty: model.CertaintyDefinite,
		}},
		Provenance: model.Provenance{
			Source: "miyinvertor", PayloadVersion: "1", Digest: "a",
			FetchedAt: accepted, FirstObservedAt: accepted,
		},
	}
	if err := (&snapshotSink{db: db}).SaveSnapshots(ctx, []model.Snapshot{snapshot}); err != nil {
		t.Fatalf("save publication before profile activation: %v", err)
	}

	activated := time.Date(2026, 11, 24, 10, 0, 0, 0, time.UTC)
	exec(`INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,active,deletion_requested,created_at,updated_at)
VALUES ('p',1,'r','o','q',1,0,'2026-11-24T10:00:00Z','2026-11-24T10:00:00Z')`)

	schedules := &alertSchedules{pipeline: &Pipeline{db: db, source: "miyinvertor"}}
	history, found, err := schedules.ScopeHistory(ctx, alert.Profile{
		ID: "p", Source: "miyinvertor", Region: "r", Operator: "o", Queue: "q",
	}, "2026-11-24")
	if err != nil {
		t.Fatalf("scope history: %v", err)
	}
	if !found {
		t.Fatal("scope history not found for a profile activated over an existing publication")
	}
	if !history.BaselineAt.Equal(activated) {
		t.Fatalf("baseline instant = %s, want profile activation %s", history.BaselineAt, activated)
	}
	if history.BaselineSeq != 1 {
		t.Fatalf("baseline seq = %d, want the pre-existing publication seq 1", history.BaselineSeq)
	}
	if len(history.Revisions) != 1 || !history.Revisions[0].ObservedAt.Equal(accepted) {
		t.Fatalf("revisions = %+v, want the earlier journal revision", history.Revisions)
	}
	var journalAccepted string
	if err := db.QueryRowContext(ctx, `SELECT created_at FROM publication_journal
WHERE source='miyinvertor' AND region='r' AND operator='o' AND queue='q' AND date_label='2026-11-24'`).Scan(&journalAccepted); err != nil {
		t.Fatal(err)
	}
	if !parseTime(journalAccepted).Equal(accepted) {
		t.Fatalf("journal acceptance = %s, want %s", journalAccepted, accepted)
	}
}

// TestAlertSchedulesScopeHistoryReadsMigratedBaseline proves a database created
// before migration 009 upgrades without inventing a baseline instant. An
// unconsumed active-source watermark keeps its known seed instant; an
// already-advanced watermark reports no baseline at all rather than guessing
// one from journal acceptance or later writes.
func TestAlertSchedulesScopeHistoryReadsMigratedBaseline(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "upgrade.db")
	db, err := sql.Open("turso", path+"?_busy_timeout=5000")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`PRAGMA foreign_keys=ON`)
	exec(`CREATE TABLE schema_migrations(version TEXT PRIMARY KEY)`)

	_, self, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("locate migration directory")
	}
	migrationDir := filepath.Join(filepath.Dir(self), "..", "store", "migrations")
	entries, err := os.ReadDir(migrationDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".sql") || name >= "009" {
			continue
		}
		body, err := os.ReadFile(filepath.Join(migrationDir, name))
		if err != nil {
			t.Fatal(err)
		}
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.ExecContext(ctx, string(body)); err != nil {
			_ = tx.Rollback()
			t.Fatalf("apply pre-009 migration %s: %v", name, err)
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO schema_migrations(version) VALUES (?)`, name); err != nil {
			_ = tx.Rollback()
			t.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}

	exec(`INSERT INTO regions(id,name) VALUES ('r','Region')`)
	exec(`INSERT INTO operators(id,region_id,name) VALUES ('o1','r','One'),('o2','r','Two')`)
	exec(`INSERT INTO queues(region_id,operator_id,queue_key) VALUES ('r','o1','q'),('r','o2','q')`)
	exec(`INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (1,1,'now','now'),(2,2,'now','now')`)
	exec(`INSERT INTO source_activation(id,source_id,activated_at,epoch) VALUES (1,'miyinvertor','2026-11-24T06:00:00Z',1)`)
	journal := func(seq int, operator, digest, accepted string) {
		t.Helper()
		exec(`INSERT INTO publication_journal(seq,source,region,operator,queue,date_label,state,intervals_json,digest,fetched_at,last_seen_at,created_at)
VALUES (?,?,?,?,?,?,'scheduled','[]',?,?,?,?)`,
			seq, "miyinvertor", "r", operator, "q", "2026-11-24", digest, accepted, accepted, accepted)
	}
	journal(1, "o1", "unconsumed", "2026-11-24T06:30:00Z")
	exec(`INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,created_at,updated_at)
VALUES ('p1',1,'r','o1','q','2026-11-24T10:00:00Z','2026-11-24T10:00:00Z')`)
	journal(2, "o2", "baseline", "2026-11-24T06:30:00Z")
	exec(`INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,created_at,updated_at)
VALUES ('p2',2,'r','o2','q','2026-11-24T10:00:00Z','2026-11-24T10:00:00Z')`)
	journal(3, "o2", "consumed", "2026-11-24T11:00:00Z")
	exec(`UPDATE scope_watermarks SET journal_seq=3, updated_at='2026-11-24T12:00:00Z'
WHERE profile_id='p2' AND source='miyinvertor'`)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	migrated, err := store.Open(ctx, path)
	if err != nil {
		t.Fatalf("open and migrate pre-009 database: %v", err)
	}
	t.Cleanup(func() { _ = migrated.Close() })
	schedules := &alertSchedules{pipeline: &Pipeline{db: migrated, source: "miyinvertor"}}

	cases := []struct {
		name       string
		operator   string
		profile    string
		baselineAt time.Time
		baseline   int64
		revisions  int
	}{
		{
			name: "unconsumed watermark keeps its seed instant", operator: "o1", profile: "p1",
			baselineAt: time.Date(2026, 11, 24, 10, 0, 0, 0, time.UTC), baseline: 1, revisions: 1,
		},
		{
			name: "consumed watermark reports no fabricated instant", operator: "o2", profile: "p2",
			baselineAt: time.Time{}, baseline: 2, revisions: 2,
		},
	}
	for _, test := range cases {
		history, found, err := schedules.ScopeHistory(ctx, alert.Profile{
			ID: test.profile, Source: "miyinvertor", Region: "r", Operator: model.OperatorID(test.operator), Queue: "q",
		}, "2026-11-24")
		if err != nil {
			t.Fatalf("%s: scope history: %v", test.name, err)
		}
		if !found {
			t.Fatalf("%s: migrated scope history not found", test.name)
		}
		if !history.BaselineAt.Equal(test.baselineAt) {
			t.Fatalf("%s: baseline instant = %s, want %s", test.name, history.BaselineAt, test.baselineAt)
		}
		if history.BaselineSeq != test.baseline {
			t.Fatalf("%s: baseline seq = %d, want %d", test.name, history.BaselineSeq, test.baseline)
		}
		if len(history.Revisions) != test.revisions {
			t.Fatalf("%s: revisions = %d, want %d", test.name, len(history.Revisions), test.revisions)
		}
	}
}
