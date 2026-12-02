package app

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/clock"
)

// --- fixture -----------------------------------------------------------------

// failingPagesTransport serves the captured miyinvertor pages and fails only
// the paths a test marks, so one operator can fail while its sibling succeeds.
type failingPagesTransport struct {
	base *fakeTransport
	mu   sync.Mutex
	fail map[string]bool
}

func (f *failingPagesTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	if request.URL.Host == "miyinvertor.com.ua" {
		f.mu.Lock()
		failed := f.fail[filepath.Base(request.URL.Path)]
		f.mu.Unlock()
		if failed {
			return response(request, http.StatusBadGateway, "text/plain; charset=utf-8", nil), nil
		}
	}
	return f.base.RoundTrip(request)
}

func (f *failingPagesTransport) setFailed(page string, failed bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fail[page] = failed
}

type isolationFixture struct {
	t     *testing.T
	db    *sql.DB
	now   *clock.FakeClock
	base  *fakeTransport
	pages *failingPagesTransport
	poll  *Pipeline
}

func newIsolationFixture(t *testing.T) *isolationFixture {
	t.Helper()
	cfg := pipelineConfig(t)
	db := openTestDB(t, cfg)
	now := clock.NewFakeClock(time.Date(2026, 11, 23, 5, 20, 0, 0, time.UTC))
	base := &fakeTransport{t: t, pages: miyinvertorFixtures(t)}
	pages := &failingPagesTransport{base: base, fail: map[string]bool{}}
	pipe, err := NewPipeline(context.Background(), PipelineDeps{
		Config:     cfg,
		DB:         db,
		Clock:      now,
		HTTPClient: &http.Client{Transport: pages},
	})
	if err != nil {
		t.Fatalf("build pipeline: %v", err)
	}
	seedPipelineReference(t, db)
	return &isolationFixture{
		t: t, db: db, now: now, base: base, pages: pages, poll: pipe,
	}
}

// --- historical Ranok rows ---------------------------------------------------

// seedRanokHistory writes a complete, usable historical Ranok stream for the
// same profile scope the active source serves. The snapshot is fresh and
// carries an interval inside the default warning lead, so any live path that
// consulted Ranok would resolve it and alert on it.
func seedRanokHistory(t *testing.T, db *sql.DB) {
	t.Helper()
	ctx := context.Background()
	exec := func(query string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query); err != nil {
			t.Fatalf("seed Ranok history: %v\n%s", err, query)
		}
	}
	exec(`INSERT INTO snapshots(id,source_id,region_id,operator_id,queue_key,date_label,
 publication_state,fetched_at,published_at,has_published_at,first_observed_at,
 payload_version,canonical_digest,offset_mismatch,stale,unavailable_reason)
VALUES ('ranok-snap-1','ranok','mykolaiv','mykolaivoblenergo','1.1','2026-11-23',
 'scheduled','2026-11-23T05:19:00Z',NULL,0,'2026-11-20T05:00:00Z',
 'ranok-v1','ranok-digest-1',0,0,'')`)
	exec(`INSERT INTO intervals(snapshot_id,interval_id,queue_key,date_label,start_utc,end_utc,certainty)
VALUES ('ranok-snap-1','ranok-int-1','1.1','2026-11-23','2026-11-23T05:30:00Z','2026-11-23T06:30:00Z','definite')`)
	exec(`INSERT INTO snapshot_observations(source_id,region_id,operator_id,queue_key,date_label,digest,first_observed_at)
VALUES ('ranok','mykolaiv','mykolaivoblenergo','1.1','2026-11-23','ranok-digest-1','2026-11-20T05:00:00Z')`)
	exec(`INSERT INTO publication_journal(source,region,operator,queue,date_label,state,stale,
 intervals_json,digest,fetched_at,published_at,last_seen_at,created_at)
VALUES ('ranok','mykolaiv','mykolaivoblenergo','1.1','2026-11-23','scheduled',0,
 '[]','ranok-digest-1','2026-11-23T05:19:00Z',NULL,'2026-11-23T05:19:00Z','2026-11-20T05:00:00Z')`)
	exec(`INSERT INTO scope_watermarks(profile_id,source,region,operator,queue,date_label,
 journal_seq,windows_json,baseline_seq,updated_at)
VALUES ('profile-4242','ranok','mykolaiv','mykolaivoblenergo','1.1','2026-11-23',
 (SELECT seq FROM publication_journal WHERE source='ranok' ORDER BY seq LIMIT 1),'[]',
 (SELECT seq FROM publication_journal WHERE source='ranok' ORDER BY seq LIMIT 1),
 '2026-11-20T05:00:00Z')`)
	exec(`INSERT INTO source_health(source_id,region_id,operator_id,last_success_at,
 consecutive_failures,error_class,payload_version,declared,enabled,mapping_gaps,
 stale,incompatible,incompatible_count,unavailable_reason)
VALUES ('ranok','mykolaiv','mykolaivoblenergo','2026-11-20T05:00:00Z',3,'timeout','ranok-v1',
 1,1,'[]',1,0,0,'')`)
}

type ranokHistory struct {
	snapshots, intervals, observations, journal, watermarks, health string
}

func captureRanokHistory(t *testing.T, db *sql.DB) ranokHistory {
	t.Helper()
	return ranokHistory{
		snapshots: isolationRows(t, db, `SELECT id,source_id,region_id,operator_id,queue_key,date_label,
 publication_state,fetched_at,COALESCE(published_at,''),has_published_at,first_observed_at,
 payload_version,canonical_digest,offset_mismatch,stale,unavailable_reason
 FROM snapshots WHERE source_id='ranok' ORDER BY id`),
		intervals: isolationRows(t, db, `SELECT i.snapshot_id,i.interval_id,i.queue_key,i.date_label,
 i.start_utc,i.end_utc,i.certainty FROM intervals i JOIN snapshots s ON s.id=i.snapshot_id
 WHERE s.source_id='ranok' ORDER BY i.snapshot_id,i.interval_id`),
		observations: isolationRows(t, db, `SELECT source_id,region_id,operator_id,queue_key,date_label,
 digest,first_observed_at FROM snapshot_observations WHERE source_id='ranok'
 ORDER BY operator_id,queue_key,date_label,digest`),
		journal: isolationRows(t, db, `SELECT seq,source,region,operator,queue,date_label,state,stale,
 intervals_json,digest,fetched_at,COALESCE(published_at,''),last_seen_at,created_at
 FROM publication_journal WHERE source='ranok' ORDER BY seq`),
		watermarks: isolationRows(t, db, `SELECT profile_id,source,region,operator,queue,date_label,
 journal_seq,windows_json,baseline_seq,updated_at FROM scope_watermarks
 WHERE source='ranok' ORDER BY profile_id,date_label`),
		health: isolationRows(t, db, `SELECT source_id,region_id,operator_id,COALESCE(last_success_at,''),
 consecutive_failures,error_class,payload_version,declared,enabled,mapping_gaps,stale,
 incompatible,incompatible_count,unavailable_reason FROM source_health
 WHERE source_id='ranok' ORDER BY region_id,operator_id`),
	}
}

func (h ranokHistory) assertUnchanged(t *testing.T, db *sql.DB) {
	t.Helper()
	after := captureRanokHistory(t, db)
	for _, check := range []struct {
		name          string
		before, after string
	}{
		{"snapshots", h.snapshots, after.snapshots},
		{"intervals", h.intervals, after.intervals},
		{"observations", h.observations, after.observations},
		{"journal", h.journal, after.journal},
		{"watermarks", h.watermarks, after.watermarks},
		{"health", h.health, after.health},
	} {
		if check.before != check.after {
			t.Errorf("Ranok %s changed\nbefore:\n%s\nafter:\n%s", check.name, check.before, check.after)
		}
	}
}

// isolationRows renders a stable textual form of every row a query returns so
// a test can assert untouched history without knowing each column's type.
func isolationRows(t *testing.T, db *sql.DB, query string) string {
	t.Helper()
	rows, err := db.Query(query)
	if err != nil {
		t.Fatalf("query history rows: %v\n%s", err, query)
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		t.Fatalf("history columns: %v", err)
	}
	var out []string
	for rows.Next() {
		values := make([]any, len(columns))
		pointers := make([]any, len(columns))
		for index := range values {
			pointers[index] = &values[index]
		}
		if err := rows.Scan(pointers...); err != nil {
			t.Fatalf("scan history row: %v", err)
		}
		parts := make([]string, len(values))
		for index := range values {
			parts[index] = fmt.Sprint(values[index])
		}
		out = append(out, strings.Join(parts, "|"))
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read history rows: %v", err)
	}
	return strings.Join(out, "\n")
}

// --- 3.3 source health -------------------------------------------------------

// Repeated failed fetches for one operator must preserve that operator's last
// good snapshots, keep counting failures in the operator-scoped health row,
// leave the sibling operator healthy, and never touch historical Ranok rows.
func TestMiyinvertorRepeatedFailuresPreserveLastGoodSnapshotsAndRanokHealth(t *testing.T) {
	f := newIsolationFixture(t)
	ctx := context.Background()
	seedRanokHistory(t, f.db)
	ranok := captureRanokHistory(t, f.db)

	if err := f.poll.PollRound(ctx); err != nil {
		t.Fatalf("initial poll round: %v", err)
	}
	lastGoodSnapshots := isolationRows(t, f.db, `SELECT id,source_id,region_id,operator_id,queue_key,
 date_label,publication_state,fetched_at,first_observed_at,payload_version,canonical_digest,stale
 FROM snapshots WHERE source_id='miyinvertor' AND operator_id='tsek' ORDER BY id,date_label`)
	lastGoodIntervals := isolationRows(t, f.db, `SELECT i.snapshot_id,i.interval_id,i.start_utc,i.end_utc,i.certainty
 FROM intervals i JOIN snapshots s ON s.id=i.snapshot_id
 WHERE s.source_id='miyinvertor' AND s.operator_id='tsek' ORDER BY i.snapshot_id,i.interval_id`)
	if lastGoodSnapshots == "" {
		t.Fatal("initial poll stored no tsek snapshots")
	}

	f.pages.setFailed("dnipro-cek", true)
	for attempt := 1; attempt <= 2; attempt++ {
		f.now.Advance(5 * time.Minute)
		if err := f.poll.PollRound(ctx); err == nil {
			t.Fatalf("failed poll %d returned no error", attempt)
		}
	}

	if got := isolationRows(t, f.db, `SELECT id,source_id,region_id,operator_id,queue_key,
 date_label,publication_state,fetched_at,first_observed_at,payload_version,canonical_digest,stale
 FROM snapshots WHERE source_id='miyinvertor' AND operator_id='tsek' ORDER BY id,date_label`); got != lastGoodSnapshots {
		t.Errorf("tsek last good snapshots changed after repeated failures\nwant:\n%s\ngot:\n%s", lastGoodSnapshots, got)
	}
	if got := isolationRows(t, f.db, `SELECT i.snapshot_id,i.interval_id,i.start_utc,i.end_utc,i.certainty
 FROM intervals i JOIN snapshots s ON s.id=i.snapshot_id
 WHERE s.source_id='miyinvertor' AND s.operator_id='tsek' ORDER BY i.snapshot_id,i.interval_id`); got != lastGoodIntervals {
		t.Errorf("tsek last good intervals changed after repeated failures\nwant:\n%s\ngot:\n%s", lastGoodIntervals, got)
	}

	health := &healthStore{db: f.db}
	tsek, found, err := health.LoadSourceHealth(ctx, "miyinvertor", "dnipro", "tsek")
	if err != nil || !found {
		t.Fatalf("load tsek health: found=%v err=%v", found, err)
	}
	if tsek.ConsecutiveFailures != 2 {
		t.Errorf("tsek consecutive failures = %d, want 2", tsek.ConsecutiveFailures)
	}
	if tsek.ErrorClass == "" {
		t.Error("tsek error class is empty after repeated failures")
	}
	dnem, found, err := health.LoadSourceHealth(ctx, "miyinvertor", "dnipro", "dnem")
	if err != nil || !found {
		t.Fatalf("load dnem health: found=%v err=%v", found, err)
	}
	if dnem.ConsecutiveFailures != 0 || dnem.Stale {
		t.Errorf("dnem health degraded by tsek failure: %+v", dnem)
	}
	if !dnem.LastSuccessAt.Equal(f.now.Now()) {
		t.Errorf("dnem last success = %v, want the latest successful fetch %v", dnem.LastSuccessAt, f.now.Now())
	}

	ranok.assertUnchanged(t, f.db)

	adminHealth, err := (&consoleHealth{db: f.db}).Health(ctx)
	if err != nil {
		t.Fatalf("admin health snapshot: %v", err)
	}
	if got := adminHealth.ActiveByRegion["mykolaiv"]; got != "miyinvertor" {
		t.Errorf("admin active source for mykolaiv = %q, want miyinvertor", got)
	}
	if got := adminHealth.ActiveByRegion["dnipro"]; got != "miyinvertor" {
		t.Errorf("admin active source for dnipro = %q, want miyinvertor", got)
	}
	visible := map[string]int{}
	for _, row := range adminHealth.Sources {
		visible[string(row.Source)+"/"+string(row.Operator)] = row.ConsecutiveFailures
	}
	if got := visible["miyinvertor/tsek"]; got != 2 {
		t.Errorf("admin tsek failures = %d, want 2", got)
	}
	if got := visible["miyinvertor/dnem"]; got != 0 {
		t.Errorf("admin dnem failures = %d, want 0", got)
	}
	if got := visible["ranok/mykolaivoblenergo"]; got != 3 {
		t.Errorf("admin Ranok failures = %d, want untouched 3", got)
	}
}

// --- 4.4 live gating ---------------------------------------------------------

// Live views, ScheduleUsable, and the evaluator's snapshot input must resolve
// only the active source. A fresh, alerting historical Ranok stream must never
// surface in `/now` or `/all`, make a schedule usable, or create an intent.
func TestLiveViewsAndAlertResolutionIgnoreRanokHistory(t *testing.T) {
	f := newIsolationFixture(t)
	ctx := context.Background()
	seedRanokHistory(t, f.db)
	ranok := captureRanokHistory(t, f.db)

	live, err := f.poll.loadSnapshots(ctx, "", "", "1.1")
	if err != nil {
		t.Fatalf("load live snapshots: %v", err)
	}
	if len(live) != 0 {
		t.Fatalf("live snapshots before any active fetch = %d, want 0 (Ranok excluded), got %+v", len(live), live)
	}
	alerts := &alertSchedules{pipeline: f.poll}
	if got, err := alerts.Snapshots(ctx, "1.1"); err != nil || len(got) != 0 {
		t.Fatalf("alert snapshot input = %d, %v; want 0, nil", len(got), err)
	}

	usable, err := (&scheduleValidity{pipeline: f.poll}).ScheduleUsable(ctx, "profile-4242")
	if err != nil {
		t.Fatalf("ScheduleUsable: %v", err)
	}
	if usable {
		t.Fatal("ScheduleUsable = true using only historical Ranok data, want false")
	}

	nowView, err := (&telegramStatus{pipeline: f.poll}).Now(ctx, mykolaivScope)
	if err != nil {
		t.Fatalf("status Now: %v", err)
	}
	if nowView.Source == "ranok" {
		t.Error("status Now reports Ranok as the live source")
	}
	if nowView.Current != nil || nowView.Next != nil || nowView.PossibleCurrent != nil || nowView.NextPossible != nil {
		t.Errorf("status Now resolved Ranok intervals: %+v", nowView)
	}
	if nowView.Snapshot.ID == "ranok-snap-1" {
		t.Error("status Now carries the Ranok snapshot identity")
	}

	region, err := (&telegramStatus{pipeline: f.poll}).Region(ctx, "mykolaiv")
	if err != nil {
		t.Fatalf("status Region: %v", err)
	}
	for _, group := range region.Groups {
		for _, queue := range group.Queues {
			if queue.Source == "ranok" || queue.Snapshot.ID == "ranok-snap-1" {
				t.Errorf("region summary resolved Ranok data for queue %s", queue.Queue)
			}
		}
	}

	if err := f.poll.Evaluate(ctx); err != nil {
		t.Fatalf("evaluate: %v", err)
	}
	if got := countRows(t, f.db, `SELECT COUNT(*) FROM intents`); got != 0 {
		t.Errorf("intents created from historical Ranok data = %d, want 0", got)
	}
	if got := countRows(t, f.db, `SELECT COUNT(*) FROM deliveries`); got != 0 {
		t.Errorf("deliveries created from historical Ranok data = %d, want 0", got)
	}

	// A successful active fetch populates live snapshots. The historical Ranok
	// snapshot must still remain excluded and unchanged.
	if err := f.poll.PollRound(ctx); err != nil {
		t.Fatalf("active poll round: %v", err)
	}
	live, err = f.poll.loadSnapshots(ctx, "", "", "1.1")
	if err != nil {
		t.Fatalf("load live snapshots after poll: %v", err)
	}
	if len(live) == 0 {
		t.Fatal("active poll stored no live snapshots")
	}
	for _, snapshot := range live {
		if snapshot.Source != "miyinvertor" {
			t.Errorf("live snapshot source = %q, want miyinvertor", snapshot.Source)
		}
		if snapshot.ID == "ranok-snap-1" {
			t.Error("live snapshots include the Ranok snapshot")
		}
	}
	nowView, err = (&telegramStatus{pipeline: f.poll}).Now(ctx, mykolaivScope)
	if err != nil {
		t.Fatalf("status Now after poll: %v", err)
	}
	if nowView.Source != "miyinvertor" {
		t.Errorf("status Now source = %q, want miyinvertor", nowView.Source)
	}
	if nowView.Snapshot.ID == "ranok-snap-1" {
		t.Error("status Now after poll carries the Ranok snapshot identity")
	}

	ranok.assertUnchanged(t, f.db)
}

// TestConsoleHealthKeepsSimultaneousRegionalSelectionsScoped seeds distinct
// regional activations plus the legacy row and verifies Health resolves each
// region independently while source-health rows stay scoped by source, region,
// and operator.
func TestConsoleHealthKeepsSimultaneousRegionalSelectionsScoped(t *testing.T) {
	f := newIsolationFixture(t)
	ctx := context.Background()
	exec := func(query string) {
		t.Helper()
		if _, err := f.db.ExecContext(ctx, query); err != nil {
			t.Fatalf("seed regional activation and health: %v\n%s", err, query)
		}
	}
	exec(`INSERT INTO source_activation(id,region_id,source_id,activated_at,epoch) VALUES
(2,'mykolaiv','official','2026-11-23T06:00:00Z',2),
(3,'dnipro','miyinvertor','2026-11-23T06:00:00Z',2)`)
	exec(`INSERT INTO source_health(source_id,region_id,operator_id,last_success_at,consecutive_failures,
error_class,payload_version,declared,enabled,mapping_gaps,stale,incompatible,incompatible_count,
unavailable_reason) VALUES
('official','mykolaiv','mykolaivoblenergo','2026-11-23T05:59:00Z',0,'','v2',1,1,'[]',0,0,0,''),
('miyinvertor','dnipro','dnem','2026-11-23T05:58:00Z',2,'timeout','v2',1,1,'[]',1,0,0,''),
('ranok','mykolaiv','mykolaivoblenergo','2026-11-20T05:00:00Z',3,'timeout','v1',1,1,'[]',1,0,0,'')`)
	snapshot, err := (&consoleHealth{db: f.db}).Health(ctx)
	if err != nil {
		t.Fatalf("admin health snapshot: %v", err)
	}
	if got := snapshot.ActiveByRegion["mykolaiv"]; got != "official" {
		t.Errorf("active source for mykolaiv = %q, want official", got)
	}
	if got := snapshot.ActiveByRegion["dnipro"]; got != "miyinvertor" {
		t.Errorf("active source for dnipro = %q, want miyinvertor", got)
	}
	scoped := map[string]int{}
	for _, row := range snapshot.Sources {
		scoped[string(row.Source)+"/"+string(row.Region)+"/"+string(row.Operator)] = row.ConsecutiveFailures
	}
	want := map[string]int{
		"official/mykolaiv/mykolaivoblenergo": 0,
		"miyinvertor/dnipro/dnem":             2,
		"ranok/mykolaiv/mykolaivoblenergo":    3,
	}
	if len(scoped) != len(want) {
		t.Fatalf("scoped source rows = %v, want exactly %v", scoped, want)
	}
	for key, failures := range want {
		if scoped[key] != failures {
			t.Errorf("scoped row %s failures = %d, want %d", key, scoped[key], failures)
		}
	}
}
