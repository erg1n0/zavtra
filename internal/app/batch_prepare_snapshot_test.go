package app

import (
	"context"
	"database/sql"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/clock"
	"energy-mk/internal/delivery"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/schedule/status"
	"energy-mk/internal/source/offenergy"
	"energy-mk/internal/store"
)

// These tests pin the final pre-send behaviour of the digest hook (tasks 4.1
// and 4.2): the digest is rendered from the latest current authoritative
// usable snapshot of the batch's own full scope and source, a missing, stale,
// or unusable snapshot suppresses without fallback text, a foreign snapshot is
// never substituted, and a revision that lands between the fixed deadline and
// the first dispatch is consumed, reserved, and rendered exactly once.

var (
	batchPrepareNow = time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)
	// Kyiv is UTC+2 in November.
	batchPrepareEarly = time.Date(2026, 11, 23, 16, 0, 0, 0, time.UTC) // 18:00–19:00 local
	batchPrepareLate  = time.Date(2026, 11, 23, 18, 0, 0, 0, time.UTC) // 20:00–21:00 local
)

func prepareInterval(id string, start, end time.Time) model.Interval {
	return model.Interval{
		ID:        id,
		Queue:     "1.1",
		DateLabel: "2026-11-23",
		Start:     start,
		End:       end,
		Certainty: model.CertaintyDefinite,
	}
}

// TestBatchPrepareRendersFreshestAuthoritativeSnapshot covers both the first
// dispatch attempt and a retry: each attempt re-reads the newest usable
// snapshot of the batch's own scope instead of reusing the earlier text.
func TestBatchPrepareRendersFreshestAuthoritativeSnapshot(t *testing.T) {
	db := seedBatchPrepareFixture(t, batchPrepareNow, nil,
		[]model.Interval{prepareInterval("iv-early", batchPrepareEarly, batchPrepareEarly.Add(time.Hour))},
		status.ChangeAdded, 1, 1)
	insertPrepareSnapshot(t, db, prepareSnapshot{
		id:        "snap-earliest",
		fetchedAt: batchPrepareNow.Add(-3 * time.Hour),
		windows:   []model.Interval{prepareInterval("iv-early", batchPrepareEarly, batchPrepareEarly.Add(time.Hour))},
	})
	insertPrepareSnapshot(t, db, prepareSnapshot{
		id:        "snap-freshest",
		fetchedAt: batchPrepareNow.Add(-1 * time.Hour),
		windows:   []model.Interval{prepareInterval("iv-late", batchPrepareLate, batchPrepareLate.Add(time.Hour))},
	})

	first := runBatchPrepare(t, db, batchPrepareNow)
	if first.Suppress || first.Text == "" {
		t.Fatalf("first prepare suppressed: %+v", first)
	}
	if !strings.Contains(first.Text, "20:00–21:00") || strings.Contains(first.Text, "18:00–19:00") {
		t.Fatalf("first prepare did not render the freshest snapshot: %q", first.Text)
	}

	// A newer usable snapshot arriving before the delivery retry must be used
	// for that attempt; the earlier attempt's text is never replayed.
	later := batchPrepareNow.Add(-10 * time.Minute)
	insertPrepareSnapshot(t, db, prepareSnapshot{
		id:        "snap-retry",
		fetchedAt: later,
		windows: []model.Interval{
			prepareInterval("iv-retry", batchPrepareLate.Add(3*time.Hour), batchPrepareLate.Add(4*time.Hour)),
		},
	})
	retry := runBatchPrepare(t, db, batchPrepareNow)
	if retry.Suppress || retry.Text == "" {
		t.Fatalf("retry prepare suppressed: %+v", retry)
	}
	if retry.Text == first.Text || !strings.Contains(retry.Text, "23:00–00:00") {
		t.Fatalf("retry reused frozen text instead of the newest snapshot: %q", retry.Text)
	}
}

// TestBatchPrepareIgnoresForeignSnapshots proves a snapshot of another source,
// region, operator, or date never satisfies the render even when it is fresher
// than the batch's own matching snapshot.
func TestBatchPrepareIgnoresForeignSnapshots(t *testing.T) {
	db := seedBatchPrepareFixture(t, batchPrepareNow, nil,
		[]model.Interval{prepareInterval("iv-early", batchPrepareEarly, batchPrepareEarly.Add(time.Hour))},
		status.ChangeAdded, 1, 1)
	insertPrepareSnapshot(t, db, prepareSnapshot{
		id:        "snap-own",
		fetchedAt: batchPrepareNow.Add(-4 * time.Hour),
		windows:   []model.Interval{prepareInterval("iv-early", batchPrepareEarly, batchPrepareEarly.Add(time.Hour))},
	})
	foreignWindow := []model.Interval{prepareInterval("iv-foreign", batchPrepareLate, batchPrepareLate.Add(time.Hour))}
	insertPrepareSnapshot(t, db, prepareSnapshot{
		id: "snap-foreign-source", source: "other", fetchedAt: batchPrepareNow.Add(-3 * time.Hour), windows: foreignWindow,
	})
	insertPrepareSnapshot(t, db, prepareSnapshot{
		id: "snap-foreign-region", region: "r2", operator: "o2", fetchedAt: batchPrepareNow.Add(-2 * time.Hour), windows: foreignWindow,
	})
	insertPrepareSnapshot(t, db, prepareSnapshot{
		id: "snap-foreign-operator", operator: "obl2", fetchedAt: batchPrepareNow.Add(-1 * time.Hour), windows: foreignWindow,
	})
	insertPrepareSnapshot(t, db, prepareSnapshot{
		id: "snap-foreign-date", date: "2026-11-24", fetchedAt: batchPrepareNow.Add(-30 * time.Minute), windows: foreignWindow,
	})

	got := runBatchPrepare(t, db, batchPrepareNow)
	if got.Suppress || got.Text == "" {
		t.Fatalf("prepare suppressed despite an own-scope snapshot: %+v", got)
	}
	if !strings.Contains(got.Text, "18:00–19:00") || strings.Contains(got.Text, "20:00–21:00") {
		t.Fatalf("digest used a foreign snapshot: %q", got.Text)
	}
}

// TestBatchPrepareSuppressesWithoutUsableAuthoritativeSnapshot covers the
// no-fallback contract: missing, stale, non-authoritative, and foreign-only
// snapshots suppress the attempt with no text at all.
func TestBatchPrepareSuppressesWithoutUsableAuthoritativeSnapshot(t *testing.T) {
	usable := []model.Interval{prepareInterval("iv-early", batchPrepareEarly, batchPrepareEarly.Add(time.Hour))}
	cases := []struct {
		name  string
		seeds []prepareSnapshot
	}{
		{name: "missing snapshot"},
		{
			name: "newest snapshot is stale",
			seeds: []prepareSnapshot{
				{id: "snap-old-usable", fetchedAt: batchPrepareNow.Add(-2 * time.Hour), windows: usable},
				{id: "snap-new-stale", fetchedAt: batchPrepareNow.Add(-time.Hour), windows: usable, stale: true},
			},
		},
		{
			name: "newest snapshot is unpublished",
			seeds: []prepareSnapshot{
				{id: "snap-unpublished", fetchedAt: batchPrepareNow.Add(-time.Hour), state: string(model.StateUnpublished), windows: usable},
			},
		},
		{
			name: "newest snapshot is unknown",
			seeds: []prepareSnapshot{
				{id: "snap-unknown", fetchedAt: batchPrepareNow.Add(-time.Hour), state: string(model.StateUnknown), windows: usable},
			},
		},
		{
			name: "foreign source only",
			seeds: []prepareSnapshot{
				{id: "snap-source-only", source: "other", fetchedAt: batchPrepareNow.Add(-time.Hour), windows: usable},
			},
		},
		{
			name: "foreign region only",
			seeds: []prepareSnapshot{
				{id: "snap-region-only", region: "r2", operator: "o2", fetchedAt: batchPrepareNow.Add(-time.Hour), windows: usable},
			},
		},
		{
			name: "foreign operator only",
			seeds: []prepareSnapshot{
				{id: "snap-operator-only", operator: "obl2", fetchedAt: batchPrepareNow.Add(-time.Hour), windows: usable},
			},
		},
		{
			name: "foreign date only",
			seeds: []prepareSnapshot{
				{id: "snap-date-only", date: "2026-11-24", fetchedAt: batchPrepareNow.Add(-time.Hour), windows: usable},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db := seedBatchPrepareFixture(t, batchPrepareNow, nil, usable, status.ChangeAdded, 1, 1)
			for _, seed := range tc.seeds {
				insertPrepareSnapshot(t, db, seed)
			}

			got := runBatchPrepare(t, db, batchPrepareNow)
			assertBatchPrepareSuppressed(t, db, got, "unusable_schedule")
		})
	}
}

// TestBatchPrepareRecomputesFreshnessAtPreSend pins the final pre-send
// freshness decision: a snapshot row whose persisted stale flag is clear is
// still judged against the current fetch-recency and publication-age policy.
// A source that stopped succeeding, or data older than the policy, suppresses
// with no text and no reservation extension even though the stored flag lies.
func TestBatchPrepareRecomputesFreshnessAtPreSend(t *testing.T) {
	usable := []model.Interval{prepareInterval("iv-early", batchPrepareEarly, batchPrepareEarly.Add(time.Hour))}
	cases := []struct {
		name      string
		health    prepareHealth
		fetchedAt time.Time
		suppress  bool
	}{
		{
			name:      "healthy source and fresh data",
			health:    prepareHealth{hasRow: true, lastSuccess: batchPrepareNow},
			fetchedAt: batchPrepareNow.Add(-time.Hour),
		},
		{
			name:      "fetch recency exceeded",
			health:    prepareHealth{hasRow: true, lastSuccess: batchPrepareNow.Add(-16 * time.Minute)},
			fetchedAt: batchPrepareNow.Add(-time.Hour),
			suppress:  true,
		},
		{
			name:      "no recorded successful fetch",
			health:    prepareHealth{hasRow: true},
			fetchedAt: batchPrepareNow.Add(-time.Hour),
			suppress:  true,
		},
		{
			name:      "source health missing",
			health:    prepareHealth{},
			fetchedAt: batchPrepareNow.Add(-time.Hour),
			suppress:  true,
		},
		{
			name:      "publication age exceeded",
			health:    prepareHealth{hasRow: true, lastSuccess: batchPrepareNow},
			fetchedAt: batchPrepareNow.Add(-25 * time.Hour),
			suppress:  true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db := seedBatchPrepareFixture(t, batchPrepareNow, nil, usable, status.ChangeAdded, 1, 1)
			seedPrepareHealth(t, db, tc.health)
			insertPrepareSnapshot(t, db, prepareSnapshot{
				id: "snap-current-flag", fetchedAt: tc.fetchedAt, windows: usable,
			})

			got := runBatchPrepare(t, db, batchPrepareNow)
			if !tc.suppress {
				if got.Suppress || got.Text == "" {
					t.Fatalf("prepare suppressed fresh data: %+v", got)
				}
				return
			}
			assertBatchPrepareSuppressed(t, db, got, "unusable_schedule")
		})
	}
}

// TestBatchPrepareSkipsClaimedMismatchesWithoutReplay covers a claim whose
// profile scope or notification/settings gate changed after the generation was
// reserved. The attempt is suppressed before anything is sent, and no
// reservation is extended.
func TestBatchPrepareSkipsClaimedMismatchesWithoutReplay(t *testing.T) {
	early := []model.Interval{prepareInterval("iv-early", batchPrepareEarly, batchPrepareEarly.Add(time.Hour))}
	claimCases := []struct {
		name   string
		mutate func(t *testing.T, db *sql.DB)
		reason string
	}{
		{
			name: "profile scope changed",
			mutate: func(t *testing.T, db *sql.DB) {
				execBatchSQL(t, db, `UPDATE profiles SET queue_key='1.2' WHERE id='p1'`)
			},
			reason: "scope_changed",
		},
		{
			name: "notifications disabled",
			mutate: func(t *testing.T, db *sql.DB) {
				execBatchSQL(t, db, `UPDATE profiles SET notifications_enabled=0 WHERE id='p1'`)
			},
			reason: "settings_off",
		},
		{
			name: "deletion requested",
			mutate: func(t *testing.T, db *sql.DB) {
				execBatchSQL(t, db, `UPDATE profiles SET deletion_requested=1 WHERE id='p1'`)
			},
			reason: "settings_off",
		},
	}

	for _, tc := range claimCases {
		t.Run(tc.name, func(t *testing.T) {
			db := seedBatchPrepareFixture(t, batchPrepareNow, nil, early, status.ChangeAdded, 1, 1)
			insertPrepareSnapshot(t, db, prepareSnapshot{
				id: "snap-own", fetchedAt: batchPrepareNow.Add(-time.Hour), windows: early,
			})
			// A revision arriving after the reservation must not be consumed
			// by a claim whose scope or settings no longer match.
			revision := insertPrepareRevision(t, db, batchPrepareLate, batchPrepareNow.Add(-time.Minute))
			tc.mutate(t, db)

			got := runBatchPrepare(t, db, batchPrepareNow)
			assertBatchPrepareSuppressed(t, db, got, tc.reason)
			if events := countBatchEvents(t, db, revision); events != 0 {
				t.Fatalf("skipped claim recorded %d events for revision %d", events, revision)
			}
		})
	}
}

// TestBatchPrepareSuppressesDisabledClaimedEventTypes covers a claim whose
// generation now carries only event types the profile disabled. Nothing is
// sent and no reservation is extended, so the suppressed digest is not
// replayed on a retry.
func TestBatchPrepareSuppressesDisabledClaimedEventTypes(t *testing.T) {
	early := []model.Interval{prepareInterval("iv-early", batchPrepareEarly, batchPrepareEarly.Add(time.Hour))}
	cases := []struct {
		name     string
		kind     status.ChangeKind
		baseline []model.Interval
		current  []model.Interval
		change   int
		cancel   int
	}{
		{
			name: "change event with change disabled", kind: status.ChangeAdded,
			current: early, change: 0, cancel: 1,
		},
		{
			name: "cancellation event with cancellation disabled", kind: status.ChangeRemoved,
			baseline: early, change: 1, cancel: 0,
		},
		{
			name: "change and cancellation both disabled", kind: status.ChangeAdded,
			current: early, change: 0, cancel: 0,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db := seedBatchPrepareFixture(t, batchPrepareNow, tc.baseline, tc.current, tc.kind, tc.change, tc.cancel)
			insertPrepareSnapshot(t, db, prepareSnapshot{
				id:        "snap-own",
				fetchedAt: batchPrepareNow.Add(-time.Hour),
				windows:   tc.current,
			})

			got := runBatchPrepare(t, db, batchPrepareNow)
			assertBatchPrepareSuppressed(t, db, got, "settings_off")
		})
	}
}

// TestBatchPrepareKeepsEnabledEventTypeEligible pins that a change-only or
// cancellation-only batch still sends while its own event type is enabled.
func TestBatchPrepareKeepsEnabledEventTypeEligible(t *testing.T) {
	early := []model.Interval{prepareInterval("iv-early", batchPrepareEarly, batchPrepareEarly.Add(time.Hour))}
	cases := []struct {
		name     string
		kind     status.ChangeKind
		baseline []model.Interval
		current  []model.Interval
		change   int
		cancel   int
		state    string
		want     string
	}{
		{
			name: "change only with cancellation disabled", kind: status.ChangeAdded,
			current: early, change: 1, cancel: 0, want: "18:00–19:00",
		},
		{
			name: "cancellation only with change disabled", kind: status.ChangeRemoved,
			baseline: early, change: 0, cancel: 1, state: string(model.StateNoScheduledOutages),
			want: "відключень не заплановано",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db := seedBatchPrepareFixture(t, batchPrepareNow, tc.baseline, tc.current, tc.kind, tc.change, tc.cancel)
			insertPrepareSnapshot(t, db, prepareSnapshot{
				id:        "snap-own",
				state:     defaultString(tc.state, string(model.StateScheduled)),
				fetchedAt: batchPrepareNow.Add(-time.Hour),
				windows:   tc.current,
			})

			got := runBatchPrepare(t, db, batchPrepareNow)
			if got.Suppress || got.Text == "" {
				t.Fatalf("enabled event type was suppressed: %+v", got)
			}
			if !strings.Contains(got.Text, tc.want) {
				t.Fatalf("digest %q does not contain %q", got.Text, tc.want)
			}
		})
	}
}

// TestBatchPrepareConsumesDeadlineRevisionOnce covers the revision that lands
// between the fixed deadline and the first dispatch: the pre-send transaction
// routes it, extends the reservation to its sequence, consumes its event, and
// renders it once. A retry neither replays it nor adds another event.
func TestBatchPrepareConsumesDeadlineRevisionOnce(t *testing.T) {
	db := seedBatchPrepareFixture(t, batchPrepareNow, nil, nil, "", 1, 1)
	revision := insertPrepareRevision(t, db, batchPrepareLate, batchPrepareNow.Add(-5*time.Minute))
	insertPrepareSnapshot(t, db, prepareSnapshot{
		id:        "snap-revision",
		fetchedAt: batchPrepareNow.Add(-5 * time.Minute),
		windows:   []model.Interval{prepareInterval("iv-late", batchPrepareLate, batchPrepareLate.Add(time.Hour))},
	})

	first := runBatchPrepare(t, db, batchPrepareNow)
	if first.Suppress || first.Text == "" {
		t.Fatalf("first prepare suppressed: %+v", first)
	}
	if occurrences := strings.Count(first.Text, "20:00–21:00"); occurrences != 1 {
		t.Fatalf("revision rendered %d times: %q", occurrences, first.Text)
	}
	assertBatchReservation(t, db, revision)
	if events := countBatchEvents(t, db, revision); events != 1 {
		t.Fatalf("revision recorded %d events, want 1", events)
	}
	if consumed := countConsumedBatchEvents(t, db, revision); consumed != 1 {
		t.Fatalf("revision consumed %d events, want 1", consumed)
	}

	retry := runBatchPrepare(t, db, batchPrepareNow)
	if retry.Suppress || retry.Text != first.Text {
		t.Fatalf("retry changed the frozen digest: first=%q retry=%+v", first.Text, retry)
	}
	if events := countBatchEvents(t, db, revision); events != 1 {
		t.Fatalf("retry replayed the revision: %d events", events)
	}
	assertBatchReservation(t, db, revision)
}

type prepareSnapshot struct {
	id        string
	source    string
	region    string
	operator  string
	queue     string
	date      string
	state     string
	fetchedAt time.Time
	stale     bool
	windows   []model.Interval
}

// prepareHealth describes the source_health row a test seeds for the batch's
// own source and region. hasRow=false models a source that never recorded a
// successful fetch at all.
type prepareHealth struct {
	hasRow      bool
	lastSuccess time.Time
}

func seedPrepareHealth(t *testing.T, db *sql.DB, health prepareHealth) {
	t.Helper()
	if !health.hasRow {
		execBatchSQL(t, db, `DELETE FROM source_health WHERE source_id='miyinvertor' AND region_id='mykolaiv' AND operator_id='obl'`)
		return
	}
	var lastSuccess any
	if !health.lastSuccess.IsZero() {
		lastSuccess = health.lastSuccess.UTC().Format(time.RFC3339)
	}
	execBatchSQL(t, db, `INSERT INTO source_health(source_id,region_id,operator_id,last_success_at,declared,enabled)
VALUES ('miyinvertor','mykolaiv','obl',?,1,1)
ON CONFLICT(source_id,region_id,operator_id) DO UPDATE SET last_success_at=excluded.last_success_at`, lastSuccess)
}

// seedBatchPrepareFixture builds one reserved generation for profile p1 with
// the given edit already recorded, a watermark at the post-edit journal
// revision, and no snapshots. Tests add the snapshots they need.
func seedBatchPrepareFixture(t *testing.T, now time.Time, baseline, current []model.Interval,
	kind status.ChangeKind, change, cancel int) *sql.DB {
	t.Helper()
	ctx := context.Background()
	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "batch-prepare.db"))
	if err != nil {
		t.Fatalf("open test database: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	seedProfileIntentCatalog(t, db)
	execBatchSQL(t, db, `INSERT INTO source_activation(id,source_id,activated_at,epoch) VALUES (1,'miyinvertor','now',1)`)
	seedPrepareForeignCatalog(t, db)

	at := now.Format(time.RFC3339)
	execBatchSQL(t, db, `INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (42,42,?,?)`, at, at)
	execBatchSQL(t, db,
		`INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,alert_change,alert_cancel,created_at,updated_at)
VALUES ('p1',42,'mykolaiv','obl','1.1',?,?,?,?)`, change, cancel, at, at)
	// The final pre-send freshness check judges the batch against its source's
	// last successful region fetch; the fixture represents a healthy source.
	seedPrepareHealth(t, db, prepareHealth{hasRow: true, lastSuccess: now})

	currentJSON := encodePrepareWindows(t, current)
	baselineJSON := encodePrepareWindows(t, baseline)
	state := string(model.StateScheduled)
	if len(current) == 0 {
		state = string(model.StateNoScheduledOutages)
	}
	journal := execBatchSQL(t, db, `INSERT INTO publication_journal(source,region,operator,queue,date_label,state,stale,
 intervals_json,digest,fetched_at,last_seen_at,created_at)
VALUES ('miyinvertor','mykolaiv','obl','1.1','2026-11-23',?,0,?,'d1',?,?,?)`,
		state, currentJSON, at, at, at)
	seq, err := journal.LastInsertId()
	if err != nil {
		t.Fatalf("journal seq: %v", err)
	}
	execBatchSQL(t, db, `INSERT INTO scope_watermarks(profile_id,source,region,operator,queue,date_label,
 journal_seq,windows_json,baseline_seq,updated_at)
VALUES ('p1','miyinvertor','mykolaiv','obl','1.1','2026-11-23',?,?,0,?)
ON CONFLICT(profile_id,source,region,operator,queue,date_label) DO UPDATE SET
 journal_seq=excluded.journal_seq, windows_json=excluded.windows_json,
 baseline_seq=excluded.baseline_seq, updated_at=excluded.updated_at`,
		seq, currentJSON, at)
	execBatchSQL(t, db, `INSERT INTO change_batches(profile_id,region,operator,queue,date_label,source,state,
 baseline_seq,baseline_windows,first_edit_at,deadline)
VALUES ('p1','mykolaiv','obl','1.1','2026-11-23','miyinvertor','reserved',0,?,?,?)`,
		baselineJSON, at, at)

	// A reserved generation always carries its reserved intent; without it the
	// successor reconcile would treat the reservation as a terminal abandoned
	// attempt when a held edit arrives.
	execBatchSQL(t, db, `INSERT INTO intents(id,dedup_key,user_id,profile_id,kind,payload,state,
 not_before,expires_at,created_at,updated_at)
VALUES ('intent-1','batch:1',42,'p1','digest','{}','processing',?,?,?,?)`, at, at, at, at)
	execBatchSQL(t, db, `INSERT INTO deliveries(id,intent_id,user_id,chat_id,state,created_at,updated_at)
VALUES ('delivery-1','intent-1',42,42,'in_flight',?,?)`, at, at)

	if kind != "" {
		var previous, added any
		switch kind {
		case status.ChangeRemoved:
			previous = store.WindowJSON(&baseline[0])
		case status.ChangeAdded:
			added = store.WindowJSON(&current[0])
		}
		execBatchSQL(t, db, `INSERT INTO batch_events(profile_id,region,operator,queue,date_label,event_key,
 observed_at,source_revision,kind,old_window,new_window,route)
VALUES ('p1','mykolaiv','obl','1.1','2026-11-23','event-1',?,?,?,?,?,'queued')`,
			at, seq, string(kind), previous, added)
	}
	return db
}

func seedPrepareForeignCatalog(t *testing.T, db *sql.DB) {
	t.Helper()
	stmts := []string{
		`INSERT INTO regions(id,name,enabled) VALUES ('r2','Інша область',1)`,
		`INSERT INTO operators(id,region_id,name) VALUES ('o2','r2','Інший оператор')`,
		`INSERT INTO queues(region_id,operator_id,queue_key,name) VALUES ('r2','o2','1.1','1.1')`,
		`INSERT INTO operators(id,region_id,name) VALUES ('obl2','mykolaiv','Інший оператор')`,
		`INSERT INTO queues(region_id,operator_id,queue_key,name) VALUES ('mykolaiv','obl2','1.1','1.1')`,
	}
	for _, stmt := range stmts {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("seed foreign catalog %q: %v", stmt, err)
		}
	}
}

func insertPrepareSnapshot(t *testing.T, db *sql.DB, snap prepareSnapshot) {
	t.Helper()
	if snap.source == "" {
		snap.source = "miyinvertor"
	}
	if snap.region == "" {
		snap.region = "mykolaiv"
	}
	if snap.operator == "" {
		snap.operator = "obl"
	}
	if snap.queue == "" {
		snap.queue = "1.1"
	}
	if snap.date == "" {
		snap.date = "2026-11-23"
	}
	if snap.state == "" {
		snap.state = string(model.StateScheduled)
	}
	fetched := snap.fetchedAt.UTC().Format(time.RFC3339)
	stale := 0
	if snap.stale {
		stale = 1
	}
	execBatchSQL(t, db, `INSERT INTO snapshots(id,source_id,region_id,operator_id,queue_key,date_label,
 publication_state,fetched_at,has_published_at,first_observed_at,payload_version,canonical_digest,stale)
VALUES (?,?,?,?,?,?,?,?,0,?,'1',?,?)`,
		snap.id, snap.source, snap.region, snap.operator, snap.queue, snap.date, snap.state,
		fetched, fetched, "digest-"+snap.id, stale)
	for index, interval := range snap.windows {
		id := interval.ID
		if id == "" {
			id = snap.id + "-" + time.Duration(index).String()
		}
		queue := interval.Queue
		if queue == "" {
			queue = model.QueueKey(snap.queue)
		}
		date := interval.DateLabel
		if date == "" {
			date = snap.date
		}
		execBatchSQL(t, db, `INSERT INTO intervals(snapshot_id,interval_id,queue_key,date_label,start_utc,end_utc,certainty)
VALUES (?,?,?,?,?,?,?)`, snap.id, id, string(queue), date,
			interval.Start.UTC().Format(time.RFC3339), interval.End.UTC().Format(time.RFC3339), string(interval.Certainty))
	}
}

// insertPrepareRevision appends one usable scheduled journal revision after the
// fixture's watermark and returns its sequence.
func insertPrepareRevision(t *testing.T, db *sql.DB, start, observedAt time.Time) int64 {
	t.Helper()
	window := []model.Interval{prepareInterval("iv-late", start, start.Add(time.Hour))}
	raw := encodePrepareWindows(t, window)
	at := observedAt.UTC().Format(time.RFC3339)
	result := execBatchSQL(t, db, `INSERT INTO publication_journal(source,region,operator,queue,date_label,state,stale,
 intervals_json,digest,fetched_at,last_seen_at,created_at)
VALUES ('miyinvertor','mykolaiv','obl','1.1','2026-11-23','scheduled',0,?,'d-revision',?,?,?)`,
		raw, at, at, at)
	seq, err := result.LastInsertId()
	if err != nil {
		t.Fatalf("revision seq: %v", err)
	}
	return seq
}

// TestBatchPrepareSuppressesEmergencyEvidenceAfterReservation pins the final
// pre-send emergency recheck: evidence becoming active after the digest was
// reserved suppresses the attempt without text and without extending the
// reservation, so it is never replayed after the evidence clears.
func TestBatchPrepareSuppressesEmergencyEvidenceAfterReservation(t *testing.T) {
	early := []model.Interval{prepareInterval("iv-early", batchPrepareEarly, batchPrepareEarly.Add(time.Hour))}
	db := seedBatchPrepareFixture(t, batchPrepareNow, nil, early, status.ChangeAdded, 1, 1)
	insertPrepareSnapshot(t, db, prepareSnapshot{
		id: "snap-own", fetchedAt: batchPrepareNow.Add(-time.Hour), windows: early,
	})
	execBatchSQL(t, db, `
INSERT INTO emergency_episodes(source_id,region_id,operator_id,state,episode_id,evidence_digest,updated_at)
VALUES (?,?,?,'active','episode-late','digest',?)`,
		string(offenergy.SourceID), "mykolaiv", string(offenergy.Operator),
		batchPrepareNow.Add(-time.Minute).Format(time.RFC3339))

	ctx := context.Background()
	fake := clock.NewFakeClock(batchPrepareNow)
	hook := &batchHook{
		db:        db,
		clock:     fake,
		config:    alert.Config{},
		emergency: newEmergencyEvidenceSource(db, fake, 15*time.Minute, 24*time.Hour),
	}
	var got delivery.BatchPrepare
	if err := store.WithTx(ctx, db, func(tx *sql.Tx) error {
		prepared, err := hook.Prepare(ctx, tx, delivery.BatchRequest{BatchID: 1, Now: batchPrepareNow})
		got = prepared
		return err
	}); err != nil {
		t.Fatalf("prepare batch: %v", err)
	}
	assertBatchPrepareSuppressed(t, db, got, string(alert.SuppressEmergency))
}

func runBatchPrepare(t *testing.T, db *sql.DB, now time.Time) delivery.BatchPrepare {
	t.Helper()
	ctx := context.Background()
	hook := &batchHook{db: db, clock: clock.NewFakeClock(now), config: alert.Config{}}
	var got delivery.BatchPrepare
	err := store.WithTx(ctx, db, func(tx *sql.Tx) error {
		prepared, err := hook.Prepare(ctx, tx, delivery.BatchRequest{BatchID: 1, Now: now})
		got = prepared
		return err
	})
	if err != nil {
		t.Fatalf("prepare batch: %v", err)
	}
	return got
}

func assertBatchPrepareSuppressed(t *testing.T, db *sql.DB, got delivery.BatchPrepare, reason string) {
	t.Helper()
	if !got.Suppress {
		t.Fatalf("prepare was not suppressed: %+v", got)
	}
	if got.Reason != reason {
		t.Fatalf("suppress reason = %q, want %q", got.Reason, reason)
	}
	if got.Text != "" {
		t.Fatalf("suppressed attempt carried fallback text: %q", got.Text)
	}
	var reserved sql.NullInt64
	if err := db.QueryRow(`SELECT reserved_seq FROM change_batches WHERE id=1`).Scan(&reserved); err != nil {
		t.Fatalf("read reservation: %v", err)
	}
	if reserved.Valid {
		t.Fatalf("suppressed attempt extended the reservation to %d", reserved.Int64)
	}
}

func assertBatchReservation(t *testing.T, db *sql.DB, want int64) {
	t.Helper()
	var reserved sql.NullInt64
	var windowsRaw sql.NullString
	if err := db.QueryRow(`SELECT reserved_seq, reserved_windows FROM change_batches WHERE id=1`).
		Scan(&reserved, &windowsRaw); err != nil {
		t.Fatalf("read reservation: %v", err)
	}
	if !reserved.Valid || reserved.Int64 != want {
		t.Fatalf("reserved_seq = %+v, want %d", reserved, want)
	}
	windows, err := store.DecodeJournalWindows(windowsRaw.String, store.BatchScope{
		ProfileID: "p1",
		Source:    "miyinvertor",
		Region:    "mykolaiv",
		Operator:  "obl",
		Queue:     "1.1",
		DateLabel: "2026-11-23",
	})
	if err != nil {
		t.Fatalf("decode reserved windows: %v", err)
	}
	if len(windows) != 1 || !windows[0].Start.Equal(batchPrepareLate) {
		t.Fatalf("reserved windows = %+v, want the deadline revision window", windows)
	}
}

func countBatchEvents(t *testing.T, db *sql.DB, revision int64) int {
	t.Helper()
	return countBatchQuery(t, db, `SELECT count(*) FROM batch_events WHERE source_revision=?`, revision)
}

func countConsumedBatchEvents(t *testing.T, db *sql.DB, revision int64) int {
	t.Helper()
	return countBatchQuery(t, db,
		`SELECT count(*) FROM batch_events WHERE source_revision=? AND consumed_by IS NOT NULL`, revision)
}

func countBatchQuery(t *testing.T, db *sql.DB, query string, args ...any) int {
	t.Helper()
	var count int
	if err := db.QueryRow(query, args...).Scan(&count); err != nil {
		t.Fatalf("count query %q: %v", query, err)
	}
	return count
}

func encodePrepareWindows(t *testing.T, windows []model.Interval) string {
	t.Helper()
	raw, err := store.EncodeJournalWindows(windows)
	if err != nil {
		t.Fatalf("encode windows: %v", err)
	}
	return raw
}

func execBatchSQL(t *testing.T, db *sql.DB, query string, args ...any) sql.Result {
	t.Helper()
	result, err := db.Exec(query, args...)
	if err != nil {
		t.Fatalf("exec %q: %v", query, err)
	}
	return result
}

func defaultString(value, fallback string) string {
	if value == "" {
		return fallback
	}
	return value
}
