package app

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/clock"
	"energy-mk/internal/delivery"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/schedule/status"
	"energy-mk/internal/store"
)

// TestJournalIdenticalRefetchRendersUrgentAlertWithOriginalFooter covers change
// task 1.4 end to end: a stale semantic revision becomes usable through an
// identical re-fetch whose timestamp differs, the real store/app batching path
// routes it as an urgent edit, and the frozen individual text carries the
// originating revision's publication time — or no footer at all when that time
// was unknown — never the re-fetch time.
func TestJournalIdenticalRefetchRendersUrgentAlertWithOriginalFooter(t *testing.T) {
	location, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		t.Fatalf("load Kyiv: %v", err)
	}
	now := time.Date(2026, 11, 23, 16, 10, 0, 0, location)
	published := time.Date(2026, 11, 23, 9, 30, 0, 0, time.UTC)
	const refetched = "2026-11-23T10:10:00Z"
	active := model.Interval{
		ID: "iv-active", Queue: "1.1", DateLabel: "2026-11-23",
		Start: now.Add(-10 * time.Minute), End: now.Add(50 * time.Minute), Certainty: model.CertaintyDefinite,
	}
	moved := model.Interval{
		ID: "iv-active", Queue: "1.1", DateLabel: "2026-11-23",
		Start: now.Add(-10 * time.Minute), End: now.Add(80 * time.Minute), Certainty: model.CertaintyDefinite,
	}

	cases := []struct {
		name      string
		baseline  []model.Interval
		current   []model.Interval
		headline  string
		footer    string
		published any
	}{
		{name: "change known original time", baseline: []model.Interval{active}, current: []model.Interval{moved},
			headline: "🔁 Змінено час відключення", footer: "\n\nОновлено: 11:30", published: "2026-11-23T09:30:00Z"},
		{name: "change unknown original time", baseline: []model.Interval{active}, current: []model.Interval{moved},
			headline: "🔁 Змінено час відключення", published: nil},
		{name: "cancellation known original time", baseline: []model.Interval{active}, current: nil,
			headline: "🚫 Скасовано відключення", footer: "\n\nОновлено: 11:30", published: "2026-11-23T09:30:00Z"},
		{name: "cancellation unknown original time", baseline: []model.Interval{active}, current: nil,
			headline: "🚫 Скасовано відключення", published: nil},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			db := seedRefetchJournal(t, now, testCase.baseline, testCase.current, testCase.published)
			ctx := context.Background()
			profiles, err := (&alertProfiles{db: db}).ActiveProfiles(ctx)
			if err != nil || len(profiles) != 1 {
				t.Fatalf("active profiles = %+v, %v", profiles, err)
			}
			engine, err := alert.NewBatchEngine(clock.NewFakeClock(now), alert.Config{},
				&batchSource{db: db}, &batchStore{db: db, clock: clock.NewFakeClock(now)}, &batchPolicy{db: db})
			if err != nil {
				t.Fatalf("new batch engine: %v", err)
			}
			if err := engine.Run(ctx, profiles, now); err != nil {
				t.Fatalf("run batch engine: %v", err)
			}
			if got := countRows(t, db, `SELECT COUNT(*) FROM publication_journal`); got != 2 {
				t.Fatalf("journal rows = %d, want the original and the re-fetch only", got)
			}
			if got := countRows(t, db, `SELECT COUNT(*) FROM batch_events`); got != 1 {
				t.Fatalf("routed events = %d, want exactly one edit", got)
			}
			if got := countRows(t, db, `SELECT COUNT(*) FROM intents`); got != 1 {
				t.Fatalf("intents = %d, want one frozen urgent alert", got)
			}
			var raw string
			if err := db.QueryRow(`SELECT payload FROM intents`).Scan(&raw); err != nil {
				t.Fatalf("read intent payload: %v", err)
			}
			var decoded alert.Payload
			if err := json.Unmarshal([]byte(raw), &decoded); err != nil {
				t.Fatalf("decode intent payload: %v", err)
			}
			text := decoded.Text
			if !containsLine(text, "<b>"+testCase.headline+"</b>") {
				t.Fatalf("alert headline missing:\n%s", text)
			}
			if testCase.footer != "" && !strings.HasSuffix(text, testCase.footer) {
				t.Fatalf("alert footer = %q, want publication time 11:30:\n%s", text, text)
			}
			if containsLine(text, "12:10") {
				t.Fatalf("alert used the re-fetch time:\n%s", text)
			}
			if testCase.published == nil && strings.Contains(text, "Оновлено") {
				t.Fatalf("unknown original publication gained a footer:\n%s", text)
			}
			if testCase.published != nil && !timeHasFooter(text) {
				t.Fatalf("known original publication lost its footer:\n%s", text)
			}
			_ = published
			_ = refetched
		})
	}
}

// TestBatchPreparePropagatesDigestRenderError covers change task 4.2 at the
// real application hook: a render failure is returned to the outbox (rolling
// its transaction back) instead of becoming a suppression, empty text, or a
// close reason, and the bound includes the known publication footer.
func TestBatchPreparePropagatesDigestRenderError(t *testing.T) {
	location, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		t.Fatalf("load Kyiv: %v", err)
	}
	now := time.Date(2026, 11, 23, 12, 0, 0, 0, location)
	window := prepareInterval("iv-1", now.Add(4*time.Hour), now.Add(5*time.Hour))
	db := seedBatchPrepareFixture(t, now, nil, []model.Interval{window}, status.ChangeAdded, 1, 1)
	insertPrepareSnapshot(t, db, prepareSnapshot{
		id: "snap-1", state: string(model.StateScheduled), fetchedAt: now.Add(-time.Minute), windows: []model.Interval{window},
	})
	execBatchSQL(t, db, `UPDATE snapshots SET published_at=?, has_published_at=1 WHERE id='snap-1'`,
		now.Add(-30*time.Minute).UTC().Format(time.RFC3339))
	// The header plus the known footer alone exceed the digest bound.
	execBatchSQL(t, db, `UPDATE regions SET name=? WHERE id='mykolaiv'`, repeatRune('я', 4096))
	before := countRows(t, db, `SELECT COUNT(*) FROM intents`)

	hook := &batchHook{db: db, clock: clock.NewFakeClock(now), config: alert.Config{}}
	ctx := context.Background()
	var gotSuppress bool
	err = store.WithTx(ctx, db, func(tx *sql.Tx) error {
		preparedHook, err := hook.Prepare(ctx, tx, delivery.BatchRequest{BatchID: 1, Now: now})
		gotSuppress = preparedHook.Suppress || preparedHook.Reason != "" || preparedHook.Text != ""
		return err
	})
	if !errors.Is(err, alert.ErrDigestTooLong) {
		t.Fatalf("prepare error = %v, want ErrDigestTooLong", err)
	}
	if gotSuppress {
		t.Fatalf("render error became a suppression decision instead of an error")
	}
	if after := countRows(t, db, `SELECT COUNT(*) FROM intents`); after != before {
		t.Fatalf("render error persisted intents: %d -> %d", before, after)
	}
	var reserved sql.NullInt64
	if err := db.QueryRow(`SELECT reserved_seq FROM change_batches WHERE id=1`).Scan(&reserved); err != nil {
		t.Fatalf("read reservation: %v", err)
	}
	if reserved.Valid {
		t.Fatalf("failed prepare extended the reservation to %d", reserved.Int64)
	}
}

// TestBatchPrepareRetriesAfterRenderError covers change task 4.4: a failed
// prepare leaves the attempt open, and the next attempt re-runs Prepare and
// renders fresh text from the snapshot instead of resending a stored string.
func TestBatchPrepareRetriesAfterRenderError(t *testing.T) {
	location, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		t.Fatalf("load Kyiv: %v", err)
	}
	now := time.Date(2026, 11, 23, 14, 0, 0, 0, location)
	window := prepareInterval("iv-1", now.Add(4*time.Hour), now.Add(5*time.Hour))
	db := seedBatchPrepareFixture(t, now, nil, []model.Interval{window}, status.ChangeAdded, 1, 1)
	insertPrepareSnapshot(t, db, prepareSnapshot{
		id: "snap-1", state: string(model.StateScheduled), fetchedAt: now.Add(-time.Minute), windows: []model.Interval{window},
	})
	execBatchSQL(t, db, `UPDATE snapshots SET published_at=?, has_published_at=1 WHERE id='snap-1'`,
		now.Add(-30*time.Minute).UTC().Format(time.RFC3339))
	before := countRows(t, db, `SELECT COUNT(*) FROM intents`)
	hook := &batchHook{db: db, clock: clock.NewFakeClock(now), config: alert.Config{}}
	ctx := context.Background()

	// The oversized region name makes the header plus known footer exceed the
	// digest bound, so the first attempt returns an error and rolls back.
	execBatchSQL(t, db, `UPDATE regions SET name=? WHERE id='mykolaiv'`, repeatRune('я', 4096))
	err = store.WithTx(ctx, db, func(tx *sql.Tx) error {
		_, err := hook.Prepare(ctx, tx, delivery.BatchRequest{BatchID: 1, Now: now})
		return err
	})
	if !errors.Is(err, alert.ErrDigestTooLong) {
		t.Fatalf("first prepare error = %v, want ErrDigestTooLong", err)
	}

	// The retry re-runs Prepare from the current catalog and snapshot.
	execBatchSQL(t, db, `UPDATE regions SET name='Миколаївська область' WHERE id='mykolaiv'`)
	var retried delivery.BatchPrepare
	err = store.WithTx(ctx, db, func(tx *sql.Tx) error {
		retried, err = hook.Prepare(ctx, tx, delivery.BatchRequest{BatchID: 1, Now: now})
		return err
	})
	if err != nil {
		t.Fatalf("retry prepare error: %v", err)
	}
	if retried.Suppress || retried.Text == "" {
		t.Fatalf("retry suppressed instead of rendering: %+v", retried)
	}
	if !strings.Contains(retried.Text, "18:00–19:00") {
		t.Fatalf("retry did not render the snapshot windows: %q", retried.Text)
	}
	if !strings.HasSuffix(retried.Text, "\n\nОновлено: 13:30") {
		t.Fatalf("retry did not render the snapshot publication footer: %q", retried.Text)
	}
	if after := countRows(t, db, `SELECT COUNT(*) FROM intents`); after != before {
		t.Fatalf("prepare persisted digest intents: %d -> %d", before, after)
	}
}

func repeatRune(value rune, count int) string {
	runes := make([]rune, count)
	for i := range runes {
		runes[i] = value
	}
	return string(runes)
}

func containsLine(text, want string) bool {
	for _, line := range strings.Split(text, "\n") {
		if line == want {
			return true
		}
	}
	return false
}

func timeHasFooter(text string) bool {
	return strings.HasSuffix(text, "\n\nОновлено: 11:30")
}

// seedRefetchJournal seeds one usable baseline revision, a stale semantic
// revision with the given publication provenance, and an identical re-fetch
// whose snapshot timestamp differs. RecordPublication makes the stale revision
// usable without appending or replacing it.
func seedRefetchJournal(t *testing.T, now time.Time, baseline, current []model.Interval, published any) *sql.DB {
	t.Helper()
	ctx := context.Background()
	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "refetch-footer.db"))
	if err != nil {
		t.Fatalf("open test database: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	seedProfileIntentCatalog(t, db)
	execBatchSQL(t, db, `INSERT INTO source_activation(id,source_id,activated_at,epoch) VALUES (1,'miyinvertor','now',1)`)
	at := now.UTC().Format(time.RFC3339)
	execBatchSQL(t, db, `INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (42,42,?,?)`, at, at)
	execBatchSQL(t, db, `INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,alert_change,alert_cancel,created_at,updated_at)
VALUES ('p1',42,'mykolaiv','obl','1.1',1,1,?,?)`, at, at)
	seedPrepareHealth(t, db, prepareHealth{hasRow: true, lastSuccess: now})

	baselineJSON := encodePrepareWindows(t, baseline)
	state := string(model.StateScheduled)
	if len(current) == 0 {
		state = string(model.StateNoScheduledOutages)
	}
	currentJSON := encodePrepareWindows(t, current)
	execBatchSQL(t, db, `INSERT INTO publication_journal(source,region,operator,queue,date_label,state,stale,
 intervals_json,digest,fetched_at,published_at,last_seen_at,created_at)
VALUES ('miyinvertor','mykolaiv','obl','1.1','2026-11-23','scheduled',0,?,'d1',?,NULL,?,?)`,
		baselineJSON, at, at, at)
	execBatchSQL(t, db, `UPDATE scope_watermarks SET journal_seq=1, windows_json=?, baseline_seq=1, updated_at=?
WHERE profile_id='p1' AND source='miyinvertor'`, baselineJSON, at)
	execBatchSQL(t, db, `INSERT INTO publication_journal(source,region,operator,queue,date_label,state,stale,
 intervals_json,digest,fetched_at,published_at,last_seen_at,created_at)
VALUES ('miyinvertor','mykolaiv','obl','1.1','2026-11-23',?,1,?,'digest-refetch',?,?,?,?)`,
		state, currentJSON, at, published, at, at)

	insertPrepareSnapshot(t, db, prepareSnapshot{
		id: "refetch", state: state, fetchedAt: now.Add(10 * time.Minute), windows: current,
	})
	execBatchSQL(t, db, `UPDATE snapshots SET fetched_at=?, published_at=?, has_published_at=1 WHERE id='refetch'`,
		"2026-11-23T10:10:00Z", "2026-11-23T10:10:00Z")
	if err := store.WithTx(ctx, db, func(tx *sql.Tx) error {
		return store.RecordPublication(ctx, tx, "refetch")
	}); err != nil {
		t.Fatalf("record identical re-fetch: %v", err)
	}
	return db
}
