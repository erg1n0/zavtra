package app

import (
	"context"
	"testing"
	"time"

	"energy-mk/internal/schedule/model"
)

func TestSaveRegionSnapshotsJournal(t *testing.T) {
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
	exec(`INSERT INTO operators(id,region_id,name) VALUES ('o','r','Operator'),('other','r','Other')`)
	exec(`INSERT INTO queues(region_id,operator_id,queue_key) VALUES ('r','o','q'),('r','other','q')`)
	exec(`INSERT INTO source_activation(id,source_id,activated_at,epoch) VALUES (1,'miyinvertor','2026-11-23T00:00:00Z',1)`)
	exec(`INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (1,1,'now','now'),(2,2,'now','now')`)
	exec(`INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,created_at,updated_at) VALUES ('existing',1,'r','o','q','now','now')`)
	sink := snapshotSink{db: db}
	save := func(snapshots ...model.Snapshot) error {
		return sink.SaveSnapshots(ctx, snapshots)
	}
	mustSave := func(snapshots ...model.Snapshot) {
		t.Helper()
		if err := save(snapshots...); err != nil {
			t.Fatal(err)
		}
	}
	t0 := time.Date(2026, 11, 23, 9, 0, 0, 0, time.UTC)
	a := model.Snapshot{
		ID: "base", Source: "miyinvertor", Region: "r", Operator: "o", Queue: "q", DateLabel: "2026-11-23",
		State: model.StateScheduled, Stale: true,
		Intervals:  []model.Interval{{ID: "i", Queue: "q", DateLabel: "2026-11-23", Start: t0.Add(3 * time.Hour), End: t0.Add(4 * time.Hour), Certainty: model.CertaintyDefinite}},
		Provenance: model.Provenance{Source: "miyinvertor", PayloadVersion: "1", Digest: "a", FetchedAt: t0, FirstObservedAt: t0},
	}
	mustSave(a)
	baseline := func(profile, operator string) int64 {
		t.Helper()
		var journal, baseline int64
		if err := db.QueryRowContext(ctx, `SELECT journal_seq, baseline_seq FROM scope_watermarks WHERE profile_id=? AND region='r' AND operator=? AND queue='q' AND date_label='2026-11-23'`, profile, operator).Scan(&journal, &baseline); err != nil {
			t.Fatal(err)
		}
		if baseline <= 0 || journal != baseline {
			t.Fatalf("bad baseline for %s: journal=%d baseline=%d", profile, journal, baseline)
		}
		return baseline
	}
	var first int64
	if err := db.QueryRowContext(ctx, `SELECT seq FROM publication_journal`).Scan(&first); err != nil {
		t.Fatal(err)
	}
	var stale int
	if err := db.QueryRowContext(ctx, `SELECT stale FROM publication_journal WHERE seq=?`, first).Scan(&stale); err != nil || stale != 1 {
		t.Fatalf("initial journal staleness: %d, %v", stale, err)
	}
	fresh := a
	fresh.Stale = false
	fresh.Provenance.FetchedAt = t0.Add(time.Minute)
	fresh.Provenance.Digest = "different-digest-same-content"
	mustSave(fresh)
	// An unusable first publication never seeds a baseline; the first usable
	// refresh of the same revision seeds it without moving its sequence.
	if got := baseline("existing", "o"); got != first {
		t.Fatalf("baseline seeded at seq %d, want first usable publication %d", got, first)
	}
	var seq int64
	var digest, fetched, seen, created string
	if err := db.QueryRowContext(ctx, `SELECT seq, digest, fetched_at, last_seen_at, created_at, stale FROM publication_journal`).Scan(&seq, &digest, &fetched, &seen, &created, &stale); err != nil {
		t.Fatal(err)
	}
	if seq != first || digest != "a" || fetched != "2026-11-23T09:01:00Z" || seen != fetched || created != "2026-11-23T09:00:00Z" || stale != 0 {
		t.Fatalf("refresh altered revision: %d %q %q %q %q stale=%d", seq, digest, fetched, seen, created, stale)
	}
	if got := countRows(t, db, `SELECT COUNT(*) FROM publication_journal`); got != 1 {
		t.Fatalf("identical content produced %d revisions", got)
	}

	b := fresh
	b.Provenance.FetchedAt = t0.Add(2 * time.Minute)
	b.Provenance.Digest = "b"
	b.Intervals = append([]model.Interval(nil), a.Intervals...)
	b.Intervals[0].Certainty = model.CertaintyPossible
	mustSave(b)
	exec(`INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,created_at,updated_at) VALUES ('late',2,'r','o','q','now','now')`)
	boundary := baseline("late", "o")
	c := b
	c.Provenance.FetchedAt = t0.Add(3 * time.Minute)
	c.Provenance.Digest = "c"
	c.Intervals = nil
	c.State = model.StateNoScheduledOutages
	d := c
	d.Provenance.FetchedAt = t0.Add(4 * time.Minute)
	d.Provenance.Digest = "d"
	d.State = model.StateUnknown
	mustSave(c)
	mustSave(d)
	foreignSource := d
	foreignSource.ID, foreignSource.Source = "foreign-source", "other"
	foreignOperator := d
	foreignOperator.ID, foreignOperator.Operator = "foreign-operator", "other"
	mustSave(foreignSource, foreignOperator)
	if got := countRows(t, db, `SELECT COUNT(*) FROM publication_journal`); got != 6 {
		t.Fatalf("full-key journal contains %d revisions, want 6", got)
	}
	rows, err := db.QueryContext(ctx, `SELECT seq, digest FROM publication_journal WHERE source='miyinvertor' AND region='r' AND operator='o' AND queue='q' AND date_label='2026-11-23' AND seq>? ORDER BY seq`, boundary)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for _, want := range []string{"c", "d"} {
		var next int64
		if !rows.Next() {
			t.Fatalf("missing post-activation revision %s: %v", want, rows.Err())
		}
		if err := rows.Scan(&next, &digest); err != nil || next <= boundary || digest != want {
			t.Fatalf("got revision %d/%q after %d, want %q: %v", next, digest, boundary, want, err)
		}
		boundary = next
	}
	if rows.Next() || rows.Err() != nil {
		t.Fatalf("unexpected additional post-activation revision: %v", rows.Err())
	}
	exec(`UPDATE profiles SET operator_id='other' WHERE id='late'`)
	// The newest active-source entry for the new operator scope is unusable,
	// so reactivation must stay baseline-free instead of reusing an old one.
	if got := countRows(t, db, `SELECT COUNT(*) FROM scope_watermarks WHERE profile_id='late' AND operator='other'`); got != 0 {
		t.Fatalf("scope change seeded %d baselines from an unusable newest entry", got)
	}
	if got := countRows(t, db, `SELECT COUNT(*) FROM scope_watermarks WHERE profile_id='late' AND operator='o'`); got != 0 {
		t.Fatalf("old activation retained %d watermarks", got)
	}

	bad := c
	bad.ID = "invalid"
	bad.Region = "missing"
	if err := save(c, bad); err == nil {
		t.Fatal("save with missing region unexpectedly committed")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = openTestDB(t, cfg)
	if got := countRows(t, db, `SELECT COUNT(*) FROM publication_journal`); got != 6 {
		t.Fatalf("restart exposed partially appended journal: %d rows", got)
	}
	if err := db.QueryRowContext(ctx, `SELECT canonical_digest FROM snapshots WHERE id='base'`).Scan(&digest); err != nil || digest != "d" {
		t.Fatalf("restart exposed partially replaced snapshot: %q, %v", digest, err)
	}
}
