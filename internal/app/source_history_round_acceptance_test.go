package app

import (
	"context"
	"reflect"
	"testing"
	"time"

	"energy-mk/internal/clock"
)

// TestSourceHistoryOfflineRounds exercises the real poller, parser, commit and
// recorder together while the transport serves only captured fixture pages.
func TestSourceHistoryOfflineRounds(t *testing.T) {
	ctx := context.Background()
	f := newPipelineFixture(t)
	now := clock.NewFakeClock(time.Date(2026, time.November, 23, 12, 0, 0, 0, time.UTC))
	transport := &recordingTransport{pages: map[string][]byte{
		"/grafik/dnipro": dnemBody(t),
		"/grafik/dnipro-cek": readMiyinvertorFixture(t, "dnipro-cek.html"),
	}}
	p, _, _ := newOperatorPoller(t, dniproRegistry(t), now, transport)
	p.historyDB = f.db
	p.commit = &roundCommitStore{db: f.db}

	count := func(query string, args ...any) int {
		t.Helper()
		var n int
		if err := f.db.QueryRowContext(ctx, query, args...).Scan(&n); err != nil { t.Fatal(err) }
		return n
	}
	rows := func(query string) []string {
		t.Helper()
		r, err := f.db.QueryContext(ctx, query)
		if err != nil { t.Fatal(err) }
		defer r.Close()
		var values []string
		for r.Next() { var value string; if err := r.Scan(&value); err != nil { t.Fatal(err) }; values = append(values, value) }
		if err := r.Err(); err != nil { t.Fatal(err) }
		return values
	}
	journal := func() []string { return rows(`SELECT printf('%d|%s|%s|%s|%s|%s|%s|%d|%s|%s',seq,source,region,operator,queue,date_label,state,stale,intervals_json,digest) FROM publication_journal ORDER BY seq`) }
	snapshots := func() []string { return rows(`SELECT id || '|' || canonical_digest FROM snapshots ORDER BY id`) }
	assertResults := func(changed any, parse, commit string, status int) {
		t.Helper()
		var n int
		query := `SELECT count(*) FROM source_results r JOIN source_result_attempts l ON l.result_id=r.result_id JOIN source_attempts a ON a.attempt_id=l.attempt_id WHERE r.parse_outcome=? AND r.commit_outcome=? AND r.changed IS ? AND r.completed_at IS NOT NULL AND a.http_status=? AND a.fetch_group_id=r.fetch_group_id`
		if err := f.db.QueryRowContext(ctx, query, parse, commit, changed, status).Scan(&n); err != nil { t.Fatal(err) }
		if n != 2 { t.Fatalf("%s/%s changed=%v: linked completed results=%d, want 2", parse, commit, changed, n) }
	}

	if round := p.Poll(ctx); round.Err != nil { t.Fatalf("changed poll: %v", round.Err) }
	assertResults(true, "accepted", "confirmed", 200)
	before := journal()
	if len(before) == 0 { t.Fatal("changed round appended no journal revisions") }
	if n := count(`SELECT count(*) FROM source_publication_bodies`); n != len(before) { t.Fatalf("publication links=%d, journal revisions=%d", n, len(before)) }
	if n := count(`SELECT count(*) FROM publication_journal j LEFT JOIN source_publication_bodies b ON b.journal_seq=j.seq LEFT JOIN source_results r ON r.result_id=b.result_id WHERE b.result_id IS NULL OR r.operator_id<>j.operator OR r.changed<>1 OR r.commit_outcome<>'confirmed'`); n != 0 { t.Fatalf("unlinked or wrongly linked revisions=%d", n) }
	if n := count(`SELECT count(*) FROM source_result_bodies WHERE purpose='changed_publication' AND availability='available'`); n != 2 { t.Fatalf("changed bodies=%d, want 2", n) }
	firstSnapshots := snapshots()
	if len(firstSnapshots) == 0 { t.Fatal("changed round saved no snapshots") }

	if round := p.Poll(ctx); round.Err != nil { t.Fatalf("unchanged poll: %v", round.Err) }
	assertResults(false, "accepted", "confirmed", 200)
	if got := journal(); !reflect.DeepEqual(got, before) { t.Fatal("unchanged round changed semantic journal") }
	if n := count(`SELECT count(*) FROM source_result_bodies b JOIN source_results r ON r.result_id=b.result_id WHERE r.changed=0`); n != 0 { t.Fatalf("unchanged result bodies=%d", n) }
	if n := count(`SELECT count(*) FROM source_publication_bodies b JOIN source_results r ON r.result_id=b.result_id WHERE r.changed=0`); n != 0 { t.Fatalf("unchanged publication links=%d", n) }
	if got := snapshots(); !reflect.DeepEqual(got, firstSnapshots) { t.Fatal("unchanged round changed authoritative snapshots") }

	transport.mu.Lock()
	transport.failures = map[string]bool{"/grafik/dnipro": true, "/grafik/dnipro-cek": true}
	transport.mu.Unlock()
	_ = p.Poll(ctx)
	assertResults(nil, "failed", "unattempted", 404)
	if got := journal(); !reflect.DeepEqual(got, before) { t.Fatal("failed round changed semantic journal") }
	if got := snapshots(); !reflect.DeepEqual(got, firstSnapshots) { t.Fatal("failed round changed authoritative snapshots") }
	if n := count(`SELECT count(*) FROM source_results WHERE parse_outcome='failed' AND changed IS NOT NULL`); n != 0 { t.Fatalf("failed results with fabricated change=%d", n) }
	if n := count(`SELECT count(*) FROM source_results WHERE parse_outcome='failed' AND commit_outcome='confirmed'`); n != 0 { t.Fatalf("failed results with fabricated commit=%d", n) }
	if n := count(`SELECT count(*) FROM source_attempts`); n != 6 { t.Fatalf("durable attempts=%d, want 6", n) }
	if n := count(`SELECT count(*) FROM source_results`); n != 6 { t.Fatalf("durable results=%d, want 6", n) }
}
