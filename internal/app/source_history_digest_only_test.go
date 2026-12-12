package app

import (
	"context"
	"reflect"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/store"
)

// digestOnlyCommit models a digest-only content signal: the real fenced commit
// confirms that no semantic journal revision was appended, while the digest
// signal delivered to the poller says the raw publication content changed.
// Such a signal can arise when raw intervals repeat without changing the
// distinct semantic windows recorded in the journal.
type digestOnlyCommit struct {
	t        *testing.T
	inner    *roundCommitStore
	calls    int
	observed bool
}

func (c *digestOnlyCommit) SaveOperatorRound(ctx context.Context, snapshots []model.Snapshot, health model.SourceHealth, publications ...store.DNEMPublication) (bool, error) {
	changed, _, err := c.SaveOperatorRoundWithRevisions(ctx, snapshots, health, publications...)
	return changed, err
}

func (c *digestOnlyCommit) SaveOperatorRoundWithRevisions(ctx context.Context, snapshots []model.Snapshot, health model.SourceHealth, publications ...store.DNEMPublication) (bool, []store.PublicationRevision, error) {
	changed, revisions, err := c.inner.SaveOperatorRoundWithRevisions(ctx, snapshots, health, publications...)
	if err != nil {
		return false, nil, err
	}
	c.calls++
	if !changed && len(revisions) > 0 {
		for _, revision := range revisions {
			if revision.Appended {
				c.t.Fatalf("digest-only fixture appended semantic revision %+v", revision)
			}
		}
		c.observed = true
	}
	return true, revisions, nil
}

func TestSourceHistoryDigestOnlyChangeDoesNotAdmitPublicationBody(t *testing.T) {
	ctx := context.Background()
	f := newPipelineFixture(t)
	now := clock.NewFakeClock(time.Date(2026, time.November, 23, 12, 0, 0, 0, time.UTC))
	transport := &recordingTransport{pages: map[string][]byte{
		"/grafik/dnipro":     dnemBody(t),
		"/grafik/dnipro-cek": readMiyinvertorFixture(t, "dnipro-cek.html"),
	}}
	p, _, _ := newOperatorPoller(t, dniproRegistry(t), now, transport)
	p.historyDB = f.db
	real := &roundCommitStore{db: f.db}
	p.commit = real

	if round := p.Poll(ctx); round.Err != nil {
		t.Fatalf("baseline poll: %v", round.Err)
	}
	journal := func() []string {
		t.Helper()
		rows, err := f.db.QueryContext(ctx, `SELECT printf('%d|%s|%s|%s|%s|%s|%s|%d|%s|%s',seq,source,region,operator,queue,date_label,state,stale,intervals_json,digest) FROM publication_journal ORDER BY seq`)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var values []string
		for rows.Next() {
			var value string
			if err := rows.Scan(&value); err != nil {
				t.Fatal(err)
			}
			values = append(values, value)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		return values
	}
	before := journal()
	if len(before) == 0 {
		t.Fatal("baseline poll appended no semantic revisions")
	}

	digestOnly := &digestOnlyCommit{t: t, inner: real}
	p.commit = digestOnly
	if round := p.Poll(ctx); round.Err != nil {
		t.Fatalf("digest-only poll: %v", round.Err)
	}
	if digestOnly.calls != 2 || !digestOnly.observed {
		t.Fatalf("digest-only signal calls=%d observed=%v", digestOnly.calls, digestOnly.observed)
	}
	if got := journal(); !reflect.DeepEqual(got, before) {
		t.Fatal("digest-only round appended a semantic revision")
	}

	var resultID string
	query := `SELECT result_id FROM source_results WHERE operator_id='dnem' ORDER BY rowid DESC LIMIT 1`
	if err := f.db.QueryRowContext(ctx, query).Scan(&resultID); err != nil {
		t.Fatal(err)
	}
	count := func(query string, args ...any) int {
		t.Helper()
		var n int
		if err := f.db.QueryRowContext(ctx, query, args...).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if n := count(`SELECT count(*) FROM source_results WHERE result_id=? AND parse_outcome='accepted' AND commit_outcome='confirmed' AND changed IS 0`, resultID); n != 1 {
		t.Fatalf("digest-only result marked unchanged: rows=%d, want 1", n)
	}
	if n := count(`SELECT count(*) FROM source_result_bodies WHERE result_id=? AND purpose='changed_publication'`, resultID); n != 0 {
		t.Fatalf("digest-only result admitted %d changed-publication bodies, want 0", n)
	}
	if n := count(`SELECT count(*) FROM source_publication_bodies b JOIN source_results r ON r.result_id=b.result_id WHERE b.result_id=?`, resultID); n != 0 {
		t.Fatalf("digest-only result linked %d publication bodies, want 0", n)
	}
}
