package store

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
)

// TestSuspensionRecoveryRebaselinesAtFirstUsablePublication covers task 4.5's
// re-baseline half at the durable mechanism: an explicit suspension deletes the
// scope watermark, a still-unusable publication after the suspension does not
// seed a baseline, and the first subsequently usable publication seeds one at
// its own sequence and creation instant. Further usable revisions keep that
// first post-suspension baseline instead of moving it.
func TestSuspensionRecoveryRebaselinesAtFirstUsablePublication(t *testing.T) {
	ctx := context.Background()
	db, err := Open(ctx, filepath.Join(t.TempDir(), "suspension.db"))
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	exec := func(query string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query); err != nil {
			t.Fatalf("%s: %v", query, err)
		}
	}
	exec(`INSERT INTO regions(id,name) VALUES ('dnipro','Dnipro')`)
	exec(`INSERT INTO operators(id,region_id,name) VALUES ('dnem','dnipro','ДнЕМ')`)
	exec(`INSERT INTO queues(region_id,operator_id,queue_key) VALUES ('dnipro','dnem','3.1')`)
	exec(`INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (7,7,'2026-11-24T08:00:00Z','2026-11-24T08:00:00Z')`)
	exec(`INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,created_at,updated_at)
VALUES ('p',7,'dnipro','dnem','3.1','2026-11-24T08:00:00Z','2026-11-24T08:00:00Z')`)
	exec(`INSERT INTO source_activation(id,source_id,activated_at,epoch) VALUES (1,'miyinvertor','2026-11-24T09:00:00Z',1)`)

	insertJournal := func(seq int, state, unavailableReason string, stale int, createdAt string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, `
INSERT INTO publication_journal(seq,source,region,operator,queue,date_label,state,stale,
 intervals_json,digest,fetched_at,last_seen_at,created_at,unavailable_reason)
VALUES (?,'miyinvertor','dnipro','dnem','3.1','2026-11-23',?,?,'[]',?,?,?,?,?)`,
			seq, state, stale, "digest-"+createdAt, createdAt, createdAt, createdAt, unavailableReason); err != nil {
			t.Fatalf("insert journal seq %d: %v", seq, err)
		}
	}
	assertBaseline := func(want int64, wantAt string) {
		t.Helper()
		var journalSeq, baselineSeq int64
		var baselineAt string
		err := db.QueryRowContext(ctx, `
SELECT journal_seq, baseline_seq, baseline_at FROM scope_watermarks
WHERE profile_id='p' AND source='miyinvertor' AND region='dnipro' AND operator='dnem'
 AND queue='3.1' AND date_label='2026-11-23'`).Scan(&journalSeq, &baselineSeq, &baselineAt)
		if want == 0 {
			if err == nil {
				t.Fatalf("watermark = %d/%d/%q, want none", journalSeq, baselineSeq, baselineAt)
			}
			if err != sql.ErrNoRows {
				t.Fatalf("read watermark: %v", err)
			}
			return
		}
		if err != nil {
			t.Fatalf("read watermark: %v", err)
		}
		if journalSeq != want || baselineSeq != want || baselineAt != wantAt {
			t.Fatalf("watermark = %d/%d/%q, want %d/%d/%q",
				journalSeq, baselineSeq, baselineAt, want, want, wantAt)
		}
	}

	// The pre-suspension usable publication is the first-ever baseline.
	insertJournal(1, "scheduled", "", 0, "2026-11-24T09:05:00Z")
	assertBaseline(1, "2026-11-24T09:05:00Z")

	// The explicit suspension drops the scope watermark.
	insertJournal(2, "unknown", "suspended", 0, "2026-11-24T10:00:00Z")
	assertBaseline(0, "")

	// Neither post-recovery unusable revision may seed a baseline: one is
	// stale, the other carries a non-suspension unavailable reason.
	insertJournal(3, "scheduled", "", 1, "2026-11-24T10:30:00Z")
	assertBaseline(0, "")
	insertJournal(4, "scheduled", "incompatible", 0, "2026-11-24T10:45:00Z")
	assertBaseline(0, "")

	// The first usable publication after recovery becomes the new baseline at
	// its own sequence and creation instant, not at the suspension instant.
	insertJournal(5, "scheduled", "", 0, "2026-11-24T11:00:00Z")
	assertBaseline(5, "2026-11-24T11:00:00Z")

	// A later usable revision does not move the first post-suspension baseline.
	insertJournal(6, "scheduled", "", 0, "2026-11-24T11:20:00Z")
	assertBaseline(5, "2026-11-24T11:00:00Z")
}
