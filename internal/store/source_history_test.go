package store

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"
)

func TestBeginSourceHistoryResultRollsBackWhenAttemptIsOutsideGroup(t *testing.T) {
	ctx := context.Background()
	db, err := Open(ctx, filepath.Join(t.TempDir(), "association.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	start := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	for _, a := range []SourceHistoryAttempt{
		{ID: "owner", GroupID: "group", Source: "official", Region: "mykolaiv", Endpoint: "gpv", Ordinal: 1, StartedAt: start, Coordinator: true},
		{ID: "foreign", GroupID: "other", Source: "official", Region: "mykolaiv", Endpoint: "gpv", Ordinal: 1, StartedAt: start, Coordinator: true},
	} {
		if err := ReserveSourceHistoryAttempt(ctx, db, a); err != nil {
			t.Fatal(err)
		}
	}
	r := SourceHistoryResult{ID: "result", GroupID: "group", CoordinatorID: "owner", Source: "official", Region: "mykolaiv", Operator: "mykolaivoblenergo", RoundID: "round", ParserVersion: "v1", StartedAt: start}
	if err := BeginSourceHistoryResult(ctx, db, r, []string{"foreign"}); err == nil {
		t.Fatal("expected cross-group association rejection")
	}
	var results, links int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM source_results`).Scan(&results); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM source_result_attempts`).Scan(&links); err != nil {
		t.Fatal(err)
	}
	if results != 0 || links != 0 {
		t.Fatalf("partial result persisted: results=%d links=%d", results, links)
	}
}
func TestBeginAndFinalizeSourceHistoryResultKeepsConfirmedChange(t *testing.T) {
	ctx := context.Background()
	db, err := Open(ctx, filepath.Join(t.TempDir(), "result.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	start := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	if err := ReserveSourceHistoryAttempt(ctx, db, SourceHistoryAttempt{ID: "attempt", GroupID: "group", Source: "official", Region: "mykolaiv", Endpoint: "gpv", Ordinal: 1, StartedAt: start, Coordinator: true}); err != nil {
		t.Fatal(err)
	}
	result := SourceHistoryResult{ID: "result", GroupID: "group", CoordinatorID: "attempt", Source: "official", Region: "mykolaiv", Operator: "mykolaivoblenergo", RoundID: "round", ParserVersion: "v1", StartedAt: start}
	if err := BeginSourceHistoryResult(ctx, db, result, []string{"attempt"}); err != nil {
		t.Fatal(err)
	}
	changed := true
	if err := FinalizeAcceptedSourceHistory(ctx, db, "result", start.Add(time.Second), &changed); err != nil {
		t.Fatal(err)
	}
	var parse, commit string
	var got int
	if err := db.QueryRowContext(ctx, `SELECT parse_outcome,commit_outcome,changed FROM source_results WHERE result_id='result'`).Scan(&parse, &commit, &got); err != nil {
		t.Fatal(err)
	}
	if parse != "accepted" || commit != "confirmed" || got != 1 {
		t.Fatalf("unexpected result: %s %s %d", parse, commit, got)
	}
	var links int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM source_result_attempts WHERE result_id='result'`).Scan(&links); err != nil || links != 1 {
		t.Fatalf("attempt link count %d: %v", links, err)
	}
}
func TestReserveSourceHistoryAttemptCreatesPendingCoordinator(t *testing.T) {
	ctx := context.Background()
	db, err := Open(ctx, filepath.Join(t.TempDir(), "reserve.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	err = ReserveSourceHistoryAttempt(ctx, db, SourceHistoryAttempt{
		ID: "attempt-1", GroupID: "group-1", Source: "official",
		Region: "mykolaiv", Endpoint: "gpv", Ordinal: 1,
		StartedAt: now, Coordinator: true,
	})
	if err != nil {
		t.Fatalf("reserve attempt: %v", err)
	}
	var started, expires, protected int64
	var sealed int
	var transport string
	if err := db.QueryRowContext(ctx, `SELECT started_at,expires_at,protected_until,sealed,transport_class FROM source_attempts WHERE attempt_id='attempt-1'`).Scan(&started, &expires, &protected, &sealed, &transport); err != nil {
		t.Fatal(err)
	}
	if started != now.UnixMilli() || expires != started+2592000000 || protected != started+300000 || sealed != 0 || transport != "pending" {
		t.Fatalf("unexpected pending attempt: %d %d %d %d %s", started, expires, protected, sealed, transport)
	}
}

func TestSourceHistoryMigrationEmptyAndRestrictive(t *testing.T) {
	db, err := Open(context.Background(), filepath.Join(t.TempDir(), "history.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var n int
	if err := db.QueryRow(`SELECT attempts+results+consumption_links+result_bodies+publication_links+bodies+compressed_bytes FROM source_storage_usage WHERE id=1`).Scan(&n); err != nil || n != 0 {
		t.Fatalf("initial usage %d: %v", n, err)
	}
	for _, table := range []string{"source_attempts", "source_results", "source_result_attempts", "source_bodies", "source_result_bodies", "source_publication_bodies"} {
		if err := db.QueryRow(`SELECT count(*) FROM ` + table).Scan(&n); err != nil || n != 0 {
			t.Fatalf("fabricated history %s: %d %v", table, n, err)
		}
	}
}

func TestSourceHistoryCleanupExpiredGroup(t *testing.T) {
	ctx := context.Background()
	db, err := Open(ctx, filepath.Join(t.TempDir(), "cleanup.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	_, err = db.Exec(`INSERT INTO source_attempts(attempt_id,fetch_group_id,source_id,region_id,endpoint_id,ordinal,started_at,expires_at,protected_until,coordinator) VALUES('a','g','official','mykolaiv','gpv',1,0,2592000000,300000,1)`)
	if err != nil {
		t.Fatal(err)
	}
	n, err := CleanupSourceHistory(ctx, db, time.UnixMilli(2592000001))
	if err != nil || n != 1 {
		t.Fatalf("cleanup %d: %v", n, err)
	}
	var count int
	if err := db.QueryRow(`SELECT attempts FROM source_storage_usage`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("usage %d: %v", count, err)
	}
}

func TestSourceHistoryBodyCleanupResumesAfterRestart(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "resumable.db")
	db, err := Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	digest := make([]byte, 32)
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = tx.Exec(`INSERT INTO source_bodies(digest,format,raw_bytes,gzip_bytes,gzip,created_at,expires_at) VALUES(?,'json',1,1,?,0,1)`, digest, []byte{1}); err != nil {
		t.Fatal(err)
	}
	for i := range 300 {
		id := fmt.Sprintf("id%d", i)
		if _, err = tx.Exec(`INSERT INTO source_attempts(attempt_id,fetch_group_id,source_id,region_id,endpoint_id,ordinal,started_at,expires_at,protected_until,coordinator) VALUES(?,?,'official','mykolaiv','gpv',1,0,2592000000,0,1)`, id, id); err != nil {
			t.Fatal(err)
		}
		if _, err = tx.Exec(`INSERT INTO source_results(result_id,fetch_group_id,coordinator_id,source_id,region_id,operator_id,round_id,parser_version,started_at,expires_at) VALUES(?,?,?,'official','mykolaiv','mykolaivoblenergo','round','v1',0,2592000000)`, id, id, id); err != nil {
			t.Fatal(err)
		}
		if _, err = tx.Exec(`INSERT INTO source_result_bodies(result_id,endpoint_id,purpose,digest,availability) VALUES(?,'gpv','parser_rejection',?,'available')`, id, digest); err != nil {
			t.Fatal(err)
		}
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	n, err := CleanupSourceHistory(ctx, db, time.UnixMilli(2))
	if err != nil || n != 256 {
		t.Fatalf("first chunk %d: %v", n, err)
	}
	if _, err = db.Exec(`INSERT INTO source_result_bodies(result_id,endpoint_id,purpose,digest,availability) VALUES('id0','gav','parser_rejection',?,'available')`, digest); err == nil {
		t.Fatal("late body attachment admitted")
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	n, err = CleanupSourceHistory(ctx, db, time.UnixMilli(2))
	if err != nil || n != 45 {
		t.Fatalf("resumed chunk %d: %v", n, err)
	}
	var bodies, bytes, relations int
	if err = db.QueryRow(`SELECT bodies,compressed_bytes,result_bodies FROM source_storage_usage`).Scan(&bodies, &bytes, &relations); err != nil || bodies != 0 || bytes != 0 || relations != 300 {
		t.Fatalf("usage %d %d %d: %v", bodies, bytes, relations, err)
	}
	var detached int
	if err = db.QueryRow(`SELECT count(*) FROM source_result_bodies WHERE digest IS NULL AND availability='expired'`).Scan(&detached); err != nil || detached != 300 {
		t.Fatalf("detached %d: %v", detached, err)
	}
	if _, err = db.Exec(`INSERT INTO source_bodies(digest,format,raw_bytes,gzip_bytes,gzip,created_at,expires_at) VALUES(?,'json',1,1,?,2,3)`, digest, []byte{1}); err != nil {
		t.Fatal(err)
	}
	if err = db.QueryRow(`SELECT count(*) FROM source_result_bodies WHERE digest IS NOT NULL`).Scan(&detached); err != nil || detached != 0 {
		t.Fatal("readmission restored associations")
	}
}

func TestSourceHistoryDuplicateAdmissionKeepsExactUsage(t *testing.T) {
	db, err := Open(context.Background(), filepath.Join(t.TempDir(), "usage.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	digest := make([]byte, 32)
	for range 2 {
		if _, err = db.Exec(`INSERT OR IGNORE INTO source_bodies(digest,format,raw_bytes,gzip_bytes,gzip,created_at,expires_at) VALUES(?,'json',1,1,?,0,1)`, digest, []byte{1}); err != nil {
			t.Fatal(err)
		}
	}
	var bodies, bytes int
	if err = db.QueryRow(`SELECT bodies,compressed_bytes FROM source_storage_usage`).Scan(&bodies, &bytes); err != nil || bodies != 1 || bytes != 1 {
		t.Fatalf("duplicate usage %d %d: %v", bodies, bytes, err)
	}
}

