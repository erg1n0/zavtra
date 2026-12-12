package store

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"
)

func capacityReclaimDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := Open(context.Background(), filepath.Join(t.TempDir(), "capacity-reclaim.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

// An unexpired, already-linked body is the oldest eligible root. The journal
// row is authoritative and must survive capacity eviction unchanged.
func seedBodyCapacityAtLimit(t *testing.T, db *sql.DB, now time.Time) {
	t.Helper()
	start := now.Add(-time.Second).UTC().UnixMilli()
	const oldBodyBytes = 1024
	for _, q := range []string{
		`INSERT INTO publication_journal(source,region,operator,queue,date_label,state,intervals_json,digest,fetched_at,last_seen_at,created_at) VALUES('official','mykolaiv','mykolaivoblenergo','1.1','2026-12-09','scheduled','[]','journal','old','old','old')`,
		`INSERT INTO source_attempts(attempt_id,fetch_group_id,source_id,region_id,endpoint_id,ordinal,started_at,expires_at,protected_until,coordinator,http_succeeded,transport_class) VALUES('a','g','official','mykolaiv','gpv',1,` + itoa(start) + `,` + itoa(start+2592000000) + `,` + itoa(start) + `,1,1,'ok')`,
		`INSERT INTO source_results(result_id,fetch_group_id,coordinator_id,source_id,region_id,operator_id,round_id,parser_version,started_at,completed_at,expires_at,parse_outcome,commit_outcome,changed) VALUES('r','g','a','official','mykolaiv','mykolaivoblenergo','round','v1',` + itoa(start) + `,` + itoa(now.UnixMilli()) + `,` + itoa(start+2592000000) + `,'accepted','confirmed',1)`,
		`INSERT INTO source_result_attempts(result_id,attempt_id) VALUES('r','a')`,
		`INSERT INTO source_bodies(digest,format,raw_bytes,gzip_bytes,gzip,created_at,expires_at) VALUES(zeroblob(32),'json',` + itoa(oldBodyBytes) + `,` + itoa(oldBodyBytes) + `,zeroblob(` + itoa(oldBodyBytes) + `),` + itoa(start) + `,` + itoa(start+604800000) + `)`,
		`INSERT INTO source_result_bodies(result_id,endpoint_id,purpose,selected_attempt_id,digest,availability) VALUES('r','gpv','changed_publication','a',zeroblob(32),'available')`,
		`INSERT INTO source_publication_bodies(result_id,journal_seq,endpoint_id,selected_attempt_id,digest) SELECT 'r',seq,'gpv','a',zeroblob(32) FROM publication_journal WHERE digest='journal'`,
		`UPDATE source_storage_usage SET bodies=100000,compressed_bytes=` + itoa(67108864-oldBodyBytes) + ` WHERE id=1`,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("seed %s: %v", q, err)
		}
	}
}

func itoa(v int64) string {
	if v == 0 {
		return "0"
	}
	var buf [24]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	return string(buf[i:])
}

func reserveCompletedBodyResult(t *testing.T, ctx context.Context, db *sql.DB, id, group string, now time.Time) {
	t.Helper()
	if err := ReserveSourceHistoryAttempt(ctx, db, SourceHistoryAttempt{ID: id, GroupID: group, Source: "official", Region: "mykolaiv", Endpoint: "gpv", Ordinal: 1, StartedAt: now, Coordinator: true}); err != nil {
		t.Fatal(err)
	}
	if err := CompleteSourceHistoryAttempt(ctx, db, id, SourceHistoryAttemptCompletion{TransportClass: "ok", HTTPSucceeded: true, HTTPStatus: 200, ReceivedBytes: 2}); err != nil {
		t.Fatal(err)
	}
	if err := BeginSourceHistoryResult(ctx, db, SourceHistoryResult{ID: id, GroupID: group, CoordinatorID: id, Source: "official", Region: "mykolaiv", Operator: "mykolaivoblenergo", RoundID: "round", ParserVersion: "v1", StartedAt: now}, []string{id}); err != nil {
		t.Fatal(err)
	}
}

func TestAdmitSourceHistoryBodyReclaimsCapacityBeforeRecordingGap(t *testing.T) {
	ctx := context.Background()
	db := capacityReclaimDB(t)
	now := time.UnixMilli(1000000)
	seedBodyCapacityAtLimit(t, db, now)
	raw := []byte("{}")

	availability, err := AdmitSourceHistoryBody(ctx, db, SourceHistoryBody{ResultID: "r", Endpoint: "gpv", Purpose: "parser_rejection", SelectedAttemptID: "a", Format: "json", Raw: raw, CreatedAt: now})
	if err != nil || availability != "available" {
		t.Fatalf("first admission availability=%s err=%v", availability, err)
	}

	reserveCompletedBodyResult(t, ctx, db, "r2", "g2", now)
	availability, err = AdmitSourceHistoryBody(ctx, db, SourceHistoryBody{ResultID: "r2", Endpoint: "gpv", Purpose: "parser_rejection", SelectedAttemptID: "r2", Format: "json", Raw: raw, CreatedAt: now})
	if err != nil || availability != "available" {
		t.Fatalf("dedup admission availability=%s err=%v", availability, err)
	}

	var bodyRows, usedBodies, retainedBytes, usedBytes, pubLinks int
	if err := db.QueryRow(`SELECT count(*),coalesce(sum(gzip_bytes),0) FROM source_bodies`).Scan(&bodyRows, &retainedBytes); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT bodies,compressed_bytes,publication_links FROM source_storage_usage WHERE id=1`).Scan(&usedBodies, &usedBytes, &pubLinks); err != nil {
		t.Fatal(err)
	}
	if bodyRows != 1 || usedBodies != 100000 || usedBytes != 67106816+retainedBytes || pubLinks != 0 {
		t.Fatalf("bodyRows=%d usedBodies=%d compressed=%d publicationLinks=%d retained=%d", bodyRows, usedBodies, usedBytes, pubLinks, retainedBytes)
	}
	var first, second string
	if err := db.QueryRow(`SELECT availability FROM source_result_bodies WHERE result_id='r' AND purpose='parser_rejection'`).Scan(&first); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT availability FROM source_result_bodies WHERE result_id='r2' AND purpose='parser_rejection'`).Scan(&second); err != nil {
		t.Fatal(err)
	}
	if first != "available" || second != "available" {
		t.Fatalf("availability=%s,%s", first, second)
	}
	var journalRows int
	var journalDigest, journalState, journalIntervals string
	if err := db.QueryRow(`SELECT count(*),coalesce(min(digest),''),coalesce(min(state),''),coalesce(min(intervals_json),'') FROM publication_journal`).Scan(&journalRows, &journalDigest, &journalState, &journalIntervals); err != nil {
		t.Fatal(err)
	}
	if journalRows != 1 || journalDigest != "journal" || journalState != "scheduled" || journalIntervals != "[]" {
		t.Fatalf("journal rows=%d digest=%s state=%s intervals=%s", journalRows, journalDigest, journalState, journalIntervals)
	}
}

func TestReserveSourceHistoryAttemptReclaimsCapacityBeforeFailing(t *testing.T) {
	ctx := context.Background()
	db := capacityReclaimDB(t)
	now := time.UnixMilli(1000000)
	start := now.Add(-time.Second).UTC().UnixMilli()
	if _, err := db.Exec(`INSERT INTO source_attempts(attempt_id,fetch_group_id,source_id,region_id,endpoint_id,ordinal,started_at,expires_at,protected_until,coordinator) VALUES('old','old-group','official','mykolaiv','gpv',1,` + itoa(start) + `,` + itoa(start+2592000000) + `,` + itoa(start) + `,1)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`UPDATE source_storage_usage SET attempts=100000 WHERE id=1`); err != nil {
		t.Fatal(err)
	}

	newAttempt := SourceHistoryAttempt{ID: "new", GroupID: "new-group", Source: "official", Region: "mykolaiv", Endpoint: "gpv", Ordinal: 1, StartedAt: now, Coordinator: true}
	if err := ReserveSourceHistoryAttempt(ctx, db, newAttempt); err != nil {
		t.Fatalf("reservation at capacity: %v", err)
	}

	var rows, used int
	if err := db.QueryRow(`SELECT count(*) FROM source_attempts`).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT attempts FROM source_storage_usage WHERE id=1`).Scan(&used); err != nil {
		t.Fatal(err)
	}
	if rows != 1 || used != 100000 {
		t.Fatalf("rows=%d used=%d", rows, used)
	}
	var state string
	if err := db.QueryRow(`SELECT transport_class FROM source_attempts WHERE attempt_id='new'`).Scan(&state); err != nil || state != "pending" {
		t.Fatalf("new attempt state=%s err=%v", state, err)
	}
}
