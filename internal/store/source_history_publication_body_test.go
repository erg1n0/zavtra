package store

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

func TestSourceHistoryPublicationBodyLinksCapturedEvidence(t *testing.T) {
	ctx := context.Background()
	db, err := Open(ctx, filepath.Join(t.TempDir(), "publication-body.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	now := time.Now().UTC()
	if err := ReserveSourceHistoryAttempt(ctx, db, SourceHistoryAttempt{ID: "a", GroupID: "g", Source: "official", Region: "mykolaiv", Endpoint: "gpv", Ordinal: 1, StartedAt: now, Coordinator: true}); err != nil {
		t.Fatal(err)
	}
	if err := CompleteSourceHistoryAttempt(ctx, db, "a", SourceHistoryAttemptCompletion{TransportClass: "ok", HTTPSucceeded: true, HTTPStatus: 200, ReceivedBytes: 2}); err != nil {
		t.Fatal(err)
	}
	if err := BeginSourceHistoryResult(ctx, db, SourceHistoryResult{ID: "r", GroupID: "g", CoordinatorID: "a", Source: "official", Region: "mykolaiv", Operator: "mykolaivoblenergo", RoundID: "round", ParserVersion: "v1", StartedAt: now}, []string{"a"}); err != nil {
		t.Fatal(err)
	}
	if availability, err := AdmitSourceHistoryBody(ctx, db, SourceHistoryBody{ResultID: "r", Endpoint: "gpv", Purpose: "changed_publication", SelectedAttemptID: "a", Format: "json", Raw: []byte("{}"), CreatedAt: now}); err != nil || availability != "available" {
		t.Fatalf("admit %s: %v", availability, err)
	}
	if _, err := AdmitSourceHistoryBody(ctx, db, SourceHistoryBody{ResultID: "r", Endpoint: "gpv", Purpose: "parser_rejection", SelectedAttemptID: "a", Format: "json", Raw: []byte("{}"), CreatedAt: now}); err != nil {
		t.Fatal(err)
	}
	if _, err := AdmitSourceHistoryBody(ctx, db, SourceHistoryBody{ResultID: "r", Endpoint: "active", Purpose: "changed_publication", Availability: "missing", CreatedAt: now}); err != nil {
		t.Fatal(err)
	}
	if err := BeginSourceHistoryResult(ctx, db, SourceHistoryResult{ID: "rejected", GroupID: "g", CoordinatorID: "a", Source: "official", Region: "mykolaiv", Operator: "mykolaivoblenergo", RoundID: "round", ParserVersion: "v1", StartedAt: now}, []string{"a"}); err != nil {
		t.Fatal(err)
	}
	if _, err := AdmitSourceHistoryBody(ctx, db, SourceHistoryBody{ResultID: "rejected", Endpoint: "gpv", Purpose: "parser_rejection", SelectedAttemptID: "a", Format: "json", Raw: []byte("{}"), CreatedAt: now}); err != nil {
		t.Fatal(err)
	}
	changed := true
	if err := FinalizeAcceptedSourceHistory(ctx, db, "r", now.Add(time.Second), &changed); err != nil {
		t.Fatal(err)
	}
	res, err := db.ExecContext(ctx, `INSERT INTO publication_journal(source,region,operator,queue,date_label,state,intervals_json,digest,fetched_at,last_seen_at,created_at) VALUES('official','mykolaiv','mykolaivoblenergo','1.1','2026-12-09','scheduled','[]','journal','old','old','old')`)
	if err != nil {
		t.Fatal(err)
	}
	seq, err := res.LastInsertId()
	if err != nil {
		t.Fatal(err)
	}
	for _, bad := range []struct {
		result, endpoint string
		seq              int64
	}{
		{"r", "gpv", 0}, {"r", "gpv", -1}, {"r", "gpv", seq + 100},
		{"missing", "gpv", seq}, {"r", "gav", seq}, {"r", "active", seq},
		{"rejected", "gpv", seq},
	} {
		if err := LinkSourceHistoryPublicationBody(ctx, db, bad.result, bad.endpoint, bad.seq); err == nil {
			t.Fatalf("invalid association accepted: %+v", bad)
		}
	}
	if err := LinkSourceHistoryPublicationBody(ctx, db, "r", "gpv", seq); err != nil {
		t.Fatal(err)
	}
	if err := LinkSourceHistoryPublicationBody(ctx, db, "r", "gpv", seq); err != nil {
		t.Fatalf("idempotent repeat: %v", err)
	}
	var links, matching, bodies, resultBodies int
	if err := db.QueryRowContext(ctx, `SELECT publication_links,bodies,result_bodies FROM source_storage_usage WHERE id=1`).Scan(&links, &bodies, &resultBodies); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM source_publication_bodies p JOIN source_result_bodies b ON b.result_id=p.result_id AND b.endpoint_id=p.endpoint_id AND b.purpose=p.purpose AND b.digest=p.digest AND b.selected_attempt_id=p.selected_attempt_id WHERE p.result_id='r' AND p.journal_seq=?`, seq).Scan(&matching); err != nil {
		t.Fatal(err)
	}
	if links != 1 || matching != 1 || bodies != 1 || resultBodies != 4 {
		t.Fatalf("links=%d matching=%d bodies=%d resultBodies=%d", links, matching, bodies, resultBodies)
	}
}
