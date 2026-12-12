package store

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"
)

func TestSourceHistoryIdentityCannotMoveAfterReservation(t *testing.T) {
	ctx := context.Background()
	db, err := Open(ctx, filepath.Join(t.TempDir(), "immutable.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	start := time.UnixMilli(0)
	if err := ReserveSourceHistoryAttempt(ctx, db, SourceHistoryAttempt{ID: "a", GroupID: "g", Source: "official", Region: "mykolaiv", Endpoint: "gpv", Ordinal: 1, StartedAt: start, Coordinator: true}); err != nil {
		t.Fatal(err)
	}
	if err := BeginSourceHistoryResult(ctx, db, SourceHistoryResult{ID: "r", GroupID: "g", CoordinatorID: "a", Source: "official", Region: "mykolaiv", Operator: "mykolaivoblenergo", RoundID: "round", ParserVersion: "v1", StartedAt: start}, []string{"a"}); err != nil {
		t.Fatal(err)
	}
	for _, statement := range []string{
		`UPDATE source_attempts SET fetch_group_id='other' WHERE attempt_id='a'`,
		`UPDATE source_attempts SET ordinal=2 WHERE attempt_id='a'`,
		`UPDATE source_attempts SET started_at=1,expires_at=2592000001 WHERE attempt_id='a'`,
		`UPDATE source_attempts SET coordinator=0 WHERE attempt_id='a'`,
		`UPDATE source_results SET fetch_group_id='other' WHERE result_id='r'`,
		`UPDATE source_results SET parser_version='v2' WHERE result_id='r'`,
		`UPDATE source_results SET round_id='other' WHERE result_id='r'`,
	} {
		if _, err := db.Exec(statement); err == nil {
			t.Errorf("immutable identity mutation admitted: %s", statement)
		}
	}
	// Completion and coordinator sealing remain compatible with recorder updates.
	if _, err := db.Exec(`UPDATE source_attempts SET http_succeeded=1,http_status=200,transport_class='ok',sealed=1,expected_results=1 WHERE attempt_id='a'`); err != nil {
		t.Fatal(err)
	}
	if err := FinalizeAcceptedSourceHistory(ctx, db, "r", start.Add(time.Second), nil); err != nil {
		t.Fatal(err)
	}
}

func TestSourceHistoryLargeGroupCleanupKeepsJournal(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "large.db")
	db, err := Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { db.Close() }()
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := db.Exec(q, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO publication_journal(source,region,operator,queue,date_label,state,intervals_json,digest,fetched_at,last_seen_at,created_at) VALUES('official','mykolaiv','mykolaivoblenergo','1.1','2026-12-09','scheduled','[]','journal','old','old','old')`)
	for i := range 64 {
		if err := ReserveSourceHistoryAttempt(ctx, db, SourceHistoryAttempt{ID: fmt.Sprintf("a%d", i), GroupID: "g", Source: "official", Region: "mykolaiv", Endpoint: "gpv", Ordinal: i + 1, StartedAt: time.UnixMilli(0), Coordinator: i == 0}); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 16 {
		links := []string{}
		for j := range 8 {
			links = append(links, fmt.Sprintf("a%d", j))
		}
		id := fmt.Sprintf("r%d", i)
		if err := BeginSourceHistoryResult(ctx, db, SourceHistoryResult{ID: id, GroupID: "g", CoordinatorID: "a0", Source: "official", Region: "mykolaiv", Operator: "mykolaivoblenergo", RoundID: "round", ParserVersion: "v1", StartedAt: time.UnixMilli(0)}, links); err != nil {
			t.Fatal(err)
		}
		for _, endpoint := range []string{"gpv", "time_series", "active", "gav", "sgav"} {
			for _, purpose := range []string{"changed_publication", "parser_rejection"} {
				exec(`INSERT INTO source_result_bodies(result_id,endpoint_id,purpose,availability) VALUES(?,?,?,'missing')`, id, endpoint, purpose)
			}
		}
	}
	if err := BeginSourceHistoryResult(ctx, db, SourceHistoryResult{ID: "overflow", GroupID: "g", CoordinatorID: "a0", Source: "official", Region: "mykolaiv", Operator: "mykolaivoblenergo", RoundID: "round", ParserVersion: "v1", StartedAt: time.UnixMilli(0)}, nil); err == nil {
		t.Fatal("seventeenth result admitted")
	}
	if _, err := db.Exec(`INSERT INTO source_result_attempts(result_id,attempt_id) VALUES('r0','a8')`); err == nil {
		t.Fatal("129th group consumption admitted")
	}
	if _, err := db.Exec(`DELETE FROM source_attempts WHERE attempt_id='a0'`); err == nil {
		t.Fatal("referenced coordinator deletion admitted")
	}
	n, err := CleanupSourceHistory(ctx, db, time.UnixMilli(2592000001))
	if err != nil || n != 256 {
		t.Fatalf("first chunk %d: %v", n, err)
	}
	var root string
	if err := db.QueryRow(`SELECT cleanup_group FROM source_storage_usage`).Scan(&root); err != nil || root != "g" {
		t.Fatalf("durable root %q: %v", root, err)
	}
	if _, err := db.Exec(`INSERT INTO source_result_bodies(result_id,endpoint_id,purpose,availability) VALUES('r15','gpv','changed_publication','missing')`); err == nil {
		t.Fatal("tombstoned group admitted evidence")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	n, err = CleanupSourceHistory(ctx, db, time.UnixMilli(2592000001))
	if err != nil || n != 112 {
		t.Fatalf("resumed chunk %d: %v", n, err)
	}
	var usage, rows int
	if err := db.QueryRow(`SELECT attempts+results+consumption_links+result_bodies+publication_links FROM source_storage_usage`).Scan(&usage); err != nil || usage != 0 {
		t.Fatalf("remaining usage %d: %v", usage, err)
	}
	if err := db.QueryRow(`SELECT count(*) FROM publication_journal WHERE digest='journal'`).Scan(&rows); err != nil || rows != 1 {
		t.Fatalf("journal lost: %d %v", rows, err)
	}
}
