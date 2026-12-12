package store

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

func TestSourceHistoryBodyAdmissionDeduplicates(t *testing.T) {
	ctx := context.Background()
	db, err := Open(ctx, filepath.Join(t.TempDir(), "body.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	now := time.Now().UTC()
	for _, id := range []string{"a", "b"} {
		if err = ReserveSourceHistoryAttempt(ctx, db, SourceHistoryAttempt{ID: id, GroupID: id, Source: "official", Region: "mykolaiv", Endpoint: "gpv", Ordinal: 1, StartedAt: now, Coordinator: true}); err != nil {
			t.Fatal(err)
		}
		if err = CompleteSourceHistoryAttempt(ctx, db, id, SourceHistoryAttemptCompletion{TransportClass: "ok", HTTPSucceeded: true, HTTPStatus: 200, ReceivedBytes: 2}); err != nil {
			t.Fatal(err)
		}
		if err = BeginSourceHistoryResult(ctx, db, SourceHistoryResult{ID: id, GroupID: id, CoordinatorID: id, Source: "official", Region: "mykolaiv", Operator: "mykolaivoblenergo", RoundID: "round", ParserVersion: "v1", StartedAt: now}, []string{id}); err != nil {
			t.Fatal(err)
		}
		availability, e := AdmitSourceHistoryBody(ctx, db, SourceHistoryBody{ResultID: id, Endpoint: "gpv", Purpose: "parser_rejection", SelectedAttemptID: id, Format: "json", Raw: []byte("{}"), CreatedAt: now})
		if e != nil || availability != "available" {
			t.Fatalf("availability=%s err=%v", availability, e)
		}
	}
	var bodies, links int
	if err = db.QueryRow(`SELECT bodies,result_bodies FROM source_storage_usage WHERE id=1`).Scan(&bodies, &links); err != nil {
		t.Fatal(err)
	}
	if bodies != 1 || links != 2 {
		t.Fatalf("bodies=%d links=%d", bodies, links)
	}
}
