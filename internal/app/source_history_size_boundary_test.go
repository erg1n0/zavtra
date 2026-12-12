package app

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/clock"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
	"energy-mk/internal/source/miyinvertor"
)

type oversizedHistoryTransport struct{ calls int }

func (t *oversizedHistoryTransport) RoundTrip(*http.Request) (*http.Response, error) {
	t.calls++
	return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(strings.Repeat("x", 8*1024*1024+1)))}, nil
}

func TestOversizedPagePersistedHistoryIsFetchCapacityFailure(t *testing.T) {
	ctx := context.Background()
	db, err := sql.Open("turso", t.TempDir()+"/history.db")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range []string{
		`CREATE TABLE source_storage_usage (id INTEGER PRIMARY KEY, attempts INTEGER);`,
		`INSERT INTO source_storage_usage VALUES (1,0)`,
		`CREATE TABLE source_attempts (attempt_id TEXT PRIMARY KEY, fetch_group_id TEXT, source_id TEXT, region_id TEXT, endpoint_id TEXT, ordinal INTEGER, started_at INTEGER, expires_at INTEGER, protected_until INTEGER, coordinator INTEGER, sealed INTEGER DEFAULT 0, expected_results INTEGER, evicting INTEGER DEFAULT 0, http_succeeded INTEGER, http_status INTEGER, changed INTEGER, elapsed_ms INTEGER, received_bytes INTEGER, transport_class TEXT DEFAULT 'pending' CHECK(transport_class IN ('pending','ok','transport','read','cancelled','status','timeout','unknown')), connection_reused INTEGER)`,
		`CREATE TABLE source_results (result_id TEXT PRIMARY KEY, fetch_group_id TEXT, coordinator_id TEXT, source_id TEXT, region_id TEXT, operator_id TEXT, round_id TEXT, parser_version TEXT, started_at INTEGER, expires_at INTEGER, completed_at INTEGER, parse_outcome TEXT DEFAULT 'pending', commit_outcome TEXT DEFAULT 'pending', changed INTEGER, failure_stage TEXT DEFAULT '', failure_class TEXT DEFAULT '')`,
		`CREATE TABLE source_result_attempts (result_id TEXT, attempt_id TEXT)`,
	} {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	transport := &oversizedHistoryTransport{}
	client, err := miyinvertor.NewClient("https://example.test", miyinvertor.WithHTTPClient(&http.Client{Transport: transport}), miyinvertor.WithRetryDelay(0))
	if err != nil {
		t.Fatal(err)
	}
	p := miyinvertorPoller{historyDB: db, clock: clock.NewFakeClock(time.Now()), health: &fakeOperatorHealth{byOp: map[model.OperatorID]model.SourceHealth{}}}
	_, _, err = p.pollSelection(ctx, source.Region{ID: "mykolaiv"}, source.OperatorSelection{Source: client, Capability: source.Capability{Region: "mykolaiv", Kind: source.CapabilitySchedules}}, "")
	if !errors.Is(err, apperr.ErrPayloadIncompatible) || transport.calls != 1 {
		t.Fatalf("err=%v calls=%d", err, transport.calls)
	}
	var status, bytes, succeeded int
	var class, parse, commit, stage, failure string
	err = db.QueryRowContext(ctx, `SELECT a.http_status,a.received_bytes,a.http_succeeded,a.transport_class,r.parse_outcome,r.commit_outcome,r.failure_stage,r.failure_class FROM source_attempts a JOIN source_result_attempts l ON l.attempt_id=a.attempt_id JOIN source_results r ON r.result_id=l.result_id`).Scan(&status, &bytes, &succeeded, &class, &parse, &commit, &stage, &failure)
	if err != nil {
		t.Fatal(err)
	}
	if status != 200 || bytes != 8*1024*1024+1 || succeeded != 0 || class != "read" || parse != "failed" || commit != "unattempted" || stage != "fetch" || failure != "capacity" {
		t.Fatalf("status=%d bytes=%d succeeded=%d class=%s parse=%s commit=%s stage=%s failure=%s", status, bytes, succeeded, class, parse, commit, stage, failure)
	}
}
