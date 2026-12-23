package live

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"energy-mk/internal/logging"
	"energy-mk/internal/source/svitlo"
	"energy-mk/internal/store"
)

func mustHistoryLogger(t *testing.T, buf *bytes.Buffer) *slog.Logger {
	t.Helper()
	log, err := logging.New(buf, "debug")
	if err != nil {
		t.Fatalf("logging.New: %v", err)
	}
	return log
}

func historyTestDB(t *testing.T) *sql.DB {
	t.Helper()
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "history.db")
	if err := store.Initialize(ctx, path); err != nil {
		t.Fatalf("initialize store: %v", err)
	}
	db, err := store.Open(ctx, path)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	for _, stmt := range []string{
		`PRAGMA foreign_keys=ON`,
		`INSERT INTO regions(id,name,enabled) VALUES('mykolaiv','Mykolaiv',1),('dnipro','Dnipro',1),('odesa','Odesa',1)`,
		`INSERT INTO operators(id,region_id,name) VALUES('mykolaivoblenergo','mykolaiv','M'),('dnem','dnipro','D'),('tsek','dnipro','T'),('dtek-odesa','odesa','O')`,
		`INSERT INTO queues(region_id,operator_id,queue_key,name) VALUES('mykolaiv','mykolaivoblenergo','1.1','q'),('dnipro','dnem','1.1','q'),('dnipro','dnem','2.1','q'),('dnipro','tsek','1.1','q'),('odesa','dtek-odesa','1.1','q')`,
		`INSERT INTO regional_policy_revision(region_id,revision) VALUES('mykolaiv',1),('dnipro',1),('odesa',1)`,
		`INSERT INTO operator_policy(region_id,operator_id,generation) VALUES('mykolaiv','mykolaivoblenergo',1),('dnipro','dnem',1),('dnipro','tsek',1),('odesa','dtek-odesa',1)`,
	} {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("seed store: %v", err)
		}
	}
	return db
}

func historyTestGrant(retentionDays int) store.SvitloGrant {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	return store.SvitloGrant{
		GrantID: "grant-1", Issuer: "operator-a",
		ManifestDigest: strings.Repeat("a", 64), ProfileDigest: strings.Repeat("b", 64),
		EvidenceDigest: strings.Repeat("c", 64), TermsRef: "terms-v1",
		IssuedAt:                now.Add(-time.Hour),
		NotBefore:               now.Add(-time.Hour),
		ExpiresAt:               now.Add(48 * time.Hour),
		RegionalRequestsPerHour: 6, GlobalRequestsPerHour: 12,
		MinIntervalSeconds: 60, RegionalConcurrency: 1, GlobalConcurrency: 2,
		MaxResponseHeaderBytes: 16384, MaxResponseHeaderFields: 32,
		MetadataRetentionDays: retentionDays,
		AttestAutomatedAccess: true, AttestRetention: true, AttestUnattributedUse: true,
	}
}

func historyTestScopes() ([]store.SvitloRouteScope, []store.SvitloRouteBinding) {
	digest := strings.Repeat("b", 64)
	scopes := []store.SvitloRouteScope{
		{RegionID: "mykolaiv", OperatorID: "mykolaivoblenergo", EndpointID: "mykolaiv", ProfileDigest: digest},
		{RegionID: "dnipro", OperatorID: "dnem", EndpointID: "dnipro", ProfileDigest: digest},
		{RegionID: "dnipro", OperatorID: "tsek", EndpointID: "dnipro-cek", ProfileDigest: digest},
		{RegionID: "odesa", OperatorID: "dtek-odesa", EndpointID: "odesa", ProfileDigest: digest},
	}
	bindings := []store.SvitloRouteBinding{
		{RegionID: "mykolaiv", OperatorID: "mykolaivoblenergo", EndpointID: "mykolaiv", ExternalID: "1.1", QueueKey: "1.1"},
		{RegionID: "dnipro", OperatorID: "dnem", EndpointID: "dnipro", ExternalID: "1.1", QueueKey: "1.1"},
		{RegionID: "dnipro", OperatorID: "dnem", EndpointID: "dnipro", ExternalID: "2.1", QueueKey: "2.1"},
		{RegionID: "dnipro", OperatorID: "tsek", EndpointID: "dnipro-cek", ExternalID: "1.1", QueueKey: "1.1"},
		{RegionID: "odesa", OperatorID: "dtek-odesa", EndpointID: "odesa", ExternalID: "1.1", QueueKey: "1.1"},
	}
	return scopes, bindings
}

func seedHistoryGrant(t *testing.T, db *sql.DB, retentionDays int) int64 {
	t.Helper()
	ctx := context.Background()
	g := historyTestGrant(retentionDays)
	scopes, bindings := historyTestScopes()
	auth, err := store.ReconcileSvitloAuthorization(ctx, db, store.SvitloReconcileInput{
		Grant: &g, Scopes: scopes, Bindings: bindings,
		At: time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatalf("reconcile authorization: %v", err)
	}
	return auth.Generation
}

func sequentialHistoryIDs() func(string) string {
	var next atomic.Int64
	return func(kind string) string {
		n := next.Add(1)
		var b strings.Builder
		b.WriteString("svitlo-")
		b.WriteString(kind)
		b.WriteByte('-')
		const hexDigits = "0123456789abcdef"
		for i := range 32 {
			b.WriteByte(hexDigits[(n>>uint((31-i)%16))&0xf])
		}
		return b.String()
	}
}

func historyTestNow() time.Time {
	return time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
}

func newHistoryTestRecorder(t *testing.T, db *sql.DB, buf *bytes.Buffer) *HistoryRecorder {
	t.Helper()
	var opts []HistoryOption
	opts = append(opts,
		WithHistoryClock(historyTestNow),
		WithHistoryIDGenerator(sequentialHistoryIDs()),
	)
	if buf != nil {
		opts = append(opts, WithHistoryLogger(mustHistoryLogger(t, buf)))
	}
	rec, err := NewHistoryRecorder(db, opts...)
	if err != nil {
		t.Fatalf("NewHistoryRecorder: %v", err)
	}
	return rec
}

func decodeHistoryLog(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		if line == "" {
			continue
		}
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatalf("log line is not JSON: %v (%q)", err, line)
		}
		out = append(out, entry)
	}
	return out
}

func TestHistorySharedMixedOperatorOutcomesStayMetadataOnly(t *testing.T) {
	ctx := context.Background()
	db := historyTestDB(t)
	gen := seedHistoryGrant(t, db, 14)
	rec := newHistoryTestRecorder(t, db, nil)
	now := historyTestNow()

	handle, err := rec.StartAttempt(ctx, AttemptSpec{
		GrantGeneration: gen, Region: "dnipro", Endpoint: "dnipro",
		PolicyRevision: 1, StartedAt: now,
	})
	if err != nil || !handle.Persisted {
		t.Fatalf("StartAttempt handle=%+v err=%v", handle, err)
	}
	if handle.AttemptID == "" || handle.GroupID == "" {
		t.Fatalf("missing generated ids: %+v", handle)
	}
	if err := rec.CompleteAttempt(ctx, handle, AttemptCompletion{
		TransportClass: "ok", HTTPSucceeded: true, HTTPStatus: 200,
		ElapsedMS: 25, ReceivedBytes: 1024,
	}); err != nil {
		t.Fatalf("CompleteAttempt: %v", err)
	}

	dnem, err := rec.BeginResult(ctx, handle, ResultSpec{Operator: "dnem", Endpoint: "dnipro", ParserVersion: "svitlo-page-v1", StartedAt: now})
	if err != nil || !dnem.Persisted {
		t.Fatalf("BeginResult dnem=%+v err=%v", dnem, err)
	}
	tsek, err := rec.BeginResult(ctx, handle, ResultSpec{Operator: "tsek", Endpoint: "dnipro-cek", ParserVersion: "svitlo-page-v1", StartedAt: now})
	if err != nil || !tsek.Persisted {
		t.Fatalf("BeginResult tsek=%+v err=%v", tsek, err)
	}
	if err := rec.SealGroup(ctx, handle, 2); err != nil {
		t.Fatalf("SealGroup: %v", err)
	}

	rev, err := store.WriteSvitloSnapshot(ctx, db, store.SvitloSnapshotInput{
		ID: "sv-dnem", RegionID: "dnipro", OperatorID: "dnem", QueueKey: "1.1", DateLabel: "2026-12-20",
		PublicationState: "unknown", FetchedAt: now, FirstObservedAt: now, PayloadVersion: "svitlo-page-v1",
		CanonicalDigest: "dnem-digest", SourceRole: "fallback",
		Coverage: []store.SvitloCoverageAtom{{Kind: store.SvitloKindUnknown, StartMinute: 0, EndMinute: 1440}},
	})
	if err != nil {
		t.Fatalf("write dnem snapshot: %v", err)
	}
	changed := true
	if err := rec.FinalizeResult(ctx, dnem, ResultCompletion{
		CompletedAt: now.Add(time.Second), ParseOutcome: "accepted",
		CommitOutcome: "confirmed", Changed: &changed,
	}); err != nil {
		t.Fatalf("FinalizeResult dnem: %v", err)
	}
	if err := rec.LinkPublication(ctx, dnem, rev.Seq); err != nil {
		t.Fatalf("LinkPublication dnem: %v", err)
	}
	if err := rec.FinalizeResult(ctx, tsek, ResultCompletion{
		CompletedAt: now.Add(2 * time.Second), ParseOutcome: "rejected",
		CommitOutcome: "unattempted", FailureStage: "parse", FailureClass: "validation",
	}); err != nil {
		t.Fatalf("FinalizeResult tsek: %v", err)
	}
	outcome, err := rec.GroupOutcome(ctx, handle)
	if err != nil || outcome != "failed" {
		t.Fatalf("GroupOutcome = %q err=%v, want failed", outcome, err)
	}

	var attempts, results, links, pubs int
	for query, dest := range map[string]*int{
		`SELECT count(*) FROM svitlo_source_attempts`:            &attempts,
		`SELECT count(*) FROM svitlo_source_results`:             &results,
		`SELECT count(*) FROM svitlo_source_result_attempts`:     &links,
		`SELECT count(*) FROM svitlo_source_result_publications`: &pubs,
	} {
		if err := db.QueryRowContext(ctx, query).Scan(dest); err != nil {
			t.Fatalf("count query: %v", err)
		}
	}
	if attempts != 1 || results != 2 || links != 2 || pubs != 1 {
		t.Fatalf("history rows = attempts %d results %d links %d publications %d", attempts, results, links, pubs)
	}
	var changedNull sql.NullInt64
	if err := db.QueryRowContext(ctx, `SELECT changed FROM svitlo_source_attempts`).Scan(&changedNull); err != nil {
		t.Fatal(err)
	}
	if changedNull.Valid {
		t.Fatalf("mixed shared attempt changed = %d, want NULL", changedNull.Int64)
	}
	var dnemParse, dnemCommit, tsekParse, tsekCommit string
	var tsekChanged sql.NullInt64
	if err := db.QueryRowContext(ctx, `SELECT parse_outcome,commit_outcome FROM svitlo_source_results WHERE operator_id='dnem'`).Scan(&dnemParse, &dnemCommit); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRowContext(ctx, `SELECT parse_outcome,commit_outcome,changed FROM svitlo_source_results WHERE operator_id='tsek'`).Scan(&tsekParse, &tsekCommit, &tsekChanged); err != nil {
		t.Fatal(err)
	}
	if dnemParse != "accepted" || dnemCommit != "confirmed" || tsekParse != "rejected" || tsekCommit != "unattempted" || tsekChanged.Valid {
		t.Fatalf("operator outcomes = dnem %s/%s tsek %s/%s changed=%v", dnemParse, dnemCommit, tsekParse, tsekCommit, tsekChanged)
	}
	assertNoSvitloBodiesOrSideEffects(t, ctx, db)
}

func TestHistoryParserRejectionRecordsBoundedMetadataOnly(t *testing.T) {
	ctx := context.Background()
	db := historyTestDB(t)
	gen := seedHistoryGrant(t, db, 14)
	rec := newHistoryTestRecorder(t, db, nil)
	now := historyTestNow()

	profile := svitlo.ApprovedProfiles()["dnipro-cek"]
	_, parseErr := svitlo.ParsePage([]byte("<html><body><h1>Дніпропетровська область</h1><h1>Дніпропетровська область</h1></body></html>"), svitlo.PageOptions{
		Profile:     profile,
		Observation: svitlo.ObservationInterval{Start: now, End: now.Add(5 * time.Minute)},
	})
	if parseErr == nil {
		t.Fatal("malformed page unexpectedly parsed")
	}
	handle, err := rec.StartAttempt(ctx, AttemptSpec{GrantGeneration: gen, Region: "dnipro", Endpoint: "dnipro-cek", PolicyRevision: 1, StartedAt: now})
	if err != nil || !handle.Persisted {
		t.Fatalf("StartAttempt handle=%+v err=%v", handle, err)
	}
	result, err := rec.BeginResult(ctx, handle, ResultSpec{Operator: "tsek", Endpoint: "dnipro-cek", StartedAt: now})
	if err != nil || !result.Persisted {
		t.Fatalf("BeginResult result=%+v err=%v", result, err)
	}
	if err := rec.SealGroup(ctx, handle, 1); err != nil {
		t.Fatal(err)
	}
	if err := rec.FinalizeResult(ctx, result, ResultCompletion{
		CompletedAt: now.Add(time.Second), ParseOutcome: "rejected",
		CommitOutcome: "unattempted", FailureStage: "parse", FailureClass: "validation",
	}); err != nil {
		t.Fatal(err)
	}
	outcome, err := rec.GroupOutcome(ctx, handle)
	if err != nil || outcome != "failed" {
		t.Fatalf("GroupOutcome = %q err=%v", outcome, err)
	}
	var parseOutcome, commitOutcome, stage, class string
	if err := db.QueryRowContext(ctx, `SELECT parse_outcome,commit_outcome,failure_stage,failure_class FROM svitlo_source_results`).Scan(&parseOutcome, &commitOutcome, &stage, &class); err != nil {
		t.Fatal(err)
	}
	if parseOutcome != "rejected" || commitOutcome != "unattempted" || stage != "parse" || class != "validation" {
		t.Fatalf("rejection metadata = %s/%s/%s/%s", parseOutcome, commitOutcome, stage, class)
	}
	assertNoSvitloBodiesOrSideEffects(t, ctx, db)
}

func TestHistoryEligibleSiblingOnlyCreatesNoResultOrSideEffects(t *testing.T) {
	ctx := context.Background()
	db := historyTestDB(t)
	gen := seedHistoryGrant(t, db, 14)
	rec := newHistoryTestRecorder(t, db, nil)
	now := historyTestNow()

	handle, err := rec.StartAttempt(ctx, AttemptSpec{GrantGeneration: gen, Region: "dnipro", Endpoint: "dnipro", PolicyRevision: 1, StartedAt: now})
	if err != nil || !handle.Persisted {
		t.Fatalf("StartAttempt handle=%+v err=%v", handle, err)
	}
	result, err := rec.BeginResult(ctx, handle, ResultSpec{Operator: "dnem", Endpoint: "dnipro", StartedAt: now})
	if err != nil || !result.Persisted {
		t.Fatalf("BeginResult result=%+v err=%v", result, err)
	}
	if err := rec.SealGroup(ctx, handle, 1); err != nil {
		t.Fatal(err)
	}
	var results int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM svitlo_source_results WHERE operator_id='tsek'`).Scan(&results); err != nil || results != 0 {
		t.Fatalf("tsek sibling results = %d err=%v, want 0", results, err)
	}
	var health, cadence, observations int
	for query, dest := range map[string]*int{
		`SELECT count(*) FROM svitlo_scope_health`:   &health,
		`SELECT count(*) FROM svitlo_region_cadence`: &cadence,
		`SELECT count(*) FROM svitlo_observations`:   &observations,
	} {
		if err := db.QueryRowContext(ctx, query).Scan(dest); err != nil {
			t.Fatal(err)
		}
	}
	if health != 0 || cadence != 0 || observations != 0 {
		t.Fatalf("sibling side effects health=%d cadence=%d observations=%d", health, cadence, observations)
	}
	assertNoSvitloBodiesOrSideEffects(t, ctx, db)
}

func TestHistoryCapacityGapVersusMandatoryBudgetReservation(t *testing.T) {
	ctx := context.Background()
	db := historyTestDB(t)
	seedHistoryGrant(t, db, 14)
	var buf bytes.Buffer
	rec := newHistoryTestRecorder(t, db, &buf)
	now := historyTestNow()

	if _, err := db.ExecContext(ctx, `UPDATE source_storage_usage SET attempts=100000 WHERE id=1`); err != nil {
		t.Fatal(err)
	}
	sent := 0
	handle, err := rec.StartAttempt(ctx, AttemptSpec{GrantGeneration: 1, Region: "mykolaiv", Endpoint: "mykolaiv", PolicyRevision: 1, StartedAt: now})
	if !errors.Is(err, ErrHistoryGap) {
		t.Fatalf("StartAttempt error = %v, want ErrHistoryGap", err)
	}
	if handle.Persisted {
		t.Fatal("capacity-denied attempt reported persisted")
	}
	// The authoritative budget reservation is independent and still permits a request.
	if _, err := store.ReserveSvitloRequest(ctx, db, store.SvitloReserveRequestInput{
		ID: "req-1", GrantGeneration: 1, RegionID: "mykolaiv", At: now, ExpiresAt: now.Add(30 * time.Second),
	}); err != nil {
		t.Fatalf("budget reservation with history gap failed: %v", err)
	}
	sent++
	if err := rec.CompleteAttempt(ctx, handle, AttemptCompletion{TransportClass: "ok", HTTPSucceeded: true}); !errors.Is(err, ErrHistoryGap) {
		t.Fatalf("CompleteAttempt on gap handle = %v, want ErrHistoryGap", err)
	}

	// A mandatory budget refusal stops before any request is issued.
	if _, err := store.ReserveSvitloRequest(ctx, db, store.SvitloReserveRequestInput{
		ID: "req-2", GrantGeneration: 1, RegionID: "mykolaiv", At: now.Add(time.Second), ExpiresAt: now.Add(31 * time.Second),
	}); !errors.Is(err, store.ErrSvitloBudget) {
		t.Fatalf("over-budget reservation error = %v, want ErrSvitloBudget", err)
	}
	if sent != 1 {
		t.Fatalf("sent requests = %d, want 1", sent)
	}
	entries := decodeHistoryLog(t, &buf)
	foundGap := false
	for _, entry := range entries {
		if entry["msg"] == "svitlo history gap" {
			foundGap = true
			for key := range entry {
				switch key {
				case "time", "level", "msg", "component", "source", "region", "operator",
					"endpoint_id", "grant_generation", "attempt_id", "group_id", "class", "count":
				default:
					t.Fatalf("unexpected gap log field %q in %v", key, entry)
				}
			}
			if strings.Contains(buf.String(), "history group unavailable") || strings.Contains(buf.String(), "constraint") {
				t.Fatalf("raw storage error leaked into logs: %s", buf.String())
			}
		}
	}
	if !foundGap {
		t.Fatalf("capacity gap was not logged: %s", buf.String())
	}
}

func TestHistoryRetentionShortenedByActiveGrantAndCleanupLeavesOtherProviders(t *testing.T) {
	ctx := context.Background()
	db := historyTestDB(t)
	gen := seedHistoryGrant(t, db, 2)
	rec := newHistoryTestRecorder(t, db, nil)
	now := historyTestNow()

	// Other provider metadata keeps its fixed 30-day bound.
	if err := store.ReserveSourceHistoryAttempt(ctx, db, store.SourceHistoryAttempt{
		ID: "legacy-a1", GroupID: "legacy-g1", Source: "miyinvertor",
		Region: "mykolaiv", Endpoint: "mykolaiv", Ordinal: 1, StartedAt: now, Coordinator: true,
	}); err != nil {
		t.Fatalf("reserve legacy attempt: %v", err)
	}
	if err := store.BeginSourceHistoryResult(ctx, db, store.SourceHistoryResult{
		ID: "legacy-r1", GroupID: "legacy-g1", CoordinatorID: "legacy-a1",
		Source: "miyinvertor", Region: "mykolaiv", Operator: "mykolaivoblenergo",
		RoundID: "round", ParserVersion: "v1", StartedAt: now,
	}, []string{"legacy-a1"}); err != nil {
		t.Fatalf("begin legacy result: %v", err)
	}
	var legacyExpires int64
	if err := db.QueryRowContext(ctx, `SELECT expires_at FROM source_attempts WHERE attempt_id='legacy-a1'`).Scan(&legacyExpires); err != nil {
		t.Fatal(err)
	}
	if legacyExpires != now.UnixMilli()+30*86400000 {
		t.Fatalf("legacy expiry = %d, want fixed 30d", legacyExpires)
	}

	handle, err := rec.StartAttempt(ctx, AttemptSpec{GrantGeneration: gen, Region: "odesa", Endpoint: "odesa", PolicyRevision: 1, StartedAt: now})
	if err != nil || !handle.Persisted {
		t.Fatalf("StartAttempt handle=%+v err=%v", handle, err)
	}
	result, err := rec.BeginResult(ctx, handle, ResultSpec{Operator: "dtek-odesa", Endpoint: "odesa", StartedAt: now})
	if err != nil || !result.Persisted {
		t.Fatalf("BeginResult result=%+v err=%v", result, err)
	}
	var attemptExpires, resultExpires int64
	if err := db.QueryRowContext(ctx, `SELECT expires_at FROM svitlo_source_attempts`).Scan(&attemptExpires); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRowContext(ctx, `SELECT expires_at FROM svitlo_source_results`).Scan(&resultExpires); err != nil {
		t.Fatal(err)
	}
	wantExpires := now.UnixMilli() + 2*86400000
	if attemptExpires != wantExpires || resultExpires != wantExpires {
		t.Fatalf("svitlo expiry = %d/%d, want shortened %d", attemptExpires, resultExpires, wantExpires)
	}
	if n, err := rec.Cleanup(ctx, now.Add(24*time.Hour)); err != nil || n != 0 {
		t.Fatalf("early cleanup = %d err=%v, want 0", n, err)
	}
	if n, err := rec.Cleanup(ctx, now.Add(72*time.Hour)); err != nil || n == 0 {
		t.Fatalf("expired cleanup = %d err=%v", n, err)
	}
	var svitloAttempts int
	if err := db.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM svitlo_source_attempts)+(SELECT count(*) FROM svitlo_source_results)`).Scan(&svitloAttempts); err != nil {
		t.Fatal(err)
	}
	if svitloAttempts != 0 {
		t.Fatalf("expired svitlo rows remain: %d", svitloAttempts)
	}
	var legacyAttempts, legacyResults int
	if err := db.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM source_attempts WHERE attempt_id='legacy-a1')+(SELECT count(*) FROM source_results WHERE result_id='legacy-r1')`).Scan(&legacyResults); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM source_attempts WHERE attempt_id='legacy-a1'`).Scan(&legacyAttempts); err != nil {
		t.Fatal(err)
	}
	if legacyAttempts != 1 || legacyResults != 2 {
		t.Fatalf("legacy provider history changed: attempts=%d combined=%d", legacyAttempts, legacyResults)
	}
	assertNoSvitloBodiesOrSideEffects(t, ctx, db)
}

func TestHistoryInvalidInputDoesNotWrite(t *testing.T) {
	ctx := context.Background()
	db := historyTestDB(t)
	gen := seedHistoryGrant(t, db, 14)
	rec := newHistoryTestRecorder(t, db, nil)
	now := historyTestNow()

	if _, err := rec.StartAttempt(ctx, AttemptSpec{GrantGeneration: gen, Region: "kyiv", Endpoint: "kyiv", PolicyRevision: 1, StartedAt: now}); !errors.Is(err, ErrHistoryInvalid) {
		t.Fatalf("invalid region error = %v, want ErrHistoryInvalid", err)
	}
	handle, err := rec.StartAttempt(ctx, AttemptSpec{GrantGeneration: gen, Region: "mykolaiv", Endpoint: "mykolaiv", PolicyRevision: 1, StartedAt: now})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rec.BeginResult(ctx, handle, ResultSpec{Operator: "dnem", Endpoint: "dnipro", StartedAt: now}); !errors.Is(err, ErrHistoryInvalid) {
		t.Fatalf("cross-region result error = %v, want ErrHistoryInvalid", err)
	}
	var results int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM svitlo_source_results`).Scan(&results); err != nil || results != 0 {
		t.Fatalf("invalid result rows = %d err=%v", results, err)
	}
}

func assertNoSvitloBodiesOrSideEffects(t *testing.T, ctx context.Context, db *sql.DB) {
	t.Helper()
	var bodies int
	if err := db.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM source_bodies)+(SELECT count(*) FROM source_result_bodies)+(SELECT count(*) FROM source_publication_bodies)`).Scan(&bodies); err != nil || bodies != 0 {
		t.Fatalf("raw body rows = %d err=%v", bodies, err)
	}
	var usageBodies, usageResultBodies, usagePublications int
	if err := db.QueryRowContext(ctx, `SELECT bodies,result_bodies,publication_links FROM source_storage_usage WHERE id=1`).Scan(&usageBodies, &usageResultBodies, &usagePublications); err != nil {
		t.Fatal(err)
	}
	if usageBodies != 0 || usageResultBodies != 0 || usagePublications != 0 {
		t.Fatalf("body usage = %d/%d/%d, want 0", usageBodies, usageResultBodies, usagePublications)
	}
}
