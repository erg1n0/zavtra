package app

import (
	"context"
	"database/sql"
	"encoding/json"
	"testing"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/clock"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/store"
)

func miySnapshot(id, digest string, fetched time.Time, intervals ...model.Interval) model.Snapshot {
	return model.Snapshot{
		ID: id, Source: "miyinvertor", Region: "mykolaiv", Operator: "mykolaivoblenergo",
		Queue: "1.1", DateLabel: "2026-11-23", State: model.StateScheduled,
		Intervals: intervals,
		Provenance: model.Provenance{
			Source: "miyinvertor", PayloadVersion: "test", Digest: digest,
			FetchedAt: fetched, FirstObservedAt: fetched,
		},
	}
}

func miyInterval(id string, start, end time.Time) model.Interval {
	return model.Interval{
		ID: id, Queue: "1.1", DateLabel: "2026-11-23",
		Start: start, End: end, Certainty: model.CertaintyDefinite,
	}
}

// TestMiyinvertorBaselineSuppressesCrossSourceAndSurvivesRestart covers task
// 4.2/5.5 at the app boundary: offline, the first usable miyinvertor
// publication seeds its own baseline in the same transaction, an interval
// already current at that boundary never replays as a start, historical Ranok
// rows with a different window never produce a change or cancellation, the
// baseline persists across a process restart without duplicating intents, and
// a later revision still alerts normally for a future interval.
func TestMiyinvertorBaselineSuppressesCrossSourceAndSurvivesRestart(t *testing.T) {
	ctx := context.Background()
	cfg := pipelineConfig(t)
	db := openTestDB(t, cfg)
	at := func(hour, minute int) time.Time {
		return time.Date(2026, 11, 23, hour, minute, 0, 0, time.UTC)
	}
	now := clock.NewFakeClock(at(5, 20))
	// The catalogue the health foreign keys reference is seeded when the
	// pipeline is constructed, so build it before inserting any health row.
	pipe := buildTestPipeline(t, cfg, db, &fakeTransport{t: t}, now)
	seedPipelineReference(t, db)
	seedRanokHistory(t, db)
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatalf("seed active-source health: %v", err)
		}
	}
	exec(`INSERT INTO source_health(source_id,region_id,operator_id,last_success_at,
consecutive_failures,error_class,payload_version,declared,enabled,mapping_gaps,
stale,incompatible,incompatible_count,unavailable_reason)
VALUES ('miyinvertor','mykolaiv','mykolaivoblenergo',?,0,'','test',1,1,'[]',0,0,0,'')`,
		formatTime(now.Now()))
	ranok := captureRanokHistory(t, db)

	// The first miyinvertor publication is already in progress (05:00-06:30)
	// and differs from the Ranok window (05:30-06:30) for the same scope.
	// Ingestion replaces a scope's snapshot by its stable id, so a later
	// revision must reuse the same id rather than leaving a second row.
	snapshotID := "miyinvertor/mykolaiv/mykolaivoblenergo/1.1/2026-11-23"
	started := at(5, 0)
	firstEnd := at(6, 30)
	if err := (&snapshotSink{db: db}).SaveSnapshots(ctx, []model.Snapshot{
		miySnapshot(snapshotID, "miy-digest-1", now.Now(),
			miyInterval("1.1/2026-11-23/420-510", started, firstEnd)),
	}); err != nil {
		t.Fatalf("save first usable miyinvertor publication: %v", err)
	}

	var baselineSeq int64
	var baselineAt string
	if err := db.QueryRowContext(ctx, `
SELECT baseline_seq, baseline_at FROM scope_watermarks
WHERE profile_id='profile-4242' AND source='miyinvertor'`).Scan(&baselineSeq, &baselineAt); err != nil {
		t.Fatalf("read seeded baseline: %v", err)
	}
	if baselineSeq == 0 {
		t.Fatal("first usable miyinvertor publication did not seed a baseline")
	}
	if want := formatTime(now.Now()); baselineAt != want {
		t.Fatalf("baseline instant = %q, want the first observation %q", baselineAt, want)
	}

	if err := pipe.Evaluate(ctx); err != nil {
		t.Fatalf("evaluate at baseline: %v", err)
	}
	for _, kind := range []string{"change", "cancellation", "start", "late_warning", "tomorrow_revision"} {
		if got := countRows(t, db, `SELECT COUNT(*) FROM intents WHERE kind=?`, kind); got != 0 {
			t.Errorf("%s intents at the cutover baseline = %d, want 0", kind, got)
		}
	}
	if got := countRows(t, db, `SELECT COUNT(*) FROM intents`); got != 0 {
		t.Errorf("intents after the first usable publication = %d, want 0", got)
	}
	ranok.assertUnchanged(t, db)

	// Restart: reopen the database and rebuild the pipeline with the same
	// clock. The durable baseline must be read back unchanged and re-evaluating
	// the same revision must not duplicate work or replay the start.
	if err := db.Close(); err != nil {
		t.Fatalf("close database: %v", err)
	}
	reopened, err := store.Open(ctx, cfg.DBPath)
	if err != nil {
		t.Fatalf("reopen database: %v", err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	restarted := buildTestPipeline(t, cfg, reopened, &fakeTransport{t: t}, now)

	var restartedSeq int64
	var restartedAt string
	if err := reopened.QueryRowContext(ctx, `
SELECT baseline_seq, baseline_at FROM scope_watermarks
WHERE profile_id='profile-4242' AND source='miyinvertor'`).Scan(&restartedSeq, &restartedAt); err != nil {
		t.Fatalf("read persisted baseline: %v", err)
	}
	if restartedSeq != baselineSeq || restartedAt != baselineAt {
		t.Fatalf("restarted baseline = (%d,%q), want (%d,%q)", restartedSeq, restartedAt, baselineSeq, baselineAt)
	}
	if err := restarted.Evaluate(ctx); err != nil {
		t.Fatalf("evaluate after restart: %v", err)
	}
	if got := countRows(t, reopened, `SELECT COUNT(*) FROM intents`); got != 0 {
		t.Fatalf("re-evaluation after restart created %d intents, want 0", got)
	}
	ranok.assertUnchanged(t, reopened)

	// A later semantic revision keeps normal future behaviour: a new interval
	// starting after the baseline warns normally and produces a change alert.
	now.Set(at(7, 45))
	refreshDayBoundaryClearEmergency(t, reopened, now.Now())
	if err := (&snapshotSink{db: reopened}).SaveSnapshots(ctx, []model.Snapshot{
		miySnapshot(snapshotID, "miy-digest-2", now.Now(),
			miyInterval("1.1/2026-11-23/420-510", started, firstEnd),
			miyInterval("1.1/2026-11-23/600-660", at(8, 0), at(9, 0)),
		),
	}); err != nil {
		t.Fatalf("save later miyinvertor revision: %v", err)
	}
	// SaveSnapshots journals the publication without touching source health, so
	// record the acceptance this revision represents; otherwise the source is
	// stale at 07:50 and the evaluator has nothing to alert on.
	if _, err := reopened.ExecContext(ctx, `UPDATE source_health SET last_success_at=?
WHERE source_id='miyinvertor' AND region_id='mykolaiv' AND operator_id='mykolaivoblenergo'`,
		formatTime(at(7, 45))); err != nil {
		t.Fatalf("refresh active-source health: %v", err)
	}
	now.Set(at(7, 50))
	if err := restarted.Evaluate(ctx); err != nil {
		t.Fatalf("evaluate later revision: %v", err)
	}
	if got := countRows(t, reopened, `SELECT COUNT(*) FROM intents WHERE kind='change'`); got != 1 {
		t.Errorf("change intents for the post-baseline revision = %d, want 1", got)
	}
	if got := countRows(t, reopened, `SELECT COUNT(*) FROM intents WHERE kind='prewarning'`); got != 1 {
		t.Errorf("prewarning intents for the future interval = %d, want 1", got)
	}
	if got := countRows(t, reopened, `SELECT COUNT(*) FROM intents WHERE kind='cancellation'`); got != 0 {
		t.Errorf("cancellation intents after the later revision = %d, want 0", got)
	}
	// The urgent change is batch-owned: it is built from the journal revision,
	// not from the snapshot diff, so its interval identity must be restored by
	// the store before the ordinary evaluator's obsolete-intent pass runs.
	// Otherwise that pass cancels the alert in the same evaluation, and a bare
	// kind count still passes because cancelled rows remain in the table.
	assertDeliverableChange(t, reopened, "after the later revision")

	// A second evaluation of unchanged journal state must neither cancel nor
	// duplicate the alert: the durable identity stays stable across passes.
	if err := restarted.Evaluate(ctx); err != nil {
		t.Fatalf("second evaluation: %v", err)
	}
	assertDeliverableChange(t, reopened, "after the second evaluation")

	if got := countRows(t, reopened, `SELECT COUNT(*) FROM intents WHERE kind='change'`); got != 1 {
		t.Errorf("change intents after the second evaluation = %d, want 1", got)
	}
	ranok.assertUnchanged(t, reopened)
}

// assertDeliverableChange verifies the batch-owned change intent is still
// dispatchable, bound to the active source, and carries the canonical interval
// identity the ordinary evaluator indexes its observed intervals by.
func assertDeliverableChange(t *testing.T, db *sql.DB, stage string) {
	t.Helper()
	ctx := context.Background()
	var state, sourceID, raw string
	if err := db.QueryRowContext(ctx, `
SELECT state, COALESCE(source_id,''), payload FROM intents WHERE kind='change'`).
		Scan(&state, &sourceID, &raw); err != nil {
		t.Fatalf("%s: read change intent: %v", stage, err)
	}
	if state != "pending" {
		t.Fatalf("%s: change intent state = %q, want pending (deliverable)", stage, state)
	}
	if sourceID != "miyinvertor" {
		t.Errorf("%s: change intent source = %q, want miyinvertor", stage, sourceID)
	}
	var payload alert.Payload
	if err := json.Unmarshal([]byte(raw), &payload); err != nil {
		t.Fatalf("%s: decode change payload: %v", stage, err)
	}
	if payload.Primary == nil {
		t.Fatalf("%s: change payload has no primary interval", stage)
	}
	if want := "1.1/2026-11-23/600-660"; payload.Primary.ID != want {
		t.Errorf("%s: change primary interval id = %q, want %q", stage, payload.Primary.ID, want)
	}
}
