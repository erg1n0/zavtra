package app

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/clock"
	"energy-mk/internal/delivery"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/schedule/status"
)

// suspensionRecordingSender records sends without touching the network.
type suspensionRecordingSender struct {
	texts []string
}

func (s *suspensionRecordingSender) Send(context.Context, delivery.SendRequest) (delivery.SendResult, error) {
	s.texts = append(s.texts, "sent")
	return delivery.SendResult{MessageID: int64(len(s.texts))}, nil
}

// TestSuspensionClosedDigestDoesNotDispatchAfterRecovery covers the suspension
// half of the unavailable-source delivery rule: a digest intent already
// enqueued for a reserved generation must never be sent after the suspension
// trigger closes that generation, even when the source has recovered and the
// intent has become due. The outbox files it as a terminal skip and leaves the
// suspension close reason intact.
func TestSuspensionClosedDigestDoesNotDispatchAfterRecovery(t *testing.T) {
	location, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		t.Fatalf("load Kyiv: %v", err)
	}
	now := time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)
	window := prepareInterval("iv-1", now.Add(4*time.Hour), now.Add(5*time.Hour))
	db := seedBatchPrepareFixture(t, now, nil, []model.Interval{window}, status.ChangeAdded, 1, 1)

	// The suspension trigger closes the generation of a scope that already
	// reserved a digest; the enqueued intent is deliberately left untouched.
	execBatchSQL(t, db, `UPDATE change_batches SET state='closed', close_reason='suspended' WHERE id=1`)

	// The source is usable again: a fresh
	// authoritative snapshot exists and health recorded a current success.
	at := now.Format(time.RFC3339)
	execBatchSQL(t, db, `UPDATE intents SET state='pending', not_before=?, expires_at=? WHERE id='intent-1'`,
		at, now.Add(2*time.Hour).Format(time.RFC3339))
	execBatchSQL(t, db, `UPDATE deliveries SET state='pending' WHERE id='delivery-1'`)
	insertPrepareSnapshot(t, db, prepareSnapshot{
		id: "snap-recovered", fetchedAt: now.Add(-time.Minute), windows: []model.Interval{window},
	})

	sender := &suspensionRecordingSender{}
	fake := clock.NewFakeClock(now)
	outbox, err := delivery.NewOutbox(db, delivery.Options{
		Clock:      fake,
		Sender:     sender,
		Recipients: alwaysRecipient{},
		Batch:      &batchHook{db: db, clock: fake, config: alert.Config{}},
		Logger:     slog.New(slog.DiscardHandler),
		Pacer:      immediatePacer{},
		Config:     delivery.Config{Location: location},
		Jitter:     func() float64 { return 0 },
	})
	if err != nil {
		t.Fatalf("new outbox: %v", err)
	}

	batch, err := outbox.ProcessOnce(context.Background())
	if err != nil {
		t.Fatalf("dispatch pass: %v", err)
	}
	if len(sender.texts) != 0 {
		t.Fatalf("suspension-closed digest was sent %d time(s) after recovery", len(sender.texts))
	}
	if batch.Suppressed != 1 {
		t.Fatalf("batch = %+v, want one suppressed delivery", batch)
	}

	var intentState, deliveryState string
	if err := db.QueryRow(`SELECT i.state, d.state FROM intents i JOIN deliveries d ON d.intent_id=i.id
WHERE i.dedup_key='batch:1'`).Scan(&intentState, &deliveryState); err != nil {
		t.Fatalf("read states: %v", err)
	}
	if intentState != "skipped" || deliveryState != "skipped" {
		t.Fatalf("states = %s/%s, want skipped/skipped", intentState, deliveryState)
	}

	var state, closeReason string
	if err := db.QueryRow(`SELECT state, COALESCE(close_reason,'') FROM change_batches WHERE id=1`).
		Scan(&state, &closeReason); err != nil {
		t.Fatalf("read generation: %v", err)
	}
	if state != "closed" || closeReason != "suspended" {
		t.Fatalf("generation = %s/%q, want closed/suspended", state, closeReason)
	}
}

// TestSuspensionRecoveryChangedWindowsCreateNoDigest covers task 4.5 at the
// app boundary, beyond the durable watermark mechanism: after an explicit
// suspension the first usable publication is a new baseline, so the window set
// it replaced and the window set it introduced must not become a
// change/cancellation digest. Repeated evaluation and an identical refetch must
// stay quiet as well.
func TestSuspensionRecoveryChangedWindowsCreateNoDigest(t *testing.T) {
	ctx := context.Background()
	cfg := pipelineConfig(t)
	db := openTestDB(t, cfg)
	clockAt := func(hour, minute int) time.Time {
		return time.Date(2026, 11, 23, hour, minute, 0, 0, time.UTC)
	}
	now := clock.NewFakeClock(clockAt(5, 20))
	fake := &fakeTransport{t: t}
	pipe := buildTestPipeline(t, cfg, db, fake, now)
	seedPipelineReference(t, db)

	const (
		snapshotID = "miyinvertor/mykolaiv/mykolaivoblenergo/1.1/2026-11-23"
		label      = "2026-11-23"
	)
	publish := func(fetched time.Time, digest string, state model.PublicationState, reason string, intervals ...model.Interval) {
		t.Helper()
		snapshot := model.Snapshot{
			ID: snapshotID, Source: "miyinvertor", Region: "mykolaiv",
			Operator: "mykolaivoblenergo", Queue: "1.1", DateLabel: label,
			State: state, Intervals: intervals, UnavailableReason: reason,
			Provenance: model.Provenance{
				Source: "miyinvertor", PayloadVersion: "test", Digest: digest,
				FetchedAt: fetched, FirstObservedAt: fetched,
			},
		}
		if err := (&snapshotSink{db: db}).SaveSnapshots(ctx, []model.Snapshot{snapshot}); err != nil {
			t.Fatalf("save %s publication: %v", digest, err)
		}
	}
	saveHealth := func(last time.Time, reason string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, `
INSERT INTO source_health (source_id,region_id,operator_id,last_success_at,consecutive_failures,
 error_class,payload_version,declared,enabled,mapping_gaps,stale,incompatible,incompatible_count,unavailable_reason)
VALUES ('miyinvertor','mykolaiv','mykolaivoblenergo',?,0,'','test',1,1,'[]',0,0,0,?)
ON CONFLICT(source_id,region_id,operator_id) DO UPDATE SET
 last_success_at=excluded.last_success_at,
 unavailable_reason=excluded.unavailable_reason`, formatTime(last), reason); err != nil {
			t.Fatalf("save source health: %v", err)
		}
	}
	watermarkCount := func() int {
		return countRows(t, db, `SELECT COUNT(*) FROM scope_watermarks WHERE profile_id='profile-4242'
 AND source='miyinvertor' AND region='mykolaiv' AND operator='mykolaivoblenergo' AND queue='1.1' AND date_label=?`, label)
	}
	baseline := func() (int64, string) {
		t.Helper()
		if got := watermarkCount(); got != 1 {
			t.Fatalf("scope watermarks = %d, want 1", got)
		}
		var seq int64
		var baselineAt string
		if err := db.QueryRowContext(ctx, `SELECT baseline_seq,baseline_at FROM scope_watermarks
WHERE profile_id='profile-4242' AND source='miyinvertor' AND region='mykolaiv'
 AND operator='mykolaivoblenergo' AND queue='1.1' AND date_label=?`, label).Scan(&seq, &baselineAt); err != nil {
			t.Fatalf("read baseline: %v", err)
		}
		return seq, baselineAt
	}
	assertNoDigest := func(stage string) {
		t.Helper()
		for _, kind := range []string{"change", "cancellation", "digest"} {
			if got := countRows(t, db, `SELECT COUNT(*) FROM intents WHERE kind=?`, kind); got != 0 {
				t.Errorf("%s: %s intents = %d, want 0", stage, kind, got)
			}
		}
		if got := countRows(t, db, `SELECT COUNT(*) FROM intents`); got != 0 {
			t.Errorf("%s: intents = %d, want 0", stage, got)
		}
		if got := countRows(t, db, `SELECT COUNT(*) FROM deliveries`); got != 0 {
			t.Errorf("%s: deliveries = %d, want 0", stage, got)
		}
		if got := countRows(t, db, `SELECT COUNT(*) FROM change_batches`); got != 0 {
			t.Errorf("%s: change batches = %d, want 0", stage, got)
		}
		if err := pipe.Deliver(ctx); err != nil {
			t.Fatalf("%s: deliver: %v", stage, err)
		}
		if sends := fake.sent(); len(sends) != 0 {
			t.Errorf("%s: sent %d messages, want 0", stage, len(sends))
		}
	}

	// A usable pre-suspension schedule seeds the original baseline.
	publish(clockAt(5, 0), "digest-usable-1", model.StateScheduled, "",
		miyInterval("1.1/2026-11-23/540-600", clockAt(9, 0), clockAt(10, 0)))
	saveHealth(clockAt(5, 0), "")
	if err := pipe.Evaluate(ctx); err != nil {
		t.Fatalf("evaluate pre-suspension schedule: %v", err)
	}
	if seq, baselineAt := baseline(); seq != 1 || baselineAt != formatTime(clockAt(5, 0)) {
		t.Fatalf("pre-suspension baseline = %d/%q, want 1/%q", seq, baselineAt, formatTime(clockAt(5, 0)))
	}
	assertNoDigest("pre-suspension")

	// The explicit suspension drops the watermark and closes any open batch.
	now.Set(clockAt(5, 25))
	publish(clockAt(5, 25), "digest-suspended", model.StateUnknown, "suspended")
	saveHealth(clockAt(5, 25), "suspended")
	if got := watermarkCount(); got != 0 {
		t.Fatalf("scope watermarks after suspension = %d, want 0", got)
	}
	if err := pipe.Evaluate(ctx); err != nil {
		t.Fatalf("evaluate suspension: %v", err)
	}
	assertNoDigest("suspension")

	// The first post-recovery usable publication carries a different window
	// set: the pre-suspension window is gone and a new one is present. It must
	// seed the recovery baseline instead of diffing against the suspended era.
	now.Set(clockAt(5, 40))
	publish(clockAt(5, 40), "digest-usable-2", model.StateScheduled, "",
		miyInterval("1.1/2026-11-23/660-720", clockAt(11, 0), clockAt(12, 0)))
	saveHealth(clockAt(5, 40), "")
	if err := pipe.Evaluate(ctx); err != nil {
		t.Fatalf("evaluate recovered schedule: %v", err)
	}
	if seq, baselineAt := baseline(); seq != 3 || baselineAt != formatTime(clockAt(5, 40)) {
		t.Fatalf("recovery baseline = %d/%q, want 3/%q", seq, baselineAt, formatTime(clockAt(5, 40)))
	}
	if got := countRows(t, db, `SELECT COUNT(*) FROM publication_journal`); got != 3 {
		t.Fatalf("journal revisions = %d, want 3", got)
	}
	assertNoDigest("recovery")

	// An identical refetch and repeated evaluation must neither move the
	// baseline nor derive the changed windows again.
	now.Set(clockAt(5, 50))
	publish(clockAt(5, 50), "digest-usable-2", model.StateScheduled, "",
		miyInterval("1.1/2026-11-23/660-720", clockAt(11, 0), clockAt(12, 0)))
	saveHealth(clockAt(5, 50), "")
	if err := pipe.Evaluate(ctx); err != nil {
		t.Fatalf("evaluate identical refetch: %v", err)
	}
	if err := pipe.Evaluate(ctx); err != nil {
		t.Fatalf("repeat evaluation: %v", err)
	}
	if seq, baselineAt := baseline(); seq != 3 || baselineAt != formatTime(clockAt(5, 40)) {
		t.Fatalf("baseline after identical refetch = %d/%q, want 3/%q", seq, baselineAt, formatTime(clockAt(5, 40)))
	}
	if got := countRows(t, db, `SELECT COUNT(*) FROM publication_journal`); got != 3 {
		t.Fatalf("journal revisions after identical refetch = %d, want 3", got)
	}
	assertNoDigest("idempotence")
}
