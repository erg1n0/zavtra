package app

import (
	"bytes"
	"context"
	"database/sql"
	"reflect"
	"testing"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/clock"
	"energy-mk/internal/delivery"
	"energy-mk/internal/logging"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/schedule/status"
	"energy-mk/internal/source/ranok"
	"energy-mk/internal/store"
)

// TestBatchGateSharesFreshnessTransitionWithStatusRead proves the pre-send
// freshness gate and a status read report through the same transition memory:
// one scope state change produces at most one record, and the gate's
// suppression decision is identical whether diagnostics are enabled or not.
func TestBatchGateSharesFreshnessTransitionWithStatusRead(t *testing.T) {
	type outcome struct {
		prepare delivery.BatchPrepare
		records int
	}
	run := func(level string) (outcome, outcome) {
		db := seedBatchPrepareFixture(t, batchPrepareNow, nil,
			[]model.Interval{prepareInterval("iv-early", batchPrepareEarly, batchPrepareEarly.Add(time.Hour))},
			status.ChangeAdded, 1, 1)
		insertPrepareSnapshot(t, db, prepareSnapshot{
			id: "snap-own", fetchedAt: batchPrepareNow.Add(-time.Hour),
			windows: []model.Interval{prepareInterval("iv-early", batchPrepareEarly, batchPrepareEarly.Add(time.Hour))},
		})
		var buf bytes.Buffer
		log, err := logging.New(&buf, level)
		if err != nil {
			t.Fatalf("build logger: %v", err)
		}
		fake := clock.NewFakeClock(batchPrepareNow)
		diagnostics := newSourceDiagnostics(log, fake)
		pipe := &Pipeline{db: db, clock: fake, thresholds: batchGateThresholds(), diagnostics: diagnostics}
		if _, err := pipe.loadSnapshots(context.Background(), "mykolaiv", "obl", "1.1"); err != nil {
			t.Fatalf("status read: %v", err)
		}
		firstCount := len(diagnosticRecordsWithMessage(t, &buf, "schedule freshness changed"))
		resetBuffer(&buf)

		hook := &batchHook{
			db: db, clock: fake, config: alert.Config{},
			thresholds: batchGateThresholds(), diagnostics: diagnostics,
		}
		prepare := func() delivery.BatchPrepare {
			t.Helper()
			var got delivery.BatchPrepare
			if err := store.WithTx(context.Background(), db, func(tx *sql.Tx) error {
				prepared, err := hook.Prepare(context.Background(), tx,
					delivery.BatchRequest{BatchID: 1, Now: fake.Now()})
				got = prepared
				return err
			}); err != nil {
				t.Fatalf("prepare batch: %v", err)
			}
			return got
		}
		current := prepare()
		if got := len(diagnosticRecordsWithMessage(t, &buf, "schedule freshness changed")); got != 0 {
			t.Fatalf("%s: unchanged gate state emitted %d freshness records, want 0", level, got)
		}

		// Past the recency bound both paths observe the same stale transition.
		fake.Advance(batchGateThresholds().FetchRecency + time.Minute)
		resetBuffer(&buf)
		staleGate := prepare()
		gateRecords := len(diagnosticRecordsWithMessage(t, &buf, "schedule freshness changed"))
		wantGateRecords := 0
		if level == "debug" {
			wantGateRecords = 1
		}
		if gateRecords != wantGateRecords {
			t.Fatalf("%s: stale gate emitted %d freshness records, want %d", level, gateRecords, wantGateRecords)
		}
		resetBuffer(&buf)
		if _, err := pipe.loadSnapshots(context.Background(), "mykolaiv", "obl", "1.1"); err != nil {
			t.Fatalf("status read after gate transition: %v", err)
		}
		if got := len(diagnosticRecordsWithMessage(t, &buf, "schedule freshness changed")); got != 0 {
			t.Fatalf("%s: status read repeated the gate transition %d times", level, got)
		}
		return outcome{prepare: current, records: firstCount}, outcome{prepare: staleGate, records: gateRecords}
	}

	debugFresh, debugStale := run("debug")
	infoFresh, infoStale := run("info")
	if debugFresh.records != 1 {
		t.Fatalf("debug: first status read emitted %d freshness records, want 1", debugFresh.records)
	}
	if infoFresh.records != 0 || infoStale.records != 0 {
		t.Fatalf("info emitted freshness diagnostics: fresh=%d stale=%d", infoFresh.records, infoStale.records)
	}
	if !reflect.DeepEqual(debugFresh.prepare, infoFresh.prepare) || !reflect.DeepEqual(debugStale.prepare, infoStale.prepare) {
		t.Fatalf("freshness decisions changed with diagnostics enabled: debug %+v/%+v info %+v/%+v",
			debugFresh.prepare, debugStale.prepare, infoFresh.prepare, infoStale.prepare)
	}
	if debugFresh.prepare.Suppress || !debugStale.prepare.Suppress {
		t.Fatalf("unexpected gate decisions: fresh=%+v stale=%+v", debugFresh.prepare, debugStale.prepare)
	}
}

func batchGateThresholds() ranok.Thresholds {
	return ranok.Thresholds{FetchRecency: 15 * time.Minute, MaxPublicationAge: 24 * time.Hour}
}
