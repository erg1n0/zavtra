package app

import (
	"testing"
	"time"

	"energy-mk/internal/schedule/model"
	"energy-mk/internal/schedule/status"
)

func TestBatchPrepareSuppressesUnknownApplicability(t *testing.T) {
	windows := []model.Interval{prepareInterval("iv-unknown", batchPrepareEarly, batchPrepareEarly.Add(time.Hour))}
	db := seedBatchPrepareFixture(t, batchPrepareNow, nil, windows, status.ChangeAdded, 1, 1)
	insertPrepareSnapshot(t, db, prepareSnapshot{id: "unknown-applicability", fetchedAt: batchPrepareNow, windows: windows})
	if _, err := db.Exec(`UPDATE snapshots SET unavailable_reason='schedule_may_not_apply' WHERE id='unknown-applicability'`); err != nil {
		t.Fatal(err)
	}
	got := runBatchPrepare(t, db, batchPrepareNow)
	if !got.Suppress || got.Text != "" {
		t.Fatalf("unknown applicability must suppress digest: %+v", got)
	}
}
