package app

import (
	"testing"
	"time"
)

// TestBatchPrepareSuppressesConcurrentlyClosedGeneration covers the remaining
// eligibility suppression that is a skip decision rather than a render error:
// the generation is still reserved when Prepare starts, but a concurrent
// consumer closes it while the pre-send transaction is routing revisions. The
// second load must yield batch_closed with no error and no fallback text.
func TestBatchPrepareSuppressesConcurrentlyClosedGeneration(t *testing.T) {
	now := time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)
	db := seedBatchPrepareFixture(t, now, nil, nil, "", 1, 1)
	insertPrepareRevision(t, db, batchPrepareLate, now.Add(-5*time.Minute))
	// The held revision belongs to the already-reserved generation, whose
	// reservation is what keeps the closed generation's event mix readable
	// after the concurrent terminal writer wins.
	execBatchSQL(t, db, `UPDATE change_batches SET reserved_seq=1, reserved_windows=? WHERE id=1`,
		encodePrepareWindows(t, nil))
	// Close the generation from inside the transaction as soon as the pre-send
	// routing records its held event, modelling the concurrent terminal writer.
	execBatchSQL(t, db, `CREATE TRIGGER test_close_batch AFTER INSERT ON batch_events
BEGIN
  UPDATE change_batches SET state='closed' WHERE id=1;
END`)
	got := runBatchPrepare(t, db, now)
	if !got.Suppress || got.Reason != "batch_closed" || got.Text != "" {
		t.Fatalf("prepare = %+v, want an error-free batch_closed skip with no text", got)
	}
	var reserved int64
	if err := db.QueryRow(`SELECT reserved_seq FROM change_batches WHERE id=1`).Scan(&reserved); err != nil {
		t.Fatalf("read reservation: %v", err)
	}
	if reserved != 1 {
		t.Fatalf("suppressed attempt extended the reservation to %d", reserved)
	}
}
