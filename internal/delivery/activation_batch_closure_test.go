package delivery_test

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"energy-mk/internal/identity"
)

type batchRow struct {
	dateLabel   string
	source      string
	state       string
	closeReason string
}

// TestActivateSourceClosesEveryPreviousSourceBatchOnce covers task 4.5's
// closure half: the activation transaction closes every still-open row of the
// previous source with close_reason='source_switch', leaves already-closed rows
// and the incoming source's own rows untouched, reports the number it closed,
// and a rerun after a restart is a no-op.
func TestActivateSourceClosesEveryPreviousSourceBatchOnce(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
	seedBatchProfile(t, f.db, 7)
	stamp := f.clock.Now().UTC().Format(time.RFC3339)
	if _, err := f.db.Exec(`INSERT INTO source_activation(id,source_id,activated_at,epoch) VALUES (1,'ranok',?,1)`, stamp); err != nil {
		t.Fatalf("seed previous activation: %v", err)
	}
	rows := []batchRow{
		{"2026-11-23", "ranok", "open", ""},
		{"2026-11-24", "ranok", "reserved", ""},
		{"2026-11-25", "ranok", "open", ""},
		{"2026-11-26", "ranok", "closed", "sent"},
		{"2026-11-27", "miyinvertor", "open", ""},
	}
	for _, row := range rows {
		closeReason := sql.NullString{String: row.closeReason, Valid: row.closeReason != ""}
		if _, err := f.db.Exec(`
INSERT INTO change_batches(profile_id,region,operator,queue,date_label,source,state,baseline_seq,
 baseline_windows,first_edit_at,deadline,close_reason)
VALUES ('p','mk','obl','1.1',?,?,?,1,'[]',?,?,?)`,
			row.dateLabel, row.source, row.state, stamp, stamp, closeReason); err != nil {
			t.Fatalf("seed batch %s/%s: %v", row.source, row.dateLabel, err)
		}
	}

	result, err := f.outbox.ActivateSource(context.Background(), "miyinvertor")
	if err != nil {
		t.Fatalf("activate: %v", err)
	}
	if !result.Changed || result.Previous != "ranok" || result.Epoch != 2 {
		t.Fatalf("activation = %+v, want a ranok->miyinvertor switch at epoch 2", result)
	}
	// Only the three non-closed previous-source rows are closed by the switch.
	if result.ClosedBatches != 3 {
		t.Fatalf("closed batches = %d, want 3", result.ClosedBatches)
	}

	assertBatchRows(t, f.db,
		map[string]string{
			"2026-11-23/ranok":       "closed/source_switch",
			"2026-11-24/ranok":       "closed/source_switch",
			"2026-11-25/ranok":       "closed/source_switch",
			"2026-11-26/ranok":       "closed/sent",
			"2026-11-27/miyinvertor": "open/",
		})
	var switched int
	if err := f.db.QueryRow(`SELECT COUNT(*) FROM change_batches WHERE state='closed' AND close_reason='source_switch'`).
		Scan(&switched); err != nil {
		t.Fatalf("count source-switch closures: %v", err)
	}
	if switched != 3 {
		t.Fatalf("source_switch closures = %d, want the three previously open rows only", switched)
	}

	// A restarted process finds the activation current and must not close the
	// incoming source's open row or rewrite the existing terminal rows.
	restarted := f.restart(t)
	again, err := restarted.ActivateSource(context.Background(), "miyinvertor")
	if err != nil {
		t.Fatalf("rerun activation: %v", err)
	}
	if again.Changed || again.ClosedBatches != 0 || again.Recovered != 0 || again.Cancelled != 0 {
		t.Fatalf("rerun activation = %+v, want an idempotent no-op", again)
	}
	assertBatchRows(t, f.db,
		map[string]string{
			"2026-11-23/ranok":       "closed/source_switch",
			"2026-11-24/ranok":       "closed/source_switch",
			"2026-11-25/ranok":       "closed/source_switch",
			"2026-11-26/ranok":       "closed/sent",
			"2026-11-27/miyinvertor": "open/",
		})
}

func TestActivationBatchClosureFailureRollsBackActivation(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
	seedBatchProfile(t, f.db, 7)
	stamp := f.clock.Now().UTC().Format(time.RFC3339)
	if _, err := f.db.Exec(`INSERT INTO source_activation(id,source_id,activated_at,epoch) VALUES (1,'ranok',?,1)`, stamp); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.Exec(`INSERT INTO change_batches(profile_id,region,operator,queue,date_label,source,state,baseline_seq,baseline_windows,first_edit_at,deadline)
VALUES ('p','mk','obl','1.1','2026-11-23','ranok','open',1,'[]',?,?)`, stamp, stamp); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.Exec(`CREATE TRIGGER reject_activation_close BEFORE UPDATE OF state ON change_batches
WHEN NEW.state='closed' BEGIN SELECT RAISE(ABORT,'injected failure'); END`); err != nil {
		t.Fatal(err)
	}
	if _, err := f.outbox.ActivateSource(context.Background(), "miyinvertor"); err == nil {
		t.Fatal("closure failure must fail activation")
	}
	var source, state string
	var epoch int
	if err := f.db.QueryRow(`SELECT source_id,epoch FROM source_activation WHERE region_id=''`).Scan(&source, &epoch); err != nil {
		t.Fatal(err)
	}
	if err := f.db.QueryRow(`SELECT state FROM change_batches`).Scan(&state); err != nil {
		t.Fatal(err)
	}
	if source != "ranok" || epoch != 1 || state != "open" {
		t.Fatalf("rollback source=%s epoch=%d batch=%s", source, epoch, state)
	}
}

func assertBatchRows(t *testing.T, db *sql.DB, want map[string]string) {
	t.Helper()
	rows, err := db.Query(`
SELECT source, date_label, state, COALESCE(close_reason,'') FROM change_batches`)
	if err != nil {
		t.Fatalf("read batches: %v", err)
	}
	defer rows.Close()
	seen := make(map[string]string, len(want))
	for rows.Next() {
		var source, dateLabel, state, closeReason string
		if err := rows.Scan(&source, &dateLabel, &state, &closeReason); err != nil {
			t.Fatalf("scan batch: %v", err)
		}
		seen[dateLabel+"/"+source] = state + "/" + closeReason
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read batches: %v", err)
	}
	if len(seen) != len(want) {
		t.Fatalf("batches = %v, want %v", seen, want)
	}
	for key, wantState := range want {
		if got := seen[key]; got != wantState {
			t.Fatalf("batch %s = %q, want %q (all rows: %v)", key, got, wantState, seen)
		}
	}
}
