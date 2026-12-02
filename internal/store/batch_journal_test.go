package store

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"energy-mk/internal/schedule/model"
)

func batchTestDB(t *testing.T) (*sql.DB, context.Context) {
	t.Helper()
	ctx := context.Background()
	db, err := Open(ctx, filepath.Join(t.TempDir(), "batch.db"))
	if err != nil {
		t.Fatalf("open test database: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	for _, query := range []string{
		`INSERT INTO source_activation(id,source_id,activated_at,epoch) VALUES (1,'ranok','now',1)`,
		`INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (7,7,'now','now')`,
		`INSERT INTO regions(id,name) VALUES ('r','Region')`,
		`INSERT INTO operators(id,region_id,name) VALUES ('o','r','Operator')`,
		`INSERT INTO queues(region_id,operator_id,queue_key) VALUES ('r','o','q')`,
		`INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,active,deletion_requested,notifications_enabled,created_at,updated_at)
VALUES ('p',7,'r','o','q',1,0,1,'now','now')`,
	} {
		if _, err := db.ExecContext(ctx, query); err != nil {
			t.Fatalf("seed: %v", err)
		}
	}
	return db, ctx
}

func TestConsumeJournalRestoresLegacyWindowIdentity(t *testing.T) {
	db, ctx := batchTestDB(t)
	scope := BatchScope{ProfileID: "p", Source: "ranok", Region: "r", Operator: "o", Queue: "q", DateLabel: "2026-11-23"}
	// An overnight Ranok slot uses the next day's wall-clock end minute,
	// not elapsed minutes from midnight of the labelled day.
	windows := batchWindows(t, "2026-11-23T20:00:00Z", "2026-11-24T01:00:00Z")
	insertJournalRow(t, db, ctx, 1, "ranok", "scheduled", false, windows)
	insertJournalRow(t, db, ctx, 2, "ranok", "scheduled", false,
		batchWindows(t, "2026-11-23T20:00:00Z", "2026-11-24T02:00:00Z"))
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	result, err := ConsumeJournal(ctx, tx, scope, nil, func(rev JournalRevision, previous []model.Interval) error {
		for _, tc := range []struct {
			windows []model.Interval
			wantID  string
		}{
			{previous, "q/2026-11-23/1320-180"},
			{rev.Windows, "q/2026-11-23/1320-240"},
		} {
			if len(tc.windows) != 1 || tc.windows[0].ID != tc.wantID ||
				tc.windows[0].Queue != scope.Queue || tc.windows[0].DateLabel != scope.DateLabel {
				t.Errorf("windows = %+v, want %s in scope %s", tc.windows, tc.wantID, scope)
			}
		}
		return nil
	})
	if err != nil || result.Revisions != 1 {
		t.Fatalf("consume result = %+v, err = %v", result, err)
	}
}

func TestDecodeJournalWindowsPreservesKnownMidnightIdentity(t *testing.T) {
	const label = "2026-11-23"
	for _, tc := range []struct {
		name, source, start, id, wantID string
	}{
		{"ambiguous legacy Ranok", "ranok", "2026-11-23T20:00:00Z", "", ""},
		{"explicit Ranok zero", "ranok", "2026-11-23T20:00:00Z", "q/2026-11-23/1320-0", "q/2026-11-23/1320-0"},
		{"explicit Ranok 1440", "ranok", "2026-11-23T20:00:00Z", "q/2026-11-23/1320-1440", "q/2026-11-23/1320-1440"},
		{"legacy Ranok full day", "ranok", "2026-11-22T22:00:00Z", "", "q/2026-11-23/0-1440"},
		{"miyinvertor terminal midnight", "miyinvertor", "2026-11-23T20:00:00Z", "", "q/2026-11-23/1320-1440"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scope := BatchScope{Source: model.SourceID(tc.source), Queue: "q", DateLabel: label}
			window := batchWindows(t, tc.start, "2026-11-23T22:00:00Z")[0]
			window.ID = tc.id
			raw, err := EncodeJournalWindows([]model.Interval{window})
			if err != nil {
				t.Fatal(err)
			}
			got, err := DecodeJournalWindows(raw, scope)
			if want := recoveredBatchWindow(window, scope, tc.wantID); err != nil || len(got) != 1 || got[0] != want {
				t.Fatalf("decode = %+v, %v; want %+v", got, err, want)
			}
		})
	}
}

func batchWindows(t *testing.T, start, end string) []model.Interval {
	t.Helper()
	parse := func(value string) time.Time {
		parsed, err := time.Parse(time.RFC3339, value)
		if err != nil {
			t.Fatalf("parse %s: %v", value, err)
		}
		return parsed.UTC()
	}
	return []model.Interval{{Start: parse(start), End: parse(end), Certainty: model.CertaintyDefinite}}
}

// recoveredBatchWindow describes the expected decoded form of a legacy window.
// Keep the identity explicit at each call site rather than deriving it with the decoder.
func recoveredBatchWindow(window model.Interval, scope BatchScope, id string) model.Interval {
	window.ID = id
	window.Queue = scope.Queue
	window.DateLabel = scope.DateLabel
	return window
}

func insertJournalRow(t *testing.T, db *sql.DB, ctx context.Context, seq int64, source, state string, stale bool, windows []model.Interval) {
	t.Helper()
	raw, err := EncodeJournalWindows(windows)
	if err != nil {
		t.Fatal(err)
	}
	staleInt := 0
	if stale {
		staleInt = 1
	}
	if _, err := db.ExecContext(ctx, `
INSERT INTO publication_journal(seq,source,region,operator,queue,date_label,state,stale,intervals_json,digest,fetched_at,last_seen_at,created_at)
VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		seq, source, "r", "o", "q", "2026-11-23", state, staleInt, raw, "d",
		"2026-11-23T10:00:00Z", "2026-11-23T10:00:00Z", "2026-11-23T10:00:00Z"); err != nil {
		t.Fatalf("insert journal row %d: %v", seq, err)
	}
}

func insertWatermark(t *testing.T, db *sql.DB, ctx context.Context, seq int64, windows []model.Interval) {
	t.Helper()
	raw, err := EncodeJournalWindows(windows)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `
INSERT INTO scope_watermarks(profile_id,source,region,operator,queue,date_label,journal_seq,windows_json,baseline_seq,updated_at)
VALUES ('p','ranok','r','o','q','2026-11-23',?,?,?,'2026-11-23T10:00:00Z')`, seq, raw, seq); err != nil {
		t.Fatalf("insert watermark: %v", err)
	}
}

func TestConsumeJournalOrdersUsableRevisionsAndIsolatesSource(t *testing.T) {
	db, ctx := batchTestDB(t)
	scope := BatchScope{ProfileID: "p", Source: "ranok", Region: "r", Operator: "o", Queue: "q", DateLabel: "2026-11-23"}

	insertWatermark(t, db, ctx, 2, batchWindows(t, "2026-11-23T12:00:00Z", "2026-11-23T13:00:00Z"))
	insertJournalRow(t, db, ctx, 1, "other", string(model.StateScheduled), false, batchWindows(t, "2026-11-23T07:00:00Z", "2026-11-23T08:00:00Z"))
	insertJournalRow(t, db, ctx, 2, "ranok", string(model.StateScheduled), false, batchWindows(t, "2026-11-23T12:00:00Z", "2026-11-23T13:00:00Z"))
	insertJournalRow(t, db, ctx, 3, "ranok", string(model.StateUnknown), false, batchWindows(t, "2026-11-23T14:00:00Z", "2026-11-23T15:00:00Z"))
	insertJournalRow(t, db, ctx, 4, "ranok", string(model.StateScheduled), false, batchWindows(t, "2026-11-23T16:00:00Z", "2026-11-23T17:00:00Z"))

	type routed struct {
		seq      int64
		previous []model.Interval
	}
	var seen []routed
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	consumption, err := ConsumeJournal(ctx, tx, scope, nil, func(rev JournalRevision, previous []model.Interval) error {
		seen = append(seen, routed{seq: rev.Seq, previous: previous})
		return nil
	})
	if err != nil {
		t.Fatalf("consume: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	// Seq2 is the source-local baseline; seq3 is unusable; seq4 is the only edit.
	if len(seen) != 1 || seen[0].seq != 4 {
		t.Fatalf("routed revisions = %+v, want only seq 4", seen)
	}
	if len(seen[0].previous) != 1 || !seen[0].previous[0].Start.Equal(batchWindows(t, "2026-11-23T12:00:00Z", "2026-11-23T13:00:00Z")[0].Start) {
		t.Fatalf("previous windows = %+v, want source-local baseline", seen[0].previous)
	}
	if consumption.Gap {
		t.Fatal("a present source-local anchor is not a history gap")
	}
	if consumption.Watermark != 4 {
		t.Fatalf("watermark = %d, want 4", consumption.Watermark)
	}
	var stored int64
	if err := db.QueryRowContext(ctx, `SELECT journal_seq FROM scope_watermarks WHERE profile_id='p'`).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if stored != 4 {
		t.Fatalf("stored watermark = %d, want 4", stored)
	}

	// A trailing unusable revision never advances the watermark.
	insertJournalRow(t, db, ctx, 5, "ranok", string(model.StateUnknown), false, batchWindows(t, "2026-11-23T18:00:00Z", "2026-11-23T19:00:00Z"))
	tx, err = db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	consumption, err = ConsumeJournal(ctx, tx, scope, nil, func(JournalRevision, []model.Interval) error {
		t.Fatal("unusable revision must not be routed")
		return nil
	})
	if err != nil {
		t.Fatalf("consume trailing: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if consumption.Watermark != 4 || consumption.Revisions != 0 {
		t.Fatalf("trailing unusable advanced watermark: %+v", consumption)
	}
}

func TestConsumeJournalSkipsScheduledRevisionWithUnavailableReason(t *testing.T) {
	db, ctx := batchTestDB(t)
	scope := BatchScope{ProfileID: "p", Source: "ranok", Region: "r", Operator: "o", Queue: "q", DateLabel: "2026-11-23"}
	insertJournalRow(t, db, ctx, 1, "ranok", string(model.StateScheduled), false, batchWindows(t, "2026-11-23T12:00:00Z", "2026-11-23T13:00:00Z"))
	if _, err := db.ExecContext(ctx, `
INSERT INTO publication_journal(seq,source,region,operator,queue,date_label,state,intervals_json,digest,fetched_at,last_seen_at,created_at,unavailable_reason)
VALUES (2,'ranok','r','o','q','2026-11-23','scheduled','[]','d','now','now','now','incompatible')`); err != nil {
		t.Fatal(err)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	state, err := ReadBatchState(ctx, tx, scope)
	if err != nil {
		t.Error(err)
	} else if len(state.Entries) != 1 || state.Entries[0].Usable() {
		t.Errorf("batch state should expose one unusable revision, got %+v", state.Entries)
	}
	result, err := ConsumeJournal(ctx, tx, scope, nil, func(rev JournalRevision, _ []model.Interval) error {
		t.Errorf("routed unavailable revision %d", rev.Seq)
		return nil
	})
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err != nil || result.Watermark != 1 || result.Revisions != 0 {
		t.Fatalf("unavailable revision moved baseline: %+v, err %v", result, err)
	}
}

func TestRecordBatchEventRepeatsSkipAndPreserveObservation(t *testing.T) {
	db, ctx := batchTestDB(t)
	scope := BatchScope{ProfileID: "p", Source: "ranok", Region: "r", Operator: "o", Queue: "q", DateLabel: "2026-11-23"}
	previous := batchWindows(t, "2026-11-23T12:00:00Z", "2026-11-23T13:00:00Z")[0]
	current := batchWindows(t, "2026-11-23T14:00:00Z", "2026-11-23T15:00:00Z")[0]
	observed := time.Date(2026, 11, 23, 10, 0, 0, 0, time.UTC)

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	event := BatchEventRecord{Key: "2|rescheduled|old|new", Kind: "rescheduled", Previous: &previous, Current: &current,
		Route: "queued", ObservedAt: observed, SourceRevision: 2}
	inserted, err := RecordBatchEvent(ctx, tx, scope, event)
	if err != nil || !inserted {
		t.Fatalf("first record: inserted=%v err=%v", inserted, err)
	}
	inserted, err = RecordBatchEvent(ctx, tx, scope, event)
	if err != nil || inserted {
		t.Fatalf("repeat record: inserted=%v err=%v, want conflict skip", inserted, err)
	}
	if _, err := tx.ExecContext(ctx, `
UPDATE batch_events SET consumed_by = 1 WHERE event_key = ?`, event.Key); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	var storedObserved, route string
	if err := db.QueryRowContext(ctx, `SELECT observed_at, route FROM batch_events WHERE event_key=?`, event.Key).
		Scan(&storedObserved, &route); err != nil {
		t.Fatal(err)
	}
	if storedObserved != "2026-11-23T10:00:00Z" {
		t.Fatalf("observed_at = %q, want the original observation", storedObserved)
	}
	if route != "queued" {
		t.Fatalf("route = %q, want queued", route)
	}
}

func TestReserveBatchGenerationExtendsAndConsumesEvents(t *testing.T) {
	db, ctx := batchTestDB(t)
	scope := BatchScope{ProfileID: "p", Source: "ranok", Region: "r", Operator: "o", Queue: "q", DateLabel: "2026-11-23"}
	before := batchWindows(t, "2026-11-23T14:00:00Z", "2026-11-23T15:00:00Z")
	after := batchWindows(t, "2026-11-23T16:00:00Z", "2026-11-23T17:00:00Z")
	insertJournalRow(t, db, ctx, 1, "ranok", "no_scheduled_outages", false, nil)
	insertJournalRow(t, db, ctx, 2, "ranok", "scheduled", false, before)
	insertJournalRow(t, db, ctx, 3, "other-source", "scheduled", false, before)
	insertJournalRow(t, db, ctx, 4, "ranok", "scheduled", false, after)
	if _, err := db.ExecContext(ctx, `
INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (8,8,'now','now');
INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,active,deletion_requested,notifications_enabled,created_at,updated_at)
VALUES ('other-profile',8,'r','o','q',1,0,1,'now','now')`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `
INSERT INTO change_batches(id,profile_id,region,operator,queue,date_label,source,state,baseline_seq,baseline_windows,first_edit_at,deadline)
VALUES (9,'p','r','o','q','2026-11-23','ranok','open',1,'[]','2026-11-23T10:00:00Z','2026-11-23T10:20:00Z')`); err != nil {
		t.Fatal(err)
	}
	for _, event := range []struct {
		key     string
		seq     int64
		profile string
		source  string
	}{{"a", 2, "p", "ranok"}, {"b", 4, "p", "ranok"}, {"foreign-source", 3, "p", "other-source"}, {"foreign-profile", 2, "other-profile", "ranok"}} {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		eventScope := scope
		eventScope.ProfileID = event.profile
		eventScope.Source = model.SourceID(event.source)
		if _, err := RecordBatchEvent(ctx, tx, eventScope, BatchEventRecord{Key: event.key, Kind: "added", Route: "queued", SourceRevision: event.seq, ObservedAt: time.Now()}); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := ReserveBatchGeneration(ctx, tx, 9, 2, before); err != nil {
		t.Fatalf("reserve: %v", err)
	}
	if err := ExtendReservation(ctx, tx, 9, 4, after); err != nil {
		t.Fatalf("extend: %v", err)
	}
	if err := ReserveBatchGeneration(ctx, tx, 9, 4, nil); err != nil {
		t.Fatalf("repeat reserve: %v", err)
	}
	// A later, smaller reservation must never regress the checkpoint.
	if err := ReserveBatchGeneration(ctx, tx, 9, 2, nil); err != nil {
		t.Fatalf("second reserve: %v", err)
	}
	generation, err := LoadBatchGeneration(ctx, tx, 9)
	if err != nil {
		t.Fatal(err)
	}
	wantReserved := recoveredBatchWindow(after[0], scope, "q/2026-11-23/1080-1140")
	if generation.ReservedSeq != 4 || len(generation.ReservedWindows) != 1 || generation.ReservedWindows[0] != wantReserved {
		t.Fatalf("reservation = %d/%v, want sequence 4 and final window %+v", generation.ReservedSeq, generation.ReservedWindows, wantReserved)
	}
	stateBeforeClose, err := ReadBatchState(ctx, tx, scope)
	if err != nil {
		t.Fatal(err)
	}
	if len(stateBeforeClose.Events) != 2 || stateBeforeClose.Events[0].Key != "a" || stateBeforeClose.Events[1].Key != "b" {
		t.Fatalf("generation returned events outside its stream: %+v", stateBeforeClose.Events)
	}
	closed, err := CloseBatchGeneration(ctx, tx, 9, "sent", time.Time{}, "")
	if err != nil || !closed {
		t.Fatalf("close: closed=%v err=%v", closed, err)
	}
	closed, err = CloseBatchGeneration(ctx, tx, 9, "failed", time.Time{}, "")
	if err != nil || closed {
		t.Fatalf("second close: closed=%v err=%v, want no-op", closed, err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	var reserved int64
	var state string
	if err := db.QueryRowContext(ctx, `SELECT reserved_seq, state FROM change_batches WHERE id=9`).Scan(&reserved, &state); err != nil {
		t.Fatal(err)
	}
	if reserved != 4 || state != "closed" {
		t.Fatalf("generation = %d/%s, want reserved 4 and closed", reserved, state)
	}
	var consumed int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM batch_events WHERE consumed_by=9`).Scan(&consumed); err != nil {
		t.Fatal(err)
	}
	if consumed != 2 {
		t.Fatalf("consumed events = %d, want 2", consumed)
	}
}

func TestReadBatchStateLoadsOptionalEventWindows(t *testing.T) {
	db, ctx := batchTestDB(t)
	scope := BatchScope{ProfileID: "p", Source: "ranok", Region: "r", Operator: "o", Queue: "q", DateLabel: "2026-11-23"}
	windows := batchWindows(t, "2026-11-23T12:00:00Z", "2026-11-23T13:00:00Z")
	windows[0].ID = "retained-source-id"
	windows[0].Queue = scope.Queue
	windows[0].DateLabel = scope.DateLabel
	insertJournalRow(t, db, ctx, 1, "ranok", "no_scheduled_outages", false, nil)
	insertJournalRow(t, db, ctx, 2, "ranok", "scheduled", false, windows)
	insertJournalRow(t, db, ctx, 3, "ranok", "no_scheduled_outages", false, nil)
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	observed := time.Date(2026, 11, 23, 10, 0, 0, 0, time.UTC)
	if _, _, err := OpenBatchGeneration(ctx, tx, scope, OpenGenerationRequest{BaselineSeq: 1, FirstEditAt: observed}); err != nil {
		t.Fatal(err)
	}
	for _, event := range []BatchEventRecord{
		{Key: "added", Kind: "added", Current: &windows[0], Route: "queued", SourceRevision: 2, ObservedAt: observed},
		{Key: "removed", Kind: "removed", Previous: &windows[0], Route: "queued", SourceRevision: 3, ObservedAt: observed},
	} {
		if _, err := RecordBatchEvent(ctx, tx, scope, event); err != nil {
			t.Fatal(err)
		}
	}
	state, err := ReadBatchState(ctx, tx, scope)
	if err != nil {
		t.Fatal(err)
	}
	if len(state.Events) != 2 {
		t.Fatalf("got %d events, want two", len(state.Events))
	}
	added, removed := state.Events[0], state.Events[1]
	if added.Previous != nil || added.Current == nil || *added.Current != windows[0] {
		t.Fatalf("added event did not preserve its optional windows: %+v", added)
	}
	if removed.Current != nil || removed.Previous == nil || *removed.Previous != windows[0] {
		t.Fatalf("removed event did not preserve its optional windows: %+v", removed)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

func TestRecordPublicationPreservesIntervalIdentityAcrossLegacyRefetch(t *testing.T) {
	db, ctx := batchTestDB(t)
	scope := BatchScope{ProfileID: "p", Source: "ranok", Region: "r", Operator: "o", Queue: "q", DateLabel: "2026-11-23"}
	insertJournalRow(t, db, ctx, 1, "ranok", "scheduled", true, batchWindows(t, "2026-11-23T20:00:00Z", "2026-11-23T22:00:00Z"))
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	for _, stmt := range []string{
		`INSERT INTO snapshots(id,source_id,region_id,operator_id,queue_key,date_label,publication_state,fetched_at,first_observed_at,payload_version,canonical_digest,stale)
VALUES ('snapshot','ranok','r','o','q','2026-11-23','scheduled','2026-11-23T10:10:00Z','2026-11-23T10:00:00Z','1','d',0)`,
		`INSERT INTO intervals(snapshot_id,interval_id,queue_key,date_label,start_utc,end_utc,certainty)
VALUES ('snapshot','q/2026-11-23/1320-0','q','2026-11-23','2026-11-23T20:00:00Z','2026-11-23T22:00:00Z','definite')`,
	} {
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	if err := RecordPublication(ctx, tx, "snapshot"); err != nil {
		t.Fatal(err)
	}
	var count, stale int
	if err := tx.QueryRowContext(ctx, `SELECT count(*), max(stale) FROM publication_journal`).Scan(&count, &stale); err != nil {
		t.Fatal(err)
	}
	if count != 1 || stale != 0 {
		t.Fatalf("legacy refetch rows=%d stale=%d, want one fresh original revision", count, stale)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE intervals SET start_utc='2026-11-23T20:30:00Z', interval_id='q/2026-11-23/1350-0'`); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := RecordPublication(ctx, tx, "snapshot"); err != nil {
			t.Fatal(err)
		}
	}
	state, err := ReadBatchState(ctx, tx, scope)
	if err != nil {
		t.Fatal(err)
	}
	if len(state.Entries) != 1 || len(state.Entries[0].Windows) != 1 ||
		state.Entries[0].Windows[0].ID != "q/2026-11-23/1350-0" {
		t.Fatalf("new revision did not preserve the original source ID: %+v", state.Entries)
	}
}

func TestJournalIdenticalRefetchPreservesFirstObservation(t *testing.T) {
	db, ctx := batchTestDB(t)
	scope := BatchScope{ProfileID: "p", Source: "ranok", Region: "r", Operator: "o", Queue: "q", DateLabel: "2026-11-23"}
	insertJournalRow(t, db, ctx, 1, "ranok", "scheduled", false, batchWindows(t, "2026-11-23T12:00:00Z", "2026-11-23T13:00:00Z"))
	const first = "2026-11-23T10:05:00Z"
	const refreshed = "2026-11-23T10:10:00Z"
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `
INSERT INTO snapshots(id,source_id,region_id,operator_id,queue_key,date_label,publication_state,fetched_at,first_observed_at,payload_version,canonical_digest,stale)
VALUES ('snapshot','ranok','r','o','q','2026-11-23','no_scheduled_outages',?,?,'1','digest',1)`, first, first); err != nil {
		t.Fatal(err)
	}
	if err := RecordPublication(ctx, tx, "snapshot"); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE snapshots SET fetched_at=?, stale=0 WHERE id='snapshot'`, refreshed); err != nil {
		t.Fatal(err)
	}
	if err := RecordPublication(ctx, tx, "snapshot"); err != nil {
		t.Fatal(err)
	}
	state, err := ReadBatchState(ctx, tx, scope)
	if err != nil {
		t.Fatal(err)
	}
	if len(state.Entries) != 1 || !state.Entries[0].Usable() || state.Entries[0].ObservedAt.Format(time.RFC3339) != first {
		t.Fatalf("refetch must make the original revision usable without moving its observation: %+v", state.Entries)
	}
	var routed int
	_, err = ConsumeJournal(ctx, tx, scope, nil, func(revision JournalRevision, _ []model.Interval) error {
		routed++
		if got := revision.ObservedAt.Format(time.RFC3339); got != first {
			t.Errorf("routed observation = %s, want %s", got, first)
		}
		return nil
	})
	if err != nil || routed != 1 {
		t.Fatalf("routed %d revisions, want 1: %v", routed, err)
	}
	var fetchedAt, lastSeenAt string
	if err := tx.QueryRowContext(ctx, `SELECT fetched_at, last_seen_at FROM publication_journal WHERE seq=?`, state.Entries[0].Seq).
		Scan(&fetchedAt, &lastSeenAt); err != nil {
		t.Fatal(err)
	}
	if fetchedAt != refreshed || lastSeenAt != refreshed {
		t.Fatalf("freshness times = %s/%s, want both %s", fetchedAt, lastSeenAt, refreshed)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

func TestOpenBatchGenerationReconcilesClosedReservationAndHeldEvents(t *testing.T) {
	db, ctx := batchTestDB(t)
	scope := BatchScope{ProfileID: "p", Source: "ranok", Region: "r", Operator: "o", Queue: "q", DateLabel: "2026-11-23"}
	reserved := batchWindows(t, "2026-11-23T16:00:00Z", "2026-11-23T17:00:00Z")
	insertJournalRow(t, db, ctx, 1, "ranok", "scheduled", false, reserved)
	insertJournalRow(t, db, ctx, 2, "another-source", "scheduled", false, reserved)
	insertJournalRow(t, db, ctx, 3, "ranok", "no_scheduled_outages", false, nil)
	insertJournalRow(t, db, ctx, 4, "ranok", "scheduled", false, reserved)
	first := time.Date(2026, 11, 23, 10, 0, 0, 0, time.UTC)
	heldAt := first.Add(25 * time.Minute)
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	gen, inserted, err := OpenBatchGeneration(ctx, tx, scope, OpenGenerationRequest{BaselineSeq: 1, FirstEditAt: first})
	if err != nil || !inserted {
		t.Fatalf("open predecessor: inserted=%v err=%v", inserted, err)
	}
	foreign := scope
	foreign.Source = "another-source"
	for _, item := range []struct {
		scope BatchScope
		event BatchEventRecord
	}{
		{scope, BatchEventRecord{Key: "consumed", Kind: "added", Current: &reserved[0], Route: "held", ObservedAt: first, SourceRevision: 1}},
		{foreign, BatchEventRecord{Key: "foreign", Kind: "added", Current: &reserved[0], Route: "held", ObservedAt: first, SourceRevision: 2}},
		{scope, BatchEventRecord{Key: "later", Kind: "removed", Previous: &reserved[0], Route: "held", ObservedAt: heldAt.Add(time.Minute), SourceRevision: 3}},
		{scope, BatchEventRecord{Key: "first", Kind: "added", Current: &reserved[0], Route: "held", ObservedAt: heldAt, SourceRevision: 4}},
	} {
		if _, err := RecordBatchEvent(ctx, tx, item.scope, item.event); err != nil {
			t.Fatal(err)
		}
	}
	if err := ReserveBatchGeneration(ctx, tx, gen.ID, 1, reserved); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE scope_watermarks SET journal_seq=4 WHERE profile_id='p'`); err != nil {
		t.Fatal(err)
	}
	if closed, err := CloseBatchGeneration(ctx, tx, gen.ID, "sent", time.Time{}, ""); err != nil || !closed {
		t.Fatalf("close predecessor: closed=%v err=%v", closed, err)
	}
	state, err := ReadBatchState(ctx, tx, scope)
	if err != nil {
		t.Fatal(err)
	}
	if state.Generation != nil || state.LastReservation == nil || state.LastReservation.ID != gen.ID ||
		len(state.Entries) != 0 || len(state.Events) != 2 || state.Events[0].Key != "later" || state.Events[1].Key != "first" {
		t.Fatalf("closed predecessor did not expose exactly the held work: %+v", state)
	}
	request := OpenGenerationRequest{BaselineSeq: 4, FirstEditAt: first, Deadline: first.Add(20 * time.Minute)}
	next, inserted, err := OpenBatchGeneration(ctx, tx, scope, request)
	if err != nil || !inserted {
		t.Fatalf("open successor: inserted=%v err=%v", inserted, err)
	}
	wantBaseline := recoveredBatchWindow(reserved[0], scope, "q/2026-11-23/1080-1140")
	if next.BaselineSeq != 1 || len(next.Baseline) != 1 || next.Baseline[0] != wantBaseline ||
		!next.FirstEditAt.Equal(heldAt) || !next.Deadline.Equal(heldAt.Add(20*time.Minute)) {
		t.Fatalf("successor did not inherit the checkpoint and original deadline: %+v", next)
	}
	state, err = ReadBatchState(ctx, tx, scope)
	if err != nil {
		t.Fatal(err)
	}
	if state.Seq != 4 || state.Generation == nil || state.Generation.ID != next.ID || len(state.Events) != 2 {
		t.Fatalf("opening changed the watermark or lost held work: %+v", state)
	}
	again, inserted, err := OpenBatchGeneration(ctx, tx, scope, request)
	if err != nil || inserted || again.ID != next.ID {
		t.Fatalf("repeat successor open: generation=%+v inserted=%v err=%v", again, inserted, err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

// routeReported consumes the scope's journal and records one held event per
// usable revision under the revision's own sequence key.
func routeReported(t *testing.T, ctx context.Context, tx *sql.Tx, scope BatchScope, keyPrefix string) JournalConsumption {
	t.Helper()
	consumption, err := ConsumeJournal(ctx, tx, scope, nil, func(revision JournalRevision, _ []model.Interval) error {
		var current *model.Interval
		if len(revision.Windows) > 0 {
			window := revision.Windows[0]
			current = &window
		}
		_, err := RecordBatchEvent(ctx, tx, scope, BatchEventRecord{
			Key:            fmt.Sprintf("%s-%d", keyPrefix, revision.Seq),
			Kind:           "added",
			Current:        current,
			Route:          "held",
			SourceRevision: revision.Seq,
			ObservedAt:     revision.ObservedAt,
		})
		return err
	})
	if err != nil {
		t.Fatalf("consume journal: %v", err)
	}
	return consumption
}

func TestBatchInterleavingsConsumeRevisionExactlyOnce(t *testing.T) {
	for _, order := range []string{"evaluator-before-dispatch", "dispatch-before-evaluator"} {
		t.Run(order, func(t *testing.T) {
			db, ctx := batchTestDB(t)
			scope := BatchScope{ProfileID: "p", Source: "ranok", Region: "r", Operator: "o", Queue: "q", DateLabel: "2026-11-23"}
			before := batchWindows(t, "2026-11-23T14:00:00Z", "2026-11-23T15:00:00Z")
			after := batchWindows(t, "2026-11-23T16:00:00Z", "2026-11-23T17:00:00Z")
			first := time.Date(2026, 11, 23, 10, 0, 0, 0, time.UTC)
			insertWatermark(t, db, ctx, 1, before)
			insertJournalRow(t, db, ctx, 1, "ranok", "scheduled", false, before)
			setup, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			generation, _, err := OpenBatchGeneration(ctx, setup, scope, OpenGenerationRequest{BaselineSeq: 1, FirstEditAt: first})
			if err != nil {
				t.Fatalf("open generation: %v", err)
			}
			if err := setup.Commit(); err != nil {
				t.Fatal(err)
			}
			insertJournalRow(t, db, ctx, 2, "ranok", "scheduled", false, after)

			if order == "evaluator-before-dispatch" {
				evaluator, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatal(err)
				}
				consumed := routeReported(t, ctx, evaluator, scope, "rev")
				if consumed.Revisions != 1 {
					t.Fatalf("evaluator consumed %d revisions, want 1", consumed.Revisions)
				}
				if err := evaluator.Commit(); err != nil {
					t.Fatal(err)
				}
				dispatch, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatal(err)
				}
				if err := ExtendReservation(ctx, dispatch, generation.ID, 2, after); err != nil {
					t.Fatalf("dispatch extend reservation: %v", err)
				}
				if err := dispatch.Commit(); err != nil {
					t.Fatal(err)
				}
			} else {
				dispatch, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatal(err)
				}
				consumed := routeReported(t, ctx, dispatch, scope, "rev")
				if consumed.Revisions != 1 {
					t.Fatalf("dispatch consumed %d revisions, want 1", consumed.Revisions)
				}
				if err := ExtendReservation(ctx, dispatch, generation.ID, 2, after); err != nil {
					t.Fatalf("dispatch extend reservation: %v", err)
				}
				if err := dispatch.Commit(); err != nil {
					t.Fatal(err)
				}
			}

			// A later evaluator pass must see no revision left to route.
			later, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			if again := routeReported(t, ctx, later, scope, "duplicate"); again.Revisions != 0 {
				t.Fatalf("later evaluator routed %d revisions, want 0", again.Revisions)
			}
			if err := later.Commit(); err != nil {
				t.Fatal(err)
			}
			check, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer check.Rollback()
			loaded, err := LoadBatchGeneration(ctx, check, generation.ID)
			if err != nil {
				t.Fatal(err)
			}
			wantReserved := recoveredBatchWindow(after[0], scope, "q/2026-11-23/1080-1140")
			if loaded.ReservedSeq != 2 || len(loaded.ReservedWindows) != 1 || loaded.ReservedWindows[0] != wantReserved {
				t.Fatalf("reservation = %d/%v, want sequence 2 and window %+v", loaded.ReservedSeq, loaded.ReservedWindows, wantReserved)
			}
			var events, consumedEvents int
			if err := check.QueryRow(`SELECT COUNT(*), COUNT(consumed_by) FROM batch_events WHERE profile_id='p'`).
				Scan(&events, &consumedEvents); err != nil {
				t.Fatal(err)
			}
			if events != 1 || consumedEvents != 1 {
				t.Fatalf("events = %d (consumed %d), want exactly one recorded and consumed", events, consumedEvents)
			}
		})
	}
}

func TestBatchSafeRetryExtendsReservationWithoutDuplicateCoverage(t *testing.T) {
	db, ctx := batchTestDB(t)
	scope := BatchScope{ProfileID: "p", Source: "ranok", Region: "r", Operator: "o", Queue: "q", DateLabel: "2026-11-23"}
	first := time.Date(2026, 11, 23, 10, 0, 0, 0, time.UTC)
	windows1 := batchWindows(t, "2026-11-23T14:00:00Z", "2026-11-23T15:00:00Z")
	windows2 := batchWindows(t, "2026-11-23T16:00:00Z", "2026-11-23T17:00:00Z")
	windows3 := batchWindows(t, "2026-11-23T18:00:00Z", "2026-11-23T19:00:00Z")
	insertWatermark(t, db, ctx, 1, windows1)
	insertJournalRow(t, db, ctx, 1, "ranok", "scheduled", false, windows1)
	setup, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	generation, _, err := OpenBatchGeneration(ctx, setup, scope, OpenGenerationRequest{BaselineSeq: 1, FirstEditAt: first})
	if err != nil {
		t.Fatal(err)
	}
	if err := setup.Commit(); err != nil {
		t.Fatal(err)
	}
	for _, step := range []struct {
		seq     int64
		windows []model.Interval
	}{
		{2, windows2},
		{3, windows3},
	} {
		insertJournalRow(t, db, ctx, step.seq, "ranok", "scheduled", false, step.windows)
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if consumed := routeReported(t, ctx, tx, scope, "rev"); consumed.Revisions != 1 {
			t.Fatalf("attempt consuming revision %d: %d revisions", step.seq, consumed.Revisions)
		}
		if err := ExtendReservation(ctx, tx, generation.ID, step.seq, step.windows); err != nil {
			t.Fatalf("extend reservation to %d: %v", step.seq, err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	loaded, err := LoadBatchGeneration(ctx, tx, generation.ID)
	if err != nil {
		t.Fatal(err)
	}
	wantReserved := recoveredBatchWindow(windows3[0], scope, "q/2026-11-23/1200-1260")
	if loaded.State != "reserved" || loaded.ReservedSeq != 3 || len(loaded.ReservedWindows) != 1 || loaded.ReservedWindows[0] != wantReserved {
		t.Fatalf("reservation = %s %d/%v, want reserved sequence 3 and window %+v", loaded.State, loaded.ReservedSeq, loaded.ReservedWindows, wantReserved)
	}
	rows, err := tx.Query(`SELECT consumed_by FROM batch_events WHERE profile_id='p' ORDER BY source_revision`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var covered []int64
	for rows.Next() {
		var consumedBy sql.NullInt64
		if err := rows.Scan(&consumedBy); err != nil {
			t.Fatal(err)
		}
		if !consumedBy.Valid {
			t.Fatal("retry left a revision unconsumed")
		}
		covered = append(covered, consumedBy.Int64)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if len(covered) != 2 || covered[0] != generation.ID || covered[1] != generation.ID {
		t.Fatalf("consumed coverage = %v, want each revision consumed once by generation %d", covered, generation.ID)
	}
	if again := routeReported(t, ctx, tx, scope, "duplicate"); again.Revisions != 0 {
		t.Fatalf("retry left %d revisions for a later pass", again.Revisions)
	}
}

func TestOpenBatchGenerationWaitsForUnresolvedPredecessorThenReconciles(t *testing.T) {
	db, ctx := batchTestDB(t)
	scope := BatchScope{ProfileID: "p", Source: "ranok", Region: "r", Operator: "o", Queue: "q", DateLabel: "2026-11-23"}
	reserved := batchWindows(t, "2026-11-23T16:00:00Z", "2026-11-23T17:00:00Z")
	insertJournalRow(t, db, ctx, 1, "ranok", "scheduled", false, reserved)
	insertJournalRow(t, db, ctx, 2, "another-source", "scheduled", false, reserved)
	insertJournalRow(t, db, ctx, 3, "ranok", "no_scheduled_outages", false, nil)
	insertJournalRow(t, db, ctx, 4, "ranok", "scheduled", false, reserved)
	first := time.Date(2026, 11, 23, 10, 0, 0, 0, time.UTC)
	heldAt := first.Add(25 * time.Minute)
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	generation, inserted, err := OpenBatchGeneration(ctx, tx, scope, OpenGenerationRequest{BaselineSeq: 1, FirstEditAt: first})
	if err != nil || !inserted {
		t.Fatalf("open predecessor: inserted=%v err=%v", inserted, err)
	}
	for _, event := range []struct {
		seq int64
		key string
		at  time.Time
	}{
		{1, "consumed", first},
		{3, "later", heldAt.Add(time.Minute)},
		{4, "earliest-held", heldAt},
	} {
		if _, err := RecordBatchEvent(ctx, tx, scope, BatchEventRecord{
			Key: event.key, Kind: "added", Current: &reserved[0], Route: "held",
			SourceRevision: event.seq, ObservedAt: event.at,
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := ReserveBatchGeneration(ctx, tx, generation.ID, 1, reserved); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE scope_watermarks SET journal_seq=4 WHERE profile_id='p'`); err != nil {
		t.Fatal(err)
	}
	at := first.Format(time.RFC3339)
	if _, err := tx.ExecContext(ctx, `
INSERT INTO intents(id,dedup_key,user_id,profile_id,kind,payload,state,not_before,expires_at,created_at,updated_at)
VALUES ('intent-1',?,7,'p','digest','{}','pending',?,?,?,?)`,
		fmt.Sprintf("batch:%d", generation.ID), at, at, at, at); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `
INSERT INTO deliveries(id,intent_id,user_id,chat_id,state,created_at,updated_at)
VALUES ('delivery-1','intent-1',7,7,'pending',?,?)`, at, at); err != nil {
		t.Fatal(err)
	}
	request := OpenGenerationRequest{BaselineSeq: 4, FirstEditAt: first, Deadline: first.Add(20 * time.Minute)}
	blocked, inserted, err := OpenBatchGeneration(ctx, tx, scope, request)
	if err != nil || inserted || blocked.ID != generation.ID || blocked.State != "reserved" {
		t.Fatalf("unresolved predecessor: generation=%+v inserted=%v err=%v", blocked, inserted, err)
	}
	var generations int
	if err := tx.QueryRow(`SELECT COUNT(*) FROM change_batches WHERE profile_id='p'`).Scan(&generations); err != nil {
		t.Fatal(err)
	}
	if generations != 1 {
		t.Fatalf("generations = %d, want no successor while the predecessor is unresolved", generations)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE intents SET state='failed' WHERE id='intent-1'`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE deliveries SET state='failed' WHERE id='delivery-1'`); err != nil {
		t.Fatal(err)
	}
	successor, inserted, err := OpenBatchGeneration(ctx, tx, scope, request)
	if err != nil || !inserted {
		t.Fatalf("reconcile successor: inserted=%v err=%v", inserted, err)
	}
	var predecessorState, predecessorReason string
	if err := tx.QueryRow(`SELECT state, COALESCE(close_reason,'') FROM change_batches WHERE id=?`, generation.ID).
		Scan(&predecessorState, &predecessorReason); err != nil {
		t.Fatal(err)
	}
	if predecessorState != "closed" || predecessorReason != "failed" {
		t.Fatalf("predecessor = %s/%s, want closed/failed", predecessorState, predecessorReason)
	}
	wantBaseline := recoveredBatchWindow(reserved[0], scope, "q/2026-11-23/1080-1140")
	if successor.BaselineSeq != 1 || len(successor.Baseline) != 1 || successor.Baseline[0] != wantBaseline ||
		!successor.FirstEditAt.Equal(heldAt) || !successor.Deadline.Equal(heldAt.Add(20*time.Minute)) {
		t.Fatalf("successor did not inherit reservation and earliest held observation: %+v", successor)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

// TestJournalIdenticalRefetchPreservesPublicationProvenance covers change task
// 1.4: a stale revision that an identical re-fetch makes usable keeps its
// originating publication provenance. The re-fetch updates freshness only; a
// known original publication time survives a different re-fetch timestamp, and
// an unknown original time stays unknown even when the re-fetch supplies one.
func TestJournalIdenticalRefetchPreservesPublicationProvenance(t *testing.T) {
	scope := BatchScope{ProfileID: "p", Source: "ranok", Region: "r", Operator: "o", Queue: "q", DateLabel: "2026-11-23"}
	original, err := time.Parse(time.RFC3339, "2026-11-23T09:30:00Z")
	if err != nil {
		t.Fatal(err)
	}
	const refetched = "2026-11-23T10:10:00Z"

	cases := []struct {
		name             string
		journalPublished any
		snapshotPublish  bool
		want             time.Time
	}{
		{name: "known original time", journalPublished: "2026-11-23T09:30:00Z", snapshotPublish: true, want: original},
		{name: "unknown original time", journalPublished: nil, snapshotPublish: true, want: time.Time{}},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			db, ctx := batchTestDB(t)
			insertJournalRow(t, db, ctx, 1, "ranok", "no_scheduled_outages", false, nil)
			if _, err := db.ExecContext(ctx, `
INSERT INTO publication_journal(seq,source,region,operator,queue,date_label,state,stale,intervals_json,digest,fetched_at,published_at,last_seen_at,created_at)
VALUES (2,'ranok','r','o','q','2026-11-23','no_scheduled_outages',1,'[]','d2','2026-11-23T10:00:00Z',?,'2026-11-23T10:00:00Z','2026-11-23T09:00:00Z')`,
				testCase.journalPublished); err != nil {
				t.Fatalf("insert stale revision: %v", err)
			}
			if _, err := db.ExecContext(ctx, `
INSERT INTO scope_watermarks(profile_id,source,region,operator,queue,date_label,journal_seq,windows_json,baseline_seq,updated_at)
VALUES ('p','ranok','r','o','q','2026-11-23',1,'[]',1,'2026-11-23T10:00:00Z')
ON CONFLICT(profile_id,source,region,operator,queue,date_label)
DO UPDATE SET journal_seq=1,windows_json='[]',baseline_seq=1`); err != nil {
				t.Fatalf("seed watermark: %v", err)
			}

			published, has := any(nil), 0
			if testCase.snapshotPublish {
				published, has = refetched, 1
			}
			if _, err := db.ExecContext(ctx, `
INSERT INTO snapshots(id,source_id,region_id,operator_id,queue_key,date_label,publication_state,fetched_at,published_at,has_published_at,first_observed_at,payload_version,canonical_digest,stale)
VALUES ('refetch','ranok','r','o','q','2026-11-23','no_scheduled_outages',?,?,?,'2026-11-23T09:00:00Z','1','d2',0)`,
				refetched, published, has); err != nil {
				t.Fatalf("insert refetch snapshot: %v", err)
			}
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			if err := RecordPublication(ctx, tx, "refetch"); err != nil {
				t.Fatal(err)
			}

			state, err := ReadBatchState(ctx, tx, scope)
			if err != nil {
				t.Fatal(err)
			}
			if len(state.Entries) != 1 || !state.Entries[0].Usable() {
				t.Fatalf("refetch must restore usability of the original revision: %+v", state.Entries)
			}
			if got := state.Entries[0].PublishedAt; !got.Equal(testCase.want) {
				t.Errorf("state revision publication = %s, want %s", got, testCase.want)
			}

			var routed int
			_, err = ConsumeJournal(ctx, tx, scope, nil, func(revision JournalRevision, _ []model.Interval) error {
				routed++
				if !revision.PublishedAt.Equal(testCase.want) {
					t.Errorf("routed publication = %s, want %s (refetch time must not substitute)", revision.PublishedAt, testCase.want)
				}
				if !testCase.want.IsZero() && revision.PublishedAt.Equal(time.Date(2026, 11, 23, 10, 10, 0, 0, time.UTC)) {
					t.Errorf("routed publication took the re-fetch time %s", revision.PublishedAt)
				}
				return nil
			})
			if err != nil || routed != 1 {
				t.Fatalf("routed %d revisions, want 1: %v", routed, err)
			}

			var stored any
			if err := tx.QueryRowContext(ctx, `SELECT published_at FROM publication_journal WHERE seq=2`).Scan(&stored); err != nil {
				t.Fatal(err)
			}
			switch {
			case testCase.want.IsZero() && stored != nil:
				t.Errorf("unknown original publication gained %v from the re-fetch", stored)
			case !testCase.want.IsZero() && stored == nil:
				t.Error("known original publication was cleared")
			}
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
		})
	}
}
