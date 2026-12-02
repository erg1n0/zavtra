package app

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/clock"
	"energy-mk/internal/delivery"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/schedule/status"
	"energy-mk/internal/store"
)

// These tests cover change tasks 2.2 and 4.2: the final pre-send recheck judges
// the generation's own event mix, not both toggles at once. A change-only batch
// stays valid while change alerts are enabled even if cancellation is off, and
// a cancellation-only batch stays valid while cancellation is enabled even if
// change is off. Disabling the type of every event in the batch still
// suppresses it.
func TestBatchPrepareRechecksGenerationEventMix(t *testing.T) {
	now := time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)
	window := model.Interval{
		ID:        "iv-1",
		Queue:     "1.1",
		DateLabel: "2026-11-23",
		Start:     now.Add(6 * time.Hour),
		End:       now.Add(7 * time.Hour),
		Certainty: model.CertaintyDefinite,
	}

	cases := []struct {
		name         string
		kind         status.ChangeKind
		baseline     []model.Interval
		current      []model.Interval
		change       int
		cancel       int
		wantSuppress bool
	}{
		{
			name:     "change only with cancellation disabled",
			kind:     status.ChangeAdded,
			current:  []model.Interval{window},
			change:   1,
			cancel:   0,
			baseline: nil,
		},
		{
			name:     "cancellation only with change disabled",
			kind:     status.ChangeRemoved,
			baseline: []model.Interval{window},
			current:  nil,
			change:   0,
			cancel:   1,
		},
		{
			name:         "every event type disabled",
			kind:         status.ChangeRemoved,
			baseline:     []model.Interval{window},
			current:      nil,
			change:       0,
			cancel:       0,
			wantSuppress: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			db := seedBatchBridge(t, now, tc.kind, tc.baseline, tc.current, tc.change, tc.cancel)
			hook := &batchHook{db: db, clock: clock.NewFakeClock(now), config: alert.Config{}}

			var got delivery.BatchPrepare
			err := store.WithTx(ctx, db, func(tx *sql.Tx) error {
				prepare, err := hook.Prepare(ctx, tx, delivery.BatchRequest{BatchID: 1, Now: now})
				got = prepare
				return err
			})
			if err != nil {
				t.Fatalf("prepare batch: %v", err)
			}
			if got.Suppress != tc.wantSuppress {
				t.Fatalf("suppress = %v (%q), want %v", got.Suppress, got.Reason, tc.wantSuppress)
			}
			if tc.wantSuppress {
				if got.Reason != string(alert.CloseSettingsOff) {
					t.Errorf("suppress reason = %q, want %q", got.Reason, alert.CloseSettingsOff)
				}
				return
			}
			if got.Text == "" {
				t.Fatal("eligible batch rendered no digest text")
			}
		})
	}
}

// seedBatchBridge builds one reserved generation whose recorded events are the
// given edit, with the profile's change/cancellation toggles set as requested.
// The latest snapshot and the scope watermark both describe the post-edit
// window set, so the final pre-send check sees a realizable digest.
func seedBatchBridge(t *testing.T, now time.Time, kind status.ChangeKind, baseline, current []model.Interval, change, cancel int) *sql.DB {
	t.Helper()
	ctx := context.Background()
	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "batch-bridge.db"))
	if err != nil {
		t.Fatalf("open test database: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	seedProfileIntentCatalog(t, db)
	execBatchSQL(t, db, `INSERT INTO source_activation(id,source_id,activated_at,epoch) VALUES (1,'miyinvertor','now',1)`)
	at := now.Format(time.RFC3339)
	exec := func(query string, args ...any) sql.Result {
		t.Helper()
		result, err := db.ExecContext(ctx, query, args...)
		if err != nil {
			t.Fatalf("seed %q: %v", query, err)
		}
		return result
	}

	exec(`INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (42,42,?,?)`, at, at)
	exec(`INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,alert_change,alert_cancel,created_at,updated_at)
VALUES ('p1',42,'mykolaiv','obl','1.1',?,?,?,?)`, change, cancel, at, at)

	currentJSON, err := store.EncodeJournalWindows(current)
	if err != nil {
		t.Fatalf("encode current windows: %v", err)
	}
	baselineJSON, err := store.EncodeJournalWindows(baseline)
	if err != nil {
		t.Fatalf("encode baseline windows: %v", err)
	}

	state, snapshotState := "scheduled", "scheduled"
	if len(current) == 0 {
		state, snapshotState = "no_scheduled_outages", "no_scheduled_outages"
	}
	journal := exec(`INSERT INTO publication_journal(source,region,operator,queue,date_label,state,stale,
 intervals_json,digest,fetched_at,last_seen_at,created_at)
VALUES ('miyinvertor','mykolaiv','obl','1.1','2026-11-23',?,0,?,'d1',?,?,?)`,
		state, currentJSON, at, at, at)
	seq, err := journal.LastInsertId()
	if err != nil {
		t.Fatalf("journal seq: %v", err)
	}

	exec(`INSERT INTO scope_watermarks(profile_id,source,region,operator,queue,date_label,
 journal_seq,windows_json,baseline_seq,updated_at)
VALUES ('p1','miyinvertor','mykolaiv','obl','1.1','2026-11-23',?,?,0,?)
ON CONFLICT(profile_id,source,region,operator,queue,date_label) DO UPDATE SET
 journal_seq=excluded.journal_seq, windows_json=excluded.windows_json,
 baseline_seq=excluded.baseline_seq, updated_at=excluded.updated_at`,
		seq, currentJSON, at)
	exec(`INSERT INTO change_batches(profile_id,region,operator,queue,date_label,source,state,
 baseline_seq,baseline_windows,first_edit_at,deadline)
VALUES ('p1','mykolaiv','obl','1.1','2026-11-23','miyinvertor','reserved',0,?,?,?)`,
		baselineJSON, at, at)

	var previous, nowWindow any
	switch kind {
	case status.ChangeRemoved:
		if len(baseline) > 0 {
			previous = store.WindowJSON(&baseline[0])
		}
	case status.ChangeAdded:
		if len(current) > 0 {
			nowWindow = store.WindowJSON(&current[0])
		}
	}
	if previous != nil || nowWindow != nil {
		exec(`INSERT INTO batch_events(profile_id,region,operator,queue,date_label,event_key,
 observed_at,source_revision,kind,old_window,new_window,route)
VALUES ('p1','mykolaiv','obl','1.1','2026-11-23','event-1',?,?,?,?,?,'queued')`,
			at, seq, string(kind), previous, nowWindow)
	}

	exec(`INSERT INTO snapshots(id,source_id,region_id,operator_id,queue_key,date_label,
 publication_state,fetched_at,has_published_at,first_observed_at,payload_version,canonical_digest,stale)
VALUES ('snap-1','miyinvertor','mykolaiv','obl','1.1','2026-11-23',?,?,0,?,'1','d1',0)`,
		snapshotState, at, at)
	exec(`INSERT INTO source_health(source_id,region_id,operator_id,last_success_at,declared,enabled)
VALUES ('miyinvertor','mykolaiv','obl',?,1,1)`, at)
	for _, iv := range current {
		exec(`INSERT INTO intervals(snapshot_id,interval_id,queue_key,date_label,start_utc,end_utc,certainty)
VALUES ('snap-1',?,?,?,?,?,?)`,
			iv.ID, string(iv.Queue), iv.DateLabel,
			iv.Start.UTC().Format(time.RFC3339), iv.End.UTC().Format(time.RFC3339), string(iv.Certainty))
	}
	return db
}

// A routing pass whose diff was computed against an older checkpoint must be
// discarded whole: the CAS check rejects it and nothing is recorded.
func TestApplyRevisionIfCurrentRejectsStaleWatermark(t *testing.T) {
	now := time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)
	window := model.Interval{
		ID: "iv-1", Queue: "1.1", DateLabel: "2026-11-23",
		Start: now.Add(6 * time.Hour), End: now.Add(7 * time.Hour),
		Certainty: model.CertaintyDefinite,
	}
	db := seedBatchBridge(t, now, status.ChangeAdded, nil, []model.Interval{window}, 1, 1)
	ctx := context.Background()
	apply := alert.RevisionApply{
		Scope: alert.BatchScope{
			ProfileID: "p1", Source: "miyinvertor", Region: "mykolaiv",
			Operator: "obl", Queue: "1.1", DateLabel: "2026-11-23",
		},
		Seq: 2, State: model.StateScheduled,
		Windows: []model.Interval{window}, ObservedAt: now,
	}
	call := func(expected int64) error {
		return store.WithTx(ctx, db, func(tx *sql.Tx) error {
			return (&txBatchStore{tx: tx, clock: clock.NewFakeClock(now)}).
				ApplyRevisionIfCurrent(ctx, apply, expected)
		})
	}
	if err := call(2); !errors.Is(err, alert.ErrBatchWatermarkChanged) {
		t.Fatalf("stale apply error = %v, want ErrBatchWatermarkChanged", err)
	}
	var seq int64
	if err := db.QueryRow(`SELECT journal_seq FROM scope_watermarks WHERE profile_id='p1' AND source='miyinvertor'`).Scan(&seq); err != nil {
		t.Fatalf("read watermark: %v", err)
	}
	if seq != 1 {
		t.Errorf("watermark after stale apply = %d, want 1", seq)
	}
	if got := countRows(t, db, `SELECT COUNT(*) FROM change_batches`); got != 1 {
		t.Errorf("generations after stale apply = %d, want 1", got)
	}
	if got := countRows(t, db, `SELECT COUNT(*) FROM batch_events`); got != 1 {
		t.Errorf("events after stale apply = %d, want 1", got)
	}
}

// A successor over a closed predecessor maps the held edits and the closed
// reservation, so the engine can open the next generation from the checkpoint
// its predecessor's digest already covered.
func TestBatchSnapshotReportsHeldSuccessorState(t *testing.T) {
	now := time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)
	window := model.Interval{
		ID: "iv-1", Queue: "1.1", DateLabel: "2026-11-23",
		Start: now.Add(6 * time.Hour), End: now.Add(7 * time.Hour),
		Certainty: model.CertaintyDefinite,
	}
	db := seedBatchBridge(t, now, status.ChangeAdded, nil, []model.Interval{window}, 1, 1)
	ctx := context.Background()
	at := now.Format(time.RFC3339)
	currentJSON, err := store.EncodeJournalWindows([]model.Interval{window})
	if err != nil {
		t.Fatalf("encode windows: %v", err)
	}
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatalf("seed %q: %v", query, err)
		}
	}
	exec(`INSERT INTO publication_journal(source,region,operator,queue,date_label,state,stale,
 intervals_json,digest,fetched_at,last_seen_at,created_at)
VALUES ('miyinvertor','mykolaiv','obl','1.1','2026-11-23','scheduled',0,?,'d2',?,?,?)`,
		currentJSON, at, at, at)
	exec(`INSERT INTO batch_events(profile_id,region,operator,queue,date_label,event_key,
 observed_at,source_revision,kind,new_window,route)
VALUES ('p1','mykolaiv','obl','1.1','2026-11-23','event-2',?,2,'added',?,'held')`,
		at, store.WindowJSON(&window))
	exec(`UPDATE change_batches SET state='closed', reserved_seq=1, reserved_windows=?`, currentJSON)

	var snapshot alert.BatchSnapshot
	err = store.WithTx(ctx, db, func(tx *sql.Tx) error {
		read, err := (&txBatchSource{tx: tx}).BatchSnapshot(ctx, alert.BatchScope{
			ProfileID: "p1", Source: "miyinvertor", Region: "mykolaiv",
			Operator: "obl", Queue: "1.1", DateLabel: "2026-11-23",
		})
		snapshot = read
		return err
	})
	if err != nil {
		t.Fatalf("batch snapshot: %v", err)
	}
	if snapshot.State.Generation != nil {
		t.Fatalf("generation = %+v, want closed", snapshot.State.Generation)
	}
	if len(snapshot.Held) != 1 || snapshot.Held[0].Key != "event-2" {
		t.Fatalf("held = %+v, want the unconsumed held edit", snapshot.Held)
	}
	if snapshot.LastReservation == nil || snapshot.LastReservation.Seq != 1 ||
		snapshot.LastReservation.GenerationID == 0 {
		t.Fatalf("last reservation = %+v, want the closed checkpoint", snapshot.LastReservation)
	}
	if snapshot.RawSeq != 1 {
		t.Errorf("raw seq = %d, want the persisted watermark 1", snapshot.RawSeq)
	}
}

// TestBatchBridgeCarriesPublicationProvenance covers change task 1.4 for the
// application bridge: the originating journal revision's publication time is
// carried for both the revisions read by the evaluator and the recorded events
// read for promotions, so urgent renders can freeze the original footer.
func TestBatchBridgeCarriesPublicationProvenance(t *testing.T) {
	published := time.Date(2026, 11, 23, 9, 30, 0, 0, time.UTC)
	state := store.BatchState{
		Scope: store.BatchScope{ProfileID: "p", Source: "miyinvertor", Region: "r", Operator: "o", Queue: "q", DateLabel: "2026-11-23"},
		Entries: []store.JournalRevision{
			{Seq: 2, State: model.StateScheduled, PublishedAt: published},
		},
		Events: []store.BatchEventRecord{
			{Key: "event", Kind: string(status.ChangeRemoved), PublishedAt: published},
		},
	}
	mapped := mapAlertState(state)
	if len(mapped.Entries) != 1 || !mapped.Entries[0].PublishedAt.Equal(published) {
		t.Fatalf("mapped entries = %+v, want the originating publication time", mapped.Entries)
	}
	if len(mapped.Events) != 1 || !mapped.Events[0].PublishedAt.Equal(published) {
		t.Fatalf("mapped events = %+v, want the originating publication time", mapped.Events)
	}

	unknown := mapAlertState(store.BatchState{
		Scope:   state.Scope,
		Entries: []store.JournalRevision{{Seq: 2, State: model.StateScheduled}},
		Events:  []store.BatchEventRecord{{Key: "event", Kind: string(status.ChangeRemoved)}},
	})
	if !unknown.Entries[0].PublishedAt.IsZero() || !unknown.Events[0].PublishedAt.IsZero() {
		t.Fatalf("unknown publication time was filled by the bridge: %+v", unknown)
	}
}

// batchDigestIntent builds the engine-shaped digest intent for the seeded
// generation 1 of the batch bridge fixture.
func batchDigestIntent(t *testing.T, now time.Time, source model.SourceID) alert.Intent {
	t.Helper()
	payload := alert.Payload{
		Kind:      alert.KindDigest,
		ProfileID: "p1",
		Region:    "mykolaiv",
		Operator:  "obl",
		Queue:     "1.1",
		DateLabel: "2026-11-23",
		Source:    source,
		State:     model.StateScheduled,
		Text:      "digest body",
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("encode digest payload: %v", err)
	}
	subject, err := alert.EventSubject(alert.KindDigest, payload)
	if err != nil {
		t.Fatalf("build digest subject: %v", err)
	}
	return alert.Intent{
		ID: "batch:1", DedupKey: "batch:1", UserID: 42, ProfileID: "p1",
		Kind: alert.KindDigest, Payload: encoded, PayloadHash: "hash",
		State: alert.StatePending, NotBefore: now, ExpiresAt: now.Add(time.Hour),
		CreatedAt: now, UpdatedAt: now, Source: source, SemanticSubject: subject,
	}
}

func insertTestIntent(t *testing.T, db *sql.DB, now time.Time, intent alert.Intent) bool {
	t.Helper()
	var created bool
	err := store.WithTx(context.Background(), db, func(tx *sql.Tx) error {
		ok, err := insertBridgedIntent(context.Background(), tx, clock.NewFakeClock(now), intent)
		created = ok
		return err
	})
	if err != nil {
		t.Fatalf("insert bridged intent %s: %v", intent.DedupKey, err)
	}
	return created
}

func seedBlockingIntent(t *testing.T, db *sql.DB, now time.Time, id, source, state, subject string) {
	t.Helper()
	at := now.Format(time.RFC3339)
	if _, err := db.Exec(`
INSERT INTO intents(id,dedup_key,user_id,profile_id,kind,payload,payload_hash,state,
 not_before,expires_at,created_at,updated_at,source_id,source_epoch,semantic_subject)
VALUES (?,?,42,'p1','digest','{}','hash',?,?,?,?,?,?,1,?)`,
		id, id, state, at, at, at, at, source, subject); err != nil {
		t.Fatalf("seed blocking intent %s: %v", id, err)
	}
}

// The bridged digest records the insertion-time activation epoch, its
// source-neutral semantic subject, and the generation binding the held path
// needs to close a suppressed digest.
func TestInsertBridgedDigestIntentRecordsSourceEpochAndSubject(t *testing.T) {
	now := time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)
	db := seedBatchBridge(t, now, status.ChangeAdded, nil, nil, 1, 1)
	execBatchSQL(t, db, `UPDATE source_activation SET epoch=7 WHERE id=1`)
	intent := batchDigestIntent(t, now, "miyinvertor")
	if !insertTestIntent(t, db, now, intent) {
		t.Fatal("digest intent was not inserted")
	}
	var (
		source, state, subject, payload string
		epoch                           int64
		blocking                        string
	)
	if err := db.QueryRow(`
SELECT source_id, source_epoch, state, COALESCE(semantic_subject,''), payload,
 COALESCE(blocking_intent_id,'')
FROM intents WHERE dedup_key='batch:1'`).
		Scan(&source, &epoch, &state, &subject, &payload, &blocking); err != nil {
		t.Fatalf("read inserted digest: %v", err)
	}
	if source != "miyinvertor" || epoch != 7 {
		t.Errorf("source/epoch = %q/%d, want miyinvertor/7", source, epoch)
	}
	if state != "pending" || blocking != "" {
		t.Errorf("state/blocking = %q/%q, want pending and none", state, blocking)
	}
	if subject != intent.SemanticSubject || subject == "" {
		t.Errorf("semantic subject = %q, want %q", subject, intent.SemanticSubject)
	}
	var batchID int64
	if err := db.QueryRow(`SELECT json_extract(payload,'$.batch_id') FROM intents WHERE dedup_key='batch:1'`).
		Scan(&batchID); err != nil {
		t.Fatalf("read digest batch binding: %v", err)
	}
	if batchID != 1 {
		t.Errorf("payload batch_id = %d, want 1", batchID)
	}
	if got := countRows(t, db, `SELECT COUNT(*) FROM deliveries WHERE intent_id='batch:1'`); got != 1 {
		t.Errorf("deliveries = %d, want 1", got)
	}
}

// A delivered subject of the same source is not a cross-source duplicate: the
// gate is source-qualified and the new digest proceeds.
func TestInsertBridgedDigestIgnoresSameSourceAcceptedSubject(t *testing.T) {
	now := time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)
	db := seedBatchBridge(t, now, status.ChangeAdded, nil, nil, 1, 1)
	intent := batchDigestIntent(t, now, "miyinvertor")
	seedBlockingIntent(t, db, now, "old-same", "miyinvertor", "sent", intent.SemanticSubject)
	if !insertTestIntent(t, db, now, intent) {
		t.Fatal("same-source subject suppressed the digest")
	}
	state, blocking := intentStateRow(t, db, "batch:1")
	if state != "pending" || blocking != "" {
		t.Errorf("state/blocking = %q/%q, want pending and none", state, blocking)
	}
}

// An accepted or possibly delivered subject from another source suppresses the
// digest and closes its generation without a cross-source replacement.
func TestInsertBridgedDigestSuppressedByDeliveredForeignSubject(t *testing.T) {
	for _, state := range []string{"sent", "uncertain"} {
		t.Run(state, func(t *testing.T) {
			now := time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)
			db := seedBatchBridge(t, now, status.ChangeAdded, nil, nil, 1, 1)
			intent := batchDigestIntent(t, now, "miyinvertor")
			seedBlockingIntent(t, db, now, "old-foreign", "ranok", state, intent.SemanticSubject)
			if insertTestIntent(t, db, now, intent) {
				t.Fatal("digest was inserted despite an accepted foreign subject")
			}
			if got := countRows(t, db, `SELECT COUNT(*) FROM intents WHERE dedup_key='batch:1'`); got != 0 {
				t.Errorf("suppressed digest rows = %d, want 0", got)
			}
			if got := countRows(t, db, `SELECT COUNT(*) FROM deliveries WHERE intent_id='batch:1'`); got != 0 {
				t.Errorf("suppressed digest deliveries = %d, want 0", got)
			}
			var batchState, reason string
			if err := db.QueryRow(`SELECT state, COALESCE(close_reason,'') FROM change_batches WHERE id=1`).
				Scan(&batchState, &reason); err != nil {
				t.Fatalf("read generation: %v", err)
			}
			if batchState != "closed" || reason != "duplicate_of_previous_source" {
				t.Errorf("generation = %q/%q, want closed/duplicate_of_previous_source", batchState, reason)
			}
		})
	}
}

// A started but unresolved foreign send leaves the digest held behind it; it is
// persisted but never claimed by dispatch until that outcome resolves.
func TestInsertBridgedDigestHeldBehindStartedForeignSend(t *testing.T) {
	now := time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)
	db := seedBatchBridge(t, now, status.ChangeAdded, nil, nil, 1, 1)
	intent := batchDigestIntent(t, now, "miyinvertor")
	seedBlockingIntent(t, db, now, "old-started", "ranok", "sending", intent.SemanticSubject)
	if !insertTestIntent(t, db, now, intent) {
		t.Fatal("digest was not persisted as a held candidate")
	}
	state, blocking := intentStateRow(t, db, "batch:1")
	if state != "held" || blocking != "old-started" {
		t.Errorf("state/blocking = %q/%q, want held/old-started", state, blocking)
	}
	if got := countRows(t, db, `
SELECT COUNT(*) FROM deliveries d JOIN intents i ON i.id=d.intent_id
WHERE i.dedup_key='batch:1' AND d.state='pending' AND i.state='pending'`); got != 0 {
		t.Errorf("held digest is dispatchable = %d rows, want 0", got)
	}
	var batchState string
	if err := db.QueryRow(`SELECT state FROM change_batches WHERE id=1`).Scan(&batchState); err != nil {
		t.Fatalf("read generation: %v", err)
	}
	if batchState != "reserved" {
		t.Errorf("generation state = %q, want reserved until the unwatched held row resolves", batchState)
	}
}

// Batch scope discovery stays on the activated source: a previous source's
// watermark and open generation never seed or gate the active stream.
func TestBatchScopesIgnoreForeignSourceHistory(t *testing.T) {
	now := time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)
	db := seedBatchBridge(t, now, status.ChangeAdded, nil, nil, 1, 1)
	at := now.Format(time.RFC3339)
	execBatchSQL(t, db, `
INSERT INTO scope_watermarks(profile_id,source,region,operator,queue,date_label,
 journal_seq,windows_json,baseline_seq,updated_at)
VALUES ('p1','ranok','mykolaiv','obl','1.1','2026-11-24',1,'[]',0,?)`, at)
	execBatchSQL(t, db, `
INSERT INTO change_batches(profile_id,region,operator,queue,date_label,source,state,
 baseline_seq,baseline_windows,first_edit_at,deadline)
VALUES ('p1','mykolaiv','obl','1.1','2026-11-24','ranok','open',0,'[]',?,?)`, at, at)
	scopes, err := batchScopes(context.Background(), db, alert.Profile{
		ID: "p1", Source: "miyinvertor", Region: "mykolaiv", Operator: "obl", Queue: "1.1",
	})
	if err != nil {
		t.Fatalf("list scopes: %v", err)
	}
	if len(scopes) != 1 || scopes[0].Source != "miyinvertor" || scopes[0].DateLabel != "2026-11-23" {
		t.Fatalf("scopes = %+v, want only the active source's stream", scopes)
	}
}

func intentStateRow(t *testing.T, db *sql.DB, key string) (state, blocking string) {
	t.Helper()
	if err := db.QueryRow(`SELECT state, COALESCE(blocking_intent_id,'') FROM intents WHERE dedup_key=?`, key).
		Scan(&state, &blocking); err != nil {
		t.Fatalf("read intent %s: %v", key, err)
	}
	return state, blocking
}
