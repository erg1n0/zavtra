package app

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/clock"
	"energy-mk/internal/delivery"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/schedule/status"
	"energy-mk/internal/store"
)

// The tests in this file cover change tasks 4.1, 4.2 and 5.5 at the
// application layer: the digest pre-send hook reads the previous Kyiv day's
// snapshot through the same source and ordering semantics as the day resolver,
// an oversized digest freezes its ordered tail with the root's identity and
// no batch or subject claim, and the publication FreezeGroup decision is
// exactly the single-part cross-source decision run inside the insertion
// transaction.

type prevSnapshotSeed struct {
	id          string
	source      string
	date        string
	state       string
	stale       bool
	unavailable string
	fetchedAt   time.Time
	publishedAt time.Time // zero: has_published_at=0
	windows     []model.Interval
}

func insertDigestSnapshot(t *testing.T, db *sql.DB, seed prevSnapshotSeed) {
	t.Helper()
	if seed.source == "" {
		seed.source = "miyinvertor"
	}
	if seed.date == "" {
		seed.date = "2026-11-22"
	}
	if seed.state == "" {
		seed.state = string(model.StateScheduled)
	}
	if seed.id == "" {
		seed.id = "prev-" + seed.source + "-" + seed.fetchedAt.Format("150405")
	}
	var published any
	hasPublished := 0
	if !seed.publishedAt.IsZero() {
		published = seed.publishedAt.UTC().Format(time.RFC3339)
		hasPublished = 1
	}
	unavailable := seed.unavailable
	stale := 0
	if seed.stale {
		stale = 1
	}
	execBatchSQL(t, db, `INSERT INTO snapshots(id,source_id,region_id,operator_id,queue_key,date_label,
 publication_state,fetched_at,published_at,has_published_at,first_observed_at,payload_version,canonical_digest,
 offset_mismatch,stale,unavailable_reason)
VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		seed.id, seed.source, "mykolaiv", "obl", "1.1", seed.date, seed.state,
		seed.fetchedAt.UTC().Format(time.RFC3339), published, hasPublished,
		seed.fetchedAt.UTC().Format(time.RFC3339), "1", "digest-"+seed.id, 0, stale, unavailable)
	for _, interval := range seed.windows {
		execBatchSQL(t, db, `INSERT INTO intervals(snapshot_id,interval_id,queue_key,date_label,start_utc,end_utc,certainty)
VALUES (?,?,?,?,?,?,?)`,
			seed.id, interval.ID, "1.1", interval.DateLabel,
			interval.Start.UTC().Format(time.RFC3339), interval.End.UTC().Format(time.RFC3339),
			string(interval.Certainty))
	}
}

func digestSnapshotScope() store.BatchScope {
	return store.BatchScope{
		ProfileID: "p1",
		Source:    "miyinvertor",
		Region:    "mykolaiv",
		Operator:  "obl",
		Queue:     "1.1",
		DateLabel: "2026-11-23",
	}
}

func openDigestScopeDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "digest-previous.db"))
	if err != nil {
		t.Fatalf("open test database: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	seedProfileIntentCatalog(t, db)
	return db
}

func readPreviousDay(t *testing.T, db *sql.DB, today model.Snapshot) (*model.Snapshot, error) {
	t.Helper()
	var got *model.Snapshot
	err := store.WithTx(context.Background(), db, func(tx *sql.Tx) error {
		previous, err := PreviousDayDigestSnapshot(context.Background(), tx, digestSnapshotScope(), today)
		got = previous
		return err
	})
	return got, err
}

func digestTodaySnapshot() model.Snapshot {
	return model.Snapshot{
		ID:        "snap-today",
		Source:    "miyinvertor",
		Region:    "mykolaiv",
		Operator:  "obl",
		Queue:     "1.1",
		DateLabel: "2026-11-23",
		State:     model.StateScheduled,
		Provenance: model.Provenance{
			Source:    "miyinvertor",
			FetchedAt: batchPrepareNow.Add(-time.Hour),
			Digest:    "digest-today",
		},
	}
}

// TestPreviousDayDigestSnapshotOrdersByLatestForSemantics pins task 4.1's
// date-and-ordering contract: fetched_at, then published_at, then row identity.
func TestPreviousDayDigestSnapshotOrdersByLatestForSemantics(t *testing.T) {
	cases := []struct {
		name   string
		seeds  []prevSnapshotSeed
		wantID string
	}{
		{
			name: "newest fetch wins",
			seeds: []prevSnapshotSeed{
				{id: "prev-older", fetchedAt: batchPrepareNow.Add(-2 * time.Hour)},
				{id: "prev-newer", fetchedAt: batchPrepareNow.Add(-time.Hour)},
			},
			wantID: "prev-newer",
		},
		{
			name: "published_at breaks a fetch tie",
			seeds: []prevSnapshotSeed{
				{id: "prev-unpublished", fetchedAt: batchPrepareNow.Add(-time.Hour), publishedAt: batchPrepareNow.Add(-2 * time.Hour)},
				{id: "prev-published", fetchedAt: batchPrepareNow.Add(-time.Hour), publishedAt: batchPrepareNow.Add(-time.Minute)},
			},
			wantID: "prev-published",
		},
		{
			name: "row identity breaks a full tie",
			seeds: []prevSnapshotSeed{
				{id: "prev-a", fetchedAt: batchPrepareNow.Add(-time.Hour)},
				{id: "prev-b", fetchedAt: batchPrepareNow.Add(-time.Hour)},
			},
			wantID: "prev-b",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db := openDigestScopeDB(t)
			for _, seed := range tc.seeds {
				insertDigestSnapshot(t, db, seed)
			}
			got, err := readPreviousDay(t, db, digestTodaySnapshot())
			if err != nil {
				t.Fatalf("read previous day: %v", err)
			}
			if got == nil {
				t.Fatal("previous day = nil, want the latest previous-day snapshot")
			}
			if got.ID != tc.wantID {
				t.Fatalf("previous day id = %q, want %q", got.ID, tc.wantID)
			}
			if got.Source != "miyinvertor" || got.DateLabel != "2026-11-22" {
				t.Fatalf("previous day identity = %s/%s, want the batch scope's own previous day", got.Source, got.DateLabel)
			}
		})
	}
}

// A previous-day snapshot of another source is never read, even when it is
// fresher than the batch source's own row: the read binds source_id to the
// today snapshot's explicit source, not to the activation projection.
func TestPreviousDayDigestSnapshotUsesExplicitBatchSource(t *testing.T) {
	db := openDigestScopeDB(t)
	insertDigestSnapshot(t, db, prevSnapshotSeed{
		id: "prev-foreign", source: "other", fetchedAt: batchPrepareNow.Add(-time.Minute),
	})
	insertDigestSnapshot(t, db, prevSnapshotSeed{
		id: "prev-own", fetchedAt: batchPrepareNow.Add(-time.Hour),
	})
	got, err := readPreviousDay(t, db, digestTodaySnapshot())
	if err != nil {
		t.Fatalf("read previous day: %v", err)
	}
	if got == nil || got.ID != "prev-own" {
		t.Fatalf("previous day = %+v, want the batch source's own previous day", got)
	}
}

// A missing, stale, unpublished, unknown, or otherwise unusable previous day
// returns nil without error, so the digest contributes no crossing interval
// and no previous-day coverage.
func TestPreviousDayDigestSnapshotUnusablePreviousDayIsNil(t *testing.T) {
	cases := []struct {
		name string
		seed prevSnapshotSeed
	}{
		{name: "stale", seed: prevSnapshotSeed{fetchedAt: batchPrepareNow.Add(-time.Hour), stale: true}},
		{name: "unpublished", seed: prevSnapshotSeed{fetchedAt: batchPrepareNow.Add(-time.Hour), state: string(model.StateUnpublished)}},
		{name: "unknown", seed: prevSnapshotSeed{fetchedAt: batchPrepareNow.Add(-time.Hour), state: string(model.StateUnknown)}},
		{name: "unavailable", seed: prevSnapshotSeed{fetchedAt: batchPrepareNow.Add(-time.Hour), unavailable: "incompatible"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db := openDigestScopeDB(t)
			insertDigestSnapshot(t, db, tc.seed)
			got, err := readPreviousDay(t, db, digestTodaySnapshot())
			if err != nil {
				t.Fatalf("read previous day: %v", err)
			}
			if got != nil {
				t.Fatalf("previous day = %+v, want nil for an unusable row", got)
			}
		})
	}
	t.Run("missing row", func(t *testing.T) {
		db := openDigestScopeDB(t)
		got, err := readPreviousDay(t, db, digestTodaySnapshot())
		if err != nil {
			t.Fatalf("read previous day: %v", err)
		}
		if got != nil {
			t.Fatalf("previous day = %+v, want nil without a row", got)
		}
	})
}

// A failed previous-day read is propagated, never replaced by a nil view.
func TestPreviousDayDigestSnapshotPropagatesReadFailure(t *testing.T) {
	db := openDigestScopeDB(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := store.WithTx(ctx, db, func(tx *sql.Tx) error {
		_, err := PreviousDayDigestSnapshot(ctx, tx, digestSnapshotScope(), digestTodaySnapshot())
		return err
	})
	if err == nil || errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("read previous day error = %v, want a propagated failure", err)
	}
}

// Task 4.5 at the real hook: a still-active previous-day crossing interval is
// rendered from the selected previous-day snapshot, and without one the digest
// invents no crossing row.
func TestBatchPrepareRendersCrossingRowFromSelectedPreviousDay(t *testing.T) {
	crossing := model.Interval{
		ID:        "iv-crossing",
		Queue:     "1.1",
		DateLabel: "2026-11-22",
		Start:     time.Date(2026, 11, 22, 21, 0, 0, 0, time.UTC),
		End:       time.Date(2026, 11, 23, 12, 30, 0, 0, time.UTC),
		Certainty: model.CertaintyDefinite,
	}
	today := []model.Interval{prepareInterval("iv-early", batchPrepareEarly, batchPrepareEarly.Add(time.Hour))}

	withDB := seedBatchPrepareFixture(t, batchPrepareNow, nil, today, status.ChangeAdded, 1, 1)
	insertDigestSnapshot(t, withDB, prevSnapshotSeed{
		id: "today-early", date: "2026-11-23", fetchedAt: batchPrepareNow, windows: today,
	})
	insertDigestSnapshot(t, withDB, prevSnapshotSeed{
		id: "prev-crossing", fetchedAt: batchPrepareNow.Add(-30 * time.Minute), windows: []model.Interval{crossing},
	})
	with := runBatchPrepare(t, withDB, batchPrepareNow)
	if with.Suppress || with.Text == "" {
		t.Fatalf("prepare with previous day suppressed: %+v", with)
	}
	if !strings.Contains(with.Text, "14:30") {
		t.Fatalf("digest with previous day lost the crossing row's remaining end: %q", with.Text)
	}
	if with.Tail != nil || with.Group != "" {
		t.Fatalf("single-part digest froze a tail: group=%q tail=%d", with.Group, len(with.Tail))
	}

	withoutDB := seedBatchPrepareFixture(t, batchPrepareNow, nil, today, status.ChangeAdded, 1, 1)
	insertDigestSnapshot(t, withoutDB, prevSnapshotSeed{
		id: "today-early", date: "2026-11-23", fetchedAt: batchPrepareNow, windows: today,
	})
	without := runBatchPrepare(t, withoutDB, batchPrepareNow)
	if without.Suppress || without.Text == "" {
		t.Fatalf("prepare without previous day suppressed: %+v", without)
	}
	if strings.Contains(without.Text, "14:30") {
		t.Fatalf("digest without previous day invented a crossing row: %q", without.Text)
	}
}

// A one-part digest keeps today's path: text returned, nothing frozen.
func TestDigestPrepareSinglePartKeepsTextOnly(t *testing.T) {
	db := seedBatchPrepareFixture(t, batchPrepareNow, nil,
		[]model.Interval{prepareInterval("iv-early", batchPrepareEarly, batchPrepareEarly.Add(time.Hour))},
		status.ChangeAdded, 1, 1)
	hook := &batchHook{}
	var got delivery.BatchPrepare
	err := store.WithTx(context.Background(), db, func(tx *sql.Tx) error {
		prepare, err := hook.digestPrepare(context.Background(), tx, delivery.BatchRequest{
			BatchID: 1, ProfileID: "p1", UserID: 42, ChatID: 42,
			ExpiresAt: batchPrepareNow.Add(2 * time.Hour), Now: batchPrepareNow,
		}, digestSnapshotScope(), digestTodaySnapshot(), []string{"whole digest"})
		got = prepare
		return err
	})
	if err != nil {
		t.Fatalf("digest prepare: %v", err)
	}
	if got.Text != "whole digest" || got.Tail != nil || got.Group != "" {
		t.Fatalf("one-part digest = %+v, want text only with no frozen tail", got)
	}
}

type digestTailPayload struct {
	alert.Payload
	RequiresFreshSchedule bool   `json:"requires_fresh_schedule"`
	Quiet                 string `json:"quiet"`
	FrozenRoot            string `json:"frozen_root"`
}

// Task 4.2/4.6: parts 2..N become the ordered frozen continuation rows of
// digest-group|<generationID>, each carrying the bridged payload with its own
// final text, the today snapshot digest, the root intent binding, the root's
// expiry, and neither a batch binding nor a subject claim.
func TestDigestPrepareFreezesOrderedTailParts(t *testing.T) {
	db := seedBatchPrepareFixture(t, batchPrepareNow, nil,
		[]model.Interval{prepareInterval("iv-early", batchPrepareEarly, batchPrepareEarly.Add(time.Hour))},
		status.ChangeAdded, 1, 1)
	expiresAt := batchPrepareNow.Add(2 * time.Hour)
	hook := &batchHook{}
	var got delivery.BatchPrepare
	err := store.WithTx(context.Background(), db, func(tx *sql.Tx) error {
		prepare, err := hook.digestPrepare(context.Background(), tx, delivery.BatchRequest{
			BatchID: 1, ProfileID: "p1", UserID: 42, ChatID: 42, ExpiresAt: expiresAt, Now: batchPrepareNow,
		}, digestSnapshotScope(), digestTodaySnapshot(),
			[]string{"part one", "part two", "part three"})
		got = prepare
		return err
	})
	if err != nil {
		t.Fatalf("digest prepare: %v", err)
	}
	if got.Text != "part one" {
		t.Fatalf("text = %q, want the first part unchanged", got.Text)
	}
	if got.Group != "digest-group|1" {
		t.Fatalf("group = %q, want digest-group|1", got.Group)
	}
	if len(got.Tail) != 2 {
		t.Fatalf("tail parts = %d, want 2", len(got.Tail))
	}
	for index, row := range got.Tail {
		if row.Kind != string(alert.KindDigest) {
			t.Errorf("tail %d kind = %q, want digest", index, row.Kind)
		}
		if row.ChatID != 42 || row.UserID != 42 || row.ProfileID != "p1" || row.SourceID != "miyinvertor" {
			t.Errorf("tail %d identity = %d/%d/%s/%s, want the request's own", index, row.ChatID, row.UserID, row.ProfileID, row.SourceID)
		}
		if row.ExpiresAt != formatTime(expiresAt) {
			t.Errorf("tail %d expiry = %q, want the request expiry %q", index, row.ExpiresAt, formatTime(expiresAt))
		}
		if row.NotBefore != formatTime(batchPrepareNow.UTC()) || row.CreatedAt != formatTime(batchPrepareNow.UTC()) {
			t.Errorf("tail %d timing = %q/%q, want the attempt instant", index, row.NotBefore, row.CreatedAt)
		}
		var payload digestTailPayload
		if err := json.Unmarshal([]byte(row.Payload), &payload); err != nil {
			t.Fatalf("decode tail %d payload: %v", index, err)
		}
		if payload.FrozenRoot != "intent-1" {
			t.Errorf("tail %d frozen root = %q, want the root intent id", index, payload.FrozenRoot)
		}
		if !payload.RequiresFreshSchedule || payload.Quiet != string(delivery.QuietSuppress) {
			t.Errorf("tail %d flags = fresh=%v quiet=%q, want fresh and suppressed", index, payload.RequiresFreshSchedule, payload.Quiet)
		}
		if payload.SnapshotDigest != "digest-today" {
			t.Errorf("tail %d snapshot digest = %q, want the today snapshot's", index, payload.SnapshotDigest)
		}
		if payload.Text != []string{"part two", "part three"}[index] {
			t.Errorf("tail %d text = %q, want its own final part text", index, payload.Text)
		}
		var generic map[string]any
		if err := json.Unmarshal([]byte(row.Payload), &generic); err != nil {
			t.Fatalf("decode tail %d payload: %v", index, err)
		}
		if _, ok := generic["batch_id"]; ok {
			t.Errorf("tail %d payload carries a batch binding", index)
		}
		if generic["semantic_subject"] != nil {
			t.Errorf("tail %d payload carries a subject claim", index)
		}
	}
}

// Without an explicit request expiry the tail inherits the root intent's.
func TestDigestPrepareTailInheritsRootExpiry(t *testing.T) {
	db := seedBatchPrepareFixture(t, batchPrepareNow, nil,
		[]model.Interval{prepareInterval("iv-early", batchPrepareEarly, batchPrepareEarly.Add(time.Hour))},
		status.ChangeAdded, 1, 1)
	hook := &batchHook{}
	var got delivery.BatchPrepare
	err := store.WithTx(context.Background(), db, func(tx *sql.Tx) error {
		prepare, err := hook.digestPrepare(context.Background(), tx, delivery.BatchRequest{
			BatchID: 1, ProfileID: "p1", UserID: 42, ChatID: 42, Now: batchPrepareNow,
		}, digestSnapshotScope(), digestTodaySnapshot(), []string{"part one", "part two"})
		got = prepare
		return err
	})
	if err != nil {
		t.Fatalf("digest prepare: %v", err)
	}
	if len(got.Tail) != 1 || got.Tail[0].ExpiresAt != formatTime(batchPrepareNow) {
		t.Fatalf("tail expiry = %v, want the root intent's expires_at %q", got.Tail, formatTime(batchPrepareNow))
	}
}

// A missing root intent fails closed: no text, no tail, and an error.
func TestDigestPrepareFailsClosedWithoutRootIntent(t *testing.T) {
	db := openDigestScopeDB(t)
	hook := &batchHook{}
	err := store.WithTx(context.Background(), db, func(tx *sql.Tx) error {
		_, err := hook.digestPrepare(context.Background(), tx, delivery.BatchRequest{
			BatchID: 7, ProfileID: "p1", UserID: 42, ChatID: 42, Now: batchPrepareNow,
		}, digestSnapshotScope(), digestTodaySnapshot(), []string{"part one", "part two"})
		return err
	})
	if err == nil || !strings.Contains(err.Error(), "digest root intent") {
		t.Fatalf("digest prepare error = %v, want the missing root intent failure", err)
	}
}

// Task 5.5: the publication freeze decision is the single-part cross-source
// decision run inside the insertion transaction.

const freezeGroupKey = "tompub-group|p1|miyinvertor|2026-11-24"

func freezePublicationPart(t *testing.T, digest string) alert.Intent {
	t.Helper()
	payload := alert.Payload{
		Kind:           alert.KindTomorrowPublication,
		ProfileID:      "p1",
		Queue:          "1.1",
		Region:         "mykolaiv",
		Operator:       "obl",
		Source:         "miyinvertor",
		DateLabel:      "2026-11-24",
		SnapshotDigest: digest,
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("encode publication payload: %v", err)
	}
	return alert.Intent{
		DedupKey:  "tompub|p1|miyinvertor|2026-11-24",
		UserID:    42,
		ProfileID: "p1",
		Kind:      alert.KindTomorrowPublication,
		Payload:   raw,
		Source:    "miyinvertor",
		NotBefore: batchPrepareNow,
		ExpiresAt: batchPrepareNow.Add(time.Hour),
		CreatedAt: batchPrepareNow,
	}
}

func newFreezeIntents(t *testing.T, db *sql.DB) *alertIntents {
	t.Helper()
	return &alertIntents{db: db, clock: clock.NewFakeClock(batchPrepareNow)}
}

func seedFreezeProfile(t *testing.T, db *sql.DB, active, notifications int) {
	t.Helper()
	at := batchPrepareNow.Format(time.RFC3339)
	execBatchSQL(t, db, `INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (42,42,?,?)`, at, at)
	execBatchSQL(t, db, `INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,active,notifications_enabled,created_at,updated_at)
VALUES ('p1',42,'mykolaiv','obl','1.1',?,?,?,?)`, active, notifications, at, at)
	execBatchSQL(t, db, `INSERT INTO source_activation(id,source_id,activated_at,epoch) VALUES (1,'miyinvertor','now',1)`)
}

func insertFreezeBlocker(t *testing.T, db *sql.DB, id, source, state, subject string) {
	t.Helper()
	at := batchPrepareNow.Format(time.RFC3339)
	execBatchSQL(t, db, `INSERT INTO intents(id,dedup_key,user_id,profile_id,kind,payload,payload_hash,state,
 not_before,expires_at,created_at,updated_at,source_id,source_epoch,semantic_subject)
VALUES (?, 'blocker-'||?, 42, 'p1', 'tomorrow_publication', '{}', 'hash', ?, ?, ?, ?, ?, ?, 1, ?)`,
		id, id, state, at, at, at, at, source, subject)
}

func countFreezeRows(t *testing.T, db *sql.DB, group string) (intents, deliveries int) {
	t.Helper()
	prefix := hexGroupPrefix(group)
	if err := db.QueryRow(`SELECT COUNT(*) FROM intents WHERE dedup_key LIKE ?`, prefix+"%").Scan(&intents); err != nil {
		t.Fatalf("count frozen intents: %v", err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM deliveries d JOIN intents i ON i.id=d.intent_id WHERE i.dedup_key LIKE ?`, prefix+"%").Scan(&deliveries); err != nil {
		t.Fatalf("count frozen deliveries: %v", err)
	}
	return intents, deliveries
}

func hexGroupPrefix(group string) string {
	const hexDigits = "0123456789abcdef"
	encoded := make([]byte, 0, len(group)*2)
	for i := range len(group) {
		encoded = append(encoded, hexDigits[group[i]>>4], hexDigits[group[i]&0x0f])
	}
	return "frozen:" + string(encoded) + ":"
}

// A new group inserts every part pending with the bridged payload, the shared
// source-neutral subject, and the activation epoch; re-freezing the same group
// or meeting a reserved legacy key is a duplicate and never changes rows.
func TestFreezeGroupInsertsAndDeduplicates(t *testing.T) {
	db := openDigestScopeDB(t)
	seedFreezeProfile(t, db, 1, 1)
	store := newFreezeIntents(t, db)
	parts := []alert.Intent{
		freezePublicationPart(t, "digest-1"),
		freezePublicationPart(t, "digest-2"),
	}
	outcome, err := store.FreezeGroup(context.Background(), freezeGroupKey, parts)
	if err != nil {
		t.Fatalf("freeze group: %v", err)
	}
	if outcome != alert.FreezeInserted {
		t.Fatalf("outcome = %v, want inserted", outcome)
	}
	subject, err := alert.EventSubject(alert.KindTomorrowPublication, alert.Payload{
		Region: "mykolaiv", Operator: "obl", Queue: "1.1", DateLabel: "2026-11-24",
	})
	if err != nil {
		t.Fatalf("derive subject: %v", err)
	}
	intents, deliveries := countFreezeRows(t, db, freezeGroupKey)
	if intents != 2 || deliveries != 2 {
		t.Fatalf("frozen rows = %d intents/%d deliveries, want 2/2", intents, deliveries)
	}
	rows, err := db.Query(`SELECT kind, state, source_id, source_epoch, semantic_subject, payload
FROM intents WHERE dedup_key LIKE ? ORDER BY dedup_key`, hexGroupPrefix(freezeGroupKey)+"%")
	if err != nil {
		t.Fatalf("read frozen intents: %v", err)
	}
	defer rows.Close()
	index := 0
	for rows.Next() {
		var kind, state, source, subjectOut, payload string
		var epoch int64
		if err := rows.Scan(&kind, &state, &source, &epoch, &subjectOut, &payload); err != nil {
			t.Fatalf("scan frozen intent: %v", err)
		}
		if kind != string(alert.KindTomorrowPublication) || state != "pending" || source != "miyinvertor" || epoch != 1 {
			t.Fatalf("part %d = %s/%s/%s/%d, want tomorrow_publication/pending/miyinvertor/1", index, kind, state, source, epoch)
		}
		if subjectOut != subject {
			t.Fatalf("part %d subject = %q, want %q", index, subjectOut, subject)
		}
		var bridged digestTailPayload
		if err := json.Unmarshal([]byte(payload), &bridged); err != nil {
			t.Fatalf("decode part %d payload: %v", index, err)
		}
		if !bridged.RequiresFreshSchedule || bridged.Quiet != string(delivery.QuietSuppress) {
			t.Fatalf("part %d flags = fresh=%v quiet=%q, want fresh and suppressed", index, bridged.RequiresFreshSchedule, bridged.Quiet)
		}
		if bridged.SnapshotDigest != []string{"digest-1", "digest-2"}[index] {
			t.Fatalf("part %d digest = %q, want its own payload digest", index, bridged.SnapshotDigest)
		}
		index++
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate frozen intents: %v", err)
	}

	outcome, err = store.FreezeGroup(context.Background(), freezeGroupKey, parts)
	if err != nil {
		t.Fatalf("re-freeze group: %v", err)
	}
	if outcome != alert.FreezeDuplicate {
		t.Fatalf("re-freeze outcome = %v, want duplicate", outcome)
	}
	if intents, deliveries = countFreezeRows(t, db, freezeGroupKey); intents != 2 || deliveries != 2 {
		t.Fatalf("re-freeze changed rows to %d/%d", intents, deliveries)
	}
}

// A reserved legacy tompub| key makes the whole group a duplicate.
func TestFreezeGroupDuplicateOnReservedLegacyKey(t *testing.T) {
	db := openDigestScopeDB(t)
	seedFreezeProfile(t, db, 1, 1)
	insertFreezeBlocker(t, db, "legacy-1", "miyinvertor", "pending", "")
	execBatchSQL(t, db, `UPDATE intents SET dedup_key='tompub|p1|miyinvertor|2026-11-24' WHERE id='legacy-1'`)
	outcome, err := newFreezeIntents(t, db).FreezeGroup(context.Background(), freezeGroupKey,
		[]alert.Intent{freezePublicationPart(t, "digest-1")})
	if err != nil {
		t.Fatalf("freeze group: %v", err)
	}
	if outcome != alert.FreezeDuplicate {
		t.Fatalf("outcome = %v, want duplicate", outcome)
	}
	if intents, _ := countFreezeRows(t, db, freezeGroupKey); intents != 0 {
		t.Fatalf("legacy reservation inserted %d group rows", intents)
	}
}

// A sent or possibly delivered subject from another source suppresses the
// whole set; a started but unresolved foreign send holds every part behind it.
func TestFreezeGroupCrossSourceDecision(t *testing.T) {
	subject, err := alert.EventSubject(alert.KindTomorrowPublication, alert.Payload{
		Region: "mykolaiv", Operator: "obl", Queue: "1.1", DateLabel: "2026-11-24",
	})
	if err != nil {
		t.Fatalf("derive subject: %v", err)
	}
	cases := []struct {
		name       string
		blockerID  string
		blockerSrc string
		blockerSt  string
		want       alert.FreezeOutcome
		wantState  string
	}{
		{name: "delivered suppresses", blockerID: "foreign-sent", blockerSrc: "other", blockerSt: "sent", want: alert.FreezeSuppressed, wantState: ""},
		{name: "uncertain suppresses", blockerID: "foreign-uncertain", blockerSrc: "other", blockerSt: "uncertain", want: alert.FreezeSuppressed, wantState: ""},
		{name: "sending holds", blockerID: "foreign-sending", blockerSrc: "other", blockerSt: "sending", want: alert.FreezeHeld, wantState: "held"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db := openDigestScopeDB(t)
			seedFreezeProfile(t, db, 1, 1)
			insertFreezeBlocker(t, db, tc.blockerID, tc.blockerSrc, tc.blockerSt, subject)
			store := newFreezeIntents(t, db)
			outcome, err := store.FreezeGroup(context.Background(), freezeGroupKey,
				[]alert.Intent{freezePublicationPart(t, "digest-1"), freezePublicationPart(t, "digest-2")})
			if err != nil {
				t.Fatalf("freeze group: %v", err)
			}
			if outcome != tc.want {
				t.Fatalf("outcome = %v, want %v", outcome, tc.want)
			}
			intents, deliveries := countFreezeRows(t, db, freezeGroupKey)
			if tc.wantState == "" {
				if intents != 0 || deliveries != 0 {
					t.Fatalf("suppressed freeze inserted %d/%d rows", intents, deliveries)
				}
				return
			}
			if intents != 2 || deliveries != 2 {
				t.Fatalf("held freeze inserted %d/%d rows, want every part", intents, deliveries)
			}
			var state, blocking string
			if err := db.QueryRow(`SELECT i.state, COALESCE(i.blocking_intent_id,'')
FROM intents i WHERE i.dedup_key LIKE ? ORDER BY i.dedup_key LIMIT 1`, hexGroupPrefix(freezeGroupKey)+"%").
				Scan(&state, &blocking); err != nil {
				t.Fatalf("read held part: %v", err)
			}
			if state != tc.wantState || blocking != tc.blockerID {
				t.Fatalf("part state = %s behind %q, want held behind %q", state, blocking, tc.blockerID)
			}
		})
	}
}

// The gate is source-qualified: a delivered subject of the freeze's own source
// is not a cross-source duplicate, so the group proceeds.
func TestFreezeGroupIgnoresSameSourceDeliveredSubject(t *testing.T) {
	db := openDigestScopeDB(t)
	seedFreezeProfile(t, db, 1, 1)
	subject, err := alert.EventSubject(alert.KindTomorrowPublication, alert.Payload{
		Region: "mykolaiv", Operator: "obl", Queue: "1.1", DateLabel: "2026-11-24",
	})
	if err != nil {
		t.Fatalf("derive subject: %v", err)
	}
	insertFreezeBlocker(t, db, "own-sent", "miyinvertor", "sent", subject)
	outcome, err := newFreezeIntents(t, db).FreezeGroup(context.Background(), freezeGroupKey,
		[]alert.Intent{freezePublicationPart(t, "digest-1")})
	if err != nil {
		t.Fatalf("freeze group: %v", err)
	}
	if outcome != alert.FreezeInserted {
		t.Fatalf("outcome = %v, want inserted", outcome)
	}
}

// Malformed groups fail closed before any write.
func TestFreezeGroupValidationFailsClosed(t *testing.T) {
	db := openDigestScopeDB(t)
	seedFreezeProfile(t, db, 1, 1)
	store := newFreezeIntents(t, db)
	noDigest := freezePublicationPart(t, "")
	noDigest.Payload = []byte(`{"kind":"tomorrow_publication","profile_id":"p1","region":"mykolaiv","operator":"obl","queue":"1.1","source":"miyinvertor","date_label":"2026-11-24"}`)
	wrongKind := freezePublicationPart(t, "digest-1")
	wrongKind.Kind = alert.KindDigest
	otherDay := freezePublicationPart(t, "digest-2")
	otherDay.Payload = []byte(`{"kind":"tomorrow_publication","profile_id":"p1","region":"mykolaiv","operator":"obl","queue":"1.1","source":"miyinvertor","date_label":"2026-11-25","snapshot_digest":"digest-2"}`)
	cases := []struct {
		name  string
		group string
		parts []alert.Intent
	}{
		{name: "empty group", group: "", parts: []alert.Intent{freezePublicationPart(t, "digest-1")}},
		{name: "no parts", group: freezeGroupKey, parts: nil},
		{name: "wrong kind", group: freezeGroupKey, parts: []alert.Intent{wrongKind}},
		{name: "missing digest", group: freezeGroupKey, parts: []alert.Intent{noDigest}},
		{name: "subject mismatch", group: freezeGroupKey, parts: []alert.Intent{freezePublicationPart(t, "digest-1"), otherDay}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			outcome, err := store.FreezeGroup(context.Background(), tc.group, tc.parts)
			if err == nil {
				t.Fatalf("freeze outcome = %v, want an error", outcome)
			}
			if intents, _ := countFreezeRows(t, db, freezeGroupKey); intents != 0 {
				t.Fatalf("failed freeze inserted %d rows", intents)
			}
		})
	}
}

// The guard runs inside the insertion transaction: a profile that no longer
// matches the frozen group's recipient fails the whole insertion.
func TestFreezeGroupGuardRejectsMismatchedProfile(t *testing.T) {
	db := openDigestScopeDB(t)
	seedFreezeProfile(t, db, 0, 1)
	outcome, err := newFreezeIntents(t, db).FreezeGroup(context.Background(), freezeGroupKey,
		[]alert.Intent{freezePublicationPart(t, "digest-1")})
	if err == nil {
		t.Fatalf("freeze outcome = %v, want the guard's error", outcome)
	}
	if intents, _ := countFreezeRows(t, db, freezeGroupKey); intents != 0 {
		t.Fatalf("guarded-out freeze inserted %d rows", intents)
	}
}
