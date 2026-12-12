package app

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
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

// Task 4.2: a render error in the real pre-send hook is an error, not a
// suppressed success or a fallback. No partial text, no frozen tail, no
// reservation extension, and the generation stays reserved for a later retry.
func TestPrepareDigestTooLongPropagatesWithNoPartialResultOrTail(t *testing.T) {
	ctx := context.Background()
	early := []model.Interval{prepareInterval("iv-early", batchPrepareEarly, batchPrepareEarly.Add(time.Hour))}
	db := seedBatchPrepareFixture(t, batchPrepareNow, nil, early, status.ChangeAdded, 1, 1)
	insertPrepareSnapshot(t, db, prepareSnapshot{
		id: "snap-own", fetchedAt: batchPrepareNow.Add(-time.Hour), windows: early,
	})
	execBatchSQL(t, db, `UPDATE regions SET name=? WHERE id='mykolaiv'`, strings.Repeat("я", 5000))

	hook := &batchHook{db: db, clock: clock.NewFakeClock(batchPrepareNow), config: alert.Config{}}
	var got delivery.BatchPrepare
	err := store.WithTx(ctx, db, func(tx *sql.Tx) error {
		prepared, prepareErr := hook.Prepare(ctx, tx, delivery.BatchRequest{BatchID: 1, Now: batchPrepareNow})
		got = prepared
		return prepareErr
	})
	if !errors.Is(err, alert.ErrDigestTooLong) {
		t.Fatalf("prepare error = %v, want ErrDigestTooLong", err)
	}
	if got.Text != "" || got.Group != "" || len(got.Tail) != 0 || got.Suppress || got.Reason != "" {
		t.Fatalf("failed prepare = %+v, want a zero result", got)
	}
	assertNoFrozenTail(t, db, "digest-group|1")
	var state string
	var reserved sql.NullInt64
	if err := db.QueryRow(`SELECT state, reserved_seq FROM change_batches WHERE id=1`).Scan(&state, &reserved); err != nil {
		t.Fatalf("read generation: %v", err)
	}
	if state != "reserved" || reserved.Valid {
		t.Fatalf("generation after error = %s/%+v, want reserved with no extension", state, reserved)
	}
	if state, deliveryState := intentDeliveryStates(t, db); state != "processing" || deliveryState != "in_flight" {
		t.Fatalf("attempt states after error = %s/%s, want unchanged", state, deliveryState)
	}
}

// Task 4.2: a tail without its provenance digest cannot be persisted. The
// failure is returned before any part text or tail row is produced.
func TestDigestPrepareFailsClosedWithoutSnapshotDigest(t *testing.T) {
	db := seedBatchPrepareFixture(t, batchPrepareNow, nil, nil, "", 0, 0)
	today := digestTodaySnapshot()
	today.Provenance.Digest = ""
	err := store.WithTx(context.Background(), db, func(tx *sql.Tx) error {
		_, err := (&batchHook{}).digestPrepare(context.Background(), tx, delivery.BatchRequest{
			BatchID: 1, ProfileID: "p1", UserID: 42, ChatID: 42, Now: batchPrepareNow,
		}, digestSnapshotScope(), today, []string{"part one", "part two"})
		return err
	})
	if err == nil || !strings.Contains(err.Error(), "snapshot digest") {
		t.Fatalf("digest prepare error = %v, want the missing provenance failure", err)
	}
	assertNoFrozenTail(t, db, "digest-group|1")
}

// Task 4.4: a continuation part that was already frozen keeps its persisted
// text even if the root digest is retried and re-rendered with different rows.
// The app freezes each part's final text; nothing rewrites an accepted tail.
func TestFrozenDigestTailKeepsItsTextAcrossRetriedRootRender(t *testing.T) {
	ctx := context.Background()
	db := seedBatchPrepareFixture(t, batchPrepareNow, nil, nil, "", 0, 0)
	today := digestTodaySnapshot()
	hook := &batchHook{}
	request := delivery.BatchRequest{
		BatchID: 1, ProfileID: "p1", UserID: 42, ChatID: 42,
		ExpiresAt: batchPrepareNow.Add(2 * time.Hour), Now: batchPrepareNow,
	}
	firstTexts := []string{"frozen part 1", "frozen part 2", "frozen part 3"}
	var first delivery.BatchPrepare
	if err := store.WithTx(ctx, db, func(tx *sql.Tx) error {
		var err error
		first, err = hook.digestPrepare(ctx, tx, request, digestSnapshotScope(), today, firstTexts)
		return err
	}); err != nil {
		t.Fatalf("first digest prepare: %v", err)
	}
	if len(first.Tail) != 2 {
		t.Fatalf("first tail = %d parts, want 2", len(first.Tail))
	}
	if err := store.WithTx(ctx, db, func(tx *sql.Tx) error {
		_, _, err := store.InsertFrozenIntentsTx(ctx, tx, first.Group, first.Tail, nil)
		return err
	}); err != nil {
		t.Fatalf("freeze first tail: %v", err)
	}

	retryTexts := []string{"retried part 1", "retried part 2"}
	var retry delivery.BatchPrepare
	if err := store.WithTx(ctx, db, func(tx *sql.Tx) error {
		var err error
		retry, err = hook.digestPrepare(ctx, tx, request, digestSnapshotScope(), today, retryTexts)
		return err
	}); err != nil {
		t.Fatalf("retried digest prepare: %v", err)
	}
	if retry.Text != retryTexts[0] || len(retry.Tail) != 1 {
		t.Fatalf("retried prepare = %+v, want freshly rendered parts", retry)
	}
	var retriedTail digestTailPayload
	if err := json.Unmarshal([]byte(retry.Tail[0].Payload), &retriedTail); err != nil {
		t.Fatalf("decode retried tail: %v", err)
	}
	if retriedTail.Text != retryTexts[1] {
		t.Fatalf("retried tail text = %q, want %q", retriedTail.Text, retryTexts[1])
	}

	prefix := hexGroupPrefix(first.Group)
	var reinsertDuplicate bool
	if err := store.WithTx(ctx, db, func(tx *sql.Tx) error {
		_, duplicate, err := store.InsertFrozenIntentsTx(ctx, tx, first.Group, retry.Tail, nil)
		reinsertDuplicate = duplicate
		return err
	}); err != nil {
		t.Fatalf("reinsert freshly rendered retry tail: %v", err)
	}
	if !reinsertDuplicate {
		t.Fatal("retry tail was treated as a new frozen set instead of reusing the persisted parts")
	}
	rows, err := db.Query(`SELECT payload FROM intents WHERE dedup_key LIKE ? ORDER BY dedup_key`, prefix+"%")
	if err != nil {
		t.Fatalf("read frozen tail rows: %v", err)
	}
	defer rows.Close()
	var persisted []string
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			t.Fatalf("scan frozen tail: %v", err)
		}
		var payload digestTailPayload
		if err := json.Unmarshal([]byte(raw), &payload); err != nil {
			t.Fatalf("decode frozen tail: %v", err)
		}
		persisted = append(persisted, payload.Text)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate frozen tails: %v", err)
	}
	want := firstTexts[1:]
	if strings.Join(persisted, "|") != strings.Join(want, "|") {
		t.Fatalf("persisted tail text = %v, want the originally frozen %v", persisted, want)
	}
}

// Task 4.4: a frozen continuation part's own retry dispatches its persisted
// text. Even when the root digest is prepared again with different rows, the
// outbox sends the frozen part from its own payload on both the failed and
// the retried attempt; it never re-renders from a later snapshot.
func TestFrozenDigestContinuationRetryDispatchesPersistedText(t *testing.T) {
	ctx := context.Background()
	db := seedBatchPrepareFixture(t, batchPrepareNow, nil, nil, "", 0, 0)
	// The tail inherits the root's scope identity; the reserved root needs a
	// real one for the outbox's send-start freshness check.
	execBatchSQL(t, db, `UPDATE intents SET payload=? WHERE id='intent-1'`, freshnessDigestPayload)
	today := digestTodaySnapshot()
	hook := &batchHook{}
	request := delivery.BatchRequest{
		BatchID: 1, ProfileID: "p1", UserID: 42, ChatID: 42,
		ExpiresAt: batchPrepareNow.Add(2 * time.Hour), Now: batchPrepareNow,
	}
	var prepared delivery.BatchPrepare
	if err := store.WithTx(ctx, db, func(tx *sql.Tx) error {
		var err error
		prepared, err = hook.digestPrepare(ctx, tx, request, digestSnapshotScope(), today,
			[]string{"frozen root", "persisted row 2", "persisted row 3"})
		return err
	}); err != nil {
		t.Fatalf("freeze first digest tail: %v", err)
	}
	if len(prepared.Tail) != 2 {
		t.Fatalf("frozen tail = %d parts, want 2", len(prepared.Tail))
	}
	if err := store.WithTx(ctx, db, func(tx *sql.Tx) error {
		_, _, err := store.InsertFrozenIntentsTx(ctx, tx, prepared.Group, prepared.Tail, nil)
		return err
	}); err != nil {
		t.Fatalf("insert frozen tail: %v", err)
	}
	// A retried root prepare yields different rows. Those rows are never
	// written onto the already frozen continuation part.
	if err := store.WithTx(ctx, db, func(tx *sql.Tx) error {
		_, err := hook.digestPrepare(ctx, tx, request, digestSnapshotScope(), today,
			[]string{"retried root", "re-rendered row 2"})
		return err
	}); err != nil {
		t.Fatalf("retried digest prepare: %v", err)
	}
	// The real outbox inserts a tail only inside the root's terminal
	// transaction; the fixture reserved root must likewise be sent and its
	// delivery released before a continuation part becomes claimable.
	execBatchSQL(t, db, `UPDATE intents SET state='sent' WHERE id='intent-1'`)
	execBatchSQL(t, db, `UPDATE deliveries SET state='sent' WHERE id='delivery-1'`)

	clk := clock.NewFakeClock(batchPrepareNow)
	sender := &retryingBatchSender{}
	outbox, err := delivery.NewOutbox(db, delivery.Options{
		Clock: clk, Sender: sender, Recipients: alwaysRecipient{},
		Digests: digestFreshness{},
		Batch:   &batchHook{db: db, clock: clk, config: alert.Config{}},
		Logger:  slog.New(slog.DiscardHandler),
		Config:  delivery.Config{Location: kyivLocation(), BatchSize: 1},
		Pacer:   immediatePacer{}, Jitter: func() float64 { return 0 },
	})
	if err != nil {
		t.Fatalf("new outbox: %v", err)
	}
	first, err := outbox.ProcessOnce(ctx)
	if err != nil {
		t.Fatalf("first continuation attempt: %v", err)
	}
	if first.Retried != 1 {
		t.Fatalf("first continuation attempt = %+v, want retried", first)
	}
	clk.Advance(time.Hour)
	second, err := outbox.ProcessOnce(ctx)
	if err != nil {
		t.Fatalf("retried continuation attempt: %v", err)
	}
	if second.Sent != 1 {
		t.Fatalf("retried continuation attempt = %+v, want sent", second)
	}
	if sender.count() != 2 {
		t.Fatalf("send attempts = %d, want 2", sender.count())
	}
	for i, text := range []string{sender.text(0), sender.text(1)} {
		if text != "persisted row 2" {
			t.Fatalf("continuation attempt %d text = %q, want the persisted row 2, never a re-render", i+1, text)
		}
	}
}

func assertNoFrozenTail(t *testing.T, db *sql.DB, group string) {
	t.Helper()
	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM intents WHERE dedup_key LIKE ?`, hexGroupPrefix(group)+"%").Scan(&count); err != nil {
		t.Fatalf("count frozen tail rows: %v", err)
	}
	if count != 0 {
		t.Fatalf("frozen tail rows = %d, want none", count)
	}
}

func intentDeliveryStates(t *testing.T, db *sql.DB) (intent, deliveryState string) {
	t.Helper()
	if err := db.QueryRow(`SELECT state FROM intents WHERE id='intent-1'`).Scan(&intent); err != nil {
		t.Fatalf("read intent state: %v", err)
	}
	if err := db.QueryRow(`SELECT state FROM deliveries WHERE id='delivery-1'`).Scan(&deliveryState); err != nil {
		t.Fatalf("read delivery state: %v", err)
	}
	return intent, deliveryState
}
