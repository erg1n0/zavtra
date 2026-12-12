package delivery

import (
	"context"
	"database/sql"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/store"
)

// Every held part of a frozen group shares the blocking intent id, so the
// blocker's terminal outcome resolves the whole set at once: an accepted or
// uncertain old send skips all parts, a provably unsent one releases all parts.
func TestResolveHeldIntentsSettlesWholeFrozenSet(t *testing.T) {
	ctx := context.Background()
	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "isolated.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.ExecContext(ctx, `INSERT INTO users(id,chat_id,created_at,updated_at) VALUES(1,2,'now','now')`); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 5, 18, 0, 0, 0, time.UTC)
	o := &Outbox{db: db, clock: clock.NewFakeClock(now), log: slog.New(slog.DiscardHandler)}
	cases := []struct {
		outcome string
		want    string
	}{
		{outcome: "sent", want: "skipped"},
		{outcome: "uncertain", want: "skipped"},
		{outcome: "cancelled", want: "pending"},
		{outcome: "failed", want: "pending"},
		{outcome: "blocked", want: "pending"},
		{outcome: "expired", want: "pending"},
		{outcome: "skipped", want: "pending"},
	}
	for _, tc := range cases {
		t.Run(tc.outcome, func(t *testing.T) {
			blocker := "blocker-" + tc.outcome
			group := "tompub-group|held-" + tc.outcome
			var parts []store.FrozenIntent
			for index := range 3 {
				parts = append(parts, store.FrozenIntent{
					IntentID:   blocker + "-" + string(rune('a'+index)) + "-i",
					DeliveryID: blocker + "-" + string(rune('a'+index)) + "-d",
					UserID:     1, ChatID: 2, Kind: "tomorrow_publication", Payload: `{"text":"part"}`,
					NotBefore: "now", ExpiresAt: "later", CreatedAt: "now",
				})
			}
			_, err := store.InsertFrozenIntentsDecided(ctx, db, group, parts,
				func(context.Context, *sql.Tx) (store.FrozenSetState, error) {
					return store.FrozenSetState{State: "held", BlockingIntentID: blocker}, nil
				}, nil)
			if err != nil {
				t.Fatal(err)
			}
			if err := o.withTx(ctx, func(tx *sql.Tx) error {
				_, err := o.resolveHeldIntents(ctx, tx, blocker, tc.outcome)
				return err
			}); err != nil {
				t.Fatalf("resolve held set: %v", err)
			}
			for _, part := range parts {
				var state string
				if err := db.QueryRowContext(ctx, `SELECT state FROM intents WHERE id=?`, part.IntentID).Scan(&state); err != nil {
					t.Fatal(err)
				}
				if state != tc.want {
					t.Fatalf("part %s state = %q, want %q", part.IntentID, state, tc.want)
				}
				var delivery string
				if err := db.QueryRowContext(ctx, `SELECT state FROM deliveries WHERE id=?`, part.DeliveryID).Scan(&delivery); err != nil {
					t.Fatal(err)
				}
				if tc.want == "skipped" && delivery != "skipped" {
					t.Fatalf("skipped part delivery = %q", delivery)
				}
			}
		})
	}
}

// A cut-over cancels held work from the previous source rather than releasing
// it into the dispatchable queue.
func TestActivationCutoverCancelsStaleHeldFrozenSet(t *testing.T) {
	ctx := context.Background()
	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "isolated.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.ExecContext(ctx, `INSERT INTO users(id,chat_id,created_at,updated_at) VALUES(1,2,'now','now')`); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 5, 18, 0, 0, 0, time.UTC)
	o := &Outbox{db: db, clock: clock.NewFakeClock(now), log: slog.New(slog.DiscardHandler)}
	blocker := "cutover-blocker"
	if _, _, err := store.InsertFrozenIntents(ctx, db, "cutover-blocker", []store.FrozenIntent{{
		IntentID: blocker, DeliveryID: "cutover-blocker-d", UserID: 1, ChatID: 2,
		Kind: "tomorrow_publication", Payload: `{"text":"blocker"}`, SourceID: "old",
		NotBefore: "now", ExpiresAt: "later", CreatedAt: "now",
	}}, nil); err != nil {
		t.Fatal(err)
	}
	parts := []store.FrozenIntent{
		{IntentID: "cutover-a-i", DeliveryID: "cutover-a-d", UserID: 1, ChatID: 2,
			Kind: "tomorrow_publication", Payload: `{"text":"a"}`, SourceID: "old",
			NotBefore: "now", ExpiresAt: "later", CreatedAt: "now"},
		{IntentID: "cutover-b-i", DeliveryID: "cutover-b-d", UserID: 1, ChatID: 2,
			Kind: "tomorrow_publication", Payload: `{"text":"b"}`, SourceID: "old",
			NotBefore: "now", ExpiresAt: "later", CreatedAt: "now"},
	}
	_, err = store.InsertFrozenIntentsDecided(ctx, db, "tompub-group|cutover", parts,
		func(context.Context, *sql.Tx) (store.FrozenSetState, error) {
			return store.FrozenSetState{State: "held", BlockingIntentID: blocker}, nil
		}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE intents SET not_before='2026-12-05T17:00:00Z', expires_at='2026-12-05T20:00:00Z'`); err != nil {
		t.Fatal(err)
	}
	if _, err = o.ActivateSource(ctx, "new"); err != nil {
		t.Fatalf("activate source: %v", err)
	}
	if state := rowStateOf(ctx, t, db, "intents", blocker); state != "cancelled" {
		t.Fatalf("blocker state = %q, want cancelled", state)
	}
	for _, part := range parts {
		var state, reason string
		if err := db.QueryRowContext(ctx, `SELECT i.state, COALESCE(d.terminal_reason_code,'') FROM intents i JOIN deliveries d ON d.intent_id=i.id WHERE i.id=?`, part.IntentID).
			Scan(&state, &reason); err != nil {
			t.Fatal(err)
		}
		if state != "cancelled" || reason != "activation_changed" {
			t.Fatalf("held part %s = %q/%q, want cancelled/activation_changed", part.IntentID, state, reason)
		}
	}
	if item, ok, err := o.claim(ctx); err != nil || ok {
		t.Fatalf("stale work was claimable: item=%+v ok=%v err=%v", item, ok, err)
	}
}

func rowStateOf(ctx context.Context, t *testing.T, db *sql.DB, table, id string) string {
	t.Helper()
	var state string
	if err := db.QueryRowContext(ctx, `SELECT state FROM `+table+` WHERE id=?`, id).Scan(&state); err != nil {
		t.Fatal(err)
	}
	return state
}
