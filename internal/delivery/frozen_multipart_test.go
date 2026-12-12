package delivery_test

import (
	"context"
	"database/sql"
	"encoding/hex"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/delivery"
	"energy-mk/internal/identity"
	"energy-mk/internal/store"
)

// fakeDigestFreshness records send-start digest supersession calls.
type fakeDigestFreshness struct {
	calls     int
	identity  delivery.DigestIdentity
	rootID    string
	supersede bool
	err       error
}

func (f *fakeDigestFreshness) SupersededByNewerDigest(_ context.Context, _ *sql.Tx, identity delivery.DigestIdentity, rootIntentID string) (bool, error) {
	f.calls++
	f.identity = identity
	f.rootID = rootIntentID
	return f.supersede, f.err
}

// fakePublicationFreshness records send-start publication supersession calls.
type fakePublicationFreshness struct {
	calls       int
	identity    delivery.PublicationIdentity
	supersede   bool
	unavailable bool
	err         error
}

func (f *fakePublicationFreshness) Superseded(_ context.Context, _ *sql.Tx, identity delivery.PublicationIdentity) (bool, error) {
	f.calls++
	f.identity = identity
	if f.unavailable {
		return false, fmt.Errorf("app: no authoritative snapshot: %w", delivery.ErrPublicationUnavailable)
	}
	return f.supersede, f.err
}

func newFrozenOutbox(t *testing.T, db *sql.DB, now time.Time, sender *fakeSender,
	digests delivery.DigestFreshness, publications delivery.PublicationFreshness,
	hook delivery.BatchHook) *delivery.Outbox {
	t.Helper()
	outbox, err := delivery.NewOutbox(db, delivery.Options{
		Clock:        clock.NewFakeClock(now),
		Sender:       sender,
		Recipients:   newFakeRecipients(identity.UserID(81)),
		Batch:        hook,
		Digests:      digests,
		Publications: publications,
		Logger:       slog.New(slog.DiscardHandler),
		Config:       delivery.Config{Location: kyivTime(t, "2026-11-17 12:00").Location(), BatchSize: 1},
		Pacer:        unlimitedPacer{},
	})
	if err != nil {
		t.Fatalf("new outbox: %v", err)
	}
	return outbox
}

func frozenPart(id, kind, payload, group string, user identity.UserID, notBefore, expires time.Time) store.FrozenIntent {
	stamp := notBefore.UTC().Format(time.RFC3339)
	return store.FrozenIntent{
		IntentID: id + "-i", DeliveryID: id + "-d",
		UserID: int64(user), ChatID: int64(identity.ChatID(user)),
		ProfileID: "p", Kind: kind, Payload: payload,
		NotBefore: stamp, ExpiresAt: expires.UTC().Format(time.RFC3339), CreatedAt: stamp,
	}
}

func identityPayload(text string, extra map[string]string) string {
	fields := []string{fmt.Sprintf(`"text":%q`, text)}
	for key, value := range extra {
		fields = append(fields, fmt.Sprintf(`%q:%q`, key, value))
	}
	return "{" + strings.Join(fields, ",") + "}"
}

func frozenPrefix(group string) string {
	return "frozen:" + hex.EncodeToString([]byte(group)) + ":"
}

func groupRowCount(t *testing.T, db *sql.DB, group string) int {
	t.Helper()
	prefix := frozenPrefix(group)
	var n int
	if err := db.QueryRow(`SELECT COUNT(*) FROM intents WHERE dedup_key >= ? AND dedup_key < ?`,
		prefix, prefix+"~").Scan(&n); err != nil {
		t.Fatalf("count group rows: %v", err)
	}
	return n
}

func rowState(t *testing.T, db *sql.DB, table, id string) string {
	t.Helper()
	var state string
	if err := db.QueryRow(`SELECT state FROM `+table+` WHERE id=?`, id).Scan(&state); err != nil {
		t.Fatalf("read %s %s: %v", table, id, err)
	}
	return state
}

var digestIdentityFields = map[string]string{
	"region": "mk", "operator": "obl", "queue": "1.1",
	"date_label": "2026-12-06", "frozen_root": "batch:root1",
}

// A frozen continuation part is not claimable while an earlier part of the
// same group is unsettled, even when the earlier part is not yet due and the
// later part is; once the earlier part is sent, the later part follows in
// ascending order.
func TestFrozenGroupOrdersPartsAcrossKinds(t *testing.T) {
	user := identity.UserID(81)
	now := kyivTime(t, "2026-11-17 12:00")
	expires := now.Add(2 * time.Hour)
	digests := &fakeDigestFreshness{}

	t.Run("later part not claimed while earlier part unsettled", func(t *testing.T) {
		db := testDB(t)
		seedUser(t, db, user)
		seedBatchProfile(t, db, user)
		parts := []store.FrozenIntent{
			frozenPart("later-first", "digest", identityPayload("row 2", digestIdentityFields),
				"digest-group|order", user, now.Add(time.Hour), expires),
			frozenPart("later-second", "digest", identityPayload("row 3", digestIdentityFields),
				"digest-group|order", user, now, expires),
		}
		if _, dup, err := store.InsertFrozenIntents(context.Background(), db, "digest-group|order", parts, nil); err != nil || dup {
			t.Fatalf("insert frozen parts: dup=%v err=%v", dup, err)
		}
		outbox := newFrozenOutbox(t, db, now, &fakeSender{}, digests, nil, nil)
		batch, err := outbox.ProcessOnce(context.Background())
		if err != nil {
			t.Fatalf("process once: %v", err)
		}
		if batch.Processed != 0 {
			t.Fatalf("later part claimed while earlier part unsettled: %+v", batch)
		}
	})

	t.Run("parts delivered in ascending order", func(t *testing.T) {
		db := testDB(t)
		seedUser(t, db, user)
		seedBatchProfile(t, db, user)
		parts := []store.FrozenIntent{
			frozenPart("ordered-first", "digest", identityPayload("row 2", digestIdentityFields),
				"digest-group|order2", user, now, expires),
			frozenPart("ordered-second", "digest", identityPayload("row 3", digestIdentityFields),
				"digest-group|order2", user, now, expires),
		}
		if _, dup, err := store.InsertFrozenIntents(context.Background(), db, "digest-group|order2", parts, nil); err != nil || dup {
			t.Fatalf("insert frozen parts: dup=%v err=%v", dup, err)
		}
		sender := &fakeSender{}
		outbox := newFrozenOutbox(t, db, now, sender, digests, nil, nil)
		for i := 0; i < 2; i++ {
			if _, err := outbox.ProcessOnce(context.Background()); err != nil {
				t.Fatalf("process once %d: %v", i, err)
			}
		}
		if len(sender.sent) != 2 {
			t.Fatalf("sent %d parts, want 2", len(sender.sent))
		}
		if sender.sent[0].Text != "row 2" || sender.sent[1].Text != "row 3" {
			t.Fatalf("parts sent out of order: %q then %q", sender.sent[0].Text, sender.sent[1].Text)
		}
	})
}

// The hook's tail is frozen only inside the terminal transaction that marks
// the root intent sent. A failed insertion rolls everything back and the
// delivery is recovered as uncertain with no tail rows; a committed group
// inserts no duplicate parts on re-evaluation.
func TestDigestTailFrozenOnlyWhenRootAccepted(t *testing.T) {
	user := identity.UserID(81)
	now := kyivTime(t, "2026-11-17 12:00")
	expires := now.Add(2 * time.Hour)
	group := "digest-group|gen1"
	tail := []store.FrozenIntent{
		frozenPart("tail-1", "digest", identityPayload("row 2", digestIdentityFields), group, user, now.Add(time.Hour), expires),
		frozenPart("tail-2", "digest", identityPayload("row 3", digestIdentityFields), group, user, now.Add(time.Hour), expires),
	}

	t.Run("tail frozen with accepted root and never duplicated", func(t *testing.T) {
		db := testDB(t)
		seedUser(t, db, user)
		seedBatchProfile(t, db, user)
		hook := &fakeBatchHook{prepared: delivery.BatchPrepare{Text: "row 1", Group: group, Tail: tail}}
		outbox := newFrozenOutbox(t, db, now, &fakeSender{}, &fakeDigestFreshness{}, nil, hook)
		ctx := context.Background()
		result, err := outbox.Enqueue(ctx, delivery.EnqueueRequest{
			Key: "batch:1", UserID: user, ChatID: identity.ChatID(user),
			ProfileID: "p", Kind: "digest", Text: "reserved",
			NotBefore: now, ExpiresAt: expires,
		})
		if err != nil || result.Duplicate {
			t.Fatalf("enqueue root: %+v err=%v", result, err)
		}
		if _, err := outbox.ProcessOnce(ctx); err != nil {
			t.Fatalf("process root: %v", err)
		}
		if state := rowState(t, db, "intents", "tail-1-i"); state != "pending" {
			t.Fatalf("tail part state = %q, want pending", state)
		}
		if got := groupRowCount(t, db, group); got != 2 {
			t.Fatalf("group rows = %d, want 2", got)
		}
		// A re-evaluation with the same group is a no-op duplicate: a second
		// accepted root freezing the same group changes nothing.
		hook.prepared.Tail = []store.FrozenIntent{
			frozenPart("tail-1", "digest", identityPayload("REPLACED", digestIdentityFields), group, user, now.Add(time.Hour), expires),
			frozenPart("tail-2", "digest", identityPayload("REPLACED", digestIdentityFields), group, user, now.Add(time.Hour), expires),
		}
		if _, err := outbox.Enqueue(ctx, delivery.EnqueueRequest{
			Key: "batch:2", UserID: user, ChatID: identity.ChatID(user),
			ProfileID: "p", Kind: "digest", Text: "reserved",
			NotBefore: now, ExpiresAt: expires,
		}); err != nil {
			t.Fatalf("enqueue second root: %v", err)
		}
		if _, err := outbox.ProcessOnce(ctx); err != nil {
			t.Fatalf("process second root: %v", err)
		}
		if got := groupRowCount(t, db, group); got != 2 {
			t.Fatalf("group rows after duplicate = %d, want 2", got)
		}
		var payload string
		if err := db.QueryRow(`SELECT payload FROM intents WHERE id='tail-1-i'`).Scan(&payload); err != nil {
			t.Fatalf("read tail payload: %v", err)
		}
		if strings.Contains(payload, "REPLACED") {
			t.Fatalf("duplicate re-evaluation rewrote a committed tail part")
		}
	})

	t.Run("failed insertion leaves no tail and recovers uncertain", func(t *testing.T) {
		db := testDB(t)
		seedUser(t, db, user)
		seedBatchProfile(t, db, user)
		// Pre-commit a row that collides with the tail's first part key, so
		// the insertion fails inside the terminal transaction.
		prefix := frozenPrefix(group)
		stamp := now.UTC().Format(time.RFC3339)
		if _, err := db.Exec(`INSERT INTO intents(id,dedup_key,user_id,kind,payload,state,not_before,expires_at,created_at,updated_at)
			VALUES ('collision', ?, ?, 'digest', '{"text":"x"}', 'pending', ?, ?, ?, ?)`,
			fmt.Sprintf("%s%010d:%010d", prefix, 2, 0), int64(user), stamp, stamp, stamp, stamp); err != nil {
			t.Fatalf("seed collision: %v", err)
		}
		hook := &fakeBatchHook{prepared: delivery.BatchPrepare{Text: "row 1", Group: group, Tail: tail}}
		outbox := newFrozenOutbox(t, db, now, &fakeSender{}, &fakeDigestFreshness{}, nil, hook)
		ctx := context.Background()
		if _, err := outbox.Enqueue(ctx, delivery.EnqueueRequest{
			Key: "batch:1", UserID: user, ChatID: identity.ChatID(user),
			ProfileID: "p", Kind: "digest", Text: "reserved",
			NotBefore: now, ExpiresAt: expires,
		}); err != nil {
			t.Fatalf("enqueue root: %v", err)
		}
		if _, err := outbox.ProcessOnce(ctx); err == nil {
			t.Fatalf("process root with failed tail insertion: want error")
		}
		if got := groupRowCount(t, db, group); got != 1 {
			t.Fatalf("group rows after rollback = %d, want only the seeded collision", got)
		}
		if _, state := deliveryState(t, db, "batch:1"); state != "in_flight" {
			t.Fatalf("root delivery state = %q, want in_flight", state)
		}
		recovered, err := outbox.Recover(ctx)
		if err != nil {
			t.Fatalf("recover: %v", err)
		}
		if recovered != 1 {
			t.Fatalf("recovered %d attempts, want 1", recovered)
		}
		if _, state := deliveryState(t, db, "batch:1"); state != "uncertain" {
			t.Fatalf("root delivery state = %q, want uncertain", state)
		}
		if got := groupRowCount(t, db, group); got != 1 {
			t.Fatalf("group rows after recovery = %d, want only the seeded collision", got)
		}
	})
}

// A digest continuation part whose root was superseded by a newer, started or
// completed digest root is cancelled with its later siblings; the check reads
// the frozen identity and root from the payload. A hook error or a corrupted
// part sends nothing and performs no terminal write.
func TestDigestPartSupersededAtSendStart(t *testing.T) {
	user := identity.UserID(81)
	now := kyivTime(t, "2026-11-17 12:00")
	expires := now.Add(2 * time.Hour)
	group := "digest-group|sup1"
	digests := &fakeDigestFreshness{supersede: true}
	db := testDB(t)
	seedUser(t, db, user)
	seedBatchProfile(t, db, user)
	parts := []store.FrozenIntent{
		frozenPart("sup-first", "digest", identityPayload("row 2", digestIdentityFields), group, user, now, expires),
		frozenPart("sup-second", "digest", identityPayload("row 3", digestIdentityFields), group, user, now, expires),
	}
	if _, dup, err := store.InsertFrozenIntents(context.Background(), db, group, parts, nil); err != nil || dup {
		t.Fatalf("insert frozen parts: dup=%v err=%v", dup, err)
	}
	outbox := newFrozenOutbox(t, db, now, &fakeSender{}, digests, nil, nil)
	if _, err := outbox.ProcessOnce(context.Background()); err != nil {
		t.Fatalf("process superseded part: %v", err)
	}
	if digests.calls != 1 {
		t.Fatalf("freshness calls = %d, want 1", digests.calls)
	}
	want := delivery.DigestIdentity{ProfileID: "p", RegionID: "mk", OperatorID: "obl", QueueKey: "1.1", DateLabel: "2026-12-06"}
	if digests.identity != want || digests.rootID != "batch:root1" {
		t.Fatalf("identity = %+v root=%q, want %+v root=batch:root1", digests.identity, digests.rootID, want)
	}
	if state := rowState(t, db, "intents", "sup-first-i"); state != "cancelled" {
		t.Fatalf("superseded part state = %q, want cancelled", state)
	}
	if state := rowState(t, db, "intents", "sup-second-i"); state != "cancelled" {
		t.Fatalf("later sibling state = %q, want cancelled", state)
	}
	if state := rowState(t, db, "deliveries", "sup-second-d"); state != "cancelled" {
		t.Fatalf("later sibling delivery state = %q, want cancelled", state)
	}

	t.Run("failed read sends nothing with no terminal write", func(t *testing.T) {
		group2 := "digest-group|sup2"
		digests2 := &fakeDigestFreshness{err: fmt.Errorf("read failed")}
		db2 := testDB(t)
		seedUser(t, db2, user)
		seedBatchProfile(t, db2, user)
		parts2 := []store.FrozenIntent{
			frozenPart("superr-first", "digest", identityPayload("row 2", digestIdentityFields), group2, user, now, expires),
		}
		if _, dup, err := store.InsertFrozenIntents(context.Background(), db2, group2, parts2, nil); err != nil || dup {
			t.Fatalf("insert frozen parts: dup=%v err=%v", dup, err)
		}
		outbox2 := newFrozenOutbox(t, db2, now, &fakeSender{}, digests2, nil, nil)
		if _, err := outbox2.ProcessOnce(context.Background()); err == nil {
			t.Fatalf("process with failing freshness read: want error")
		}
		if state := rowState(t, db2, "deliveries", "superr-first-d"); state != "in_flight" {
			t.Fatalf("delivery state = %q, want in_flight (no terminal write)", state)
		}
	})

	t.Run("corrupted part without identity is an error", func(t *testing.T) {
		group3 := "digest-group|sup3"
		db3 := testDB(t)
		seedUser(t, db3, user)
		seedBatchProfile(t, db3, user)
		broken := identityPayload("row 2", map[string]string{"region": "mk", "frozen_root": "batch:root3"})
		parts3 := []store.FrozenIntent{
			frozenPart("broken-first", "digest", broken, group3, user, now, expires),
		}
		if _, dup, err := store.InsertFrozenIntents(context.Background(), db3, group3, parts3, nil); err != nil || dup {
			t.Fatalf("insert frozen parts: dup=%v err=%v", dup, err)
		}
		outbox3 := newFrozenOutbox(t, db3, now, &fakeSender{}, &fakeDigestFreshness{}, nil, nil)
		if _, err := outbox3.ProcessOnce(context.Background()); err == nil {
			t.Fatalf("process corrupted part: want error")
		}
		if state := rowState(t, db3, "deliveries", "broken-first-d"); state != "in_flight" {
			t.Fatalf("delivery state = %q, want in_flight (no terminal write)", state)
		}
	})
}

// A frozen publication part is cancelled as publication_superseded or
// publication_unavailable at send start, with later siblings cancelled; a
// fresh part sends, and a corrupted part is an error with no terminal write.
func TestPublicationPartSupersededAtSendStart(t *testing.T) {
	user := identity.UserID(81)
	now := kyivTime(t, "2026-11-17 12:00")
	expires := now.Add(2 * time.Hour)
	identityFields := map[string]string{
		"region": "mk", "operator": "obl", "queue": "1.1",
		"date_label": "2026-12-07", "snapshot_digest": "digest-1",
	}

	t.Run("fresh part sends", func(t *testing.T) {
		db := testDB(t)
		seedUser(t, db, user)
		seedBatchProfile(t, db, user)
		group := "tompub-group|pub1"
		parts := []store.FrozenIntent{
			frozenPart("pub-fresh", "tomorrow_publication", identityPayload("part 1", identityFields), group, user, now, expires),
		}
		if _, dup, err := store.InsertFrozenIntents(context.Background(), db, group, parts, nil); err != nil || dup {
			t.Fatalf("insert frozen parts: dup=%v err=%v", dup, err)
		}
		sender := &fakeSender{}
		outbox := newFrozenOutbox(t, db, now, sender, nil, &fakePublicationFreshness{}, nil)
		if _, err := outbox.ProcessOnce(context.Background()); err != nil {
			t.Fatalf("process fresh part: %v", err)
		}
		if state := rowState(t, db, "deliveries", "pub-fresh-d"); state != "sent" {
			t.Fatalf("delivery state = %q, want sent", state)
		}
	})

	t.Run("superseded part cancels later siblings", func(t *testing.T) {
		db := testDB(t)
		seedUser(t, db, user)
		seedBatchProfile(t, db, user)
		group := "tompub-group|pub2"
		parts := []store.FrozenIntent{
			frozenPart("pub-sup", "tomorrow_publication", identityPayload("part 1", identityFields), group, user, now, expires),
			frozenPart("pub-sup2", "tomorrow_publication", identityPayload("part 2", identityFields), group, user, now, expires),
		}
		if _, dup, err := store.InsertFrozenIntents(context.Background(), db, group, parts, nil); err != nil || dup {
			t.Fatalf("insert frozen parts: dup=%v err=%v", dup, err)
		}
		publications := &fakePublicationFreshness{supersede: true}
		outbox := newFrozenOutbox(t, db, now, &fakeSender{}, nil, publications, nil)
		if _, err := outbox.ProcessOnce(context.Background()); err != nil {
			t.Fatalf("process superseded publication part: %v", err)
		}
		want := delivery.PublicationIdentity{ProfileID: "p", RegionID: "mk", OperatorID: "obl",
			QueueKey: "1.1", DateLabel: "2026-12-07", SnapshotDigest: "digest-1"}
		if publications.identity != want {
			t.Fatalf("identity = %+v, want %+v", publications.identity, want)
		}
		if state := rowState(t, db, "intents", "pub-sup-i"); state != "cancelled" {
			t.Fatalf("superseded part state = %q, want cancelled", state)
		}
		if state := rowState(t, db, "intents", "pub-sup2-i"); state != "cancelled" {
			t.Fatalf("later sibling state = %q, want cancelled", state)
		}
	})

	t.Run("unavailable snapshot cancels as unavailable", func(t *testing.T) {
		db := testDB(t)
		seedUser(t, db, user)
		seedBatchProfile(t, db, user)
		group := "tompub-group|pub3"
		parts := []store.FrozenIntent{
			frozenPart("pub-unavail", "tomorrow_publication", identityPayload("part 1", identityFields), group, user, now, expires),
		}
		if _, dup, err := store.InsertFrozenIntents(context.Background(), db, group, parts, nil); err != nil || dup {
			t.Fatalf("insert frozen parts: dup=%v err=%v", dup, err)
		}
		outbox := newFrozenOutbox(t, db, now, &fakeSender{}, nil, &fakePublicationFreshness{unavailable: true}, nil)
		if _, err := outbox.ProcessOnce(context.Background()); err != nil {
			t.Fatalf("process unavailable publication part: %v", err)
		}
		if state := rowState(t, db, "intents", "pub-unavail-i"); state != "cancelled" {
			t.Fatalf("part state = %q, want cancelled", state)
		}
	})

	t.Run("corrupted part without digest is an error", func(t *testing.T) {
		db := testDB(t)
		seedUser(t, db, user)
		seedBatchProfile(t, db, user)
		group := "tompub-group|pub4"
		broken := identityPayload("part 1", map[string]string{"region": "mk", "date_label": "2026-12-07"})
		parts := []store.FrozenIntent{
			frozenPart("pub-broken", "tomorrow_publication", broken, group, user, now, expires),
		}
		if _, dup, err := store.InsertFrozenIntents(context.Background(), db, group, parts, nil); err != nil || dup {
			t.Fatalf("insert frozen parts: dup=%v err=%v", dup, err)
		}
		outbox := newFrozenOutbox(t, db, now, &fakeSender{}, nil, &fakePublicationFreshness{}, nil)
		if _, err := outbox.ProcessOnce(context.Background()); err == nil {
			t.Fatalf("process corrupted publication part: want error")
		}
		if state := rowState(t, db, "deliveries", "pub-broken-d"); state != "in_flight" {
			t.Fatalf("delivery state = %q, want in_flight (no terminal write)", state)
		}
	})
}

// Quiet frozen groups are never touched by the tail canceller: an ineligible
// quiet part is skipped while its successor stays pending.
func TestQuietFrozenGroupSkipsWithoutTouchingSuccessors(t *testing.T) {
	user := identity.UserID(81)
	now := kyivTime(t, "2026-11-17 12:00")
	expires := now.Add(2 * time.Hour)
	group := "quiet-group|q1"
	db := testDB(t)
	seedUser(t, db, user)
	seedBatchProfile(t, db, user)
	parts := []store.FrozenIntent{
		frozenPart("quiet-first", "quiet_prewindow", `{"text":"q0","quiet":"suppress"}`, group, user, now, expires),
		frozenPart("quiet-second", "quiet_prewindow", `{"text":"q1","quiet":"suppress"}`, group, user, now, expires),
	}
	if _, dup, err := store.InsertFrozenIntents(context.Background(), db, group, parts, nil); err != nil || dup {
		t.Fatalf("insert frozen parts: dup=%v err=%v", dup, err)
	}
	outbox := newFrozenOutbox(t, db, now, &fakeSender{}, nil, nil, nil)
	if _, err := outbox.ProcessOnce(context.Background()); err != nil {
		t.Fatalf("process quiet part: %v", err)
	}
	if state := rowState(t, db, "intents", "quiet-first-i"); state != "skipped" {
		t.Fatalf("ineligible quiet part state = %q, want skipped", state)
	}
	if state := rowState(t, db, "intents", "quiet-second-i"); state != "pending" {
		t.Fatalf("quiet successor state = %q, want pending (quiet groups untouched)", state)
	}
}
