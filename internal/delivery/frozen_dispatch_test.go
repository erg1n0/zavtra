package delivery_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/delivery"
	"energy-mk/internal/identity"
	"energy-mk/internal/store"
)

// storeDigestFreshness models the app layer's DigestFreshness contract against
// a real database: only root digest intents (dedup_key LIKE 'batch:%') in
// sending/sent/uncertain, for the same scope, created after the frozen part's
// root, supersede. The group's own frozen continuation parts (dedup_key
// 'frozen:...') never count, so a multi-part group cannot cancel itself.
type storeDigestFreshness struct {
	superseded bool
	reads      int
}

func (f *storeDigestFreshness) SupersededByNewerDigest(ctx context.Context, tx *sql.Tx, identity delivery.DigestIdentity, rootIntentID string) (bool, error) {
	f.reads++
	var count int
	err := tx.QueryRowContext(ctx, `
SELECT COUNT(*) FROM intents
WHERE profile_id=? AND kind='digest' AND dedup_key LIKE 'batch:%' AND id<>?
 AND state IN ('sending','sent','uncertain')
 AND COALESCE(json_extract(payload,'$.region'),'')=?
 AND COALESCE(json_extract(payload,'$.operator'),'')=?
 AND COALESCE(json_extract(payload,'$.queue'),'')=?
 AND COALESCE(json_extract(payload,'$.date_label'),'')=?
 AND created_at > (SELECT created_at FROM intents WHERE id=?)`,
		identity.ProfileID, rootIntentID,
		identity.RegionID, identity.OperatorID, identity.QueueKey, identity.DateLabel,
		rootIntentID).Scan(&count)
	if err != nil {
		return false, fmt.Errorf("digest freshness read: %w", err)
	}
	f.superseded = count > 0
	return count > 0, nil
}

// seedRootIntent inserts a root digest intent the store-backed freshness hook
// can count, with the same scope fields the frozen parts carry.
func seedRootIntent(t *testing.T, db *sql.DB, id, key, payload, state string, createdAt time.Time) {
	t.Helper()
	stamp := createdAt.UTC().Format(time.RFC3339)
	if _, err := db.Exec(`INSERT INTO intents(id,dedup_key,user_id,profile_id,kind,payload,payload_hash,state,
 not_before,expires_at,created_at,updated_at,source_id,source_epoch,semantic_subject)
VALUES (?,?,?,?,?,?,'h',?,?,?,?,?,?,0,'')`,
		id, key, int64(81), "p", "digest", payload, state, stamp, stamp, stamp, stamp, ""); err != nil {
		t.Fatalf("seed root intent %s: %v", id, err)
	}
}

// A three-part digest continuation group dispatches completely, in ascending
// order, without any part cancelling itself or its siblings: once a part has
// sent it is excluded from supersession because frozen continuation parts are
// never roots. Only a genuinely newer root for the same scope supersedes.
func TestDigestThreePartDispatchNeverSelfSupersedes(t *testing.T) {
	user := identity.UserID(81)
	now := kyivTime(t, "2026-11-17 12:00")
	expires := now.Add(4 * time.Hour)
	group := "digest-group|three"

	t.Run("three parts all dispatch, none superseded", func(t *testing.T) {
		db := testDB(t)
		seedUser(t, db, user)
		seedBatchProfile(t, db, user)
		root := identityPayload("root", digestIdentityFields)
		seedRootIntent(t, db, "batch:root1", "batch:root1", root, "sent", now.Add(-2*time.Hour))
		parts := []store.FrozenIntent{
			frozenPart("three-1", "digest", identityPayload("row 2", digestIdentityFields), group, user, now, expires),
			frozenPart("three-2", "digest", identityPayload("row 3", digestIdentityFields), group, user, now, expires),
			frozenPart("three-3", "digest", identityPayload("row 4", digestIdentityFields), group, user, now, expires),
		}
		if _, dup, err := store.InsertFrozenIntents(context.Background(), db, group, parts, nil); err != nil || dup {
			t.Fatalf("insert frozen parts: dup=%v err=%v", dup, err)
		}
		digests := &storeDigestFreshness{}
		sender := &fakeSender{}
		outbox := frozenOutboxWith(t, db, clock.NewFakeClock(now), sender, digests, nil, unlimitedPacer{})
		ctx := context.Background()
		for i := range 3 {
			if _, err := outbox.ProcessOnce(ctx); err != nil {
				t.Fatalf("process part %d: %v", i+1, err)
			}
		}
		if sender.sentCount() != 3 {
			t.Fatalf("sent %d parts, want 3", sender.sentCount())
		}
		for i, want := range []string{"row 2", "row 3", "row 4"} {
			if sender.sent[i].Text != want {
				t.Fatalf("part %d text = %q, want %q", i+1, sender.sent[i].Text, want)
			}
		}
		for _, id := range []string{"three-1-i", "three-2-i", "three-3-i"} {
			if state := rowState(t, db, "intents", id); state != "sent" {
				t.Fatalf("part %s state = %q, want sent (no self-supersession)", id, state)
			}
		}
		if digests.reads != 3 {
			t.Fatalf("freshness reads = %d, want 3 (one per sent part)", digests.reads)
		}
		if digests.superseded {
			t.Fatalf("a frozen continuation part superseded its own group")
		}
	})

	t.Run("a genuine newer root supersedes and cancels the group", func(t *testing.T) {
		db := testDB(t)
		seedUser(t, db, user)
		seedBatchProfile(t, db, user)
		root := identityPayload("root", digestIdentityFields)
		seedRootIntent(t, db, "batch:root1", "batch:root1", root, "sent", now.Add(-2*time.Hour))
		seedRootIntent(t, db, "batch:root2", "batch:root2", root, "sending", now.Add(-time.Hour))
		group2 := "digest-group|three-sup"
		parts := []store.FrozenIntent{
			frozenPart("ts-1", "digest", identityPayload("row 2", digestIdentityFields), group2, user, now, expires),
			frozenPart("ts-2", "digest", identityPayload("row 3", digestIdentityFields), group2, user, now, expires),
		}
		if _, dup, err := store.InsertFrozenIntents(context.Background(), db, group2, parts, nil); err != nil || dup {
			t.Fatalf("insert frozen parts: dup=%v err=%v", dup, err)
		}
		digests := &storeDigestFreshness{}
		outbox := frozenOutboxWith(t, db, clock.NewFakeClock(now), &fakeSender{}, digests, nil, unlimitedPacer{})
		if _, err := outbox.ProcessOnce(context.Background()); err != nil {
			t.Fatalf("process superseded group: %v", err)
		}
		if !digests.superseded {
			t.Fatalf("freshness hook did not observe the newer root")
		}
		for _, id := range []string{"ts-1-i", "ts-2-i"} {
			if state := rowState(t, db, "intents", id); state != "cancelled" {
				t.Fatalf("superseded part %s state = %q, want cancelled", id, state)
			}
		}
	})
}

// A failed publication freshness read sends nothing and performs no terminal
// write: the attempt stays in flight so it is never mistaken for cancelled,
// superseded, or sent.
func TestPublicationFreshnessReadFailureSendsNothing(t *testing.T) {
	user := identity.UserID(81)
	now := kyivTime(t, "2026-11-17 12:00")
	expires := now.Add(4 * time.Hour)
	extra := map[string]string{"region": "mk", "operator": "obl", "queue": "1.1",
		"date_label": "2026-12-07", "snapshot_digest": "d1"}
	db := testDB(t)
	seedUser(t, db, user)
	seedBatchProfile(t, db, user)
	group := "tompub-group|readfail"
	parts := []store.FrozenIntent{
		frozenPart("prf-first", "tomorrow_publication", identityPayload("part 1", extra), group, user, now, expires),
	}
	if _, dup, err := store.InsertFrozenIntents(context.Background(), db, group, parts, nil); err != nil || dup {
		t.Fatalf("insert frozen parts: dup=%v err=%v", dup, err)
	}
	outbox := frozenOutboxWith(t, db, clock.NewFakeClock(now), &fakeSender{}, nil,
		&fakePublicationFreshness{err: errors.New("db down")}, unlimitedPacer{})
	if _, err := outbox.ProcessOnce(context.Background()); err == nil {
		t.Fatalf("process with failing publication freshness read: want error")
	}
	if state := rowState(t, db, "deliveries", "prf-first-d"); state != "in_flight" {
		t.Fatalf("delivery state = %q, want in_flight (no terminal write)", state)
	}
}

// A tomorrow-publication intent that is not part of a frozen tompub group is
// the legacy single-message path: it dispatches normally and never consults
// the publication freshness hook.
func TestLegacyPublicationSinglePathSkipsFreshness(t *testing.T) {
	user := identity.UserID(81)
	now := kyivTime(t, "2026-11-17 12:00")
	expires := now.Add(4 * time.Hour)
	db := testDB(t)
	seedUser(t, db, user)
	seedBatchProfile(t, db, user)
	sender := &fakeSender{}
	publications := &fakePublicationFreshness{}
	outbox := frozenOutboxWith(t, db, clock.NewFakeClock(now), sender, nil, publications, unlimitedPacer{})
	if _, err := outbox.Enqueue(context.Background(), delivery.EnqueueRequest{
		Key: "pub:legacy1", UserID: user, ChatID: identity.ChatID(user),
		ProfileID: "p", Kind: "tomorrow_publication", Text: "legacy line",
		NotBefore: now, ExpiresAt: expires,
	}); err != nil {
		t.Fatalf("enqueue legacy publication: %v", err)
	}
	if _, err := outbox.ProcessOnce(context.Background()); err != nil {
		t.Fatalf("process legacy publication: %v", err)
	}
	if sender.sentCount() != 1 || sender.sent[0].Text != "legacy line" {
		t.Fatalf("legacy publication dispatch = %+v, want one 'legacy line'", sender.sent)
	}
	if publications.calls != 0 {
		t.Fatalf("publication freshness consulted on legacy path: %d calls", publications.calls)
	}
}

// sequencePacer releases the first call then cancels each subsequent one,
// letting an accepted prefix reach the transport before a shutdown.
type sequencePacer struct {
	mu    sync.Mutex
	next  []error
	calls int
}

func (p *sequencePacer) Wait(_ context.Context, _ identity.ChatID) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.calls < len(p.next) {
		e := p.next[p.calls]
		p.calls++
		return e
	}
	return context.Canceled
}

// A shutdown preserves the accepted prefix: parts already sent stay sent, and
// releaseUnsent cancels the in-flight part and every later sibling in the same
// transaction; no unsent part resumes on a later pass.
func TestFrozenGroupShutdownPreservesAcceptedPrefix(t *testing.T) {
	user := identity.UserID(81)
	now := kyivTime(t, "2026-11-17 12:00")
	expires := now.Add(4 * time.Hour)
	group := "digest-group|shutdown-prefix"
	db := testDB(t)
	seedUser(t, db, user)
	seedBatchProfile(t, db, user)
	parts := []store.FrozenIntent{
		frozenPart("sp-1", "digest", identityPayload("row 2", digestIdentityFields), group, user, now, expires),
		frozenPart("sp-2", "digest", identityPayload("row 3", digestIdentityFields), group, user, now, expires),
		frozenPart("sp-3", "digest", identityPayload("row 4", digestIdentityFields), group, user, now, expires),
	}
	if _, dup, err := store.InsertFrozenIntents(context.Background(), db, group, parts, nil); err != nil || dup {
		t.Fatalf("insert frozen parts: dup=%v err=%v", dup, err)
	}
	sender := &fakeSender{}
	pacer := &sequencePacer{next: []error{nil}}
	outbox := frozenOutboxWith(t, db, clock.NewFakeClock(now), sender,
		&fakeDigestFreshness{}, nil, pacer)
	ctx := context.Background()
	if _, err := outbox.ProcessOnce(ctx); err != nil {
		t.Fatalf("accept prefix: %v", err)
	}
	if sender.sentCount() != 1 || sender.sent[0].Text != "row 2" {
		t.Fatalf("accepted prefix = %+v, want one 'row 2'", sender.sent)
	}
	if state := rowState(t, db, "intents", "sp-1-i"); state != "sent" {
		t.Fatalf("accepted prefix state = %q, want sent", state)
	}
	if _, err := outbox.ProcessOnce(ctx); err != nil {
		t.Fatalf("shutdown pass: %v", err)
	}
	for _, id := range []string{"sp-2-i", "sp-3-i"} {
		if state := rowState(t, db, "intents", id); state != "cancelled" {
			t.Fatalf("unsent tail %s state = %q, want cancelled", id, state)
		}
	}
	if sender.sentCount() != 1 || sender.sent[0].Text != "row 2" {
		t.Fatalf("shutdown rewrote accepted prefix: %+v", sender.sent)
	}
	if _, err := outbox.ProcessOnce(ctx); err != nil {
		t.Fatalf("post-shutdown pass: %v", err)
	}
	if sender.sentCount() != 1 {
		t.Fatalf("unsent part resumed after shutdown: %+v", sender.sent)
	}
}

// A held publication predecessor blocks every later part of the frozen group;
// cancelling the blocker releases the whole set which then dispatches in
// ascending order. This is the publication-side held-release counterpart of
// the digest held test.
func TestFrozenGroupHeldPublicationBlocksAndReleases(t *testing.T) {
	user := identity.UserID(81)
	now := kyivTime(t, "2026-11-17 12:00")
	expires := now.Add(4 * time.Hour)
	group := "tompub-group|held-pub"
	extra := map[string]string{"region": "mk", "operator": "obl", "queue": "1.1",
		"date_label": "2026-12-07", "snapshot_digest": "d1"}
	db := testDB(t)
	seedUser(t, db, user)
	seedBatchProfile(t, db, user)
	ctx := context.Background()
	sender := &fakeSender{}
	outbox := frozenOutboxWith(t, db, clock.NewFakeClock(now), sender, nil,
		&fakePublicationFreshness{}, unlimitedPacer{})
	if _, err := outbox.Enqueue(ctx, delivery.EnqueueRequest{
		Key: "pubblocker", UserID: user, ChatID: identity.ChatID(user),
		ProfileID: "p", Kind: "tomorrow_publication", Text: "blocker",
		NotBefore: now.Add(30 * time.Minute), ExpiresAt: now.Add(4 * time.Hour),
	}); err != nil {
		t.Fatalf("enqueue blocker: %v", err)
	}
	parts := []store.FrozenIntent{
		frozenPart("hp-1", "tomorrow_publication", identityPayload("part 1", extra), group, user, now, expires),
		frozenPart("hp-2", "tomorrow_publication", identityPayload("part 2", extra), group, user, now, expires),
	}
	if _, dup, err := store.InsertFrozenIntents(ctx, db, group, parts, nil); err != nil || dup {
		t.Fatalf("insert frozen parts: dup=%v err=%v", dup, err)
	}
	prefix := frozenPrefix(group)
	if _, err := db.Exec(`UPDATE intents SET state='held', blocking_intent_id=(SELECT id FROM intents WHERE dedup_key='pubblocker')
		WHERE dedup_key >= ? AND dedup_key < ?`, prefix, prefix+"~"); err != nil {
		t.Fatalf("hold frozen set: %v", err)
	}
	if _, err := outbox.ProcessOnce(ctx); err != nil {
		t.Fatalf("process with held predecessor: %v", err)
	}
	if sender.sentCount() != 0 {
		t.Fatalf("later part claimed while predecessor held: sent %d", sender.sentCount())
	}
	cancelled, err := outbox.Cancel(ctx, "pubblocker")
	if err != nil || !cancelled {
		t.Fatalf("cancel blocker: cancelled=%v err=%v", cancelled, err)
	}
	for _, id := range []string{"hp-1-i", "hp-2-i"} {
		if state := rowState(t, db, "intents", id); state != "pending" {
			t.Fatalf("held part %s state = %q, want pending after release", id, state)
		}
	}
	for i := range 2 {
		if _, err := outbox.ProcessOnce(ctx); err != nil {
			t.Fatalf("process released part %d: %v", i, err)
		}
	}
	if sender.sentCount() != 2 || sender.sent[0].Text != "part 1" || sender.sent[1].Text != "part 2" {
		t.Fatalf("released publication dispatch = %+v, want part 1 then part 2", sender.sent)
	}
}

// A retryable failure on the middle part of a three-part digest requeues only
// that part; the later part stays unclaimable until the retry succeeds, then
// the group completes in ascending order.
func TestFrozenGroupThreePartRetryKeepsLaterPartUnclaimable(t *testing.T) {
	user := identity.UserID(81)
	now := kyivTime(t, "2026-11-17 12:00")
	expires := now.Add(4 * time.Hour)
	group := "digest-group|retry3"
	db := testDB(t)
	seedUser(t, db, user)
	seedBatchProfile(t, db, user)
	parts := []store.FrozenIntent{
		frozenPart("r3-1", "digest", identityPayload("row 2", digestIdentityFields), group, user, now, expires),
		frozenPart("r3-2", "digest", identityPayload("row 3", digestIdentityFields), group, user, now, expires),
		frozenPart("r3-3", "digest", identityPayload("row 4", digestIdentityFields), group, user, now, expires),
	}
	if _, dup, err := store.InsertFrozenIntents(context.Background(), db, group, parts, nil); err != nil || dup {
		t.Fatalf("insert frozen parts: dup=%v err=%v", dup, err)
	}
	sender := &fakeSender{behaviour: []func() (delivery.SendResult, error){
		func() (delivery.SendResult, error) { return delivery.SendResult{MessageID: 1}, nil },
		func() (delivery.SendResult, error) {
			return delivery.SendResult{}, delivery.RateLimited(0, errors.New("429"))
		},
		func() (delivery.SendResult, error) { return delivery.SendResult{MessageID: 3}, nil },
		func() (delivery.SendResult, error) { return delivery.SendResult{MessageID: 4}, nil },
	}}
	clk := clock.NewFakeClock(now)
	outbox := frozenOutboxWith(t, db, clk, sender, &fakeDigestFreshness{}, nil, unlimitedPacer{})
	ctx := context.Background()
	// row 2 accepted.
	if _, err := outbox.ProcessOnce(ctx); err != nil {
		t.Fatalf("accept row 2: %v", err)
	}
	// row 3 rate-limited and retried; row 4 must stay unclaimable.
	batch, err := outbox.ProcessOnce(ctx)
	if err != nil {
		t.Fatalf("attempt row 3: %v", err)
	}
	if batch.Retried == 0 {
		t.Fatalf("row 3 attempt = %+v, want retried", batch)
	}
	if state := rowState(t, db, "intents", "r3-3-i"); state != "pending" {
		t.Fatalf("row 4 state after retry = %q, want pending", state)
	}
	clk.Set(now.Add(time.Hour))
	for i := range 2 {
		if _, err := outbox.ProcessOnce(ctx); err != nil {
			t.Fatalf("post-retry process %d: %v", i, err)
		}
	}
	want := []string{"row 2", "row 3", "row 3", "row 4"}
	if sender.sentCount() != len(want) {
		t.Fatalf("sent %d messages, want %d: %+v", sender.sentCount(), len(want), sender.sent)
	}
	for i, w := range want {
		if sender.sent[i].Text != w {
			t.Fatalf("sent[%d] = %q, want %q", i, sender.sent[i].Text, w)
		}
	}
	if state := rowState(t, db, "intents", "r3-3-i"); state != "sent" {
		t.Fatalf("row 4 final state = %q, want sent", state)
	}
}
