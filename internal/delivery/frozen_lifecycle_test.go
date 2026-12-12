package delivery_test

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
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

// cancelPacer fails the pacing gate immediately, which is the condition that
// drives releaseUnsent for a claimed part that never reached the transport.
type cancelPacer struct{}

func (cancelPacer) Wait(context.Context, identity.ChatID) error { return context.Canceled }

// frozenOutboxWith builds an outbox with an explicit clock and pacer while
// keeping the freshness seams the frozen multipart tests use.
func frozenOutboxWith(t *testing.T, db *sql.DB, clk clock.Clock, sender delivery.Sender,
	digests delivery.DigestFreshness, publications delivery.PublicationFreshness,
	pacer delivery.Pacer) *delivery.Outbox {
	t.Helper()
	outbox, err := delivery.NewOutbox(db, delivery.Options{
		Clock:        clk,
		Sender:       sender,
		Recipients:   newFakeRecipients(identity.UserID(81)),
		Batch:        nil,
		Digests:      digests,
		Publications: publications,
		Logger:       slog.New(slog.DiscardHandler),
		Config:       delivery.Config{Location: kyivTime(t, "2026-11-17 12:00").Location(), BatchSize: 1},
		Pacer:        pacer,
	})
	if err != nil {
		t.Fatalf("new outbox: %v", err)
	}
	return outbox
}

// A held earlier part keeps every later part unclaimable. Once the blocking
// intent is cancelled, resolveHeldIntents releases the whole held set and the
// group resumes in ascending order. This is the held-release counterpart of
// the ordinary unsettled-predecessor ordering test.
func TestFrozenGroupHeldPredecessorBlocksAndReleases(t *testing.T) {
	user := identity.UserID(81)
	now := kyivTime(t, "2026-11-17 12:00")
	expires := now.Add(4 * time.Hour)
	group := "digest-group|held-order"
	db := testDB(t)
	seedUser(t, db, user)
	seedBatchProfile(t, db, user)
	ctx := context.Background()

	sender := &fakeSender{}
	outbox := frozenOutboxWith(t, db, clock.NewFakeClock(now), sender,
		&fakeDigestFreshness{}, nil, unlimitedPacer{})
	// The blocker is a not-yet-due pending digest: it cannot dispatch on the
	// first pass, but cancelling it is provably unsent and releases the held
	// set, matching the held-release counterpart's future blocker.
	if _, err := outbox.Enqueue(ctx, delivery.EnqueueRequest{
		Key: "blocker", UserID: user, ChatID: identity.ChatID(user),
		ProfileID: "p", Kind: "digest", Text: "blocker",
		NotBefore: now.Add(30 * time.Minute), ExpiresAt: expires,
	}); err != nil {
		t.Fatalf("enqueue blocker: %v", err)
	}
	parts := []store.FrozenIntent{
		frozenPart("held-first", "digest", identityPayload("row 2", digestIdentityFields), group, user, now, expires),
		frozenPart("held-second", "digest", identityPayload("row 3", digestIdentityFields), group, user, now, expires),
		frozenPart("held-third", "digest", identityPayload("row 4", digestIdentityFields), group, user, now, expires),
	}
	if _, dup, err := store.InsertFrozenIntents(ctx, db, group, parts, nil); err != nil || dup {
		t.Fatalf("insert frozen parts: dup=%v err=%v", dup, err)
	}
	prefix := frozenPrefix(group)
	if _, err := db.Exec(`UPDATE intents SET state='held', blocking_intent_id=(SELECT id FROM intents WHERE dedup_key='blocker')
		WHERE dedup_key >= ? AND dedup_key < ?`, prefix, prefix+"~"); err != nil {
		t.Fatalf("hold whole frozen set: %v", err)
	}

	// An earlier held part blocks the later parts even though all three are due.
	if _, err := outbox.ProcessOnce(ctx); err != nil {
		t.Fatalf("process with held predecessor: %v", err)
	}
	if sender.sentCount() != 0 {
		t.Fatalf("later part claimed while predecessor held: sent %d", sender.sentCount())
	}
	cancelled, err := outbox.Cancel(ctx, "blocker")
	if err != nil || !cancelled {
		t.Fatalf("cancel blocker: cancelled=%v err=%v", cancelled, err)
	}
	for _, id := range []string{"held-first-i", "held-second-i", "held-third-i"} {
		if state := rowState(t, db, "intents", id); state != "pending" {
			t.Fatalf("held part %s state = %q, want pending after release", id, state)
		}
	}
	for i := 0; i < 3; i++ {
		if _, err := outbox.ProcessOnce(ctx); err != nil {
			t.Fatalf("process released part %d: %v", i, err)
		}
	}
	if sender.sentCount() != 3 {
		t.Fatalf("sent %d released parts, want 3", sender.sentCount())
	}
	for i, want := range []string{"row 2", "row 3", "row 4"} {
		if sender.sent[i].Text != want {
			t.Fatalf("released part %d text = %q, want %q", i, sender.sent[i].Text, want)
		}
	}
}

// A retryable transport failure requeues only the failing part: its successors
// stay unclaimable until the retry succeeds. An ambiguous outcome is terminal
// without retry and cancels every later sibling in the same transaction.
func TestFrozenGroupRetryAndTerminalOutcomes(t *testing.T) {
	user := identity.UserID(81)
	now := kyivTime(t, "2026-11-17 12:00")
	expires := now.Add(4 * time.Hour)

	t.Run("retryable failure retries only that part", func(t *testing.T) {
		db := testDB(t)
		seedUser(t, db, user)
		seedBatchProfile(t, db, user)
		group := "digest-group|retry"
		parts := []store.FrozenIntent{
			frozenPart("retry-first", "digest", identityPayload("row 2", digestIdentityFields), group, user, now, expires),
			frozenPart("retry-second", "digest", identityPayload("row 3", digestIdentityFields), group, user, now, expires),
		}
		if _, dup, err := store.InsertFrozenIntents(context.Background(), db, group, parts, nil); err != nil || dup {
			t.Fatalf("insert frozen parts: dup=%v err=%v", dup, err)
		}
		sender := &fakeSender{behaviour: []func() (delivery.SendResult, error){
			func() (delivery.SendResult, error) {
				return delivery.SendResult{}, delivery.RateLimited(0, errors.New("429"))
			},
			func() (delivery.SendResult, error) { return delivery.SendResult{MessageID: 2}, nil },
			func() (delivery.SendResult, error) { return delivery.SendResult{MessageID: 3}, nil },
		}}
		clk := clock.NewFakeClock(now)
		outbox := frozenOutboxWith(t, db, clk, sender, &fakeDigestFreshness{}, nil, unlimitedPacer{})
		ctx := context.Background()
		first, err := outbox.ProcessOnce(ctx)
		if err != nil {
			t.Fatalf("first attempt: %v", err)
		}
		if first.Retried == 0 {
			t.Fatalf("first attempt = %+v, want retried", first)
		}
		if sender.sentCount() != 1 || sender.sent[0].Text != "row 2" {
			t.Fatalf("retry sent %d parts, want only row 2: %+v", sender.sentCount(), sender.sent)
		}
		if state := rowState(t, db, "intents", "retry-second-i"); state != "pending" {
			t.Fatalf("successor state after retry = %q, want pending", state)
		}
		var reason, terminalAt sql.NullString
		if err := db.QueryRow(`SELECT terminal_reason_code,terminal_at FROM deliveries WHERE id='retry-second-d'`).Scan(&reason, &terminalAt); err != nil {
			t.Fatal(err)
		}
		if reason.Valid || terminalAt.Valid {
			t.Fatalf("retry successor acquired terminal facts: reason=%v terminal=%v", reason, terminalAt)
		}
		clk.Set(now.Add(time.Hour))
		for i := 0; i < 2; i++ {
			if _, err := outbox.ProcessOnce(ctx); err != nil {
				t.Fatalf("post-retry process %d: %v", i, err)
			}
		}
		if sender.sentCount() != 3 || sender.sent[1].Text != "row 2" || sender.sent[2].Text != "row 3" {
			t.Fatalf("retry replay order: %+v", sender.sent)
		}
	})

	for _, tc := range []struct {
		name  string
		kind  string
		group string
		extra map[string]string
		err   error
	}{
		{name: "digest permanent failure cancels tail", kind: "digest", group: "digest-group|fail",
			extra: digestIdentityFields, err: delivery.Permanent(errors.New("400"))},
		{name: "publication ambiguous cancels tail", kind: "tomorrow_publication", group: "tompub-group|fail",
			extra: map[string]string{"region": "mk", "operator": "obl", "queue": "1.1",
				"date_label": "2026-12-07", "snapshot_digest": "d1"},
			err: delivery.Ambiguous(errors.New("502"))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := testDB(t)
			seedUser(t, db, user)
			seedBatchProfile(t, db, user)
			parts := []store.FrozenIntent{
				frozenPart("term-first", tc.kind, identityPayload("row 2", tc.extra), tc.group, user, now, expires),
				frozenPart("term-second", tc.kind, identityPayload("row 3", tc.extra), tc.group, user, now, expires),
			}
			if _, dup, err := store.InsertFrozenIntents(context.Background(), db, tc.group, parts, nil); err != nil || dup {
				t.Fatalf("insert frozen parts: dup=%v err=%v", dup, err)
			}
			sender := &fakeSender{behaviour: []func() (delivery.SendResult, error){
				func() (delivery.SendResult, error) { return delivery.SendResult{}, tc.err },
			}}
			outbox := frozenOutboxWith(t, db, clock.NewFakeClock(now), sender,
				&fakeDigestFreshness{}, &fakePublicationFreshness{}, unlimitedPacer{})
			if _, err := outbox.ProcessOnce(context.Background()); err != nil {
				t.Fatalf("terminal attempt: %v", err)
			}
			if sender.sentCount() != 1 {
				t.Fatalf("terminal attempt sent %d parts, want only the predecessor", sender.sentCount())
			}
			if state := rowState(t, db, "intents", "term-first-i"); state != "failed" && state != "uncertain" {
				t.Fatalf("predecessor intent state = %q, want failed/uncertain", state)
			}
			if state := rowState(t, db, "intents", "term-second-i"); state != "cancelled" {
				t.Fatalf("successor intent state = %q, want cancelled", state)
			}
			if state := rowState(t, db, "deliveries", "term-second-d"); state != "cancelled" {
				t.Fatalf("successor delivery state = %q, want cancelled", state)
			}
		})
	}
}

func TestFrozenTailFailureRollsBackPredecessorSettlement(t *testing.T) {
	user := identity.UserID(81)
	now := kyivTime(t, "2026-11-17 12:00")
	db := testDB(t)
	seedUser(t, db, user)
	seedBatchProfile(t, db, user)
	group := "digest-group|rollback"
	parts := []store.FrozenIntent{
		frozenPart("rollback-first", "digest", identityPayload("first", digestIdentityFields), group, user, now, now.Add(time.Hour)),
		frozenPart("rollback-second", "digest", identityPayload("second", digestIdentityFields), group, user, now, now.Add(time.Hour)),
	}
	if _, dup, err := store.InsertFrozenIntents(context.Background(), db, group, parts, nil); err != nil || dup {
		t.Fatalf("insert frozen group: dup=%v err=%v", dup, err)
	}
	if _, err := db.Exec(`CREATE TRIGGER reject_tail BEFORE UPDATE OF state ON deliveries
WHEN OLD.id='rollback-second-d' AND NEW.state='cancelled'
BEGIN SELECT RAISE(ABORT,'injected failure'); END`); err != nil {
		t.Fatal(err)
	}
	sender := &fakeSender{behaviour: []func() (delivery.SendResult, error){
		func() (delivery.SendResult, error) {
			return delivery.SendResult{}, delivery.Permanent(errors.New("rejected"))
		},
	}}
	outbox := frozenOutboxWith(t, db, clock.NewFakeClock(now), sender, &fakeDigestFreshness{}, nil, unlimitedPacer{})
	if _, err := outbox.ProcessOnce(context.Background()); err == nil {
		t.Fatal("tail failure must fail settlement")
	}
	if state := rowState(t, db, "intents", "rollback-first-i"); state != "sending" {
		t.Fatalf("predecessor state after rollback = %s, want sending", state)
	}
	if state := rowState(t, db, "deliveries", "rollback-second-d"); state != "pending" {
		t.Fatalf("tail state after rollback = %s, want pending", state)
	}
	var reason sql.NullString
	if err := db.QueryRow(`SELECT terminal_reason_code FROM deliveries WHERE id='rollback-second-d'`).Scan(&reason); err != nil || reason.Valid {
		t.Fatalf("tail terminal reason after rollback = %v err=%v", reason, err)
	}
}

// A shutdown during pacing leaves a claimed part unsent. releaseUnsent must
// settle that part and cancel its later siblings for both publication and
// digest groups, and no unsent part may be resumed by a later pass.
func TestFrozenGroupShutdownCancelsUnsentTails(t *testing.T) {
	user := identity.UserID(81)
	now := kyivTime(t, "2026-11-17 12:00")
	expires := now.Add(4 * time.Hour)
	for _, tc := range []struct {
		name, kind, group string
		extra             map[string]string
	}{
		{name: "digest", kind: "digest", group: "digest-group|shutdown", extra: digestIdentityFields},
		{name: "publication", kind: "tomorrow_publication", group: "tompub-group|shutdown",
			extra: map[string]string{"region": "mk", "operator": "obl", "queue": "1.1",
				"date_label": "2026-12-07", "snapshot_digest": "d1"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := testDB(t)
			seedUser(t, db, user)
			seedBatchProfile(t, db, user)
			parts := []store.FrozenIntent{
				frozenPart("shut-first", tc.kind, identityPayload("row 2", tc.extra), tc.group, user, now, expires),
				frozenPart("shut-second", tc.kind, identityPayload("row 3", tc.extra), tc.group, user, now, expires),
			}
			if _, dup, err := store.InsertFrozenIntents(context.Background(), db, tc.group, parts, nil); err != nil || dup {
				t.Fatalf("insert frozen parts: dup=%v err=%v", dup, err)
			}
			sender := &fakeSender{}
			outbox := frozenOutboxWith(t, db, clock.NewFakeClock(now), sender,
				&fakeDigestFreshness{}, &fakePublicationFreshness{}, cancelPacer{})
			ctx := context.Background()
			if _, err := outbox.ProcessOnce(ctx); err != nil {
				t.Fatalf("shutdown pass: %v", err)
			}
			if sender.sentCount() != 0 {
				t.Fatalf("shutdown part reached transport: %d sends", sender.sentCount())
			}
			if state := rowState(t, db, "intents", "shut-first-i"); state != "cancelled" {
				t.Fatalf("unsent predecessor state = %q, want cancelled", state)
			}
			if state := rowState(t, db, "intents", "shut-second-i"); state != "cancelled" {
				t.Fatalf("unsent successor state = %q, want cancelled", state)
			}
			if _, err := outbox.ProcessOnce(ctx); err != nil {
				t.Fatalf("post-shutdown pass: %v", err)
			}
			if sender.sentCount() != 0 {
				t.Fatalf("unsent part resumed after shutdown: %d sends", sender.sentCount())
			}
		})
	}
}

func TestShutdownFrozenCancellationCommitsBoundedChunks(t *testing.T) {
	ctx := context.Background()
	db := testDB(t)
	user := identity.UserID(81)
	seedUser(t, db, user)
	seedBatchProfile(t, db, user)
	now := kyivTime(t, "2026-11-17 12:00")
	group := "digest-group|shutdown-bounded"
	parts := make([]store.FrozenIntent, 205)
	for i := range parts {
		parts[i] = frozenPart(fmt.Sprintf("bounded-%03d", i), "digest", identityPayload("tail", digestIdentityFields), group, user, now, now.Add(time.Hour))
	}
	if _, dup, err := store.InsertFrozenIntents(ctx, db, group, parts, nil); err != nil || dup {
		t.Fatalf("insert frozen group: dup=%v err=%v", dup, err)
	}
	// A later chunk fails; the first 100 decisions must remain committed.
	if _, err := db.Exec(`CREATE TRIGGER stop_second_chunk BEFORE UPDATE OF state ON deliveries
WHEN NEW.state='cancelled' AND (SELECT count(*) FROM deliveries WHERE state='cancelled') >= 100
BEGIN SELECT RAISE(ABORT, 'injected chunk failure'); END`); err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	outbox := terminalEvidenceOutbox(t, db, now, &fakeSender{}, newFakeRecipients(user), unlimitedPacer{}, &logs)
	if err := outbox.CancelShutdownContinuations(ctx); err == nil {
		t.Fatal("expected second chunk failure")
	}
	var cancelled int
	if err := db.QueryRow(`SELECT count(*) FROM deliveries WHERE state='cancelled'`).Scan(&cancelled); err != nil {
		t.Fatal(err)
	}
	if cancelled != 100 {
		t.Fatalf("committed cancellations = %d, want 100", cancelled)
	}
	if got := strings.Count(logs.String(), "delivery terminal cancellation"); got != 100 {
		t.Fatalf("committed cancellation records = %d, want 100", got)
	}
	if _, err := db.Exec(`DROP TRIGGER stop_second_chunk`); err != nil {
		t.Fatal(err)
	}
	if err := outbox.CancelShutdownContinuations(ctx); err != nil {
		t.Fatalf("resume shutdown cleanup: %v", err)
	}
	if err := db.QueryRow(`SELECT count(*) FROM deliveries WHERE state='cancelled' AND terminal_reason_code='shutdown'`).Scan(&cancelled); err != nil {
		t.Fatal(err)
	}
	if cancelled != len(parts) {
		t.Fatalf("shutdown cancellations = %d, want %d", cancelled, len(parts))
	}
	if got := strings.Count(logs.String(), "delivery terminal cancellation"); got != len(parts) {
		t.Fatalf("cancellation records = %d, want %d", got, len(parts))
	}
}

// When a later publication part is superseded, the group remains visible as a
// partial result: the accepted prefix stays sent while every remaining part is
// cancelled. Accepted part text is never rewritten.
func TestSupersededPublicationLeavesPartialGroupVisible(t *testing.T) {
	user := identity.UserID(81)
	now := kyivTime(t, "2026-11-17 12:00")
	expires := now.Add(4 * time.Hour)
	group := "tompub-group|partial"
	extra := map[string]string{"region": "mk", "operator": "obl", "queue": "1.1",
		"date_label": "2026-12-07", "snapshot_digest": "d1"}
	db := testDB(t)
	seedUser(t, db, user)
	seedBatchProfile(t, db, user)
	parts := []store.FrozenIntent{
		frozenPart("partial-first", "tomorrow_publication", identityPayload("part 1", extra), group, user, now, expires),
		frozenPart("partial-second", "tomorrow_publication", identityPayload("part 2", extra), group, user, now, expires),
		frozenPart("partial-third", "tomorrow_publication", identityPayload("part 3", extra), group, user, now, expires),
	}
	if _, dup, err := store.InsertFrozenIntents(context.Background(), db, group, parts, nil); err != nil || dup {
		t.Fatalf("insert frozen parts: dup=%v err=%v", dup, err)
	}
	sender := &fakeSender{}
	publications := &fakePublicationFreshness{}
	outbox := frozenOutboxWith(t, db, clock.NewFakeClock(now), sender, nil, publications, unlimitedPacer{})
	ctx := context.Background()
	if _, err := outbox.ProcessOnce(ctx); err != nil {
		t.Fatalf("accepted prefix: %v", err)
	}
	if state := rowState(t, db, "intents", "partial-first-i"); state != "sent" {
		t.Fatalf("accepted prefix state = %q, want sent", state)
	}
	if sender.sentCount() != 1 || sender.sent[0].Text != "part 1" {
		t.Fatalf("accepted prefix text changed: %+v", sender.sent)
	}

	publications.supersede = true
	if _, err := outbox.ProcessOnce(ctx); err != nil {
		t.Fatalf("superseded part: %v", err)
	}
	for _, id := range []string{"partial-second-i", "partial-third-i"} {
		if state := rowState(t, db, "intents", id); state != "cancelled" {
			t.Fatalf("tail part %s state = %q, want cancelled", id, state)
		}
	}
	if sender.sentCount() != 1 || sender.sent[0].Text != "part 1" {
		t.Fatalf("accepted part text rewritten after supersession: %+v", sender.sent)
	}
}
