package delivery_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/delivery"
	"energy-mk/internal/identity"
	"energy-mk/internal/store"
)

func frozenKey(group string, total, index int) string {
	return frozenPrefix(group) + fmt.Sprintf("%010d:%010d", total, index)
}

var shutdownPublicationFields = map[string]string{
	"region": "mk", "operator": "obl", "queue": "1.1",
	"date_label": "2026-12-07", "snapshot_digest": "d1",
}

// TestExplicitCancelPartCancelsLaterSuccessors verifies that cancelling one
// pending part of a digest or publication continuation group atomically
// cancels every later part of that group while an accepted earlier part and
// unrelated or quiet groups stay untouched.
func TestExplicitCancelPartCancelsLaterSuccessors(t *testing.T) {
	user := identity.UserID(81)
	now := kyivTime(t, "2026-11-17 12:00")
	expires := now.Add(2 * time.Hour)
	cases := []struct {
		name, kind, group string
		extra             map[string]string
		digests           delivery.DigestFreshness
		publications      delivery.PublicationFreshness
	}{
		{name: "digest", kind: "digest", group: "digest-group|cancel-later",
			extra: digestIdentityFields, digests: &fakeDigestFreshness{}},
		{name: "publication", kind: "tomorrow_publication", group: "tompub-group|cancel-later",
			extra: shutdownPublicationFields, publications: &fakePublicationFreshness{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db := testDB(t)
			seedUser(t, db, user)
			seedBatchProfile(t, db, user)
			parts := []store.FrozenIntent{
				frozenPart("cx-1", tc.kind, identityPayload("row 2", tc.extra), tc.group, user, now, expires),
				frozenPart("cx-2", tc.kind, identityPayload("row 3", tc.extra), tc.group, user, now, expires),
				frozenPart("cx-3", tc.kind, identityPayload("row 4", tc.extra), tc.group, user, now, expires),
			}
			if _, dup, err := store.InsertFrozenIntents(context.Background(), db, tc.group, parts, nil); err != nil || dup {
				t.Fatalf("insert frozen parts: dup=%v err=%v", dup, err)
			}
			otherGroup := tc.group + "-other"
			if _, dup, err := store.InsertFrozenIntents(context.Background(), db, otherGroup, []store.FrozenIntent{
				frozenPart("cx-other", tc.kind, identityPayload("other", tc.extra), otherGroup, user, now.Add(time.Hour), expires),
			}, nil); err != nil || dup {
				t.Fatalf("insert unrelated part: dup=%v err=%v", dup, err)
			}
			if _, dup, err := store.InsertFrozenIntents(context.Background(), db, "quiet-group|cancel-later", []store.FrozenIntent{
				frozenPart("cx-quiet-1", "quiet_prewindow", `{"text":"q0","quiet":"suppress"}`, "quiet-group|cancel-later", user, now.Add(time.Hour), expires),
				frozenPart("cx-quiet-2", "quiet_prewindow", `{"text":"q1","quiet":"suppress"}`, "quiet-group|cancel-later", user, now.Add(time.Hour), expires),
			}, nil); err != nil || dup {
				t.Fatalf("insert quiet parts: dup=%v err=%v", dup, err)
			}

			sender := &fakeSender{}
			outbox := frozenOutboxWith(t, db, clock.NewFakeClock(now), sender,
				tc.digests, tc.publications, unlimitedPacer{})
			if _, err := outbox.ProcessOnce(context.Background()); err != nil {
				t.Fatalf("accept first part: %v", err)
			}
			if sender.sentCount() != 1 {
				t.Fatalf("sent %d parts, want only the accepted prefix", sender.sentCount())
			}

			cancelled, err := outbox.Cancel(context.Background(), frozenKey(tc.group, 3, 1))
			if err != nil || !cancelled {
				t.Fatalf("cancel part 2: cancelled=%v err=%v", cancelled, err)
			}
			if state := rowState(t, db, "intents", "cx-1-i"); state != "sent" {
				t.Fatalf("accepted prefix state = %q, want sent", state)
			}
			for _, id := range []string{"cx-2-i", "cx-3-i"} {
				if state := rowState(t, db, "intents", id); state != "cancelled" {
					t.Fatalf("successor intent %s = %q, want cancelled", id, state)
				}
			}
			for _, id := range []string{"cx-2-d", "cx-3-d"} {
				if state := rowState(t, db, "deliveries", id); state != "cancelled" {
					t.Fatalf("successor delivery %s = %q, want cancelled", id, state)
				}
			}
			if state := rowState(t, db, "intents", "cx-other-i"); state != "pending" {
				t.Fatalf("unrelated part = %q, want pending", state)
			}
			for _, id := range []string{"cx-quiet-1-i", "cx-quiet-2-i"} {
				if state := rowState(t, db, "intents", id); state != "pending" {
					t.Fatalf("quiet part %s = %q, want pending", id, state)
				}
			}
			if _, err := outbox.ProcessOnce(context.Background()); err != nil {
				t.Fatalf("post-cancel pass: %v", err)
			}
			if sender.sentCount() != 1 {
				t.Fatalf("cancelled successors were sent: %d sends", sender.sentCount())
			}
		})
	}
}

// TestExplicitCancelQuietPartLeavesSuccessorPending verifies that an explicit
// cancellation outside an ordered publication or digest group never cascades.
func TestExplicitCancelQuietPartLeavesSuccessorPending(t *testing.T) {
	user := identity.UserID(81)
	now := kyivTime(t, "2026-11-17 12:00")
	expires := now.Add(2 * time.Hour)
	group := "quiet-group|explicit"
	db := testDB(t)
	seedUser(t, db, user)
	seedBatchProfile(t, db, user)
	parts := []store.FrozenIntent{
		frozenPart("qx-1", "quiet_prewindow", `{"text":"q0","quiet":"suppress"}`, group, user, now, expires),
		frozenPart("qx-2", "quiet_prewindow", `{"text":"q1","quiet":"suppress"}`, group, user, now, expires),
	}
	if _, dup, err := store.InsertFrozenIntents(context.Background(), db, group, parts, nil); err != nil || dup {
		t.Fatalf("insert quiet parts: dup=%v err=%v", dup, err)
	}
	outbox := frozenOutboxWith(t, db, clock.NewFakeClock(now), &fakeSender{}, nil, nil, unlimitedPacer{})
	cancelled, err := outbox.Cancel(context.Background(), frozenKey(group, 2, 0))
	if err != nil || !cancelled {
		t.Fatalf("cancel quiet part: cancelled=%v err=%v", cancelled, err)
	}
	if state := rowState(t, db, "intents", "qx-1-i"); state != "cancelled" {
		t.Fatalf("cancelled quiet part = %q, want cancelled", state)
	}
	if state := rowState(t, db, "intents", "qx-2-i"); state != "pending" {
		t.Fatalf("quiet successor = %q, want pending", state)
	}
}

// TestExplicitCancelPartRollsBackSuccessorCancellation verifies that a
// successor-cancellation failure rolls the predecessor cancellation back
// instead of leaving a partial group.
func TestExplicitCancelPartRollsBackSuccessorCancellation(t *testing.T) {
	user := identity.UserID(81)
	now := kyivTime(t, "2026-11-17 12:00")
	expires := now.Add(2 * time.Hour)
	group := "digest-group|cancel-rollback"
	db := testDB(t)
	seedUser(t, db, user)
	seedBatchProfile(t, db, user)
	parts := []store.FrozenIntent{
		frozenPart("rb-1", "digest", identityPayload("row 2", digestIdentityFields), group, user, now, expires),
		frozenPart("rb-2", "digest", identityPayload("row 3", digestIdentityFields), group, user, now, expires),
		frozenPart("rb-3", "digest", identityPayload("row 4", digestIdentityFields), group, user, now, expires),
	}
	if _, dup, err := store.InsertFrozenIntents(context.Background(), db, group, parts, nil); err != nil || dup {
		t.Fatalf("insert frozen parts: dup=%v err=%v", dup, err)
	}
	outbox := frozenOutboxWith(t, db, clock.NewFakeClock(now), &fakeSender{},
		&fakeDigestFreshness{}, nil, unlimitedPacer{})
	if _, err := outbox.ProcessOnce(context.Background()); err != nil {
		t.Fatalf("accept first part: %v", err)
	}
	if _, err := db.Exec(`CREATE TRIGGER fail_frozen_successor BEFORE UPDATE ON intents
		WHEN OLD.id='rb-3-i' BEGIN SELECT RAISE(ABORT,'blocked'); END;`); err != nil {
		t.Fatalf("create rollback trigger: %v", err)
	}
	cancelled, err := outbox.Cancel(context.Background(), frozenKey(group, 3, 1))
	if err == nil || cancelled {
		t.Fatalf("cancel with blocked successor: cancelled=%v err=%v, want rollback error", cancelled, err)
	}
	if state := rowState(t, db, "intents", "rb-1-i"); state != "sent" {
		t.Fatalf("accepted prefix = %q, want sent", state)
	}
	for _, id := range []string{"rb-2-i", "rb-3-i"} {
		if state := rowState(t, db, "intents", id); state != "pending" {
			t.Fatalf("intent %s after rollback = %q, want pending", id, state)
		}
	}
	for _, id := range []string{"rb-2-d", "rb-3-d"} {
		if state := rowState(t, db, "deliveries", id); state != "pending" {
			t.Fatalf("delivery %s after rollback = %q, want pending", id, state)
		}
	}
}

// TestShutdownBetweenClaimsCancelsUnclaimedContinuations verifies that a
// shutdown detected before the next claim cancels unclaimed continuation parts
// of both ordered group kinds, keeps accepted parts, and leaves no unsent part
// to resume on restart. Quiet and not-yet-started publication groups survive.
func TestShutdownBetweenClaimsCancelsUnclaimedContinuations(t *testing.T) {
	user := identity.UserID(81)
	now := kyivTime(t, "2026-11-17 12:00")
	expires := now.Add(2 * time.Hour)
	cases := []struct {
		name, kind, group string
		extra             map[string]string
		digests           delivery.DigestFreshness
		publications      delivery.PublicationFreshness
	}{
		{name: "digest", kind: "digest", group: "digest-group|shutdown-between",
			extra: digestIdentityFields, digests: &fakeDigestFreshness{}},
		{name: "publication", kind: "tomorrow_publication", group: "tompub-group|shutdown-between",
			extra: shutdownPublicationFields, publications: &fakePublicationFreshness{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db := testDB(t)
			seedUser(t, db, user)
			seedBatchProfile(t, db, user)
			parts := []store.FrozenIntent{
				frozenPart("sd-1", tc.kind, identityPayload("row 2", tc.extra), tc.group, user, now, expires),
				frozenPart("sd-2", tc.kind, identityPayload("row 3", tc.extra), tc.group, user, now, expires),
				frozenPart("sd-3", tc.kind, identityPayload("row 4", tc.extra), tc.group, user, now, expires),
			}
			if _, dup, err := store.InsertFrozenIntents(context.Background(), db, tc.group, parts, nil); err != nil || dup {
				t.Fatalf("insert frozen parts: dup=%v err=%v", dup, err)
			}
			if _, dup, err := store.InsertFrozenIntents(context.Background(), db, "quiet-group|shutdown-between", []store.FrozenIntent{
				frozenPart("sd-quiet-1", "quiet_prewindow", `{"text":"q0","quiet":"suppress"}`, "quiet-group|shutdown-between", user, now.Add(time.Hour), expires),
				frozenPart("sd-quiet-2", "quiet_prewindow", `{"text":"q1","quiet":"suppress"}`, "quiet-group|shutdown-between", user, now.Add(time.Hour), expires),
			}, nil); err != nil || dup {
				t.Fatalf("insert quiet parts: dup=%v err=%v", dup, err)
			}
			if tc.kind == "tomorrow_publication" {
				if _, dup, err := store.InsertFrozenIntents(context.Background(), db, "tompub-group|not-started", []store.FrozenIntent{
					frozenPart("sd-future-1", tc.kind, identityPayload("future 1", tc.extra), "tompub-group|not-started", user, now.Add(time.Hour), expires),
					frozenPart("sd-future-2", tc.kind, identityPayload("future 2", tc.extra), "tompub-group|not-started", user, now.Add(time.Hour), expires),
				}, nil); err != nil || dup {
					t.Fatalf("insert not-started publication parts: dup=%v err=%v", dup, err)
				}
			}

			sender := &fakeSender{}
			outbox := frozenOutboxWith(t, db, clock.NewFakeClock(now), sender,
				tc.digests, tc.publications, unlimitedPacer{})
			if _, err := outbox.ProcessOnce(context.Background()); err != nil {
				t.Fatalf("accept first part: %v", err)
			}
			if sender.sentCount() != 1 {
				t.Fatalf("sent %d parts, want only the accepted prefix", sender.sentCount())
			}

			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			if _, err := outbox.ProcessOnce(ctx); !errors.Is(err, context.Canceled) {
				t.Fatalf("shutdown pass error = %v, want context.Canceled", err)
			}
			if state := rowState(t, db, "intents", "sd-1-i"); state != "sent" {
				t.Fatalf("accepted prefix = %q, want sent", state)
			}
			for _, id := range []string{"sd-2-i", "sd-3-i"} {
				if state := rowState(t, db, "intents", id); state != "cancelled" {
					t.Fatalf("unclaimed continuation %s = %q, want cancelled", id, state)
				}
			}
			for _, id := range []string{"sd-2-d", "sd-3-d"} {
				if state := rowState(t, db, "deliveries", id); state != "cancelled" {
					t.Fatalf("unclaimed continuation delivery %s = %q, want cancelled", id, state)
				}
			}
			for _, id := range []string{"sd-quiet-1-i", "sd-quiet-2-i"} {
				if state := rowState(t, db, "intents", id); state != "pending" {
					t.Fatalf("quiet part %s = %q, want pending", id, state)
				}
			}
			if tc.kind == "tomorrow_publication" {
				for _, id := range []string{"sd-future-1-i", "sd-future-2-i"} {
					if state := rowState(t, db, "intents", id); state != "pending" {
						t.Fatalf("not-started publication part %s = %q, want pending", id, state)
					}
				}
			}

			restartedSender := &fakeSender{}
			restarted := frozenOutboxWith(t, db, clock.NewFakeClock(now), restartedSender,
				tc.digests, tc.publications, unlimitedPacer{})
			if _, err := restarted.ProcessOnce(context.Background()); err != nil {
				t.Fatalf("restart pass: %v", err)
			}
			if restartedSender.sentCount() != 0 {
				t.Fatalf("unsent continuation resumed after restart: %d sends", restartedSender.sentCount())
			}
		})
	}
}
