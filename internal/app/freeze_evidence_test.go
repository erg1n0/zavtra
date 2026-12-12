package app

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/store"
)

// Task 5.5 acceptance evidence for decisions that the earlier FreezeGroup
// tests did not pin: a complete held group is still a duplicate, a legacy key
// in a non-promise state does not block freezing, suppression is re-evaluated
// after the blocker settles, an incomplete committed group fails closed, and
// each frozen part inherits the evaluator's expiry.

func freezeHeldGroup(t *testing.T, db *sql.DB) {
	t.Helper()
	execBatchSQL(t, db, `UPDATE intents SET state='held' WHERE dedup_key LIKE ?`, hexGroupPrefix(freezeGroupKey)+"%")
}

func TestFreezeGroupDuplicateOfHeldSet(t *testing.T) {
	db := openDigestScopeDB(t)
	seedFreezeProfile(t, db, 1, 1)
	freeze := newFreezeIntents(t, db)
	parts := []alert.Intent{freezePublicationPart(t, "digest-1"), freezePublicationPart(t, "digest-2")}
	ctx := context.Background()
	outcome, err := freeze.FreezeGroup(ctx, freezeGroupKey, parts)
	if err != nil || outcome != alert.FreezeInserted {
		t.Fatalf("initial freeze = %v, %v; want inserted", outcome, err)
	}
	freezeHeldGroup(t, db)
	outcome, err = freeze.FreezeGroup(ctx, freezeGroupKey, parts)
	if err != nil || outcome != alert.FreezeDuplicate {
		t.Fatalf("held re-freeze = %v, %v; want duplicate", outcome, err)
	}
	if intents, deliveries := countFreezeRows(t, db, freezeGroupKey); intents != 2 || deliveries != 2 {
		t.Fatalf("held group changed to %d intents/%d deliveries", intents, deliveries)
	}
	var state string
	if err := db.QueryRow(`SELECT state FROM intents WHERE dedup_key LIKE ? ORDER BY dedup_key LIMIT 1`,
		hexGroupPrefix(freezeGroupKey)+"%").Scan(&state); err != nil {
		t.Fatalf("read held state: %v", err)
	}
	if state != "held" {
		t.Fatalf("re-freeze rewrote held state to %q", state)
	}
}

func TestFreezeGroupNonPromiseLegacyKeyFreezes(t *testing.T) {
	db := openDigestScopeDB(t)
	seedFreezeProfile(t, db, 1, 1)
	for _, state := range []string{"cancelled", "expired", "failed", "blocked", "skipped"} {
		t.Run(state, func(t *testing.T) {
			db := openDigestScopeDB(t)
			seedFreezeProfile(t, db, 1, 1)
			insertFreezeBlocker(t, db, "legacy-"+state, "miyinvertor", state, "")
			execBatchSQL(t, db, `UPDATE intents SET dedup_key='tompub|p1|miyinvertor|2026-11-24' WHERE id=?`, "legacy-"+state)
			outcome, err := newFreezeIntents(t, db).FreezeGroup(context.Background(), freezeGroupKey,
				[]alert.Intent{freezePublicationPart(t, "digest-1")})
			if err != nil || outcome != alert.FreezeInserted {
				t.Fatalf("freeze with legacy %s = %v, %v; want inserted", state, outcome, err)
			}
			if intents, deliveries := countFreezeRows(t, db, freezeGroupKey); intents != 1 || deliveries != 1 {
				t.Fatalf("legacy %s froze %d/%d rows, want 1/1", state, intents, deliveries)
			}
		})
	}
}

func TestFreezeGroupSuppressionReevaluatedAfterBlockerSettles(t *testing.T) {
	db := openDigestScopeDB(t)
	seedFreezeProfile(t, db, 1, 1)
	subject, err := alert.EventSubject(alert.KindTomorrowPublication, alert.Payload{
		Region: "mykolaiv", Operator: "obl", Queue: "1.1", DateLabel: "2026-11-24",
	})
	if err != nil {
		t.Fatalf("derive subject: %v", err)
	}
	insertFreezeBlocker(t, db, "foreign-sent", "other", "sent", subject)
	freeze := newFreezeIntents(t, db)
	parts := []alert.Intent{freezePublicationPart(t, "digest-1"), freezePublicationPart(t, "digest-2")}
	ctx := context.Background()
	outcome, err := freeze.FreezeGroup(ctx, freezeGroupKey, parts)
	if err != nil || outcome != alert.FreezeSuppressed {
		t.Fatalf("suppressed freeze = %v, %v", outcome, err)
	}
	if intents, _ := countFreezeRows(t, db, freezeGroupKey); intents != 0 {
		t.Fatalf("suppressed freeze inserted %d rows", intents)
	}
	// A later evaluation re-runs the decision in a fresh transaction: once the
	// foreign promise is no longer held, the same group freezes normally.
	execBatchSQL(t, db, `UPDATE intents SET state='cancelled' WHERE id='foreign-sent'`)
	outcome, err = freeze.FreezeGroup(ctx, freezeGroupKey, parts)
	if err != nil || outcome != alert.FreezeInserted {
		t.Fatalf("re-evaluated freeze = %v, %v; want inserted", outcome, err)
	}
	if intents, deliveries := countFreezeRows(t, db, freezeGroupKey); intents != 2 || deliveries != 2 {
		t.Fatalf("re-evaluated freeze inserted %d/%d rows, want 2/2", intents, deliveries)
	}
}

func TestFreezeGroupIncompleteCommittedSetFailsClosed(t *testing.T) {
	db := openDigestScopeDB(t)
	seedFreezeProfile(t, db, 1, 1)
	freeze := newFreezeIntents(t, db)
	parts := []alert.Intent{freezePublicationPart(t, "digest-1"), freezePublicationPart(t, "digest-2")}
	if outcome, err := freeze.FreezeGroup(context.Background(), freezeGroupKey, parts); err != nil || outcome != alert.FreezeInserted {
		t.Fatalf("initial freeze = %v, %v", outcome, err)
	}
	execBatchSQL(t, db, `DELETE FROM deliveries WHERE id LIKE ?`, hexGroupPrefix(freezeGroupKey)+"%d1")
	execBatchSQL(t, db, `DELETE FROM intents WHERE dedup_key LIKE ?`, hexGroupPrefix(freezeGroupKey)+"%0000000000")
	outcome, err := freeze.FreezeGroup(context.Background(), freezeGroupKey, parts)
	if !errors.Is(err, store.ErrIncompleteFrozenIntents) {
		t.Fatalf("incomplete freeze = %v, %v; want ErrIncompleteFrozenIntents", outcome, err)
	}
	if intents, deliveries := countFreezeRows(t, db, freezeGroupKey); intents != 1 || deliveries != 1 {
		t.Fatalf("incomplete group rewritten to %d/%d rows", intents, deliveries)
	}
}

func TestFreezeGroupPartExpiryMatchesEvaluator(t *testing.T) {
	db := openDigestScopeDB(t)
	seedFreezeProfile(t, db, 1, 1)
	parts := []alert.Intent{freezePublicationPart(t, "digest-1"), freezePublicationPart(t, "digest-2")}
	for index := range parts {
		parts[index].ExpiresAt = batchPrepareNow.Add(time.Duration(index+2) * time.Hour)
	}
	if outcome, err := newFreezeIntents(t, db).FreezeGroup(context.Background(), freezeGroupKey, parts); err != nil || outcome != alert.FreezeInserted {
		t.Fatalf("freeze = %v, %v", outcome, err)
	}
	rows, err := db.Query(`SELECT expires_at FROM intents WHERE dedup_key LIKE ? ORDER BY dedup_key`, hexGroupPrefix(freezeGroupKey)+"%")
	if err != nil {
		t.Fatalf("read expiry: %v", err)
	}
	defer rows.Close()
	index := 0
	for rows.Next() {
		var got string
		if err := rows.Scan(&got); err != nil {
			t.Fatalf("scan expiry: %v", err)
		}
		if want := formatTime(parts[index].ExpiresAt); got != want {
			t.Fatalf("part %d expiry = %q, want %q", index, got, want)
		}
		index++
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate expiry: %v", err)
	}
	if index != len(parts) {
		t.Fatalf("read %d parts, want %d", index, len(parts))
	}
}
