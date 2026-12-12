package app

import (
	"context"
	"testing"

	"energy-mk/internal/alert"
)

// A re-evaluated multipart publication reuses the persisted group: even when
// the renderer would produce different text, FreezeGroup reports a duplicate,
// inserts nothing, and never rewrites the accepted parts. A publication that
// fits one message keeps the legacy tompub| key and path.
func TestPersistedMultipartPublicationReevaluation(t *testing.T) {
	db := openDigestScopeDB(t)
	seedFreezeProfile(t, db, 1, 1)
	freeze := newFreezeIntents(t, db)
	ctx := context.Background()
	parts := []alert.Intent{freezePublicationPart(t, "digest-1"), freezePublicationPart(t, "digest-2")}
	if outcome, err := freeze.FreezeGroup(ctx, freezeGroupKey, parts); err != nil || outcome != alert.FreezeInserted {
		t.Fatalf("initial freeze = %v, %v", outcome, err)
	}
	var before []string
	rows, err := db.Query(`SELECT dedup_key, payload FROM intents WHERE dedup_key LIKE ? ORDER BY dedup_key`, hexGroupPrefix(freezeGroupKey)+"%")
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var key, payload string
		if err := rows.Scan(&key, &payload); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		before = append(before, key, payload)
	}
	if err := rows.Err(); err != nil || rows.Close() != nil {
		t.Fatalf("read persisted parts: %v", err)
	}
	changed := []alert.Intent{freezePublicationPart(t, "changed-1"), freezePublicationPart(t, "changed-2")}
	if outcome, err := freeze.FreezeGroup(ctx, freezeGroupKey, changed); err != nil || outcome != alert.FreezeDuplicate {
		t.Fatalf("re-evaluation = %v, %v; want duplicate", outcome, err)
	}
	var after []string
	rows, err = db.Query(`SELECT dedup_key, payload FROM intents WHERE dedup_key LIKE ? ORDER BY dedup_key`, hexGroupPrefix(freezeGroupKey)+"%")
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var key, payload string
		if err := rows.Scan(&key, &payload); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		after = append(after, key, payload)
	}
	if err := rows.Err(); err != nil || rows.Close() != nil {
		t.Fatalf("read re-evaluated parts: %v", err)
	}
	if len(before) != 4 || len(after) != len(before) {
		t.Fatalf("persisted parts = %d fields before, %d after", len(before), len(after))
	}
	for i := range before {
		if before[i] != after[i] {
			t.Fatalf("re-evaluation rewrote persisted part field %d: %q -> %q", i, before[i], after[i])
		}
	}
}

func TestFittingPublicationKeepsLegacyKey(t *testing.T) {
	db := openDigestScopeDB(t)
	seedFreezeProfile(t, db, 1, 1)
	freeze := newFreezeIntents(t, db)
	subject, err := alert.EventSubject(alert.KindTomorrowPublication, alert.Payload{
		Region: "mykolaiv", Operator: "obl", Queue: "1.1", DateLabel: "2026-11-24",
	})
	if err != nil {
		t.Fatalf("derive publication subject: %v", err)
	}
	insertFreezeBlocker(t, db, "foreign-sending", "other", "sending", subject)
	intent := freezePublicationPart(t, "digest-1")
	intent.ID = "tompub-p1-1"
	intent.State = alert.State("pending")
	intent.PayloadHash = "hash"
	intent.UpdatedAt = intent.CreatedAt
	intent.SemanticSubject = subject
	created, err := freeze.Insert(context.Background(), intent)
	if err != nil || !created {
		t.Fatalf("insert single publication = %v, %v", created, err)
	}
	var key string
	if err := db.QueryRow(`SELECT dedup_key FROM intents WHERE dedup_key LIKE 'tompub|%'`).Scan(&key); err != nil {
		t.Fatalf("read publication key: %v", err)
	}
	if key != "tompub|p1|miyinvertor|2026-11-24" {
		t.Fatalf("single publication key = %q, want the legacy tompub key", key)
	}
	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM intents`).Scan(&count); err != nil || count != 2 {
		t.Fatalf("intents = %d, %v; want blocker and one publication", count, err)
	}
}
