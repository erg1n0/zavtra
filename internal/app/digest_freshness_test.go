package app

import (
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"energy-mk/internal/delivery"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source/ranok"
	"energy-mk/internal/store"
)

// These tests pin the app implementations of the delivery freshness hooks
// (tasks 4.7 and 5.8): a digest tail is superseded only by a newer digest root
// of the same scope that has begun or completed delivery — the group's own
// frozen continuation parts never count — and a frozen publication part is
// superseded only when the latest authoritative snapshot digest differs from
// the digest the part was frozen with. A missing identity field is an error,
// never a silent pass, and a missing or stale authoritative snapshot reports
// the delivery.ErrPublicationUnavailable cancellation path.

const freshnessDigestPayload = `{"text":"t","region":"mykolaiv","operator":"obl","queue":"1.1","date_label":"2026-11-23","source":"miyinvertor"}`

func seedFreshnessDB(t *testing.T) (*sql.DB, context.Context) {
	t.Helper()
	ctx := context.Background()
	database, err := store.Open(ctx, filepath.Join(t.TempDir(), "freshness.db"))
	if err != nil {
		t.Fatalf("open test database: %v", err)
	}
	t.Cleanup(func() { _ = database.Close() })
	seedProfileIntentCatalog(t, database)
	at := batchPrepareNow.Format(time.RFC3339)
	execBatchSQL(t, database, `INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (42,42,?,?)`, at, at)
	execBatchSQL(t, database, `INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,alert_change,alert_cancel,created_at,updated_at)
VALUES ('p1',42,'mykolaiv','obl','1.1',1,1,?,?)`, at, at)
	return database, ctx
}

func insertFreshnessIntent(t *testing.T, db *sql.DB, id, dedupKey, kind, payload, state string, createdAt time.Time) {
	t.Helper()
	execBatchSQL(t, db, `INSERT INTO intents(id,dedup_key,user_id,profile_id,kind,payload,payload_hash,state,
 not_before,expires_at,created_at,updated_at,source_id,source_epoch,semantic_subject)
VALUES (?,?,?,?,?,?,'hash',?,?,?,?,?,'miyinvertor',1,'')`,
		id, dedupKey, 42, "p1", kind, payload, state,
		formatTime(createdAt), formatTime(createdAt.Add(24*time.Hour)),
		formatTime(createdAt), formatTime(createdAt))
}

// frozenPartKey builds one canonical fixed-width frozen continuation key.
func frozenPartKey(group string, total, index int) string {
	return "frozen:" + hex.EncodeToString([]byte(group)) + ":" +
		fmtPart(total) + ":" + fmtPart(index)
}

func fmtPart(value int) string {
	digits := "0000000000" + freshnessItoa(value)
	return digits[len(digits)-10:]
}

func freshnessItoa(value int) string {
	if value == 0 {
		return "0"
	}
	digits := ""
	for value > 0 {
		digits = string(rune('0'+value%10)) + digits
		value /= 10
	}
	return digits
}

func digestIdentity() delivery.DigestIdentity {
	return delivery.DigestIdentity{
		ProfileID: "p1", SourceID: "miyinvertor", RegionID: "mykolaiv",
		OperatorID: "obl", QueueKey: "1.1", DateLabel: "2026-11-23",
	}
}

// checkDigestWithTx runs the digest freshness hook on one caller transaction,
// as the outbox send-start does.
func checkDigestWithTx(t *testing.T, ctx context.Context, db *sql.DB, hook digestFreshness, identity delivery.DigestIdentity, rootID string) (bool, error) {
	t.Helper()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin tx: %v", err)
	}
	defer func() { _ = tx.Rollback() }()
	return hook.SupersededByNewerDigest(ctx, tx, identity, rootID)
}

// checkPublicationWithTx runs the publication freshness hook on one caller
// transaction, as the outbox send-start does.
func checkPublicationWithTx(t *testing.T, db *sql.DB, hook publicationFreshness, identity delivery.PublicationIdentity) (bool, error) {
	t.Helper()
	ctx := context.Background()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin tx: %v", err)
	}
	defer func() { _ = tx.Rollback() }()
	return hook.Superseded(ctx, tx, identity)
}

func publicationIdentity() delivery.PublicationIdentity {
	return delivery.PublicationIdentity{
		ProfileID: "p1", SourceID: "miyinvertor", RegionID: "mykolaiv",
		OperatorID: "obl", QueueKey: "1.1", DateLabel: "2026-11-23",
	}
}

func withDigest(identity delivery.PublicationIdentity, digest string) delivery.PublicationIdentity {
	identity.SnapshotDigest = digest
	return identity
}

func TestDigestFreshnessCountsOnlyNewerSentRoots(t *testing.T) {
	hook := digestFreshness{}

	// seedAnchor gives every subtest its own database and frozen root so
	// candidates from one check never leak into the next.
	seedAnchor := func(t *testing.T) (*sql.DB, context.Context) {
		t.Helper()
		db, ctx := seedFreshnessDB(t)
		insertFreshnessIntent(t, db, "root-1", "batch:100", "digest", freshnessDigestPayload, "sent", batchPrepareNow.Add(-2*time.Hour))
		return db, ctx
	}

	t.Run("newer sent root supersedes", func(t *testing.T) {
		db, ctx := seedAnchor(t)
		insertFreshnessIntent(t, db, "root-2", "batch:101", "digest", freshnessDigestPayload, "sent", batchPrepareNow.Add(-time.Hour))
		superseded, err := checkDigestWithTx(t, ctx, db, hook, digestIdentity(), "root-1")
		if err != nil {
			t.Fatalf("superseded check: %v", err)
		}
		if !superseded {
			t.Fatal("newer sent digest root must supersede the frozen tail")
		}
	})

	t.Run("older root does not supersede", func(t *testing.T) {
		db, ctx := seedAnchor(t)
		insertFreshnessIntent(t, db, "root-3", "batch:102", "digest", freshnessDigestPayload, "sent", batchPrepareNow.Add(-3*time.Hour))
		superseded, err := checkDigestWithTx(t, ctx, db, hook, digestIdentity(), "root-1")
		if err != nil {
			t.Fatalf("superseded check: %v", err)
		}
		if superseded {
			t.Fatal("an older digest root must not supersede the frozen tail")
		}
	})

	t.Run("pending newer root does not supersede", func(t *testing.T) {
		db, ctx := seedAnchor(t)
		insertFreshnessIntent(t, db, "root-4", "batch:103", "digest", freshnessDigestPayload, "pending", batchPrepareNow.Add(-time.Minute))
		superseded, err := checkDigestWithTx(t, ctx, db, hook, digestIdentity(), "root-1")
		if err != nil {
			t.Fatalf("superseded check: %v", err)
		}
		if superseded {
			t.Fatal("a merely pending newer digest must not supersede the older tail")
		}
	})

	t.Run("own frozen continuation part is never counted", func(t *testing.T) {
		db, ctx := seedAnchor(t)
		insertFreshnessIntent(t, db, "part-1", frozenPartKey("digest-group|g1", 3, 1), "digest", freshnessDigestPayload, "sent", batchPrepareNow)
		superseded, err := checkDigestWithTx(t, ctx, db, hook, digestIdentity(), "root-1")
		if err != nil {
			t.Fatalf("superseded check: %v", err)
		}
		if superseded {
			t.Fatal("the group's own frozen continuation part must not supersede itself")
		}
	})

	t.Run("other scope root is ignored", func(t *testing.T) {
		other := `{"text":"t","region":"dnipro","operator":"obl","queue":"1.1","date_label":"2026-11-23","source":"miyinvertor"}`
		db, ctx := seedAnchor(t)
		insertFreshnessIntent(t, db, "root-5", "batch:104", "digest", other, "sent", batchPrepareNow)
		superseded, err := checkDigestWithTx(t, ctx, db, hook, digestIdentity(), "root-1")
		if err != nil {
			t.Fatalf("superseded check: %v", err)
		}
		if superseded {
			t.Fatal("a digest root for another region must not supersede this scope's tail")
		}
	})

	t.Run("missing identity field errors", func(t *testing.T) {
		db, ctx := seedAnchor(t)
		identity := digestIdentity()
		identity.RegionID = ""
		if _, err := checkDigestWithTx(t, ctx, db, hook, identity, "root-1"); err == nil {
			t.Fatal("missing region identity must error, never report unsuperseded")
		}
	})
	t.Run("newer snapshot alone does not drop remaining rows", func(t *testing.T) {
		db, ctx := seedAnchor(t)
		insertPrepareSnapshot(t, db, prepareSnapshot{
			id: "snap-newer", fetchedAt: batchPrepareNow.Add(-time.Minute), state: string(model.StateScheduled),
			windows: []model.Interval{prepareInterval("iv-new", batchPrepareNow, batchPrepareNow.Add(time.Hour))},
		})
		superseded, err := checkDigestWithTx(t, ctx, db, hook, digestIdentity(), "root-1")
		if err != nil {
			t.Fatalf("superseded check: %v", err)
		}
		if superseded {
			t.Fatal("a merely newer snapshot must not drop remaining rows; only a newer sent digest root supersedes")
		}
	})

	t.Run("own accepted sibling tails never self-supersede the group", func(t *testing.T) {
		db, ctx := seedAnchor(t)
		insertFreshnessIntent(t, db, "part-2", frozenPartKey("digest-group|g2", 3, 2), "digest", freshnessDigestPayload, "sent", batchPrepareNow)
		insertFreshnessIntent(t, db, "part-3", frozenPartKey("digest-group|g2", 3, 3), "digest", freshnessDigestPayload, "sent", batchPrepareNow)
		superseded, err := checkDigestWithTx(t, ctx, db, hook, digestIdentity(), "root-1")
		if err != nil {
			t.Fatalf("superseded check: %v", err)
		}
		if superseded {
			t.Fatal("a three-or-more-part group's own accepted sibling tails must never self-supersede it")
		}
	})

	t.Run("unknown root row is not superseded", func(t *testing.T) {
		db, ctx := seedAnchor(t)
		superseded, err := checkDigestWithTx(t, ctx, db, hook, digestIdentity(), "root-missing")
		if err != nil {
			t.Fatalf("superseded check: %v", err)
		}
		if superseded {
			t.Fatal("a missing anchor row cannot prove supersession")
		}
	})
}

func TestPublicationFreshnessComparesAuthoritativeDigest(t *testing.T) {
	hook := publicationFreshness{
		thresholds: ranok.Thresholds{FetchRecency: 15 * time.Minute, MaxPublicationAge: 24 * time.Hour},
		now:        func() time.Time { return batchPrepareNow },
	}
	identity := publicationIdentity()

	t.Run("same digest is not superseded", func(t *testing.T) {
		db := seedBatchPrepareFixture(t, batchPrepareNow, nil, nil, "", 1, 1)
		insertPrepareSnapshot(t, db, prepareSnapshot{id: "snap-a", fetchedAt: batchPrepareNow.Add(-time.Hour), state: string(model.StateNoScheduledOutages)})
		superseded, err := checkPublicationWithTx(t, db, hook, withDigest(identity, "digest-snap-a"))
		if err != nil {
			t.Fatalf("superseded check: %v", err)
		}
		if superseded {
			t.Fatal("the snapshot the part was frozen with must not supersede itself")
		}
	})

	t.Run("newer revision supersedes the older digest", func(t *testing.T) {
		db := seedBatchPrepareFixture(t, batchPrepareNow, nil, nil, "", 1, 1)
		insertPrepareSnapshot(t, db, prepareSnapshot{id: "snap-old", fetchedAt: batchPrepareNow.Add(-3 * time.Hour), state: string(model.StateNoScheduledOutages)})
		insertPrepareSnapshot(t, db, prepareSnapshot{id: "snap-new", fetchedAt: batchPrepareNow.Add(-time.Hour), state: string(model.StateNoScheduledOutages)})
		supersededOld, err := checkPublicationWithTx(t, db, hook, withDigest(identity, "digest-snap-old"))
		if err != nil {
			t.Fatalf("superseded check: %v", err)
		}
		if !supersededOld {
			t.Fatal("a newer authoritative revision must supersede the frozen digest")
		}
		supersededNew, err := checkPublicationWithTx(t, db, hook, withDigest(identity, "digest-snap-new"))
		if err != nil {
			t.Fatalf("superseded check: %v", err)
		}
		if supersededNew {
			t.Fatal("the latest revision must not supersede itself")
		}
	})

	t.Run("missing snapshot is unavailable", func(t *testing.T) {
		db := seedBatchPrepareFixture(t, batchPrepareNow, nil, nil, "", 1, 1)
		_, err := checkPublicationWithTx(t, db, hook, withDigest(identity, "digest-snap-a"))
		if !errors.Is(err, delivery.ErrPublicationUnavailable) {
			t.Fatalf("missing snapshot must wrap ErrPublicationUnavailable, got %v", err)
		}
	})

	t.Run("stale snapshot is unavailable", func(t *testing.T) {
		db := seedBatchPrepareFixture(t, batchPrepareNow, nil, nil, "", 1, 1)
		insertPrepareSnapshot(t, db, prepareSnapshot{id: "snap-stale", fetchedAt: batchPrepareNow.Add(-72 * time.Hour), stale: true, state: string(model.StateNoScheduledOutages)})
		_, err := checkPublicationWithTx(t, db, hook, withDigest(identity, "digest-snap-stale"))
		if !errors.Is(err, delivery.ErrPublicationUnavailable) {
			t.Fatalf("stale snapshot must wrap ErrPublicationUnavailable, got %v", err)
		}
	})

	t.Run("missing digest identity errors", func(t *testing.T) {
		db := seedBatchPrepareFixture(t, batchPrepareNow, nil, nil, "", 1, 1)
		if _, err := checkPublicationWithTx(t, db, hook, identity); err == nil {
			t.Fatal("a part without a snapshot digest must error, never send")
		}
	})
}
