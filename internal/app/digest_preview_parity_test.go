package app

import (
	"context"
	"database/sql"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/source/ranok"
	"energy-mk/internal/store"
)

// These tests pin the digest preview's primary snapshot to the production
// authoritative read. The preview must not use the day resolver's later
// published_at tie-break or a recomputed-only freshness verdict when the
// stored snapshot row is stale: the digest renderer's provenance and text
// must be exactly what the pre-send hook would have rendered.

func digestPreviewFixture(t *testing.T) (*sql.DB, time.Time) {
	t.Helper()
	ctx := context.Background()
	// 12:00Z is 14:00 Kyiv in December, so the primary date is 2026-12-05.
	now := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "digest-preview.db"))
	if err != nil {
		t.Fatalf("open fixture database: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	seedProfileIntentCatalog(t, db)
	execBatchSQL(t, db, `INSERT INTO source_activation(id,source_id,activated_at,epoch) VALUES (1,'miyinvertor','2026-12-01T00:00:00Z',1)`)
	execBatchSQL(t, db, `INSERT INTO source_health(source_id,region_id,operator_id,last_success_at,incompatible)
VALUES ('miyinvertor','mykolaiv','obl',?,0)`, now.Add(-time.Minute).Format(time.RFC3339))
	return db, now
}

func insertDigestPreviewSnapshot(t *testing.T, db *sql.DB, id string, fetched, published time.Time, stale bool, start, end time.Time) {
	t.Helper()
	storedStale := 0
	if stale {
		storedStale = 1
	}
	execBatchSQL(t, db, `INSERT INTO snapshots(id,source_id,region_id,operator_id,queue_key,date_label,
publication_state,fetched_at,published_at,has_published_at,first_observed_at,payload_version,
canonical_digest,stale,unavailable_reason)
VALUES (?,'miyinvertor','mykolaiv','obl','1.1','2026-12-05','scheduled',?,?,1,?,'miyinvertor-html-v3',?,?,'')`,
		id, fetched.Format(time.RFC3339), published.Format(time.RFC3339), fetched.Format(time.RFC3339),
		"digest-"+id, storedStale)
	execBatchSQL(t, db, `INSERT INTO intervals(snapshot_id,interval_id,queue_key,date_label,start_utc,end_utc,certainty)
VALUES (?,?,'1.1','2026-12-05',?,?,'definite')`, id, "iv-"+id,
		start.Format(time.RFC3339), end.Format(time.RFC3339))
}

func digestPreviewRequest(now time.Time) PreviewRequest {
	return PreviewRequest{
		Region: "mykolaiv", Operator: "obl", Queue: "1.1", Message: PreviewDigest, Now: now,
		Thresholds: ranok.Thresholds{FetchRecency: 15 * time.Minute, MaxPublicationAge: 24 * time.Hour},
	}
}

// TestLoadPreviewDataDigestUsesAuthoritativeFetchTie breaks the resolver's
// newer published_at tie-break: production orders equal fetch instants by
// larger row id, so the identical-fetch snapshot with the smaller id must not
// lend its schedule to the digest even though its publication is newer.
func TestLoadPreviewDataDigestUsesAuthoritativeFetchTie(t *testing.T) {
	db, now := digestPreviewFixture(t)
	ctx := context.Background()
	fetched := now.Add(-10 * time.Minute)
	earlyStart, earlyEnd := now.Add(-2*time.Hour), now.Add(-time.Hour)
	lateStart, lateEnd := now.Add(-90*time.Minute), now.Add(-30*time.Minute)
	insertDigestPreviewSnapshot(t, db, "snap-aaa", fetched, now.Add(-2*time.Minute), false, earlyStart, earlyEnd)
	insertDigestPreviewSnapshot(t, db, "snap-zzz", fetched, now.Add(-3*time.Minute), false, lateStart, lateEnd)

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("open fixture connection: %v", err)
	}
	defer conn.Close()
	req := digestPreviewRequest(now)
	data, err := LoadPreviewData(ctx, conn, req)
	if err != nil {
		t.Fatalf("LoadPreviewData: %v", err)
	}
	if data.DigestPrimary == nil {
		t.Fatal("digest preview carried no authoritative primary snapshot")
	}
	if data.DigestPrimary.ID != "snap-zzz" {
		t.Fatalf("digest primary = %s, want the production fetch-tie winner snap-zzz", data.DigestPrimary.ID)
	}
	if len(data.DigestPrimary.Intervals) != 1 || !data.DigestPrimary.Intervals[0].Start.Equal(lateStart) {
		t.Fatalf("digest primary intervals = %+v, want the snap-zzz window", data.DigestPrimary.Intervals)
	}

	scope := store.BatchScope{Source: "miyinvertor", Region: "mykolaiv", Operator: "obl", Queue: "1.1", DateLabel: "2026-12-05"}
	freshness, _, err := batchFreshnessTx(ctx, conn, scope, now, req.Thresholds)
	if err != nil {
		t.Fatalf("production freshness read: %v", err)
	}
	want, ok, err := latestAuthoritativeSnapshot(ctx, conn, scope, freshness)
	if err != nil {
		t.Fatalf("production authoritative read: %v", err)
	}
	if !ok {
		t.Fatal("production authoritative read found no usable snapshot")
	}
	if !reflect.DeepEqual(*data.DigestPrimary, want) {
		t.Fatalf("digest preview primary = %+v, want the production selection %+v", *data.DigestPrimary, want)
	}
}

// TestLoadPreviewDataDigestIgnoresUnusableResolverTieRow covers the gate
// ordering: with equal fetch instants the resolver prefers the newer
// published_at, but the digest reads the production authoritative row by
// larger id. An unusable resolver-selected row must not reject a usable
// authoritative selection.
func TestLoadPreviewDataDigestIgnoresUnusableResolverTieRow(t *testing.T) {
	db, now := digestPreviewFixture(t)
	ctx := context.Background()
	fetched := now.Add(-10 * time.Minute)
	resolverStart, resolverEnd := now.Add(-2*time.Hour), now.Add(-time.Hour)
	authoritativeStart, authoritativeEnd := now.Add(-90*time.Minute), now.Add(-30*time.Minute)
	// snap-aaa carries the newer publication, so the resolver selects it
	// despite its unavailable reason; production ordering by id selects the
	// usable snap-zzz. Stored staleness is recomputed by the loader, so the
	// reason is what makes the resolver row unusable.
	insertDigestPreviewSnapshot(t, db, "snap-aaa", fetched, now.Add(-2*time.Minute), false, resolverStart, resolverEnd)
	execBatchSQL(t, db, `UPDATE snapshots SET unavailable_reason='schedule_unavailable' WHERE id='snap-aaa'`)
	insertDigestPreviewSnapshot(t, db, "snap-zzz", fetched, now.Add(-3*time.Minute), false, authoritativeStart, authoritativeEnd)

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("open fixture connection: %v", err)
	}
	defer conn.Close()

	data, err := LoadPreviewData(ctx, conn, digestPreviewRequest(now))
	if err != nil {
		t.Fatalf("LoadPreviewData rejected the usable authoritative row: %v", err)
	}
	if data.DigestPrimary == nil {
		t.Fatal("digest preview carried no authoritative primary snapshot")
	}
	if data.DigestPrimary.ID != "snap-zzz" {
		t.Fatalf("digest primary = %s, want the authoritative fetch-tie winner snap-zzz", data.DigestPrimary.ID)
	}
	if data.DigestPrimary.Stale || data.DigestPrimary.UnavailableReason != "" {
		t.Fatalf("digest primary = %+v, want the usable authoritative row", *data.DigestPrimary)
	}
	if len(data.DigestPrimary.Intervals) != 1 || !data.DigestPrimary.Intervals[0].Start.Equal(authoritativeStart) {
		t.Fatalf("digest primary intervals = %+v, want the snap-zzz window", data.DigestPrimary.Intervals)
	}
}

// TestLoadPreviewDataDigestRejectsStoredStalePrimary pins the no-fallback
// gate: the newest row is the authoritative candidate even when an older
// usable row exists, and a stored stale flag suppresses it. A recomputed-only
// fresh verdict must not render that historical snapshot.
func TestLoadPreviewDataDigestRejectsStoredStalePrimary(t *testing.T) {
	db, now := digestPreviewFixture(t)
	ctx := context.Background()
	start, end := now.Add(-time.Hour), now.Add(-30*time.Minute)
	insertDigestPreviewSnapshot(t, db, "snap-old", now.Add(-30*time.Minute), now.Add(-5*time.Minute), false, start, end)
	insertDigestPreviewSnapshot(t, db, "snap-new-stale", now.Add(-10*time.Minute), now.Add(-2*time.Minute), true, start, end)

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("open fixture connection: %v", err)
	}
	defer conn.Close()
	req := digestPreviewRequest(now)
	data, err := LoadPreviewData(ctx, conn, req)
	if err == nil {
		t.Fatalf("digest preview accepted a stored stale primary: %+v", data.DigestPrimary)
	}
	if !strings.Contains(err.Error(), "authoritative") {
		t.Fatalf("stale-primary error %q does not name the stale gate", err)
	}

	scope := store.BatchScope{Source: "miyinvertor", Region: "mykolaiv", Operator: "obl", Queue: "1.1", DateLabel: "2026-12-05"}
	freshness, _, err := batchFreshnessTx(ctx, conn, scope, now, req.Thresholds)
	if err != nil {
		t.Fatalf("production freshness read: %v", err)
	}
	_, ok, err := latestAuthoritativeSnapshot(ctx, conn, scope, freshness)
	if err != nil {
		t.Fatalf("production authoritative read: %v", err)
	}
	if ok {
		t.Fatal("production authoritative read accepted the stored stale primary")
	}
}
