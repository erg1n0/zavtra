package store

import (
	"context"
	"database/sql"
	"fmt"
)

// PublicationRevision identifies the semantic journal revision for a snapshot.
type PublicationRevision struct {
	Seq      int64
	Appended bool
}

// RecordPublication journals the snapshot and intervals just written by the
// caller. The caller must use the same transaction for the replacement and
// this write so neither a revision nor its first baseline can commit alone.
// created_at is the immutable first observation of a semantic revision.
// Identical refetches update freshness without moving that observation.
// Interval IDs are persisted but are not part of semantic equality. In
// particular, refetching a revision with legacy ID-less JSON is not a new edit.
func RecordPublication(ctx context.Context, tx *sql.Tx, snapshotID string) error {
	_, err := RecordPublicationRevision(ctx, tx, snapshotID)
	return err
}

// RecordPublicationRevision returns an identity valid only if the caller's
// transaction subsequently commits successfully.
func RecordPublicationRevision(ctx context.Context, tx *sql.Tx, snapshotID string) (PublicationRevision, error) {
	var state, windows, fetchedAt string
	var stale int
	var identicalSeq sql.NullInt64
	if err := tx.QueryRowContext(ctx, `
WITH current_windows AS (
 SELECT interval_id,start_utc,end_utc,certainty FROM intervals WHERE snapshot_id=?
), publication AS (
 SELECT s.*,
  (SELECT json_group_array(json_object('start',start_utc,'end',end_utc,'certainty',certainty,'id',interval_id))
   FROM (SELECT * FROM current_windows ORDER BY start_utc,end_utc,certainty,interval_id)
  ) AS windows,
  (SELECT json_group_array(json_object('start',start_utc,'end',end_utc,'certainty',certainty))
   FROM (SELECT DISTINCT start_utc,end_utc,certainty FROM current_windows ORDER BY start_utc,end_utc,certainty)
  ) AS semantic_windows
 FROM snapshots s WHERE s.id=?
)
SELECT p.publication_state, p.windows, p.fetched_at, p.stale,
 CASE WHEN j.state=p.publication_state AND j.unavailable_reason=p.unavailable_reason AND p.semantic_windows=(
  SELECT json_group_array(json_object('start',start_utc,'end',end_utc,'certainty',certainty))
  FROM (
   SELECT DISTINCT json_extract(value,'$.start') AS start_utc,json_extract(value,'$.end') AS end_utc,
          json_extract(value,'$.certainty') AS certainty
   FROM json_each(j.intervals_json)
   ORDER BY start_utc,end_utc,certainty
  )
 ) THEN j.seq END
FROM publication p LEFT JOIN publication_journal j ON j.seq=(
 SELECT seq FROM publication_journal
 WHERE source=p.source_id AND region=p.region_id AND operator=p.operator_id AND queue=p.queue_key AND date_label=p.date_label
 ORDER BY seq DESC LIMIT 1
)`, snapshotID, snapshotID).Scan(&state, &windows, &fetchedAt, &stale, &identicalSeq); err != nil {
		return PublicationRevision{}, fmt.Errorf("read semantic publication: %w", Translate(err))
	}
	if identicalSeq.Valid {
		if _, err := tx.ExecContext(ctx, `
UPDATE publication_journal SET fetched_at=?, last_seen_at=?, stale=? WHERE seq=?`, fetchedAt, fetchedAt, stale, identicalSeq.Int64); err != nil {
			return PublicationRevision{}, fmt.Errorf("refresh journal publication: %w", Translate(err))
		}
		return PublicationRevision{Seq: identicalSeq.Int64}, nil
	}
	result, err := tx.ExecContext(ctx, `
INSERT INTO publication_journal(source, region, operator, queue, date_label, state, stale, intervals_json, digest, fetched_at, published_at, last_seen_at, created_at, unavailable_reason)
SELECT source_id, region_id, operator_id, queue_key, date_label, ?, stale, ?, canonical_digest, fetched_at, published_at, fetched_at, fetched_at, unavailable_reason
FROM snapshots WHERE id=?`, state, windows, snapshotID)
	if err != nil {
		return PublicationRevision{}, fmt.Errorf("append journal publication: %w", Translate(err))
	}
	seq, err := result.LastInsertId()
	if err != nil {
		return PublicationRevision{}, fmt.Errorf("identify journal publication: %w", Translate(err))
	}
	return PublicationRevision{Seq: seq, Appended: true}, nil
}
