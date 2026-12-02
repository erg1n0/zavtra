package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"energy-mk/internal/alert"
)

// backfillLegacyIntentProvenance uses the live subject builder: SQL timestamp
// rounding and JSON escaping do not have the same semantics as EventSubject.
// At 008 every row predates the new columns. At 010 only the earlier
// backfill's tagged, pre-activation rows are eligible. Live writes default
// to unknown origin or carry a positive activation epoch (including revivals).
func backfillLegacyIntentProvenance(ctx context.Context, tx *sql.Tx, upgrade bool) error {
	type provenance struct {
		rowID                   int64
		source, origin, subject string
	}
	// Read and close each bounded page before updating the same table.
	const pageSize = 256
	page := make([]provenance, 0, pageSize)
	var lastRowID int64
	for {
		rows, err := tx.QueryContext(ctx, `
SELECT i.rowid,i.kind,i.payload,COALESCE(b.source,''),COALESCE(b.region,''),
 COALESCE(b.operator,''),COALESCE(b.queue,''),COALESCE(b.date_label,'')
FROM intents i LEFT JOIN change_batches b ON i.kind='digest' AND b.profile_id=i.profile_id
 AND b.id=CAST(substr(i.dedup_key,7) AS INTEGER) AND b.id>0 AND i.dedup_key='batch:' || b.id
WHERE i.rowid>? AND i.profile_id IS NOT NULL AND i.source_epoch=0
 AND (NOT ? OR i.provenance_origin IN ('payload','batch','inferred'))
ORDER BY i.rowid LIMIT ?`, lastRowID, upgrade, pageSize)
		if err != nil {
			return fmt.Errorf("read legacy intents: %w", err)
		}
		page = page[:0]
		var count int
		for rows.Next() {
			var p provenance
			var kind alert.Kind
			var raw []byte
			var payload alert.Payload
			if err := rows.Scan(&p.rowID, &kind, &raw, &payload.Source, &payload.Region,
				&payload.Operator, &payload.Queue, &payload.DateLabel); err != nil {
				return fmt.Errorf("scan legacy intent: %w", errors.Join(err, rows.Close()))
			}
			lastRowID = p.rowID
			count++
			if !kind.Valid() {
				continue
			}
			p.origin = "inferred"
			switch {
			case kind == alert.KindDigest:
				// The legacy key binds the generation; payload fields are not authoritative.
				if payload.Source != "" {
					if subject, err := alert.EventSubject(kind, payload); err == nil {
						p.subject, p.source, p.origin = subject, string(payload.Source), "batch"
					}
				}
			case json.Unmarshal(raw, &payload) == nil && payload.Kind == kind:
				if subject, err := alert.EventSubject(kind, payload); err == nil {
					p.subject = subject
					if payload.Source != "" {
						p.source, p.origin = string(payload.Source), "payload"
					}
				}
			}
			// The upgrade must not discard existing attribution when the
			// authoritative payload or generation cannot reconstruct it.
			if upgrade && (p.subject == "" || p.source == "") {
				continue
			}
			page = append(page, p)
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			return fmt.Errorf("read legacy intent page: %w", err)
		}
		for _, p := range page {
			if _, err := tx.ExecContext(ctx, `UPDATE intents SET source_id=?,provenance_origin=?,semantic_subject=NULLIF(?,'')
WHERE rowid=? AND (source_id IS NOT ? OR provenance_origin IS NOT ? OR semantic_subject IS NOT NULLIF(?,''))`,
				p.source, p.origin, p.subject, p.rowID, p.source, p.origin, p.subject); err != nil {
				return fmt.Errorf("record legacy intent provenance: %w", err)
			}
		}
		if count < pageSize {
			return nil
		}
	}
}
