package store

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"time"
)

// SourceHistoryAttemptCompletion contains endpoint metadata, never URLs or headers.
type SourceHistoryAttemptCompletion struct {
	TransportClass           string
	HTTPSucceeded            bool
	HTTPStatus               int
	ElapsedMS, ReceivedBytes int64
	ConnectionReused         *bool
}

func CompleteSourceHistoryAttempt(ctx context.Context, db *sql.DB, id string, c SourceHistoryAttemptCompletion) error {
	if id == "" || c.TransportClass == "pending" {
		return errors.New("invalid source history completion")
	}
	var status any
	if c.HTTPStatus != 0 {
		status = c.HTTPStatus
	}
	return WithTx(ctx, db, func(tx *sql.Tx) error {
		r, err := tx.ExecContext(ctx, `UPDATE source_attempts SET transport_class=?,http_succeeded=?,http_status=?,elapsed_ms=?,received_bytes=?,connection_reused=? WHERE attempt_id=? AND transport_class='pending' AND evicting=0`, c.TransportClass, c.HTTPSucceeded, status, c.ElapsedMS, c.ReceivedBytes, c.ConnectionReused, id)
		return sourceHistoryUpdated(r, err)
	})
}

// SourceHistoryBody admits one bounded endpoint payload or an explicit absence.
// Availability is optional for captured bytes and required for absent evidence.
type SourceHistoryBody struct {
	ResultID, Endpoint, Purpose, SelectedAttemptID, Format, Availability string
	Raw                                                                  []byte
	CreatedAt                                                            time.Time
}

func AdmitSourceHistoryBody(ctx context.Context, db *sql.DB, b SourceHistoryBody) (string, error) {
	if b.CreatedAt.IsZero() {
		return "", errors.New("invalid source history body time")
	}
	candidate := b.Availability
	var compressed bytes.Buffer
	var digest [32]byte
	if candidate == "" {
		candidate = "available"
		if len(b.Raw) > 4194304 {
			candidate = "raw_too_large"
		} else {
			digest = sha256.Sum256(b.Raw)
			w := gzip.NewWriter(&compressed)
			if _, err := w.Write(b.Raw); err != nil {
				return "", err
			}
			if err := w.Close(); err != nil {
				return "", err
			}
			if compressed.Len() > 4194304 {
				candidate = "compressed_too_large"
			}
		}
	} else if candidate == "available" {
		return "", errors.New("captured body requires admission")
	}

	availability, full, err := admitSourceHistoryBodyOnce(ctx, db, b, candidate, compressed.Bytes(), digest, false)
	if err != nil || !full {
		return availability, err
	}
	// One bounded reclaim per admission: an older root may free the artifact
	// without waiting for expiry. If it cannot, the classified capacity gap is
	// still recorded and cleanup continues in later bounded transactions.
	if _, err := ReclaimSourceHistory(ctx, db, b.CreatedAt); err != nil {
		return "", err
	}
	availability, _, err = admitSourceHistoryBodyOnce(ctx, db, b, candidate, compressed.Bytes(), digest, true)
	return availability, err
}

// admitSourceHistoryBodyOnce returns full without inserting metadata when a
// captured body needs capacity and bounded reclaim has not yet been attempted.
func admitSourceHistoryBodyOnce(ctx context.Context, db *sql.DB, b SourceHistoryBody, availability string, compressed []byte, digest [32]byte, reclaimTried bool) (string, bool, error) {
	full := false
	err := WithTx(ctx, db, func(tx *sql.Tx) error {
		var linkedDigest any
		if availability == "available" {
			var exists int
			if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM source_bodies WHERE digest=? AND evicting=0 AND expires_at>?`, digest[:], b.CreatedAt.UTC().UnixMilli()).Scan(&exists); err != nil {
				return err
			}
			if exists == 0 {
				var room bool
				if err := tx.QueryRowContext(ctx, `SELECT bodies<100000 AND compressed_bytes+?<=67108864 AND NOT EXISTS(SELECT 1 FROM source_bodies WHERE digest=?) FROM source_storage_usage WHERE id=1`, len(compressed), digest[:]).Scan(&room); err != nil {
					return err
				}
				if !room {
					full = true
					if !reclaimTried {
						return nil
					}
					availability = "capacity"
				} else {
					start := b.CreatedAt.UTC().UnixMilli()
					if _, err := tx.ExecContext(ctx, `INSERT INTO source_bodies(digest,format,raw_bytes,gzip_bytes,gzip,created_at,expires_at) VALUES(?,?,?,?,?,?,?)`, digest[:], b.Format, len(b.Raw), len(compressed), compressed, start, start+604800000); err != nil {
						return err
					}
				}
			}
			if availability == "available" {
				linkedDigest = digest[:]
			}
		}
		var selected any
		if b.SelectedAttemptID != "" {
			selected = b.SelectedAttemptID
		}
		_, err := tx.ExecContext(ctx, `INSERT INTO source_result_bodies(result_id,endpoint_id,purpose,selected_attempt_id,digest,availability) VALUES(?,?,?,?,?,?)`, b.ResultID, b.Endpoint, b.Purpose, selected, linkedDigest, availability)
		return err
	})
	return availability, full, err
}

// LinkSourceHistoryPublicationBody links captured changed-publication evidence to
// a confirmed appended journal sequence supplied by the caller. Repeated links
// are idempotent; body identity is derived from the owning result, not the caller.
func LinkSourceHistoryPublicationBody(ctx context.Context, db *sql.DB, resultID, endpoint string, journalSeq int64) error {
	return WithTx(ctx, db, func(tx *sql.Tx) error {
		var digest []byte
		var selected string
		err := tx.QueryRowContext(ctx, `SELECT b.digest,b.selected_attempt_id
			FROM source_result_bodies b
			JOIN source_results r ON r.result_id=b.result_id
			JOIN publication_journal j ON j.seq=? AND j.source=r.source_id AND j.region=r.region_id AND j.operator=r.operator_id
			WHERE b.result_id=? AND b.endpoint_id=? AND b.purpose='changed_publication'
				AND b.availability='available' AND b.digest IS NOT NULL AND b.selected_attempt_id IS NOT NULL
				AND r.changed=1 AND r.commit_outcome='confirmed'`, journalSeq, resultID, endpoint).Scan(&digest, &selected)
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO source_publication_bodies(result_id,journal_seq,endpoint_id,selected_attempt_id,digest)
			SELECT ?,?,?,?,? WHERE NOT EXISTS(
				SELECT 1 FROM source_publication_bodies WHERE result_id=? AND journal_seq=? AND endpoint_id=?)`,
			resultID, journalSeq, endpoint, selected, digest, resultID, journalSeq, endpoint)
		return err
	})
}
