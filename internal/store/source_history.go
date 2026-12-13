package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// SourceHistoryAttempt describes one reserved application request. The caller
// supplies only static registry identifiers; external response data is excluded.
type SourceHistoryAttempt struct {
	ID, GroupID              string
	Source, Region, Endpoint string
	Ordinal                  int
	StartedAt                time.Time
	Coordinator              bool
}

// ReserveSourceHistoryAttempt records a pending request without making
// reservation failure part of the source's health or request outcome.
func ReserveSourceHistoryAttempt(ctx context.Context, db *sql.DB, a SourceHistoryAttempt) error {
	if a.ID == "" || a.GroupID == "" || a.Source == "" || a.Region == "" || a.Endpoint == "" || a.Ordinal < 1 || a.StartedAt.IsZero() {
		return errors.New("invalid source history attempt")
	}
	var attempts int
	if err := db.QueryRowContext(ctx, `SELECT attempts FROM source_storage_usage WHERE id=1`).Scan(&attempts); err != nil {
		return err
	}
	if attempts >= 100000 {
		// One bounded reclaim per reservation; a still-full store remains a
		// local gap and the caller still issues the original source request.
		if _, err := cleanupSourceHistory(ctx, db, a.StartedAt, reclaimAttempts); err != nil {
			return err
		}
	}
	start := a.StartedAt.UTC().UnixMilli()
	coordinator := 0
	if a.Coordinator {
		coordinator = 1
	}
	return WithTx(ctx, db, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `INSERT INTO source_attempts(attempt_id,fetch_group_id,source_id,region_id,endpoint_id,ordinal,started_at,expires_at,protected_until,coordinator) VALUES(?,?,?,?,?,?,?,?,?,?)`,
			a.ID, a.GroupID, a.Source, a.Region, a.Endpoint, a.Ordinal, start, start+2592000000, start+300000, coordinator)
		return err
	})
}

// SourceHistoryResult identifies one logical operator processing result.
type SourceHistoryResult struct {
	ID, GroupID, CoordinatorID string
	Source, Region, Operator   string
	RoundID, ParserVersion     string
	StartedAt                  time.Time
}

// BeginSourceHistoryResult records a pending logical result and its request
// consumption links atomically. It intentionally records no inferred outcome.
func BeginSourceHistoryResult(ctx context.Context, db *sql.DB, r SourceHistoryResult, attemptIDs []string) error {
	if r.ID == "" || r.GroupID == "" || r.CoordinatorID == "" || r.Source == "" || r.Region == "" || r.Operator == "" || r.RoundID == "" || r.ParserVersion == "" || r.StartedAt.IsZero() || len(attemptIDs) == 0 {
		return errors.New("invalid source history result")
	}
	start := r.StartedAt.UTC().UnixMilli()
	return WithTx(ctx, db, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `INSERT INTO source_results(result_id,fetch_group_id,coordinator_id,source_id,region_id,operator_id,round_id,parser_version,started_at,expires_at) VALUES(?,?,?,?,?,?,?,?,?,?)`,
			r.ID, r.GroupID, r.CoordinatorID, r.Source, r.Region, r.Operator, r.RoundID, r.ParserVersion, start, start+2592000000); err != nil {
			return err
		}
		for _, id := range attemptIDs {
			if _, err := tx.ExecContext(ctx, `INSERT INTO source_result_attempts(result_id,attempt_id) VALUES(?,?)`, r.ID, id); err != nil {
				return err
			}
		}
		return nil
	})
}

// FinalizeAcceptedSourceHistory records acceptance only after the caller has
// established a confirmed authoritative commit. Unknown change stays NULL.
func FinalizeAcceptedSourceHistory(ctx context.Context, db *sql.DB, resultID string, completedAt time.Time, changed *bool) error {
	if resultID == "" || completedAt.IsZero() {
		return errors.New("invalid source history finalization")
	}
	var change any
	if changed != nil {
		change = 0
		if *changed {
			change = 1
		}
	}
	return WithTx(ctx, db, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `UPDATE source_results SET completed_at=?,parse_outcome='accepted',commit_outcome='confirmed',changed=? WHERE result_id=? AND parse_outcome='pending' AND commit_outcome='pending'`, completedAt.UTC().UnixMilli(), change, resultID)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n != 1 {
			return errors.New("source history result unavailable")
		}
		return finalizeAttemptChanges(ctx, tx, resultID)
	})
}

// CleanupSourceHistory resumes one durable root before selecting any other root.
// The return value counts physical row deletes and digest detaches, not markers.
// Callers own safe local-gap logging; errors must never affect source health.
func CleanupSourceHistory(ctx context.Context, db *sql.DB, now time.Time) (int, error) {
	return cleanupSourceHistory(ctx, db, now, expireHistory)
}

// ReclaimSourceHistory first expires history, then reclaims the oldest eligible
// owner when admission needs capacity. An in-flight group is protected for at
// most five minutes. Callers must recheck capacity after each bounded chunk.
func ReclaimSourceHistory(ctx context.Context, db *sql.DB, now time.Time) (int, error) {
	return cleanupSourceHistory(ctx, db, now, reclaimHistory)
}

type historyCleanupMode int

const (
	expireHistory historyCleanupMode = iota
	reclaimHistory
	reclaimAttempts
)

func cleanupSourceHistory(ctx context.Context, db *sql.DB, now time.Time, mode historyCleanupMode) (int, error) {
	work := 0
	err := WithTx(ctx, db, func(tx *sql.Tx) error {
		var group sql.NullString
		var digest []byte
		var reason sql.NullString
		if err := tx.QueryRowContext(ctx, `SELECT cleanup_group,cleanup_digest,cleanup_reason FROM source_storage_usage WHERE id=1`).Scan(&group, &digest, &reason); err != nil {
			return fmt.Errorf("read history cleanup root: %w", err)
		}
		if !group.Valid && digest == nil {
			var g string
			var ge int64
			err := tx.QueryRowContext(ctx, `SELECT fetch_group_id,expires_at FROM source_attempts INDEXED BY source_attempt_expiry WHERE coordinator=1 AND expires_at<=? AND protected_until<=? ORDER BY expires_at LIMIT 1`, now.UnixMilli(), now.UnixMilli()).Scan(&g, &ge)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return err
			}
			hasGroup := err == nil
			var d []byte
			var be int64
			// A body root cannot free attempt slots. Only resume an already
			// journaled eviction or select an eligible group under attempt pressure.
			hasBody := false
			if mode != reclaimAttempts {
				err = tx.QueryRowContext(ctx, `SELECT digest,expires_at FROM source_bodies ORDER BY expires_at LIMIT 1`).Scan(&d, &be)
				if err != nil && !errors.Is(err, sql.ErrNoRows) {
					return err
				}
				hasBody = err == nil && be <= now.UnixMilli()
			}
			reason = sql.NullString{String: "expired", Valid: true}
			if hasGroup && (!hasBody || ge <= be) {
				group = sql.NullString{String: g, Valid: true}
			} else if hasBody {
				digest = d
			}
			if !group.Valid && digest == nil && mode != expireHistory {
				reason.String = "evicted"
				if mode == reclaimHistory {
					err = tx.QueryRowContext(ctx, `SELECT digest FROM source_bodies ORDER BY created_at LIMIT 1`).Scan(&digest)
					if err != nil && !errors.Is(err, sql.ErrNoRows) {
						return err
					}
				}
				if digest == nil {
					err = tx.QueryRowContext(ctx, `SELECT fetch_group_id FROM source_attempts WHERE coordinator=1 AND protected_until<=? ORDER BY started_at LIMIT 1`, now.UnixMilli()).Scan(&g)
					if err != nil && !errors.Is(err, sql.ErrNoRows) {
						return err
					}
					if err == nil {
						group = sql.NullString{String: g, Valid: true}
					}
				}
			}
			if !group.Valid && digest == nil {
				return nil
			}
			var rootDigest any
			if digest != nil {
				rootDigest = digest
			}
			if _, err := tx.ExecContext(ctx, `UPDATE source_storage_usage SET cleanup_group=?,cleanup_digest=?,cleanup_reason=? WHERE id=1`, group, rootDigest, reason.String); err != nil {
				return err
			}
			if group.Valid {
				if _, err := tx.ExecContext(ctx, `UPDATE source_attempts SET evicting=1 WHERE fetch_group_id=? AND coordinator=1`, group.String); err != nil {
					return err
				}
			} else {
				if _, err := tx.ExecContext(ctx, `UPDATE source_bodies SET evicting=1 WHERE digest=?`, digest); err != nil {
					return err
				}
			}
		}
		for work < 256 {
			changed := false
			if group.Valid {
				steps := []struct{ table, counter, predicate string }{
					{"source_publication_bodies", "publication_links", "result_id IN (SELECT result_id FROM source_results WHERE fetch_group_id=?)"},
					{"source_result_bodies", "result_bodies", "result_id IN (SELECT result_id FROM source_results WHERE fetch_group_id=?)"},
					{"source_result_attempts", "consumption_links", "result_id IN (SELECT result_id FROM source_results WHERE fetch_group_id=?)"},
					{"source_results", "results", "fetch_group_id=?"},
					{"source_attempts", "attempts", "fetch_group_id=? AND coordinator=0"},
					{"source_attempts", "attempts", "fetch_group_id=? AND coordinator=1"},
				}
				for _, step := range steps {
					res, err := tx.ExecContext(ctx, `DELETE FROM `+step.table+` WHERE rowid=(SELECT rowid FROM `+step.table+` WHERE `+step.predicate+` LIMIT 1)`, group.String)
					if err != nil {
						return err
					}
					n, err := res.RowsAffected()
					if err != nil {
						return err
					}
					if n == 0 {
						continue
					}
					if _, err := tx.ExecContext(ctx, `UPDATE source_storage_usage SET `+step.counter+`=`+step.counter+`-1 WHERE id=1`); err != nil {
						return err
					}
					changed = true
					break
				}
			} else {
				res, err := tx.ExecContext(ctx, `DELETE FROM source_publication_bodies WHERE rowid=(SELECT rowid FROM source_publication_bodies WHERE digest=? LIMIT 1)`, digest)
				if err != nil {
					return err
				}
				n, err := res.RowsAffected()
				if err != nil {
					return err
				}
				if n > 0 {
					_, err = tx.ExecContext(ctx, `UPDATE source_storage_usage SET publication_links=publication_links-1 WHERE id=1`)
					if err != nil {
						return err
					}
					changed = true
				} else {
					res, err = tx.ExecContext(ctx, `UPDATE source_result_bodies SET digest=NULL,availability=? WHERE rowid=(SELECT rowid FROM source_result_bodies WHERE digest=? LIMIT 1)`, reason.String, digest)
					if err != nil {
						return err
					}
					n, err = res.RowsAffected()
					if err != nil {
						return err
					}
					if n > 0 {
						changed = true
					} else {
						var size int64
						err = tx.QueryRowContext(ctx, `SELECT gzip_bytes FROM source_bodies WHERE digest=?`, digest).Scan(&size)
						if err != nil && !errors.Is(err, sql.ErrNoRows) {
							return err
						}
						if err == nil {
							if _, err = tx.ExecContext(ctx, `DELETE FROM source_bodies WHERE digest=?`, digest); err != nil {
								return err
							}
							if _, err = tx.ExecContext(ctx, `UPDATE source_storage_usage SET bodies=bodies-1,compressed_bytes=compressed_bytes-? WHERE id=1`, size); err != nil {
								return err
							}
							changed = true
						}
					}
				}
			}
			if !changed {
				_, err := tx.ExecContext(ctx, `UPDATE source_storage_usage SET cleanup_group=NULL,cleanup_digest=NULL,cleanup_reason=NULL WHERE id=1`)
				return err
			}
			work++
		}
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("cleanup source history: %w", err)
	}
	return work, nil
}
