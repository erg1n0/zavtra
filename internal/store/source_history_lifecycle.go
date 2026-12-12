package store

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

// SourceHistoryFinalization records a terminal processing outcome. Unknown commits
// must not be represented as confirmed or assigned an inferred changed value.
// Confirmed catalogue-only commits carry no scheduling acceptance or change.
type SourceHistoryFinalization struct {
	CompletedAt                                             time.Time
	ParseOutcome, CommitOutcome, FailureStage, FailureClass string
}

func FinalizeSourceHistoryResult(ctx context.Context, db *sql.DB, id string, f SourceHistoryFinalization) error {
	if id == "" || f.CompletedAt.IsZero() || f.ParseOutcome == "pending" || f.CommitOutcome == "pending" || (f.CommitOutcome == "confirmed" && f.ParseOutcome != "catalogue_only") {
		return errors.New("invalid source history finalization")
	}
	return WithTx(ctx, db, func(tx *sql.Tx) error {
		r, err := tx.ExecContext(ctx, `UPDATE source_results SET completed_at=?,parse_outcome=?,commit_outcome=?,failure_stage=?,failure_class=? WHERE result_id=? AND completed_at IS NULL AND parse_outcome='pending' AND commit_outcome='pending'`, f.CompletedAt.UTC().UnixMilli(), f.ParseOutcome, f.CommitOutcome, f.FailureStage, f.FailureClass, id)
		if err := sourceHistoryUpdated(r, err); err != nil {
			return err
		}
		return finalizeAttemptChanges(ctx, tx, id)
	})
}

func finalizeAttemptChanges(ctx context.Context, tx *sql.Tx, resultID string) error {
	var group string
	if err := tx.QueryRowContext(ctx, `SELECT fetch_group_id FROM source_results WHERE result_id=?`, resultID).Scan(&group); err != nil {
		return err
	}
	var sealed, expected, count, done int
	err := tx.QueryRowContext(ctx, `SELECT c.sealed,coalesce(c.expected_results,-1),count(r.result_id),coalesce(sum(r.completed_at IS NOT NULL AND r.parse_outcome<>'pending' AND r.commit_outcome<>'pending'),0) FROM source_attempts c LEFT JOIN source_results r ON r.fetch_group_id=c.fetch_group_id WHERE c.fetch_group_id=? AND c.coordinator=1 AND c.evicting=0 GROUP BY c.attempt_id`, group).Scan(&sealed, &expected, &count, &done)
	if err != nil {
		return err
	}
	if sealed != 1 || expected < 0 || expected != count || done != expected {
		return nil
	}
	rows, err := tx.QueryContext(ctx, `SELECT a.attempt_id,a.http_succeeded,count(l.result_id),coalesce(sum(CASE WHEN r.completed_at IS NULL OR r.parse_outcome<>'accepted' OR r.commit_outcome<>'confirmed' OR r.changed IS NULL THEN 1 ELSE 0 END),0),coalesce(sum(r.changed=1),0),coalesce(sum(r.changed=0),0) FROM source_attempts a LEFT JOIN source_result_attempts l ON l.attempt_id=a.attempt_id LEFT JOIN source_results r ON r.result_id=l.result_id WHERE a.fetch_group_id=? GROUP BY a.attempt_id,a.http_succeeded`, group)
	if err != nil {
		return err
	}
	type attemptChange struct {
		id    string
		value any
	}
	var changes []attemptChange
	for rows.Next() {
		var id string
		var succeeded sql.NullInt64
		var consumers, unsuitable, appended, unchanged int
		if err := rows.Scan(&id, &succeeded, &consumers, &unsuitable, &appended, &unchanged); err != nil {
			_ = rows.Close()
			return err
		}
		var value any
		if succeeded.Valid && succeeded.Int64 == 1 && consumers > 0 && unsuitable == 0 {
			if appended > 0 {
				value = 1
			} else if unchanged == consumers {
				value = 0
			}
		}
		changes = append(changes, attemptChange{id: id, value: value})
	}
	err = rows.Err()
	closeErr := rows.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	for _, change := range changes {
		if _, err := tx.ExecContext(ctx, `UPDATE source_attempts SET changed=? WHERE attempt_id=? AND fetch_group_id=?`, change.value, change.id, group); err != nil {
			return err
		}
	}
	return nil
}

func sourceHistoryUpdated(r sql.Result, err error) error {
	if err != nil {
		return err
	}
	n, err := r.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return errors.New("source history row unavailable")
	}
	return nil
}

// SealSourceHistoryGroup freezes the exact admitted consumer set. It never seals
// a partially recorded set or silently revises a previous declaration.
func SealSourceHistoryGroup(ctx context.Context, db *sql.DB, group string, expected int) error {
	if group == "" || expected < 0 || expected > 16 {
		return errors.New("invalid source history seal")
	}
	return WithTx(ctx, db, func(tx *sql.Tx) error {
		r, err := tx.ExecContext(ctx, `UPDATE source_attempts SET sealed=1,expected_results=? WHERE fetch_group_id=? AND coordinator=1 AND sealed=0 AND evicting=0 AND (SELECT count(*) FROM source_results WHERE fetch_group_id=?)=?`, expected, group, group, expected)
		return sourceHistoryUpdated(r, err)
	})
}

// SourceHistoryGroupOutcome returns unknown, failed, or accepted only for a
// sealed group whose declared consumers have all durably finalized.
func SourceHistoryGroupOutcome(ctx context.Context, db *sql.DB, group string) (string, error) {
	var outcome string
	err := WithTx(ctx, db, func(tx *sql.Tx) error {
		var sealed, expected, count, done, unknown, failed int
		err := tx.QueryRowContext(ctx, `SELECT c.sealed,coalesce(c.expected_results,-1),count(r.result_id),coalesce(sum(r.completed_at IS NOT NULL AND r.parse_outcome<>'pending' AND r.commit_outcome<>'pending'),0),coalesce(sum(r.commit_outcome='unknown'),0),coalesce(sum(r.parse_outcome IN ('failed','rejected') OR r.commit_outcome='failed'),0) FROM source_attempts c LEFT JOIN source_results r ON r.fetch_group_id=c.fetch_group_id WHERE c.fetch_group_id=? AND c.coordinator=1 AND c.evicting=0 GROUP BY c.attempt_id`, group).Scan(&sealed, &expected, &count, &done, &unknown, &failed)
		if err != nil {
			return err
		}
		if sealed != 1 || expected != count || done != expected {
			return errors.New("source history group incomplete")
		}
		outcome = "accepted"
		if failed > 0 {
			outcome = "failed"
		}
		if unknown > 0 {
			outcome = "unknown"
		}
		return nil
	})
	return outcome, err
}
