package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"fmt"
	"time"
)

// Append records an audit event. subjectRef must be opaque, never a user identifier.
// Personal data belongs only in the separately deletable subject map.
func Append(ctx context.Context, tx *sql.Tx, actor, action, outcome, subjectRef string) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO audit_log(id,actor,action,outcome,subject_ref,created_at) VALUES (?,?,?,?,?,?)`, rand.Text(), actor, action, outcome, nullableSubject(subjectRef), time.Now().UTC().Format(time.RFC3339Nano))
	if err != nil {
		return fmt.Errorf("append audit: %w", Translate(err))
	}
	return nil
}

func nullableSubject(ref string) any {
	if ref == "" {
		return nil
	}
	return ref
}

// EnsureSubject creates a one-to-one mapping, or accepts the identical mapping.
func EnsureSubject(ctx context.Context, tx *sql.Tx, subjectRef string, userID int64) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO audit_subject_map(subject_ref,user_id) VALUES (?,?) ON CONFLICT(subject_ref) DO UPDATE SET user_id=excluded.user_id WHERE audit_subject_map.user_id=excluded.user_id`, subjectRef, userID)
	if err != nil {
		return fmt.Errorf("ensure audit subject: %w", Translate(err))
	}
	var mapped int64
	if err := tx.QueryRowContext(ctx, `SELECT user_id FROM audit_subject_map WHERE subject_ref=?`, subjectRef).Scan(&mapped); err != nil {
		return fmt.Errorf("read audit subject: %w", Translate(err))
	}
	if mapped != userID {
		return &Conflict{Err: fmt.Errorf("audit subject already mapped")}
	}
	return nil
}

// DeleteSubject removes only mutable linkage; immutable audit events survive.
func DeleteSubject(ctx context.Context, tx *sql.Tx, userID int64) error {
	if _, err := tx.ExecContext(ctx, `DELETE FROM audit_subject_map WHERE user_id=?`, userID); err != nil {
		return fmt.Errorf("delete audit subject: %w", Translate(err))
	}
	return nil
}
