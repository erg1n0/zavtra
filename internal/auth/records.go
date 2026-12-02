package auth

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"
)

// timeLayout is the storage format for all auth timestamps: UTC RFC3339 with
// nanosecond precision, always terminated by "Z".
const timeLayout = time.RFC3339Nano

func formatTime(t time.Time) string { return t.UTC().Format(timeLayout) }

func parseNullableTime(value sql.NullString) (*time.Time, error) {
	if !value.Valid || value.String == "" {
		return nil, nil
	}
	parsed, err := time.Parse(timeLayout, value.String)
	if err != nil {
		return nil, fmt.Errorf("parse stored timestamp: %w", err)
	}
	utc := parsed.UTC()
	return &utc, nil
}

type adminRecord struct {
	ID             string
	Username       string
	PasswordHash   string
	TOTPSecret     []byte
	HasSecret      bool
	LastTOTPStep   int64 // -1 when the account has not completed enrollment
	FailedAttempts int
	LockedUntil    *time.Time
	Disabled       bool
}

func getAdminByUsername(ctx context.Context, tx *sql.Tx, username string) (adminRecord, error) {
	return scanAdmin(tx.QueryRowContext(ctx,
		`SELECT id, username, password_hash, totp_secret_encrypted, last_totp_step,
		        failed_attempts, locked_until, disabled
		   FROM admin_users WHERE username = ?`, username))
}

func getAdminByID(ctx context.Context, tx *sql.Tx, id string) (adminRecord, error) {
	return scanAdmin(tx.QueryRowContext(ctx,
		`SELECT id, username, password_hash, totp_secret_encrypted, last_totp_step,
		        failed_attempts, locked_until, disabled
		   FROM admin_users WHERE id = ?`, id))
}

func scanAdmin(row *sql.Row) (adminRecord, error) {
	var record adminRecord
	var secret []byte
	var lastStep sql.NullInt64
	var locked sql.NullString
	var disabled int
	err := row.Scan(&record.ID, &record.Username, &record.PasswordHash, &secret, &lastStep,
		&record.FailedAttempts, &locked, &disabled)
	if err != nil {
		return adminRecord{}, err
	}
	record.TOTPSecret = secret
	record.HasSecret = len(secret) > 0
	record.LastTOTPStep = -1
	if lastStep.Valid {
		record.LastTOTPStep = lastStep.Int64
	}
	if record.LockedUntil, err = parseNullableTime(locked); err != nil {
		return adminRecord{}, err
	}
	record.Disabled = disabled != 0
	return record, nil
}

func insertAdmin(ctx context.Context, tx *sql.Tx, id, username, passwordHash string, sealedSecret []byte, now time.Time) error {
	_, err := tx.ExecContext(ctx,
		`INSERT INTO admin_users(id, username, password_hash, totp_secret_encrypted, last_totp_step,
		                         failed_attempts, locked_until, disabled, created_at, updated_at)
		 VALUES (?, ?, ?, ?, NULL, 0, NULL, 0, ?, ?)`,
		id, username, passwordHash, sealedSecret, formatTime(now), formatTime(now))
	if err != nil {
		return fmt.Errorf("insert administrator: %w", translate(err))
	}
	return nil
}

func countAdmins(ctx context.Context, tx *sql.Tx) (int, error) {
	var count int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM admin_users`).Scan(&count); err != nil {
		return 0, fmt.Errorf("count administrators: %w", translate(err))
	}
	return count, nil
}

func updateAttempts(ctx context.Context, tx *sql.Tx, id string, failed int, lockedUntil *time.Time, now time.Time) error {
	var locked any
	if lockedUntil != nil {
		locked = formatTime(*lockedUntil)
	}
	_, err := tx.ExecContext(ctx,
		`UPDATE admin_users SET failed_attempts = ?, locked_until = ?, updated_at = ? WHERE id = ?`,
		failed, locked, formatTime(now), id)
	if err != nil {
		return fmt.Errorf("update authentication attempts: %w", translate(err))
	}
	return nil
}

func resetAttempts(ctx context.Context, tx *sql.Tx, id string, now time.Time) error {
	_, err := tx.ExecContext(ctx,
		`UPDATE admin_users SET failed_attempts = 0, locked_until = NULL, updated_at = ? WHERE id = ?`,
		formatTime(now), id)
	if err != nil {
		return fmt.Errorf("reset authentication attempts: %w", translate(err))
	}
	return nil
}

func setLastTOTPStep(ctx context.Context, tx *sql.Tx, id string, step int64, now time.Time) error {
	_, err := tx.ExecContext(ctx,
		`UPDATE admin_users SET last_totp_step = ?, updated_at = ? WHERE id = ?`,
		step, formatTime(now), id)
	if err != nil {
		return fmt.Errorf("record totp step: %w", translate(err))
	}
	return nil
}

func setPasswordHash(ctx context.Context, tx *sql.Tx, id, passwordHash string, now time.Time) error {
	_, err := tx.ExecContext(ctx,
		`UPDATE admin_users SET password_hash = ?, updated_at = ? WHERE id = ?`,
		passwordHash, formatTime(now), id)
	if err != nil {
		return fmt.Errorf("update password: %w", translate(err))
	}
	return nil
}

type sessionRecord struct {
	AdminUserID string
	Username    string
	CSRFHash    string
	CreatedAt   time.Time
	LastSeenAt  time.Time
	ExpiresAt   time.Time
	Revoked     bool
}

func insertSession(ctx context.Context, tx *sql.Tx, tokenHash, adminID, csrfHash string, now, expires time.Time) error {
	_, err := tx.ExecContext(ctx,
		`INSERT INTO sessions(token_hash, admin_user_id, csrf_token_hash, created_at, last_seen_at, expires_at, revoked_at)
		 VALUES (?, ?, ?, ?, ?, ?, NULL)`,
		tokenHash, adminID, csrfHash, formatTime(now), formatTime(now), formatTime(expires))
	if err != nil {
		return fmt.Errorf("insert session: %w", translate(err))
	}
	return nil
}

func getSession(ctx context.Context, tx *sql.Tx, tokenHash string) (sessionRecord, error) {
	var record sessionRecord
	var csrf, created, seen, expires string
	var revoked sql.NullString
	err := tx.QueryRowContext(ctx,
		`SELECT s.admin_user_id, u.username, s.csrf_token_hash, s.created_at, s.last_seen_at,
		        s.expires_at, s.revoked_at
		   FROM sessions s JOIN admin_users u ON u.id = s.admin_user_id
		  WHERE s.token_hash = ?`, tokenHash).
		Scan(&record.AdminUserID, &record.Username, &csrf, &created, &seen, &expires, &revoked)
	if err != nil {
		return sessionRecord{}, err
	}
	record.CSRFHash = csrf
	record.Revoked = revoked.Valid
	record.CreatedAt, err = time.Parse(timeLayout, created)
	if err != nil {
		return sessionRecord{}, fmt.Errorf("parse session creation time: %w", err)
	}
	record.LastSeenAt, err = time.Parse(timeLayout, seen)
	if err != nil {
		return sessionRecord{}, fmt.Errorf("parse session activity time: %w", err)
	}
	record.ExpiresAt, err = time.Parse(timeLayout, expires)
	if err != nil {
		return sessionRecord{}, fmt.Errorf("parse session expiry: %w", err)
	}
	return record, nil
}

func touchSession(ctx context.Context, tx *sql.Tx, tokenHash string, now time.Time) error {
	_, err := tx.ExecContext(ctx, `UPDATE sessions SET last_seen_at = ? WHERE token_hash = ?`,
		formatTime(now), tokenHash)
	if err != nil {
		return fmt.Errorf("touch session: %w", translate(err))
	}
	return nil
}

func revokeSession(ctx context.Context, tx *sql.Tx, tokenHash string, now time.Time) error {
	_, err := tx.ExecContext(ctx,
		`UPDATE sessions SET revoked_at = ? WHERE token_hash = ? AND revoked_at IS NULL`,
		formatTime(now), tokenHash)
	if err != nil {
		return fmt.Errorf("revoke session: %w", translate(err))
	}
	return nil
}

// revokeOtherSessions revokes every active session of the administrator except
// keepTokenHash (which may be empty to revoke all).
func revokeOtherSessions(ctx context.Context, tx *sql.Tx, adminID, keepTokenHash string, now time.Time) (int64, error) {
	result, err := tx.ExecContext(ctx,
		`UPDATE sessions SET revoked_at = ?
		  WHERE admin_user_id = ? AND revoked_at IS NULL AND token_hash <> ?`,
		formatTime(now), adminID, keepTokenHash)
	if err != nil {
		return 0, fmt.Errorf("revoke sessions: %w", translate(err))
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("count revoked sessions: %w", err)
	}
	return affected, nil
}

func insertRecoveryCodes(ctx context.Context, tx *sql.Tx, adminID string, hashes []string, now time.Time) error {
	for _, hash := range hashes {
		id, err := newUUID()
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO recovery_codes(id, admin_user_id, code_hash, used_at, created_at) VALUES (?, ?, ?, NULL, ?)`,
			id, adminID, hash, formatTime(now)); err != nil {
			return fmt.Errorf("insert recovery code: %w", translate(err))
		}
	}
	return nil
}

// consumeRecoveryCode marks an unused code as used. The conditional update is
// the single-use guard: a concurrently or previously used code changes no rows.
func consumeRecoveryCode(ctx context.Context, tx *sql.Tx, adminID, hash string, now time.Time) (bool, error) {
	result, err := tx.ExecContext(ctx,
		`UPDATE recovery_codes SET used_at = ?
		  WHERE admin_user_id = ? AND code_hash = ? AND used_at IS NULL`,
		formatTime(now), adminID, hash)
	if err != nil {
		return false, fmt.Errorf("consume recovery code: %w", translate(err))
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("count consumed recovery codes: %w", err)
	}
	return affected == 1, nil
}

func deleteRecoveryCodes(ctx context.Context, tx *sql.Tx, adminID string) error {
	if _, err := tx.ExecContext(ctx, `DELETE FROM recovery_codes WHERE admin_user_id = ?`, adminID); err != nil {
		return fmt.Errorf("delete recovery codes: %w", translate(err))
	}
	return nil
}

func countUnusedRecoveryCodes(ctx context.Context, tx *sql.Tx, adminID string) (int, error) {
	var count int
	if err := tx.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM recovery_codes WHERE admin_user_id = ? AND used_at IS NULL`,
		adminID).Scan(&count); err != nil {
		return 0, fmt.Errorf("count recovery codes: %w", translate(err))
	}
	return count, nil
}

func newUUID() (string, error) {
	token, err := newToken(16)
	if err != nil {
		return "", err
	}
	return strings.ToLower(token), nil
}
