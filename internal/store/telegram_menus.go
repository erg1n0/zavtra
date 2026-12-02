package store

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"
)

// TelegramMenuTime uses a fixed-width UTC encoding so index order agrees with
// time order, including when two events fall in the same second.
func TelegramMenuTime(t time.Time) string {
	return t.UTC().Format("2006-01-02T15:04:05.000000000Z")
}

// ExpireTelegramMenus invalidates the user's menus except keepToken; an empty
// token invalidates them all. Call this in the settings write transaction.
func ExpireTelegramMenus(ctx context.Context, tx *sql.Tx, userID int64, keepToken string, now time.Time) error {
	stamp := TelegramMenuTime(now)
	if _, err := tx.ExecContext(ctx, `UPDATE telegram_menus SET expires_at=?,updated_at=?
WHERE user_id=? AND token<>? AND expires_at>?`, stamp, stamp, userID, keepToken, stamp); err != nil {
		return fmt.Errorf("expire telegram menus: %w", err)
	}
	return nil
}

// ExpireTelegramMenusScoped invalidates the user's live menus on the given
// screens except keepToken. A non-empty profileKey restricts the update to
// menus bound to that fixed-slot profile; an empty key restricts it to unbound
// member-shared menus, so a scope edit leaves shared settings valid and a
// shared write leaves profile scope menus valid. Call this in the settings
// write transaction.
func ExpireTelegramMenusScoped(ctx context.Context, tx *sql.Tx, userID int64, keepToken string, screens []string, profileKey string, now time.Time) error {
	if len(screens) == 0 {
		return fmt.Errorf("expire telegram menus: no screens")
	}
	stamp := TelegramMenuTime(now)
	placeholders := make([]string, len(screens))
	args := make([]any, 0, len(screens)+6)
	args = append(args, stamp, stamp, userID, keepToken, stamp)
	for i, screen := range screens {
		placeholders[i] = "?"
		args = append(args, screen)
	}
	query := `UPDATE telegram_menus SET expires_at=?,updated_at=?
WHERE user_id=? AND token<>? AND expires_at>? AND screen IN (` + strings.Join(placeholders, ",") + `)`
	if profileKey != "" {
		query += ` AND COALESCE(json_extract(draft,'$.target_profile'),'home')=?`
		args = append(args, profileKey)
	} else {
		query += ` AND COALESCE(json_extract(draft,'$.target_profile'),'')=''`
	}
	if _, err := tx.ExecContext(ctx, query, args...); err != nil {
		return fmt.Errorf("expire telegram menus: %w", err)
	}
	return nil
}

// RemoveTelegramMenus removes all user menus and their cascade-linked buttons.
func RemoveTelegramMenus(ctx context.Context, tx *sql.Tx, userID int64) error {
	if _, err := tx.ExecContext(ctx, `DELETE FROM telegram_menus WHERE user_id=?`, userID); err != nil {
		return fmt.Errorf("remove telegram menus: %w", err)
	}
	return nil
}

// DeleteExpiredTelegramMenus removes expired menus and their buttons. A
// positive limit bounds work on hot paths; zero removes all for retention.
func DeleteExpiredTelegramMenus(ctx context.Context, tx *sql.Tx, now time.Time, limit int) (int64, error) {
	stamp := TelegramMenuTime(now)
	var result sql.Result
	var err error
	if limit > 0 {
		result, err = tx.ExecContext(ctx, `DELETE FROM telegram_menus WHERE token IN (
SELECT token FROM telegram_menus WHERE expires_at<=? ORDER BY expires_at,token LIMIT ?)`, stamp, limit)
	} else {
		result, err = tx.ExecContext(ctx, `DELETE FROM telegram_menus WHERE expires_at<=?`, stamp)
	}
	if err != nil {
		return 0, fmt.Errorf("delete expired telegram menus: %w", err)
	}
	count, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("count expired telegram menus: %w", err)
	}
	return count, nil
}
