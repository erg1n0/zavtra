package telegram

import (
	"context"
	"database/sql"
	"time"

	"energy-mk/internal/store"
)

// ExpireOthers invalidates every other menu of the user in the caller's
// transaction.
func (r *MenuRepository) ExpireOthers(ctx context.Context, tx *sql.Tx, userID int64, keepToken string, now time.Time) error {
	return store.ExpireTelegramMenus(ctx, tx, userID, keepToken, now)
}

// RemoveAll deletes the user's menus and cascade-linked handles in the caller's
// terminal transaction.
func (r *MenuRepository) RemoveAll(ctx context.Context, tx *sql.Tx, userID int64) error {
	return store.RemoveTelegramMenus(ctx, tx, userID)
}

// ExpireScoped invalidates only the menus a committed change made stale: the
// given screens, and either menus bound to one fixed-slot profile or unbound
// member-shared menus.
func (r *MenuRepository) ExpireScoped(ctx context.Context, tx *sql.Tx, userID int64, keepToken string, screens []string, profileKey string, now time.Time) error {
	return store.ExpireTelegramMenusScoped(ctx, tx, userID, keepToken, screens, profileKey, now)
}
