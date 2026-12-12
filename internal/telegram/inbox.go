package telegram

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/store"
)

// InboxEntry is one durable update awaiting processing.
type InboxEntry struct {
	UpdateID   int64
	Payload    []byte
	ReceivedAt time.Time
}

// inboxRedactedPayload replaces the identifying update body once an update is
// acknowledged. The update id, timestamps and failure reason live in their own
// columns, so nothing that identifies a person survives processing.
const inboxRedactedPayload = `{"redacted":true}`

// Inbox is the durable update inbox. Commit stores updates and advances the
// persisted next offset in one transaction, so a crash can never leave the
// offset ahead of a lost update or an update stored after the offset advanced.
type Inbox interface {
	Commit(ctx context.Context, updates []Update, nextOffset int64) error
	Pending(ctx context.Context, limit int) ([]InboxEntry, error)
	PendingEntry(ctx context.Context, updateID int64) (InboxEntry, bool, error)
	MarkProcessed(ctx context.Context, updateID int64) error
	Offset(ctx context.Context) (int64, error)
}

// PendingEntry reloads one unprocessed update immediately before dispatch.
// The boolean is false when it has already been acknowledged or removed.
func (s *SQLInbox) PendingEntry(ctx context.Context, updateID int64) (InboxEntry, bool, error) {
	var entry InboxEntry
	var payload, receivedAt string
	err := s.db.QueryRowContext(ctx, `
SELECT update_id, payload, received_at FROM inbox_updates
WHERE update_id = ? AND processed_at IS NULL`, updateID).Scan(&entry.UpdateID, &payload, &receivedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return InboxEntry{}, false, nil
	}
	if err != nil {
		return InboxEntry{}, false, fmt.Errorf("reload pending telegram update %d: %w", updateID, err)
	}
	entry.Payload = []byte(payload)
	if parsed, err := time.Parse(time.RFC3339, receivedAt); err == nil {
		entry.ReceivedAt = parsed
	}
	return entry, true, nil
}

// SQLInbox persists the inbox in the inbox_updates and telegram_offset tables.
// The caller owns the database.
type SQLInbox struct {
	db    *sql.DB
	clock clock.Clock
}

// NewSQLInbox builds an inbox over the shared database.
func NewSQLInbox(db *sql.DB, c clock.Clock) (*SQLInbox, error) {
	if db == nil {
		return nil, fmt.Errorf("telegram inbox: missing database")
	}
	if c == nil {
		c = clock.SystemClock{}
	}
	return &SQLInbox{db: db, clock: c}, nil
}

// Commit stores every update and advances the offset atomically. Replaying an
// already stored update is harmless: the row is kept once.
func (s *SQLInbox) Commit(ctx context.Context, updates []Update, nextOffset int64) error {
	if len(updates) == 0 && nextOffset <= 0 {
		return nil
	}
	receivedAt := s.clock.Now().UTC().Format(time.RFC3339)
	err := store.WithTx(ctx, s.db, func(tx *sql.Tx) error {
		for _, update := range updates {
			payload, err := json.Marshal(update)
			if err != nil {
				return fmt.Errorf("encode update %d: %w", update.UpdateID, err)
			}
			if _, err := tx.ExecContext(ctx, `
INSERT INTO inbox_updates (update_id, payload, received_at) VALUES (?, ?, ?)
ON CONFLICT(update_id) DO NOTHING`, update.UpdateID, string(payload), receivedAt); err != nil {
				return fmt.Errorf("store update %d: %w", update.UpdateID, err)
			}
		}
		if nextOffset > 0 {
			if _, err := tx.ExecContext(ctx, `
UPDATE telegram_offset SET next_update_id = CASE WHEN next_update_id < ? THEN ? ELSE next_update_id END
WHERE id = 1`, nextOffset, nextOffset); err != nil {
				return fmt.Errorf("advance telegram offset: %w", err)
			}
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("commit telegram inbox: %w", err)
	}
	return nil
}

// Pending lists unprocessed updates oldest first.
func (s *SQLInbox) Pending(ctx context.Context, limit int) ([]InboxEntry, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := s.db.QueryContext(ctx, `
SELECT update_id, payload, received_at FROM inbox_updates
WHERE processed_at IS NULL ORDER BY update_id LIMIT ?`, limit)
	if err != nil {
		return nil, fmt.Errorf("list pending telegram updates: %w", err)
	}
	defer func() {
		_ = rows.Close()
	}()
	var entries []InboxEntry
	for rows.Next() {
		var (
			entry      InboxEntry
			payload    string
			receivedAt string
		)
		if err := rows.Scan(&entry.UpdateID, &payload, &receivedAt); err != nil {
			return nil, fmt.Errorf("read pending telegram update: %w", err)
		}
		entry.Payload = []byte(payload)
		if parsed, err := time.Parse(time.RFC3339, receivedAt); err == nil {
			entry.ReceivedAt = parsed
		}
		entries = append(entries, entry)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read pending telegram updates: %w", err)
	}
	return entries, nil
}

// MarkProcessed marks one update handled and replaces its identifying payload
// with non-identifying metadata. Marking an already processed update is a no-op
// so a replay after a partial shutdown stays harmless.
func (s *SQLInbox) MarkProcessed(ctx context.Context, updateID int64) error {
	if _, err := s.db.ExecContext(ctx, `
UPDATE inbox_updates SET processed_at = ?, payload = ? WHERE update_id = ? AND processed_at IS NULL`,
		s.clock.Now().UTC().Format(time.RFC3339), inboxRedactedPayload, updateID); err != nil {
		return fmt.Errorf("mark telegram update %d processed: %w", updateID, err)
	}
	return nil
}

// MarkFailed acknowledges a permanently failed update and retains its terminal
// failure for administrative inspection. The identifying payload is replaced by
// non-identifying metadata in the same statement, so a failed update never keeps
// message text or user names. Replays preserve the original outcome.
func (s *SQLInbox) MarkFailed(ctx context.Context, updateID int64, reason string) error {
	now := s.clock.Now().UTC().Format(time.RFC3339)
	if _, err := s.db.ExecContext(ctx, `
UPDATE inbox_updates SET processed_at = ?, failed_at = ?, failure_reason = ?, payload = ?
WHERE update_id = ? AND processed_at IS NULL`, now, now, reason, inboxRedactedPayload, updateID); err != nil {
		return fmt.Errorf("mark telegram update %d failed: %w", updateID, err)
	}
	return nil
}

// Offset reports the next update id to request.
func (s *SQLInbox) Offset(ctx context.Context) (int64, error) {
	var offset int64
	if err := s.db.QueryRowContext(ctx, `SELECT next_update_id FROM telegram_offset WHERE id = 1`).Scan(&offset); err != nil {
		return 0, fmt.Errorf("read telegram offset: %w", err)
	}
	return offset, nil
}
