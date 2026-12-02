package profile

import (
	"context"
	"database/sql"
	"fmt"

	"energy-mk/internal/apperr"
	"energy-mk/internal/identity"
)

// EnsureUser stores the Telegram identity, creating the row when absent and
// updating the metadata allowed by this capability otherwise. It never accepts
// a phone number or contacts, and it clears any stale setup draft when a
// previously deleted user reappears as a new row.
func (s *Service) EnsureUser(ctx context.Context, contact Contact) (User, error) {
	if !contact.UserID.Valid() {
		return User{}, &apperr.ValidationError{Field: "user_id", Err: fmt.Errorf("must be positive")}
	}
	if !contact.ChatID.Valid() {
		return User{}, &apperr.ValidationError{Field: "chat_id", Err: fmt.Errorf("must not be zero")}
	}
	now := formatTime(s.now())

	var exists int
	err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM users WHERE id = ?`, int64(contact.UserID)).Scan(&exists)
	if err != nil {
		return User{}, fmt.Errorf("look up user %d: %w", contact.UserID, translate(err))
	}

	if exists == 0 {
		_, err = s.db.ExecContext(ctx, `
INSERT INTO users (id, chat_id, username, display_name, photo_file_id, timezone, blocked, deletion_requested, created_at, updated_at, language_code)
VALUES (?, ?, ?, ?, ?, 'Europe/Kyiv', 0, 0, ?, ?, ?)`,
			int64(contact.UserID), int64(contact.ChatID), nullString(contact.Username),
			contact.DisplayName, nullString(contact.PhotoFileRef), now, now, contact.LanguageCode)
		if err != nil {
			return User{}, fmt.Errorf("create user %d: %w", contact.UserID, translate(err))
		}
		// A user identifier that reappears after deletion starts clean.
		if err := s.clearDraft(ctx, contact.UserID); err != nil {
			return User{}, err
		}
	} else {
		_, err = s.db.ExecContext(ctx, `
UPDATE users SET chat_id = ?, username = ?, display_name = ?, photo_file_id = ?, language_code = ?, updated_at = ?
WHERE id = ?`,
			int64(contact.ChatID), nullString(contact.Username), contact.DisplayName,
			nullString(contact.PhotoFileRef), contact.LanguageCode, now, int64(contact.UserID))
		if err != nil {
			return User{}, fmt.Errorf("update user %d: %w", contact.UserID, translate(err))
		}
	}
	return s.User(ctx, contact.UserID)
}

// User returns the stored identity metadata.
func (s *Service) User(ctx context.Context, userID identity.UserID) (User, error) {
	row := s.db.QueryRowContext(ctx, `
SELECT id, chat_id, username, display_name, language_code, photo_file_id, blocked, deletion_requested, created_at, updated_at
FROM users WHERE id = ?`, int64(userID))
	user, err := scanUser(row)
	if err != nil {
		return User{}, fmt.Errorf("load user %d: %w", userID, translate(err))
	}
	return user, nil
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanUser(row rowScanner) (User, error) {
	var (
		user                        User
		id, chatID                  int64
		username, display, language sql.NullString
		photo                       sql.NullString
		blocked, deletionRequested  int
		createdAt, updatedAt        string
	)
	if err := row.Scan(&id, &chatID, &username, &display, &language, &photo, &blocked, &deletionRequested, &createdAt, &updatedAt); err != nil {
		return User{}, err
	}
	created, err := parseTime(createdAt)
	if err != nil {
		return User{}, err
	}
	updated, err := parseTime(updatedAt)
	if err != nil {
		return User{}, err
	}
	user = User{
		ID:                identity.UserID(id),
		ChatID:            identity.ChatID(chatID),
		Username:          username.String,
		DisplayName:       display.String,
		LanguageCode:      language.String,
		PhotoFileRef:      photo.String,
		Blocked:           blocked == 1,
		DeletionRequested: deletionRequested == 1,
		CreatedAt:         created,
		UpdatedAt:         updated,
	}
	return user, nil
}

func nullString(value string) any {
	if value == "" {
		return nil
	}
	return value
}
