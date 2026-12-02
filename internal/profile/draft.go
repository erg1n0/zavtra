package profile

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	"energy-mk/internal/identity"
	"energy-mk/internal/schedule/model"
)

const draftKeyPrefix = "profile_setup:"

// draftKey scopes a setup draft to one fixed slot so two sessions never share
// or overwrite each other's staged scope. Home keeps the legacy per-user key
// so existing in-flight drafts keep resuming.
func draftKey(userID identity.UserID, name Name) string {
	key := draftKeyPrefix + strconv.FormatInt(int64(userID), 10)
	if name == "" || name == Home {
		return key
	}
	return key + ":" + string(name)
}

type draftRecord struct {
	Profile  Name   `json:"profile,omitempty"`
	Region   string `json:"region"`
	Operator string `json:"operator,omitempty"`
	// Create records that the slot was free when staging started, so a later
	// commit never turns an add into an edit of a concurrently created profile.
	Create bool `json:"create,omitempty"`
}

// loadDraftFor returns the in-progress selection for one fixed slot, or a zero
// Draft when none exists. A draft written for another slot is ignored rather
// than applied to the requested one.
func (s *Service) loadDraftFor(ctx context.Context, userID identity.UserID, name Name) (Draft, error) {
	var value, updatedAt string
	err := s.db.QueryRowContext(ctx, `SELECT value, updated_at FROM settings WHERE key = ?`, draftKey(userID, name)).Scan(&value, &updatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return Draft{}, nil
	}
	if err != nil {
		return Draft{}, fmt.Errorf("load profile draft for user %d: %w", userID, err)
	}
	var record draftRecord
	if err := json.Unmarshal([]byte(value), &record); err != nil {
		return Draft{}, fmt.Errorf("load profile draft for user %d: %w", userID, err)
	}
	if record.Profile != "" && record.Profile != name {
		return Draft{}, nil
	}
	updated, err := parseTime(updatedAt)
	if err != nil {
		return Draft{}, err
	}
	return Draft{
		Region:    model.RegionID(record.Region),
		Operator:  model.OperatorID(record.Operator),
		Create:    record.Create,
		UpdatedAt: updated,
	}, nil
}

// saveDraftFor stores an in-progress selection for one fixed slot until the
// queue is confirmed.
func (s *Service) saveDraftFor(ctx context.Context, userID identity.UserID, name Name, draft Draft) error {
	payload, err := json.Marshal(draftRecord{
		Profile:  name,
		Region:   string(draft.Region),
		Operator: string(draft.Operator),
		Create:   draft.Create,
	})
	if err != nil {
		return fmt.Errorf("encode profile draft for user %d: %w", userID, err)
	}
	_, err = s.db.ExecContext(ctx, `
INSERT INTO settings (key, value, updated_at) VALUES (?, ?, ?)
ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at`,
		draftKey(userID, name), string(payload), formatTime(s.now()))
	if err != nil {
		return fmt.Errorf("save profile draft for user %d: %w", userID, err)
	}
	return nil
}

// loadDraft returns the Home setup draft for the legacy onboarding flow.
func (s *Service) loadDraft(ctx context.Context, userID identity.UserID) (Draft, error) {
	return s.loadDraftFor(ctx, userID, Home)
}

// saveDraft stores a Home setup draft for the legacy onboarding flow.
func (s *Service) saveDraft(ctx context.Context, userID identity.UserID, draft Draft) error {
	return s.saveDraftFor(ctx, userID, Home, draft)
}

func (s *Service) clearDraftFor(ctx context.Context, userID identity.UserID, name Name) error {
	if _, err := s.db.ExecContext(ctx, `DELETE FROM settings WHERE key = ?`, draftKey(userID, name)); err != nil {
		return fmt.Errorf("clear profile draft for user %d: %w", userID, err)
	}
	return nil
}

func (s *Service) clearDraft(ctx context.Context, userID identity.UserID) error {
	return s.clearDraftFor(ctx, userID, Home)
}
