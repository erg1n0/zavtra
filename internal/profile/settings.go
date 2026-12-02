package profile

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"energy-mk/internal/apperr"
	"energy-mk/internal/identity"
	"energy-mk/internal/schedule/model"
)

func (s *Service) updateProfileSettings(ctx context.Context, userID identity.UserID, query string, args ...any) (Profile, error) {
	args = append(args, formatTime(s.now()), int64(userID))
	if _, err := s.db.ExecContext(ctx, query, args...); err != nil {
		return Profile{}, fmt.Errorf("update profile for user %d: %w", userID, translate(err))
	}
	return s.ActiveProfile(ctx, userID)
}

// UpdateAlerts replaces the member's alert categories. An all-enabled or
// all-disabled value implements the all-alerts control without changing silence.
func (s *Service) UpdateAlerts(ctx context.Context, userID identity.UserID, alerts Alerts) (Profile, error) {
	return s.updateSharedSettings(ctx, userID, func(settings *sharedSettings) {
		settings.alerts = alerts
	})
}

// SetLeadMinutes changes the pre-outage warning lead and re-evaluates pending
// intents for the user so a warning is not delivered with the previous lead.
func (s *Service) SetLeadMinutes(ctx context.Context, userID identity.UserID, minutes int) (Profile, error) {
	if minutes < MinLeadMinutes || minutes > MaxLeadMinutes {
		return Profile{}, &apperr.ValidationError{Field: "lead_minutes", Err: fmt.Errorf("must be between %d and %d", MinLeadMinutes, MaxLeadMinutes)}
	}
	return s.updateSharedSettings(ctx, userID, func(settings *sharedSettings) {
		settings.lead = minutes
	})
}

// SetQuietHours sets or clears (nil) the recurring window. It never touches the
// manual-pause state. The change and its policy-history row commit together.
func (s *Service) SetQuietHours(ctx context.Context, userID identity.UserID, window *QuietHours) (Profile, error) {
	if window != nil && !window.Valid() {
		return Profile{}, &apperr.ValidationError{Field: "quiet_hours", Err: fmt.Errorf("window must have distinct boundaries within a day")}
	}
	return s.updateSharedSettings(ctx, userID, func(settings *sharedSettings) {
		settings.quiet = quietValue(window)
	})
}


// SetSilence toggles one profile's indefinite silence. It writes only that
// profile's notifications_enabled, clears any legacy resume instant, and never
// writes member-level pause policy or touches quiet hours. Enabling silence
// also cancels that profile's pending schedule work and closes its unresolved
// digest generations in the same commit, so clearing silence before the next
// evaluation can never release a backlog; sibling profiles are untouched.
func (s *Service) SetSilence(ctx context.Context, userID identity.UserID, profileID string, silent bool) (Profile, error) {
	if profileID == "" {
		return Profile{}, ErrProfileNotFound
	}
	var result Profile
	err := s.transactPolicy(ctx, func(bound *Service) error {
		current, err := scanProfile(bound.db.QueryRowContext(ctx, activeProfileQuery+` AND p.id = ?`, int64(userID), profileID))
		if errors.Is(err, sql.ErrNoRows) {
			return ErrProfileNotFound
		}
		if err != nil {
			return fmt.Errorf("load profile for silence: %w", err)
		}
		if current.Pause.Active == silent {
			result = current
			return nil
		}
		enabled := 1
		if silent {
			enabled = 0
		}
		if _, err := bound.db.ExecContext(ctx, `
UPDATE profiles SET notifications_enabled = ?, paused_until = NULL, updated_at = ?
WHERE id = ? AND user_id = ? AND active = 1`,
			enabled, formatTime(bound.now()), profileID, int64(userID)); err != nil {
			return fmt.Errorf("set profile %s silence: %w", profileID, translate(err))
		}
		if silent {
			// The evaluator cancels a silenced profile's backlog on its next
			// pass, but a toggle that clears before that pass would expose the
			// old work as enabled again. Cancel it here, in the same commit.
			if err := bound.invalidateProfile(ctx, userID, profileID, ReasonSilence); err != nil {
				return err
			}
		}
		current.Pause = Pause{Active: silent}
		result = current
		return nil
	})
	if err != nil {
		return Profile{}, err
	}
	return result, nil
}

// SetEmergencyBypass controls whether announcements may bypass quiet hours and
// pause for this user.
func (s *Service) SetEmergencyBypass(ctx context.Context, userID identity.UserID, enabled bool) (Profile, error) {
	return s.updateSharedSettings(ctx, userID, func(settings *sharedSettings) {
		settings.bypass = enabled
	})
}

// SetLocalities applies verified locality identifiers for the profile's region.
// Free text is rejected; a region without a verified list cannot store
// localities.
func (s *Service) SetLocalities(ctx context.Context, userID identity.UserID, localities []string) (Profile, error) {
	active, err := s.ActiveProfile(ctx, userID)
	if err != nil {
		return Profile{}, err
	}
	verified, err := s.Localities(ctx, active.Region)
	if err != nil {
		return Profile{}, err
	}
	if len(localities) == 0 {
		return s.updateProfileSettings(ctx, userID, `
UPDATE profiles SET localities = '[]', updated_at = ? WHERE user_id = ? AND active = 1`)
	}
	if len(verified) == 0 {
		return Profile{}, &apperr.ValidationError{Field: "localities", Err: fmt.Errorf("no verified locality list for region %s", active.Region)}
	}
	allowed := make(map[string]struct{}, len(verified))
	for _, option := range verified {
		allowed[option.ID] = struct{}{}
	}
	seen := make(map[string]struct{}, len(localities))
	normalized := make([]string, 0, len(localities))
	for _, locality := range localities {
		if _, ok := allowed[locality]; !ok {
			return Profile{}, &apperr.ValidationError{Field: "localities", Err: fmt.Errorf("locality %q is not in the verified list", locality)}
		}
		if _, dup := seen[locality]; dup {
			continue
		}
		seen[locality] = struct{}{}
		normalized = append(normalized, locality)
	}
	payload, err := json.Marshal(sortLocalities(normalized))
	if err != nil {
		return Profile{}, fmt.Errorf("encode localities: %w", err)
	}
	return s.updateProfileSettings(ctx, userID, `
UPDATE profiles SET localities = ?, updated_at = ? WHERE user_id = ? AND active = 1`, string(payload))
}

// RequestDeletion records the deletion request, stops asynchronous
// notifications, and keeps the profile for administrator completion.
func (s *Service) RequestDeletion(ctx context.Context, userID identity.UserID) (Profile, error) {
	if _, err := s.User(ctx, userID); err != nil {
		return Profile{}, err
	}
	if err := s.invalidate(ctx, userID, ReasonDeletion); err != nil {
		return Profile{}, err
	}
	if _, err := s.db.ExecContext(ctx, `UPDATE users SET deletion_requested = 1, updated_at = ? WHERE id = ?`, formatTime(s.now()), int64(userID)); err != nil {
		return Profile{}, fmt.Errorf("mark user %d deletion requested: %w", userID, translate(err))
	}
	_, err := s.db.ExecContext(ctx, `UPDATE profiles SET deletion_requested = 1, updated_at = ? WHERE user_id = ?`, formatTime(s.now()), int64(userID))
	if err != nil {
		return Profile{}, fmt.Errorf("mark profile deletion requested for user %d: %w", userID, translate(err))
	}
	active, err := s.ActiveProfile(ctx, userID)
	if err != nil {
		if errors.Is(err, apperr.ErrNotFound) {
			// A member may have Work or Family without Home. The request was
			// still recorded, so report it rather than a zero profile.
			return Profile{DeletionRequested: true}, nil
		}
		return Profile{}, err
	}
	return active, nil
}

// SupportView is the allowlisted operational metadata shown to administrators.
// It deliberately contains no phone, contact, address, or message fields.
type SupportView struct {
	User    User     `json:"user"`
	Profile *Profile `json:"profile,omitempty"`
}

// Support returns the support view for a user.
func (s *Service) Support(ctx context.Context, userID identity.UserID) (SupportView, error) {
	user, err := s.User(ctx, userID)
	if err != nil {
		return SupportView{}, err
	}
	view := SupportView{User: user}
	active, err := s.ActiveProfile(ctx, userID)
	if err != nil {
		if errors.Is(err, apperr.ErrNotFound) {
			return view, nil
		}
		return SupportView{}, err
	}
	view.Profile = &active
	return view, nil
}

// LookupProposal is a confirmed-on-request house lookup result. The entered
// address is not retained.
type LookupProposal struct {
	Region   model.RegionID
	Operator model.OperatorID
	Queue    model.QueueKey
	Locality string
}

// ProposeHouseLookup performs a voluntary address lookup where the source
// supports it and returns the queue to confirm. Unsupported regions return
// apperr.ErrLookupUnsupported without collecting or storing an address.
func (s *Service) ProposeHouseLookup(ctx context.Context, userID identity.UserID, address string) (LookupProposal, error) {
	region, operator, err := s.selectionScope(ctx, userID)
	if err != nil {
		return LookupProposal{}, err
	}
	if !s.LookupSupported(region) {
		return LookupProposal{}, fmt.Errorf("house lookup for region %s: %w", region, apperr.ErrLookupUnsupported)
	}
	if address == "" {
		return LookupProposal{}, &apperr.ValidationError{Field: "address", Err: fmt.Errorf("address must not be empty")}
	}
	result, err := s.lookup.LookupHouse(ctx, region, operator, address)
	if err != nil {
		return LookupProposal{}, fmt.Errorf("house lookup for region %s: %w", region, err)
	}
	if result.Region != region {
		return LookupProposal{}, &apperr.ValidationError{Field: "address", Err: fmt.Errorf("lookup result is outside the selected region")}
	}
	if err := s.queueMapped(ctx, result.Region, result.Operator, result.Queue); err != nil {
		return LookupProposal{}, err
	}
	return LookupProposal{Region: result.Region, Operator: result.Operator, Queue: result.Queue, Locality: result.Locality}, nil
}

// ApplyHouseLookup applies a proposed lookup only after explicit confirmation.
func (s *Service) ApplyHouseLookup(ctx context.Context, userID identity.UserID, proposal LookupProposal, confirmed bool) (Profile, error) {
	if !confirmed {
		return Profile{}, &apperr.ValidationError{Field: "confirm", Err: fmt.Errorf("house lookup must be confirmed")}
	}
	operators, err := s.Operators(ctx, proposal.Region)
	if err != nil {
		return Profile{}, err
	}
	if proposal.Operator == "" && len(operators) == 1 {
		proposal.Operator = operators[0].ID
	}
	draft := Draft{Region: proposal.Region, Operator: proposal.Operator}
	if err := s.saveDraft(ctx, userID, draft); err != nil {
		return Profile{}, err
	}
	profile, err := s.SelectQueue(ctx, userID, proposal.Queue)
	if err != nil {
		return Profile{}, err
	}
	if proposal.Locality != "" {
		verified, err := s.Localities(ctx, proposal.Region)
		if err != nil {
			return Profile{}, err
		}
		for _, option := range verified {
			if option.ID == proposal.Locality {
				return s.SetLocalities(ctx, userID, []string{proposal.Locality})
			}
		}
	}
	return profile, nil
}
