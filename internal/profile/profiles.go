package profile

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"energy-mk/internal/identity"
	"energy-mk/internal/schedule/model"
)

const profileColumns = `
p.id, p.user_id, u.chat_id, p.region_id, p.operator_id, p.queue_key,
p.dnd_start, p.dnd_end, p.notifications_enabled, p.deletion_requested,
p.lead_minutes, p.alert_prewarning, p.alert_start, p.alert_change, p.alert_cancel,
p.alert_restoration, p.alert_tomorrow_publication, p.alert_tomorrow_revision,
p.emergency_bypass, p.localities, p.created_at, p.updated_at, p.profile_name`

const activeProfileQuery = `SELECT ` + profileColumns + `
FROM profiles p JOIN users u ON u.id = p.user_id
WHERE p.user_id = ? AND p.active = 1`

// ActiveProfile returns the user's Home profile for existing onboarding and
// settings callers. It reports apperr.ErrNotFound when Home is not configured.
func (s *Service) ActiveProfile(ctx context.Context, userID identity.UserID) (Profile, error) {
	profile, err := scanProfile(s.db.QueryRowContext(ctx, activeProfileQuery+` AND p.profile_name = ?`, int64(userID), Home))
	if errors.Is(err, sql.ErrNoRows) {
		return Profile{}, apperrNotFound("active profile", userID)
	}
	if err != nil {
		return Profile{}, fmt.Errorf("load active profile for user %d: %w", userID, err)
	}
	return profile, nil
}

var (
	ErrProfileNotFound    = errors.New("profile not found")
	ErrUnknownProfileName = errors.New("unknown profile name")
	ErrProfileSlotTaken   = errors.New("profile slot taken")
	ErrProfileScopeTaken  = errors.New("profile scope taken")
)

// ProfileScopeConflict identifies the occupied slot without exposing member data.
type ProfileScopeConflict struct {
	Name Name
}

func (e *ProfileScopeConflict) Error() string {
	return fmt.Sprintf("%s: %s", ErrProfileScopeTaken, e.Name)
}

func (e *ProfileScopeConflict) Unwrap() error { return ErrProfileScopeTaken }

func (s *Service) checkScopeConflict(ctx context.Context, userID identity.UserID, exceptID string, scope Scope) error {
	var name Name
	err := s.db.QueryRowContext(ctx, `
SELECT profile_name FROM profiles
WHERE user_id = ? AND active = 1 AND region_id = ? AND operator_id = ? AND queue_key = ? AND id <> ?`,
		userID, scope.Region, scope.Operator, scope.Queue, exceptID).Scan(&name)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("check profile scope: %w", err)
	}
	return &ProfileScopeConflict{Name: name}
}

func (name Name) valid() bool {
	return name == Home || name == Work || name == Family
}

// ActiveProfileByName loads the given member's active profile in a fixed slot.
func (s *Service) ActiveProfileByName(ctx context.Context, userID identity.UserID, name Name) (Profile, error) {
	if !name.valid() {
		return Profile{}, ErrUnknownProfileName
	}
	p, err := scanProfile(s.db.QueryRowContext(ctx, activeProfileQuery+` AND p.profile_name = ?`, int64(userID), name))
	if errors.Is(err, sql.ErrNoRows) {
		return Profile{}, ErrProfileNotFound
	}
	if err != nil {
		return Profile{}, fmt.Errorf("load named profile: %w", err)
	}
	return p, nil
}

// ActiveProfiles loads a member's configured active profiles in fixed slot order.
func (s *Service) ActiveProfiles(ctx context.Context, userID identity.UserID) ([]Profile, error) {
	rows, err := s.db.QueryContext(ctx, activeProfileQuery+`
ORDER BY CASE p.profile_name WHEN 'home' THEN 1 WHEN 'work' THEN 2 ELSE 3 END`, int64(userID))
	if err != nil {
		return nil, fmt.Errorf("query named profiles: %w", err)
	}
	defer rows.Close()
	var profiles []Profile
	for rows.Next() {
		p, err := scanProfile(rows)
		if err != nil {
			return nil, fmt.Errorf("scan named profile: %w", err)
		}
		if len(profiles) != 0 && p.sharedSettings() != profiles[0].sharedSettings() {
			return nil, ErrSharedSettingsDiverged
		}
		profiles = append(profiles, p)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate named profiles: %w", err)
	}
	return profiles, nil
}

func apperrNotFound(kind string, userID identity.UserID) error {
	return fmt.Errorf("%s for user %d: %w", kind, userID, translate(sql.ErrNoRows))
}

func scanProfile(row rowScanner) (Profile, error) {
	var (
		profile                                       Profile
		id                                            string
		name                                          Name
		userID, chatID                                int64
		region, operator, queue                       string
		dndStart, dndEnd                              sql.NullString
		notificationsEnabled, deletionRequested       int
		lead                                          int
		prewarning, start, change, cancel             int
		restoration, tomorrowPublication, tomorrowRev int
		emergencyBypass                               int
		localities                                    string
		createdAt, updatedAt                          string
	)
	if err := row.Scan(&id, &userID, &chatID, &region, &operator, &queue,
		&dndStart, &dndEnd, &notificationsEnabled, &deletionRequested,
		&lead, &prewarning, &start, &change, &cancel,
		&restoration, &tomorrowPublication, &tomorrowRev,
		&emergencyBypass, &localities, &createdAt, &updatedAt, &name); err != nil {
		return Profile{}, err
	}
	created, err := parseTime(createdAt)
	if err != nil {
		return Profile{}, err
	}
	updated, err := parseTime(updatedAt)
	if err != nil {
		return Profile{}, err
	}
	localityList, err := decodeLocalities(localities)
	if err != nil {
		return Profile{}, err
	}
	profile = Profile{
		ID:          id,
		Name:        name,
		UserID:      identity.UserID(userID),
		ChatID:      identity.ChatID(chatID),
		Region:      model.RegionID(region),
		Operator:    model.OperatorID(operator),
		Queue:       model.QueueKey(queue),
		Localities:  localityList,
		LeadMinutes: lead,
		Alerts: Alerts{
			PreWarning:          prewarning == 1,
			Start:               start == 1,
			Change:              change == 1,
			Cancellation:        cancel == 1,
			Restoration:         restoration == 1,
			TomorrowPublication: tomorrowPublication == 1,
			TomorrowRevision:    tomorrowRev == 1,
		},
		EmergencyBypass:   emergencyBypass == 1,
		DeletionRequested: deletionRequested == 1,
		CreatedAt:         created,
		UpdatedAt:         updated,
	}
	if dndStart.Valid && dndEnd.Valid {
		window, err := ParseQuietHours(dndStart.String, dndEnd.String)
		if err != nil {
			return Profile{}, fmt.Errorf("stored quiet hours: %w", err)
		}
		profile.QuietHours = &window
	}
	if notificationsEnabled == 0 {
		profile.Pause = Pause{Active: true}
	}
	return profile, nil
}

// createProfile is the existing onboarding path for Home.
func (s *Service) createProfile(ctx context.Context, userID identity.UserID, region model.RegionID, operator model.OperatorID, queue model.QueueKey) (Profile, error) {
	return s.CreateNamedProfile(ctx, userID, Home, Scope{Region: region, Operator: operator, Queue: queue})
}

// CreateNamedProfile activates a configured scope in an unused fixed slot.
func (s *Service) CreateNamedProfile(ctx context.Context, userID identity.UserID, name Name, scope Scope) (Profile, error) {
	if !name.valid() {
		return Profile{}, ErrUnknownProfileName
	}
	id, err := newID()
	if err != nil {
		return Profile{}, err
	}
	now := s.now()
	var profile Profile
	err = s.transactPolicy(ctx, func(bound *Service) error {
		profiles, err := bound.ActiveProfiles(ctx, userID)
		if err != nil {
			return err
		}
		settings := sharedSettings{lead: bound.defaultLead, alerts: DefaultAlerts()}
		if len(profiles) != 0 {
			settings = profiles[0].sharedSettings()
		}
		for _, active := range profiles {
			if active.Name == name {
				return ErrProfileSlotTaken
			}
		}
		if err := bound.checkScopeConflict(ctx, userID, "", scope); err != nil {
			return err
		}
		start, end := settings.quietColumns()
		alerts := settings.alerts
		_, err = bound.db.ExecContext(ctx, `
INSERT INTO profiles (
 id, user_id, region_id, operator_id, queue_key, active, deletion_requested,
 dnd_start, dnd_end, paused_until, notifications_enabled, created_at, updated_at,
 lead_minutes, alert_prewarning, alert_start, alert_change, alert_cancel,
 alert_restoration, alert_tomorrow_publication, alert_tomorrow_revision,
 emergency_bypass, localities, profile_name
) VALUES (?, ?, ?, ?, ?, 1, 0, ?, ?, NULL, 1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '[]', ?)`,
			id, userID, scope.Region, scope.Operator, scope.Queue, start, end,
			formatTime(now), formatTime(now), settings.lead,
			boolInt(alerts.PreWarning), boolInt(alerts.Start), boolInt(alerts.Change), boolInt(alerts.Cancellation),
			boolInt(alerts.Restoration), boolInt(alerts.TomorrowPublication), boolInt(alerts.TomorrowRevision), boolInt(settings.bypass), name)
		if err != nil {
			return fmt.Errorf("create profile for user %d: %w", userID, translate(err))
		}
		if len(profiles) == 0 {
			if err := bound.seedPolicyHistory(ctx, userID, now); err != nil {
				return err
			}
		}
		active, err := bound.ActiveProfileByName(ctx, userID, name)
		if err != nil {
			return err
		}
		profile = active
		return nil
	})
	if err != nil {
		return Profile{}, err
	}
	return profile, nil
}

// UpdateProfileScope changes only the selected active profile of the member.
func (s *Service) UpdateProfileScope(ctx context.Context, userID identity.UserID, profileID string, scope Scope) error {
	return s.transactPolicy(ctx, func(bound *Service) error {
		var present int
		err := bound.db.QueryRowContext(ctx, `
SELECT 1 FROM profiles WHERE id = ? AND user_id = ? AND active = 1`, profileID, userID).Scan(&present)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrProfileNotFound
		}
		if err != nil {
			return fmt.Errorf("check profile ownership: %w", err)
		}
		if err := bound.checkScopeConflict(ctx, userID, profileID, scope); err != nil {
			return err
		}
		if _, err := bound.db.ExecContext(ctx, `
UPDATE profiles SET region_id = ?, operator_id = ?, queue_key = ?, updated_at = ?
WHERE id = ? AND user_id = ? AND active = 1`,
			scope.Region, scope.Operator, scope.Queue, formatTime(bound.now()), profileID, userID); err != nil {
			return fmt.Errorf("update profile scope: %w", err)
		}
		return nil
	})
}

func boolInt(value bool) int {
	if value {
		return 1
	}
	return 0
}

func decodeLocalities(raw string) ([]string, error) {
	if raw == "" || raw == "[]" {
		return nil, nil
	}
	var localities []string
	if err := json.Unmarshal([]byte(raw), &localities); err != nil {
		return nil, fmt.Errorf("decode stored localities: %w", err)
	}
	return sortLocalities(localities), nil
}
