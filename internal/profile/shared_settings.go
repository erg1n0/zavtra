package profile

import (
	"context"
	"errors"
	"fmt"

	"energy-mk/internal/identity"
)

var ErrSharedSettingsDiverged = errors.New("active profiles disagree on shared settings")

// A zero quiet window represents unset; valid windows have distinct bounds.
type sharedSettings struct {
	lead   int
	quiet  QuietHours
	alerts Alerts
	bypass bool
}

func quietValue(window *QuietHours) QuietHours {
	if window == nil {
		return QuietHours{}
	}
	return *window
}

func (settings sharedSettings) quietWindow() *QuietHours {
	if settings.quiet == (QuietHours{}) {
		return nil
	}
	return &settings.quiet
}

func (settings sharedSettings) quietColumns() (start, end any) {
	if settings.quiet != (QuietHours{}) {
		return formatMinute(settings.quiet.StartMinute), formatMinute(settings.quiet.EndMinute)
	}
	return nil, nil
}

func (p Profile) sharedSettings() sharedSettings {
	return sharedSettings{lead: p.LeadMinutes, quiet: quietValue(p.QuietHours), alerts: p.Alerts, bypass: p.EmergencyBypass}
}

func (s *Service) updateSharedSettings(ctx context.Context, userID identity.UserID, change func(*sharedSettings)) (Profile, error) {
	var result Profile
	err := s.transactPolicy(ctx, func(bound *Service) error {
		profiles, err := bound.ActiveProfiles(ctx, userID)
		if err != nil {
			return err
		}
		if len(profiles) == 0 {
			return apperrNotFound("shared settings", userID)
		}
		result = profiles[0]
		before := result.sharedSettings()
		after := before
		change(&after)
		if after == before {
			return nil
		}

		now := bound.now()
		start, end := after.quietColumns()
		alerts := after.alerts
		if _, err := bound.db.ExecContext(ctx, `
UPDATE profiles SET lead_minutes = ?, dnd_start = ?, dnd_end = ?,
 alert_prewarning = ?, alert_start = ?, alert_change = ?, alert_cancel = ?,
 alert_restoration = ?, alert_tomorrow_publication = ?, alert_tomorrow_revision = ?,
 emergency_bypass = ?, updated_at = ?
WHERE user_id = ? AND active = 1`,
			after.lead, start, end,
			boolInt(alerts.PreWarning), boolInt(alerts.Start), boolInt(alerts.Change), boolInt(alerts.Cancellation),
			boolInt(alerts.Restoration), boolInt(alerts.TomorrowPublication), boolInt(alerts.TomorrowRevision),
			boolInt(after.bypass), formatTime(now), userID); err != nil {
			return fmt.Errorf("update member shared settings: %w", err)
		}
		if after.lead != before.lead {
			if err := bound.rescheduleLead(ctx, userID, after.lead); err != nil {
				return err
			}
		}
		if after.quiet != before.quiet {
			if err := bound.invalidate(ctx, userID, "quiet_change"); err != nil {
				return err
			}
			payload, err := quietPolicyJSON(after.quietWindow())
			if err != nil {
				return err
			}
			if err := bound.closePolicyRow(ctx, userID, policyKindQuiet, now); err != nil {
				return err
			}
			if err := bound.openPolicyRow(ctx, userID, policyKindQuiet, payload, now); err != nil {
				return err
			}
		}
		result.LeadMinutes = after.lead
		if after.quiet != before.quiet {
			result.QuietHours = after.quietWindow()
		}
		result.Alerts = alerts
		result.EmergencyBypass = after.bypass
		result.UpdatedAt = now
		return nil
	})
	if err != nil {
		return Profile{}, err
	}
	return result, nil
}
