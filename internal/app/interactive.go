package app

import (
	"context"
	"database/sql"

	"energy-mk/internal/identity"
	"energy-mk/internal/profile"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/telegram"
)

// MenuView converts the Home profile menu state for the interactive renderer.
func (t *telegramProfiles) MenuView(ctx context.Context, userID identity.UserID) (telegram.MenuView, error) {
	return t.MenuViewFor(ctx, userID, "")
}

// MenuViewFor converts the menu state of one fixed slot for the renderer.
// An empty target means Home, so untargeted opens keep their existing scope.
func (t *telegramProfiles) MenuViewFor(ctx context.Context, userID identity.UserID, target string) (telegram.MenuView, error) {
	name := profile.Name(target)
	if name == "" {
		name = profile.Home
	}
	view, err := t.service.MenuViewFor(ctx, userID, name)
	if err != nil {
		return telegram.MenuView{}, err
	}
	return telegramMenuView(view), nil
}

// WithTx binds the profile and deletion services to the caller's menu
// transaction, so a deletion request, its flags, and the menu removal commit
// together or not at all.
func (t *telegramProfiles) WithTx(tx *sql.Tx) telegram.MenuProfiles {
	return &telegramProfiles{service: t.service.WithTx(tx), privacy: t.privacy.WithTx(tx), db: t.db, tx: tx}
}

// EmitCommitted reports delivery decisions after the menu transaction commits.
func (t *telegramProfiles) EmitCommitted(ctx context.Context) {
	t.service.EmitCommitted(ctx)
}

// ApplyInteractive applies one absolute interactive change in the current
// transaction and returns the revalidated menu state.
func (t *telegramProfiles) ApplyInteractive(ctx context.Context, userID identity.UserID, change telegram.MenuUpdate) (telegram.ProfileView, error) {
	updated, err := t.service.ApplyInteractive(ctx, userID, profile.InteractiveChange{
		Kind:        change.Kind,
		Target:      profile.Name(change.TargetProfile),
		Region:      model.RegionID(change.Region),
		Operator:    model.OperatorID(change.Operator),
		Queue:       model.QueueKey(change.Queue),
		Alerts:      profileAlerts(change.Alerts),
		LeadMinutes: change.LeadMinutes,
		QuietHours:  profileQuiet(change.QuietHours),
		Emergency:   change.Emergency,
		Profile:     profile.Name(change.ProfileName),
		Silent:      change.Silent,
	})
	if err != nil {
		return telegram.ProfileView{}, err
	}
	return telegramMenuView(updated).ProfileView(), nil
}

func telegramMenuView(view profile.MenuView) telegram.MenuView {
	out := telegram.MenuView{
		Step:              string(view.Step),
		Configured:        view.Configured,
		Region:            string(view.Region),
		Operator:          string(view.Operator),
		Queue:             string(view.Queue),
		DraftRegion:       string(view.DraftRegion),
		DraftOperator:     string(view.DraftOperator),
		LeadMinutes:       view.LeadMinutes,
		Alerts:            telegramAlerts(view.Alerts),
		EmergencyBypass:   view.EmergencyBypass,
		DeletionRequested: view.DeletionRequested,
	}
	for _, region := range view.Regions {
		out.Regions = append(out.Regions, telegram.Option{ID: string(region.ID), Name: region.Name})
	}
	for _, operator := range view.Operators {
		out.Operators = append(out.Operators, telegram.Option{ID: string(operator.ID), Name: operator.Name})
	}
	for _, queue := range view.Queues {
		out.Queues = append(out.Queues, telegram.Option{ID: string(queue.Key), Name: queue.Name})
	}
	for _, memberProfile := range view.Profiles {
		out.Profiles = append(out.Profiles, telegram.MenuProfile{Name: string(memberProfile.Name), Silent: memberProfile.Silent})
	}
	for _, slot := range view.Slots {
		out.Slots = append(out.Slots, telegram.MenuProfile{
			Name:         string(slot.Name),
			Configured:   slot.Configured,
			Region:       string(slot.Region),
			Operator:     string(slot.Operator),
			Queue:        string(slot.Queue),
			RegionName:   slot.RegionName,
			OperatorName: slot.OperatorName,
			QueueName:    slot.QueueName,
			Silent:       slot.Silent,
		})
	}
	if view.QuietHours != nil {
		out.QuietHours = &telegram.QuietWindow{StartMinute: view.QuietHours.StartMinute, EndMinute: view.QuietHours.EndMinute}
	}
	out.Paused = view.Pause.Active
	return out
}

func telegramAlerts(alerts profile.Alerts) telegram.AlertToggles {
	return telegram.AlertToggles{
		PreWarning:          alerts.PreWarning,
		Start:               alerts.Start,
		Change:              alerts.Change,
		Cancellation:        alerts.Cancellation,
		Restoration:         alerts.Restoration,
		TomorrowPublication: alerts.TomorrowPublication,
		TomorrowRevision:    alerts.TomorrowRevision,
	}
}

func profileAlerts(alerts telegram.AlertToggles) profile.Alerts {
	return profile.Alerts{
		PreWarning:          alerts.PreWarning,
		Start:               alerts.Start,
		Change:              alerts.Change,
		Cancellation:        alerts.Cancellation,
		Restoration:         alerts.Restoration,
		TomorrowPublication: alerts.TomorrowPublication,
		TomorrowRevision:    alerts.TomorrowRevision,
	}
}

func profileQuiet(window *telegram.QuietWindow) *profile.QuietHours {
	if window == nil {
		return nil
	}
	return &profile.QuietHours{StartMinute: window.StartMinute, EndMinute: window.EndMinute}
}
