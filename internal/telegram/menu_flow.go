package telegram

import (
	"fmt"
	"strconv"
	"strings"
)

type menuAlertEntry struct {
	key     string
	enabled bool
}

func alertEntries(alerts AlertToggles) []menuAlertEntry {
	return []menuAlertEntry{
		{"prewarning", alerts.PreWarning},
		{"start", alerts.Start},
		{"change", alerts.Change},
		{"cancellation", alerts.Cancellation},
		{"restoration", alerts.Restoration},
		{"tomorrow_publication", alerts.TomorrowPublication},
		{"tomorrow_revision", alerts.TomorrowRevision},
	}
}

// MenuUpdate is one absolute interactive change handed to the profile service.
// Empty fields are not used; Kind selects the single value that changed.
type MenuUpdate struct {
	Kind          string
	TargetProfile string
	Region        string
	Operator      string
	Queue         string
	Alerts        AlertToggles
	LeadMinutes   int
	QuietHours    *QuietWindow
	Emergency     bool
	ProfileName   string
	Silent        bool
}

const (
	menuKindRegion     = "region"
	menuKindOperator   = "operator"
	menuKindQueue      = "queue"
	menuKindAlerts     = "alerts"
	menuKindLead       = "lead"
	menuKindQuiet      = "quiet"
	menuKindEmergency  = "emergency"
	menuKindSilence    = "silence"
	menuKindClearDraft = "clear_draft"
)

const (
	alertsScreenTitle = "Сповіщення"
	leadMinMinutes    = 1
	leadMaxMinutes    = 120
)

// quietMinuteChoices is the ordered quarter-hour list offered by both quiet
// picker minute screens. Stored windows and still-current older callbacks
// continue to accept every minute from 0 to 59.
var quietMinuteChoices = [...]int{0, 15, 30, 45}

// menuEntryState derives the visible entry screen from the durable profile or
// setup draft on every open, so an expired or cancelled menu resumes at the
// first missing step.
func menuEntryState(view ProfileView) MenuState {
	if view.Configured && strings.TrimSpace(view.Step) != "choose_region" &&
		strings.TrimSpace(view.Step) != "choose_operator" && strings.TrimSpace(view.Step) != "choose_queue" {
		return MenuState{Screen: "settings_root"}
	}
	switch view.Step {
	case "choose_operator":
		return MenuState{Screen: "setup_operator", Stack: []MenuScreen{"setup_region"}}
	case "choose_queue":
		return MenuState{Screen: "setup_queue", Stack: []MenuScreen{"setup_region", "setup_operator"}}
	default:
		return MenuState{Screen: "setup_region"}
	}
}

// normalizeMenuState revalidates a persisted screen against the current
// profile and catalog. A stale setup step falls back to the entry screen.
func normalizeMenuState(view ProfileView, state MenuState) MenuState {
	if err := state.validate(); err != nil {
		return menuEntryState(view)
	}
	switch state.Screen {
	case "setup_region":
		if !view.Configured && view.Step == "new" || view.Step == "choose_region" || view.Configured {
			return state
		}
		return menuEntryState(view)
	case "setup_operator":
		if len(view.Operators) == 0 {
			return menuEntryState(view)
		}
	case "setup_queue":
		if len(view.Queues) == 0 {
			return menuEntryState(view)
		}
	case "profile_settings":
		if slot, ok := menuSlot(view.Slots, state.Draft.TargetProfile); !ok || !slot.Configured {
			return MenuState{Screen: "profiles"}
		}
	}
	return state
}

// menuPrivacyRoute points to the compact transparency summary without
// repeating it on every settings screen.
const menuPrivacyRoute = "Дані та видалення: /help."

// menuText renders the current screen with truthful unset labels. It never
// offers a locality, address, or house-lookup control.
func menuText(view ProfileView, state MenuState) string {
	var builder strings.Builder
	switch state.Screen {
	case "setup_region":
		builder.WriteString("<b>Налаштування</b>\nВиберіть регіон кнопками нижче.")
		if view.Configured {
			builder.WriteString("\nПоточний: " + optionName(view.Regions, string(view.Region)) + ".")
		}
	case "setup_operator":
		builder.WriteString("<b>Налаштування</b>\nВиберіть оператора кнопками нижче.")
		if len(view.Operators) > 1 {
			builder.WriteString("\nОператора вказано на рахунку за електроенергію або в офіційному довіднику черг. Перевірте там, щоб не вибрати навмання.")
		}
	case "setup_queue":
		builder.WriteString("<b>Налаштування</b>\nВиберіть чергу кнопками нижче.")
	case "settings_root":
		builder.WriteString("<b>Налаштування</b>\n")
		builder.WriteString("Спільні налаштування для всіх профілів.\n")
		builder.WriteString("Профілі: Home, Work і Family (фіксовані назви).\n")
		builder.WriteString(fmt.Sprintf("Попередження: за %d хв\n", view.LeadMinutes))
		builder.WriteString("Сповіщення:\n" + alertLines(view.Alerts) + "\n")
		builder.WriteString("Тихі години: " + quietText(view.QuietHours) + "\n")
		builder.WriteString("Екстрені сповіщення: " + onOff(view.EmergencyBypass) + "\n")
		if view.DeletionRequested {
			builder.WriteString("Дані позначено для видалення: нові сповіщення не надсилатимуться.\n")
		}
		builder.WriteString("Регіон, оператор і черга: /profiles. Тиша профілю: /silence.\n")
		builder.WriteString("Видалення даних охоплює усі профілі Home, Work і Family.\n")
		builder.WriteString(menuPrivacyRoute + "\n")
	case "alerts":
		builder.WriteString("<b>" + alertsScreenTitle + "</b>\n")
		builder.WriteString(alertLines(view.Alerts) + "\n")
		builder.WriteString("Натисніть тип, щоб перемкнути його.")
	case "lead":
		builder.WriteString("<b>Попередження про відключення</b>\n")
		builder.WriteString(fmt.Sprintf("Поточне значення: за %d хв (дозволено %d–%d).", view.LeadMinutes, leadMinMinutes, leadMaxMinutes))
	case "quiet_start_hour":
		builder.WriteString("<b>Тихі години: початок</b>\nПоточне вікно: " + quietText(view.QuietHours) + ".\nВиберіть годину початку.")
	case "quiet_start_minute":
		builder.WriteString("<b>Тихі години: початок</b>\nВиберіть хвилину початку.")
		builder.WriteString("\nГодина: " + clockText(state.Draft.QuietHour*60) + ".")
	case "quiet_end_hour":
		builder.WriteString("<b>Тихі години: кінець</b>\nВиберіть годину завершення.")
		if state.Draft.QuietStartSet {
			builder.WriteString("\nПочаток: " + clockText(state.Draft.QuietStart) + ".")
		}
	case "quiet_end_minute":
		builder.WriteString("<b>Тихі години: кінець</b>\nВиберіть хвилину завершення.")
		builder.WriteString("\nГодина: " + clockText(state.Draft.QuietHour*60) + ".")
	case "silence":
		builder.WriteString("<b>Тиша сповіщень</b>\n")
		for _, profile := range view.Profiles {
			mark := "🔔 увімкнено"
			if profile.Silent {
				mark = "🔕 вимкнено"
			}
			builder.WriteString("\n" + menuProfileDisplay(profile.Name) + ": " + mark)
		}
		builder.WriteString("\nНатисніть профіль, щоб перемкнути тишу. Тихі години не змінюються.")
	case "profiles":
		builder.WriteString("<b>Профілі</b>\n")
		for _, slot := range view.Slots {
			builder.WriteString("<b>" + escape(menuProfileDisplay(slot.Name)) + "</b> — ")
			if !slot.Configured {
				builder.WriteString("не налаштовано\n")
				continue
			}
			if slot.Silent {
				builder.WriteString("🔕 вимкнено\n")
			} else {
				builder.WriteString("🔔 увімкнено\n")
			}
			builder.WriteString("Регіон: " + menuSlotName(slot.RegionName, slot.Region) +
				", оператор: " + menuSlotName(slot.OperatorName, slot.Operator) +
				", черга: " + menuSlotName(slot.QueueName, slot.Queue) + "\n")
		}
		builder.WriteString("Виберіть профіль, щоб змінити його регіон, оператора й чергу, або налаштуйте вільний.")
	case "profile_settings":
		builder.WriteString("<b>Профіль: " + escape(menuProfileDisplay(state.Draft.TargetProfile)) + "</b>\n")
		slot, ok := menuSlot(view.Slots, state.Draft.TargetProfile)
		if !ok || !slot.Configured {
			builder.WriteString("Профіль недоступний. Відкрийте /profiles.")
			break
		}
		mark := "🔔 увімкнено"
		if slot.Silent {
			mark = "🔕 вимкнено"
		}
		builder.WriteString("Сповіщення: " + mark + "\n")
		builder.WriteString("Регіон: " + menuSlotName(slot.RegionName, slot.Region) +
			", оператор: " + menuSlotName(slot.OperatorName, slot.Operator) +
			", черга: " + menuSlotName(slot.QueueName, slot.Queue) + "\n")
		builder.WriteString("Тихі години та типи сповіщень змінюються у /config.")
	case "delete_confirm":
		builder.WriteString("<b>Видалення даних</b>\nСповіщення припиняться одразу. Буде видалено усі профілі Home, Work і Family. Підтвердьте кнопкою нижче.")
	default:
		builder.WriteString("<b>Налаштування</b>")
	}
	return builder.String()
}

func menuQueueName(view ProfileView) string {
	if view.Queue == "" {
		return "не вибрано"
	}
	return escape(string(view.Queue))
}

// menuButtons renders the closed action set for one screen. Every button names
// an absolute target; the profile service revalidates catalog values later.
func menuButtons(view ProfileView, state MenuState) []MenuButton {
	var buttons []MenuButton
	switch state.Screen {
	case "setup_region":
		for _, region := range view.Regions {
			buttons = append(buttons, MenuButton{Action: "set_region", Target: "region:" + region.ID})
		}
		buttons = append(buttons, menuBack(state)...)
		buttons = append(buttons, menuCancel(state)...)
	case "setup_operator":
		for _, operator := range view.Operators {
			buttons = append(buttons, MenuButton{Action: "set_operator", Target: "operator:" + operator.ID})
		}
		buttons = append(buttons, menuSetupBack(view, state)...)
		buttons = append(buttons, menuCancel(state)...)
	case "setup_queue":
		for _, queue := range view.Queues {
			buttons = append(buttons, MenuButton{Action: "set_queue", Target: "queue:" + queue.ID})
		}
		buttons = append(buttons, menuSetupBack(view, state)...)
		buttons = append(buttons, menuCancel(state)...)
	case "settings_root":
		buttons = append(buttons,
			MenuButton{Action: "navigate", Target: "screen:alerts"},
			MenuButton{Action: "navigate", Target: "screen:lead"},
			MenuButton{Action: "navigate", Target: "screen:quiet_start_hour"},
		)
		if view.EmergencyBypass {
			buttons = append(buttons, MenuButton{Action: "set_emergency", Target: "off"})
		} else {
			buttons = append(buttons, MenuButton{Action: "set_emergency", Target: "on"})
		}
		buttons = append(buttons,
			MenuButton{Action: "delete_request", Target: "screen:delete_confirm"},
			MenuButton{Action: "cancel", Target: "close"},
		)
	case "alerts":
		buttons = append(buttons,
			MenuButton{Action: "set_all_alerts", Target: "on"},
			MenuButton{Action: "set_all_alerts", Target: "off"},
		)
		for _, entry := range alertEntries(view.Alerts) {
			// The label names the target state: pressing an enabled alert
			// turns it off, and replaying the same absolute target is a no-op.
			target := "on"
			if entry.enabled {
				target = "off"
			}
			buttons = append(buttons, MenuButton{Action: "toggle_alert", Target: entry.key + ":" + target})
		}
		buttons = append(buttons, menuBack(state)...)
	case "lead":
		for _, step := range []int{-15, -5, -1, 1, 5, 15} {
			next := view.LeadMinutes + step
			if next < leadMinMinutes || next > leadMaxMinutes {
				continue
			}
			buttons = append(buttons, MenuButton{Action: "step_lead", Target: fmt.Sprintf("minutes:%d", next)})
		}
		for _, preset := range []int{1, 5, 15, 30, 60, 120} {
			buttons = append(buttons, MenuButton{Action: "set_lead", Target: fmt.Sprintf("minutes:%d", preset)})
		}
		buttons = append(buttons, menuBack(state)...)
	case "quiet_start_hour":
		for hour := range 24 {
			buttons = append(buttons, MenuButton{Action: "set_quiet_hour", Target: fmt.Sprintf("hour:%02d", hour)})
		}
		buttons = append(buttons,
			MenuButton{Action: "clear_quiet", Target: "off"},
		)
		buttons = append(buttons, menuBack(state)...)
	case "quiet_start_minute", "quiet_end_minute":
		for _, minute := range quietMinuteChoices {
			buttons = append(buttons, MenuButton{Action: "set_quiet_minute", Target: fmt.Sprintf("minute:%02d", minute)})
		}
		buttons = append(buttons, menuBack(state)...)
	case "quiet_end_hour":
		for hour := range 24 {
			buttons = append(buttons, MenuButton{Action: "set_quiet_hour", Target: fmt.Sprintf("hour:%02d", hour)})
		}
		buttons = append(buttons, menuBack(state)...)
	case "silence":
		for _, profile := range view.Profiles {
			target := "off"
			if profile.Silent {
				target = "on"
			}
			buttons = append(buttons, MenuButton{Action: "set_profile_silence",
				Target: menuProfileKey(profile.Name) + ":" + target})
		}
	case "profiles":
		for _, slot := range view.Slots {
			key := menuProfileKey(slot.Name)
			if slot.Configured {
				buttons = append(buttons, MenuButton{Action: "select_profile", Target: "profile:" + key})
				continue
			}
			buttons = append(buttons, MenuButton{Action: "add_profile", Target: "add:" + key})
		}
		buttons = append(buttons, menuCancel(state)...)
	case "profile_settings":
		key := state.Draft.TargetProfile
		slot, ok := menuSlot(view.Slots, key)
		if !ok || !slot.Configured {
			buttons = append(buttons, menuBack(state)...)
			break
		}
		target := "off"
		if slot.Silent {
			target = "on"
		}
		buttons = append(buttons,
			MenuButton{Action: "set_profile_silence", Target: "notifications:" + key + ":" + target},
			MenuButton{Action: "navigate", Target: "screen:setup_region"},
		)
		buttons = append(buttons, menuBack(state)...)
	case "delete_confirm":
		buttons = append(buttons,
			MenuButton{Action: "delete_confirm", Target: "confirm"},
		)
		buttons = append(buttons, menuBack(state)...)
	}
	return buttons
}

// menuBack returns the parent screen recorded on the stack. A resumed menu
// without a stack renders no back button; menuSetupBack supplies the absolute
// fallback for setup steps.
func menuBack(state MenuState) []MenuButton {
	if len(state.Stack) == 0 {
		return nil
	}
	return []MenuButton{{Action: "back", Target: "screen:" + string(state.Stack[len(state.Stack)-1])}}
}

// menuSetupBack keeps back navigation working from the operator and queue steps
// even when a resumed menu was persisted without its parent stack. The prior
// step follows the catalog: single operators are auto-selected, so the queue
// step returns to the region step.
func menuSetupBack(view ProfileView, state MenuState) []MenuButton {
	if len(state.Stack) > 0 {
		return menuBack(state)
	}
	switch state.Screen {
	case "setup_operator":
		return []MenuButton{{Action: "back", Target: "screen:setup_region"}}
	case "setup_queue":
		if len(view.Operators) > 1 {
			return []MenuButton{{Action: "back", Target: "screen:setup_operator"}}
		}
		return []MenuButton{{Action: "back", Target: "screen:setup_region"}}
	}
	return nil
}

func menuCancel(state MenuState) []MenuButton {
	for _, screen := range state.Stack {
		if screen == "settings_root" {
			return []MenuButton{{Action: "cancel", Target: "close"}}
		}
	}
	return []MenuButton{{Action: "cancel", Target: "close"}}
}

func menuPush(state MenuState, screen MenuScreen) MenuState {
	return MenuState{Screen: screen, Stack: append(append([]MenuScreen{}, state.Stack...), state.Screen), Draft: state.Draft}
}

func menuPop(state MenuState) MenuState {
	if len(state.Stack) == 0 {
		return state
	}
	last := len(state.Stack) - 1
	return MenuState{Screen: state.Stack[last], Stack: append([]MenuScreen{}, state.Stack[:last]...), Draft: state.Draft}
}

func menuNavigate(state MenuState, target string) (MenuState, error) {
	screen := strings.TrimPrefix(target, "screen:")
	if !MenuScreen(screen).valid() {
		return state, ErrCallbackRejected
	}
	return menuPush(state, MenuScreen(screen)), nil
}

// menuReduce applies one validated button to the persisted state. A non-nil
// update must be applied by the profile service in the same transaction; a
// navigation-only action returns a nil update.
func menuReduce(view ProfileView, state MenuState, button MenuButton) (MenuState, *MenuUpdate, error) {
	if err := button.Validate(); err != nil {
		return state, nil, err
	}
	switch button.Action {
	case "navigate":
		next, err := menuNavigate(state, button.Target)
		return next, nil, err
	case "back":
		if len(state.Stack) == 0 {
			screen := MenuScreen(strings.TrimPrefix(button.Target, "screen:"))
			if !screen.valid() {
				return state, nil, ErrCallbackRejected
			}
			return MenuState{Screen: screen}, nil, nil
		}
		next := menuPop(state)
		if next.Screen == "profiles" {
			next.Draft.TargetProfile = ""
		}
		if len(state.Stack) == 1 && state.Screen == "settings_root" && view.Configured {
			// Leaving the root closes the flow without a profile write.
			return MenuState{Screen: "settings_root"}, nil, nil
		}
		return next, nil, nil
	case "cancel":
		if state.Draft.TargetProfile != "" {
			// Abandon a guided add or edit and return to the slot list,
			// discarding only that slot's staged scope.
			return MenuState{Screen: "profiles"},
				&MenuUpdate{Kind: menuKindClearDraft, TargetProfile: state.Draft.TargetProfile}, nil
		}
		if view.Configured && strings.TrimSpace(view.Step) != "complete" {
			return MenuState{Screen: "settings_root"}, &MenuUpdate{Kind: menuKindClearDraft}, nil
		}
		return MenuState{Screen: nextAfterCancel(view, state)}, nil, nil
	case "set_region":
		region := strings.TrimPrefix(button.Target, "region:")
		return menuPush(state, "setup_operator"), &MenuUpdate{
			Kind: menuKindRegion, Region: region, TargetProfile: state.Draft.TargetProfile}, nil
	case "set_operator":
		operator := strings.TrimPrefix(button.Target, "operator:")
		return menuPush(state, "setup_queue"), &MenuUpdate{
			Kind: menuKindOperator, Operator: operator, TargetProfile: state.Draft.TargetProfile}, nil
	case "set_queue":
		queue := strings.TrimPrefix(button.Target, "queue:")
		update := &MenuUpdate{Kind: menuKindQueue, Queue: queue, TargetProfile: state.Draft.TargetProfile}
		if state.Draft.TargetProfile != "" {
			// A completed /profiles add or edit returns to the slot list
			// with no bound slot left behind.
			return MenuState{Screen: "profiles"}, update, nil
		}
		return MenuState{Screen: "settings_root"}, update, nil
	case "set_all_alerts":
		alerts := AlertToggles{
			PreWarning: true, Start: true, Change: true, Cancellation: true,
			Restoration: true, TomorrowPublication: true, TomorrowRevision: true,
		}
		if button.Target == "off" {
			alerts = AlertToggles{}
		}
		if alerts == view.Alerts {
			return state, nil, nil
		}
		return state, &MenuUpdate{Kind: menuKindAlerts, Alerts: alerts}, nil
	case "toggle_alert":
		key, target, _ := strings.Cut(button.Target, ":")
		alerts := view.Alerts
		enabled := target == "on"
		switch key {
		case "prewarning":
			alerts.PreWarning = enabled
		case "start":
			alerts.Start = enabled
		case "change":
			alerts.Change = enabled
		case "cancellation":
			alerts.Cancellation = enabled
		case "restoration":
			alerts.Restoration = enabled
		case "tomorrow_publication":
			alerts.TomorrowPublication = enabled
		case "tomorrow_revision":
			alerts.TomorrowRevision = enabled
		default:
			return state, nil, ErrCallbackRejected
		}
		if alerts == view.Alerts {
			return state, nil, nil
		}
		return state, &MenuUpdate{Kind: menuKindAlerts, Alerts: alerts}, nil
	case "step_lead", "set_lead":
		minutes, err := menuTargetInt(button.Target, "minutes:")
		if err != nil || minutes < leadMinMinutes || minutes > leadMaxMinutes {
			return state, nil, ErrCallbackRejected
		}
		if minutes == view.LeadMinutes {
			return state, nil, nil
		}
		return state, &MenuUpdate{Kind: menuKindLead, LeadMinutes: minutes}, nil
	case "set_quiet_hour":
		hour, err := menuTargetInt(button.Target, "hour:")
		if err != nil || hour < 0 || hour > 23 {
			return state, nil, ErrCallbackRejected
		}
		next := state
		next.Draft.QuietHour = hour
		if state.Screen == "quiet_end_hour" {
			next.Draft.QuietBoundary = "end"
			next.Screen = "quiet_end_minute"
		} else {
			next.Draft.QuietBoundary = "start"
			next.Screen = "quiet_start_minute"
		}
		return next, nil, nil
	case "set_quiet_minute":
		minute, err := menuTargetInt(button.Target, "minute:")
		if err != nil || minute < 0 || minute > 59 {
			return state, nil, ErrCallbackRejected
		}
		next := state
		total := state.Draft.QuietHour*60 + minute
		if state.Screen == "quiet_end_minute" {
			next.Draft.QuietEnd = total
			next.Draft.QuietEndSet = true
			if !next.Draft.QuietStartSet {
				return next, nil, fmt.Errorf("quiet start missing: %w", ErrCallbackRejected)
			}
			if next.Draft.QuietStart == next.Draft.QuietEnd {
				next.Draft.QuietEndSet = false
				return next, nil, fmt.Errorf("quiet boundaries are identical: %w", ErrCallbackRejected)
			}
			window := &QuietWindow{StartMinute: next.Draft.QuietStart, EndMinute: next.Draft.QuietEnd}
			next.Draft = MenuDraft{}
			next.Screen = "settings_root"
			return next, &MenuUpdate{Kind: menuKindQuiet, QuietHours: window}, nil
		}
		next.Draft.QuietStart = total
		next.Draft.QuietStartSet = true
		next.Screen = "quiet_end_hour"
		return next, nil, nil
	case "clear_quiet":
		if view.QuietHours == nil {
			return state, nil, nil
		}
		return state, &MenuUpdate{Kind: menuKindQuiet, QuietHours: nil}, nil
	case "set_profile_silence":
		name, silent, ok := menuSilenceTarget(button.Target)
		if !ok {
			return state, nil, ErrCallbackRejected
		}
		for _, profile := range view.Profiles {
			if menuProfileKey(profile.Name) != name {
				continue
			}
			if profile.Silent == silent {
				return state, nil, nil
			}
			return state, &MenuUpdate{Kind: menuKindSilence, ProfileName: name, Silent: silent}, nil
		}
		slot, ok := menuSlot(view.Slots, name)
		if !ok || !slot.Configured {
			return state, nil, ErrCallbackRejected
		}
		if slot.Silent == silent {
			return state, nil, nil
		}
		return state, &MenuUpdate{Kind: menuKindSilence, ProfileName: name, Silent: silent}, nil
	case "select_profile", "add_profile":
		prefix := "profile:"
		screen := MenuScreen("profile_settings")
		if button.Action == "add_profile" {
			prefix = "add:"
			screen = "setup_region"
		}
		key := strings.TrimPrefix(button.Target, prefix)
		slot, ok := menuSlot(view.Slots, key)
		if !ok || (button.Action == "select_profile") != slot.Configured {
			return state, nil, ErrCallbackRejected
		}
		next := menuPush(state, screen)
		next.Draft.TargetProfile = key
		return next, nil, nil
	case "set_emergency":
		enabled := button.Target == "on"
		if enabled == view.EmergencyBypass {
			return state, nil, nil
		}
		return state, &MenuUpdate{Kind: menuKindEmergency, Emergency: enabled}, nil
	case "delete_request":
		if view.DeletionRequested {
			return state, nil, nil
		}
		next, err := menuNavigate(state, button.Target)
		return next, nil, err
	case "delete_confirm":
		return state, &MenuUpdate{Kind: "delete"}, nil
	default:
		return state, nil, ErrCallbackRejected
	}
}

// menuTargetInt parses a numeric target with its registry prefix. The registry
// validates the same syntax; this second parse only extracts the value.
func menuTargetInt(target, prefix string) (int, error) {
	if !strings.HasPrefix(target, prefix) {
		return 0, ErrCallbackRejected
	}
	value, err := strconv.Atoi(target[len(prefix):])
	if err != nil {
		return 0, ErrCallbackRejected
	}
	return value, nil
}

// nextAfterCancel keeps a configured profile on the settings root and leaves
// first-time setup on the entry screen: the durable draft is untouched.
func nextAfterCancel(view ProfileView, state MenuState) MenuScreen {
	if view.Configured {
		return "settings_root"
	}
	return menuEntryState(view).Screen
}

// menuProfileKey is the canonical fixed-slot identifier used in absolute
// action targets. It never carries member data.
func menuProfileKey(name string) string { return strings.ToLower(strings.TrimSpace(name)) }

// menuProfileDisplay renders the fixed-slot label shown to members.
func menuProfileDisplay(name string) string {
	switch menuProfileKey(name) {
	case "home":
		return "Home"
	case "work":
		return "Work"
	case "family":
		return "Family"
	}
	return name
}

// menuSlot finds one fixed slot by its canonical key.
func menuSlot(slots []MenuProfile, key string) (MenuProfile, bool) {
	for _, slot := range slots {
		if menuProfileKey(slot.Name) == key {
			return slot, true
		}
	}
	return MenuProfile{}, false
}

// menuSlotName prefers the validated catalog name and falls back to the stored
// code so a configured slot never renders an empty value.
func menuSlotName(name, code string) string {
	if name != "" {
		return escape(name)
	}
	if code != "" {
		return escape(code)
	}
	return "не вибрано"
}
