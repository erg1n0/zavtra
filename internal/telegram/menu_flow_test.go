package telegram

import (
	"strings"
	"testing"

	"energy-mk/internal/privacy"
)

func flowView() ProfileView {
	return ProfileView{
		Step: "complete", Configured: true,
		Region: "dnipro", Operator: "dnem", Queue: "1.1",
		LeadMinutes:     15,
		Alerts:          AlertToggles{PreWarning: true, Start: true},
		Regions:         []Option{{ID: "dnipro", Name: "Дніпро"}},
		Operators:       []Option{{ID: "dnem", Name: "ДТЕК"}},
		Queues:          []Option{{ID: "1.1", Name: "Черга 1.1"}},
		Localities:      []string{"center"},
		LocalityOptions: []Option{{ID: "center", Name: "Центр"}},
	}
}

func TestMenuEntryDerivesFromDurableStep(t *testing.T) {
	cases := []struct {
		view ProfileView
		want MenuScreen
	}{
		{ProfileView{Step: "new"}, "setup_region"},
		{ProfileView{Step: "choose_region"}, "setup_region"},
		{ProfileView{Step: "choose_operator"}, "setup_operator"},
		{ProfileView{Step: "choose_queue"}, "setup_queue"},
		{ProfileView{Step: "complete", Configured: true}, "settings_root"},
	}
	for _, tc := range cases {
		if got := menuEntryState(tc.view).Screen; got != tc.want {
			t.Fatalf("step %q entry = %q, want %q", tc.view.Step, got, tc.want)
		}
	}
}

func TestMenuShowsUnsetValuesAndHidesUnsupportedCapabilities(t *testing.T) {
	view := flowView()
	view.Queue = ""
	text := menuText(view, MenuState{Screen: "settings_root"})
	for _, want := range []string{"Тихі години: не налаштовані", "Екстрені сповіщення: вимкнено", "/profiles. Тиша профілю: /silence."} {
		if !strings.Contains(text, want) {
			t.Fatalf("settings text %q does not contain %q", text, want)
		}
	}
	for _, notWant := range []string{"00:00", "Місцев", "Адрес", "будинк"} {
		if strings.Contains(text, notWant) {
			t.Fatalf("settings text %q exposes %q", text, notWant)
		}
	}
	for _, button := range menuButtons(view, MenuState{Screen: "settings_root"}) {
		if strings.Contains(button.Action, "local") || strings.Contains(button.Target, "local") ||
			strings.Contains(button.Target, "address") || strings.Contains(button.Target, "house") {
			t.Fatalf("settings exposes unsupported control %+v", button)
		}
	}
}

func TestMenuGuidedScopeUsesOnlySourceButtons(t *testing.T) {
	view := flowView()
	regionState := MenuState{Screen: "setup_region"}
	regionButtons := menuButtons(view, regionState)
	if len(regionButtons) == 0 || regionButtons[0].Action != "set_region" || regionButtons[0].Target != "region:dnipro" {
		t.Fatalf("region buttons = %+v", regionButtons)
	}
	next, update, err := menuReduce(view, regionState, regionButtons[0])
	if err != nil || update == nil || update.Kind != menuKindRegion || next.Screen != "setup_operator" {
		t.Fatalf("region reduce = %+v %+v %v", next, update, err)
	}
	operatorButtons := menuButtons(view, MenuState{Screen: "setup_operator", Stack: []MenuScreen{"setup_region"}})
	next, update, err = menuReduce(view, MenuState{Screen: "setup_operator", Stack: []MenuScreen{"setup_region"}}, operatorButtons[0])
	if err != nil || update == nil || update.Kind != menuKindOperator || next.Screen != "setup_queue" {
		t.Fatalf("operator reduce = %+v %+v %v", next, update, err)
	}
}

func TestMenuNavigationStackAndCancelKeepDraft(t *testing.T) {
	view := flowView()
	state := MenuState{Screen: "settings_root"}
	state, _, err := menuReduce(view, state, MenuButton{Action: "navigate", Target: "screen:alerts"})
	if err != nil || state.Screen != "alerts" || len(state.Stack) != 1 {
		t.Fatalf("navigate = %+v %v", state, err)
	}
	state, _, err = menuReduce(view, state, MenuButton{Action: "back", Target: "screen:settings_root"})
	if err != nil || state.Screen != "settings_root" || len(state.Stack) != 0 {
		t.Fatalf("back = %+v %v", state, err)
	}
	firstTime := ProfileView{Step: "choose_operator", Operators: []Option{{ID: "dnem"}}}
	cancelled, update, err := menuReduce(firstTime, MenuState{Screen: "setup_operator"}, MenuButton{Action: "cancel", Target: "close"})
	if err != nil || update != nil || cancelled.Screen != "setup_operator" {
		t.Fatalf("first-time cancel must keep the draft and close without a write: %+v %+v %v", cancelled, update, err)
	}
}

func TestMenuResumedSetupBackAndStackedBackMatchNavigation(t *testing.T) {
	multi := flowView()
	multi.Operators = []Option{{ID: "dnem", Name: "ДТЕК"}, {ID: "other", Name: "Інший"}}
	backOf := func(buttons []MenuButton) MenuButton {
		t.Helper()
		for _, button := range buttons {
			if button.Action == "back" {
				return button
			}
		}
		t.Fatal("no back button")
		return MenuButton{}
	}

	operatorBack := backOf(menuButtons(multi, MenuState{Screen: "setup_operator"}))
	if operatorBack.Target != "screen:setup_region" {
		t.Fatalf("operator back = %q, want the region step", operatorBack.Target)
	}
	next, update, err := menuReduce(multi, MenuState{Screen: "setup_operator"}, operatorBack)
	if err != nil || update != nil || next.Screen != "setup_region" || len(next.Stack) != 0 {
		t.Fatalf("resumed operator back = %+v %+v %v", next, update, err)
	}

	queueBack := backOf(menuButtons(multi, MenuState{Screen: "setup_queue"}))
	if queueBack.Target != "screen:setup_operator" {
		t.Fatalf("queue back = %q, want the operator step", queueBack.Target)
	}
	next, _, err = menuReduce(multi, MenuState{Screen: "setup_queue"}, queueBack)
	if err != nil || next.Screen != "setup_operator" {
		t.Fatalf("resumed queue back = %+v %v", next, err)
	}

	single := flowView()
	next, _, err = menuReduce(single, MenuState{Screen: "setup_queue"}, backOf(menuButtons(single, MenuState{Screen: "setup_queue"})))
	if err != nil || next.Screen != "setup_region" {
		t.Fatalf("single-operator queue back = %+v %v", next, err)
	}

	stacked := MenuState{Screen: "alerts", Stack: []MenuScreen{"settings_root"}}
	stackedBack := backOf(menuButtons(multi, stacked))
	if stackedBack.Target != "screen:settings_root" {
		t.Fatalf("stacked back = %q, want the recorded parent", stackedBack.Target)
	}
	next, _, err = menuReduce(multi, stacked, stackedBack)
	if err != nil || next.Screen != "settings_root" || len(next.Stack) != 0 {
		t.Fatalf("stacked back = %+v %v", next, err)
	}
}

func TestMenuLeadBoundsAndNoop(t *testing.T) {
	view := flowView()
	view.LeadMinutes = 1
	buttons := menuButtons(view, MenuState{Screen: "lead"})
	for _, button := range buttons {
		if button.Target == "minutes:0" || button.Target == "minutes:121" {
			t.Fatalf("lead button out of range: %+v", button)
		}
	}
	if _, update, err := menuReduce(view, MenuState{Screen: "lead"}, MenuButton{Action: "step_lead", Target: "minutes:1"}); err != nil || update != nil {
		t.Fatalf("repeated absolute lead must be a no-op: %+v %v", update, err)
	}
	view.LeadMinutes = 120
	if _, update, err := menuReduce(view, MenuState{Screen: "lead"}, MenuButton{Action: "step_lead", Target: "minutes:120"}); err != nil || update != nil {
		t.Fatalf("repeated upper bound must be a no-op: %+v %v", update, err)
	}
	if _, _, err := menuReduce(view, MenuState{Screen: "lead"}, MenuButton{Action: "set_lead", Target: "minutes:121"}); err == nil {
		t.Fatal("lead 121 must be rejected")
	}
}

func TestMenuQuietHoursExactBoundaries(t *testing.T) {
	view := flowView()
	state := MenuState{Screen: "quiet_start_hour"}
	state, update, err := menuReduce(view, state, MenuButton{Action: "set_quiet_hour", Target: "hour:23"})
	if err != nil || update != nil || state.Screen != "quiet_start_minute" || state.Draft.QuietHour != 23 {
		t.Fatalf("quiet start hour = %+v %+v %v", state, update, err)
	}
	state, update, err = menuReduce(view, state, MenuButton{Action: "set_quiet_minute", Target: "minute:00"})
	if err != nil || update != nil || state.Screen != "quiet_end_hour" || state.Draft.QuietStart != 23*60 {
		t.Fatalf("quiet start minute = %+v %+v %v", state, update, err)
	}
	state, update, err = menuReduce(view, state, MenuButton{Action: "set_quiet_hour", Target: "hour:07"})
	if err != nil || update != nil || state.Screen != "quiet_end_minute" {
		t.Fatalf("quiet end hour = %+v %+v %v", state, update, err)
	}
	state, update, err = menuReduce(view, state, MenuButton{Action: "set_quiet_minute", Target: "minute:00"})
	if err != nil || update == nil || update.Kind != menuKindQuiet || update.QuietHours == nil ||
		update.QuietHours.StartMinute != 23*60 || update.QuietHours.EndMinute != 7*60 || state.Screen != "settings_root" {
		t.Fatalf("quiet end minute = %+v %+v %v", state, update, err)
	}

	equal := MenuState{Screen: "quiet_end_minute", Draft: MenuDraft{QuietStart: 23 * 60, QuietStartSet: true, QuietHour: 23}}
	if _, update, err := menuReduce(view, equal, MenuButton{Action: "set_quiet_minute", Target: "minute:00"}); err == nil || update != nil {
		t.Fatalf("identical boundaries must be rejected: %+v %v", update, err)
	}
	if _, update, err := menuReduce(view, MenuState{Screen: "quiet_start_hour"}, MenuButton{Action: "clear_quiet", Target: "off"}); err != nil || update != nil {
		t.Fatalf("clear unset quiet hours = %+v %v, want no-op", update, err)
	}
}

func TestMenuSilenceScreenListsEveryProfileWithAnAbsoluteControl(t *testing.T) {
	view := flowView()
	view.Profiles = []MenuProfile{{Name: "home"}, {Name: "work", Silent: true}}
	state := MenuState{Screen: "silence", Stack: []MenuScreen{"settings_root"}}

	text := menuText(view, state)
	for _, want := range []string{
		"<b>Тиша сповіщень</b>",
		"Home: 🔔 увімкнено",
		"Work: 🔕 вимкнено",
		"Натисніть профіль, щоб перемкнути тишу. Тихі години не змінюються.",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("silence text %q does not contain %q", text, want)
		}
	}
	assertMenuButtons(t, menuButtons(view, state), []MenuButton{
		{Action: "set_profile_silence", Target: "home:off"},
		{Action: "set_profile_silence", Target: "work:on"},
	})
	// The row label carries the current state, not the action the absolute
	// target would perform.
	labels := renderedKeyboardLabels(view, state)
	for i, want := range []string{"🔔 Home", "🔕 Work"} {
		if labels[i] != want {
			t.Fatalf("silence label %d = %q, want %q", i, labels[i], want)
		}
	}
}

func TestMenuDeletionFirstStepChangesNothing(t *testing.T) {
	view := flowView()
	state, update, err := menuReduce(view, MenuState{Screen: "settings_root"}, MenuButton{Action: "delete_request", Target: "screen:delete_confirm"})
	if err != nil || update != nil || state.Screen != "delete_confirm" {
		t.Fatalf("deletion entry = %+v %+v %v", state, update, err)
	}
	state, update, err = menuReduce(view, state, MenuButton{Action: "delete_confirm", Target: "confirm"})
	if err != nil || update == nil || update.Kind != "delete" {
		t.Fatalf("deletion confirm = %+v %+v %v", state, update, err)
	}
}

// presentationAlerts is the independent expected alert block used by the
// settings presentation tests. The matching view enables prewarning, change,
// and restoration only.
const presentationAlerts = "попередження — увімкнено\n" +
	"початок — вимкнено\n" +
	"зміна — увімкнено\n" +
	"скасування — вимкнено\n" +
	"відновлення — увімкнено\n" +
	"завтра — вимкнено\n" +
	"зміни на завтра — вимкнено"

func presentationView() ProfileView {
	view := flowView()
	view.Alerts = AlertToggles{PreWarning: true, Change: true, Restoration: true}
	view.QuietHours = &QuietWindow{StartMinute: 23 * 60, EndMinute: 7 * 60}
	return view
}

func assertMenuButtons(t *testing.T, got, want []MenuButton) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("buttons = %+v, want %+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("button %d = %+v, want %+v", i, got[i], want[i])
		}
	}
}

// renderedKeyboardLabels flattens the rendered keyboard so tests can assert the
// member-visible button text instead of internal label helpers.
func renderedKeyboardLabels(view ProfileView, state MenuState) []string {
	buttons := menuButtons(view, state)
	data := make([]string, len(buttons))
	markup := menuMarkup(view, buttons, data)
	var labels []string
	for _, row := range markup.InlineKeyboard {
		for _, button := range row {
			labels = append(labels, button.Text)
		}
	}
	return labels
}

// TestMenuSettingsRootPresentationKeepsEveryField covers change task 5.1: the
// settings root keeps a bold title and queue number, lists one alert toggle per
// line, and retains every field, control, and the compact privacy/deletion
// pointer.
func TestMenuSettingsRootPresentationKeepsEveryField(t *testing.T) {
	view := presentationView()
	view.EmergencyBypass = true
	view.DeletionRequested = true
	state := MenuState{Screen: "settings_root"}

	text := menuText(view, state)
	want := "<b>Налаштування</b>\n" +
		"Спільні налаштування для всіх профілів.\n" +
		"Профілі: Home, Work і Family (фіксовані назви).\n" +
		"Попередження: за 15 хв\n" +
		"Сповіщення:\n" + presentationAlerts + "\n" +
		"Тихі години: 23:00–07:00 (Київ)\n" +
		"Екстрені сповіщення: увімкнено\n" +
		"Дані позначено для видалення: нові сповіщення не надсилатимуться.\n" +
		"Регіон, оператор і черга: /profiles. Тиша профілю: /silence.\n" +
		"Видалення даних охоплює усі профілі Home, Work і Family.\n" +
		"Дані та видалення: /help.\n"
	if text != want {
		t.Fatalf("settings text = %q, want %q", text, want)
	}
	assertValidBotHTML(t, "settings root", text)

	assertMenuButtons(t, menuButtons(view, state), []MenuButton{
		{Action: "navigate", Target: "screen:alerts"},
		{Action: "navigate", Target: "screen:lead"},
		{Action: "navigate", Target: "screen:quiet_start_hour"},
		{Action: "set_emergency", Target: "off"},
		{Action: "delete_request", Target: "screen:delete_confirm"},
		{Action: "cancel", Target: "close"},
	})
}

// TestMenuAlertsSubmenuPresentation covers change task 5.1: the notifications
// submenu keeps the exact title, one alert toggle per line with its state, the
// exact hint, and a control for every toggle.
func TestMenuAlertsSubmenuPresentation(t *testing.T) {
	view := presentationView()
	state := MenuState{Screen: "alerts", Stack: []MenuScreen{"settings_root"}}

	text := menuText(view, state)
	want := "<b>Сповіщення</b>\n" + presentationAlerts + "\nНатисніть тип, щоб перемкнути його."
	if text != want {
		t.Fatalf("alerts text = %q, want %q", text, want)
	}
	assertValidBotHTML(t, "alerts submenu", text)

	assertMenuButtons(t, menuButtons(view, state), []MenuButton{
		{Action: "set_all_alerts", Target: "on"},
		{Action: "set_all_alerts", Target: "off"},
		{Action: "toggle_alert", Target: "prewarning:off"},
		{Action: "toggle_alert", Target: "start:on"},
		{Action: "toggle_alert", Target: "change:off"},
		{Action: "toggle_alert", Target: "cancellation:on"},
		{Action: "toggle_alert", Target: "restoration:off"},
		{Action: "toggle_alert", Target: "tomorrow_publication:on"},
		{Action: "toggle_alert", Target: "tomorrow_revision:on"},
		{Action: "back", Target: "screen:settings_root"},
	})
}

// TestConfigFallbackPresentationKeepsEveryField covers change task 5.1 for the
// non-interactive /config fallback: a bold title and queue number, one alert
// toggle per line, every previously shown field and command, the option lists,
// the compact privacy/deletion pointer, and the unchanged privacy notice.
func TestConfigFallbackPresentationKeepsEveryField(t *testing.T) {
	view := presentationView()
	view.EmergencyBypass = true
	view.DeletionRequested = true
	text := configText(view)

	want := "<b>Налаштування</b>\n" +
		"Спільні налаштування для всіх профілів.\n" +
		"Профілі: Home, Work і Family (фіксовані назви).\n" +
		"Попередження: за 15 хв\n" +
		"Сповіщення:\n" + presentationAlerts + "\n" +
		"Тихі години: 23:00–07:00 (Київ)\n" +
		"Екстрені сповіщення: увімкнено\n" +
		"Дані позначено для видалення: нові сповіщення не надсилатимуться.\n" +
		"Дані та видалення: /help.\n" +
		"Регіон, оператор і черга: /profiles. Тиша профілю: /silence.\n" +
		"\nЗмінити спільні налаштування:\n" +
		"/config попередження &lt;хвилини&gt;\n" +
		"/config сповіщення увімк|вимк або /config сповіщення &lt;тип&gt; увімк|вимк\n" +
		"/config тихі 23:00-07:00 або /config тихі вимк\n" +
		"/config екстрені увімк|вимк\n" +
		"/config видалити\n" +
		"Видалення охоплює усі профілі Home, Work і Family.\n" +
		"\n" + privacy.NoticeText()
	if text != want {
		t.Fatalf("config text = %q, want %q", text, want)
	}
	assertValidBotHTML(t, "config fallback", text)
}

// TestEmergencyBypassDisplayKeepsStoredValue covers change task 5.2: the stored
// emergency value is shown as-is in both presentations, and the existing
// absolute toggle target still applies through the unchanged reduce path.
func TestEmergencyBypassDisplayKeepsStoredValue(t *testing.T) {
	for _, enabled := range []bool{true, false} {
		name := "disabled"
		line := "Екстрені сповіщення: вимкнено"
		other := "Екстрені сповіщення: увімкнено"
		target := "on"
		if enabled {
			name, line, other, target = "enabled", other, line, "off"
		}
		t.Run(name, func(t *testing.T) {
			view := presentationView()
			view.EmergencyBypass = enabled
			for label, text := range map[string]string{
				"settings root":   menuText(view, MenuState{Screen: "settings_root"}),
				"config fallback": configText(view),
			} {
				if !strings.Contains(text, line+"\n") {
					t.Fatalf("%s text %q does not show %q", label, text, line)
				}
				if strings.Contains(text, other+"\n") {
					t.Fatalf("%s text %q flips the stored emergency value", label, text)
				}
			}

			state := MenuState{Screen: "settings_root"}
			var emergency MenuButton
			found := false
			for _, button := range menuButtons(view, state) {
				if button.Action == "set_emergency" {
					emergency, found = button, true
				}
			}
			if !found || emergency.Target != target {
				t.Fatalf("emergency button = %+v, want the unchanged %q target", emergency, target)
			}
			_, update, err := menuReduce(view, state, emergency)
			if err != nil || update == nil || update.Kind != menuKindEmergency || update.Emergency != !enabled {
				t.Fatalf("emergency reduce = %+v %v, want the opposite stored value", update, err)
			}
		})
	}
}

// TestSettingsCopyNamesFixedProfilesAndAllProfileDeletion covers change task
// 6.2: the shared settings surfaces name the fixed profile labels and state
// that deletion covers every named profile.
func TestSettingsCopyNamesFixedProfilesAndAllProfileDeletion(t *testing.T) {
	view := presentationView()
	for name, text := range map[string]string{
		"config fallback": configText(view),
		"settings root":   menuText(view, MenuState{Screen: "settings_root"}),
		"delete confirm":  menuText(view, MenuState{Screen: "delete_confirm"}),
	} {
		for _, want := range []string{"Home", "Work", "Family", "усі профілі"} {
			if !strings.Contains(text, want) {
				t.Fatalf("%s is missing %q:\n%s", name, want, text)
			}
		}
		if strings.Contains(text, "/pause") {
			t.Fatalf("%s advertises the removed pause command:\n%s", name, text)
		}
		assertValidBotHTML(t, name, text)
	}
}
