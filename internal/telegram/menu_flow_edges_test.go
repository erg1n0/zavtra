package telegram

import (
	"errors"
	"reflect"
	"strings"
	"testing"
)

// flowEdgeAllAlerts is the complete enabled set used by the all-alerts control.
var flowEdgeAllAlerts = AlertToggles{
	PreWarning:          true,
	Start:               true,
	Change:              true,
	Cancellation:        true,
	Restoration:         true,
	TomorrowPublication: true,
	TomorrowRevision:    true,
}

// flowEdgeAlerts names every independent toggle once so a forgotten field or a
// key that the registry does not accept fails here instead of in production.
var flowEdgeAlerts = []struct {
	key string
	set func(*AlertToggles)
}{
	{"prewarning", func(a *AlertToggles) { a.PreWarning = true }},
	{"start", func(a *AlertToggles) { a.Start = true }},
	{"change", func(a *AlertToggles) { a.Change = true }},
	{"cancellation", func(a *AlertToggles) { a.Cancellation = true }},
	{"restoration", func(a *AlertToggles) { a.Restoration = true }},
	{"tomorrow_publication", func(a *AlertToggles) { a.TomorrowPublication = true }},
	{"tomorrow_revision", func(a *AlertToggles) { a.TomorrowRevision = true }},
}

func flowEdgeFind(t *testing.T, buttons []MenuButton, action, target string) MenuButton {
	t.Helper()
	for _, button := range buttons {
		if button.Action == action && button.Target == target {
			return button
		}
	}
	t.Fatalf("button %s/%s missing from %+v", action, target, buttons)
	return MenuButton{}
}

// TestMenuEachAlertToggleIsAbsoluteAndIndependent proves every per-kind toggle
// validates against the registry, targets the opposite absolute state, and
// changes exactly one AlertToggles field per press.
func TestMenuEachAlertToggleIsAbsoluteAndIndependent(t *testing.T) {
	state := MenuState{Screen: "alerts", Stack: []MenuScreen{"settings_root"}}
	view := flowView()
	view.Alerts = AlertToggles{}

	for _, alert := range flowEdgeAlerts {
		for _, button := range menuButtons(view, state) {
			if button.Action != "toggle_alert" {
				continue
			}
			if err := button.Validate(); err != nil {
				t.Fatalf("alert button %+v does not validate: %v", button, err)
			}
		}

		on := flowEdgeFind(t, menuButtons(view, state), "toggle_alert", alert.key+":on")
		next, update, err := menuReduce(view, state, on)
		if err != nil {
			t.Fatalf("%s on reduce: %v", alert.key, err)
		}
		var want AlertToggles
		alert.set(&want)
		if update == nil || !reflect.DeepEqual(update, &MenuUpdate{Kind: menuKindAlerts, Alerts: want}) {
			t.Fatalf("%s on update = %+v, want only %+v", alert.key, update, want)
		}
		if !reflect.DeepEqual(next, state) {
			t.Fatalf("%s toggle must stay on the alerts screen: %+v", alert.key, next)
		}

		updated := view
		updated.Alerts = update.Alerts
		if _, repeated, err := menuReduce(updated, state, on); err != nil || repeated != nil {
			t.Fatalf("%s replayed absolute target must be a no-op: %+v %v", alert.key, repeated, err)
		}

		off := flowEdgeFind(t, menuButtons(updated, state), "toggle_alert", alert.key+":off")
		_, update, err = menuReduce(updated, state, off)
		if err != nil || update == nil || !reflect.DeepEqual(update, &MenuUpdate{Kind: menuKindAlerts, Alerts: AlertToggles{}}) {
			t.Fatalf("%s off update = %+v %v, want all disabled", alert.key, update, err)
		}
	}

	if len(flowEdgeAlerts) != len(alertEntries(AlertToggles{})) {
		t.Fatalf("alert toggle coverage = %d, rendered entries = %d", len(flowEdgeAlerts), len(alertEntries(AlertToggles{})))
	}
}

// TestMenuSetAllAlertsSetsEveryFieldAndPreservesOthers proves the all-alerts
// control sets or clears all seven toggles, never carries unrelated changes,
// and is a no-op when the target already matches.
func TestMenuSetAllAlertsSetsEveryFieldAndPreservesOthers(t *testing.T) {
	state := MenuState{Screen: "alerts", Stack: []MenuScreen{"settings_root"}}
	view := flowView()
	view.Alerts = AlertToggles{Start: true, Restoration: true}
	view.QuietHours = &QuietWindow{StartMinute: 23 * 60, EndMinute: 7 * 60}
	view.Paused = true

	on := flowEdgeFind(t, menuButtons(view, state), "set_all_alerts", "on")
	next, update, err := menuReduce(view, state, on)
	if err != nil || update == nil || !reflect.DeepEqual(update, &MenuUpdate{Kind: menuKindAlerts, Alerts: flowEdgeAllAlerts}) {
		t.Fatalf("all on update = %+v %v", update, err)
	}
	if !reflect.DeepEqual(next, state) {
		t.Fatalf("all on must not navigate: %+v", next)
	}

	allOn := view
	allOn.Alerts = flowEdgeAllAlerts
	if _, update, err := menuReduce(allOn, state, on); err != nil || update != nil {
		t.Fatalf("repeated all on must be a no-op: %+v %v", update, err)
	}

	off := flowEdgeFind(t, menuButtons(allOn, state), "set_all_alerts", "off")
	_, update, err = menuReduce(allOn, state, off)
	if err != nil || update == nil || !reflect.DeepEqual(update, &MenuUpdate{Kind: menuKindAlerts, Alerts: AlertToggles{}}) {
		t.Fatalf("all off update = %+v %v", update, err)
	}

	allOff := view
	allOff.Alerts = AlertToggles{}
	if _, update, err := menuReduce(allOff, state, off); err != nil || update != nil {
		t.Fatalf("repeated all off must be a no-op: %+v %v", update, err)
	}
}

// TestMenuEmergencyToggleUsesAbsoluteTargets proves the emergency control only
// targets the opposite absolute state and that unrelated settings stay out of
// the update.
func TestMenuEmergencyToggleUsesAbsoluteTargets(t *testing.T) {
	state := MenuState{Screen: "settings_root"}
	view := flowView()
	view.EmergencyBypass = false
	view.QuietHours = &QuietWindow{StartMinute: 22 * 60, EndMinute: 6 * 60}

	on := flowEdgeFind(t, menuButtons(view, state), "set_emergency", "on")
	_, update, err := menuReduce(view, state, on)
	if err != nil || update == nil || !reflect.DeepEqual(update, &MenuUpdate{Kind: menuKindEmergency, Emergency: true}) {
		t.Fatalf("emergency on update = %+v %v", update, err)
	}

	enabled := view
	enabled.EmergencyBypass = true
	if _, repeated, err := menuReduce(enabled, state, on); err != nil || repeated != nil {
		t.Fatalf("repeated emergency on must be a no-op: %+v %v", repeated, err)
	}
	off := flowEdgeFind(t, menuButtons(enabled, state), "set_emergency", "off")
	_, update, err = menuReduce(enabled, state, off)
	if err != nil || update == nil || !reflect.DeepEqual(update, &MenuUpdate{Kind: menuKindEmergency, Emergency: false}) {
		t.Fatalf("emergency off update = %+v %v", update, err)
	}

	// A repeated absolute "off" is only a no-op once the applied view is off.
	if _, repeated, err := menuReduce(view, state, off); err != nil || repeated != nil {
		t.Fatalf("repeated emergency off must be a no-op: %+v %v", repeated, err)
	}

	disabledView := flowView()
	disabledView.EmergencyBypass = true
	for _, button := range menuButtons(disabledView, state) {
		if button.Action == "set_emergency" && button.Target != "off" {
			t.Fatalf("enabled emergency offers %+v, want off", button)
		}
	}
	if _, update, err := menuReduce(view, state, MenuButton{Action: "set_emergency", Target: "true"}); !errors.Is(err, ErrCallbackRejected) || update != nil {
		t.Fatalf("non-absolute emergency target = %+v %v", update, err)
	}
}

// TestMenuProfileSilenceIsAbsoluteAndLeavesQuietHours proves every profile
// control targets its exact absolute state, carries only that profile's
// silence change, and never touches the quiet-hours setting.
func TestMenuProfileSilenceIsAbsoluteAndLeavesQuietHours(t *testing.T) {
	state := MenuState{Screen: "silence", Stack: []MenuScreen{"settings_root"}}
	view := flowView()
	view.QuietHours = &QuietWindow{StartMinute: 23 * 60, EndMinute: 7 * 60}
	view.Profiles = []MenuProfile{{Name: "home"}, {Name: "work", Silent: true}}
	quiet := *view.QuietHours

	buttons := menuButtons(view, state)
	if len(buttons) != 2 {
		t.Fatalf("silence buttons = %+v, want one per profile", buttons)
	}
	for i, tc := range []struct {
		action string
		target string
		want   MenuUpdate
	}{
		{"set_profile_silence", "home:off", MenuUpdate{Kind: menuKindSilence, ProfileName: "home", Silent: true}},
		{"set_profile_silence", "work:on", MenuUpdate{Kind: menuKindSilence, ProfileName: "work", Silent: false}},
	} {
		button := buttons[i]
		if button.Action != tc.action || button.Target != tc.target {
			t.Fatalf("button %d = %+v, want %s %s", i, button, tc.action, tc.target)
		}
		if err := button.Validate(); err != nil {
			t.Fatalf("button %+v does not validate: %v", button, err)
		}
		next, update, err := menuReduce(view, state, button)
		if err != nil || update == nil || !reflect.DeepEqual(*update, tc.want) {
			t.Fatalf("button %+v reduce = %+v %+v %v", button, next, update, err)
		}
		if !reflect.DeepEqual(next, state) {
			t.Fatalf("button %+v must not navigate: %+v", button, next)
		}
	}
	if !reflect.DeepEqual(*view.QuietHours, quiet) {
		t.Fatalf("silence controls mutated quiet hours to %+v", *view.QuietHours)
	}

	for _, button := range []MenuButton{
		{Action: "set_profile_silence", Target: "home:on"},
		{Action: "set_profile_silence", Target: "work:off"},
	} {
		next, update, err := menuReduce(view, state, button)
		if err != nil || update != nil || !reflect.DeepEqual(next, state) {
			t.Fatalf("current silence %+v = %+v %+v %v, want a no-op", button, next, update, err)
		}
	}
	for _, button := range []MenuButton{
		{Action: "set_profile_silence", Target: "unknown:off"},
		{Action: "set_profile_silence", Target: "home:minutes:90"},
		{Action: "set_pause", Target: "minutes:90"},
	} {
		if _, update, err := menuReduce(view, state, button); !errors.Is(err, ErrCallbackRejected) || update != nil {
			t.Fatalf("stale control %+v = %+v %v, want rejection", button, update, err)
		}
	}
}

// TestNoMenuScreenExposesAPauseDuration proves task 3.6: the closed screen set
// and button registry expose no pause action, and every retired pause action is
// rejected without producing an update, so no reachable menu can create a timed
// pause.
func TestNoMenuScreenExposesAPauseDuration(t *testing.T) {
	view := flowView()
	view.Profiles = []MenuProfile{{Name: "home"}, {Name: "work", Silent: true}}
	view.Slots = []MenuProfile{
		{Name: "home", Configured: true, Region: "dnipro", Operator: "dnem", Queue: "1.1"},
		{Name: "work"},
		{Name: "family"},
	}
	view.QuietHours = &QuietWindow{StartMinute: 23 * 60, EndMinute: 7 * 60}

	screens := []MenuScreen{
		"setup_region", "setup_operator", "setup_queue", "settings_root", "alerts", "lead",
		"quiet_start_hour", "quiet_start_minute", "quiet_end_hour", "quiet_end_minute",
		"silence", "profiles", "delete_confirm",
	}
	retired := []MenuButton{
		{Action: "set_pause", Target: "minutes:90"},
		{Action: "set_pause_days", Target: "days:1"},
		{Action: "set_pause_hours", Target: "hours:2"},
		{Action: "set_pause_minutes", Target: "minutes:90"},
		{Action: "pause_until_resumed", Target: "on"},
		{Action: "clear_pause", Target: "off"},
	}
	for _, screen := range screens {
		if !screen.valid() {
			t.Fatalf("screen %q is not in the closed set", screen)
		}
		state := MenuState{Screen: screen, Stack: []MenuScreen{"settings_root"}}
		for _, banned := range []string{"/pause", "pause", "Відновити раніше", "тривал"} {
			if text := menuText(view, state); strings.Contains(text, banned) {
				t.Fatalf("screen %q copy still exposes %q:\n%s", screen, banned, text)
			}
		}
		for _, button := range menuButtons(view, state) {
			if err := button.Validate(); err != nil {
				t.Fatalf("screen %q button %+v is outside the closed registry: %v", screen, button, err)
			}
		}
		for _, button := range retired {
			if _, update, err := menuReduce(view, state, button); !errors.Is(err, ErrCallbackRejected) || update != nil {
				t.Fatalf("screen %q retired action %+v = %+v %v, want rejection", screen, button, update, err)
			}
		}
	}
}

// TestMenuDeletionFirstStepConfirmAndStaleTargets proves the first deletion
// step writes nothing, the confirm step is the only profile change, and stale
// or malformed targets are rejected without touching the state.
func TestMenuDeletionFirstStepConfirmAndStaleTargets(t *testing.T) {
	view := flowView()
	state := MenuState{Screen: "settings_root"}

	next, update, err := menuReduce(view, state, MenuButton{Action: "delete_request", Target: "screen:delete_confirm"})
	if err != nil || update != nil {
		t.Fatalf("deletion first step = %+v %+v %v", next, update, err)
	}
	if next.Screen != "delete_confirm" || !reflect.DeepEqual(next.Stack, []MenuScreen{"settings_root"}) {
		t.Fatalf("deletion first step state = %+v", next)
	}

	confirm := flowEdgeFind(t, menuButtons(view, next), "delete_confirm", "confirm")
	confirmed, update, err := menuReduce(view, next, confirm)
	if err != nil || update == nil || update.Kind != "delete" {
		t.Fatalf("deletion confirm = %+v %+v %v", confirmed, update, err)
	}
	if !reflect.DeepEqual(confirmed, next) {
		t.Fatalf("deletion confirm must not navigate: %+v", confirmed)
	}

	requested := view
	requested.DeletionRequested = true
	staleNext, staleUpdate, err := menuReduce(requested, state, MenuButton{Action: "delete_request", Target: "screen:delete_confirm"})
	if err != nil || staleUpdate != nil || !reflect.DeepEqual(staleNext, state) {
		t.Fatalf("repeated deletion request = %+v %+v %v", staleNext, staleUpdate, err)
	}

	invalid := []MenuButton{
		{Action: "delete_request", Target: "screen:settings_root"},
		{Action: "delete_confirm", Target: "screen:delete_confirm"},
		{Action: "delete_confirm", Target: "yes"},
		{Action: "toggle_alert", Target: "prewarning"},
		{Action: "toggle_alert", Target: "unknown:on"},
		{Action: "set_emergency", Target: "true"},
		{Action: "set_region", Target: "operator:dnem"},
		{Action: "navigate", Target: "screen:missing"},
	}
	for _, button := range invalid {
		got, update, err := menuReduce(view, state, button)
		if !errors.Is(err, ErrCallbackRejected) || update != nil || !reflect.DeepEqual(got, state) {
			t.Fatalf("invalid %+v = %+v %+v %v", button, got, update, err)
		}
	}
}

// TestMenuSetupMultiOperatorDisabledRegionAndBack proves the guided setup
// requires an explicit operator when several are published, skips the operator
// step when the region auto-selects one, hides disabled regions, and keeps the
// parent stack so back navigation returns to the settings root.
func TestMenuSetupMultiOperatorDisabledRegionAndBack(t *testing.T) {
	multi := ProfileView{
		Step:      "choose_operator",
		Regions:   []Option{{ID: "dnipro", Name: "Дніпро"}},
		Operators: []Option{{ID: "dnem", Name: "ДТЕК"}, {ID: "oblenergo", Name: "Обленерго"}},
	}
	entry := menuEntryState(multi)
	if entry.Screen != "setup_operator" || !reflect.DeepEqual(entry.Stack, []MenuScreen{"setup_region"}) {
		t.Fatalf("multi-operator entry = %+v", entry)
	}
	buttons := menuButtons(multi, entry)
	for _, target := range []string{"operator:dnem", "operator:oblenergo"} {
		flowEdgeFind(t, buttons, "set_operator", target)
	}
	for _, button := range buttons {
		if button.Action == "set_queue" {
			t.Fatalf("multi-operator setup offers a queue before an operator: %+v", button)
		}
	}
	if _, _, ok := flowEdgeOptional(buttons, "back", "screen:setup_region"); !ok {
		t.Fatalf("multi-operator setup has no back button: %+v", buttons)
	}
	next, update, err := menuReduce(multi, entry, flowEdgeFind(t, buttons, "set_operator", "operator:oblenergo"))
	if err != nil || update == nil || update.Kind != menuKindOperator || update.Operator != "oblenergo" || next.Screen != "setup_queue" {
		t.Fatalf("multi-operator choice = %+v %+v %v", next, update, err)
	}

	single := ProfileView{
		Step:      "choose_queue",
		Regions:   []Option{{ID: "dnipro", Name: "Дніпро"}},
		Operators: []Option{{ID: "dnem", Name: "ДТЕК"}},
		Queues:    []Option{{ID: "1.1", Name: "Черга 1.1"}},
	}
	entry = menuEntryState(single)
	if entry.Screen != "setup_queue" || !reflect.DeepEqual(entry.Stack, []MenuScreen{"setup_region", "setup_operator"}) {
		t.Fatalf("single-operator entry = %+v, want the operator step skipped", entry)
	}
	queueButtons := menuButtons(single, entry)
	flowEdgeFind(t, queueButtons, "set_queue", "queue:1.1")
	next, update, err = menuReduce(single, entry, flowEdgeFind(t, queueButtons, "set_queue", "queue:1.1"))
	if err != nil || update == nil || update.Kind != menuKindQueue || update.Queue != "1.1" || next.Screen != "settings_root" {
		t.Fatalf("queue choice = %+v %+v %v", next, update, err)
	}

	disabled := ProfileView{Step: "new", Regions: []Option{{ID: "dnipro", Name: "Дніпро"}}}
	stale := normalizeMenuState(disabled, MenuState{Screen: "setup_operator", Stack: []MenuScreen{"setup_region"}})
	if stale.Screen != "setup_region" {
		t.Fatalf("stale operator step for a disabled region = %+v", stale)
	}
	stale = normalizeMenuState(disabled, MenuState{Screen: "setup_queue", Stack: []MenuScreen{"setup_region", "setup_operator"}})
	if stale.Screen != "setup_region" {
		t.Fatalf("stale queue step for a disabled region = %+v", stale)
	}
	regionButtons := menuButtons(disabled, MenuState{Screen: "setup_region"})
	flowEdgeFind(t, regionButtons, "set_region", "region:dnipro")
	if _, _, ok := flowEdgeOptional(regionButtons, "set_region", "region:odesa"); ok {
		t.Fatalf("disabled region offered: %+v", regionButtons)
	}

	configured := flowView()
	root, _, err := menuReduce(configured, MenuState{Screen: "settings_root"}, MenuButton{Action: "navigate", Target: "screen:setup_region"})
	if err != nil || !reflect.DeepEqual(root.Stack, []MenuScreen{"settings_root"}) {
		t.Fatalf("reconfigure entry = %+v %v", root, err)
	}
	operatorState, update, err := menuReduce(configured, root, flowEdgeFind(t, menuButtons(configured, root), "set_region", "region:dnipro"))
	if err != nil || update == nil || update.Kind != menuKindRegion || update.Region != "dnipro" {
		t.Fatalf("reconfigure region = %+v %+v %v", operatorState, update, err)
	}
	if operatorState.Screen != "setup_operator" || !reflect.DeepEqual(operatorState.Stack, []MenuScreen{"settings_root", "setup_region"}) {
		t.Fatalf("reconfigure operator state = %+v", operatorState)
	}
	queueState, update, err := menuReduce(configured, operatorState, flowEdgeFind(t, menuButtons(configured, operatorState), "set_operator", "operator:dnem"))
	if err != nil || update == nil || update.Kind != menuKindOperator {
		t.Fatalf("reconfigure operator = %+v %+v %v", queueState, update, err)
	}
	if queueState.Screen != "setup_queue" || !reflect.DeepEqual(queueState.Stack, []MenuScreen{"settings_root", "setup_region", "setup_operator"}) {
		t.Fatalf("reconfigure queue state = %+v", queueState)
	}

	regionBack, _, err := menuReduce(configured, operatorState, flowEdgeFind(t, menuButtons(configured, operatorState), "back", "screen:setup_region"))
	if err != nil || regionBack.Screen != "setup_region" || !reflect.DeepEqual(regionBack.Stack, []MenuScreen{"settings_root"}) {
		t.Fatalf("back to region = %+v %v", regionBack, err)
	}
	rootBack, _, err := menuReduce(configured, regionBack, flowEdgeFind(t, menuButtons(configured, regionBack), "back", "screen:settings_root"))
	if err != nil || rootBack.Screen != "settings_root" || len(rootBack.Stack) != 0 {
		t.Fatalf("back to settings root = %+v %v", rootBack, err)
	}
}

func flowEdgeOptional(buttons []MenuButton, action, target string) (MenuButton, int, bool) {
	for i, button := range buttons {
		if button.Action == action && button.Target == target {
			return button, i, true
		}
	}
	return MenuButton{}, -1, false
}

// TestMenuDynamicValuesAreEscaped proves source-derived names and the selected
// queue are HTML-escaped wherever the settings screens render them.
func TestMenuDynamicValuesAreEscaped(t *testing.T) {
	view := flowView()
	view.Queue = "1<script>&"
	view.Regions = []Option{{ID: "dnipro", Name: `<b>Дніпро</b> & "обл"`}}
	view.Operators = []Option{{ID: "dnem", Name: "<i>ДТЕК</i> <script>"}}

	text := menuText(view, MenuState{Screen: "settings_root"})
	for _, raw := range []string{`<b>Дніпро`, `<i>ДТЕК`, `<script>`, `1<script>`, "Регіон:", "Оператор:", "Черга:"} {
		if strings.Contains(text, raw) {
			t.Fatalf("shared settings text exposes per-profile scope %q: %q", raw, text)
		}
	}
	if !strings.Contains(text, "Регіон, оператор і черга: /profiles.") {
		t.Fatalf("settings text does not point scope to /profiles: %q", text)
	}

	unknown := view
	unknown.Region = "evil<img>"
	unknownText := menuText(unknown, MenuState{Screen: "setup_region"})
	if strings.Contains(unknownText, "evil<img>") || !strings.Contains(unknownText, escape(string(unknown.Region))) {
		t.Fatalf("setup text does not escape an unknown region: %q", unknownText)
	}
}
