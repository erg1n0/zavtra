package telegram

import (
	"errors"
	"strings"
	"testing"
)

func profilesSlotView() ProfileView {
	view := flowView()
	view.Slots = []MenuProfile{
		{Name: "home", Configured: true, Region: "dnipro", Operator: "dnem", Queue: "1.1",
			RegionName: "Дніпро", OperatorName: "ДТЕК", QueueName: "Черга 1.1"},
		{Name: "work", Configured: true, Silent: true, Region: "dnipro", Operator: "dnem", Queue: "1.2",
			RegionName: "Дніпро", OperatorName: "ДТЕК", QueueName: "Черга 1.2"},
		{Name: "family"},
	}
	return view
}

// TestMenuProfilesScreenListsThreeSlotsWithScopeAndSilence proves the list
// screen names every fixed slot, shows a configured slot's scope and silence,
// and marks a free slot as unconfigured.
func TestMenuProfilesScreenListsThreeSlotsWithScopeAndSilence(t *testing.T) {
	view := profilesSlotView()
	text := menuText(view, MenuState{Screen: "profiles"})
	for _, want := range []string{
		"<b>Профілі</b>",
		"<b>Home</b> — 🔔 увімкнено",
		"Регіон: Дніпро, оператор: ДТЕК, черга: Черга 1.1",
		"<b>Work</b> — 🔕 вимкнено",
		"Регіон: Дніпро, оператор: ДТЕК, черга: Черга 1.2",
		"<b>Family</b> — не налаштовано",
		"Виберіть профіль, щоб змінити його регіон",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("profiles text %q does not contain %q", text, want)
		}
	}

	buttons := menuButtons(view, MenuState{Screen: "profiles"})
	want := []MenuButton{
		{Action: "select_profile", Target: "profile:home"},
		{Action: "select_profile", Target: "profile:work"},
		{Action: "add_profile", Target: "add:family"},
		{Action: "cancel", Target: "close"},
	}
	if len(buttons) != len(want) {
		t.Fatalf("profiles buttons = %+v, want %+v", buttons, want)
	}
	for i := range want {
		if buttons[i] != want[i] {
			t.Fatalf("profiles button %d = %+v, want %+v", i, buttons[i], want[i])
		}
		if err := buttons[i].Validate(); err != nil {
			t.Fatalf("profiles button %+v does not validate: %v", buttons[i], err)
		}
	}

	// Configured rows carry their current silence state before the fixed name;
	// the free slot's add button carries no state emoji, and pressing any row
	// keeps the select/add action.
	labels := renderedKeyboardLabels(view, MenuState{Screen: "profiles"})
	for i, want := range []string{"🔔 Home", "🔕 Work", "Додати Family", "Закрити"} {
		if labels[i] != want {
			t.Fatalf("profiles label %d = %q, want %q", i, labels[i], want)
		}
	}
}

// TestMenuProfilesActionsBindOneProfileAndRejectTheWrongSlotKind proves select
// and add only accept the matching slot kind and that the chosen slot is bound
// in the persisted draft for the following scope steps.
func TestMenuProfilesActionsBindOneProfileAndRejectTheWrongSlotKind(t *testing.T) {
	view := profilesSlotView()
	state := MenuState{Screen: "profiles"}
	for _, tc := range []struct {
		button MenuButton
		screen MenuScreen
		target string
	}{
		{MenuButton{Action: "select_profile", Target: "profile:home"}, "profile_settings", "home"},
		{MenuButton{Action: "add_profile", Target: "add:family"}, "setup_region", "family"},
	} {
		if err := tc.button.Validate(); err != nil {
			t.Fatalf("button %+v does not validate: %v", tc.button, err)
		}
		next, update, err := menuReduce(view, state, tc.button)
		if err != nil || update != nil || next.Screen != tc.screen || next.Draft.TargetProfile != tc.target {
			t.Fatalf("reduce %+v = %+v %+v %v, want %s bound to %s", tc.button, next, update, err, tc.screen, tc.target)
		}
	}
	for _, button := range []MenuButton{
		{Action: "select_profile", Target: "profile:family"},
		{Action: "add_profile", Target: "add:home"},
		{Action: "select_profile", Target: "profile:other"},
		{Action: "add_profile", Target: "add:"},
	} {
		if _, update, err := menuReduce(view, state, button); !errors.Is(err, ErrCallbackRejected) || update != nil {
			t.Fatalf("stale profile action %+v = %+v %v, want rejection", button, update, err)
		}
	}
}

// TestMenuProfilesActionValidationAndDraftTargetAreClosed proves the persisted
// closed action set and draft binding reject values outside the fixed slots.
func TestMenuProfilesActionValidationAndDraftTargetAreClosed(t *testing.T) {
	for _, button := range []MenuButton{
		{Action: "select_profile", Target: "profile:work"},
		{Action: "add_profile", Target: "add:family"},
	} {
		if err := button.Validate(); err != nil {
			t.Fatalf("valid action %+v rejected: %v", button, err)
		}
	}
	for _, button := range []MenuButton{
		{Action: "select_profile", Target: "profile:office"},
		{Action: "select_profile", Target: "home"},
		{Action: "add_profile", Target: "add:"},
		{Action: "add_profile", Target: "profile:home"},
	} {
		if err := button.Validate(); !errors.Is(err, ErrCallbackRejected) {
			t.Fatalf("invalid action %+v = %v, want rejection", button, err)
		}
	}
	valid := MenuState{Screen: "profiles", Draft: MenuDraft{TargetProfile: "work"}}
	if err := valid.validate(); err != nil {
		t.Fatalf("valid draft target rejected: %v", err)
	}
	invalid := MenuState{Screen: "profiles", Draft: MenuDraft{TargetProfile: "office"}}
	if err := invalid.validate(); !errors.Is(err, ErrCallbackRejected) {
		t.Fatalf("invalid draft target = %v, want rejection", err)
	}
}
