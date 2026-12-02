package telegram

import (
	"context"
	"errors"
	"strings"
	"testing"
)

// profileSettingsView is the profiles list with Home enabled, Work silenced,
// and Family still free.
func profileSettingsView() ProfileView {
	view := profilesSlotView()
	view.Step, view.Configured = "complete", true
	view.Region, view.Operator, view.Queue = "dnipro", "dnem", "1.2"
	view.Profiles = []MenuProfile{{Name: "home"}, {Name: "work", Silent: true}}
	return view
}

func profileSettingsState(key string) MenuState {
	return MenuState{
		Screen: "profile_settings",
		Stack:  []MenuScreen{"profiles"},
		Draft:  MenuDraft{TargetProfile: key},
	}
}

// TestMenuProfileSettingsShowsCommittedNotificationState proves the screen
// names the selected fixed slot, shows its committed notifications_enabled
// state rather than the action a press would take, and keeps the scope visible.
func TestMenuProfileSettingsShowsCommittedNotificationState(t *testing.T) {
	view := profileSettingsView()
	state := profileSettingsState("work")
	text := menuText(view, state)
	for _, want := range []string{
		"<b>Профіль: Work</b>",
		"Сповіщення: 🔕 вимкнено",
		"Регіон: Дніпро, оператор: ДТЕК, черга: Черга 1.2",
		"Тихі години та типи сповіщень змінюються у /config.",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("profile settings text %q does not contain %q", text, want)
		}
	}

	buttons := menuButtons(view, state)
	want := []MenuButton{
		{Action: "set_profile_silence", Target: "notifications:work:on"},
		{Action: "navigate", Target: "screen:setup_region"},
		{Action: "back", Target: "screen:profiles"},
	}
	if len(buttons) != len(want) {
		t.Fatalf("profile settings buttons = %+v, want %+v", buttons, want)
	}
	for i := range want {
		if buttons[i] != want[i] {
			t.Fatalf("profile settings button %d = %+v, want %+v", i, buttons[i], want[i])
		}
		if err := buttons[i].Validate(); err != nil {
			t.Fatalf("profile settings button %+v does not validate: %v", buttons[i], err)
		}
	}
	labels := renderedKeyboardLabels(view, state)
	for i, label := range []string{"Сповіщення: вимкнено", "Регіон і черга", "Назад"} {
		if labels[i] != label {
			t.Fatalf("profile settings label %d = %q, want %q", i, labels[i], label)
		}
	}
}

// TestMenuProfileSettingsToggleWritesOnlyAbsoluteSilence proves the control
// hands the profile service the same absolute silence change as /silence, is a
// no-op for the already committed state, and rejects an unconfigured slot.
func TestMenuProfileSettingsToggleWritesOnlyAbsoluteSilence(t *testing.T) {
	view := profileSettingsView()
	state := profileSettingsState("work")

	next, update, err := menuReduce(view, state, MenuButton{Action: "set_profile_silence", Target: "notifications:work:on"})
	if err != nil || update == nil {
		t.Fatalf("enable notifications = %+v %+v %v, want one update", next, update, err)
	}
	if update.Kind != menuKindSilence || update.ProfileName != "work" || update.Silent {
		t.Fatalf("enable notifications update = %+v, want absolute silence off for work", update)
	}
	if next.Screen != "profile_settings" || next.Draft.TargetProfile != "work" {
		t.Fatalf("enable notifications state = %+v, want profile settings bound to work", next)
	}

	for _, button := range []MenuButton{
		{Action: "set_profile_silence", Target: "notifications:work:off"},
		{Action: "set_profile_silence", Target: "notifications:home:on"},
	} {
		if _, update, err := menuReduce(view, state, button); err != nil || update != nil {
			t.Fatalf("no-op %+v = %+v %v, want no update", button, update, err)
		}
	}
	for _, button := range []MenuButton{
		{Action: "set_profile_silence", Target: "notifications:family:on"},
		{Action: "set_profile_silence", Target: "notifications:office:off"},
	} {
		if _, update, err := menuReduce(view, state, button); !errors.Is(err, ErrCallbackRejected) || update != nil {
			t.Fatalf("invalid %+v = %+v %v, want rejection", button, update, err)
		}
	}
}

// TestMenuProfileSettingsFailedSaveKeepsPriorStateAndOneNotice proves a failed
// settings save leaves the committed notification state in place, performs no
// menu transition or edit, and sends exactly one persistence notice.
func TestMenuProfileSettingsFailedSaveKeepsPriorStateAndOneNotice(t *testing.T) {
	handler, store, transport, profiles := newFailureMenuHandler(t, nil, nil)
	profiles.view = profileSettingsView()
	store.menu.State = profileSettingsState("work")
	store.button = MenuButton{Action: "set_profile_silence", Target: "notifications:work:on"}
	profiles.applyErr = errors.New("write failed")

	if err := handler.Handle(context.Background(), failureMenuUpdate(21)); err == nil {
		t.Fatal("expected the failed save to be returned for retry")
	}
	if store.advanceCalls != 0 || transport.editCalls != 0 {
		t.Fatalf("advances = %d edits = %d, want no menu transition for a failed save", store.advanceCalls, transport.editCalls)
	}
	if transport.sendCalls != 1 || transport.sendTexts[0] != MenuPersistenceNoticeText {
		t.Fatalf("notices = %v, want one persistence notice", transport.sendTexts)
	}
	if profiles.applies != 1 {
		t.Fatalf("applies = %d, want exactly one attempted save", profiles.applies)
	}
}

// TestMenuProfileSettingsStaleSlotFallsBackToList proves a persisted settings
// screen without a configured target no longer renders a stale profile.
func TestMenuProfileSettingsStaleSlotFallsBackToList(t *testing.T) {
	view := profileSettingsView()
	if got := normalizeMenuState(view, profileSettingsState("family")); got.Screen != "profiles" {
		t.Fatalf("unconfigured settings screen = %+v, want profiles list", got)
	}
	if got := normalizeMenuState(view, profileSettingsState("")); got.Screen != "profiles" {
		t.Fatalf("unbound settings screen = %+v, want profiles list", got)
	}
}
