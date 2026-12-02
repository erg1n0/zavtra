package telegram

import (
	"context"
	"database/sql"
	"log/slog"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/identity"
)

// This file covers change task 3.4: `/config` is the member-shared settings
// surface and never opens profile scope setup, while `/start` keeps onboarding.

// configEntryStore records the full bound button set so the config entry can be
// checked for absent scope controls instead of only the first button.
type configEntryStore struct {
	*openFakeMenuStore
	buttons []MenuButton
}

func (s *configEntryStore) Bind(ctx context.Context, tx *sql.Tx, menu MenuEntry, messageID int64, buttons []MenuButton, now time.Time) ([]string, error) {
	s.buttons = append([]MenuButton{}, buttons...)
	return s.openFakeMenuStore.Bind(ctx, tx, menu, messageID, buttons, now)
}

func newConfigEntryHandler(t *testing.T, view ProfileView) (*MenuHandler, *configEntryStore, *fakeMenuTransport) {
	t.Helper()
	events := []string{}
	store := &configEntryStore{openFakeMenuStore: &openFakeMenuStore{fakeMenuStore: newFakeMenuStore(&events)}}
	profiles := newFakeMenuProfiles()
	profiles.view = view
	transport := &fakeMenuTransport{events: &events}
	handler, err := NewMenuHandler(MenuHandlerOptions{
		Profiles:  profiles,
		Menus:     store,
		Transport: transport,
		Clock:     clock.NewFakeClock(fixedNow),
		Logger:    slog.New(slog.DiscardHandler),
		Timeout:   5 * time.Second,
	})
	if err != nil {
		t.Fatalf("new menu handler: %v", err)
	}
	return handler, store, transport
}

// incompleteProfileView is a member whose Home slot is not configured yet but
// whose catalog and an active Work profile exist.
func incompleteProfileView() ProfileView {
	return ProfileView{
		Step:       "choose_region",
		Configured: false,
		Profiles:   []MenuProfile{{Name: "work", Configured: true}},
		Slots:      []MenuProfile{{Name: "home"}, {Name: "work", Configured: true}},
		Regions:    []Option{{ID: "dnipro", Name: "Дніпро"}},
		Operators:  []Option{{ID: "dnem", Name: "ДТЕК"}},
		Queues:     []Option{{ID: "1.1", Name: "Черга 1.1"}},
	}
}

func hasScopeControl(buttons []MenuButton) bool {
	for _, button := range buttons {
		switch button.Action {
		case "set_region", "set_operator", "set_queue", "select_profile", "add_profile":
			return true
		}
	}
	return false
}

// TestMenuOpenConfigUsesSharedSettingsForIncompleteProfile proves `/config`
// opens the member-shared settings root even when the active slot is
// incomplete, offers no profile scope control, and points scope changes at
// `/profiles`.
func TestMenuOpenConfigUsesSharedSettingsForIncompleteProfile(t *testing.T) {
	handler, store, transport := newConfigEntryHandler(t, incompleteProfileView())

	if err := handler.Open(context.Background(), identity.UserID(failureUserID), identity.ChatID(failureChatID), MenuOpenConfig); err != nil {
		t.Fatalf("open config: %v", err)
	}
	if got := store.menu.State.Screen; got != "settings_root" {
		t.Fatalf("config entry screen = %q, want %q", got, "settings_root")
	}
	if len(transport.sendTexts) != 1 {
		t.Fatalf("config sends = %d, want 1", len(transport.sendTexts))
	}
	text := transport.sendTexts[0]
	for _, want := range []string{"Спільні налаштування для всіх профілів", "/profiles"} {
		if !strings.Contains(text, want) {
			t.Fatalf("config text %q does not contain %q", text, want)
		}
	}
	for _, notWant := range []string{"Виберіть регіон", "Виберіть оператора", "Виберіть чергу"} {
		if strings.Contains(text, notWant) {
			t.Fatalf("config text %q exposes scope setup %q", text, notWant)
		}
	}
	if hasScopeControl(store.buttons) {
		t.Fatalf("config buttons %+v expose a profile scope control", store.buttons)
	}
	if hasScopeControl(menuButtons(incompleteProfileView(), store.menu.State)) {
		t.Fatalf("config state %q renders a profile scope control", store.menu.State.Screen)
	}
	if len(store.buttons) == 0 || store.buttons[0].Action != "navigate" || store.buttons[0].Target != "screen:alerts" {
		t.Fatalf("config first button = %+v, want shared alerts navigation", store.buttons)
	}
}

// TestMenuOpenStartKeepsOnboarding proves `/start` still renders the entry
// onboarding step for an incomplete profile instead of the shared settings.
func TestMenuOpenStartKeepsOnboarding(t *testing.T) {
	handler, store, transport := newConfigEntryHandler(t, incompleteProfileView())

	if err := handler.Open(context.Background(), identity.UserID(failureUserID), identity.ChatID(failureChatID), MenuOpenStart); err != nil {
		t.Fatalf("open start: %v", err)
	}
	if got := store.menu.State.Screen; got != "setup_region" {
		t.Fatalf("start entry screen = %q, want %q", got, "setup_region")
	}
	text := transport.sendTexts[0]
	for _, want := range []string{"<b>Розклад відключень</b>", "Виберіть регіон"} {
		if !strings.Contains(text, want) {
			t.Fatalf("start text %q does not contain %q", text, want)
		}
	}
	foundRegion := false
	for _, button := range store.buttons {
		if button.Action == "set_region" {
			foundRegion = true
		}
	}
	if !foundRegion {
		t.Fatalf("start buttons %+v have no region setup control", store.buttons)
	}
}
