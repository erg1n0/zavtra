package telegram

import (
	"context"
	"database/sql"
	"strings"
	"testing"

	"energy-mk/internal/clock"
	"energy-mk/internal/identity"
)

// These tests cover the /profiles hand-off into one fixed slot: the screen that
// opens right after a selection must render the selected slot's own scope, and a
// free slot must not inherit the Home scope of the menu that was on screen
// before the selection. The slot view is read through the transaction-bound
// profile service so the render matches the menu revision committed with it.

// scopedMenuViews supplies one menu view per fixed-slot target and records how
// the handler reads them, including reads made through WithTx.
type scopedMenuViews struct {
	views   map[string]MenuView
	reads   []string
	txReads []string
}

func (p *scopedMenuViews) View(ctx context.Context, userID identity.UserID) (ProfileView, error) {
	view, err := p.MenuViewFor(ctx, userID, "")
	if err != nil {
		return ProfileView{}, err
	}
	return view.ProfileView(), nil
}

func (p *scopedMenuViews) MenuViewFor(_ context.Context, _ identity.UserID, target string) (MenuView, error) {
	p.reads = append(p.reads, target)
	view, ok := p.views[target]
	if !ok {
		return MenuView{}, errMenuUnavailable
	}
	return view, nil
}

func (p *scopedMenuViews) WithTx(*sql.Tx) MenuProfiles {
	return &scopedTxMenuViews{parent: p}
}

func (p *scopedMenuViews) ApplyInteractive(context.Context, identity.UserID, MenuUpdate) (ProfileView, error) {
	return ProfileView{}, errMenuUnavailable
}

func (p *scopedMenuViews) RequestDeletion(context.Context, identity.UserID) (DeletionStatus, error) {
	return DeletionStatus{}, errMenuUnavailable
}

// scopedTxMenuViews is the transaction-bound slice of the same fake. Only the
// reads made here are visible to the caller's transaction.
type scopedTxMenuViews struct {
	parent *scopedMenuViews
}

func (t *scopedTxMenuViews) View(ctx context.Context, userID identity.UserID) (ProfileView, error) {
	view, err := t.MenuViewFor(ctx, userID, "")
	if err != nil {
		return ProfileView{}, err
	}
	return view.ProfileView(), nil
}

func (t *scopedTxMenuViews) MenuViewFor(ctx context.Context, userID identity.UserID, target string) (MenuView, error) {
	t.parent.txReads = append(t.parent.txReads, target)
	return t.parent.MenuViewFor(ctx, userID, target)
}

func (t *scopedTxMenuViews) WithTx(*sql.Tx) MenuProfiles { return t }

func (t *scopedTxMenuViews) ApplyInteractive(context.Context, identity.UserID, MenuUpdate) (ProfileView, error) {
	return ProfileView{}, errMenuUnavailable
}

func (t *scopedTxMenuViews) RequestDeletion(context.Context, identity.UserID) (DeletionStatus, error) {
	return DeletionStatus{}, errMenuUnavailable
}

// scopedMenuTransport records the text and keyboard of every menu edit.
type scopedMenuTransport struct {
	edited  []string
	markups []*InlineKeyboardMarkup
	answers []string
	sent    []string
}

func (f *scopedMenuTransport) AnswerCallbackQuery(_ context.Context, _ string, text string) error {
	f.answers = append(f.answers, text)
	return nil
}

func (f *scopedMenuTransport) EditMessageText(_ context.Context, _ identity.ChatID, _ int64, text string, markup *InlineKeyboardMarkup) error {
	f.edited = append(f.edited, text)
	f.markups = append(f.markups, markup)
	return nil
}

func (f *scopedMenuTransport) EditMessageReplyMarkup(_ context.Context, _ identity.ChatID, _ int64, markup *InlineKeyboardMarkup) error {
	f.edited = append(f.edited, "")
	f.markups = append(f.markups, markup)
	return nil
}

func (f *scopedMenuTransport) SendMessageResult(_ context.Context, _ identity.ChatID, text string) (Message, error) {
	f.sent = append(f.sent, text)
	return Message{MessageID: 501, Chat: Chat{ID: failureChatID, Type: "private"}}, nil
}

func (f *scopedMenuTransport) SendMessage(_ context.Context, _ identity.ChatID, text string) error {
	f.sent = append(f.sent, text)
	return nil
}

func scopedSlotCatalog() []Option {
	return []Option{{ID: "dnipro", Name: "Дніпро"}, {ID: "kyiv", Name: "Київ"}}
}

func scopedProfileViews() map[string]MenuView {
	slots := []MenuProfile{
		{Name: "home", Configured: true, Region: "dnipro", Operator: "dnem", Queue: "1.1",
			RegionName: "Дніпро", OperatorName: "ДТЕК", QueueName: "Черга 1.1"},
		{Name: "work", Configured: true, Region: "kyiv", Operator: "dnem", Queue: "2.2",
			RegionName: "Київ", OperatorName: "ДТЕК", QueueName: "Черга 2.2"},
		{Name: "family"},
	}
	return map[string]MenuView{
		"": {
			Step: "complete", Configured: true,
			Region: "dnipro", Operator: "dnem", Queue: "1.1", LeadMinutes: 15,
			Regions:   scopedSlotCatalog(),
			Operators: []Option{{ID: "dnem", Name: "ДТЕК"}},
			Queues:    []Option{{ID: "1.1", Name: "Черга 1.1"}, {ID: "2.2", Name: "Черга 2.2"}},
			Profiles:  []MenuProfile{{Name: "home"}, {Name: "work"}},
			Slots:     slots,
		},
		"work": {
			Step: "complete", Configured: true,
			Region: "kyiv", Operator: "dnem", Queue: "2.2", LeadMinutes: 15,
			Regions:   scopedSlotCatalog(),
			Operators: []Option{{ID: "dnem", Name: "ДТЕК"}},
			Queues:    []Option{{ID: "1.1", Name: "Черга 1.1"}, {ID: "2.2", Name: "Черга 2.2"}},
			Profiles:  []MenuProfile{{Name: "home"}, {Name: "work"}},
			Slots:     slots,
		},
		"family": {
			Step:      "new",
			Regions:   scopedSlotCatalog(),
			Operators: []Option{{ID: "dnem", Name: "ДТЕК"}},
			Queues:    []Option{{ID: "1.1", Name: "Черга 1.1"}, {ID: "2.2", Name: "Черга 2.2"}},
			Profiles:  []MenuProfile{{Name: "home"}, {Name: "work"}},
			Slots:     slots,
		},
	}
}

func newScopedMenuHandler(t *testing.T, button MenuButton, views map[string]MenuView) (*MenuHandler, *fakeMenuStore, *scopedMenuTransport, *scopedMenuViews) {
	t.Helper()
	store := newFakeMenuStore(new([]string))
	store.menu.State = MenuState{Screen: "profiles"}
	store.button = button
	transport := &scopedMenuTransport{}
	profiles := &scopedMenuViews{views: views}
	handler, err := NewMenuHandler(MenuHandlerOptions{
		Profiles:  profiles,
		Menus:     store,
		Transport: transport,
		Clock:     clock.NewFakeClock(fixedNow),
	})
	if err != nil {
		t.Fatalf("new menu handler: %v", err)
	}
	return handler, store, transport, profiles
}

// TestMenuSelectProfileRendersSelectedSlotScope proves that choosing a
// configured slot opens its profile settings with that slot's own scope
// instead of the Home scope of the list screen that was on display. The slot
// view is read through the menu transaction, so the edit and the revision
// rotation commit together.
func TestMenuSelectProfileRendersSelectedSlotScope(t *testing.T) {
	handler, store, transport, profiles := newScopedMenuHandler(t,
		MenuButton{Action: "select_profile", Target: "profile:work"}, scopedProfileViews())

	if err := handler.Handle(context.Background(), failureMenuUpdate(21)); err != nil {
		t.Fatalf("handle: %v", err)
	}
	if len(transport.edited) != 1 {
		t.Fatalf("edits = %q, want exactly one rendered screen", transport.edited)
	}
	text := transport.edited[0]
	if !strings.Contains(text, "Профіль: Work") || !strings.Contains(text, "Київ") {
		t.Fatalf("selected Work screen = %q, want the Work profile and region", text)
	}
	if strings.Contains(text, "Дніпро") {
		t.Fatalf("selected Work screen = %q, must not render the Home region", text)
	}
	if transport.markups[0] == nil || len(transport.markups[0].InlineKeyboard) == 0 {
		t.Fatalf("selected Work screen lost its region keyboard: %+v", transport.markups[0])
	}
	if store.advanceCalls != 1 || store.menu.Revision != 2 {
		t.Fatalf("advances = %d revision = %d, want one revision rotation", store.advanceCalls, store.menu.Revision)
	}
	if store.lastState.Screen != "profile_settings" || store.lastState.Draft.TargetProfile != "work" {
		t.Fatalf("persisted state = %+v, want profile_settings bound to work", store.lastState)
	}
	if len(profiles.txReads) != 1 || profiles.txReads[0] != "work" {
		t.Fatalf("transaction slot reads = %v, want the selected slot read once inside the menu transaction", profiles.txReads)
	}
}

// TestMenuFreeSlotRendersNoHomeScope proves that adding a free slot opens its
// own empty scope instead of repeating the Home scope shown on the list screen.
func TestMenuFreeSlotRendersNoHomeScope(t *testing.T) {
	handler, store, transport, profiles := newScopedMenuHandler(t,
		MenuButton{Action: "add_profile", Target: "add:family"}, scopedProfileViews())

	if err := handler.Handle(context.Background(), failureMenuUpdate(22)); err != nil {
		t.Fatalf("handle: %v", err)
	}
	if len(transport.edited) != 1 {
		t.Fatalf("edits = %q, want exactly one rendered screen", transport.edited)
	}
	text := transport.edited[0]
	if strings.Contains(text, "Поточний:") || strings.Contains(text, "Дніпро") {
		t.Fatalf("free slot screen = %q, must not render the Home scope", text)
	}
	if !strings.Contains(text, "Виберіть регіон кнопками нижче.") {
		t.Fatalf("free slot screen = %q, want the region step copy", text)
	}
	if store.advanceCalls != 1 || store.menu.Revision != 2 {
		t.Fatalf("advances = %d revision = %d, want one revision rotation", store.advanceCalls, store.menu.Revision)
	}
	if store.lastState.Screen != "setup_region" || store.lastState.Draft.TargetProfile != "family" {
		t.Fatalf("persisted state = %+v, want setup_region bound to family", store.lastState)
	}
	if len(profiles.txReads) != 1 || profiles.txReads[0] != "family" {
		t.Fatalf("transaction slot reads = %v, want the selected slot read once inside the menu transaction", profiles.txReads)
	}
}
