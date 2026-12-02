package telegram

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/identity"
)

// This file covers change task 3.7: opening a menu and a committed settings
// write expire only menus of the same screen group, and two concurrent presses
// on one menu revision produce exactly one acknowledgement per press with the
// revision loser answered as expired.

// scopedTransport hands out increasing message ids and records the attached
// keyboards and answers so the tests press the handles the repository issued.
type scopedTransport struct {
	mu sync.Mutex

	sent      int
	presses   int
	answers   []string
	answerIDs []string
	edits     []scopedEdit
	editErr   error
}

type scopedEdit struct {
	messageID int64
	markup    *InlineKeyboardMarkup
}

func (t *scopedTransport) AnswerCallbackQuery(_ context.Context, callbackID, text string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.answers = append(t.answers, text)
	t.answerIDs = append(t.answerIDs, callbackID)
	return nil
}

func (t *scopedTransport) record(messageID int64, markup *InlineKeyboardMarkup) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.edits = append(t.edits, scopedEdit{messageID: messageID, markup: markup})
	return t.editErr
}

func (t *scopedTransport) EditMessageText(_ context.Context, _ identity.ChatID, messageID int64, _ string, markup *InlineKeyboardMarkup) error {
	return t.record(messageID, markup)
}

func (t *scopedTransport) EditMessageReplyMarkup(_ context.Context, _ identity.ChatID, messageID int64, markup *InlineKeyboardMarkup) error {
	return t.record(messageID, markup)
}

func (t *scopedTransport) SendMessageResult(_ context.Context, _ identity.ChatID, _ string) (Message, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.sent++
	return Message{MessageID: 500 + int64(t.sent), Chat: Chat{ID: replayChatID, Type: "private"}}, nil
}

func (t *scopedTransport) SendMessage(context.Context, identity.ChatID, string) error { return nil }

// button returns the newest keyboard button with the given label on the
// message, so a press always uses the handle issued by the current revision.
func (t *scopedTransport) button(tb *testing.T, messageID int64, label string) InlineKeyboardButton {
	tb.Helper()
	t.mu.Lock()
	defer t.mu.Unlock()
	for i := len(t.edits) - 1; i >= 0; i-- {
		edit := t.edits[i]
		if edit.messageID != messageID || edit.markup == nil {
			continue
		}
		for _, row := range edit.markup.InlineKeyboard {
			for _, button := range row {
				if button.Text == label {
					return button
				}
			}
		}
	}
	tb.Fatalf("message %d has no %q button", messageID, label)
	return InlineKeyboardButton{}
}

func (t *scopedTransport) press(tb *testing.T, messageID int64, label string) Update {
	tb.Helper()
	button := t.button(tb, messageID, label)
	t.mu.Lock()
	t.presses++
	id := t.presses
	t.mu.Unlock()
	return Update{UpdateID: int64(1000 + id), CallbackQuery: &CallbackQuery{
		ID:   fmt.Sprintf("callback-%d", id),
		From: &User{ID: replayUserID, FirstName: "Оксана"},
		Message: &Message{MessageID: messageID,
			Chat: Chat{ID: replayChatID, Type: "private"}, Date: 1_700_000_000},
		Data: button.CallbackData,
	}}
}

func (t *scopedTransport) answerCount() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.answers)
}

func newIsolationMenuHandler(t *testing.T, menus MenuStore, transport MenuTransport, profiles MenuProfiles) *MenuHandler {
	t.Helper()
	handler, err := NewMenuHandler(MenuHandlerOptions{
		Profiles: profiles, Menus: menus, Transport: transport,
		Clock: clock.NewFakeClock(fixedNow), Timeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("new menu handler: %v", err)
	}
	return handler
}

// scopedProfileView is a complete Home with a configured Work slot, so the
// profile list can bind a Work scope menu and the shared settings still render.
func scopedProfileView() ProfileView {
	return ProfileView{
		Step: "complete", Configured: true,
		Region: "dnipro", Operator: "dnem", Queue: "1.1",
		LeadMinutes: 15,
		Alerts: AlertToggles{PreWarning: true, Start: true, Change: true, Cancellation: true,
			Restoration: true, TomorrowPublication: true, TomorrowRevision: true},
		Regions:   []Option{{ID: "dnipro", Name: "Дніпро"}},
		Operators: []Option{{ID: "dnem", Name: "ДТЕК"}},
		Queues:    []Option{{ID: "1.1", Name: "Черга 1.1"}},
		Profiles:  []MenuProfile{{Name: "home", Configured: true}, {Name: "work", Configured: true}},
		Slots:     []MenuProfile{{Name: "home", Configured: true}, {Name: "work", Configured: true}, {Name: "family"}},
	}
}

func resolveMenuHandle(repo *MenuRepository, handle string, messageID int64) error {
	_, _, err := repo.Resolve(context.Background(), nil, handle, MenuBinding{
		UserID: replayUserID, ChatID: replayChatID, MessageID: messageID,
		Private: true, Accessible: true,
	}, fixedNow)
	return err
}

// TestMenuOpenAndSharedWriteKeepProfileScopeMenu proves the scoped opening and
// write behaviour end to end through the handler and the real repository: a
// Work scope menu stays actionable when /config opens and when a shared
// settings write commits, while a repeated /config still replaces the previous
// shared menu.
func TestMenuOpenAndSharedWriteKeepProfileScopeMenu(t *testing.T) {
	ctx := context.Background()
	db := replayDB(t)
	repo := NewMenuRepository(db)
	transport := &scopedTransport{}
	profiles := newFakeMenuProfiles()
	profiles.view = scopedProfileView()
	handler := newIsolationMenuHandler(t, repo, transport, profiles)
	userID, chatID := identity.UserID(replayUserID), identity.ChatID(replayChatID)

	// /profiles opens the profile list, and pressing Work turns that same
	// message into a Work-bound scope menu.
	if err := handler.Open(ctx, userID, chatID, MenuOpenProfiles); err != nil {
		t.Fatalf("open profiles: %v", err)
	}
	profilesMessage := int64(501)
	before := transport.answerCount()
	if err := handler.Handle(ctx, transport.press(t, profilesMessage, "🔔 Work")); err != nil {
		t.Fatalf("select work: %v", err)
	}
	if got := transport.answerCount() - before; got != 1 {
		t.Fatalf("select work answers = %d, want exactly one", got)
	}
	workHandle := transport.button(t, profilesMessage, "Регіон і черга").CallbackData
	if err := resolveMenuHandle(repo, workHandle, profilesMessage); err != nil {
		t.Fatalf("work menu handle = %v, want it valid after the selection", err)
	}

	// /config opens the member-shared settings in a second message and leaves
	// the Work scope menu actionable.
	if err := handler.Open(ctx, userID, chatID, MenuOpenConfig); err != nil {
		t.Fatalf("open config: %v", err)
	}
	configMessage := int64(502)
	if err := resolveMenuHandle(repo, workHandle, profilesMessage); err != nil {
		t.Fatalf("config open expired the Work menu: %v", err)
	}

	// A shared settings write from /config expires only shared menus.
	if err := handler.Handle(ctx, transport.press(t, configMessage, "Сповіщення")); err != nil {
		t.Fatalf("open alerts: %v", err)
	}
	before = transport.answerCount()
	if err := handler.Handle(ctx, transport.press(t, configMessage, "Усі: вимк")); err != nil {
		t.Fatalf("toggle all alerts: %v", err)
	}
	if got := transport.answerCount() - before; got != 1 {
		t.Fatalf("shared write answers = %d, want exactly one", got)
	}
	if err := resolveMenuHandle(repo, workHandle, profilesMessage); err != nil {
		t.Fatalf("shared write expired the Work menu: %v", err)
	}
	configHandle := transport.button(t, configMessage, "Назад").CallbackData
	if err := resolveMenuHandle(repo, configHandle, configMessage); err != nil {
		t.Fatalf("acting shared menu = %v, want its revision kept", err)
	}

	// /silence opens the silence screen and leaves the shared menu valid.
	if err := handler.Open(ctx, userID, chatID, MenuOpenSilence); err != nil {
		t.Fatalf("open silence: %v", err)
	}
	if err := resolveMenuHandle(repo, configHandle, configMessage); err != nil {
		t.Fatalf("silence open expired the shared menu: %v", err)
	}

	// Opening /config again still replaces the previous shared menu.
	if err := handler.Open(ctx, userID, chatID, MenuOpenConfig); err != nil {
		t.Fatalf("reopen config: %v", err)
	}
	if err := resolveMenuHandle(repo, configHandle, configMessage); !errors.Is(err, ErrMenuExpired) {
		t.Fatalf("previous shared menu = %v, want expired after a new /config", err)
	}
	if err := resolveMenuHandle(repo, workHandle, profilesMessage); err != nil {
		t.Fatalf("config reopen expired the Work menu: %v", err)
	}
}


// blockingApplyProfiles pauses the first setting change on a channel so the
// tests can observe the state of the press while the member guard is held.
type blockingApplyProfiles struct {
	*fakeMenuProfiles
	transport   *scopedTransport
	entered     chan struct{}
	release     chan struct{}
	once        sync.Once
	acksAtApply atomic.Int64
}

func (p *blockingApplyProfiles) WithTx(*sql.Tx) MenuProfiles { return p }

func (p *blockingApplyProfiles) ApplyInteractive(ctx context.Context, userID identity.UserID, change MenuUpdate) (ProfileView, error) {
	p.acksAtApply.Store(int64(p.transport.answerCount()))
	p.once.Do(func() { close(p.entered) })
	<-p.release
	return p.fakeMenuProfiles.ApplyInteractive(ctx, userID, change)
}

// TestMenuMemberGuardAcksWinnerBeforeCommitAndSerializesLoser proves the member
// operation guard makes the final resolve authoritative: the winner is
// acknowledged after validation and before its setting change commits, and a
// press that arrives while the winner holds the guard is answered as expired
// after the guarded commit without a second advance.
func TestMenuMemberGuardAcksWinnerBeforeCommitAndSerializesLoser(t *testing.T) {
	ctx := context.Background()
	db := replayDB(t)
	repo := NewMenuRepository(db)
	button := MenuButton{Action: "set_lead", Target: "minutes:30"}
	var handle string
	if err := repo.Transact(ctx, func(tx *sql.Tx) error {
		created, err := repo.CreatePending(ctx, tx, replayUserID, replayChatID, MenuState{Screen: "lead"}, fixedNow)
		if err != nil {
			return err
		}
		data, err := repo.Bind(ctx, tx, created, 601, []MenuButton{button}, fixedNow)
		if err != nil {
			return err
		}
		handle = data[0]
		return nil
	}); err != nil {
		t.Fatalf("seed menu: %v", err)
	}

	transport := &scopedTransport{}
	profiles := &blockingApplyProfiles{
		fakeMenuProfiles: newFakeMenuProfiles(), transport: transport,
		entered: make(chan struct{}), release: make(chan struct{}),
	}
	handler := newIsolationMenuHandler(t, repo, transport, profiles)
	press := func(updateID int64, callbackID string) Update {
		return Update{UpdateID: updateID, CallbackQuery: &CallbackQuery{
			ID:   callbackID,
			From: &User{ID: replayUserID, FirstName: "Оксана"},
			Message: &Message{MessageID: 601,
				Chat: Chat{ID: replayChatID, Type: "private"}, Date: 1_700_000_000},
			Data: handle,
		}}
	}

	results := make(chan error, 2)
	go func() { results <- handler.Handle(ctx, press(700, "race-0")) }()
	select {
	case <-profiles.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("winner never reached the setting change")
	}
	if got := transport.answerCount(); got != 1 {
		t.Fatalf("acknowledgements before the setting change = %d, want exactly one", got)
	}
	go func() { results <- handler.Handle(ctx, press(701, "race-1")) }()
	close(profiles.release)
	for range 2 {
		select {
		case err := <-results:
			if err != nil {
				t.Fatalf("concurrent handle = %v, want a lost revision to be answered, not retried", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("concurrent presses did not finish")
		}
	}
	if got := profiles.acksAtApply.Load(); got != 1 {
		t.Fatalf("acknowledgements observed at the setting change = %d, want the press answered first", got)
	}

	transport.mu.Lock()
	answers := append([]string{}, transport.answers...)
	answerIDs := append([]string{}, transport.answerIDs...)
	edits := len(transport.edits)
	transport.mu.Unlock()
	if len(answers) != 2 || edits != 1 {
		t.Fatalf("answers=%d edits=%d, want one acknowledgement per press and one applied edit", len(answers), edits)
	}
	var applied, expired int
	seen := map[string]int{}
	for i, text := range answers {
		seen[answerIDs[i]]++
		switch text {
		case "":
			applied++
		case MenuExpiredText:
			expired++
		default:
			t.Fatalf("answer text = %q, want empty for the winner and the expired notice for the loser", text)
		}
	}
	if applied != 1 || expired != 1 {
		t.Fatalf("applied answers=%d expired answers=%d, want exactly one of each", applied, expired)
	}
	if seen["race-0"] != 1 || seen["race-1"] != 1 {
		t.Fatalf("acknowledgements per press = %#v, want exactly one per callback", seen)
	}
	var revision int64
	if err := db.QueryRow(`SELECT revision FROM telegram_menus WHERE message_id=601`).Scan(&revision); err != nil {
		t.Fatalf("read revision: %v", err)
	}
	if revision != 2 {
		t.Fatalf("revision = %d, want exactly one advance", revision)
	}
}

// staleSnapshotMenuStore hands the handler one pre-race revision captured
// before a competing press committed, then delegates every later resolve —
// including the no-op revision recheck — to the live repository.
type staleSnapshotMenuStore struct {
	*MenuRepository
	menu      MenuEntry
	button    MenuButton
	snapshots int
}

func (s *staleSnapshotMenuStore) Resolve(ctx context.Context, tx *sql.Tx, data string, binding MenuBinding, now time.Time) (MenuEntry, MenuButton, error) {
	if tx == nil && s.snapshots == 0 {
		s.snapshots++
		return s.menu, s.button, nil
	}
	return s.MenuRepository.Resolve(ctx, tx, data, binding, now)
}

// TestMenuNoOpAfterLostRevisionAnswersExpired proves the no-op toast is not a
// back door around the revision guard: when a competing press committed
// between this callback's resolve and its state read, the same action now
// renders unchanged, yet this callback's revision is gone. It must be
// answered as expired and must not answer the "already current" toast, edit,
// or write.
func TestMenuNoOpAfterLostRevisionAnswersExpired(t *testing.T) {
	ctx := context.Background()
	db := replayDB(t)
	repo := NewMenuRepository(db)
	button := MenuButton{Action: "set_lead", Target: "minutes:30"}
	var handle string
	if err := repo.Transact(ctx, func(tx *sql.Tx) error {
		created, err := repo.CreatePending(ctx, tx, replayUserID, replayChatID, MenuState{Screen: "lead"}, fixedNow)
		if err != nil {
			return err
		}
		data, err := repo.Bind(ctx, tx, created, 601, []MenuButton{button}, fixedNow)
		if err != nil {
			return err
		}
		handle = data[0]
		return nil
	}); err != nil {
		t.Fatalf("seed menu: %v", err)
	}
	stale, staleButton, err := repo.Resolve(ctx, nil, handle, MenuBinding{
		UserID: replayUserID, ChatID: replayChatID, MessageID: 601, Private: true, Accessible: true,
	}, fixedNow)
	if err != nil {
		t.Fatalf("capture pre-race revision: %v", err)
	}
	// A competing press commits the same absolute choice at the same revision
	// this callback is holding, replacing the handle before this callback
	// reads the current state.
	if err := repo.Transact(ctx, func(tx *sql.Tx) error {
		_, err := repo.Advance(ctx, tx, stale, stale.State, []MenuButton{button}, fixedNow)
		return err
	}); err != nil {
		t.Fatalf("advance winning press: %v", err)
	}

	menus := &staleSnapshotMenuStore{MenuRepository: repo, menu: stale, button: staleButton}
	transport := &scopedTransport{}
	profiles := newFakeMenuProfiles()
	profiles.view.LeadMinutes = 30
	handler := newIsolationMenuHandler(t, menus, transport, profiles)

	if err := handler.Handle(ctx, Update{UpdateID: 700, CallbackQuery: &CallbackQuery{
		ID:   "race-lost",
		From: &User{ID: replayUserID, FirstName: "Оксана"},
		Message: &Message{MessageID: 601,
			Chat: Chat{ID: replayChatID, Type: "private"}, Date: 1_700_000_000},
		Data: handle,
	}}); err != nil {
		t.Fatalf("lost-revision no-op handle: %v", err)
	}

	transport.mu.Lock()
	answers := append([]string{}, transport.answers...)
	edits := len(transport.edits)
	transport.mu.Unlock()
	if len(answers) != 1 || answers[0] != MenuExpiredText {
		t.Fatalf("answers = %q, want exactly one expired-menu answer", answers)
	}
	if edits != 0 {
		t.Fatalf("edits = %d, want none for a lost revision", edits)
	}
	var revision int64
	if err := db.QueryRow(`SELECT revision FROM telegram_menus WHERE message_id=601`).Scan(&revision); err != nil {
		t.Fatalf("read revision: %v", err)
	}
	if revision != 2 {
		t.Fatalf("revision = %d, want the winner's single advance", revision)
	}
}
