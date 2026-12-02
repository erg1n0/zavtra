package telegram

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/clock"
	"energy-mk/internal/identity"
)

// These tests cover change tasks 5.1 (failure injection), 5.2 (stale flows),
// and 5.3 (logging). They exercise the callback application contract:
//
//	MenuHandlerOptions{Profiles, Menus, Transport, Clock, Logger, Timeout}
//	NewMenuHandler(...).Handle(ctx, Update)
//
// A fake store models one bound revision with one pressable handle, so handle
// replacement after Advance() is observable exactly as the repository does it.

var fixedNow = time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)

const (
	failureHandle   = "v1:AAAAAAAAAAAAAAAA"
	rotatedHandle   = "v1:BBBBBBBBBBBBBBBB"
	failureChatID   = int64(42)
	failureUserID   = int64(42)
	failureMessage  = int64(77)
	failureCallback = "cb-1"
	failureToken    = "secret-token"
)

func failureMenuUpdate(updateID int64) Update {
	return Update{
		UpdateID: updateID,
		CallbackQuery: &CallbackQuery{
			ID:   failureCallback,
			From: &User{ID: failureUserID, FirstName: "Оксана", Username: "olena_k"},
			Message: &Message{
				MessageID: failureMessage,
				Chat:      Chat{ID: failureChatID, Type: "private"},
				Date:      1_700_000_000,
			},
			Data: failureHandle,
		},
	}
}

type fakeMenuStore struct {
	mu sync.Mutex

	data   string
	menu   MenuEntry
	button MenuButton

	resolveErr, advanceErr, expireErr, removeErr, transactErr error
	createErr, bindErr                                        error
	unbound                                                   bool

	resolveCalls, advanceCalls, expireCalls, removeCalls, transactCalls int
	createCalls, bindCalls                                              int
	lastState                                                           MenuState
	lastButtons                                                         []MenuButton
	events                                                              *[]string
}

func newFakeMenuStore(events *[]string) *fakeMenuStore {
	return &fakeMenuStore{
		data:   failureHandle,
		events: events,
		menu: MenuEntry{
			Token:     "menu-token",
			UserID:    failureUserID,
			ChatID:    failureChatID,
			MessageID: failureMessage,
			State:     MenuState{Screen: "lead"},
			Revision:  1,
			ExpiresAt: fixedNow.Add(time.Hour),
		},
		button: MenuButton{Action: "set_lead", Target: "minutes:30"},
	}
}

func (s *fakeMenuStore) note(event string) {
	if s.events != nil {
		*s.events = append(*s.events, event)
	}
}

func (s *fakeMenuStore) Transact(ctx context.Context, fn func(*sql.Tx) error) error {
	s.mu.Lock()
	s.transactCalls++
	s.note("transaction")
	err := s.transactErr
	s.mu.Unlock()
	if err != nil {
		return err
	}
	return fn(nil)
}

func (s *fakeMenuStore) Resolve(_ context.Context, _ *sql.Tx, data string, binding MenuBinding, now time.Time) (MenuEntry, MenuButton, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.resolveCalls++
	if s.resolveErr != nil {
		return MenuEntry{}, MenuButton{}, s.resolveErr
	}
	if !binding.Private || !binding.Accessible {
		return MenuEntry{}, MenuButton{}, ErrCallbackRejected
	}
	if s.unbound {
		return MenuEntry{}, MenuButton{}, ErrMenuUnbound
	}
	if data != s.data || now.After(s.menu.ExpiresAt) {
		return MenuEntry{}, MenuButton{}, ErrMenuExpired
	}
	if binding.UserID != s.menu.UserID || binding.ChatID != s.menu.ChatID || binding.MessageID != s.menu.MessageID {
		return MenuEntry{}, MenuButton{}, ErrCallbackRejected
	}
	return s.menu, s.button, nil
}

func (s *fakeMenuStore) Advance(_ context.Context, _ *sql.Tx, menu MenuEntry, state MenuState, buttons []MenuButton, _ time.Time) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.advanceCalls++
	s.note("advance")
	if s.advanceErr != nil {
		return nil, s.advanceErr
	}
	if menu.Revision != s.menu.Revision {
		return nil, ErrMenuExpired
	}
	s.menu.Revision++
	s.menu.State = state
	s.lastState = state
	s.lastButtons = append([]MenuButton{}, buttons...)
	s.data = rotatedHandle
	return []string{rotatedHandle}, nil
}

func (s *fakeMenuStore) ExpireOthers(_ context.Context, _ *sql.Tx, _ int64, _ string, _ time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expireCalls++
	return s.expireErr
}

func (s *fakeMenuStore) ExpireScoped(_ context.Context, _ *sql.Tx, _ int64, _ string, _ []string, _ string, _ time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expireCalls++
	return s.expireErr
}

func (s *fakeMenuStore) RemoveAll(_ context.Context, _ *sql.Tx, _ int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.removeCalls++
	return s.removeErr
}

func (s *fakeMenuStore) CreatePending(_ context.Context, _ *sql.Tx, userID, chatID int64, state MenuState, now time.Time) (MenuEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.createCalls++
	if s.createErr != nil {
		return MenuEntry{}, s.createErr
	}
	menu := MenuEntry{
		Token:     "menu-token",
		UserID:    userID,
		ChatID:    chatID,
		State:     state,
		Revision:  1,
		ExpiresAt: now.Add(time.Hour),
	}
	s.menu = menu
	return menu, nil
}

func (s *fakeMenuStore) DeletePending(_ context.Context, _ *sql.Tx, _ MenuEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.createErr != nil {
		return s.createErr
	}
	return nil
}

func (s *fakeMenuStore) Bind(_ context.Context, _ *sql.Tx, menu MenuEntry, messageID int64, buttons []MenuButton, _ time.Time) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.bindCalls++
	if s.bindErr != nil {
		return nil, s.bindErr
	}
	menu.MessageID = messageID
	s.menu = menu
	s.data = failureHandle
	if len(buttons) > 0 {
		s.button = buttons[0]
	}
	return []string{failureHandle}, nil
}

type fakeMenuTransport struct {
	mu sync.Mutex

	events *[]string

	answerErr   error
	answerCalls int
	answerTexts []string

	editErr   error
	editErrs  []error
	editCalls int
	editKinds []string

	sendErr       error
	sendResultErr error
	sendCalls     int
	sendTexts     []string
}

func (f *fakeMenuTransport) note(event string) {
	if f.events != nil {
		*f.events = append(*f.events, event)
	}
}

func (f *fakeMenuTransport) AnswerCallbackQuery(_ context.Context, _ string, text string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.answerCalls++
	f.answerTexts = append(f.answerTexts, text)
	f.note("answer")
	return f.answerErr
}

func (f *fakeMenuTransport) edit(kind string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.editCalls++
	f.editKinds = append(f.editKinds, kind)
	f.note(kind)
	if len(f.editErrs) > 0 {
		err := f.editErrs[0]
		f.editErrs = f.editErrs[1:]
		return err
	}
	return f.editErr
}

func (f *fakeMenuTransport) EditMessageText(_ context.Context, _ identity.ChatID, _ int64, _ string, _ *InlineKeyboardMarkup) error {
	return f.edit("editMessageText")
}

func (f *fakeMenuTransport) EditMessageReplyMarkup(_ context.Context, _ identity.ChatID, _ int64, _ *InlineKeyboardMarkup) error {
	return f.edit("editMessageReplyMarkup")
}

func (f *fakeMenuTransport) SendMessageResult(_ context.Context, _ identity.ChatID, text string) (Message, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sendCalls++
	f.sendTexts = append(f.sendTexts, text)
	f.note("send")
	if f.sendResultErr != nil {
		return Message{}, f.sendResultErr
	}
	return Message{MessageID: 500, Chat: Chat{ID: failureChatID, Type: "private"}}, nil
}

func (f *fakeMenuTransport) SendMessage(_ context.Context, _ identity.ChatID, text string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sendCalls++
	f.sendTexts = append(f.sendTexts, text)
	f.note("send")
	return f.sendErr
}

type fakeMenuProfiles struct {
	// The embedded interface satisfies any MenuProfiles method these tests do
	// not override (for example MenuView) without guessing its result shape.
	MenuProfiles

	mu     sync.Mutex
	events *[]string

	view    ProfileView
	viewErr error

	applyErr   error
	applies    int
	lastChange MenuUpdate

	deleteErr   error
	deleteCalls int
	deleted     bool
}

func newFakeMenuProfiles() *fakeMenuProfiles {
	return &fakeMenuProfiles{view: ProfileView{
		Step:        "complete",
		Configured:  true,
		Region:      "dnipro",
		Operator:    "dnem",
		Queue:       "1.1",
		LeadMinutes: 15,
		Alerts: AlertToggles{
			PreWarning: true, Start: true, Change: true, Cancellation: true,
			Restoration: true, TomorrowPublication: true, TomorrowRevision: true,
		},
		Regions:   []Option{{ID: "dnipro", Name: "Дніпро"}},
		Operators: []Option{{ID: "dnem", Name: "ДТЕК"}},
		Queues:    []Option{{ID: "1.1", Name: "Черга 1.1"}},
	}}
}

func (p *fakeMenuProfiles) View(context.Context, identity.UserID) (ProfileView, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.view, p.viewErr
}

func (p *fakeMenuProfiles) WithTx(*sql.Tx) MenuProfiles { return p }

func (p *fakeMenuProfiles) note(event string) {
	if p.events != nil {
		*p.events = append(*p.events, event)
	}
}

func (p *fakeMenuProfiles) ApplyInteractive(_ context.Context, _ identity.UserID, change MenuUpdate) (ProfileView, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.note("apply")
	p.applies++
	if p.applyErr != nil {
		return ProfileView{}, p.applyErr
	}
	switch change.Kind {
	case menuKindLead:
		p.view.LeadMinutes = change.LeadMinutes
	case menuKindAlerts:
		p.view.Alerts = change.Alerts
	case menuKindQuiet:
		p.view.QuietHours = change.QuietHours
	case menuKindEmergency:
		p.view.EmergencyBypass = change.Emergency
	}
	return p.view, nil
}

func (p *fakeMenuProfiles) RequestDeletion(context.Context, identity.UserID) (DeletionStatus, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.deleteCalls++
	if p.deleteErr != nil {
		return DeletionStatus{}, p.deleteErr
	}
	p.deleted = true
	p.view.DeletionRequested = true
	return DeletionStatus{Requested: true}, nil
}

func newFailureMenuHandler(t *testing.T, events *[]string, logs *bytes.Buffer) (*MenuHandler, *fakeMenuStore, *fakeMenuTransport, *fakeMenuProfiles) {
	t.Helper()
	store := newFakeMenuStore(events)
	transport := &fakeMenuTransport{events: events}
	profiles := newFakeMenuProfiles()
	logger := slog.New(slog.DiscardHandler)
	if logs != nil {
		logger = slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	handler, err := NewMenuHandler(MenuHandlerOptions{
		Profiles:  profiles,
		Menus:     store,
		Transport: transport,
		Clock:     clock.NewFakeClock(fixedNow),
		Logger:    logger,
		Timeout:   5 * time.Second,
	})
	if err != nil {
		t.Fatalf("new menu handler: %v", err)
	}
	return handler, store, transport, profiles
}

func decodeAPIError(t *testing.T, status int, description string) error {
	t.Helper()
	return &APIError{
		Method:      "editMessageText",
		Code:        status,
		HTTPStatus:  status,
		Description: description,
	}
}

// TestMenuCallbackAcknowledgementFailureStillApplies proves a callback is
// acknowledged exactly once before its guarded setting change commits: the
// press is answered before the write so the client indicator never waits on
// the guard, and the acknowledgement's transport failure neither rolls back
// the saved setting nor produces a second acknowledgement or duplicate write.
func TestMenuCallbackAcknowledgementFailureStillApplies(t *testing.T) {
	events := []string{}
	handler, store, transport, profiles := newFailureMenuHandler(t, &events, nil)
	profiles.events = &events
	transport.answerErr = errors.New("acknowledgement unavailable")

	if err := handler.Handle(context.Background(), failureMenuUpdate(1)); err != nil {
		t.Fatalf("handle: %v", err)
	}
	if transport.answerCalls != 1 {
		t.Fatalf("answer calls = %d, want exactly one attempt", transport.answerCalls)
	}
	if profiles.applies != 1 || store.advanceCalls != 1 {
		t.Fatalf("applies = %d, advances = %d, want the change committed once", profiles.applies, store.advanceCalls)
	}
	if store.menu.Revision != 2 {
		t.Fatalf("revision = %d, want the failed acknowledgement to leave the committed revision", store.menu.Revision)
	}
	if transport.editCalls != 1 {
		t.Fatalf("edit calls = %d, want the result conveyed by one edit", transport.editCalls)
	}
	if transport.sendCalls != 0 {
		t.Fatalf("independent notices = %d, want none while the edit succeeds", transport.sendCalls)
	}
	answerAt, applyAt, advanceAt, editAt := -1, -1, -1, -1
	for i, event := range events {
		switch event {
		case "answer":
			answerAt = i
		case "apply":
			applyAt = i
		case "advance":
			advanceAt = i
		case "editMessageText", "editMessageReplyMarkup":
			editAt = i
		}
	}
	if answerAt < 0 || applyAt < 0 || advanceAt < 0 || editAt < 0 {
		t.Fatalf("event order = %v, want one acknowledgement, setting change, commit, and edit", events)
	}
	if answerAt > applyAt {
		t.Fatalf("event order = %v, want the acknowledgement before the setting change", events)
	}
	if answerAt > advanceAt {
		t.Fatalf("event order = %v, want the acknowledgement before the guarded commit", events)
	}
	if answerAt > editAt {
		t.Fatalf("event order = %v, want the acknowledgement before the edit", events)
	}
}

// TestMenuCallbackEditFailureKeepsSavedState proves an edit transport failure
// after a saved change keeps the setting, sends exactly one truthful notice
// pointing at /config, and never answers the callback twice.
func TestMenuCallbackEditFailureKeepsSavedState(t *testing.T) {
	handler, store, transport, profiles := newFailureMenuHandler(t, new([]string), nil)
	transport.editErr = &transportError{Method: "editMessageText", Category: "timeout"}

	if err := handler.Handle(context.Background(), failureMenuUpdate(2)); err != nil {
		t.Fatalf("edit failure must not fail the handler: %v", err)
	}
	if profiles.applies != 1 || store.advanceCalls != 1 {
		t.Fatalf("applies = %d, advances = %d, want the change committed once", profiles.applies, store.advanceCalls)
	}
	if store.menu.Revision != 2 {
		t.Fatalf("revision = %d, want the committed revision to stand", store.menu.Revision)
	}
	if transport.answerCalls != 1 {
		t.Fatalf("answer calls = %d, want no second answer", transport.answerCalls)
	}
	if transport.editCalls < 1 || transport.editCalls > 2 {
		t.Fatalf("edit attempts = %d, want one attempt plus at most one retry", transport.editCalls)
	}
	if transport.sendCalls != 1 {
		t.Fatalf("notices = %d, want exactly one best-effort notice", transport.sendCalls)
	}
	if text := transport.sendTexts[0]; text != MenuSavedEditFailedText {
		t.Fatalf("notice = %q, want the saved-settings notice", text)
	}
}

// TestMenuCallbackEdit400IsUnconfirmed proves every 400 edit response,
// including a not-modified description, is unconfirmed: no retry, no success,
// saved state kept, one notice.
func TestMenuCallbackEdit400IsUnconfirmed(t *testing.T) {
	handler, store, transport, profiles := newFailureMenuHandler(t, new([]string), nil)
	transport.editErr = decodeAPIError(t, http.StatusBadRequest, "Bad Request: message is not modified")

	if err := handler.Handle(context.Background(), failureMenuUpdate(3)); err != nil {
		t.Fatalf("handle: %v", err)
	}
	if transport.editCalls != 1 {
		t.Fatalf("edit attempts = %d, want no retry for a 400", transport.editCalls)
	}
	if transport.answerCalls != 1 {
		t.Fatalf("answer calls = %d, want one", transport.answerCalls)
	}
	if profiles.applies != 1 || store.advanceCalls != 1 {
		t.Fatalf("applies = %d, advances = %d, want the saved change kept", profiles.applies, store.advanceCalls)
	}
	if transport.sendCalls != 1 {
		t.Fatalf("notices = %d, want exactly one", transport.sendCalls)
	}
}

// TestMenuCallbackEditForbiddenIsFinal proves a 403 edit is not retried and is
// reported by one notice while the saved setting stands.
func TestMenuCallbackEditForbiddenIsFinal(t *testing.T) {
	handler, _, transport, profiles := newFailureMenuHandler(t, new([]string), nil)
	transport.editErr = decodeAPIError(t, http.StatusForbidden, "Forbidden: bot was blocked by the user")

	if err := handler.Handle(context.Background(), failureMenuUpdate(4)); err != nil {
		t.Fatalf("handle: %v", err)
	}
	if transport.editCalls != 1 {
		t.Fatalf("edit attempts = %d, want no retry for a 403", transport.editCalls)
	}
	if transport.answerCalls != 1 || transport.sendCalls != 1 {
		t.Fatalf("answers = %d, notices = %d, want one each", transport.answerCalls, transport.sendCalls)
	}
	if profiles.applies != 1 {
		t.Fatalf("applies = %d, want the saved change kept", profiles.applies)
	}
	if text := transport.sendTexts[0]; text != MenuSavedEditFailedText {
		t.Fatalf("notice = %q, want the saved-settings notice", text)
	}
}

// TestMenuCallbackEditRateLimitedThenSuccess proves a 429 edit may be retried
// once within the same attempt and that success then suppresses the notice.
func TestMenuCallbackEditRateLimitedThenSuccess(t *testing.T) {
	handler, _, transport, profiles := newFailureMenuHandler(t, new([]string), nil)
	transport.editErrs = []error{
		&APIError{Method: "editMessageText", Code: http.StatusTooManyRequests, HTTPStatus: http.StatusTooManyRequests, Description: "Too Many Requests"},
		nil,
	}

	if err := handler.Handle(context.Background(), failureMenuUpdate(5)); err != nil {
		t.Fatalf("handle: %v", err)
	}
	if transport.editCalls != 2 {
		t.Fatalf("edit attempts = %d, want the 429 retried once", transport.editCalls)
	}
	if transport.answerCalls != 1 {
		t.Fatalf("answer calls = %d, want one", transport.answerCalls)
	}
	if transport.sendCalls != 0 {
		t.Fatalf("notices = %d, want none after the retry succeeded", transport.sendCalls)
	}
	if profiles.applies != 1 {
		t.Fatalf("applies = %d, want exactly one write", profiles.applies)
	}
}

// TestMenuCallbackDatabaseFailureBeforeCommit proves a persistence failure
// writes nothing, sends one notice, answers once, and returns an error so the
// durable inbox retries within its bounded policy.
func TestMenuCallbackDatabaseFailureBeforeCommit(t *testing.T) {
	handler, store, transport, profiles := newFailureMenuHandler(t, new([]string), nil)
	store.transactErr = errors.New("database unavailable")

	err := handler.Handle(context.Background(), failureMenuUpdate(6))
	if err == nil {
		t.Fatal("expected a persistence error for the inbox retry policy")
	}
	if profiles.applies != 0 || store.advanceCalls != 0 {
		t.Fatalf("applies = %d, advances = %d, want nothing committed", profiles.applies, store.advanceCalls)
	}
	if transport.answerCalls != 1 {
		t.Fatalf("answer calls = %d, want one acknowledgement before the failed commit", transport.answerCalls)
	}
	if transport.editCalls != 0 {
		t.Fatalf("edit calls = %d, want no edit for an uncommitted change", transport.editCalls)
	}
	if transport.sendCalls != 1 || transport.sendTexts[0] != MenuPersistenceNoticeText {
		t.Fatalf("notices = %v, want one persistence notice", transport.sendTexts)
	}
}

// TestMenuCallbackReplayAfterCommitAndEditFailure proves a delivery replayed
// after the commit but before/while the edit failed is answered as expired and
// writes nothing a second time.
func TestMenuCallbackReplayAfterCommitAndEditFailure(t *testing.T) {
	handler, store, transport, profiles := newFailureMenuHandler(t, new([]string), nil)
	transport.editErr = &transportError{Method: "editMessageText", Category: "timeout"}

	if err := handler.Handle(context.Background(), failureMenuUpdate(7)); err != nil {
		t.Fatalf("first delivery: %v", err)
	}
	if profiles.applies != 1 || store.advanceCalls != 1 {
		t.Fatalf("applies = %d, advances = %d, want one committed change", profiles.applies, store.advanceCalls)
	}
	if transport.editCalls != 2 {
		t.Fatalf("edit attempts = %d, want one attempt plus its permitted retry for a transport timeout", transport.editCalls)
	}
	editsAfterFirstDelivery := transport.editCalls
	if err := handler.Handle(context.Background(), failureMenuUpdate(8)); err != nil {
		t.Fatalf("replayed delivery must be answered, not retried: %v", err)
	}
	if profiles.applies != 1 || store.advanceCalls != 1 {
		t.Fatalf("applies = %d, advances = %d, want the replay to change nothing", profiles.applies, store.advanceCalls)
	}
	if transport.answerCalls != 2 {
		t.Fatalf("answer calls = %d, want one answer per handling attempt", transport.answerCalls)
	}
	if transport.answerTexts[1] != MenuExpiredText {
		t.Fatalf("replay answer = %q, want the expired-menu text", transport.answerTexts[1])
	}
	if transport.editCalls != editsAfterFirstDelivery {
		t.Fatalf("edit calls = %d after the replay, want no edit for the expired replay", transport.editCalls)
	}
	if transport.sendCalls != 1 {
		t.Fatalf("notices = %d, want only the first failure notice", transport.sendCalls)
	}
}

// TestMenuStaleCallbacksChangeNothing covers the stale-flow paths from task
// 5.2 that resolve before any write: expired menu, rotated/unknown handle,
// unbound menu, a mismatched sender or chat, and an inaccessible message.
func TestMenuStaleCallbacksChangeNothing(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*fakeMenuStore, *Update)
	}{
		{"expired menu after 24 hours", func(s *fakeMenuStore, _ *Update) {
			s.menu.ExpiresAt = fixedNow.Add(-time.Second)
		}},
		{"message deleted or unknown handle", func(_ *fakeMenuStore, u *Update) {
			u.CallbackQuery.Data = "v1:CCCCCCCCCCCCCCCC"
		}},
		{"unbound menu", func(s *fakeMenuStore, _ *Update) {
			s.unbound = true
		}},
		{"cross-user sender", func(s *fakeMenuStore, _ *Update) {
			s.menu.UserID = failureUserID + 1
		}},
		{"group chat", func(_ *fakeMenuStore, u *Update) {
			u.CallbackQuery.Message.Chat.Type = "group"
			u.CallbackQuery.Message.Chat.ID = -100
		}},
		{"inaccessible message", func(_ *fakeMenuStore, u *Update) {
			u.CallbackQuery.Message.Date = 0
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			handler, store, transport, profiles := newFailureMenuHandler(t, new([]string), nil)
			update := failureMenuUpdate(10)
			tc.mutate(store, &update)

			if err := handler.Handle(context.Background(), update); err != nil {
				t.Fatalf("a rejected callback must be answered, not retried: %v", err)
			}
			if profiles.applies != 0 || store.advanceCalls != 0 {
				t.Fatalf("applies = %d, advances = %d, want no write", profiles.applies, store.advanceCalls)
			}
			if transport.answerCalls != 1 {
				t.Fatalf("answer calls = %d, want exactly one", transport.answerCalls)
			}
			if transport.editCalls != 0 || transport.sendCalls != 0 {
				t.Fatalf("edits = %d, notices = %d, want none for a rejected press", transport.editCalls, transport.sendCalls)
			}
			if got := transport.answerTexts[0]; got != MenuExpiredText {
				t.Fatalf("answer = %q, want the generic expired-menu text", got)
			}
		})
	}
}

// TestMenuStaleCatalogChoiceRefreshesOptions proves a catalog change between
// render and press applies nothing and answers once with a refreshed choice.
func TestMenuStaleCatalogChoiceRefreshesOptions(t *testing.T) {
	handler, store, transport, profiles := newFailureMenuHandler(t, new([]string), nil)
	store.button = MenuButton{Action: "set_queue", Target: "queue:9.9"}
	profiles.applyErr = apperr.ErrUnmappedQueue

	if err := handler.Handle(context.Background(), failureMenuUpdate(11)); err != nil {
		t.Fatalf("a rejected catalog choice must be answered, not retried: %v", err)
	}
	if transport.answerCalls != 1 {
		t.Fatalf("answer calls = %d, want exactly one explanation", transport.answerCalls)
	}
	if got := transport.answerTexts[0]; got != MenuExpiredText && got != MenuUnavailableText {
		t.Fatalf("answer = %q, want the expiry or unavailable text", got)
	}
	if store.advanceCalls != 0 {
		t.Fatalf("advances = %d, want no menu transition for a rejected choice", store.advanceCalls)
	}
	if transport.editCalls != 0 || transport.sendCalls != 0 {
		t.Fatalf("edits = %d, notices = %d, want none for a rejected choice", transport.editCalls, transport.sendCalls)
	}
}

// TestMenuFailureLoggingIsStructuredAndRedacted proves task 5.3: a terminal
// failure logs stage, result, update_id, error_class, and bounded attempt data
// once, and never the callback data, handle, token, message body, or name.
func TestMenuFailureLoggingIsStructuredAndRedacted(t *testing.T) {
	var logs bytes.Buffer
	handler, _, transport, _ := newFailureMenuHandler(t, new([]string), &logs)
	transport.editErr = decodeAPIError(t, http.StatusForbidden, "Forbidden: bot was blocked")

	if err := handler.Handle(context.Background(), failureMenuUpdate(12)); err != nil {
		t.Fatalf("handle: %v", err)
	}
	output := logs.String()
	if output == "" {
		t.Fatal("a terminal edit failure must produce a structured log entry")
	}
	for _, key := range []string{`"stage"`, `"result"`, `"update_id"`, `"error_class"`, `"attempt"`} {
		if !strings.Contains(output, key) {
			t.Fatalf("log %q is missing %s", output, key)
		}
	}
	if !strings.Contains(output, `"update_id":12`) {
		t.Fatalf("log %q does not carry the update id", output)
	}
	for _, secret := range []string{failureHandle, failureToken, "Оксана", "olena_k", "minutes:30"} {
		if strings.Contains(output, secret) {
			t.Fatalf("log %q leaks %q", output, secret)
		}
	}
}
