package telegram

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/identity"
)

// This file covers change task 5.1 for the Open path. When the keyboard attach
// request is lost, Telegram may never have applied the keyboard, so the user
// has no button to press. The text and the revision-1 handles are bound
// server-side anyway; the handler must report the unconfirmed attach once and
// leave the menu untouched. A later Open replaces that menu and invalidates the
// unpressed handles without attaching a second keyboard to the old message.

const (
	unappliedUserID = int64(7)
	unappliedChatID = int64(70)
)

var errAttachLost = errors.New("attach response lost")

// attachLostTransport gives each initial send a distinct message id and records
// every attach attempt with its outcome, so one Open cannot be confused with a
// retry or with the following Open.
type attachLostTransport struct {
	*fakeMenuTransport
	nextMessageID  int64
	attachMessages []int64
	attachErrors   []error
}

func (t *attachLostTransport) SendMessageResult(_ context.Context, chatID identity.ChatID, text string) (Message, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.sendCalls++
	t.sendTexts = append(t.sendTexts, text)
	t.note("send")
	t.nextMessageID++
	return Message{MessageID: 500 + t.nextMessageID - 1, Chat: Chat{ID: int64(chatID), Type: "private"}}, nil
}

func (t *attachLostTransport) EditMessageReplyMarkup(ctx context.Context, chatID identity.ChatID, messageID int64, markup *InlineKeyboardMarkup) error {
	t.mu.Lock()
	t.attachMessages = append(t.attachMessages, messageID)
	t.mu.Unlock()
	err := t.fakeMenuTransport.EditMessageReplyMarkup(ctx, chatID, messageID, markup)
	t.mu.Lock()
	t.attachErrors = append(t.attachErrors, err)
	t.mu.Unlock()
	return err
}

func newUnappliedMenuHandler(t *testing.T, transport *attachLostTransport, menus MenuStore) *MenuHandler {
	t.Helper()
	handler, err := NewMenuHandler(MenuHandlerOptions{
		Profiles:  newFakeMenuProfiles(),
		Menus:     menus,
		Transport: transport,
		Clock:     clock.NewFakeClock(fixedNow),
		Logger:    slog.New(slog.DiscardHandler),
		Timeout:   5 * time.Second,
	})
	if err != nil {
		t.Fatalf("new menu handler: %v", err)
	}
	return handler
}

// boundMenuHandle returns the callback envelope of one issued button for the
// menu bound to messageID.
func boundMenuHandle(t *testing.T, db *sql.DB, messageID int64) (string, MenuEntry) {
	t.Helper()
	var menu MenuEntry
	var storedMessage sql.NullInt64
	err := db.QueryRow(`SELECT token,user_id,chat_id,message_id,revision
FROM telegram_menus WHERE chat_id=? AND message_id=?`, unappliedChatID, messageID).
		Scan(&menu.Token, &menu.UserID, &menu.ChatID, &storedMessage, &menu.Revision)
	if err != nil {
		t.Fatalf("load bound menu for message %d: %v", messageID, err)
	}
	if !storedMessage.Valid || storedMessage.Int64 != messageID {
		t.Fatalf("stored message = %+v, want %d", storedMessage, messageID)
	}
	menu.MessageID = storedMessage.Int64
	var handle string
	err = db.QueryRow(`SELECT handle FROM telegram_menu_buttons
WHERE menu_token=? AND issued_revision=? ORDER BY rowid LIMIT 1`, menu.Token, menu.Revision).Scan(&handle)
	if err != nil {
		t.Fatalf("load bound handle for message %d: %v", messageID, err)
	}
	return menuCallbackPrefix + handle, menu
}

// TestMenuOpenAttachLostWithoutKeyboardKeepsHandlesUnpressed proves that a lost
// attach whose keyboard never reached Telegram still leaves exactly one
// revision-1 handle set bound server-side, but delivers no callback: there is no
// pressable button, so the handler answers nothing and advances nothing. The
// single truthful notice is the best effort to recover through /config.
func TestMenuOpenAttachLostWithoutKeyboardKeepsHandlesUnpressed(t *testing.T) {
	db := menuTestDB(t)
	menus := NewMenuRepository(db)
	events := []string{}
	transport := &attachLostTransport{fakeMenuTransport: &fakeMenuTransport{events: &events}}
	transport.editErrs = []error{errAttachLost}
	handler := newUnappliedMenuHandler(t, transport, menus)

	if err := handler.Open(context.Background(), identity.UserID(unappliedUserID), identity.ChatID(unappliedChatID), MenuOpenConfig); err != nil {
		t.Fatalf("open menu: %v", err)
	}
	if transport.editCalls != 1 || len(transport.attachMessages) != 1 || transport.attachMessages[0] != 500 {
		t.Fatalf("attach attempts = %d at %v, want one at 500", transport.editCalls, transport.attachMessages)
	}
	if len(transport.attachErrors) != 1 || !errors.Is(transport.attachErrors[0], errAttachLost) {
		t.Fatalf("attach outcomes = %v, want one lost response", transport.attachErrors)
	}
	if transport.sendCalls != 2 {
		t.Fatalf("send calls = %d, want the text plus one notice", transport.sendCalls)
	}
	if got := countText(transport.sendTexts, MenuAttachUnconfirmedText); got != 1 {
		t.Fatalf("unconfirmed notices = %d, want 1", got)
	}
	if transport.answerCalls != 0 || len(transport.answerTexts) != 0 {
		t.Fatalf("callback answers = %#v, want none without a pressable button", transport.answerTexts)
	}

	oldData, oldMenu := boundMenuHandle(t, db, 500)
	if oldMenu.Revision != 1 || oldMenu.MessageID != 500 {
		t.Fatalf("old menu = revision %d message %d, want 1/500", oldMenu.Revision, oldMenu.MessageID)
	}

	// One attach, no callback: the text, one attach attempt, one notice.
	if got := strings.Join(events, ","); got != "send,editMessageReplyMarkup,send" {
		t.Fatalf("events = %q, want one attach and one notice", got)
	}
	// The keyboard was never applied, but the handles bound before the attach
	// stay valid server-side for the message that carries the menu text.
	resolved, _, err := menus.Resolve(context.Background(), nil, oldData,
		MenuBinding{UserID: unappliedUserID, ChatID: unappliedChatID, MessageID: 500, Private: true, Accessible: true}, fixedNow)
	if err != nil {
		t.Fatalf("resolve unpressed handle: %v", err)
	}
	if resolved.Revision != 1 || resolved.MessageID != 500 {
		t.Fatalf("resolved unpressed menu = revision %d message %d, want 1/500", resolved.Revision, resolved.MessageID)
	}

	// The next Open writes a new menu and expires the old one before binding.
	transport.editErrs = nil
	if err := handler.Open(context.Background(), identity.UserID(unappliedUserID), identity.ChatID(unappliedChatID), MenuOpenConfig); err != nil {
		t.Fatalf("reopen menu: %v", err)
	}
	if transport.editCalls != 2 || len(transport.attachMessages) != 2 ||
		transport.attachMessages[0] != 500 || transport.attachMessages[1] != 501 {
		t.Fatalf("attach attempts = %d at %v, want one per menu at 500 and 501", transport.editCalls, transport.attachMessages)
	}
	if got := strings.Join(events, ","); got != "send,editMessageReplyMarkup,send,send,editMessageReplyMarkup" {
		t.Fatalf("events after reopen = %q, want no second attach to the old message", got)
	}
	if len(transport.attachErrors) != 2 || transport.attachErrors[1] != nil {
		t.Fatalf("second attach outcomes = %v, want one success", transport.attachErrors)
	}
	if transport.sendCalls != 3 {
		t.Fatalf("send calls = %d, want one text per Open and a single notice", transport.sendCalls)
	}
	if got := countText(transport.sendTexts, MenuAttachUnconfirmedText); got != 1 {
		t.Fatalf("unconfirmed notices = %d, want still 1", got)
	}

	// The old handles are invalidated even though they were never pressed.
	if _, _, err := menus.Resolve(context.Background(), nil, oldData,
		MenuBinding{UserID: unappliedUserID, ChatID: unappliedChatID, MessageID: 500, Private: true, Accessible: true}, fixedNow); !errors.Is(err, ErrMenuExpired) {
		t.Fatalf("old handle after reopen: %v, want ErrMenuExpired", err)
	}
	newData, newMenu := boundMenuHandle(t, db, 501)
	if newMenu.Revision != 1 {
		t.Fatalf("new menu revision = %d, want 1", newMenu.Revision)
	}
	resolved, _, err = menus.Resolve(context.Background(), nil, newData,
		MenuBinding{UserID: unappliedUserID, ChatID: unappliedChatID, MessageID: 501, Private: true, Accessible: true}, fixedNow)
	if err != nil {
		t.Fatalf("resolve new handle: %v", err)
	}
	if resolved.Revision != 1 || resolved.MessageID != 501 {
		t.Fatalf("resolved new menu = revision %d message %d, want 1/501", resolved.Revision, resolved.MessageID)
	}
}
