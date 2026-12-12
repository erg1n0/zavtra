package telegram

import (
	"bytes"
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

// This file covers change task 3.8 (untouched-render check) and the Open
// lifecycle from design D9: a pre-bind failure leaves no handles, an
// unconfirmed attach never retries and never issues a second notice, and the
// handles bound before the attach stay usable for the current revision.

// openFakeMenuStore reuses fakeMenuStore and makes the pending-row deletion
// observable without changing the shared failure fakes.
type openFakeMenuStore struct {
	*fakeMenuStore
	deleteCalls int
}

func (s *openFakeMenuStore) DeletePending(ctx context.Context, tx *sql.Tx, menu MenuEntry) error {
	s.deleteCalls++
	s.note("deletePending")
	return s.fakeMenuStore.DeletePending(ctx, tx, menu)
}

func newOpenMenuHandler(t *testing.T, events *[]string, store *openFakeMenuStore) (*MenuHandler, *fakeMenuTransport, *fakeMenuProfiles) {
	t.Helper()
	transport := &fakeMenuTransport{events: events}
	profiles := newFakeMenuProfiles()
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
	return handler, transport, profiles
}

// openPressUpdate presses the menu message that Open created instead of the
// seeded failure fixture's message.
func openPressUpdate(data string) Update {
	update := failureMenuUpdate(8)
	update.CallbackQuery.Data = data
	update.CallbackQuery.Message.MessageID = 500
	return update
}

func countText(texts []string, want string) int {
	count := 0
	for _, text := range texts {
		if text == want {
			count++
		}
	}
	return count
}

// TestMenuUnchangedAbsoluteChoiceToastsOnceNoWrite proves task 3.8: repeating
// the already-selected absolute lead value answers once with the "already
// current" toast, writes nothing, edits nothing, and leaves the revision and
// its handles untouched.
func TestMenuUnchangedAbsoluteChoiceToastsOnceNoWrite(t *testing.T) {
	events := []string{}
	handler, store, transport, profiles := newFailureMenuHandler(t, &events, nil)
	profiles.view.LeadMinutes = 30

	if err := handler.Handle(context.Background(), failureMenuUpdate(9)); err != nil {
		t.Fatalf("unchanged absolute choice returned %v", err)
	}
	if transport.answerCalls != 1 {
		t.Fatalf("answer calls = %d, want 1", transport.answerCalls)
	}
	if len(transport.answerTexts) != 1 || transport.answerTexts[0] != MenuCurrentToast {
		t.Fatalf("answer texts = %#v, want [%q]", transport.answerTexts, MenuCurrentToast)
	}
	if transport.editCalls != 0 {
		t.Fatalf("edit calls = %d, want 0", transport.editCalls)
	}
	if transport.sendCalls != 0 {
		t.Fatalf("send calls = %d, want 0", transport.sendCalls)
	}
	if store.transactCalls != 0 || store.advanceCalls != 0 || store.expireCalls != 0 {
		t.Fatalf("writes: transact=%d advance=%d expire=%d, want 0", store.transactCalls, store.advanceCalls, store.expireCalls)
	}
	if profiles.applies != 0 {
		t.Fatalf("profile applies = %d, want 0", profiles.applies)
	}
	if store.menu.Revision != 1 {
		t.Fatalf("menu revision = %d, want 1", store.menu.Revision)
	}
	if store.data != failureHandle {
		t.Fatalf("menu handle rotated to %q, want %q", store.data, failureHandle)
	}
	if got := strings.Join(events, ","); got != "answer" {
		t.Fatalf("events = %q, want %q", got, "answer")
	}
}

// TestMenuOpenBindsThenAttachesOnce proves the Open order: create the pending
// row in a transaction, send the text, bind revision-1 handles in a second
// transaction, then attach the keyboard exactly once.
func TestMenuOpenBindsThenAttachesOnce(t *testing.T) {
	events := []string{}
	store := &openFakeMenuStore{fakeMenuStore: newFakeMenuStore(&events)}
	store.data = ""
	handler, transport, _ := newOpenMenuHandler(t, &events, store)

	if err := handler.Open(context.Background(), identity.UserID(failureUserID), identity.ChatID(failureChatID), MenuOpenConfig); err != nil {
		t.Fatalf("open menu: %v", err)
	}
	if got := strings.Join(events, ","); got != "transaction,send,transaction,editMessageReplyMarkup" {
		t.Fatalf("events = %q", got)
	}
	if store.createCalls != 1 || store.bindCalls != 1 || store.deleteCalls != 0 {
		t.Fatalf("store calls: create=%d bind=%d delete=%d", store.createCalls, store.bindCalls, store.deleteCalls)
	}
	if store.menu.Revision != 1 || store.menu.MessageID != 500 {
		t.Fatalf("bound menu: revision=%d message=%d", store.menu.Revision, store.menu.MessageID)
	}
	if store.data != failureHandle {
		t.Fatalf("bound handle = %q, want %q", store.data, failureHandle)
	}
	if store.button.Action != "navigate" || store.button.Target != "screen:alerts" {
		t.Fatalf("bound first button = %+v", store.button)
	}
	if transport.editCalls != 1 || len(transport.editKinds) != 1 || transport.editKinds[0] != "editMessageReplyMarkup" {
		t.Fatalf("attach edits = %#v", transport.editKinds)
	}
	if transport.sendCalls != 1 {
		t.Fatalf("send calls = %d, want 1", transport.sendCalls)
	}
}

// TestMenuOpenInitialSendFailureDeletesPending proves a failed first send
// deletes the pending row and never issues a handle or an attach.
func TestMenuOpenInitialSendFailureDeletesPending(t *testing.T) {
	events := []string{}
	store := &openFakeMenuStore{fakeMenuStore: newFakeMenuStore(&events)}
	store.data = ""
	handler, transport, _ := newOpenMenuHandler(t, &events, store)
	sendErr := errors.New("send failed")
	transport.sendResultErr = sendErr

	err := handler.Open(context.Background(), identity.UserID(failureUserID), identity.ChatID(failureChatID), MenuOpenConfig)
	if !errors.Is(err, sendErr) {
		t.Fatalf("open error = %v, want %v", err, sendErr)
	}
	if store.createCalls != 1 || store.deleteCalls != 1 {
		t.Fatalf("store calls: create=%d delete=%d, want 1/1", store.createCalls, store.deleteCalls)
	}
	if store.bindCalls != 0 || transport.editCalls != 0 {
		t.Fatalf("bind=%d attach=%d, want 0/0", store.bindCalls, transport.editCalls)
	}
	if store.data != "" {
		t.Fatalf("handle issued after failed send: %q", store.data)
	}
	if store.menu.MessageID != 0 {
		t.Fatalf("pending menu message = %d, want 0", store.menu.MessageID)
	}
	if got := strings.Join(events, ","); got != "transaction,send,transaction,deletePending" {
		t.Fatalf("events = %q", got)
	}
}

// TestMenuOpenBindFailureLeavesUnboundMenu proves a failed bind issues no
// handles, attaches nothing, and leaves the row unbound.
func TestMenuOpenBindFailureLeavesUnboundMenu(t *testing.T) {
	events := []string{}
	store := &openFakeMenuStore{fakeMenuStore: newFakeMenuStore(&events)}
	store.data = ""
	handler, transport, _ := newOpenMenuHandler(t, &events, store)
	bindErr := errors.New("bind failed")
	store.bindErr = bindErr

	err := handler.Open(context.Background(), identity.UserID(failureUserID), identity.ChatID(failureChatID), MenuOpenConfig)
	if !errors.Is(err, bindErr) {
		t.Fatalf("open error = %v, want %v", err, bindErr)
	}
	if store.bindCalls != 1 || store.deleteCalls != 0 {
		t.Fatalf("store calls: bind=%d delete=%d, want 1/0", store.bindCalls, store.deleteCalls)
	}
	if transport.editCalls != 0 {
		t.Fatalf("attach edits = %d, want 0", transport.editCalls)
	}
	if store.data != "" {
		t.Fatalf("handle issued after failed bind: %q", store.data)
	}
	if store.menu.MessageID != 0 || store.menu.Revision != 1 {
		t.Fatalf("menu after failed bind: revision=%d message=%d", store.menu.Revision, store.menu.MessageID)
	}
	if got := strings.Join(events, ","); got != "transaction,send,transaction" {
		t.Fatalf("events = %q", got)
	}
}

// TestMenuOpenAttachUnconfirmedKeepsBoundHandles proves an attach whose
// response is lost is never retried, sends at most one unconfirmed notice, and
// leaves the revision-1 handles valid: pressing the bound handle still applies,
// advances the revision, and rotates the handle.
func TestMenuOpenAttachUnconfirmedKeepsBoundHandles(t *testing.T) {
	events := []string{}
	store := &openFakeMenuStore{fakeMenuStore: newFakeMenuStore(&events)}
	store.data = ""
	handler, transport, profiles := newOpenMenuHandler(t, &events, store)
	transport.editErr = errors.New("attach response lost")

	if err := handler.Open(context.Background(), identity.UserID(failureUserID), identity.ChatID(failureChatID), MenuOpenConfig); err != nil {
		t.Fatalf("open menu: %v", err)
	}
	if transport.editCalls != 1 {
		t.Fatalf("attach attempts = %d, want 1", transport.editCalls)
	}
	if transport.sendCalls != 2 {
		t.Fatalf("send calls = %d, want 2", transport.sendCalls)
	}
	if got := countText(transport.sendTexts, MenuAttachUnconfirmedText); got != 1 {
		t.Fatalf("unconfirmed notices = %d, want 1", got)
	}
	if store.menu.Revision != 1 || store.menu.MessageID != 500 || store.data != failureHandle {
		t.Fatalf("bound menu after unconfirmed attach: revision=%d message=%d handle=%q",
			store.menu.Revision, store.menu.MessageID, store.data)
	}

	// The keyboard may have attached even though the response was lost, so the
	// bound handle must still resolve and press.
	transport.editErr = errors.New("edit response lost")
	if err := handler.Handle(context.Background(), openPressUpdate(failureHandle)); err != nil {
		t.Fatalf("press after unconfirmed attach: %v", err)
	}
	if transport.answerCalls != 1 || len(transport.answerTexts) != 1 || transport.answerTexts[0] != "" {
		t.Fatalf("ack after unconfirmed attach = %#v", transport.answerTexts)
	}
	if store.advanceCalls != 1 {
		t.Fatalf("advance calls = %d, want 1", store.advanceCalls)
	}
	if profiles.applies != 0 {
		t.Fatalf("profile applies = %d, want 0 for navigation", profiles.applies)
	}
	if store.menu.Revision != 2 || store.data != rotatedHandle {
		t.Fatalf("after press: revision=%d handle=%q, want 2/%q", store.menu.Revision, store.data, rotatedHandle)
	}

	// The old handle must not survive the revision advance.
	if err := handler.Handle(context.Background(), openPressUpdate(failureHandle)); err != nil {
		t.Fatalf("old handle replay: %v", err)
	}
	if store.advanceCalls != 1 {
		t.Fatalf("advance calls after replay = %d, want 1", store.advanceCalls)
	}
	if transport.answerCalls != 2 || transport.answerTexts[1] != MenuExpiredText {
		t.Fatalf("replay answer = %#v", transport.answerTexts)
	}
}

// TestMenuOpenSendAndCleanupFailuresRecordIndependently proves the failed send
// and the failed pending-row cleanup are distinct: the exchange attempt is the
// API client's record, while the handler records exactly one cleanup failure.
func TestMenuOpenSendAndCleanupFailuresRecordIndependently(t *testing.T) {
	var logs bytes.Buffer
	events := []string{}
	store := &openFakeMenuStore{fakeMenuStore: newFakeMenuStore(&events)}
	store.data = ""
	store.deleteErr = errors.New("cleanup transaction failed")
	transport := &fakeMenuTransport{events: &events}
	transport.sendResultErr = errors.New("send failed")
	handler, err := NewMenuHandler(MenuHandlerOptions{
		Profiles:  newFakeMenuProfiles(),
		Menus:     store,
		Transport: transport,
		Clock:     clock.NewFakeClock(fixedNow),
		Logger:    slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
		Timeout:   5 * time.Second,
	})
	if err != nil {
		t.Fatalf("new menu handler: %v", err)
	}
	if err := handler.Open(context.Background(), identity.UserID(failureUserID), identity.ChatID(failureChatID), MenuOpenConfig); err == nil {
		t.Fatal("expected the send failure to surface")
	}
	records := decodeMenuLogRecords(t, &logs)
	if len(records) != 1 {
		t.Fatalf("records = %d, want exactly one cleanup record: %s", len(records), logs.String())
	}
	if records[0]["msg"] != "cleanup failed" || records[0]["stage"] != "cleanup" || records[0]["component"] != "telegram" {
		t.Fatalf("cleanup record = %v", records[0])
	}
}
