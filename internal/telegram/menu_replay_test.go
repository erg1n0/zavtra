package telegram

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/identity"
	"energy-mk/internal/store"
)

// These tests cover change tasks 3.7, 5.2, and 2.5: the terminal deletion
// transaction and its replay, a failed terminal transaction, cross-menu
// expiry, stale callbacks that survive a process restart, a typed write that
// expires the open menus, and a callback that is a pure no-op.

const (
	replayUserID  = int64(7)
	replayChatID  = int64(70)
	replayMessage = int64(77)
)

func replayDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "replay.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	if _, err := db.Exec(`INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (7,70,'now','now')`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE replay_probe(id INTEGER PRIMARY KEY, value TEXT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	return db
}

type replayMetrics struct {
	mu      sync.Mutex
	applies int
	deletes int
}

func (m *replayMetrics) count(field *int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	*field = *field + 1
}

func (m *replayMetrics) applied() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.applies
}

// replayProfiles is a MenuProfiles implementation backed by the caller's
// transaction, so a rollback is observable in the database. The view pointer
// and metrics are shared across WithTx copies.
type replayProfiles struct {
	db      *sql.DB
	tx      *sql.Tx
	view    *ProfileView
	metrics *replayMetrics
}

func (p *replayProfiles) View(context.Context, identity.UserID) (ProfileView, error) {
	return *p.view, nil
}

func (p *replayProfiles) WithTx(tx *sql.Tx) MenuProfiles {
	copied := *p
	copied.tx = tx
	return &copied
}

func (p *replayProfiles) ApplyInteractive(_ context.Context, _ identity.UserID, change MenuUpdate) (ProfileView, error) {
	p.metrics.count(&p.metrics.applies)
	*p.view = applyMenuUpdate(*p.view, change)
	return *p.view, nil
}

func (p *replayProfiles) RequestDeletion(ctx context.Context, userID identity.UserID) (DeletionStatus, error) {
	p.metrics.count(&p.metrics.deletes)
	exec := p.db.ExecContext
	if p.tx != nil {
		exec = p.tx.ExecContext
	}
	if _, err := exec(ctx, `INSERT OR REPLACE INTO replay_probe(id,value) VALUES(?,?)`, int64(userID), "delete"); err != nil {
		return DeletionStatus{}, err
	}
	p.view.DeletionRequested = true
	return DeletionStatus{Requested: true}, nil
}

// replayStore delegates to the real repository while counting transitions and
// optionally failing the terminal removal.
type replayStore struct {
	MenuStore
	mu        sync.Mutex
	removeErr error
	advances  int
	removes   int
}

func (s *replayStore) Advance(ctx context.Context, tx *sql.Tx, menu MenuEntry, state MenuState, buttons []MenuButton, now time.Time) ([]string, error) {
	s.mu.Lock()
	s.advances++
	s.mu.Unlock()
	return s.MenuStore.Advance(ctx, tx, menu, state, buttons, now)
}

func (s *replayStore) RemoveAll(ctx context.Context, tx *sql.Tx, userID int64) error {
	s.mu.Lock()
	s.removes++
	err := s.removeErr
	s.mu.Unlock()
	if err != nil {
		return err
	}
	return s.MenuStore.RemoveAll(ctx, tx, userID)
}

type replayEdit struct {
	kind   string
	text   string
	markup *InlineKeyboardMarkup
}

type replayTransport struct {
	mu         sync.Mutex
	answers    []string
	edits      []replayEdit
	sends      []string
	messageID  int64
	sendResult error
}

func (t *replayTransport) AnswerCallbackQuery(_ context.Context, _ string, text string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.answers = append(t.answers, text)
	return nil
}

func (t *replayTransport) EditMessageText(_ context.Context, _ identity.ChatID, _ int64, text string, markup *InlineKeyboardMarkup) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.edits = append(t.edits, replayEdit{kind: "text", text: text, markup: markup})
	return nil
}

func (t *replayTransport) EditMessageReplyMarkup(_ context.Context, _ identity.ChatID, _ int64, markup *InlineKeyboardMarkup) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.edits = append(t.edits, replayEdit{kind: "markup", markup: markup})
	return nil
}

func (t *replayTransport) SendMessageResult(_ context.Context, chatID identity.ChatID, text string) (Message, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.sends = append(t.sends, text)
	if t.sendResult != nil {
		return Message{}, t.sendResult
	}
	return Message{MessageID: t.messageID, Chat: Chat{ID: int64(chatID), Type: "private"}}, nil
}

func (t *replayTransport) SendMessage(_ context.Context, _ identity.ChatID, text string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.sends = append(t.sends, text)
	return nil
}

func (t *replayTransport) snapshot() (answers []string, edits []replayEdit, sends []string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]string{}, t.answers...), append([]replayEdit{}, t.edits...), append([]string{}, t.sends...)
}

func newReplayHandler(t *testing.T, menuStore MenuStore, profiles *replayProfiles, transport MenuTransport) *MenuHandler {
	t.Helper()
	handler, err := NewMenuHandler(MenuHandlerOptions{
		Profiles:  profiles,
		Menus:     menuStore,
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

func TestMenuCancelClosesAndClearsKeyboard(t *testing.T) {
	ctx := context.Background()
	db := replayDB(t)
	repo := NewMenuRepository(db)
	token, handle := seedReplayMenu(t, repo, replayMessage,
		MenuState{Screen: "settings_root"},
		MenuButton{Action: "cancel", Target: "close"})

	view := flowView()
	profiles := &replayProfiles{db: db, view: &view, metrics: &replayMetrics{}}
	transport := &replayTransport{}
	handler := newReplayHandler(t, &replayStore{MenuStore: repo}, profiles, transport)

	if err := handler.Handle(ctx, replayUpdate(1, replayMessage, handle)); err != nil {
		t.Fatalf("cancel: %v", err)
	}
	edits := replayEdits(t, transport)
	if len(edits) != 1 || edits[0].kind != "text" || edits[0].text != MenuClosedText {
		t.Fatalf("edits = %+v, want one close edit with the closed text", edits)
	}
	if edits[0].markup == nil || len(edits[0].markup.InlineKeyboard) != 0 {
		t.Fatalf("close markup = %+v, want an explicit empty inline keyboard", edits[0].markup)
	}
	if got := countRows(t, db, `SELECT COUNT(*) FROM telegram_menu_buttons WHERE menu_token=?`, token); got != 0 {
		t.Fatalf("menu buttons = %d, want the closed keyboard's handles removed", got)
	}
}

func seedReplayMenu(t *testing.T, repo *MenuRepository, messageID int64, state MenuState, button MenuButton) (token, handle string) {
	t.Helper()
	ctx := context.Background()
	err := repo.Transact(ctx, func(tx *sql.Tx) error {
		menu, err := repo.CreatePending(ctx, tx, replayUserID, replayChatID, state, fixedNow)
		if err != nil {
			return err
		}
		data, err := repo.Bind(ctx, tx, menu, messageID, []MenuButton{button}, fixedNow)
		if err != nil {
			return err
		}
		token, handle = menu.Token, data[0]
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return token, handle
}

func replayUpdate(updateID, messageID int64, data string) Update {
	return Update{
		UpdateID: updateID,
		CallbackQuery: &CallbackQuery{
			ID:   "cb-replay",
			From: &User{ID: replayUserID, FirstName: "Оксана"},
			Message: &Message{
				MessageID: messageID,
				Chat:      Chat{ID: replayChatID, Type: "private"},
				Date:      1_700_000_000,
			},
			Data: data,
		},
	}
}

func countRows(t *testing.T, db *sql.DB, query string, args ...any) int {
	t.Helper()
	var count int
	if err := db.QueryRow(query, args...).Scan(&count); err != nil {
		t.Fatalf("count rows: %v", err)
	}
	return count
}

// currentHandle returns the full callback data ("v1:" envelope plus the
// stored handle) of the current button revision, exactly as a press would
// deliver it.
func currentHandle(t *testing.T, db *sql.DB, token string) string {
	t.Helper()
	var handle string
	if err := db.QueryRow(`SELECT handle FROM telegram_menu_buttons WHERE menu_token=?`, token).Scan(&handle); err != nil {
		t.Fatalf("read current handle: %v", err)
	}
	return menuCallbackPrefix + handle
}

func replayEdits(t *testing.T, transport *replayTransport) []replayEdit {
	t.Helper()
	_, edits, _ := transport.snapshot()
	return edits
}

// TestMenuDeletionConfirmIsTerminalAndReplayExpired proves the confirm step
// records the deletion request and removes the menu and its handles in one
// terminal transaction with no revision advance, then rejects a replay as
// expired without applying anything again.
func TestMenuDeletionConfirmIsTerminalAndReplayExpired(t *testing.T) {
	ctx := context.Background()
	db := replayDB(t)
	repo := NewMenuRepository(db)
	token, handle := seedReplayMenu(t, repo, replayMessage,
		MenuState{Screen: "delete_confirm", Stack: []MenuScreen{"settings_root"}},
		MenuButton{Action: "delete_confirm", Target: "confirm"})

	view := flowView()
	profiles := &replayProfiles{db: db, view: &view, metrics: &replayMetrics{}}
	memStore := &replayStore{MenuStore: repo}
	transport := &replayTransport{}
	handler := newReplayHandler(t, memStore, profiles, transport)

	if err := handler.Handle(ctx, replayUpdate(1, replayMessage, handle)); err != nil {
		t.Fatalf("deletion confirm: %v", err)
	}
	if profiles.metrics.deletes != 1 {
		t.Fatalf("deletion requests = %d, want exactly one recorded request", profiles.metrics.deletes)
	}
	if got := countRows(t, db, `SELECT COUNT(*) FROM replay_probe WHERE id=? AND value='delete'`, replayUserID); got != 1 {
		t.Fatalf("deletion probe rows = %d, want the request recorded in the terminal transaction", got)
	}
	if got := countRows(t, db, `SELECT COUNT(*) FROM telegram_menus WHERE token=?`, token); got != 0 {
		t.Fatalf("menu rows = %d, want the acting menu removed", got)
	}
	if got := countRows(t, db, `SELECT COUNT(*) FROM telegram_menu_buttons WHERE menu_token=?`, token); got != 0 {
		t.Fatalf("handle rows = %d, want every handle removed", got)
	}
	if memStore.advances != 0 {
		t.Fatalf("advance calls = %d, want no revision advance for a terminal deletion", memStore.advances)
	}
	if memStore.removes != 1 {
		t.Fatalf("remove calls = %d, want one terminal removal", memStore.removes)
	}
	answers, edits, sends := transport.snapshot()
	if len(answers) != 1 || answers[0] != "" {
		t.Fatalf("answers = %q, want one empty acknowledgement before the terminal write", answers)
	}
	if len(edits) != 1 || edits[0].kind != "text" || edits[0].text != MenuDeletionRecordedText || edits[0].markup != nil {
		t.Fatalf("edits = %+v, want one final edit with the deletion text and no keyboard", edits)
	}
	if len(sends) != 0 {
		t.Fatalf("notices = %q, want none when the final edit succeeds", sends)
	}

	// The handle rows are gone, so a repeated confirmation cannot resolve.
	if err := handler.Handle(ctx, replayUpdate(2, replayMessage, handle)); err != nil {
		t.Fatalf("replayed confirmation must be answered, not retried: %v", err)
	}
	if profiles.metrics.deletes != 1 {
		t.Fatalf("deletion requests = %d after replay, want no second request", profiles.metrics.deletes)
	}
	answers, editsAfterReplay, sendsAfterReplay := transport.snapshot()
	if len(answers) != 2 || answers[1] != MenuExpiredText {
		t.Fatalf("answers = %q, want the replay answered as expired", answers)
	}
	if len(editsAfterReplay) != len(edits) {
		t.Fatalf("edits = %d after replay, want no edit", len(editsAfterReplay))
	}
	if len(sendsAfterReplay) != len(sends) {
		t.Fatalf("notices = %d after replay, want none", len(sendsAfterReplay))
	}
}

// TestMenuDeletionTransactionFailureRecordsNothing proves a failed terminal
// transaction rolls the deletion request back and leaves the acting menu
// pressable, with no edit, one answer, and one truthful notice.
func TestMenuDeletionTransactionFailureRecordsNothing(t *testing.T) {
	ctx := context.Background()
	db := replayDB(t)
	repo := NewMenuRepository(db)
	token, handle := seedReplayMenu(t, repo, replayMessage,
		MenuState{Screen: "delete_confirm", Stack: []MenuScreen{"settings_root"}},
		MenuButton{Action: "delete_confirm", Target: "confirm"})

	failure := errors.New("menu removal failed")
	view := flowView()
	profiles := &replayProfiles{db: db, view: &view, metrics: &replayMetrics{}}
	memStore := &replayStore{MenuStore: repo, removeErr: failure}
	transport := &replayTransport{}
	handler := newReplayHandler(t, memStore, profiles, transport)

	err := handler.Handle(ctx, replayUpdate(3, replayMessage, handle))
	if !errors.Is(err, failure) {
		t.Fatalf("handler error = %v, want the terminal transaction failure", err)
	}
	if profiles.metrics.deletes != 1 {
		t.Fatalf("deletion attempts = %d, want the request attempted inside the transaction", profiles.metrics.deletes)
	}
	if got := countRows(t, db, `SELECT COUNT(*) FROM replay_probe WHERE id=?`, replayUserID); got != 0 {
		t.Fatalf("deletion probe rows = %d, want the request rolled back", got)
	}
	if got := countRows(t, db, `SELECT COUNT(*) FROM telegram_menus WHERE token=?`, token); got != 1 {
		t.Fatalf("menu rows = %d, want the acting menu preserved", got)
	}
	if got := countRows(t, db, `SELECT COUNT(*) FROM telegram_menu_buttons WHERE menu_token=?`, token); got != 1 {
		t.Fatalf("handle rows = %d, want the handle preserved", got)
	}
	if memStore.advances != 0 || memStore.removes != 1 {
		t.Fatalf("advances = %d, removes = %d, want no revision advance and one attempted removal",
			memStore.advances, memStore.removes)
	}
	answers, edits, sends := transport.snapshot()
	if len(answers) != 1 || answers[0] != "" {
		t.Fatalf("answers = %q, want one acknowledgement before the failed write", answers)
	}
	if len(edits) != 0 {
		t.Fatalf("edits = %+v, want none for an uncommitted deletion", edits)
	}
	if len(sends) != 1 || sends[0] != MenuDeleteConfirmFailedText {
		t.Fatalf("notices = %q, want one truthful deletion-failure notice", sends)
	}
	if _, _, err := repo.Resolve(ctx, nil, handle, MenuBinding{
		UserID: replayUserID, ChatID: replayChatID, MessageID: replayMessage, Private: true, Accessible: true,
	}, fixedNow); err != nil {
		t.Fatalf("the acting handle must stay usable after the rollback: %v", err)
	}
}

// TestMenuCrossMenuTypedWriteAndRestartExpireCallbacks proves an older menu
// cannot act after a second menu opens, a typed write expires the open menu,
// and a callback issued before a restart stays stale across a new handler and
// repository over the same durable database.
func TestMenuCrossMenuTypedWriteAndRestartExpireCallbacks(t *testing.T) {
	ctx := context.Background()
	db := replayDB(t)
	repo := NewMenuRepository(db)
	button := MenuButton{Action: "navigate", Target: "screen:alerts"}

	oldToken, oldHandle := seedReplayMenu(t, repo, 76, MenuState{Screen: "settings_root"}, button)
	// Opening a second menu in the same chat expires the first one.
	secondToken, secondHandle := seedReplayMenu(t, repo, 77, MenuState{Screen: "settings_root"}, button)
	if oldToken == secondToken {
		t.Fatal("expected two distinct menu tokens")
	}

	view := flowView()
	profiles := &replayProfiles{db: db, view: &view, metrics: &replayMetrics{}}
	memStore := &replayStore{MenuStore: repo}
	transport := &replayTransport{}
	handler := newReplayHandler(t, memStore, profiles, transport)

	// The older menu was expired when the second menu was created.
	if err := handler.Handle(ctx, replayUpdate(4, 76, oldHandle)); err != nil {
		t.Fatalf("stale old-menu press must be answered: %v", err)
	}
	answers, edits, sends := transport.snapshot()
	if len(answers) != 1 || answers[0] != MenuExpiredText {
		t.Fatalf("answers = %q, want the older menu answered as expired", answers)
	}
	if memStore.advances != 0 || len(edits) != 0 || len(sends) != 0 {
		t.Fatalf("advances = %d, edits = %d, notices = %d, want no change",
			memStore.advances, len(edits), len(sends))
	}

	// The second menu still acts and rotates its handles.
	if err := handler.Handle(ctx, replayUpdate(5, 77, secondHandle)); err != nil {
		t.Fatalf("second menu press: %v", err)
	}
	if memStore.advances != 1 {
		t.Fatalf("advances = %d, want one committed menu transition", memStore.advances)
	}
	rotated := currentHandle(t, db, secondToken)

	// Restart: a new repository and handler over the same database keep the
	// rotated handle valid, while the pre-advance handle stays stale.
	restartedRepo := NewMenuRepository(db)
	restartedStore := &replayStore{MenuStore: restartedRepo}
	restartedTransport := &replayTransport{}
	restarted := newReplayHandler(t, restartedStore, profiles, restartedTransport)
	if err := restarted.Handle(ctx, replayUpdate(6, 77, secondHandle)); err != nil {
		t.Fatalf("pre-advance replay after restart: %v", err)
	}
	if restartedStore.advances != 0 {
		t.Fatalf("advances = %d, want the pre-advance handle rejected after restart", restartedStore.advances)
	}
	if answers, edits, sends := restartedTransport.snapshot(); len(answers) != 1 || answers[0] != MenuExpiredText ||
		len(edits) != 0 || len(sends) != 0 {
		t.Fatalf("restart stale answers = %q, edits = %d, notices = %d, want only the expiry answer",
			answers, len(edits), len(sends))
	}
	if err := restarted.Handle(ctx, replayUpdate(7, 77, rotated)); err != nil {
		t.Fatalf("rotated handle after restart: %v", err)
	}
	if restartedStore.advances != 1 {
		t.Fatalf("advances = %d, want the durable rotated handle to act once after restart", restartedStore.advances)
	}

	// A compatible typed write expires every open menu in its own transaction.
	latest := currentHandle(t, db, secondToken)
	if err := restartedRepo.Transact(ctx, func(tx *sql.Tx) error {
		return restartedRepo.ExpireOthers(ctx, tx, replayUserID, "", fixedNow)
	}); err != nil {
		t.Fatal(err)
	}
	editsBefore := len(replayEdits(t, restartedTransport))
	if err := restarted.Handle(ctx, replayUpdate(8, 77, latest)); err != nil {
		t.Fatalf("press after typed write: %v", err)
	}
	answers, editsAfter, sendsAfter := restartedTransport.snapshot()
	if len(answers) != 3 || answers[2] != MenuExpiredText {
		t.Fatalf("answers = %q, want the typed-write expiry answered last", answers)
	}
	if len(editsAfter) != editsBefore || len(sendsAfter) != 0 {
		t.Fatalf("edits = %d, notices = %d, want no edit or notice for the expired press",
			len(editsAfter), len(sendsAfter))
	}
	if restartedStore.advances != 1 {
		t.Fatalf("advances = %d after typed write, want no second transition", restartedStore.advances)
	}

	// A further restart over the same database still rejects the stale handle.
	finalRepo := NewMenuRepository(db)
	finalTransport := &replayTransport{}
	final := newReplayHandler(t, finalRepo, profiles, finalTransport)
	if err := final.Handle(ctx, replayUpdate(9, 77, latest)); err != nil {
		t.Fatalf("stale callback after final restart: %v", err)
	}
	if answers, edits, sends := finalTransport.snapshot(); len(answers) != 1 || answers[0] != MenuExpiredText ||
		len(edits) != 0 || len(sends) != 0 {
		t.Fatalf("final restart answers = %q, edits = %d, notices = %d, want only the expiry answer",
			answers, len(edits), len(sends))
	}
}

// TestMenuNoOpCallbackAnswersOnceWithoutWrite proves a callback whose action
// would change nothing answers once with the short toast and issues no
// transaction, write, edit, or notice.
func TestMenuNoOpCallbackAnswersOnceWithoutWrite(t *testing.T) {
	events := []string{}
	handler, store, transport, profiles := newFailureMenuHandler(t, &events, nil)
	store.menu.State = MenuState{Screen: "silence"}
	store.button = MenuButton{Action: "set_profile_silence", Target: "home:on"}
	profiles.view.Profiles = []MenuProfile{{Name: "home"}}

	if err := handler.Handle(context.Background(), failureMenuUpdate(20)); err != nil {
		t.Fatalf("no-op callback: %v", err)
	}
	if transport.answerCalls != 1 || len(transport.answerTexts) != 1 || transport.answerTexts[0] != MenuCurrentToast {
		t.Fatalf("answers = %q, want exactly one already-current toast", transport.answerTexts)
	}
	if store.transactCalls != 0 || store.advanceCalls != 0 || profiles.applies != 0 {
		t.Fatalf("transactions = %d, advances = %d, applies = %d, want no write",
			store.transactCalls, store.advanceCalls, profiles.applies)
	}
	if transport.editCalls != 0 || transport.sendCalls != 0 {
		t.Fatalf("edits = %d, notices = %d, want none for a no-op callback", transport.editCalls, transport.sendCalls)
	}
}
