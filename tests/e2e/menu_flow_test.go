package e2e_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"path"
	"strings"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/app"
	"energy-mk/internal/clock"
	"energy-mk/internal/config"
	"energy-mk/internal/store"
	"energy-mk/internal/telegram"
)

// This file implements change task 6.1: a fake-Telegram end-to-end flow driven
// through the real composed router, menu repository, and profile adapter. No
// live API, real database, deploy, or network access is involved.

const (
	menuFlowUserID = int64(9876)
	menuFlowChatID = int64(888123)
	menuFlowToken  = "123:menu-e2e-token"
	menuFlowNowUTC = "2026-11-21T10:00:00Z"
	menuFlowQueue  = "1.1"
)

type menuFlowCall struct {
	Method string
	Body   map[string]json.RawMessage
}

// menuFlowTransport is a fake Bot API endpoint. It records every method and
// body and answers only the methods the interactive flow is allowed to use.
type menuFlowTransport struct {
	mu        sync.Mutex
	calls     []menuFlowCall
	nextMsgID int64
	// answerBarrier optionally holds callback acknowledgements so a test can
	// prove two presses resolved the same revision before either advances it.
	// The handler acknowledges after validation and before the write
	// transaction, so the fake Bot API is the established seam for that step.
	answerBarrier *callbackBarrier
	// failEdits makes the next N edit calls answer HTTP 400, the non-retryable
	// API error class, so a test can prove the committed state and the stale
	// visible message diverge without pretending the edit succeeded.
	failEdits int
}

func (t *menuFlowTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	if request.URL.Host != "api.telegram.org" {
		return nil, fmt.Errorf("fake menu transport: unexpected host %q", request.URL.Host)
	}
	method := path.Base(request.URL.Path)
	body, err := io.ReadAll(io.LimitReader(request.Body, 1<<20))
	if err != nil {
		return nil, fmt.Errorf("fake menu transport: read %s: %w", method, err)
	}
	call := menuFlowCall{Method: method, Body: make(map[string]json.RawMessage)}
	if len(body) > 0 {
		if err := json.Unmarshal(body, &call.Body); err != nil {
			return nil, fmt.Errorf("fake menu transport: decode %s: %w", method, err)
		}
	}
	t.mu.Lock()
	t.calls = append(t.calls, call)
	reply := []byte(`{"ok":true,"result":true}`)
	failEdit := false
	switch method {
	case "sendMessage":
		var chatID int64
		_ = json.Unmarshal(call.Body["chat_id"], &chatID)
		t.nextMsgID++
		reply = []byte(fmt.Sprintf(
			`{"ok":true,"result":{"message_id":%d,"chat":{"id":%d,"type":"private"}}}`,
			t.nextMsgID, chatID))
	case "getUpdates":
		reply = []byte(`{"ok":true,"result":[]}`)
	case "editMessageText", "editMessageReplyMarkup":
		if t.failEdits > 0 {
			t.failEdits--
			failEdit = true
		}
	}
	t.mu.Unlock()
	if failEdit {
		return &http.Response{
			StatusCode: http.StatusBadRequest,
			Status:     "400 Bad Request",
			Header:     http.Header{"Content-Type": {"application/json"}},
			Body:       io.NopCloser(bytes.NewReader([]byte(`{"ok":false,"error_code":400,"description":"fake edit failure"}`))),
			Request:    request,
		}, nil
	}
	return &http.Response{
		StatusCode: http.StatusOK,
		Status:     "200 OK",
		Header:     http.Header{"Content-Type": {"application/json"}},
		Body:       io.NopCloser(bytes.NewReader(reply)),
		Request:    request,
	}, nil
}

func (t *menuFlowTransport) snapshot() []menuFlowCall {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]menuFlowCall(nil), t.calls...)
}

func menuFlowString(t *testing.T, call menuFlowCall, field string) string {
	t.Helper()
	var value string
	if err := json.Unmarshal(call.Body[field], &value); err != nil {
		t.Fatalf("%s has no string %q: %v", call.Method, field, err)
	}
	return value
}

func menuFlowInt64(t *testing.T, call menuFlowCall, field string) int64 {
	t.Helper()
	var value int64
	if err := json.Unmarshal(call.Body[field], &value); err != nil {
		t.Fatalf("%s has no integer %q: %v", call.Method, field, err)
	}
	return value
}

type menuFlow struct {
	t         *testing.T
	ctx       context.Context
	db        *sql.DB
	pipe      *app.Pipeline
	api       *menuFlowTransport
	now       time.Time
	messageID int64
	updateID  int64
}

func newMenuFlow(t *testing.T) *menuFlow {
	t.Helper()
	ctx := context.Background()
	now, err := time.Parse(time.RFC3339, menuFlowNowUTC)
	if err != nil {
		t.Fatalf("parse frozen time: %v", err)
	}
	cfg := config.Config{
		DBPath:             t.TempDir() + "/menu-flow.db",
		ScheduleSource:     config.ScheduleSourceMiyinvertor,
		TelegramBotToken:   menuFlowToken,
		SessionKey:         "menu-e2e-session-key-with-entropy",
		TOTPEncryptionKey:  "menu-e2e-totp-encryption-key-32-bytes",
		EvalInterval:       time.Minute,
		FetchRecency:       15 * time.Minute,
		MaxPublicationAge:  24 * time.Hour,
		RestorationWindow:  15 * time.Minute,
		DeliveryRetention:  180 * 24 * time.Hour,
		AggregateRetention: 730 * 24 * time.Hour,
	}
	db, err := store.Open(ctx, cfg.DBPath)
	if err != nil {
		t.Fatalf("open fake database: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	seedClearEmergency(t, db, now)
	api := &menuFlowTransport{}
	pipe, err := app.NewPipeline(ctx, app.PipelineDeps{
		Config: cfg, DB: db, Clock: clock.NewFakeClock(now),
		HTTPClient: &http.Client{Transport: api},
	})
	if err != nil {
		t.Fatalf("build composed pipeline: %v", err)
	}
	return &menuFlow{t: t, ctx: ctx, db: db, pipe: pipe, api: api, now: now}
}

// start runs /start through the real router. The router creates the profile,
// sends the initial text, binds its message id, and attaches the keyboard.
func (f *menuFlow) start(t *testing.T) {
	t.Helper()
	f.updateID++
	update := telegram.Update{
		UpdateID: f.updateID,
		Message: &telegram.Message{
			MessageID: 1,
			From: &telegram.User{
				ID: menuFlowUserID, FirstName: "Тест", Username: "menu_e2e", LanguageCode: "uk",
			},
			Chat: telegram.Chat{ID: menuFlowChatID, Type: "private"},
			Text: "/start", Date: f.now.Unix(),
		},
	}
	if err := f.pipe.HandleUpdate(f.ctx, update); err != nil {
		t.Fatalf("dispatch /start: %v", err)
	}
	calls := f.api.snapshot()
	var send, attach *menuFlowCall
	for i := range calls {
		switch calls[i].Method {
		case "sendMessage":
			if send == nil {
				send = &calls[i]
			}
		case "editMessageReplyMarkup":
			if attach == nil {
				attach = &calls[i]
			}
		}
	}
	if send == nil || attach == nil {
		t.Fatalf("initial bind calls = %#v, want sendMessage and editMessageReplyMarkup", calls)
	}
	if !strings.Contains(menuFlowString(t, *send, "text"), "Розклад відключень") {
		t.Fatalf("initial text = %q, want the /start introduction", menuFlowString(t, *send, "text"))
	}
	if got := menuFlowInt64(t, *attach, "message_id"); got <= 0 {
		t.Fatalf("attached message id = %d, want the bound send result", got)
	}
	f.messageID = menuFlowInt64(t, *attach, "message_id")
	if _, ok := attach.Body["reply_markup"]; !ok {
		t.Fatal("initial keyboard attach omitted reply_markup")
	}
}

// command dispatches one plain text command through the real router. It binds
// the menu message the command opened, if any, so later callbacks edit the
// current surface instead of a stale one.
func (f *menuFlow) command(t *testing.T, text string) {
	t.Helper()
	before := len(f.api.snapshot())
	f.updateID++
	update := telegram.Update{
		UpdateID: f.updateID,
		Message: &telegram.Message{
			MessageID: f.messageID,
			From: &telegram.User{
				ID: menuFlowUserID, FirstName: "Тест", Username: "menu_e2e", LanguageCode: "uk",
			},
			Chat: telegram.Chat{ID: menuFlowChatID, Type: "private"},
			Text: text, Date: f.now.Unix(),
		},
	}
	if err := f.pipe.HandleUpdate(f.ctx, update); err != nil {
		t.Fatalf("dispatch %s: %v", text, err)
	}
	for _, call := range f.api.snapshot()[before:] {
		if call.Method == "editMessageReplyMarkup" {
			if got := menuFlowInt64(t, call, "message_id"); got > 0 {
				f.messageID = got
			}
		}
	}
}

// handle returns the current revision's server-issued handle for one action.
func (f *menuFlow) handle(t *testing.T, action, target string) string {
	t.Helper()
	query := `
SELECT b.handle FROM telegram_menu_buttons b
WHERE b.menu_token = (SELECT token FROM telegram_menus WHERE user_id=? ORDER BY created_at DESC, rowid DESC LIMIT 1)
  AND b.issued_revision = (SELECT revision FROM telegram_menus WHERE user_id=? ORDER BY created_at DESC, rowid DESC LIMIT 1)
  AND b.action=? AND b.target=?
ORDER BY b.rowid LIMIT 1`
	var handle string
	if err := f.db.QueryRowContext(f.ctx, query, menuFlowUserID, menuFlowUserID, action, target).Scan(&handle); err != nil {
		t.Fatalf("find current handle for %s %s: %v", action, target, err)
	}
	return handle
}

// press delivers one callback for the current bound menu message and asserts
// the documented wire order: one empty acknowledgement, then one edit.
func (f *menuFlow) press(t *testing.T, action, target string) {
	t.Helper()
	handle := f.handle(t, action, target)
	before := len(f.api.snapshot())
	f.updateID++
	callbackID := fmt.Sprintf("cbq-%d", f.updateID)
	update := telegram.Update{
		UpdateID: f.updateID,
		CallbackQuery: &telegram.CallbackQuery{
			ID: callbackID,
			From: &telegram.User{
				ID: menuFlowUserID, FirstName: "Тест", Username: "menu_e2e", LanguageCode: "uk",
			},
			Message: &telegram.Message{
				MessageID: f.messageID,
				Chat:      telegram.Chat{ID: menuFlowChatID, Type: "private"},
				Date:      f.now.Unix(),
			},
			Data: "v1:" + handle,
		},
	}
	if err := f.pipe.HandleUpdate(f.ctx, update); err != nil {
		t.Fatalf("dispatch callback %s %s: %v", action, target, err)
	}
	calls := f.api.snapshot()[before:]
	if len(calls) == 0 || calls[0].Method != "answerCallbackQuery" {
		t.Fatalf("%s %s first call = %#v, want answerCallbackQuery", action, target, calls)
	}
	if got := menuFlowString(t, calls[0], "callback_query_id"); got != callbackID {
		t.Fatalf("ack id = %q, want %q", got, callbackID)
	}
	if _, ok := calls[0].Body["text"]; ok {
		t.Fatalf("successful ack must not carry a toast: %#v", calls[0].Body)
	}
	edits := 0
	for _, call := range calls {
		switch call.Method {
		case "editMessageText", "editMessageReplyMarkup":
			edits++
			if got := menuFlowInt64(t, call, "message_id"); got != f.messageID {
				t.Fatalf("edit message id = %d, want %d", got, f.messageID)
			}
		}
	}
	if edits != 1 {
		t.Fatalf("%s %s edits = %d, want exactly one; calls = %#v", action, target, edits, calls)
	}
}

func (f *menuFlow) lastEditText(t *testing.T) string {
	t.Helper()
	calls := f.api.snapshot()
	for i := len(calls) - 1; i >= 0; i-- {
		if calls[i].Method == "editMessageText" {
			return menuFlowString(t, calls[i], "text")
		}
	}
	t.Fatal("no editMessageText call recorded")
	return ""
}

func (f *menuFlow) profileString(t *testing.T, column string) sql.NullString {
	t.Helper()
	var value sql.NullString
	query := fmt.Sprintf(`SELECT %s FROM profiles WHERE user_id=? AND active=1`, column)
	if err := f.db.QueryRowContext(f.ctx, query, menuFlowUserID).Scan(&value); err != nil {
		t.Fatalf("read profile %s: %v", column, err)
	}
	return value
}

func (f *menuFlow) profileInt(t *testing.T, column string) int {
	t.Helper()
	var value int
	query := fmt.Sprintf(`SELECT %s FROM profiles WHERE user_id=? AND active=1`, column)
	if err := f.db.QueryRowContext(f.ctx, query, menuFlowUserID).Scan(&value); err != nil {
		t.Fatalf("read profile %s: %v", column, err)
	}
	return value
}

func (f *menuFlow) assertNoExtraNotices(t *testing.T) {
	t.Helper()
	for _, call := range f.api.snapshot() {
		if call.Method == "sendMessage" && strings.Contains(menuFlowString(t, call, "text"), "Відкрийте /config") {
			t.Fatalf("unexpected failure notice: %q", menuFlowString(t, call, "text"))
		}
	}
}

// TestMenuFlowEndToEnd exercises the whole guided surface over the fake Bot
// API: /start, region/operator/queue, settings root, alerts, lead, quiet
// hours, the per-profile silence toggle, emergency bypass, and the two-step
// deletion confirmation.
func TestMenuFlowEndToEnd(t *testing.T) {
	f := newMenuFlow(t)
	f.start(t)

	// Guided scope: the first region and operator are source-derived buttons.
	f.press(t, "set_region", f.regionTarget(t))
	f.press(t, "set_operator", f.operatorTarget(t))
	f.press(t, "set_queue", "queue:"+menuFlowQueue)
	if got := f.profileString(t, "queue_key"); !got.Valid || got.String != menuFlowQueue {
		t.Fatalf("queue = %#v, want %q", got, menuFlowQueue)
	}

	// Settings root -> alerts. New profiles default to every alert enabled, so
	// "on" would be a no-op toast; "off" is the genuinely changing action here.
	f.press(t, "navigate", "screen:alerts")
	f.press(t, "set_all_alerts", "off")
	for _, column := range []string{
		"alert_prewarning", "alert_start", "alert_change", "alert_cancel",
		"alert_restoration", "alert_tomorrow_publication", "alert_tomorrow_revision",
	} {
		if got := f.profileInt(t, column); got != 0 {
			t.Fatalf("%s = %d, want 0", column, got)
		}
	}
	f.pressBackToRoot(t)

	// Lead: navigate to the lead screen first, then press an absolute choice
	// that is actually offered there and verify it.
	f.press(t, "navigate", "screen:lead")
	leadAction, leadTarget := f.leadChoice(t)
	f.press(t, leadAction, leadTarget)
	var wantLead int
	if _, err := fmt.Sscanf(strings.TrimPrefix(leadTarget, "minutes:"), "%d", &wantLead); err != nil {
		t.Fatalf("parse lead target %q: %v", leadTarget, err)
	}
	if got := f.profileInt(t, "lead_minutes"); got != wantLead {
		t.Fatalf("lead = %d, want %d", got, wantLead)
	}
	f.pressBackToRoot(t)

	// Exact Kyiv quiet hours 23:00-07:00.
	f.press(t, "navigate", "screen:quiet_start_hour")
	f.press(t, "set_quiet_hour", "hour:23")
	f.press(t, "set_quiet_minute", "minute:00")
	f.press(t, "set_quiet_hour", "hour:07")
	f.press(t, "set_quiet_minute", "minute:00")
	if got := f.profileString(t, "dnd_start"); !got.Valid || got.String != "23:00" {
		t.Fatalf("dnd_start = %#v, want 23:00", got)
	}
	if got := f.profileString(t, "dnd_end"); !got.Valid || got.String != "07:00" {
		t.Fatalf("dnd_end = %#v, want 07:00", got)
	}

	// Per-profile silence: /silence opens its own menu and toggling the Home
	// slot must not touch quiet hours.
	f.command(t, "/silence")
	f.press(t, "set_profile_silence", "home:off")
	if got := f.profileInt(t, "notifications_enabled"); got != 0 {
		t.Fatalf("notifications_enabled = %d, want 0 after silencing Home", got)
	}
	if got := f.profileString(t, "dnd_start"); !got.Valid || got.String != "23:00" {
		t.Fatalf("silence changed quiet hours: dnd_start = %#v", got)
	}
	f.press(t, "set_profile_silence", "home:on")
	if got := f.profileInt(t, "notifications_enabled"); got != 1 {
		t.Fatalf("notifications_enabled = %d, want 1 after unsilencing Home", got)
	}
	f.command(t, "/config")

	// Emergency bypass.
	f.press(t, "set_emergency", "on")
	if got := f.profileInt(t, "emergency_bypass"); got != 1 {
		t.Fatalf("emergency_bypass = %d, want 1", got)
	}

	// Deletion: the first step only navigates; confirmation is terminal.
	if got := f.profileInt(t, "deletion_requested"); got != 0 {
		t.Fatal("deletion first step changed profile state")
	}
	f.press(t, "delete_request", "screen:delete_confirm")
	if got := f.profileInt(t, "deletion_requested"); got != 0 {
		t.Fatal("deletion confirmation screen changed profile state")
	}
	f.press(t, "delete_confirm", "confirm")
	if got := f.profileInt(t, "deletion_requested"); got != 1 {
		t.Fatal("deletion confirmation did not record the request")
	}
	if got := testutilMenuCount(t, f.db, `SELECT COUNT(*) FROM telegram_menus`); got != 0 {
		t.Fatalf("menus after deletion = %d, want 0", got)
	}
	if got := testutilMenuCount(t, f.db, `SELECT COUNT(*) FROM telegram_menu_buttons`); got != 0 {
		t.Fatalf("menu handles after deletion = %d, want 0", got)
	}
	if text := f.lastEditText(t); !strings.Contains(text, "Запит на видалення записано") {
		t.Fatalf("final edit = %q, want the recorded-deletion notice", text)
	}
	f.assertNoExtraNotices(t)
}

func (f *menuFlow) pressBackToRoot(t *testing.T) {
	t.Helper()
	for attempt := 0; attempt < 5; attempt++ {
		var screen string
		err := f.db.QueryRowContext(f.ctx,
			`SELECT screen FROM telegram_menus WHERE user_id=? ORDER BY created_at DESC, rowid DESC LIMIT 1`,
			menuFlowUserID).Scan(&screen)
		if err != nil {
			t.Fatalf("read current menu screen: %v", err)
		}
		if screen == "settings_root" {
			return
		}
		query := `
SELECT b.target FROM telegram_menu_buttons b
WHERE b.menu_token = (SELECT token FROM telegram_menus WHERE user_id=? ORDER BY created_at DESC, rowid DESC LIMIT 1)
  AND b.issued_revision = (SELECT revision FROM telegram_menus WHERE user_id=? ORDER BY created_at DESC, rowid DESC LIMIT 1)
  AND b.action='back' ORDER BY b.rowid LIMIT 1`
		var target string
		if err := f.db.QueryRowContext(f.ctx, query, menuFlowUserID, menuFlowUserID).Scan(&target); err != nil {
			t.Fatalf("find back button on %s: %v", screen, err)
		}
		f.press(t, "back", target)
	}
	t.Fatal("could not navigate back to settings_root")
}

func (f *menuFlow) regionTarget(t *testing.T) string {
	t.Helper()
	return f.firstTarget(t, "set_region", "region:")
}

func (f *menuFlow) operatorTarget(t *testing.T) string {
	t.Helper()
	return f.firstTarget(t, "set_operator", "operator:")
}

func (f *menuFlow) firstTarget(t *testing.T, action, prefix string) string {
	t.Helper()
	query := `
SELECT b.target FROM telegram_menu_buttons b
WHERE b.menu_token = (SELECT token FROM telegram_menus WHERE user_id=? ORDER BY created_at DESC, rowid DESC LIMIT 1)
  AND b.issued_revision = (SELECT revision FROM telegram_menus WHERE user_id=? ORDER BY created_at DESC, rowid DESC LIMIT 1)
  AND b.action=? AND b.target LIKE ?
ORDER BY b.rowid LIMIT 1`
	var target string
	if err := f.db.QueryRowContext(f.ctx, query, menuFlowUserID, menuFlowUserID, action, prefix+"%").Scan(&target); err != nil {
		t.Fatalf("find %s target: %v", action, err)
	}
	return target
}

func (f *menuFlow) leadChoice(t *testing.T) (string, string) {
	t.Helper()
	for _, action := range []string{"set_lead", "step_lead"} {
		query := `
SELECT b.action, b.target FROM telegram_menu_buttons b
WHERE b.menu_token = (SELECT token FROM telegram_menus WHERE user_id=? ORDER BY created_at DESC, rowid DESC LIMIT 1)
  AND b.issued_revision = (SELECT revision FROM telegram_menus WHERE user_id=? ORDER BY created_at DESC, rowid DESC LIMIT 1)
  AND b.action=? ORDER BY b.rowid LIMIT 1`
		var actionName, target string
		err := f.db.QueryRowContext(f.ctx, query, menuFlowUserID, menuFlowUserID, action).Scan(&actionName, &target)
		if err == nil {
			return actionName, target
		}
		if err != sql.ErrNoRows {
			t.Fatalf("find lead choice: %v", err)
		}
	}
	t.Fatal("lead screen offered no absolute lead choice")
	return "", ""
}

func testutilMenuCount(t *testing.T, db *sql.DB, query string) int {
	t.Helper()
	var count int
	if err := db.QueryRow(query).Scan(&count); err != nil {
		t.Fatalf("count %q: %v", query, err)
	}
	return count
}
