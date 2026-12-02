package app

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/telegram"
)

// This file covers change tasks 4.5 and 4.6 against the composed pipeline: a
// bare /dnd must open the shared menu on its quiet-hours screen, /silence is an
// absolute per-profile toggle that accepts no duration argument and leaves
// quiet hours unchanged, and the published command menu must contain exactly
// the supported commands with no administrative or inline actions.

type interactiveCommandSend struct {
	ChatID int64
	Text   string
}

type interactiveCommandEdit struct {
	Method    string
	ChatID    int64
	MessageID int64
	Text      string
	Markup    *telegram.InlineKeyboardMarkup
}

// interactiveCommandTransport fakes both the Ranok and Telegram HTTP surfaces
// and records the exact wire payloads the pipeline publishes.
type interactiveCommandTransport struct {
	t *testing.T

	mu        sync.Mutex
	sends     []interactiveCommandSend
	edits     []interactiveCommandEdit
	envelope  map[string]json.RawMessage
	commands  []map[string]json.RawMessage
	calls     map[string]int
	messageID int64
}

func (f *interactiveCommandTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	if request.URL.Host != "api.telegram.org" {
		return nil, fmt.Errorf("fake transport: unexpected host %q", request.URL.Host)
	}
	method := filepath.Base(request.URL.Path)
	f.mu.Lock()
	if f.calls == nil {
		f.calls = make(map[string]int)
	}
	f.calls[method]++
	f.mu.Unlock()

	switch method {
	case "setMyCommands":
		var envelope map[string]json.RawMessage
		if err := json.NewDecoder(request.Body).Decode(&envelope); err != nil {
			return nil, fmt.Errorf("fake transport: decode setMyCommands: %w", err)
		}
		var commands []map[string]json.RawMessage
		if err := json.Unmarshal(envelope["commands"], &commands); err != nil {
			return nil, fmt.Errorf("fake transport: decode commands: %w", err)
		}
		f.mu.Lock()
		f.envelope = envelope
		f.commands = commands
		f.mu.Unlock()
		return interactiveCommandResponse(request, http.StatusOK, []byte(`{"ok":true,"result":true}`)), nil
	case "sendMessage":
		var body struct {
			ChatID int64  `json:"chat_id"`
			Text   string `json:"text"`
		}
		if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
			return nil, fmt.Errorf("fake transport: decode sendMessage: %w", err)
		}
		f.mu.Lock()
		f.sends = append(f.sends, interactiveCommandSend{ChatID: body.ChatID, Text: body.Text})
		f.messageID++
		messageID := f.messageID
		f.mu.Unlock()
		result := fmt.Sprintf(`{"ok":true,"result":{"message_id":%d,"chat":{"id":%d}}}`, messageID, body.ChatID)
		return interactiveCommandResponse(request, http.StatusOK, []byte(result)), nil
	case "editMessageText", "editMessageReplyMarkup":
		var body struct {
			ChatID      int64                          `json:"chat_id"`
			MessageID   int64                          `json:"message_id"`
			Text        string                         `json:"text"`
			ReplyMarkup *telegram.InlineKeyboardMarkup `json:"reply_markup"`
		}
		if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
			return nil, fmt.Errorf("fake transport: decode %s: %w", method, err)
		}
		f.mu.Lock()
		f.edits = append(f.edits, interactiveCommandEdit{
			Method: method, ChatID: body.ChatID, MessageID: body.MessageID,
			Text: body.Text, Markup: body.ReplyMarkup,
		})
		f.mu.Unlock()
		return interactiveCommandResponse(request, http.StatusOK, []byte(`{"ok":true,"result":true}`)), nil
	case "answerCallbackQuery":
		return interactiveCommandResponse(request, http.StatusOK, []byte(`{"ok":true,"result":true}`)), nil
	case "getUpdates":
		return interactiveCommandResponse(request, http.StatusOK, []byte(`{"ok":true,"result":[]}`)), nil
	default:
		return nil, fmt.Errorf("fake transport: unexpected telegram method %q", method)
	}
}

func interactiveCommandResponse(request *http.Request, status int, body []byte) *http.Response {
	return &http.Response{
		StatusCode: status,
		Status:     fmt.Sprintf("%d %s", status, http.StatusText(status)),
		Header:     http.Header{"Content-Type": {"application/json"}},
		Body:       io.NopCloser(bytes.NewReader(body)),
		Request:    request,
	}
}

func (f *interactiveCommandTransport) sentTexts() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, 0, len(f.sends))
	for _, send := range f.sends {
		out = append(out, send.Text)
	}
	return out
}

func (f *interactiveCommandTransport) lastEdit() (interactiveCommandEdit, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.edits) == 0 {
		return interactiveCommandEdit{}, false
	}
	return f.edits[len(f.edits)-1], true
}

func (f *interactiveCommandTransport) commandPayload() (map[string]json.RawMessage, []map[string]json.RawMessage, int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.envelope, f.commands, f.calls["setMyCommands"]
}

type interactiveCommandFixture struct {
	t    *testing.T
	db   *sql.DB
	now  *clock.FakeClock
	fake *interactiveCommandTransport
	pipe *Pipeline
}

func newInteractiveCommandFixture(t *testing.T) *interactiveCommandFixture {
	t.Helper()
	cfg := pipelineConfig(t)
	db := openTestDB(t, cfg)
	now := clock.NewFakeClock(time.Date(2026, 11, 21, 9, 0, 0, 0, time.UTC))
	fake := &interactiveCommandTransport{t: t}
	pipe, err := NewPipeline(context.Background(), PipelineDeps{
		Config:     cfg,
		DB:         db,
		Clock:      now,
		HTTPClient: &http.Client{Transport: fake},
	})
	if err != nil {
		t.Fatalf("build pipeline: %v", err)
	}
	t.Cleanup(func() { _ = pipe.Close() })
	return &interactiveCommandFixture{t: t, db: db, now: now, fake: fake, pipe: pipe}
}

// seedConfiguredUser inserts one completed profile with a quiet-hours window
// already enabled, so command tests exercise an existing user rather than
// onboarding.
func (f *interactiveCommandFixture) seedConfiguredUser(userID int64) {
	f.t.Helper()
	stamp := formatTime(f.now.Now())
	exec := func(query string, args ...any) {
		f.t.Helper()
		if _, err := f.db.ExecContext(context.Background(), query, args...); err != nil {
			f.t.Fatalf("seed %q: %v", query, err)
		}
	}
	exec(`INSERT INTO users(id,chat_id,display_name,created_at,updated_at) VALUES (?,?,?,?,?)`,
		userID, userID, fmt.Sprintf("Користувач %d", userID), stamp, stamp)
	exec(`INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,dnd_start,dnd_end,created_at,updated_at)
VALUES (?,?,?,?,?,?,?,?,?)`,
		fmt.Sprintf("profile-%d", userID), userID, "mykolaiv", "mykolaivoblenergo", "1.1", "22:00", "06:00", stamp, stamp)
}

func (f *interactiveCommandFixture) dispatch(userID int64, text string) {
	f.t.Helper()
	err := f.pipe.HandleUpdate(context.Background(), telegram.Update{
		UpdateID: 1,
		Message: &telegram.Message{
			MessageID: 1,
			From:      &telegram.User{ID: userID, FirstName: "Тест"},
			Chat:      telegram.Chat{ID: userID, Type: "private"},
			Text:      text,
		},
	})
	if err != nil {
		f.t.Fatalf("handle %q: %v", text, err)
	}
}

// TestBareDNDOpensSharedMenuAtQuietHoursScreen proves task 4.5: a bare /dnd is
// answered by the shared interactive menu, not by a one-off text reply, and the
// menu opens at the quiet-hours screen.
func TestBareDNDOpensSharedMenuAtQuietHoursScreen(t *testing.T) {
	f := newInteractiveCommandFixture(t)
	const userID = int64(5601)
	f.seedConfiguredUser(userID)

	f.dispatch(userID, "/dnd")

	texts := f.fake.sentTexts()
	if len(texts) != 1 {
		t.Fatalf("/dnd sent %d messages, want exactly the one shared menu message", len(texts))
	}
	for _, want := range []string{
		"<b>Тихі години: початок</b>",
		"Поточне вікно: 22:00–06:00 (Київ).",
		"Виберіть годину початку.",
	} {
		if !strings.Contains(texts[0], want) {
			t.Fatalf("/dnd menu text is missing %q:\n%s", want, texts[0])
		}
	}

	edit, ok := f.fake.lastEdit()
	if !ok || edit.Method != "editMessageReplyMarkup" || edit.Markup == nil {
		t.Fatalf("/dnd did not attach the shared menu keyboard: %+v", edit)
	}
	var labels []string
	for _, row := range edit.Markup.InlineKeyboard {
		for _, button := range row {
			labels = append(labels, button.Text)
			if !strings.HasPrefix(button.CallbackData, "v1:") {
				t.Fatalf("quiet-hours button has unexpected callback data %q", button.CallbackData)
			}
		}
	}
	joined := strings.Join(labels, ",")
	for _, want := range []string{"00:00", "23:00", "Вимкнути тихі години"} {
		if !strings.Contains(joined, want) {
			t.Fatalf("quiet-hours keyboard is missing %q: %s", want, joined)
		}
	}

	var screen string
	var messageID sql.NullInt64
	if err := f.db.QueryRowContext(context.Background(),
		`SELECT screen, message_id FROM telegram_menus WHERE user_id = ? ORDER BY created_at DESC LIMIT 1`,
		userID).Scan(&screen, &messageID); err != nil {
		t.Fatalf("load opened menu: %v", err)
	}
	if screen != "quiet_start_hour" {
		t.Fatalf("opened menu screen = %q, want quiet_start_hour", screen)
	}
	if !messageID.Valid || messageID.Int64 <= 0 {
		t.Fatalf("opened menu is not bound to a message: %+v", messageID)
	}
	var hourButtons int
	if err := f.db.QueryRowContext(context.Background(), `
SELECT COUNT(*) FROM telegram_menu_buttons b
JOIN telegram_menus m ON m.token = b.menu_token
WHERE m.user_id = ? AND b.action = 'set_quiet_hour'`, userID).Scan(&hourButtons); err != nil {
		t.Fatalf("count quiet-hour buttons: %v", err)
	}
	if hourButtons != 24 {
		t.Fatalf("persisted quiet-hour buttons = %d, want 24", hourButtons)
	}

	assertPauseState(t, f.db, userID, "", 1)
}

// TestSilenceCommandOpensPerProfileToggleMenu proves task 2.5's approved
// silence contract: /silence opens the per-profile toggle menu, accepts no
// duration argument, emits no resume time, and leaves quiet hours unchanged.
func TestSilenceCommandOpensPerProfileToggleMenu(t *testing.T) {
	f := newInteractiveCommandFixture(t)
	const userID = int64(5603)
	f.seedConfiguredUser(userID)

	f.dispatch(userID, "/silence")

	texts := f.fake.sentTexts()
	if len(texts) != 1 {
		t.Fatalf("/silence sent %d messages, want exactly the one shared menu message: %v", len(texts), texts)
	}
	menu := texts[0]
	for _, want := range []string{"Home"} {
		if !strings.Contains(menu, want) {
			t.Fatalf("/silence menu is missing the profile label %q:\n%s", want, menu)
		}
	}
	for _, banned := range []string{"(Київ)", "/pause", "Відновити раніше"} {
		if strings.Contains(menu, banned) {
			t.Fatalf("/silence menu still emits %q:\n%s", banned, menu)
		}
	}
	edit, ok := f.fake.lastEdit()
	if !ok || edit.Method != "editMessageReplyMarkup" || edit.Markup == nil {
		t.Fatalf("/silence did not attach the per-profile keyboard: %+v", edit)
	}
	var buttons int
	for _, row := range edit.Markup.InlineKeyboard {
		for _, button := range row {
			if !strings.HasPrefix(button.CallbackData, "v1:") {
				t.Fatalf("silence button has unexpected callback data %q", button.CallbackData)
			}
			buttons++
		}
	}
	if buttons == 0 {
		t.Fatal("/silence keyboard has no profile toggle")
	}
	var persisted int
	if err := f.db.QueryRowContext(context.Background(), `
SELECT COUNT(*) FROM telegram_menu_buttons WHERE action = 'set_profile_silence'`).Scan(&persisted); err != nil {
		t.Fatalf("count silence buttons: %v", err)
	}
	if persisted != buttons {
		t.Fatalf("persisted silence buttons = %d, want %d", persisted, buttons)
	}
	// Opening the menu changes no state and never touches quiet hours.
	assertPauseState(t, f.db, userID, "", 1)
	paused, notifications, start, end := pauseRow(t, f.db, userID)
	if paused != "" || notifications != 1 || start != "22:00" || end != "06:00" {
		t.Fatalf("opening /silence changed settings: paused=%q enabled=%d window=%v", paused, notifications, [2]string{start, end})
	}

	// A duration argument is not accepted by /silence.
	f.dispatch(userID, "/silence 90 хв")
	texts = f.fake.sentTexts()
	last := texts[len(texts)-1]
	want := "Невідома команда. Скористайтеся /help, щоб побачити доступні команди."
	if last != want {
		t.Fatalf("/silence with a duration replied %q, want %q", last, want)
	}
	paused, notifications, start, end = pauseRow(t, f.db, userID)
	if paused != "" || notifications != 1 || start != "22:00" || end != "06:00" {
		t.Fatalf("/silence with a duration changed settings: paused=%q enabled=%d window=%v", paused, notifications, [2]string{start, end})
	}
}

func pauseRow(t *testing.T, db *sql.DB, userID int64) (paused string, notifications int, start, end string) {
	t.Helper()
	var pausedUntil, dndStart, dndEnd sql.NullString
	if err := db.QueryRowContext(context.Background(), `
SELECT paused_until, notifications_enabled, dnd_start, dnd_end
FROM profiles WHERE user_id = ? AND active = 1`, userID).Scan(
		&pausedUntil, &notifications, &dndStart, &dndEnd); err != nil {
		t.Fatalf("load pause row for user %d: %v", userID, err)
	}
	return pausedUntil.String, notifications, dndStart.String, dndEnd.String
}

func assertPauseState(t *testing.T, db *sql.DB, userID int64, wantPaused string, wantNotifications int) {
	t.Helper()
	paused, notifications, _, _ := pauseRow(t, db, userID)
	if paused != wantPaused || notifications != wantNotifications {
		t.Fatalf("pause state for user %d = (%q, %d), want (%q, %d)",
			userID, paused, notifications, wantPaused, wantNotifications)
	}
}

// TestPublishedCommandMenuIsExactlyTheSupportedCommands proves task 4.6: the
// pipeline publishes exactly the ten supported commands, each with only a
// command and a description, and nothing administrative or inline.
func TestPublishedCommandMenuIsExactlyTheSupportedCommands(t *testing.T) {
	f := newInteractiveCommandFixture(t)

	if err := f.pipe.telegram.SetMyCommands(context.Background(), telegram.Menu()); err != nil {
		t.Fatalf("publish command menu: %v", err)
	}

	envelope, commands, calls := f.fake.commandPayload()
	if calls != 1 {
		t.Fatalf("setMyCommands calls = %d, want 1", calls)
	}
	if len(envelope) != 1 {
		t.Fatalf("setMyCommands body has %d keys, want only commands: %+v", len(envelope), envelope)
	}

	want := []struct {
		name        string
		description string
	}{
		{"start", "Почати або продовжити налаштування"},
		{"now", "Поточний і наступний запланований інтервал"},
		{"day", "Розклад на сьогодні"},
		{"tomorrow", "Розклад на завтра"},
		{"profiles", "Профілі: регіон, оператор і черга"},
		{"config", "Спільні налаштування сповіщень"},
		{"all", "Огляд усіх черг вашого регіону"},
		{"dnd", "Спільні тихі години"},
		{"silence", "Увімкнути або вимкнути профіль"},
		{"help", "Довідка про бота й команди"},
	}
	if len(commands) != len(want) {
		t.Fatalf("published menu has %d commands, want %d", len(commands), len(want))
	}

	forbidden := []string{"admin", "inline", "broadcast", "export", "stats", "reload", "subscribe", "callback", "delete"}
	for i, expected := range want {
		entry := commands[i]
		if len(entry) != 2 {
			t.Fatalf("command[%d] has %d fields, want command and description only: %+v", i, len(entry), entry)
		}
		var actual telegram.BotCommand
		raw, err := json.Marshal(entry)
		if err != nil {
			t.Fatalf("re-encode command[%d]: %v", i, err)
		}
		if err := json.Unmarshal(raw, &actual); err != nil {
			t.Fatalf("decode command[%d]: %v", i, err)
		}
		if actual.Command != expected.name || actual.Description != expected.description {
			t.Fatalf("command[%d] = %+v, want {%s %s}", i, actual, expected.name, expected.description)
		}
		haystack := strings.ToLower(actual.Command + " " + actual.Description)
		for _, forbiddenWord := range forbidden {
			if strings.Contains(haystack, forbiddenWord) {
				t.Fatalf("published command %q advertises forbidden action %q", actual.Command, forbiddenWord)
			}
		}
	}
}
