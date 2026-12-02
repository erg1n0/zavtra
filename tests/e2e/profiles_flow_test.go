package e2e_test

import (
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"

	"energy-mk/internal/telegram"
)

// This file covers change tasks 3.1-3.3 through the real composed pipeline:
// the /profiles command, the persisted callback flow, the source-derived
// region/operator/queue catalogue, per-profile edits, and the duplicate-scope
// rejection.

func (f *menuFlow) profileRow(t *testing.T, name string) (region, operator, queue string, enabled int) {
	t.Helper()
	err := f.db.QueryRowContext(f.ctx, `
SELECT region_id, operator_id, queue_key, notifications_enabled
FROM profiles WHERE user_id=? AND active=1 AND profile_name=?`,
		menuFlowUserID, name).Scan(&region, &operator, &queue, &enabled)
	if errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("profile %s is not active", name)
	}
	if err != nil {
		t.Fatalf("read profile %s: %v", name, err)
	}
	return region, operator, queue, enabled
}

func (f *menuFlow) currentMenu(t *testing.T) (screen string, revision int64) {
	t.Helper()
	err := f.db.QueryRowContext(f.ctx, `
SELECT screen, revision FROM telegram_menus
WHERE user_id=? ORDER BY created_at DESC, rowid DESC LIMIT 1`, menuFlowUserID).Scan(&screen, &revision)
	if err != nil {
		t.Fatalf("read current menu: %v", err)
	}
	return screen, revision
}

// regionName returns the catalogue display name of one seeded region.
func (f *menuFlow) regionName(t *testing.T, id string) string {
	t.Helper()
	var name string
	if err := f.db.QueryRowContext(f.ctx, `SELECT name FROM regions WHERE id=?`, id).Scan(&name); err != nil {
		t.Fatalf("read region %s: %v", id, err)
	}
	return name
}

func (f *menuFlow) lastSendText(t *testing.T) string {
	t.Helper()
	calls := f.api.snapshot()
	for i := len(calls) - 1; i >= 0; i-- {
		if calls[i].Method == "sendMessage" {
			return menuFlowString(t, calls[i], "text")
		}
	}
	t.Fatal("no sendMessage call recorded")
	return ""
}

// pressRaw dispatches one callback for the current handle with an explicit
// sender, so cross-member binding can be exercised.
func (f *menuFlow) pressRaw(t *testing.T, action, target string, fromID int64) []menuFlowCall {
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
				ID: fromID, FirstName: "Тест", Username: "menu_e2e", LanguageCode: "uk",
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
		t.Fatalf("dispatch callback %s %s as %d: %v", action, target, fromID, err)
	}
	calls := f.api.snapshot()[before:]
	if len(calls) == 0 || calls[0].Method != "answerCallbackQuery" {
		t.Fatalf("%s %s first call = %#v, want answerCallbackQuery", action, target, calls)
	}
	if got := menuFlowString(t, calls[0], "callback_query_id"); got != callbackID {
		t.Fatalf("ack id = %q, want %q", got, callbackID)
	}
	return calls
}

func countMenuMethod(calls []menuFlowCall, methods ...string) int {
	count := 0
	for _, call := range calls {
		for _, method := range methods {
			if call.Method == method {
				count++
				break
			}
		}
	}
	return count
}

// TestProfilesCallbackFlowPersistsNamedScopes drives /profiles over the fake
// Bot API and the real profile, menu, and router stack.
func TestProfilesCallbackFlowPersistsNamedScopes(t *testing.T) {
	f := newMenuFlow(t)
	f.start(t)

	// Home is configured through the guided setup.
	f.press(t, "set_region", "region:mykolaiv")
	f.press(t, "set_operator", "operator:mykolaivoblenergo")
	f.press(t, "set_queue", "queue:1.1")
	if region, operator, queue, _ := f.profileRow(t, "home"); region != "mykolaiv" || operator != "mykolaivoblenergo" || queue != "1.1" {
		t.Fatalf("home scope = %s/%s/%s", region, operator, queue)
	}

	// /profiles renders all three fixed slots: Home configured, Work and
	// Family free.
	f.command(t, "/profiles")
	text := f.lastSendText(t)
	for _, want := range []string{
		"<b>Home</b> — 🔔 увімкнено",
		"<b>Work</b> — не налаштовано",
		"<b>Family</b> — не налаштовано",
		"Виберіть профіль, щоб змінити його регіон, оператора й чергу",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("profiles screen %q does not contain %q", text, want)
		}
	}
	// Configured rows show the current silence state before the name; free
	// slots keep an add action without a state emoji.
	requireLabels(t, f.keyboardLabels(t), "🔔 Home", "Додати Work", "Додати Family")

	// Add Work from the source-derived catalogue. The slot becomes enabled
	// immediately after the queue commit.
	f.press(t, "add_profile", "add:work")
	if text := f.lastEditText(t); strings.Contains(text, "Поточний:") ||
		!strings.Contains(text, "Виберіть регіон кнопками нижче.") {
		t.Fatalf("free Work slot inherited the Home scope: %q", text)
	}
	f.press(t, "set_region", "region:dnipro")
	f.press(t, "set_operator", "operator:dnem")
	f.press(t, "set_queue", "queue:1.2")
	region, operator, queue, enabled := f.profileRow(t, "work")
	if region != "dnipro" || operator != "dnem" || queue != "1.2" {
		t.Fatalf("work scope = %s/%s/%s, want dnipro/dnem/1.2", region, operator, queue)
	}
	if enabled != 1 {
		t.Fatalf("work notifications_enabled = %d, want 1 immediately after setup", enabled)
	}
	if text := f.lastEditText(t); !strings.Contains(text, "<b>Work</b> — 🔔 увімкнено") {
		t.Fatalf("completed add edit = %q, want configured Work slot", text)
	}
	requireLabels(t, f.keyboardLabels(t), "🔔 Home", "🔔 Work")

	// Edit only Home. Work keeps its own scope.
	f.press(t, "select_profile", "profile:home")
	f.press(t, "navigate", "screen:setup_region")
	f.press(t, "set_region", "region:mykolaiv")
	f.press(t, "set_operator", "operator:mykolaivoblenergo")
	f.press(t, "set_queue", "queue:2.1")
	if _, _, queue, _ := f.profileRow(t, "home"); queue != "2.1" {
		t.Fatalf("home queue after edit = %s, want 2.1", queue)
	}
	if region, operator, queue, _ := f.profileRow(t, "work"); region != "dnipro" || operator != "dnem" || queue != "1.2" {
		t.Fatalf("editing Home changed Work to %s/%s/%s", region, operator, queue)
	}

	// Editing Work onto Home's exact scope is rejected by name and leaves
	// every row and the persisted menu revision untouched.
	f.press(t, "select_profile", "profile:work")
	if text := f.lastEditText(t); !strings.Contains(text, "Профіль: Work") || !strings.Contains(text, "Сповіщення:") {
		t.Fatalf("selected Work settings = %q, want the Work profile settings", text)
	}
	f.press(t, "navigate", "screen:setup_region")
	workRegionName := f.regionName(t, "dnipro")
	homeRegionName := f.regionName(t, "mykolaiv")
	if text := f.lastEditText(t); !strings.Contains(text, "Поточний: "+workRegionName+".") ||
		strings.Contains(text, homeRegionName) {
		t.Fatalf("selected Work screen = %q, want the Work region %q and no Home region", text, workRegionName)
	}
	f.press(t, "set_region", "region:mykolaiv")
	f.press(t, "set_operator", "operator:mykolaivoblenergo")
	workRegion, workOperator, workQueue, workEnabled := f.profileRow(t, "work")
	homeRegion, homeOperator, homeQueue, _ := f.profileRow(t, "home")
	screenBefore, revisionBefore := f.currentMenu(t)

	calls := f.pressRaw(t, "set_queue", "queue:2.1", menuFlowUserID)
	if edits := countMenuMethod(calls, "editMessageText", "editMessageReplyMarkup"); edits != 0 {
		t.Fatalf("duplicate-scope rejection edited the menu %d times: %#v", edits, calls)
	}
	var notice string
	for _, call := range calls {
		if call.Method == "sendMessage" {
			notice = menuFlowString(t, call, "text")
		}
	}
	if !strings.Contains(notice, "вже зайняті профілем Home") {
		t.Fatalf("duplicate-scope notice = %q, want the Home profile named", notice)
	}
	if region, operator, queue, gotEnabled := f.profileRow(t, "work"); region != workRegion || operator != workOperator || queue != workQueue || gotEnabled != workEnabled {
		t.Fatalf("work row changed on rejected duplicate: %s/%s/%s", region, operator, queue)
	}
	if region, operator, queue, _ := f.profileRow(t, "home"); region != homeRegion || operator != homeOperator || queue != homeQueue {
		t.Fatalf("home row changed on rejected duplicate: %s/%s/%s", region, operator, queue)
	}
	if screen, revision := f.currentMenu(t); screen != screenBefore || revision != revisionBefore {
		t.Fatalf("menu after rejected duplicate = %s@%d, want %s@%d", screen, revision, screenBefore, revisionBefore)
	}

	// Another member pressing the same persisted handle is rejected before
	// any profile or menu write.
	const otherMember = int64(7777)
	calls = f.pressRaw(t, "set_queue", "queue:2.1", otherMember)
	if edits := countMenuMethod(calls, "editMessageText", "editMessageReplyMarkup"); edits != 0 {
		t.Fatalf("cross-member callback edited the menu %d times", edits)
	}
	if toast := menuFlowString(t, calls[0], "text"); toast != telegram.MenuExpiredText {
		t.Fatalf("cross-member toast = %q, want %q", toast, telegram.MenuExpiredText)
	}
	if region, operator, queue, _ := f.profileRow(t, "work"); region != workRegion || operator != workOperator || queue != workQueue {
		t.Fatalf("cross-member callback changed work to %s/%s/%s", region, operator, queue)
	}
	if screen, revision := f.currentMenu(t); screen != screenBefore || revision != revisionBefore {
		t.Fatalf("menu after cross-member callback = %s@%d, want %s@%d", screen, revision, screenBefore, revisionBefore)
	}
	// /pause is gone and the published surface is exactly ten commands.
	f.command(t, "/pause")
	if reply := f.lastSendText(t); !strings.Contains(reply, "Невідома команда") {
		t.Fatalf("/pause reply = %q, want the unknown-command copy", reply)
	}
	commands := telegram.Commands()
	if len(commands) != 10 {
		t.Fatalf("published commands = %d, want 10", len(commands))
	}
	for _, command := range commands {
		if command.Name == "pause" {
			t.Fatal("/pause is still published in the command list")
		}
		if command.Name == "profiles" && strings.TrimSpace(command.Description) == "" {
			t.Fatal("/profiles has no published description")
		}
	}
}

// TestProfileSettingsToggleSharesAbsoluteSilenceState drives the profile
// settings notification control over the real composed pipeline. It proves the
// committed state renders before and after the change, the control writes the
// same absolute state as /silence, siblings and unrelated settings are
// untouched, and a newly added profile defaults to notifications on.
func TestProfileSettingsToggleSharesAbsoluteSilenceState(t *testing.T) {
	f := newMenuFlow(t)
	f.start(t)

	f.press(t, "set_region", "region:mykolaiv")
	f.press(t, "set_operator", "operator:mykolaivoblenergo")
	f.press(t, "set_queue", "queue:1.1")

	// A newly added profile defaults to notifications on.
	f.command(t, "/profiles")
	f.press(t, "add_profile", "add:work")
	f.press(t, "set_region", "region:dnipro")
	f.press(t, "set_operator", "operator:dnem")
	f.press(t, "set_queue", "queue:1.2")
	if _, _, _, enabled := f.profileRow(t, "work"); enabled != 1 {
		t.Fatalf("work notifications_enabled = %d, want default on", enabled)
	}

	// The settings screen renders the committed state before any press.
	f.command(t, "/profiles")
	f.press(t, "select_profile", "profile:home")
	text := f.lastEditText(t)
	for _, want := range []string{"<b>Профіль: Home</b>", "Сповіщення: 🔔 увімкнено"} {
		if !strings.Contains(text, want) {
			t.Fatalf("settings screen %q does not contain %q", text, want)
		}
	}
	requireLabels(t, f.keyboardLabels(t), "Сповіщення: увімкнено", "Регіон і черга", "Назад")

	var quietStart sql.NullString
	if err := f.db.QueryRowContext(f.ctx, `
SELECT dnd_start FROM profiles WHERE user_id=? AND active=1 AND profile_name='home'`,
		menuFlowUserID).Scan(&quietStart); err != nil {
		t.Fatalf("read home quiet hours: %v", err)
	}
	var prewarning int
	if err := f.db.QueryRowContext(f.ctx, `
SELECT alert_prewarning FROM profiles WHERE user_id=? AND active=1 AND profile_name='home'`,
		menuFlowUserID).Scan(&prewarning); err != nil {
		t.Fatalf("read home alert: %v", err)
	}

	// Toggling Home off uses the same absolute silence change as /silence.
	f.press(t, "set_profile_silence", "notifications:home:off")
	if _, _, _, enabled := f.profileRow(t, "home"); enabled != 0 {
		t.Fatalf("home notifications_enabled = %d, want 0 after the settings toggle", enabled)
	}
	if _, _, _, enabled := f.profileRow(t, "work"); enabled != 1 {
		t.Fatalf("settings toggle changed sibling Work to %d", enabled)
	}
	var gotQuiet sql.NullString
	var gotPrewarning int
	if err := f.db.QueryRowContext(f.ctx, `
SELECT dnd_start, alert_prewarning FROM profiles WHERE user_id=? AND active=1 AND profile_name='home'`,
		menuFlowUserID).Scan(&gotQuiet, &gotPrewarning); err != nil {
		t.Fatalf("read home settings: %v", err)
	}
	if gotQuiet != quietStart || gotPrewarning != prewarning {
		t.Fatalf("settings toggle changed quiet hours/alerts: %#v/%d", gotQuiet, gotPrewarning)
	}
	if text := f.lastEditText(t); !strings.Contains(text, "Сповіщення: 🔕 вимкнено") {
		t.Fatalf("settings screen after toggle = %q, want committed off state", text)
	}
	requireLabels(t, f.keyboardLabels(t), "Сповіщення: вимкнено", "Регіон і черга", "Назад")

	// /silence observes the same committed state and can toggle it back with
	// its own absolute target, which the settings screen then renders.
	f.command(t, "/silence")
	text = f.lastSendText(t)
	for _, want := range []string{"Home: 🔕 вимкнено", "Work: 🔔 увімкнено"} {
		if !strings.Contains(text, want) {
			t.Fatalf("silence screen %q does not contain %q", text, want)
		}
	}
	requireLabels(t, f.keyboardLabels(t), "🔕 Home", "🔔 Work")
	f.press(t, "set_profile_silence", "home:on")
	if _, _, _, enabled := f.profileRow(t, "home"); enabled != 1 {
		t.Fatalf("home notifications_enabled = %d, want 1 after /silence", enabled)
	}
	f.command(t, "/profiles")
	f.press(t, "select_profile", "profile:home")
	if text := f.lastEditText(t); !strings.Contains(text, "Сповіщення: 🔔 увімкнено") {
		t.Fatalf("settings after /silence = %q, want committed on state", text)
	}
	f.assertNoExtraNotices(t)
}
