package e2e_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"sort"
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

// This file covers change task 3.5 against the composed pipeline, the real
// menu repository, and temporary SQLite databases: the per-profile silence
// toggles, duplicate delivery, concurrent same-revision presses, pre-upgrade
// handle expiry, cross-member/cross-profile rejection, and unchanged quiet
// hours. No live API, database, or deployment is involved.

const silenceOtherUserID = int64(9877)

type silenceProfile struct {
	enabled   int
	paused    sql.NullString
	dndStart  sql.NullString
	dndEnd    sql.NullString
	lead      int
	emergency int
}

// newSilenceFlow seeds Home and Work with distinct scopes and one shared quiet
// window through the same commands the member uses, then leaves Work silent.
func newSilenceFlow(t *testing.T) *menuFlow {
	t.Helper()
	f := newMenuFlow(t)
	f.start(t)
	f.press(t, "set_region", "region:mykolaiv")
	f.press(t, "set_operator", "operator:mykolaivoblenergo")
	f.press(t, "set_queue", "queue:1.1")

	f.command(t, "/profiles")
	f.press(t, "add_profile", "add:work")
	f.press(t, "set_region", "region:dnipro")
	f.press(t, "set_operator", "operator:dnem")
	f.press(t, "set_queue", "queue:1.2")

	if _, err := f.db.ExecContext(f.ctx,
		`UPDATE profiles SET dnd_start='22:00', dnd_end='06:00' WHERE user_id=?`, menuFlowUserID); err != nil {
		t.Fatalf("seed quiet hours: %v", err)
	}
	if _, err := f.db.ExecContext(f.ctx,
		`UPDATE profiles SET notifications_enabled=0 WHERE user_id=? AND profile_name='work'`,
		menuFlowUserID); err != nil {
		t.Fatalf("seed silent Work: %v", err)
	}
	return f
}

func (f *menuFlow) silenceProfile(t *testing.T, name string) silenceProfile {
	t.Helper()
	var got silenceProfile
	err := f.db.QueryRowContext(f.ctx, `
SELECT notifications_enabled, paused_until, dnd_start, dnd_end, lead_minutes, emergency_bypass
FROM profiles WHERE user_id=? AND profile_name=?`, menuFlowUserID, name).
		Scan(&got.enabled, &got.paused, &got.dndStart, &got.dndEnd, &got.lead, &got.emergency)
	if err != nil {
		t.Fatalf("read %s profile: %v", name, err)
	}
	return got
}

func (f *menuFlow) pausePolicyRows(t *testing.T) int {
	t.Helper()
	var count int
	if err := f.db.QueryRowContext(f.ctx,
		`SELECT COUNT(*) FROM profile_policy_history WHERE user_id=? AND kind='pause'`,
		menuFlowUserID).Scan(&count); err != nil {
		t.Fatalf("count pause history: %v", err)
	}
	return count
}

func (f *menuFlow) profileCount(t *testing.T, name string) int {
	t.Helper()
	var count int
	if err := f.db.QueryRowContext(f.ctx,
		`SELECT COUNT(*) FROM profiles WHERE user_id=? AND profile_name=? AND active=1`,
		menuFlowUserID, name).Scan(&count); err != nil {
		t.Fatalf("count %s profiles: %v", name, err)
	}
	return count
}

// dispatchCallback sends one callback through the composed pipeline without
// asserting its outcome, so expiry and rejection paths are observable. It is
// safe to call concurrently because it does not touch menuFlow.updateID.
func (f *menuFlow) dispatchCallback(t *testing.T, updateID int64, fromID, chatID, messageID int64, callbackID, handle string) ([]menuFlowCall, error) {
	t.Helper()
	before := len(f.api.snapshot())
	update := telegram.Update{
		UpdateID: updateID,
		CallbackQuery: &telegram.CallbackQuery{
			ID: callbackID,
			From: &telegram.User{
				ID: fromID, FirstName: "Тест", Username: "silence_e2e", LanguageCode: "uk",
			},
			Message: &telegram.Message{
				MessageID: messageID,
				Chat:      telegram.Chat{ID: chatID, Type: "private"},
				Date:      f.now.Unix(),
			},
			Data: "v1:" + handle,
		},
	}
	err := f.pipe.HandleUpdate(context.Background(), update)
	return f.api.snapshot()[before:], err
}

func callbackAnswerText(t *testing.T, call menuFlowCall) (string, bool) {
	t.Helper()
	raw, ok := call.Body["text"]
	if !ok {
		return "", false
	}
	var text string
	if err := json.Unmarshal(raw, &text); err != nil {
		t.Fatalf("decode callback answer text: %v", err)
	}
	return text, true
}

func countCallbackAnswers(calls []menuFlowCall, text string) int {
	count := 0
	for _, call := range calls {
		if call.Method != "answerCallbackQuery" {
			continue
		}
		var got string
		if raw, ok := call.Body["text"]; ok {
			_ = json.Unmarshal(raw, &got)
		}
		if got == text {
			count++
		}
	}
	return count
}

func countMenuEdits(calls []menuFlowCall) int {
	count := 0
	for _, call := range calls {
		switch call.Method {
		case "editMessageText", "editMessageReplyMarkup":
			count++
		}
	}
	return count
}

func countSends(calls []menuFlowCall) int {
	count := 0
	for _, call := range calls {
		if call.Method == "sendMessage" {
			count++
		}
	}
	return count
}

// keyboardLabels returns the labels of the most recent attached keyboard so a
// test can assert the rendered 🔔/🔕 truth without reading the database as the
// source of truth for the UI.
func (f *menuFlow) keyboardLabels(t *testing.T) []string {
	t.Helper()
	calls := f.api.snapshot()
	for i := len(calls) - 1; i >= 0; i-- {
		raw, ok := calls[i].Body["reply_markup"]
		if !ok {
			continue
		}
		var markup struct {
			InlineKeyboard [][]struct {
				Text string `json:"text"`
			} `json:"inline_keyboard"`
		}
		if err := json.Unmarshal(raw, &markup); err != nil {
			t.Fatalf("decode reply_markup: %v", err)
		}
		var labels []string
		for _, row := range markup.InlineKeyboard {
			for _, button := range row {
				labels = append(labels, button.Text)
			}
		}
		return labels
	}
	return nil
}

func requireLabels(t *testing.T, labels []string, want ...string) {
	t.Helper()
	joined := strings.Join(labels, ",")
	for _, label := range want {
		if !strings.Contains(joined, label) {
			t.Fatalf("keyboard labels = %q, want %q", joined, label)
		}
	}
}

// TestSilenceCallbacksToggleExactTargetAndLeaveQuietHours drives the real
// /silence keyboard: every absolute toggle changes only its named profile,
// renders the truthful 🔔/🔕 label, writes no pause history, and leaves the
// shared quiet-hours window and the other profile untouched.
func TestSilenceCallbacksToggleExactTargetAndLeaveQuietHours(t *testing.T) {
	f := newSilenceFlow(t)
	f.command(t, "/silence")

	if f.pausePolicyRows(t) != 0 {
		t.Fatal("fixture unexpectedly has pause policy history")
	}
	quietStart, quietEnd := f.silenceProfile(t, "home").dndStart, f.silenceProfile(t, "home").dndEnd
	requireLabels(t, f.keyboardLabels(t), "🔔 Home", "🔕 Work")

	// Home is enabled and Work is silent, so silencing Home must not touch Work.
	f.press(t, "set_profile_silence", "home:off")
	if got := f.silenceProfile(t, "home"); got.enabled != 0 || got.paused.Valid {
		t.Fatalf("home after silence = %+v, want notifications off and no resume time", got)
	}
	if got := f.silenceProfile(t, "work"); got.enabled != 0 {
		t.Fatalf("work changed by home silence: %+v", got)
	}
	requireLabels(t, f.keyboardLabels(t), "🔕 Home", "🔕 Work")

	// Work stays silent until its own absolute "on" target is pressed.
	f.press(t, "set_profile_silence", "work:on")
	if got := f.silenceProfile(t, "work"); got.enabled != 1 || got.paused.Valid {
		t.Fatalf("work after unsilence = %+v, want notifications on and no resume time", got)
	}
	if got := f.silenceProfile(t, "home"); got.enabled != 0 {
		t.Fatalf("home changed by work unsilence: %+v", got)
	}
	requireLabels(t, f.keyboardLabels(t), "🔕 Home", "🔔 Work")

	// Clearing Home silence keeps Work enabled.
	f.press(t, "set_profile_silence", "home:on")
	if got := f.silenceProfile(t, "home"); got.enabled != 1 || got.paused.Valid {
		t.Fatalf("home after clearing silence = %+v, want notifications on and no resume time", got)
	}
	if got := f.silenceProfile(t, "work"); got.enabled != 1 {
		t.Fatalf("work changed by home unsilence: %+v", got)
	}
	requireLabels(t, f.keyboardLabels(t), "🔔 Home", "🔔 Work")

	for _, name := range []string{"home", "work"} {
		got := f.silenceProfile(t, name)
		if got.dndStart.String != quietStart.String || got.dndEnd.String != quietEnd.String {
			t.Fatalf("%s quiet hours changed by silence toggles: %+v", name, got)
		}
		if got.paused.Valid {
			t.Fatalf("%s retains a resume time: %+v", name, got)
		}
	}
	if f.pausePolicyRows(t) != 0 {
		t.Fatalf("silence toggles wrote member-level pause history: %d rows", f.pausePolicyRows(t))
	}
}

// TestSilenceCallbackDuplicateDeliveryIsIdempotent proves redelivering the same
// absolute toggle applies it once, ends at the named state, changes no other
// profile, and answers the replay with the expired-menu message without an edit.
func TestSilenceCallbackDuplicateDeliveryIsIdempotent(t *testing.T) {
	f := newSilenceFlow(t)
	f.command(t, "/silence")
	handle := f.handle(t, "set_profile_silence", "work:on")

	first, err := f.dispatchCallback(t, 7001, menuFlowUserID, menuFlowChatID, f.messageID, "cb-dup-1", handle)
	if err != nil {
		t.Fatalf("first delivery: %v", err)
	}
	if countMenuEdits(first) != 1 || countCallbackAnswers(first, telegram.MenuExpiredText) != 0 {
		t.Fatalf("first delivery calls = %#v, want one edit and no expiry", first)
	}
	if got := f.silenceProfile(t, "work"); got.enabled != 1 {
		t.Fatalf("work after first delivery = %+v, want enabled", got)
	}

	second, err := f.dispatchCallback(t, 7002, menuFlowUserID, menuFlowChatID, f.messageID, "cb-dup-2", handle)
	if err != nil {
		t.Fatalf("duplicate delivery: %v", err)
	}
	if got := countCallbackAnswers(second, telegram.MenuExpiredText); got != 1 {
		t.Fatalf("duplicate answers = %#v, want exactly one expired-menu message", second)
	}
	if countMenuEdits(second) != 0 {
		t.Fatalf("duplicate delivery edited the menu: %#v", second)
	}
	if got := f.silenceProfile(t, "work"); got.enabled != 1 {
		t.Fatalf("work after duplicate delivery = %+v, want the absolute target state", got)
	}
	if got := f.silenceProfile(t, "home"); got.enabled != 1 {
		t.Fatalf("home changed by duplicate silence delivery: %+v", got)
	}
	if got := f.silenceProfile(t, "work"); got.dndStart.String != "22:00" || got.dndEnd.String != "06:00" {
		t.Fatalf("duplicate delivery changed quiet hours: %+v", got)
	}
	if f.pausePolicyRows(t) != 0 {
		t.Fatal("duplicate silence delivery wrote pause history")
	}
}

// TestSilenceCallbackConcurrentSameRevisionOneWinner presses one current
// silence handle from two goroutines. The revision guard lets exactly one
// transaction win; the loser is answered as expired and changes nothing.
func TestSilenceCallbackConcurrentSameRevisionOneWinner(t *testing.T) {
	f := newSilenceFlow(t)
	f.command(t, "/silence")
	handle := f.handle(t, "set_profile_silence", "work:on")
	var baseRevision int64
	if err := f.db.QueryRowContext(f.ctx,
		`SELECT revision FROM telegram_menus WHERE user_id=? ORDER BY created_at DESC, rowid DESC LIMIT 1`, menuFlowUserID).Scan(&baseRevision); err != nil {
		t.Fatalf("read base menu revision: %v", err)
	}
	// Both presses must resolve the same revision before either advances it:
	// the fake Bot API holds each acknowledgement until both arrive, and the
	// handler acknowledges after Resolve and before its write transaction.
	f.api.answerBarrier = newCallbackBarrier(2)

	before := len(f.api.snapshot())
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for i := range 2 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, err := f.dispatchCallback(t,
				int64(7100+i), menuFlowUserID, menuFlowChatID, f.messageID,
				fmt.Sprintf("cb-race-%d", i), handle)
			errs <- err
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent delivery: %v", err)
		}
	}
	all := f.api.snapshot()[before:]
	expired := countCallbackAnswers(all, telegram.MenuExpiredText)
	edits := countMenuEdits(all)
	if expired != 1 {
		t.Fatalf("concurrent expired answers = %d, wants exactly one loser; calls = %#v", expired, all)
	}
	if edits != 1 {
		t.Fatalf("concurrent edits = %d, want exactly one winner; calls = %#v", edits, all)
	}
	var revision int64
	if err := f.db.QueryRowContext(f.ctx,
		`SELECT revision FROM telegram_menus WHERE user_id=? ORDER BY created_at DESC, rowid DESC LIMIT 1`, menuFlowUserID).Scan(&revision); err != nil {
		t.Fatalf("read menu revision: %v", err)
	}
	if revision != baseRevision+1 {
		t.Fatalf("menu revision = %d, want exactly one advance from %d", revision, baseRevision)
	}
	if got := f.silenceProfile(t, "work"); got.enabled != 1 {
		t.Fatalf("work after concurrent press = %+v, want the absolute target state", got)
	}
	if got := f.silenceProfile(t, "home"); got.enabled != 1 {
		t.Fatalf("home changed by concurrent silence press: %+v", got)
	}
	if f.pausePolicyRows(t) != 0 {
		t.Fatal("concurrent silence press wrote pause history")
	}
}

// TestSilenceCallbackCrossMemberAndCrossProfileRejected proves a handle bound
// to one member's private chat/message cannot act for another member, and a
// handle resolving to a profile that is not the member's active profile is
// answered as expired without changing any profile or creating a new one.
func TestSilenceCallbackCrossMemberAndCrossProfileRejected(t *testing.T) {
	f := newSilenceFlow(t)
	f.command(t, "/silence")
	handle := f.handle(t, "set_profile_silence", "home:off")
	homeBefore := f.silenceProfile(t, "home")
	workBefore := f.silenceProfile(t, "work")

	// Cross-member: another user cannot reuse this member's bound handle.
	crossMember, err := f.dispatchCallback(t, 7201, silenceOtherUserID, silenceOtherUserID, f.messageID, "cb-other-member", handle)
	if err != nil {
		t.Fatalf("cross-member callback: %v", err)
	}
	if got := countCallbackAnswers(crossMember, telegram.MenuExpiredText); got != 1 {
		t.Fatalf("cross-member answers = %#v, want one expired-menu message", crossMember)
	}
	if countMenuEdits(crossMember) != 0 || countSends(crossMember) != 0 {
		t.Fatalf("cross-member callback had a visible effect: %#v", crossMember)
	}

	// Cross-profile: a handle that resolves to a profile outside the member's
	// active set must be rejected before any profile write.
	if _, err := f.db.ExecContext(f.ctx, `
INSERT INTO telegram_menu_buttons(handle,menu_token,action,target,issued_revision,created_at)
SELECT 'ZZZZZZZZZZZZZZZZ', token, 'set_profile_silence', 'family:off', revision, ?
FROM telegram_menus WHERE user_id=? ORDER BY created_at DESC, rowid DESC LIMIT 1`,
		menuFlowNowUTC, menuFlowUserID); err != nil {
		t.Fatalf("seed cross-profile handle: %v", err)
	}
	crossProfile, err := f.dispatchCallback(t, 7202, menuFlowUserID, menuFlowChatID, f.messageID, "cb-cross-profile", "ZZZZZZZZZZZZZZZZ")
	if err != nil {
		t.Fatalf("cross-profile callback: %v", err)
	}
	if got := countCallbackAnswers(crossProfile, telegram.MenuExpiredText); got != 1 {
		t.Fatalf("cross-profile answers = %#v, want one expired-menu message", crossProfile)
	}
	if countMenuEdits(crossProfile) != 0 || countSends(crossProfile) != 0 {
		t.Fatalf("cross-profile callback had a visible effect: %#v", crossProfile)
	}

	if got := f.silenceProfile(t, "home"); got != homeBefore {
		t.Fatalf("home changed by rejected callback: got %+v want %+v", got, homeBefore)
	}
	if got := f.silenceProfile(t, "work"); got != workBefore {
		t.Fatalf("work changed by rejected callback: got %+v want %+v", got, workBefore)
	}
	if got := f.profileCount(t, "family"); got != 0 {
		t.Fatalf("rejected cross-profile callback created %d Family profiles", got)
	}
}

// TestSilencePreUpgradeHandleExpires stores a real menu and opaque handle in a
// database migrated only through 010, applies migration 011 through the
// production migration runner, and presses the captured handle through the real
// callback pipeline: the upgrade expires it, no setting changes, and the
// retired pause action is no longer reachable.
func TestSilencePreUpgradeHandleExpires(t *testing.T) {
	ctx := context.Background()
	now, err := time.Parse(time.RFC3339, menuFlowNowUTC)
	if err != nil {
		t.Fatalf("parse frozen time: %v", err)
	}
	path := t.TempDir() + "/pre-upgrade.db"
	db := openPreUpgradeDB(ctx, t, path)
	t.Cleanup(func() { _ = db.Close() })
	applyPre011Migrations(ctx, t, db)

	const (
		preToken  = "PREUPGRADEMENUTOKEN123"
		preHandle = "PREUPGRADEHANDLE"
	)
	for _, query := range []string{
		`INSERT INTO regions(id,name) VALUES ('dnipro','Dnipro')`,
		`INSERT INTO operators(id,region_id,name) VALUES ('dnem','dnipro','ДнЕМ')`,
		`INSERT INTO queues(region_id,operator_id,queue_key) VALUES ('dnipro','dnem','3.1')`,
		fmt.Sprintf(`INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (%d,%d,'old','old')`,
			menuFlowUserID, menuFlowChatID),
		fmt.Sprintf(`INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,active,notifications_enabled,paused_until,created_at,updated_at)
VALUES ('pre-home',%d,'dnipro','dnem','3.1',1,1,'2099-11-25T10:00:00Z','old','old')`, menuFlowUserID),
		fmt.Sprintf(`INSERT INTO telegram_menus(token,user_id,chat_id,message_id,screen,stack,draft,revision,expires_at,created_at,updated_at)
VALUES ('%s',%d,%d,100,'settings','[]','{}',1,'2099-11-25T10:00:00Z','old','old')`,
			preToken, menuFlowUserID, menuFlowChatID),
		fmt.Sprintf(`INSERT INTO telegram_menu_buttons(handle,menu_token,action,target,issued_revision,created_at)
VALUES ('%s','%s','set_pause','target',1,'old')`, preHandle, preToken),
	} {
		if _, err := db.ExecContext(ctx, query); err != nil {
			t.Fatalf("seed pre-upgrade state: %v", err)
		}
	}
	var stored int
	if err := db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM telegram_menu_buttons WHERE handle=?`, preHandle).Scan(&stored); err != nil {
		t.Fatalf("read stored pre-upgrade handle: %v", err)
	}
	if stored != 1 {
		t.Fatal("pre-upgrade handle was not persisted before the migration")
	}

	// The production runner applies only the pending 011 migration and expires
	// every pre-upgrade menu and handle.
	if err := store.Migrate(ctx, db); err != nil {
		t.Fatalf("apply migration 011: %v", err)
	}
	var menus, buttons int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM telegram_menus`).Scan(&menus); err != nil {
		t.Fatalf("count menus after migration: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM telegram_menu_buttons`).Scan(&buttons); err != nil {
		t.Fatalf("count handles after migration: %v", err)
	}
	if menus != 0 || buttons != 0 {
		t.Fatalf("menus=%d handles=%d after migration, want every pre-upgrade surface expired", menus, buttons)
	}

	cfg := config.Config{
		DBPath:             path,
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
	api := &menuFlowTransport{}
	pipe, err := app.NewPipeline(ctx, app.PipelineDeps{
		Config: cfg, DB: db, Clock: clock.NewFakeClock(now),
		HTTPClient: &http.Client{Transport: api},
	})
	if err != nil {
		t.Fatalf("build composed pipeline: %v", err)
	}
	f := &menuFlow{t: t, ctx: ctx, db: db, pipe: pipe, api: api, now: now, messageID: 100}

	profileBefore := f.silenceProfile(t, "home")
	if profileBefore.enabled != 0 || profileBefore.paused.Valid {
		t.Fatalf("migrated Home = %+v, want pause converted to indefinite silence with no resume time", profileBefore)
	}
	calls, err := f.dispatchCallback(t, 7301, menuFlowUserID, menuFlowChatID, 100, "cb-pre-upgrade", preHandle)
	if err != nil {
		t.Fatalf("pre-upgrade callback: %v", err)
	}
	if got := countCallbackAnswers(calls, telegram.MenuExpiredText); got != 1 {
		t.Fatalf("pre-upgrade answers = %#v, want one expired-menu message", calls)
	}
	if countMenuEdits(calls) != 0 || countSends(calls) != 0 {
		t.Fatalf("pre-upgrade callback had a visible effect: %#v", calls)
	}
	if got := f.silenceProfile(t, "home"); got != profileBefore {
		t.Fatalf("pre-upgrade handle changed Home: got %+v want %+v", got, profileBefore)
	}
	if f.pausePolicyRows(t) != 0 {
		t.Fatal("pre-upgrade handle wrote pause history")
	}
	if err := db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM telegram_menu_buttons WHERE handle=?`, preHandle).Scan(&buttons); err != nil {
		t.Fatalf("count pre-upgrade handle after press: %v", err)
	}
	if buttons != 0 {
		t.Fatal("pre-upgrade handle survived the upgrade")
	}
}

// callbackBarrier deterministically synchronizes presses. Each press arrives
// only after resolving the current revision and acknowledging the callback,
// before either opens its advance transaction.
type callbackBarrier struct {
	ready   chan struct{}
	mu      sync.Mutex
	arrived int
	want    int
}

func newCallbackBarrier(want int) *callbackBarrier {
	return &callbackBarrier{ready: make(chan struct{}), want: want}
}

func (b *callbackBarrier) arrive(ctx context.Context) error {
	b.mu.Lock()
	if b.arrived < b.want {
		b.arrived++
	}
	arrived := b.arrived
	if arrived >= b.want {
		select {
		case <-b.ready:
		default:
			close(b.ready)
		}
	}
	b.mu.Unlock()
	select {
	case <-b.ready:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(5 * time.Second):
		return fmt.Errorf("callback barrier: %d of %d presses arrived", arrived, b.want)
	}
}

// openPreUpgradeDB opens a disposable database with the production pragmas but
// does not apply migrations, so a test can stop at the pre-011 schema.
func openPreUpgradeDB(ctx context.Context, t *testing.T, path string) *sql.DB {
	t.Helper()
	db, err := sql.Open("turso", path+"?_busy_timeout=5000")
	if err != nil {
		t.Fatalf("open pre-upgrade database: %v", err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("connect pre-upgrade database: %v", err)
	}
	for _, pragma := range []string{
		"PRAGMA journal_mode=WAL", "PRAGMA busy_timeout=5000", "PRAGMA foreign_keys=ON",
	} {
		if _, err := db.ExecContext(ctx, pragma); err != nil {
			t.Fatalf("configure pre-upgrade database: %v", err)
		}
	}
	return db
}

// applyPre011Migrations replays the real embedded migration files up to 010 and
// records them in the production ledger, leaving 011 to store.Migrate. 010 is
// data-only and its legacy-intent backfill has nothing to rewrite here.
func applyPre011Migrations(ctx context.Context, t *testing.T, db *sql.DB) {
	t.Helper()
	if _, err := db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (version TEXT PRIMARY KEY, applied_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')))`); err != nil {
		t.Fatalf("create pre-upgrade ledger: %v", err)
	}
	entries, err := os.ReadDir("../../internal/store/migrations")
	if err != nil {
		t.Fatalf("read migrations: %v", err)
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
	for _, entry := range entries {
		version := entry.Name()
		if entry.IsDir() || version >= "011" {
			continue
		}
		body, err := os.ReadFile("../../internal/store/migrations/" + version)
		if err != nil {
			t.Fatalf("read migration %s: %v", version, err)
		}
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("begin migration %s: %v", version, err)
		}
		if version != "010_legacy_intent_provenance.sql" {
			if _, err := tx.ExecContext(ctx, string(body)); err != nil {
				_ = tx.Rollback()
				t.Fatalf("apply migration %s: %v", version, err)
			}
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO schema_migrations(version) VALUES (?)`, version); err != nil {
			_ = tx.Rollback()
			t.Fatalf("record migration %s: %v", version, err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("commit migration %s: %v", version, err)
		}
	}
}
