package app

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/clock"
	"energy-mk/internal/config"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/schedule/status"
	"energy-mk/internal/store"
	"energy-mk/internal/telegram"
)

// pipelineFixture wires the real pipeline against a fake miyinvertor/Telegram
// transport and a temporary database.
type pipelineFixture struct {
	t        *testing.T
	db       *sql.DB
	now      *clock.FakeClock
	fake     *fakeTransport
	pipe     *Pipeline
	updateID int64
}

type fakeTransport struct {
	t           *testing.T
	pages       map[string][]byte
	pageStatus  int
	mu          sync.Mutex
	sends       []fakeSend
	editTexts   []string
	answerTexts []string
	menus       int
	menuStatus  int
	menuBody    []byte
	updates     int
	edits       int
}

type fakeSend struct {
	chatID int64
	text   string
}

func (f *fakeTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	switch request.URL.Host {
	case "miyinvertor.com.ua":
		if f.pageStatus != 0 {
			return response(request, f.pageStatus, "text/plain; charset=utf-8", nil), nil
		}
		page := filepath.Base(request.URL.Path)
		body, ok := f.pages[page]
		if !ok {
			return nil, fmt.Errorf("fake transport: unexpected miyinvertor page %q", page)
		}
		return response(request, http.StatusOK, "text/html; charset=utf-8", body), nil
	case "api.telegram.org":
		return f.telegram(request)
	default:
		return nil, fmt.Errorf("fake transport: unexpected host %q", request.URL.Host)
	}
}

func (f *fakeTransport) telegram(request *http.Request) (*http.Response, error) {
	method := filepath.Base(request.URL.Path)
	switch method {
	case "setMyCommands":
		f.mu.Lock()
		f.menus++
		status, body := f.menuStatus, f.menuBody
		f.mu.Unlock()
		if status != 0 {
			return response(request, status, "application/json", body), nil
		}
		return response(request, http.StatusOK, "application/json", []byte(`{"ok":true,"result":true}`)), nil
	case "getUpdates":
		f.mu.Lock()
		f.updates++
		f.mu.Unlock()
		return response(request, http.StatusOK, "application/json", []byte(`{"ok":true,"result":[]}`)), nil
	case "sendMessage":
		var body struct {
			ChatID int64  `json:"chat_id"`
			Text   string `json:"text"`
		}
		if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
			return nil, fmt.Errorf("fake transport: decode sendMessage: %w", err)
		}
		f.mu.Lock()
		f.sends = append(f.sends, fakeSend{chatID: body.ChatID, text: body.Text})
		id := int64(len(f.sends))
		f.mu.Unlock()
		return response(request, http.StatusOK, "application/json",
			[]byte(fmt.Sprintf(`{"ok":true,"result":{"message_id":%d,"chat":{"id":%d}}}`, id, body.ChatID))), nil
	case "editMessageText":
		var body struct {
			Text string `json:"text"`
		}
		if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
			return nil, fmt.Errorf("fake transport: decode editMessageText: %w", err)
		}
		f.mu.Lock()
		f.edits++
		f.editTexts = append(f.editTexts, body.Text)
		f.mu.Unlock()
		return response(request, http.StatusOK, "application/json", []byte(`{"ok":true,"result":true}`)), nil
	case "editMessageReplyMarkup":
		f.mu.Lock()
		f.edits++
		f.mu.Unlock()
		return response(request, http.StatusOK, "application/json", []byte(`{"ok":true,"result":true}`)), nil
	case "answerCallbackQuery":
		var body struct {
			Text string `json:"text"`
		}
		if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
			return nil, fmt.Errorf("fake transport: decode answerCallbackQuery: %w", err)
		}
		f.mu.Lock()
		f.answerTexts = append(f.answerTexts, body.Text)
		f.edits++
		f.mu.Unlock()
		return response(request, http.StatusOK, "application/json", []byte(`{"ok":true,"result":true}`)), nil
	default:
		return nil, fmt.Errorf("fake transport: unexpected telegram method %q", method)
	}
}

func (f *fakeTransport) sent() []fakeSend {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]fakeSend(nil), f.sends...)
}

func (f *fakeTransport) editCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.edits
}

func (f *fakeTransport) lastEditText() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.editTexts) == 0 {
		return ""
	}
	return f.editTexts[len(f.editTexts)-1]
}

func response(request *http.Request, status int, contentType string, body []byte) *http.Response {
	return &http.Response{
		StatusCode: status,
		Status:     fmt.Sprintf("%d %s", status, http.StatusText(status)),
		Header:     http.Header{"Content-Type": {contentType}},
		Body:       io.NopCloser(bytes.NewReader(body)),
		Request:    request,
	}
}

func pipelineConfig(t *testing.T) config.Config {
	t.Helper()
	return config.Config{
		DBPath:             filepath.Join(t.TempDir(), "pipeline.db"),
		TelegramBotToken:   "123:test-token",
		SessionKey:         "test-session-key-with-sufficient-entropy",
		TOTPEncryptionKey:  "test-totp-encryption-key-32-bytes",
		ScheduleSource:     config.ScheduleSourceMiyinvertor,
		FetchRecency:       15 * time.Minute,
		MaxPublicationAge:  24 * time.Hour,
		RestorationWindow:  15 * time.Minute,
		DeliveryRetention:  180 * 24 * time.Hour,
		AggregateRetention: 730 * 24 * time.Hour,
		GlobalSendPerSec:   25,
		ChatSendPerSec:     1,
	}
}

func openTestDB(t *testing.T, cfg config.Config) *sql.DB {
	t.Helper()
	db, err := store.Open(context.Background(), cfg.DBPath)
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func newPipelineFixture(t *testing.T) *pipelineFixture {
	t.Helper()
	return newPipelineFixtureWithLogger(t, nil)
}

func newPipelineFixtureWithLogger(t *testing.T, logger *slog.Logger) *pipelineFixture {
	t.Helper()
	cfg := pipelineConfig(t)
	db := openTestDB(t, cfg)

	// The mykolaiv 1.1 page publishes a definite window from 07:30 Kyiv time
	// (05:30 UTC), so 07:20 Kyiv sits inside the 15-minute pre-warning window.
	now := clock.NewFakeClock(time.Date(2026, 11, 23, 5, 20, 0, 0, time.UTC))
	seedDayBoundaryClearEmergency(t, db, now.Now())
	fake := &fakeTransport{t: t, pages: miyinvertorFixtures(t)}
	pipe, err := NewPipeline(context.Background(), PipelineDeps{
		Config:     cfg,
		DB:         db,
		Clock:      now,
		HTTPClient: &http.Client{Transport: fake},
		Logger:     logger,
	})
	if err != nil {
		t.Fatalf("build pipeline: %v", err)
	}
	seedPipelineReference(t, db)
	return &pipelineFixture{t: t, db: db, now: now, fake: fake, pipe: pipe}
}

func readFixture(t *testing.T, name string) []byte {
	t.Helper()
	body, err := os.ReadFile(filepath.Join("..", "source", "miyinvertor", "testdata", name))
	if err != nil {
		t.Fatalf("read fixture %s: %v", name, err)
	}
	return body
}

// miyinvertorFixtures serves the two observed operator pages. The DNEM page
// shares the CEK layout and differs by the operator identity in its title and
// identity heading, exactly as the observed source does.
func miyinvertorFixtures(t *testing.T) map[string][]byte {
	t.Helper()
	cek := readFixture(t, "dnipro-cek.html")
	dnem := strings.ReplaceAll(string(cek), "Дніпропетровська область (ЦЕК)", "Дніпропетровська область (ДнЕМ)")
	if dnem == string(cek) {
		t.Fatal("dnipro-cek fixture does not name the ЦЕК operator page")
	}
	return map[string][]byte{
		"mykolaiv":   readFixture(t, "mykolaiv.html"),
		"dnipro":     []byte(dnem),
		"dnipro-cek": cek,
	}
}

func seedPipelineReference(t *testing.T, db *sql.DB) {
	t.Helper()
	ctx := context.Background()
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatalf("seed %q: %v", query, err)
		}
	}
	now := formatTime(time.Date(2026, 11, 23, 2, 0, 0, 0, time.UTC))
	exec(`INSERT INTO source_activation(id,source_id,activated_at,epoch) VALUES (1,'miyinvertor','` + now + `',1)`)
	exec(`INSERT INTO users(id,chat_id,display_name,created_at,updated_at) VALUES (4242,777000,'Пайплайн','` + now + `','` + now + `')`)
	exec(`INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,created_at,updated_at)
VALUES ('profile-4242',4242,'mykolaiv','mykolaivoblenergo','1.1','` + now + `','` + now + `')`)
}

func (f *pipelineFixture) count(query string, args ...any) int {
	f.t.Helper()
	var value int
	if err := f.db.QueryRowContext(context.Background(), query, args...).Scan(&value); err != nil {
		f.t.Fatalf("count %q: %v", query, err)
	}
	return value
}

func countRows(t *testing.T, db *sql.DB, query string, args ...any) int {
	t.Helper()
	var value int
	if err := db.QueryRowContext(context.Background(), query, args...).Scan(&value); err != nil {
		t.Fatalf("count %q: %v", query, err)
	}
	return value
}

func buildTestPipeline(t *testing.T, cfg config.Config, db *sql.DB, fake *fakeTransport, now *clock.FakeClock) *Pipeline {
	t.Helper()
	seedDayBoundaryClearEmergency(t, db, now.Now())
	pipe, err := NewPipeline(context.Background(), PipelineDeps{
		Config:     cfg,
		DB:         db,
		Clock:      now,
		HTTPClient: &http.Client{Transport: fake},
	})
	if err != nil {
		t.Fatalf("build pipeline: %v", err)
	}
	return pipe
}

// A fresh migrated database receives the declared source catalogue at pipeline
// construction, so onboarding and source health work without a manual
// bootstrap step. Rebuilding the pipeline is idempotent and never rewrites a
// catalogue row an operator has already edited.
func TestNewPipelineSeedsDeclaredCatalog(t *testing.T) {
	cfg := pipelineConfig(t)
	db := openTestDB(t, cfg)
	now := clock.NewFakeClock(time.Date(2026, 11, 17, 3, 20, 0, 0, time.UTC))
	fake := &fakeTransport{t: t}
	build := func() { buildTestPipeline(t, cfg, db, fake, now) }
	assertCounts := func(stage string) {
		t.Helper()
		for _, check := range []struct {
			name  string
			query string
			want  int
		}{
			{"regions", `SELECT COUNT(*) FROM regions`, 26},
			{"enabled regions", `SELECT COUNT(*) FROM regions WHERE enabled = 1`, 2},
			{"operators", `SELECT COUNT(*) FROM operators`, 3},
			{"queues", `SELECT COUNT(*) FROM queues`, 36},
			{"verified mappings", `SELECT COUNT(*) FROM queue_mappings WHERE source_id = 'miyinvertor' AND verified_at IS NOT NULL`, 36},
		} {
			if got := countRows(t, db, check.query); got != check.want {
				t.Fatalf("%s %s = %d, want %d", stage, check.name, got, check.want)
			}
		}
	}

	build()
	assertCounts("seeded")
	if got := countRows(t, db, `SELECT COUNT(*) FROM regions WHERE id = 'crimea' AND enabled = 0`); got != 1 {
		t.Fatalf("declared disabled region rows = %d, want 1", got)
	}

	for _, statement := range []string{
		`UPDATE regions SET name = 'Збережена область' WHERE id = 'mykolaiv'`,
		`UPDATE operators SET name = 'Збережений оператор' WHERE region_id = 'dnipro' AND id = 'dnem'`,
		`UPDATE queues SET name = 'Збережена черга' WHERE region_id = 'mykolaiv' AND operator_id = 'mykolaivoblenergo' AND queue_key = '1.1'`,
		`UPDATE queue_mappings SET verified_at = '2026-01-01T00:00:00Z' WHERE region_id = 'mykolaiv' AND operator_id = 'mykolaivoblenergo' AND external_id = '1.1'`,
	} {
		if _, err := db.ExecContext(context.Background(), statement); err != nil {
			t.Fatalf("edit catalogue row %q: %v", statement, err)
		}
	}

	build()
	assertCounts("rebuild")
	for _, check := range []struct {
		name  string
		query string
	}{
		{"region name", `SELECT COUNT(*) FROM regions WHERE id = 'mykolaiv' AND name = 'Збережена область'`},
		{"operator name", `SELECT COUNT(*) FROM operators WHERE region_id = 'dnipro' AND id = 'dnem' AND name = 'Збережений оператор'`},
		{"queue name", `SELECT COUNT(*) FROM queues WHERE region_id = 'mykolaiv' AND operator_id = 'mykolaivoblenergo' AND queue_key = '1.1' AND name = 'Збережена черга'`},
		{"mapping evidence", `SELECT COUNT(*) FROM queue_mappings WHERE region_id = 'mykolaiv' AND operator_id = 'mykolaivoblenergo' AND external_id = '1.1' AND verified_at = '2026-01-01T00:00:00Z'`},
	} {
		if got := countRows(t, db, check.query); got != 1 {
			t.Errorf("preserved %s = %d, want 1", check.name, got)
		}
	}
}

// A failed poll must persist failure health for every enabled region instead
// of failing on the source_health foreign key, which is what an unseeded
// database produced before construction seeded the registry.
func TestPipelinePollRoundPersistsFailureHealthWhenSourceUnavailable(t *testing.T) {
	cfg := pipelineConfig(t)
	db := openTestDB(t, cfg)
	now := clock.NewFakeClock(time.Date(2026, 11, 17, 3, 20, 0, 0, time.UTC))
	fake := &fakeTransport{t: t, pageStatus: http.StatusNotFound}
	pipe := buildTestPipeline(t, cfg, db, fake, now)

	err := pipe.PollRound(context.Background())
	if err == nil {
		t.Fatal("poll round succeeded, want source unavailable")
	}
	var conflict *store.Conflict
	if errors.As(err, &conflict) {
		t.Fatalf("poll round error = %v, want no store conflict", err)
	}
	if !errors.Is(err, apperr.ErrSourceUnavailable) {
		t.Fatalf("poll round error = %v, want ErrSourceUnavailable", err)
	}

	for _, scope := range []struct {
		region   string
		operator string
	}{
		{"mykolaiv", "mykolaivoblenergo"},
		{"dnipro", "dnem"},
		{"dnipro", "tsek"},
	} {
		var (
			failures    int
			lastSuccess sql.NullString
			errorClass  string
		)
		if err := db.QueryRowContext(context.Background(), `
SELECT consecutive_failures, last_success_at, error_class
FROM source_health WHERE source_id = 'miyinvertor' AND region_id = ? AND operator_id = ?`,
			scope.region, scope.operator).
			Scan(&failures, &lastSuccess, &errorClass); err != nil {
			t.Fatalf("load failure health for %s/%s: %v", scope.region, scope.operator, err)
		}
		if failures != 1 {
			t.Errorf("%s/%s consecutive failures = %d, want 1", scope.region, scope.operator, failures)
		}
		if lastSuccess.Valid {
			t.Errorf("%s/%s last success = %q, want none", scope.region, scope.operator, lastSuccess.String)
		}
		if errorClass != "source_unavailable" {
			t.Errorf("%s/%s error class = %q, want source_unavailable", scope.region, scope.operator, errorClass)
		}
	}
	if got := countRows(t, db, `SELECT COUNT(*) FROM source_health`); got != 3 {
		t.Errorf("source_health rows = %d, want 3", got)
	}
}

// dispatchText sends one text update as the given member and returns the
// single reply text.
func (f *pipelineFixture) dispatchText(t *testing.T, userID int64, text string) string {
	t.Helper()
	before := len(f.fake.sent())
	f.updateID++
	err := f.pipe.HandleUpdate(context.Background(), telegram.Update{
		UpdateID: f.updateID,
		Message: &telegram.Message{
			MessageID: f.updateID,
			From:      &telegram.User{ID: userID, FirstName: "Нова"},
			Chat:      telegram.Chat{ID: userID, Type: "private"},
			Text:      text,
		},
	})
	if err != nil {
		t.Fatalf("handle %q: %v", text, err)
	}
	sends := f.fake.sent()
	if len(sends) != before+1 {
		t.Fatalf("handle %q produced %d replies, want 1", text, len(sends)-before)
	}
	return sends[len(sends)-1].text
}

// currentMenu returns the member's latest persisted menu screen, revision, and
// bound message.
func (f *pipelineFixture) currentMenu(t *testing.T, userID int64) (string, int64, int64) {
	t.Helper()
	var (
		screen    string
		revision  int64
		messageID int64
	)
	err := f.db.QueryRowContext(context.Background(), `
SELECT screen, revision, message_id FROM telegram_menus
WHERE user_id=? ORDER BY created_at DESC, rowid DESC LIMIT 1`, userID).
		Scan(&screen, &revision, &messageID)
	if err != nil {
		t.Fatalf("read current menu for %d: %v", userID, err)
	}
	return screen, revision, messageID
}

// currentHandle returns the current revision's server-issued handle.
func (f *pipelineFixture) currentHandle(t *testing.T, userID int64, action, target string) string {
	t.Helper()
	query := `
SELECT b.handle FROM telegram_menu_buttons b
WHERE b.menu_token = (SELECT token FROM telegram_menus WHERE user_id=? ORDER BY created_at DESC, rowid DESC LIMIT 1)
  AND b.issued_revision = (SELECT revision FROM telegram_menus WHERE user_id=? ORDER BY created_at DESC, rowid DESC LIMIT 1)
  AND b.action=? AND b.target=?
ORDER BY b.rowid LIMIT 1`
	var handle string
	if err := f.db.QueryRowContext(context.Background(), query, userID, userID, action, target).Scan(&handle); err != nil {
		t.Fatalf("find current handle for %s %s: %v", action, target, err)
	}
	return handle
}

// press dispatches one callback bound to the member's current menu message.
func (f *pipelineFixture) press(t *testing.T, userID int64, action, target string) {
	t.Helper()
	_, revision, messageID := f.currentMenu(t, userID)
	handle := f.currentHandle(t, userID, action, target)
	f.updateID++
	err := f.pipe.HandleUpdate(context.Background(), telegram.Update{
		UpdateID: f.updateID,
		CallbackQuery: &telegram.CallbackQuery{
			ID:   fmt.Sprintf("cb-%d", f.updateID),
			From: &telegram.User{ID: userID, FirstName: "Нова"},
			Message: &telegram.Message{
				MessageID: messageID,
				Chat:      telegram.Chat{ID: userID, Type: "private"},
				Date:      f.now.Now().Unix(),
			},
			Data: "v1:" + handle,
		},
	})
	if err != nil {
		t.Fatalf("press %s %s: %v", action, target, err)
	}
	if _, after, _ := f.currentMenu(t, userID); after == revision {
		t.Fatalf("press %s %s did not advance menu revision %d", action, target, revision)
	}
}

// A new user is guided from /start through region, operator, and queue using
// only the catalogue seeded at construction and the supported callback flow.
func TestPipelineOnboardingGuidesNewUserFromSeededCatalog(t *testing.T) {
	f := newPipelineFixture(t)
	replaceDNEMMenuPublication(t, f.db, f.now.Now(), "initial", "1.1")
	const userID = int64(9001)

	start := f.dispatchText(t, userID, "/start")
	if !strings.Contains(start, "Розклад відключень") || !strings.Contains(start, "Виберіть регіон кнопками нижче.") {
		t.Fatalf("/start reply = %q, want the purpose and a region step", start)
	}
	if f.fake.editCount() == 0 {
		t.Fatal("/start did not attach the region keyboard")
	}
	if screen, _, messageID := f.currentMenu(t, userID); screen != "setup_region" || messageID <= 0 {
		t.Fatalf("initial menu = %s bound to %d, want setup_region bound to a message", screen, messageID)
	}

	f.currentHandle(t, userID, "set_region", "region:dnipro")
	f.press(t, userID, "set_region", "region:dnipro")
	if screen, _, _ := f.currentMenu(t, userID); screen != "setup_operator" {
		t.Fatalf("menu after region = %s, want setup_operator", screen)
	}
	if text := f.fake.lastEditText(); !strings.Contains(text, "Виберіть оператора кнопками нижче.") {
		t.Fatalf("operator step text = %q", text)
	}
	f.currentHandle(t, userID, "set_operator", "operator:dnem")
	f.currentHandle(t, userID, "set_operator", "operator:tsek")

	f.press(t, userID, "set_operator", "operator:dnem")
	if screen, _, _ := f.currentMenu(t, userID); screen != "setup_queue" {
		t.Fatalf("menu after operator = %s, want setup_queue", screen)
	}
	if text := f.fake.lastEditText(); !strings.Contains(text, "Виберіть чергу кнопками нижче.") {
		t.Fatalf("queue step text = %q", text)
	}
	f.currentHandle(t, userID, "set_queue", "queue:1.1")

	f.press(t, userID, "set_queue", "queue:1.1")
	if screen, _, _ := f.currentMenu(t, userID); screen != "settings_root" {
		t.Fatalf("menu after queue = %s, want settings_root", screen)
	}
	if text := f.fake.lastEditText(); !strings.Contains(text, "Регіон, оператор і черга: /profiles.") {
		t.Fatalf("completed setup text = %q, want the /profiles scope pointer", text)
	}
	if got := countRows(t, f.db, `SELECT COUNT(*) FROM profiles WHERE user_id = ? AND active = 1 AND region_id = 'dnipro' AND operator_id = 'dnem' AND queue_key = '1.1'`, userID); got != 1 {
		t.Fatalf("active profiles for new user = %d, want 1", got)
	}
}

func TestPipelinePollRoundPersistsSnapshotsHealthAndObservations(t *testing.T) {
	f := newPipelineFixture(t)
	if err := f.pipe.PollRound(context.Background()); err != nil {
		t.Fatalf("poll round: %v", err)
	}

	if got := f.count(`SELECT COUNT(*) FROM snapshots WHERE region_id = 'mykolaiv' AND operator_id = 'mykolaivoblenergo' AND queue_key = '1.1' AND date_label = '2026-11-23' AND publication_state = 'scheduled'`); got != 1 {
		t.Fatalf("mykolaiv 1.1 scheduled snapshots = %d, want 1", got)
	}
	if got := f.count(`SELECT COUNT(*) FROM intervals WHERE queue_key = '1.1'`); got == 0 {
		t.Fatal("no intervals persisted for the scheduled fixture")
	}
	if got := f.count(`SELECT COUNT(*) FROM snapshot_observations WHERE region_id = 'mykolaiv'`); got == 0 {
		t.Fatal("no observations persisted for mykolaiv")
	}
	for _, scope := range []struct {
		region   string
		operator string
	}{
		{"mykolaiv", "mykolaivoblenergo"},
		{"dnipro", "dnem"},
		{"dnipro", "tsek"},
	} {
		if got := f.count(`SELECT COUNT(*) FROM source_health WHERE source_id = 'miyinvertor' AND region_id = ? AND operator_id = ? AND consecutive_failures = 0 AND enabled = 1 AND declared = 1 AND stale = 0 AND last_success_at IS NOT NULL`, scope.region, scope.operator); got != 1 {
			t.Errorf("healthy source_health row for %s/%s = %d, want 1", scope.region, scope.operator, got)
		}
	}
}

func TestPipelineEvaluateCreatesDeliveryCompatibleIntents(t *testing.T) {
	f := newPipelineFixture(t)
	if err := f.pipe.PollRound(context.Background()); err != nil {
		t.Fatalf("poll round: %v", err)
	}
	if err := f.pipe.Evaluate(context.Background()); err != nil {
		t.Fatalf("evaluate: %v", err)
	}

	rows, err := f.db.QueryContext(context.Background(), `
SELECT i.id, i.kind, i.payload, d.chat_id, d.state
FROM intents i JOIN deliveries d ON d.intent_id = i.id ORDER BY i.kind`)
	if err != nil {
		t.Fatalf("read intents: %v", err)
	}
	defer rows.Close()

	intents, deliveries, prewarnings := 0, 0, 0
	var kinds []string
	for rows.Next() {
		var (
			id, kind, payload, deliveryState string
			chatID                           int64
		)
		if err := rows.Scan(&id, &kind, &payload, &chatID, &deliveryState); err != nil {
			t.Fatalf("scan intent: %v", err)
		}
		intents++
		deliveries++
		kinds = append(kinds, kind)
		if chatID != 777000 {
			t.Errorf("intent %s delivery chat = %d, want 777000", id, chatID)
		}
		if deliveryState != "pending" {
			t.Errorf("intent %s delivery state = %q, want pending", id, deliveryState)
		}
		var decoded map[string]any
		if err := json.Unmarshal([]byte(payload), &decoded); err != nil {
			t.Fatalf("decode payload of %s: %v", id, err)
		}
		if fresh, ok := decoded["requires_fresh_schedule"].(bool); !ok || !fresh {
			t.Errorf("intent %s payload requires_fresh_schedule = %v, want true", id, decoded["requires_fresh_schedule"])
		}
		if quiet, _ := decoded["quiet"].(string); quiet != "suppress" {
			t.Errorf("intent %s payload quiet = %v, want suppress", id, decoded["quiet"])
		}
		if decoded["kind"] != kind {
			t.Errorf("intent %s payload kind = %v, want %s", id, decoded["kind"], kind)
		}
		if _, ok := decoded["text"].(string); !ok {
			t.Errorf("intent %s payload has no delivery text", id)
		}
		if kind == "prewarning" {
			prewarnings++
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate intents: %v", err)
	}
	if prewarnings == 0 {
		t.Fatalf("evaluate produced intents %v but no prewarning inside the lead window", kinds)
	}
	if got := f.count(`SELECT COUNT(*) FROM intents`); got != intents {
		t.Errorf("intents rows = %d, joined = %d", got, intents)
	}
	if got := f.count(`SELECT COUNT(*) FROM deliveries`); got != deliveries {
		t.Errorf("deliveries rows = %d, joined = %d", got, deliveries)
	}
}

func TestPipelineDeliverSendsThroughOutbox(t *testing.T) {
	f := newPipelineFixture(t)
	now := f.now.Now().UTC()
	payload := `{"text":"Тестове сповіщення","requires_fresh_schedule":false,"quiet":"suppress"}`
	if _, err := f.db.ExecContext(context.Background(), `
INSERT INTO intents(id,dedup_key,user_id,profile_id,kind,payload,state,not_before,expires_at,created_at,updated_at)
VALUES ('intent-deliver','deliver-1',4242,'profile-4242','prewarning',?, 'pending', ?, ?, ?, ?)`,
		payload, formatTime(now.Add(-time.Minute)), formatTime(now.Add(time.Hour)),
		formatTime(now), formatTime(now)); err != nil {
		t.Fatalf("seed intent: %v", err)
	}
	if _, err := f.db.ExecContext(context.Background(), `
INSERT INTO deliveries(id,intent_id,user_id,chat_id,state,created_at,updated_at)
VALUES ('delivery-1','intent-deliver',4242,777000,'pending',?,?)`,
		formatTime(now), formatTime(now)); err != nil {
		t.Fatalf("seed delivery: %v", err)
	}

	if err := f.pipe.Deliver(context.Background()); err != nil {
		t.Fatalf("deliver: %v", err)
	}
	sends := f.fake.sent()
	if len(sends) != 1 {
		t.Fatalf("sendMessage calls = %d, want 1", len(sends))
	}
	if sends[0].chatID != 777000 || sends[0].text != "Тестове сповіщення" {
		t.Fatalf("sent %+v, want chat 777000 with the payload text", sends[0])
	}
	if got := f.count(`SELECT COUNT(*) FROM deliveries WHERE id = 'delivery-1' AND state = 'sent'`); got != 1 {
		t.Errorf("delivery not marked sent (%d)", got)
	}
	if got := f.count(`SELECT COUNT(*) FROM intents WHERE id = 'intent-deliver' AND state = 'sent'`); got != 1 {
		t.Errorf("intent not marked sent (%d)", got)
	}
}

func TestPipelineHandleUpdateRoutesNowCommand(t *testing.T) {
	f := newPipelineFixture(t)
	if err := f.pipe.PollRound(context.Background()); err != nil {
		t.Fatalf("poll round: %v", err)
	}
	update := telegram.Update{
		UpdateID: 1,
		Message: &telegram.Message{
			MessageID: 10,
			From:      &telegram.User{ID: 4242, FirstName: "Тест"},
			Chat:      telegram.Chat{ID: 777000, Type: "private"},
			Text:      "/now",
		},
	}
	if err := f.pipe.HandleUpdate(context.Background(), update); err != nil {
		t.Fatalf("handle update: %v", err)
	}
	sends := f.fake.sent()
	if len(sends) != 1 {
		t.Fatalf("sendMessage calls = %d, want 1", len(sends))
	}
	if sends[0].chatID != 777000 || strings.TrimSpace(sends[0].text) == "" {
		t.Fatalf("reply = %+v, want a non-empty message to chat 777000", sends[0])
	}
}

func TestMiyinvertorBaseURLDefaultsToOfficialHostWithOverride(t *testing.T) {
	t.Setenv(miyinvertorBaseURLEnv, "")
	if got := miyinvertorBaseURL(); got != "https://miyinvertor.com.ua" {
		t.Fatalf("default miyinvertor base URL = %q, want https://miyinvertor.com.ua", got)
	}
	t.Setenv(miyinvertorBaseURLEnv, "https://override.invalid")
	if got := miyinvertorBaseURL(); got != "https://override.invalid" {
		t.Fatalf("overridden miyinvertor base URL = %q, want https://override.invalid", got)
	}
}

func TestNowViewCarriesPreviousDayCoverage(t *testing.T) {
	carried := nowView(status.NowView{PreviousDayCovered: true})
	if !carried.PreviousDayCovered {
		t.Fatal("PreviousDayCovered = false, want the status projection carried through the adapter")
	}

	absent := nowView(status.NowView{})
	if absent.PreviousDayCovered {
		t.Fatal("PreviousDayCovered = true, want an uncovered status to stay uncovered")
	}
}

func TestDayViewCarriesSegmentsAndTimelineMetadata(t *testing.T) {
	view := dayView(status.DayView{
		Region:   "mykolaiv",
		Operator: "mykolaivoblenergo",
		Queue:    "1.1",
		Source:   "miyinvertor",
		Label:    "2026-11-17",
		State:    model.StateScheduled,
		Segments: []status.DaySegment{
			{Kind: status.DaySegmentPowerGap, StartLocal: "00:00", EndLocal: "06:00", Position: status.PositionPast},
			{Kind: status.DaySegmentOutage, StartLocal: "06:00", EndLocal: "08:00", Certainty: model.CertaintyDefinite, Position: status.PositionCurrent},
		},
	})

	if view.Region != "mykolaiv" || view.Operator != "mykolaivoblenergo" || view.Queue != "1.1" || view.Label != "2026-11-17" {
		t.Fatalf("day view metadata = %+v, want the resolved scope carried through", view)
	}
	if len(view.Segments) != 2 {
		t.Fatalf("segments = %v, want two entries", view.Segments)
	}
	if first := view.Segments[0]; first.Kind != telegram.DaySegmentPowerGap || first.StartLocal != "00:00" || first.EndLocal != "06:00" || first.Position != telegram.PositionPast {
		t.Fatalf("first segment = %+v, want the leading power gap", first)
	}
	second := view.Segments[1]
	if second.Kind != telegram.DaySegmentOutage || second.Certainty != model.CertaintyDefinite || second.Position != telegram.PositionCurrent {
		t.Fatalf("second segment = %+v, want the current definite outage", second)
	}
}

func TestPipelineRunLoopsStopOnCancellation(t *testing.T) {
	t.Run("delivery", func(t *testing.T) {
		f := newPipelineFixture(t)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- f.pipe.RunDelivery(ctx) }()
		time.Sleep(50 * time.Millisecond)
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("RunDelivery returned %v, want nil on cancellation", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("RunDelivery did not stop after cancellation")
		}
	})

	t.Run("telegram", func(t *testing.T) {
		f := newPipelineFixture(t)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- f.pipe.RunTelegram(ctx) }()
		time.Sleep(50 * time.Millisecond)
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("RunTelegram returned %v, want nil on cancellation", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("RunTelegram did not stop after cancellation")
		}
		if f.fake.menus == 0 {
			t.Error("RunTelegram did not publish the command menu")
		}
	})
}

func TestPipelineRunTelegramSanitizesMenuSetupFailure(t *testing.T) {
	var logs bytes.Buffer
	f := newPipelineFixtureWithLogger(t, slog.New(slog.NewJSONHandler(&logs, nil)))
	const description = "Bad Request: command menu rejected for internal-review"
	f.fake.mu.Lock()
	f.fake.menuStatus = http.StatusBadRequest
	f.fake.menuBody = []byte(`{"ok":false,"error_code":400,"description":"` + description + `"}`)
	f.fake.mu.Unlock()

	err := f.pipe.RunTelegram(context.Background())
	if err == nil {
		t.Fatal("RunTelegram returned nil, want a menu setup failure")
	}
	if got, want := err.Error(), "telegram: command menu registration failed"; got != want {
		t.Fatalf("RunTelegram error = %q, want %q", got, want)
	}
	var apiErr *telegram.APIError
	if errors.As(err, &apiErr) {
		t.Fatal("RunTelegram error still resolves to the raw API error")
	}
	for _, leaked := range []string{description, "Bad Request", "internal-review"} {
		if strings.Contains(err.Error(), leaked) {
			t.Fatalf("RunTelegram error %q exposes %q", err.Error(), leaked)
		}
	}

	event := logs.String()
	for _, leaked := range []string{description, "Bad Request", "internal-review"} {
		if strings.Contains(event, leaked) {
			t.Fatalf("menu setup event %q exposes %q", event, leaked)
		}
	}
	for _, want := range []string{
		`"msg":"outbound request failed"`,
		`"method":"setMyCommands"`,
		`"stage":"status"`,
		`"error_class":"telegram_api"`,
		`"status":400`,
	} {
		if !strings.Contains(event, want) {
			t.Fatalf("menu setup event %q does not contain %q", event, want)
		}
	}
	if got := strings.Count(event, `"msg":"outbound request failed"`); got != 1 {
		t.Fatalf("setMyCommands attempt records = %d, want exactly 1: %q", got, event)
	}
	if strings.Contains(event, `"telegram menu setup failed"`) {
		t.Fatalf("menu setup duplicated the exchange record: %q", event)
	}
}
