package failure

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/app"
	"energy-mk/internal/clock"
	"energy-mk/internal/config"
	"energy-mk/internal/store"
)

type sendBody struct {
	ChatID int64  `json:"chat_id"`
	Text   string `json:"text"`
}

// fakeTransport serves both the miyinvertor source and the Telegram Bot API.
// Handlers are replaceable per test so a failure can be injected at the
// network edge without touching production code.
type fakeTransport struct {
	mu      sync.Mutex
	pages   map[string]func() (*http.Response, error)
	send    func(sendBody) (*http.Response, error)
	sends   []sendBody
	pageHit map[string]int
}

func newFakeTransport() *fakeTransport {
	return &fakeTransport{
		pages:   make(map[string]func() (*http.Response, error)),
		pageHit: make(map[string]int),
	}
}

func (f *fakeTransport) setPage(page string, handler func() (*http.Response, error)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pages[page] = handler
}

func (f *fakeTransport) setSend(handler func(sendBody) (*http.Response, error)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.send = handler
}

func (f *fakeTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	switch request.URL.Host {
	case "miyinvertor.com.ua":
		page := filepath.Base(request.URL.Path)
		f.mu.Lock()
		handler := f.pages[page]
		f.pageHit[page]++
		f.mu.Unlock()
		if handler == nil {
			return nil, fmt.Errorf("fake transport: no handler for page %q", page)
		}
		return handler()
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
		return jsonResponse(request, http.StatusOK, `{"ok":true,"result":true}`), nil
	case "getUpdates":
		return jsonResponse(request, http.StatusOK, `{"ok":true,"result":[]}`), nil
	case "sendMessage":
		var body sendBody
		if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
			return nil, fmt.Errorf("fake transport: decode sendMessage: %w", err)
		}
		f.mu.Lock()
		f.sends = append(f.sends, body)
		id := int64(len(f.sends))
		handler := f.send
		f.mu.Unlock()
		if handler != nil {
			return handler(body)
		}
		return jsonResponse(request, http.StatusOK,
			fmt.Sprintf(`{"ok":true,"result":{"message_id":%d,"chat":{"id":%d}}}`, id, body.ChatID)), nil
	default:
		return nil, fmt.Errorf("fake transport: unexpected telegram method %q", method)
	}
}

func (f *fakeTransport) sent() []sendBody {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]sendBody(nil), f.sends...)
}

func (f *fakeTransport) pageRequests(page string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.pageHit[page]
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

func jsonResponse(request *http.Request, status int, body string) *http.Response {
	return response(request, status, "application/json", []byte(body))
}

// telegramError is the Bot API envelope Telegram returns for a rejected send.
func telegramError(status int, description string, retryAfter int) func(sendBody) (*http.Response, error) {
	return func(sendBody) (*http.Response, error) {
		payload := fmt.Sprintf(`{"ok":false,"error_code":%d,"description":%q`, status, description)
		if retryAfter > 0 {
			payload += fmt.Sprintf(`,"parameters":{"retry_after":%d}`, retryAfter)
		}
		payload += "}"
		return response(nil, status, "application/json", []byte(payload)), nil
	}
}

type fixture struct {
	t    *testing.T
	db   *sql.DB
	now  *clock.FakeClock
	fake *fakeTransport
	pipe *app.Pipeline
	cfg  config.Config
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	cfg := config.Config{
		DBPath:             filepath.Join(t.TempDir(), "failure.db"),
		TelegramBotToken:   "123:test-token",
		SessionKey:         "test-session-key-with-sufficient-entropy",
		TOTPEncryptionKey:  "test-totp-encryption-key-32-bytes",
		ScheduleSource:     config.ScheduleSourceMiyinvertor,
		EvalInterval:       time.Minute,
		FetchRecency:       15 * time.Minute,
		MaxPublicationAge:  24 * time.Hour,
		RestorationWindow:  15 * time.Minute,
		DeliveryRetention:  180 * 24 * time.Hour,
		AggregateRetention: 730 * 24 * time.Hour,
		GlobalSendPerSec:   25,
		ChatSendPerSec:     1,
	}
	db, err := store.Open(context.Background(), cfg.DBPath)
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	seedReference(t, db)

	// 05:20 UTC sits inside the 15-minute lead window of the mykolaiv 1.1
	// interval that starts at 05:30 UTC in the published page.
	now := clock.NewFakeClock(time.Date(2026, 11, 23, 5, 20, 0, 0, time.UTC))
	fake := newFakeTransport()
	cek := readFixture(t, "dnipro-cek.html")
	dnem := strings.Replace(string(cek), "Дніпропетровська область (ЦЕК)", "Дніпропетровська область", 1)
	if dnem == string(cek) {
		t.Fatal("dnipro-cek fixture does not name the ЦЕК operator page")
	}
	fake.setPage("mykolaiv", bodyHandler(readFixture(t, "mykolaiv.html")))
	fake.setPage("dnipro", bodyHandler([]byte(dnem)))
	fake.setPage("dnipro-cek", bodyHandler(cek))

	f := &fixture{t: t, db: db, now: now, fake: fake, cfg: cfg}
	f.pipe = f.build()
	return f
}

// build starts a fresh pipeline over the same database, transport, and clock.
// It models a process restart: no in-memory delivery state survives.
func (f *fixture) build() *app.Pipeline {
	f.t.Helper()
	pipe, err := app.NewPipeline(context.Background(), app.PipelineDeps{
		Config:     f.cfg,
		DB:         f.db,
		Clock:      f.now,
		HTTPClient: &http.Client{Transport: f.fake},
	})
	if err != nil {
		f.t.Fatalf("build pipeline: %v", err)
	}
	return pipe
}

func bodyHandler(body []byte) func() (*http.Response, error) {
	return func() (*http.Response, error) {
		return response(nil, http.StatusOK, "text/html; charset=utf-8", body), nil
	}
}

func readFixture(t *testing.T, name string) []byte {
	t.Helper()
	body, err := os.ReadFile(filepath.Join("..", "..", "internal", "source", "miyinvertor", "testdata", name))
	if err != nil {
		t.Fatalf("read fixture %s: %v", name, err)
	}
	return body
}

func formatTime(value time.Time) string { return value.UTC().Format(time.RFC3339Nano) }

func operatorsFor(region string) []string {
	if region == "dnipro" {
		return []string{"dnem", "tsek"}
	}
	return []string{"mykolaivoblenergo"}
}

func seedReference(t *testing.T, db *sql.DB) {
	t.Helper()
	ctx := context.Background()
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatalf("seed %q: %v", query, err)
		}
	}
	for _, region := range []struct{ id, name, operator string }{
		{"mykolaiv", "Миколаївська область", "mykolaivoblenergo"},
		{"dnipro", "Дніпропетровська область", "dnem"},
	} {
		exec(`INSERT INTO regions(id,name,enabled) VALUES (?,?,1)`, region.id, region.name)
		exec(`INSERT INTO operators(id,region_id,name) VALUES (?,?,?)`, region.operator, region.id, region.name)
		if region.id == "dnipro" {
			exec(`INSERT INTO operators(id,region_id,name) VALUES ('tsek','dnipro','ЦЕК')`)
		}
		for group := 1; group <= 6; group++ {
			for half := 1; half <= 2; half++ {
				queue := fmt.Sprintf("%d.%d", group, half)
				for _, operator := range operatorsFor(region.id) {
					exec(`INSERT INTO queues(region_id,operator_id,queue_key) VALUES (?,?,?)`, region.id, operator, queue)
				}
			}
		}
	}
	now := formatTime(time.Date(2026, 11, 17, 2, 0, 0, 0, time.UTC))
	exec(`INSERT INTO source_activation(id,source_id,activated_at,epoch) VALUES (1,'miyinvertor',?,1)`, now)
	exec(`INSERT INTO emergency_episodes(source_id,region_id,operator_id,state,episode_id,evidence_digest,version,updated_at)
VALUES ('official','mykolaiv','mykolaivoblenergo','clear','','clear',1,?)`,
		formatTime(time.Date(2026, 11, 23, 5, 20, 0, 0, time.UTC).Add(24*time.Hour)))
	exec(`INSERT INTO emergency_evidence(source_id,region_id,operator_id,state,gav_state,sgav_state,gav_digest,sgav_digest,evidence_digest,observed_at,first_observed_at,recorded_at)
VALUES ('official','mykolaiv','mykolaivoblenergo','clear','clear','clear','clear','clear','clear',?,?,?)`,
		formatTime(time.Date(2026, 11, 23, 5, 20, 0, 0, time.UTC).Add(24*time.Hour)),
		formatTime(time.Date(2026, 11, 23, 5, 20, 0, 0, time.UTC).Add(24*time.Hour)),
		formatTime(time.Date(2026, 11, 23, 5, 20, 0, 0, time.UTC).Add(24*time.Hour)))
	exec(`INSERT INTO admin_users(id,username,password_hash,totp_secret_encrypted,created_at,updated_at)
VALUES ('admin1','operator','hash',X'00',?,?)`, now, now)
	seedUser(t, db, 4242, 777000)
}

func seedUser(t *testing.T, db *sql.DB, id, chatID int64) {
	t.Helper()
	now := formatTime(time.Date(2026, 11, 17, 2, 0, 0, 0, time.UTC))
	if _, err := db.Exec(`INSERT INTO users(id,chat_id,display_name,created_at,updated_at) VALUES (?,?,?,?,?)`,
		id, chatID, fmt.Sprintf("Користувач %d", id), now, now); err != nil {
		t.Fatalf("seed user %d: %v", id, err)
	}
	if _, err := db.ExecContext(context.Background(), `
INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,created_at,updated_at)
VALUES (?,?,'mykolaiv','mykolaivoblenergo','1.1',?,?)`,
		fmt.Sprintf("profile-%d", id), id, now, now); err != nil {
		t.Fatalf("seed profile %d: %v", id, err)
	}
}

func (f *fixture) count(query string, args ...any) int {
	f.t.Helper()
	var value int
	if err := f.db.QueryRowContext(context.Background(), query, args...).Scan(&value); err != nil {
		f.t.Fatalf("count %q: %v", query, err)
	}
	return value
}

func (f *fixture) seedDelivery(t *testing.T, id string, userID, chatID int64, text string) {
	t.Helper()
	now := formatTime(f.now.Now())
	payload := fmt.Sprintf(`{"text":%q,"requires_fresh_schedule":false,"quiet":"suppress"}`, text)
	if _, err := f.db.ExecContext(context.Background(), `
INSERT INTO intents(id,dedup_key,user_id,profile_id,kind,payload,state,not_before,expires_at,created_at,updated_at)
VALUES (?,?,?,?, 'prewarning', ?, 'pending', ?, ?, ?, ?)`,
		"intent-"+id, "key-"+id, userID, fmt.Sprintf("profile-%d", userID), payload,
		now, formatTime(f.now.Now().Add(time.Hour)), now, now); err != nil {
		t.Fatalf("seed intent %s: %v", id, err)
	}
	if _, err := f.db.ExecContext(context.Background(), `
INSERT INTO deliveries(id,intent_id,user_id,chat_id,state,created_at,updated_at)
VALUES (?,?,?,?, 'pending', ?, ?)`,
		"delivery-"+id, "intent-"+id, userID, chatID, now, now); err != nil {
		t.Fatalf("seed delivery %s: %v", id, err)
	}
}
