// Package testutil provides fixtures shared by the integration test packages:
// a fake Ranok/Telegram HTTP transport and the reference catalogue rows the
// real profile, alert, delivery, and announcement services read.
package testutil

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
)

// Send is one recorded sendMessage call.
type Send struct {
	ChatID int64
	Text   string
}

// Transport serves the fake Ranok pages and the fake Bot API. It never reaches
// the network: every request is answered from the seeded fixtures.
type Transport struct {
	mu     sync.Mutex
	ranok  map[string][]byte
	sends  []Send
	menus  int
	update int
}

// NewTransport returns an empty fake transport.
func NewTransport() *Transport {
	return &Transport{ranok: make(map[string][]byte)}
}

// SetRanok installs the raw page served for one region.
func (t *Transport) SetRanok(region string, page []byte) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.ranok[region] = page
}

// Sent returns a copy of the recorded sends in call order.
func (t *Transport) Sent() []Send {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]Send(nil), t.sends...)
}

// Menus reports how many setMyCommands calls were made.
func (t *Transport) Menus() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.menus
}

// RoundTrip implements http.RoundTripper.
func (t *Transport) RoundTrip(request *http.Request) (*http.Response, error) {
	switch request.URL.Host {
	case "ranok.test":
		region := filepath.Base(request.URL.Path)
		t.mu.Lock()
		page, ok := t.ranok[region]
		t.mu.Unlock()
		if !ok {
			return nil, fmt.Errorf("fake transport: no ranok fixture for %q", region)
		}
		return response(request, http.StatusOK, "text/html; charset=utf-8", page), nil
	case "api.telegram.org":
		return t.telegram(request)
	default:
		return nil, fmt.Errorf("fake transport: unexpected host %q", request.URL.Host)
	}
}

func (t *Transport) telegram(request *http.Request) (*http.Response, error) {
	method := filepath.Base(request.URL.Path)
	switch method {
	case "setMyCommands":
		t.mu.Lock()
		t.menus++
		t.mu.Unlock()
		return response(request, http.StatusOK, "application/json", []byte(`{"ok":true,"result":true}`)), nil
	case "getUpdates":
		t.mu.Lock()
		t.update++
		t.mu.Unlock()
		return response(request, http.StatusOK, "application/json", []byte(`{"ok":true,"result":[]}`)), nil
	case "sendMessage":
		var body struct {
			ChatID int64  `json:"chat_id"`
			Text   string `json:"text"`
		}
		if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
			return nil, fmt.Errorf("fake transport: decode sendMessage: %w", err)
		}
		t.mu.Lock()
		t.sends = append(t.sends, Send{ChatID: body.ChatID, Text: body.Text})
		id := int64(len(t.sends))
		t.mu.Unlock()
		return response(request, http.StatusOK, "application/json",
			[]byte(fmt.Sprintf(`{"ok":true,"result":{"message_id":%d,"chat":{"id":%d}}}`, id, body.ChatID))), nil
	default:
		return nil, fmt.Errorf("fake transport: unexpected telegram method %q", method)
	}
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

// Slot is one published outage slot; Maybe is emitted only when HasMaybe.
type Slot struct {
	Queue    string
	Start    int
	End      int
	Maybe    bool
	HasMaybe bool
}

// Day is one published calendar day.
type Day struct {
	Date   string
	Status string
	Slots  []Slot
}

// Operator is one operator section of a Ranok page.
type Operator struct {
	Name     string
	Queues   []string
	DataAsOf string
	Today    *Day
	Tomorrow *Day
}

// Page renders a Next.js Flight page carrying the supplied operators.
func Page(t *testing.T, operators ...Operator) []byte {
	t.Helper()
	payloadOperators := make([]map[string]any, 0, len(operators))
	for _, operator := range operators {
		entry := map[string]any{"name": operator.Name, "queues": operator.Queues}
		if operator.DataAsOf != "" {
			entry["dataAsOf"] = operator.DataAsOf
		}
		if operator.Today != nil {
			entry["today"] = dayPayload(operator.Today)
		}
		if operator.Tomorrow != nil {
			entry["tomorrow"] = dayPayload(operator.Tomorrow)
		}
		payloadOperators = append(payloadOperators, entry)
	}
	payload, err := json.Marshal(map[string]any{"operators": payloadOperators})
	if err != nil {
		t.Fatalf("encode fake page: %v", err)
	}
	quoted, err := json.Marshal(string(payload))
	if err != nil {
		t.Fatalf("encode fake flight chunk: %v", err)
	}
	return []byte("<!DOCTYPE html><html><body><script>self.__next_f.push([1," + string(quoted) + "])</script></body></html>")
}

func dayPayload(day *Day) map[string]any {
	slots := make([]map[string]any, 0, len(day.Slots))
	for _, slot := range day.Slots {
		entry := map[string]any{"queue": slot.Queue, "start": slot.Start, "end": slot.End}
		if slot.HasMaybe {
			entry["maybe"] = slot.Maybe
		}
		slots = append(slots, entry)
	}
	return map[string]any{"date": day.Date, "status": day.Status, "slots": slots}
}

// TrialQueues returns the verified 1.1–6.2 identifiers.
func TrialQueues() []string {
	queues := make([]string, 0, 12)
	for group := 1; group <= 6; group++ {
		for half := 1; half <= 2; half++ {
			queues = append(queues, fmt.Sprintf("%d.%d", group, half))
		}
	}
	return queues
}

// SeedReference inserts the reference catalogue rows the real services read:
// both enabled regions, every trial queue for every operator, the source
// queue mappings, and one administrator for announcement attribution.
func SeedReference(t *testing.T, db *sql.DB) {
	t.Helper()
	ctx := context.Background()
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatalf("seed %q: %v", query, err)
		}
	}
	regions := []struct {
		id, name, operator, sourceName string
		extra                          []struct{ id, name string }
	}{
		{id: "mykolaiv", name: "Миколаївська область", operator: "mykolaivoblenergo", sourceName: "Миколаївобленерго"},
		{id: "dnipro", name: "Дніпропетровська область", operator: "dnem", sourceName: "ДнЕМ (ДТЕК)",
			extra: []struct{ id, name string }{{"tsek", "ЦЕК"}}},
		{id: "odesa", name: "Одеська область", operator: "dtek-odesa", sourceName: "ДТЕК Одеські електромережі"},
	}
	for _, region := range regions {
		exec(`INSERT INTO regions(id,name,enabled) VALUES (?,?,1)`, region.id, region.name)
		name := region.sourceName
		if name == "" {
			name = region.name
		}
		exec(`INSERT INTO operators(id,region_id,name) VALUES (?,?,?)`, region.operator, region.id, name)
		operators := []string{region.operator}
		for _, extra := range region.extra {
			exec(`INSERT INTO operators(id,region_id,name) VALUES (?,?,?)`, extra.id, region.id, extra.name)
			operators = append(operators, extra.id)
		}
		for _, queue := range TrialQueues() {
			for _, operator := range operators {
				exec(`INSERT INTO queues(region_id,operator_id,queue_key,name) VALUES (?,?,?,?)`,
					region.id, operator, queue, queue)
				exec(`INSERT INTO queue_mappings(source_id,region_id,operator_id,external_id,queue_key,verified_at)
VALUES ('miyinvertor',?,?,?,?,'2026-11-01T00:00:00Z')`, region.id, operator, queue, queue)
			}
		}
	}
	// Seed the dynamic DnEM publication catalogue so dnipro/dnem exact queue
	// selection resolves. Membership alone does not imply freshness; health is
	// tracked separately.
	dnemFetched := FormatTime(time.Date(2026, 11, 16, 0, 0, 0, 0, time.UTC))
	exec(`INSERT INTO dnem_publication(source_id,region_id,operator_id,digest,fetched_at) VALUES ('miyinvertor','dnipro','dnem',?,?)`, "fixture-dnem-catalogue", dnemFetched)
	for _, queue := range TrialQueues() {
		exec(`INSERT INTO dnem_publication_queues(source_id,region_id,operator_id,queue_key) VALUES ('miyinvertor','dnipro','dnem',?)`, queue)
	}
	now := FormatTime(time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC))
	exec(`INSERT INTO admin_users(id,username,password_hash,totp_secret_encrypted,created_at,updated_at)
VALUES ('admin-1','admin','x','x',?,?)`, now, now)
}

// FormatTime renders a database timestamp consistently with the service.
func FormatTime(t time.Time) string {
	return t.UTC().Format(time.RFC3339)
}

// ReadFixture reads one recorded parser fixture relative to the repository.
func ReadFixture(t *testing.T, name string) []byte {
	t.Helper()
	path := filepath.Join("..", "..", "internal", "source", "testdata", "parser", name)
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read fixture %s: %v", name, err)
	}
	return body
}

// MustCount returns a COUNT(*) result, failing the test on error.
func MustCount(t *testing.T, db *sql.DB, query string, args ...any) int {
	t.Helper()
	var value int
	if err := db.QueryRow(query, args...).Scan(&value); err != nil {
		t.Fatalf("count %q: %v", query, err)
	}
	return value
}

// MustString returns one string column, failing the test on error.
func MustString(t *testing.T, db *sql.DB, query string, args ...any) string {
	t.Helper()
	var value string
	if err := db.QueryRow(query, args...).Scan(&value); err != nil {
		t.Fatalf("query %q: %v", query, err)
	}
	return value
}

// ProfileID returns the single active profile identifier for a user.
func ProfileID(t *testing.T, db *sql.DB, userID int64) string {
	t.Helper()
	return MustString(t, db, `SELECT id FROM profiles WHERE user_id=? AND active=1`, userID)
}

// CountKind counts intents of one kind in one state.
func CountKind(t *testing.T, db *sql.DB, kind, state string) int {
	t.Helper()
	return MustCount(t, db, `SELECT COUNT(*) FROM intents WHERE kind=? AND state=?`, kind, state)
}

// Compact normalizes whitespace for text comparisons.
func Compact(value string) string {
	return strings.Join(strings.Fields(value), " ")
}
