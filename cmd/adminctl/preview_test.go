package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/app"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/schedule/status"
	"energy-mk/internal/source/offenergy"
	"energy-mk/internal/source/ranok"
	"energy-mk/internal/store"
	"energy-mk/internal/telegram"
)

// TestPreviewDigestMatchesProductionStoredPreviousDayStaleness uses a previous-day
// crossing whose stored staleness is fresh but whose recomputed publication age is
// stale. Production reads stored staleness in the pre-send transaction, so the
// digest shows the crossing; the preview must show the same text.
func TestPreviewDigestMatchesProductionStoredPreviousDayStaleness(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "fixture.db")
	db, err := store.Open(ctx, path)
	if err != nil {
		t.Fatalf("open fixture database: %v", err)
	}
	defer db.Close()
	now := time.Date(2026, 12, 4, 22, 30, 0, 0, time.UTC)
	fresh := now.Add(-time.Minute).Format(time.RFC3339Nano)
	old := now.Add(-72 * time.Hour).Format(time.RFC3339Nano)
	for _, statement := range []string{
		`INSERT INTO regions(id, name) VALUES ('dnipro', 'Дніпро')`,
		`INSERT INTO operators(region_id, id, name) VALUES ('dnipro', 'dnem', 'ДнЕМ')`,
		`INSERT INTO queues(region_id, operator_id, queue_key, name) VALUES ('dnipro', 'dnem', '4.1', '4.1')`,
		`INSERT INTO source_activation(id, region_id, source_id, activated_at, epoch) VALUES (1, '', 'miyinvertor', '2026-12-01T00:00:00Z', 1)`,
		fmt.Sprintf(`INSERT INTO source_health(source_id, region_id, operator_id, last_success_at, incompatible) VALUES ('miyinvertor', 'dnipro', 'dnem', %q, 0)`, fresh),
		fmt.Sprintf(`INSERT INTO dnem_publication(source_id, region_id, operator_id, digest, fetched_at) VALUES ('miyinvertor', 'dnipro', 'dnem', 'catalogue', %q)`, fresh),
		`INSERT INTO dnem_publication_queues(source_id, region_id, operator_id, queue_key) VALUES ('miyinvertor', 'dnipro', 'dnem', '4.1')`,
	} {
		if _, err := db.Exec(statement); err != nil {
			t.Fatalf("seed fixture: %v", err)
		}
	}
	for _, seed := range []struct{ id, label, published string }{
		{"snap-prev", "2026-12-04", old},
		{"snap-today", "2026-12-05", fresh},
	} {
		if _, err := db.Exec(`INSERT INTO snapshots(id, source_id, region_id, operator_id, queue_key, date_label,
			publication_state, fetched_at, published_at, has_published_at, first_observed_at, payload_version,
			canonical_digest, offset_mismatch, stale, unavailable_reason)
			VALUES (?, 'miyinvertor', 'dnipro', 'dnem', '4.1', ?, 'scheduled', ?, ?, 1, ?, 'miyinvertor-html-v3', ?, 0, 0, '')`,
			seed.id, seed.label, fresh, seed.published, seed.published, "digest-"+seed.id); err != nil {
			t.Fatalf("seed snapshot %s: %v", seed.id, err)
		}
	}
	for _, row := range []struct{ id, label, start, end string }{
		{"iv-cross", "2026-12-04", "2026-12-04T22:00:00Z", "2026-12-05T03:00:00Z"},
		{"iv-today", "2026-12-05", "2026-12-05T15:00:00Z", "2026-12-05T16:00:00Z"},
	} {
		if _, err := db.Exec(`INSERT INTO intervals(snapshot_id, interval_id, queue_key, date_label, start_utc, end_utc, certainty)
			VALUES (?, ?, '4.1', ?, ?, ?, 'definite')`, map[string]string{"iv-cross": "snap-prev", "iv-today": "snap-today"}[row.id], row.id, row.label, row.start, row.end); err != nil {
			t.Fatalf("seed interval: %v", err)
		}
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("connect fixture: %v", err)
	}
	defer conn.Close()
	var storedStale int
	if err := conn.QueryRowContext(ctx, `SELECT stale FROM snapshots WHERE id='snap-prev'`).Scan(&storedStale); err != nil || storedStale != 0 {
		t.Fatalf("previous-day stored stale = %d, %v; want 0", storedStale, err)
	}
	req := app.PreviewRequest{
		Region: "dnipro", Operator: "dnem", Queue: "4.1", Message: app.PreviewDigest, Now: now,
		Thresholds: ranok.Thresholds{FetchRecency: 15 * time.Minute, MaxPublicationAge: 24 * time.Hour},
	}
	data, err := app.LoadPreviewData(ctx, conn, req)
	if err != nil {
		t.Fatalf("LoadPreviewData: %v", err)
	}
	var today model.Snapshot
	found := false
	for _, snap := range data.Snapshots {
		if snap.ID == "snap-today" {
			today, found = snap, true
		}
		if snap.ID == "snap-prev" && !snap.Stale {
			t.Fatal("fixture previous day must be recomputed stale while stored fresh")
		}
	}
	if !found {
		t.Fatal("today snapshot missing from preview data")
	}
	scope := store.BatchScope{Source: today.Source, Region: req.Region, Operator: req.Operator, Queue: req.Queue, DateLabel: today.DateLabel}
	wantPrevious, err := app.PreviousDayDigestSnapshot(ctx, conn, scope, today)
	if err != nil {
		t.Fatalf("production previous-day read: %v", err)
	}
	if wantPrevious == nil {
		t.Fatal("production digest must trust the stored-fresh previous day")
	}
	if !reflect.DeepEqual(data.DigestPrevious, wantPrevious) {
		t.Fatalf("preview DigestPrevious = %+v, want the production previous-day read %+v", data.DigestPrevious, wantPrevious)
	}
	profile := alert.Profile{Region: data.Scope.Region, RegionLabel: data.RegionName, Operator: data.Scope.Operator, Queue: data.Scope.Queue, Source: today.Source}
	productionParts, err := alert.RenderDigest(profile, today, wantPrevious, now)
	if err != nil {
		t.Fatalf("production digest: %v", err)
	}
	previewParts, err := renderPreview(data, "digest", "")
	if err != nil {
		t.Fatalf("preview digest: %v", err)
	}
	productionText, previewText := strings.Join(productionParts, "\n"), strings.Join(previewParts, "\n")
	if !strings.Contains(productionText, "00:00–05:00") {
		t.Fatalf("production digest omits the crossing row:\n%s", productionText)
	}
	if previewText != productionText {
		t.Fatalf("preview digest differs from production\npreview:\n%s\nproduction:\n%s", previewText, productionText)
	}
	withoutPrevious := data
	withoutPrevious.DigestPrevious = nil
	noCrossing, err := renderPreview(withoutPrevious, "digest", "")
	if err != nil {
		t.Fatalf("preview digest without previous-day data: %v", err)
	}
	if strings.Contains(strings.Join(noCrossing, "\n"), "00:00–05:00") {
		t.Fatalf("preview digest still carries the crossing row without DigestPrevious:\n%s", strings.Join(noCrossing, "\n"))
	}
}

// TestRenderPreviewDigestUsesSelectedAuthoritativePrimary proves the renderer
// consumes the authoritative primary carried by PreviewData instead of
// re-selecting a snapshot from the raw view list. The two snapshots share a
// fetch instant; the day resolver's view would lend its own window, but the
// digest must render the window of the snapshot selected for the digest.
func TestRenderPreviewDigestUsesSelectedAuthoritativePrimary(t *testing.T) {
	kyiv, err := time.LoadLocation(status.KyivZone)
	if err != nil {
		t.Fatalf("load Kyiv zone: %v", err)
	}
	scope := telegram.Scope{Region: "dnipro", Operator: "dnem", Queue: "4.1"}
	label := previewNow.In(kyiv).Format("2006-01-02")
	fetched := previewNow.Add(-time.Hour)
	makeSnapshot := func(id string, published, start time.Time) model.Snapshot {
		return model.Snapshot{
			ID: id, Source: "miyinvertor", Region: scope.Region, Operator: scope.Operator,
			Queue: scope.Queue, DateLabel: label, State: model.StateScheduled,
			Intervals: []model.Interval{{
				ID: "iv-" + id, Queue: scope.Queue, DateLabel: label,
				Start: start, End: start.Add(time.Hour), Certainty: model.CertaintyDefinite,
			}},
			Provenance: model.Provenance{
				Source: "miyinvertor", PayloadVersion: "miyinvertor-html-v3", Digest: "digest-" + id,
				FetchedAt: fetched, PublishedAt: published, HasPublishedAt: true, FirstObservedAt: fetched,
			},
		}
	}
	viewPick := makeSnapshot("snap-resolver", previewNow.Add(-2*time.Minute), time.Date(2026, 12, 5, 21, 0, 0, 0, kyiv))
	authoritative := makeSnapshot("snap-authoritative", previewNow.Add(-3*time.Minute), time.Date(2026, 12, 5, 20, 0, 0, 0, kyiv))
	data := app.PreviewData{
		Snapshots:     []model.Snapshot{viewPick, authoritative},
		Scope:         scope,
		RegionName:    "Дніпро",
		Now:           previewNow,
		DigestPrimary: &authoritative,
	}
	want, err := alert.RenderDigest(alertProfile(data, authoritative), authoritative, nil, previewNow)
	if err != nil {
		t.Fatalf("production digest from authoritative primary: %v", err)
	}
	got, err := renderPreview(data, "digest", "")
	if err != nil {
		t.Fatalf("preview digest: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("preview digest differs from the production digest\npreview:\n%s\nproduction:\n%s",
			strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	text := strings.Join(got, "\n")
	if !strings.Contains(text, "20:00–21:00") || strings.Contains(text, "21:00–22:00") {
		t.Fatalf("digest rendered the view's window instead of the authoritative window:\n%s", text)
	}
}

// previewNow is the fixture rendering instant: 19:55:36 Kyiv on 2026-12-05
// (17:55:36Z; December keeps Kyiv on UTC+2), the screenshot fixture clock.
var previewNow = time.Date(2026, 12, 5, 17, 55, 36, 0, time.UTC)

func envLookup(env map[string]string) func(string) string {
	return func(key string) string { return env[key] }
}

// previewFixtureDB builds a migrated fixture database for the dnipro/dnem/4.1
// scope with fresh previous-day, today, and tomorrow snapshots whose intervals
// reproduce the 2026-12-05 screenshot shape: 13:00–13:30, 13:30–16:00, a
// possible 16:00–16:30, and an uncovered 16:30–00:00 current power gap.
func previewFixtureDB(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "fixture.db")
	db, err := store.Open(context.Background(), path)
	if err != nil {
		t.Fatalf("open fixture database: %v", err)
	}
	defer db.Close()
	stale := previewNow.Add(-2 * time.Hour).Format(time.RFC3339Nano)
	fresh := previewNow.Add(-time.Minute).Format(time.RFC3339Nano)
	statements := []string{
		`INSERT INTO regions(id, name) VALUES ('dnipro', 'Дніпро')`,
		`INSERT INTO operators(region_id, id, name) VALUES ('dnipro', 'dnem', 'ДнЕМ')`,
		`INSERT INTO queues(region_id, operator_id, queue_key, name) VALUES ('dnipro', 'dnem', '4.1', '4.1')`,
		`INSERT INTO source_activation(id, region_id, source_id, activated_at, epoch) VALUES (1, '', 'miyinvertor', '2026-12-01T00:00:00Z', 1)`,
		fmt.Sprintf(`INSERT INTO source_health(source_id, region_id, operator_id, last_success_at, incompatible) VALUES ('miyinvertor', 'dnipro', 'dnem', %q, 0)`, fresh),
		fmt.Sprintf(`INSERT INTO dnem_publication(source_id, region_id, operator_id, digest, fetched_at) VALUES ('miyinvertor', 'dnipro', 'dnem', 'catalogue-digest', %q)`, stale),
		`INSERT INTO dnem_publication_queues(source_id, region_id, operator_id, queue_key) VALUES ('miyinvertor', 'dnipro', 'dnem', '4.1')`,
	}
	for _, statement := range statements {
		if _, err := db.Exec(statement); err != nil {
			t.Fatalf("seed fixture: %v", err)
		}
	}
	type snapshotSeed struct {
		id     string
		label  string
		reason string
		cuts   [][3]string // start, end (UTC), certainty
	}
	seeds := []snapshotSeed{
		{id: "snap-prev", label: "2026-12-04", reason: "previous", cuts: [][3]string{{"2026-12-04T07:00:00Z", "2026-12-04T08:00:00Z", "definite"}}},
		{id: "snap-today", label: "2026-12-05", reason: "today", cuts: [][3]string{
			{"2026-12-05T11:00:00Z", "2026-12-05T11:30:00Z", "definite"},
			{"2026-12-05T11:30:00Z", "2026-12-05T14:00:00Z", "definite"},
			{"2026-12-05T14:00:00Z", "2026-12-05T14:30:00Z", "possible"},
		}},
		{id: "snap-tomorrow", label: "2026-12-06", reason: "tomorrow", cuts: [][3]string{
			{"2026-12-06T15:00:00Z", "2026-12-06T15:30:00Z", "definite"},
			{"2026-12-06T15:30:00Z", "2026-12-06T18:00:00Z", "definite"},
			{"2026-12-06T18:00:00Z", "2026-12-06T18:30:00Z", "definite"},
		}},
	}
	for _, seed := range seeds {
		digest := "digest-" + seed.reason
		if _, err := db.Exec(`INSERT INTO snapshots(id, source_id, region_id, operator_id, queue_key, date_label,
			publication_state, fetched_at, published_at, has_published_at, first_observed_at, payload_version,
			canonical_digest, offset_mismatch, stale, unavailable_reason)
			VALUES (?, 'miyinvertor', 'dnipro', 'dnem', '4.1', ?, 'scheduled', ?, ?, 1, ?, 'miyinvertor-html-v3', ?, 0, 0, '')`,
			seed.id, seed.label, stale, stale, stale, digest); err != nil {
			t.Fatalf("seed snapshot %s: %v", seed.id, err)
		}
		for index, cut := range seed.cuts {
			if _, err := db.Exec(`INSERT INTO intervals(snapshot_id, interval_id, queue_key, date_label, start_utc, end_utc, certainty)
				VALUES (?, ?, '4.1', ?, ?, ?, ?)`, seed.id, fmt.Sprintf("i-%s-%d", seed.reason, index), seed.label, cut[0], cut[1], cut[2]); err != nil {
				t.Fatalf("seed interval: %v", err)
			}
		}
	}
	return path
}

// longDayFixtureDB adds full days of short outages to today and tomorrow so
// both the /day reply and the tomorrow-publication timeline must split into
// several parts even before any label is reserved.
func longDayFixtureDB(t *testing.T) string {
	t.Helper()
	path := previewFixtureDB(t)
	db, err := store.Open(context.Background(), path)
	if err != nil {
		t.Fatalf("reopen fixture: %v", err)
	}
	defer db.Close()
	for _, snapshotID := range []string{"snap-today", "snap-tomorrow"} {
		dayStart := time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC)
		label := "2026-12-05"
		if snapshotID == "snap-tomorrow" {
			dayStart = time.Date(2026, 12, 6, 0, 0, 0, 0, time.UTC)
			label = "2026-12-06"
		}
		for index := range 240 {
			from := dayStart.Add(time.Duration(index) * 6 * time.Minute)
			to := from.Add(3 * time.Minute)
			if _, err := db.Exec(`INSERT INTO intervals(snapshot_id, interval_id, queue_key, date_label, start_utc, end_utc, certainty)
				VALUES (?, ?, '4.1', ?, ?, ?, 'definite')`,
				snapshotID, fmt.Sprintf("filler-%s-%d", snapshotID, index), label, from.Format(time.RFC3339Nano), to.Format(time.RFC3339Nano)); err != nil {
				t.Fatalf("seed filler interval: %v", err)
			}
		}
	}
	return path
}

func writePreviewConfig(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "preview.json")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	return path
}

func dayConfigBody(dbPath string, chatID int64) string {
	return kindConfigBody("day", dbPath, chatID)
}

func digestConfigBody(dbPath string, chatID int64) string {
	return kindConfigBody("digest", dbPath, chatID)
}

func publicationConfigBody(dbPath string, chatID int64) string {
	return kindConfigBody("tomorrow_publication", dbPath, chatID)
}

func kindConfigBody(message, dbPath string, chatID int64) string {
	if chatID == 0 {
		return fmt.Sprintf(`{"db_path":%q,"region":"dnipro","operator":"dnem","queue":"4.1","message":%q}`, dbPath, message)
	}
	return fmt.Sprintf(`{"db_path":%q,"region":"dnipro","operator":"dnem","queue":"4.1","message":%q,"chat_id":%d}`, dbPath, message, chatID)
}

// fakeBotAPI records sendMessage requests in order and answers with the given
// status and body.
type fakeBotAPI struct {
	server   *httptest.Server
	requests []struct {
		ChatID    int64  `json:"chat_id"`
		Text      string `json:"text"`
		ParseMode string `json:"parse_mode"`
	}
	respond func(index int, w http.ResponseWriter)
}

func newFakeBotAPI(t *testing.T, respond func(index int, w http.ResponseWriter)) *fakeBotAPI {
	t.Helper()
	fake := &fakeBotAPI{respond: respond}
	fake.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload struct {
			ChatID    int64  `json:"chat_id"`
			Text      string `json:"text"`
			ParseMode string `json:"parse_mode"`
		}
		body, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(body, &payload)
		fake.requests = append(fake.requests, payload)
		if fake.respond != nil {
			fake.respond(len(fake.requests)-1, w)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"ok":true,"result":{"message_id":7,"date":1,"chat":{"id":42}}}`)
	}))
	t.Cleanup(fake.server.Close)
	return fake
}

func okResponse(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json")
	fmt.Fprint(w, `{"ok":true,"result":{"message_id":7,"date":1,"chat":{"id":42}}}`)
}

func TestPreviewConfigValidation(t *testing.T) {
	dir := t.TempDir()
	write := func(body string) string {
		path := filepath.Join(dir, "preview.json")
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatalf("write config: %v", err)
		}
		return path
	}
	cases := []struct {
		name    string
		body    string
		send    bool
		wantErr string
	}{
		{name: "valid print-only", body: `{"db_path":"fixture.db","region":"dnipro","operator":"dnem","queue":"4.1","message":"day"}`},
		{name: "valid send", body: `{"db_path":"fixture.db","region":"dnipro","operator":"dnem","queue":"4.1","message":"day","chat_id":42}`, send: true},
		{name: "unknown field", body: `{"db_path":"d","region":"r","operator":"o","queue":"q","message":"day","scope":"x"}`, wantErr: "unknown field"},
		{name: "missing db_path", body: `{"region":"r","operator":"o","queue":"q","message":"day"}`, wantErr: "db_path"},
		{name: "missing message", body: `{"db_path":"d","region":"r","operator":"o","queue":"q"}`, wantErr: "message"},
		{name: "token field", body: `{"db_path":"d","region":"r","operator":"o","queue":"q","message":"day","bot_token":"x"}`, wantErr: "token"},
		{name: "unknown message kind", body: `{"db_path":"d","region":"r","operator":"o","queue":"q","message":"week"}`, wantErr: "now, day, tomorrow"},
		{name: "missing send chat id", body: `{"db_path":"d","region":"r","operator":"o","queue":"q","message":"day"}`, send: true, wantErr: "chat_id"},
		{name: "zero send chat id", body: `{"db_path":"d","region":"r","operator":"o","queue":"q","message":"day","chat_id":0}`, send: true, wantErr: "chat_id"},
		{name: "malformed json", body: `{"db_path":`, wantErr: "preview config"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := parsePreviewConfig(write(tc.body), tc.send)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("parsePreviewConfig: %v", err)
				}
				if cfg.Message != "day" || cfg.Region != "dnipro" {
					t.Fatalf("unexpected config %+v", cfg)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error = %v, want it to contain %q", err, tc.wantErr)
			}
		})
	}
}

func TestPreviewConfigResolvesRelativeDatabasePathAgainstConfigDirectory(t *testing.T) {
	dir := t.TempDir()
	configPath := filepath.Join(dir, "preview.json")
	if err := os.WriteFile(configPath, []byte(`{"db_path":"data/fixture.db","region":"dnipro","operator":"dnem","queue":"4.1","message":"day"}`), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	cfg, err := parsePreviewConfig(configPath, false)
	if err != nil {
		t.Fatalf("parsePreviewConfig: %v", err)
	}
	if cfg.DBPath != filepath.Join(dir, "data", "fixture.db") {
		t.Fatalf("db path = %q, want it resolved under the config directory", cfg.DBPath)
	}
}

func TestPreviewPrintOnlyMakesNoNetworkCallAndNeedsNoToken(t *testing.T) {
	dbPath := previewFixtureDB(t)
	fake := newFakeBotAPI(t, nil)
	configPath := writePreviewConfig(t, dayConfigBody(dbPath, 0))
	var stdout, stderr strings.Builder
	code := run(context.Background(), []string{"preview", "-config", configPath},
		envLookup(map[string]string{"ENERGYMK_TELEGRAM_API_BASE_URL": fake.server.URL}), strings.NewReader(""), &stdout, &stderr, Dependencies{Now: func() time.Time { return previewNow }})
	if code != 0 {
		t.Fatalf("exit = %d, stderr = %q", code, stderr.String())
	}
	if len(fake.requests) != 0 {
		t.Fatalf("print-only preview made %d network request(s), want 0", len(fake.requests))
	}
	if !strings.Contains(stdout.String(), "сьогодні") {
		t.Fatalf("print-only output lacks the dated header: %q", stdout.String())
	}
	if strings.Contains(stdout.String(), previewLabel) {
		t.Fatalf("print-only output must not carry the test label: %q", stdout.String())
	}
}

// TestPreviewCloseFailureKeepsResultAndHidesRawError proves a read-only
// database close failure is reported with one fixed diagnostic while the
// printed preview and exit status stay unchanged and the raw close error is
// never written.
func TestPreviewCloseFailureKeepsResultAndHidesRawError(t *testing.T) {
	const rawClose = "close failed: operator=SECRET"
	configPath := writePreviewConfig(t, dayConfigBody(previewFixtureDB(t), 0))
	closeCalls := 0
	var stdout, stderr strings.Builder
	code := run(context.Background(), []string{"preview", "-config", configPath}, envLookup(nil),
		strings.NewReader(""), &stdout, &stderr, Dependencies{
			Now: func() time.Time { return previewNow },
			CloseDB: func(closer io.Closer) error {
				closeCalls++
				if err := closer.Close(); err != nil {
					return errors.Join(err, errors.New(rawClose))
				}
				return errors.New(rawClose)
			},
		})
	if code != 0 {
		t.Fatalf("exit = %d, want 0 (stderr = %q)", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "сьогодні") {
		t.Fatalf("stdout lacks the rendered preview: %q", stdout.String())
	}
	if !strings.Contains(stderr.String(), "adminctl: cannot close read-only database") {
		t.Fatalf("stderr = %q, want the close diagnostic", stderr.String())
	}
	if strings.Contains(stderr.String(), rawClose) || strings.Contains(stderr.String(), "SECRET") {
		t.Fatalf("stderr leaked the raw close error: %q", stderr.String())
	}
	if closeCalls != 1 {
		t.Fatalf("close calls = %d, want 1", closeCalls)
	}
}

// TestPreviewFailuresDoNotLeakScopeIdentifiersOrToken pins task 7.2 at the
// CLI boundary: stale, missing and unusable failures must still explain why
// they failed, but stderr must not carry the queue, region, operator, source,
// or bot token, and stdout must carry no rendered schedule. A successful
// print still carries the required rendered queue line.
func TestPreviewFailuresDoNotLeakScopeIdentifiersOrToken(t *testing.T) {
	const token = "fixture-token-7f3a-secret"
	leaks := []string{"4.1", "9.9", "dnipro", "dnem", "miyinvertor", token}

	mutatedDB := func(t *testing.T, statements ...string) string {
		t.Helper()
		path := previewFixtureDB(t)
		db, err := store.Open(context.Background(), path)
		if err != nil {
			t.Fatalf("reopen fixture: %v", err)
		}
		defer db.Close()
		for _, statement := range statements {
			if _, err := db.Exec(statement); err != nil {
				t.Fatalf("mutate fixture: %v", err)
			}
		}
		return path
	}
	staleSource := func(t *testing.T) string {
		return mutatedDB(t, `UPDATE source_health SET last_success_at = '2026-12-05T15:00:00Z' WHERE source_id = 'miyinvertor'`)
	}
	expectFailure := func(t *testing.T, dbPath, configBody, wantReason string) {
		t.Helper()
		configPath := writePreviewConfig(t, configBody)
		fake := newFakeBotAPI(t, nil)
		var stdout, stderr strings.Builder
		code := run(context.Background(), []string{"preview", "-config", configPath, "-send"},
			envLookup(map[string]string{
				"ENERGYMK_TELEGRAM_BOT_TOKEN":    token,
				"ENERGYMK_TELEGRAM_API_BASE_URL": fake.server.URL,
			}), strings.NewReader(""), &stdout, &stderr,
			Dependencies{Now: func() time.Time { return previewNow }})
		if code == 0 {
			t.Fatalf("exit = 0, want failure; stderr = %q", stderr.String())
		}
		if len(fake.requests) != 0 {
			t.Fatalf("failed preview made %d send request(s), want 0", len(fake.requests))
		}
		text := stderr.String()
		if !strings.Contains(text, "adminctl: load preview data:") || !strings.Contains(text, wantReason) {
			t.Fatalf("failure lacks its reason %q: %q", wantReason, text)
		}
		for _, leak := range leaks {
			if strings.Contains(text, leak) {
				t.Fatalf("stderr leaks %q: %q", leak, text)
			}
		}
		if stdout.Len() != 0 {
			t.Fatalf("failed preview printed a schedule: %q", stdout.String())
		}
	}
	cases := []struct {
		name, reason string
		db           func(*testing.T) string
		config       func(string) string
	}{
		{"stale", "the latest snapshot is stale", staleSource, func(path string) string { return dayConfigBody(path, 42) }},
		{"missing", "no snapshot for the primary day", func(t *testing.T) string { return previewFixtureDB(t) },
			func(path string) string {
				return fmt.Sprintf(`{"db_path":%q,"region":"dnipro","operator":"dnem","queue":"9.9","message":"day","chat_id":42}`, path)
			}},
		{"unpublished", "the day is unpublished", func(t *testing.T) string {
			return mutatedDB(t, `UPDATE snapshots SET publication_state = 'unpublished' WHERE id = 'snap-today'`)
		}, func(path string) string { return dayConfigBody(path, 42) }},
		{"unknown", "the publication state is unknown", func(t *testing.T) string {
			return mutatedDB(t, `UPDATE snapshots SET publication_state = 'unknown' WHERE id = 'snap-today'`)
		}, func(path string) string { return dayConfigBody(path, 42) }},
		{"suspended", "suspended", func(t *testing.T) string {
			return mutatedDB(t, `UPDATE snapshots SET unavailable_reason = 'suspended' WHERE id = 'snap-today'`)
		}, func(path string) string { return dayConfigBody(path, 42) }},
		{"no intervals", "no intervals", func(t *testing.T) string {
			return mutatedDB(t, `DELETE FROM intervals WHERE snapshot_id = 'snap-today'`)
		}, func(path string) string { return dayConfigBody(path, 42) }},
		{"digest stale", "authoritative snapshot for digest", staleSource, func(path string) string { return digestConfigBody(path, 42) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := tc.db(t)
			expectFailure(t, path, tc.config(path), tc.reason)
		})
	}

	t.Run("success keeps the required rendered queue line", func(t *testing.T) {
		configPath := writePreviewConfig(t, dayConfigBody(previewFixtureDB(t), 0))
		var stdout, stderr strings.Builder
		if code := run(context.Background(), []string{"preview", "-config", configPath},
			envLookup(nil), strings.NewReader(""), &stdout, &stderr,
			Dependencies{Now: func() time.Time { return previewNow }}); code != 0 {
			t.Fatalf("exit = %d, stderr = %q", code, stderr.String())
		}
		if !strings.Contains(stdout.String(), "Черга <b>4.1</b>") {
			t.Fatalf("rendered preview lost the required queue line: %q", stdout.String())
		}
		if stderr.Len() != 0 {
			t.Fatalf("successful preview wrote stderr: %q", stderr.String())
		}
	})
}

func TestPreviewSendSendsLabelledPartsInOrder(t *testing.T) {
	dbPath := longDayFixtureDB(t)
	fake := newFakeBotAPI(t, nil)
	configPath := writePreviewConfig(t, publicationConfigBody(dbPath, 42))
	var stdout, stderr strings.Builder
	code := run(context.Background(), []string{"preview", "-config", configPath, "-send"},
		envLookup(map[string]string{
			"ENERGYMK_TELEGRAM_BOT_TOKEN":    "fixture-token",
			"ENERGYMK_TELEGRAM_API_BASE_URL": fake.server.URL,
			"ENERGYMK_FETCH_RECENCY":         "3h",
		}), strings.NewReader(""), &stdout, &stderr, Dependencies{Now: func() time.Time { return previewNow }})
	if code != 0 {
		t.Fatalf("exit = %d, stderr = %q", code, stderr.String())
	}
	if len(fake.requests) < 2 {
		t.Fatalf("multipart preview sent %d request(s), want at least 2", len(fake.requests))
	}
	for index, request := range fake.requests {
		if request.ChatID != 42 {
			t.Fatalf("part %d went to chat %d, want 42", index+1, request.ChatID)
		}
		if request.ParseMode != "HTML" {
			t.Fatalf("part %d parse mode = %q, want HTML", index+1, request.ParseMode)
		}
		if !strings.HasPrefix(request.Text, previewLabel) {
			t.Fatalf("part %d does not start with the test label: %q", index+1, request.Text[:min(60, len(request.Text))])
		}
		if units := utf16Units(request.Text); units > previewMessageBound {
			t.Fatalf("labelled part %d carries %d units, over the bound", index+1, units)
		}
		if !strings.Contains(request.Text, fmt.Sprintf("(%d/%d)", index+1, len(fake.requests))) {
			t.Fatalf("part %d lacks its (k/N) marker for %d part(s)", index+1, len(fake.requests))
		}
	}
	if !strings.Contains(stderr.String(), fmt.Sprintf("sent %d labelled test part(s)", len(fake.requests))) {
		t.Fatalf("stderr lacks the sent summary: %q", stderr.String())
	}
}

// TestPreviewSendSuccessLogKeepsCountWithoutChatIDOrToken pins task 7.2 on the
// successful send path: the operator still sees how many labelled parts were
// sent, but neither the chat ID nor the bot token appears in the log.
func TestPreviewSendSuccessLogKeepsCountWithoutChatIDOrToken(t *testing.T) {
	const chatID = 4242424242
	const token = "fixture-token-7f3a-secret"
	dbPath := longDayFixtureDB(t)
	fake := newFakeBotAPI(t, nil)
	configPath := writePreviewConfig(t, publicationConfigBody(dbPath, chatID))
	var stdout, stderr strings.Builder
	code := run(context.Background(), []string{"preview", "-config", configPath, "-send"},
		envLookup(map[string]string{
			"ENERGYMK_TELEGRAM_BOT_TOKEN":    token,
			"ENERGYMK_TELEGRAM_API_BASE_URL": fake.server.URL,
			"ENERGYMK_FETCH_RECENCY":         "3h",
		}), strings.NewReader(""), &stdout, &stderr, Dependencies{Now: func() time.Time { return previewNow }})
	if code != 0 {
		t.Fatalf("exit = %d, stderr = %q", code, stderr.String())
	}
	if len(fake.requests) < 2 {
		t.Fatalf("multipart preview sent %d request(s), want at least 2", len(fake.requests))
	}
	for _, request := range fake.requests {
		if request.ChatID != chatID {
			t.Fatalf("send went to chat %d, want %d", request.ChatID, chatID)
		}
	}
	log := stderr.String()
	if !strings.Contains(log, fmt.Sprintf("sent %d labelled test part(s)", len(fake.requests))) {
		t.Fatalf("success log lacks the part-count confirmation: %q", log)
	}
	if strings.Contains(log, fmt.Sprint(chatID)) {
		t.Fatalf("success log leaks the chat ID: %q", log)
	}
	if strings.Contains(log, token) {
		t.Fatalf("success log leaks the bot token: %q", log)
	}
}

func TestPreviewSendStopsAtFirstRejectedPart(t *testing.T) {
	dbPath := longDayFixtureDB(t)
	fake := newFakeBotAPI(t, func(index int, w http.ResponseWriter) {
		if index == 1 {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			fmt.Fprint(w, `{"ok":false,"error_code":400,"description":"Bad Request: chat not found"}`)
			return
		}
		okResponse(w)
	})
	configPath := writePreviewConfig(t, publicationConfigBody(dbPath, 42))
	var stderr strings.Builder
	code := run(context.Background(), []string{"preview", "-config", configPath, "-send"},
		envLookup(map[string]string{
			"ENERGYMK_TELEGRAM_BOT_TOKEN":    "fixture-token",
			"ENERGYMK_TELEGRAM_API_BASE_URL": fake.server.URL,
			"ENERGYMK_FETCH_RECENCY":         "3h",
		}), strings.NewReader(""), &strings.Builder{}, &stderr, Dependencies{Now: func() time.Time { return previewNow }})
	if code != 1 {
		t.Fatalf("exit = %d, want 1", code)
	}
	if len(fake.requests) != 2 {
		t.Fatalf("the CLI made %d request(s) after the rejection, want exactly 2", len(fake.requests))
	}
	for _, phrase := range []string{"rejected", "sent prefix", "unsent tail"} {
		if !strings.Contains(stderr.String(), phrase) {
			t.Fatalf("stderr lacks %q: %q", phrase, stderr.String())
		}
	}
}

func TestPreviewSendStopsAtAmbiguousPart(t *testing.T) {
	dbPath := longDayFixtureDB(t)
	fake := newFakeBotAPI(t, func(index int, w http.ResponseWriter) {
		if index == 1 {
			conn, _, err := w.(http.Hijacker).Hijack()
			if err != nil {
				t.Errorf("hijack: %v", err)
				return
			}
			conn.Close()
			return
		}
		okResponse(w)
	})
	configPath := writePreviewConfig(t, publicationConfigBody(dbPath, 42))
	var stderr strings.Builder
	code := run(context.Background(), []string{"preview", "-config", configPath, "-send"},
		envLookup(map[string]string{
			"ENERGYMK_TELEGRAM_BOT_TOKEN":    "fixture-token",
			"ENERGYMK_TELEGRAM_API_BASE_URL": fake.server.URL,
			"ENERGYMK_FETCH_RECENCY":         "3h",
		}), strings.NewReader(""), &strings.Builder{}, &stderr, Dependencies{Now: func() time.Time { return previewNow }})
	if code != 1 {
		t.Fatalf("exit = %d, want 1", code)
	}
	if len(fake.requests) != 2 {
		t.Fatalf("the CLI made %d request(s) after the ambiguous part, want exactly 2", len(fake.requests))
	}
	if !strings.Contains(stderr.String(), "uncertain") {
		t.Fatalf("stderr does not report the uncertain part: %q", stderr.String())
	}
}

func TestPreviewSendChangesNoDatabaseRows(t *testing.T) {
	dbPath := previewFixtureDB(t)
	before := countAllRows(t, dbPath)
	fake := newFakeBotAPI(t, nil)
	configPath := writePreviewConfig(t, dayConfigBody(dbPath, 42))
	var stderr strings.Builder
	code := run(context.Background(), []string{"preview", "-config", configPath, "-send"},
		envLookup(map[string]string{
			"ENERGYMK_TELEGRAM_BOT_TOKEN":    "fixture-token",
			"ENERGYMK_TELEGRAM_API_BASE_URL": fake.server.URL,
		}), strings.NewReader(""), &strings.Builder{}, &stderr, Dependencies{Now: func() time.Time { return previewNow }})
	if code != 0 {
		t.Fatalf("exit = %d, stderr = %q", code, stderr.String())
	}
	if after := countAllRows(t, dbPath); !reflect.DeepEqual(before, after) {
		t.Fatalf("database rows changed during the preview send: before %v after %v", before, after)
	}
	if len(fake.requests) == 0 {
		t.Fatal("the send run made no request, want at least one")
	}
}

// countAllRows counts every user-table row so any intent, outbox, attempt, or
// profile insert shows up as a difference.
func countAllRows(t *testing.T, dbPath string) map[string]int64 {
	t.Helper()
	db, err := store.Open(context.Background(), dbPath)
	if err != nil {
		t.Fatalf("open counting connection: %v", err)
	}
	defer db.Close()
	rows, err := db.Query(`SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'`)
	if err != nil {
		t.Fatalf("list tables: %v", err)
	}
	defer rows.Close()
	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatalf("scan table name: %v", err)
		}
		names = append(names, name)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("list tables: %v", err)
	}
	counts := map[string]int64{}
	for _, name := range names {
		var count int64
		if err := db.QueryRow(`SELECT COUNT(*) FROM "` + name + `"`).Scan(&count); err != nil {
			t.Fatalf("count %s: %v", name, err)
		}
		counts[name] = count
	}
	return counts
}

func TestPreviewSendDigestCarriesLabelThroughTimelineSeam(t *testing.T) {
	dbPath := previewFixtureDB(t)
	fake := newFakeBotAPI(t, nil)
	configPath := writePreviewConfig(t, digestConfigBody(dbPath, 42))
	var stderr strings.Builder
	code := run(context.Background(), []string{"preview", "-config", configPath, "-send"},
		envLookup(map[string]string{
			"ENERGYMK_TELEGRAM_BOT_TOKEN":    "fixture-token",
			"ENERGYMK_TELEGRAM_API_BASE_URL": fake.server.URL,
			"ENERGYMK_FETCH_RECENCY":         "3h",
		}), strings.NewReader(""), &strings.Builder{}, &stderr, Dependencies{Now: func() time.Time { return previewNow }})
	if code != 0 {
		t.Fatalf("exit = %d, stderr = %q", code, stderr.String())
	}
	if len(fake.requests) != 1 {
		t.Fatalf("the digest preview sent %d request(s), want exactly 1", len(fake.requests))
	}
	request := fake.requests[0]
	if !strings.HasPrefix(request.Text, previewLabel) {
		t.Fatalf("the digest part does not start with the test label: %q", request.Text[:min(60, len(request.Text))])
	}
	if units := utf16Units(request.Text); units > previewMessageBound {
		t.Fatalf("labelled digest part carries %d units, over the bound", units)
	}
	if !strings.Contains(request.Text, "🟢") {
		t.Fatalf("the digest part lacks the current power-gap row: %q", request.Text)
	}
}

func TestPreviewSendReservesLabelAndResplitsWholeRows(t *testing.T) {
	dbPath := longDayFixtureDB(t)
	fake := newFakeBotAPI(t, nil)
	configPath := writePreviewConfig(t, dayConfigBody(dbPath, 42))
	var stderr strings.Builder
	code := run(context.Background(), []string{"preview", "-config", configPath, "-send"},
		envLookup(map[string]string{
			"ENERGYMK_TELEGRAM_BOT_TOKEN":    "fixture-token",
			"ENERGYMK_TELEGRAM_API_BASE_URL": fake.server.URL,
			"ENERGYMK_FETCH_RECENCY":         "3h",
		}), strings.NewReader(""), &strings.Builder{}, &stderr, Dependencies{Now: func() time.Time { return previewNow }})
	if code != 0 {
		t.Fatalf("exit = %d, stderr = %q", code, stderr.String())
	}
	if len(fake.requests) == 0 {
		t.Fatal("the labelled day preview sent no parts")
	}
	labelled := make([]string, 0, len(fake.requests))
	for index, request := range fake.requests {
		if !strings.HasPrefix(request.Text, previewLabel) {
			t.Fatalf("labelled part %d does not start with the test label", index+1)
		}
		if units := utf16Units(request.Text); units > previewMessageBound {
			t.Fatalf("labelled part %d carries %d units, over the bound", index+1, units)
		}
		labelled = append(labelled, strings.TrimPrefix(request.Text, previewLabel+"\n\n"))
	}
	// The unlabelled production shape for the same data anchors the
	// row-preservation proof: the labelled re-split keeps every whole row
	// exactly once and in order, and it re-formed the boundaries the label
	// pushed over instead of failing the send closed.
	printConfig := writePreviewConfig(t, dayConfigBody(dbPath, 0))
	var stdout strings.Builder
	code = run(context.Background(), []string{"preview", "-config", printConfig},
		envLookup(map[string]string{"ENERGYMK_FETCH_RECENCY": "3h"}),
		strings.NewReader(""), &stdout, &strings.Builder{}, Dependencies{Now: func() time.Time { return previewNow }})
	if code != 0 {
		t.Fatalf("print-only exit = %d", code)
	}
	unlabelled := parsePrintedParts(stdout.String())
	if len(unlabelled) == 0 {
		t.Fatal("the print-only preview printed no parts")
	}
	if reflect.DeepEqual(labelled, unlabelled) {
		t.Fatal("the labelled send kept the unlabelled part boundaries; the label was not reserved before splitting")
	}
	wantRows := scheduleRows(unlabelled)
	gotRows := scheduleRows(labelled)
	if !reflect.DeepEqual(gotRows, wantRows) {
		t.Fatalf("labelled re-split carries %d row(s), want the unlabelled production rows (%d) exactly once and in order",
			len(gotRows), len(wantRows))
	}
}

// TestRenderPreviewReservesTheSendLabel exercises the renderPreview seam
// directly for the kinds the end-to-end send tests do not cover. The /now
// reply has no rows to re-split: the label rides as a prefix on its single
// part and an empty label keeps the exact production shape. The /tomorrow
// reply routes through the labelled day splitter: the fixture packs whole
// rows tightly against the bound, so a part without the label could not carry
// it, and the splitter must reserve the label's UTF-16 units before any
// boundary is chosen and re-split only at whole-row boundaries, keeping every
// row exactly once and in order. The data is built in memory, so the test
// needs no database and no network.
func TestRenderPreviewReservesTheSendLabel(t *testing.T) {
	kyiv, err := time.LoadLocation(status.KyivZone)
	if err != nil {
		t.Fatalf("load Kyiv zone: %v", err)
	}
	scope := telegram.Scope{
		Region:   model.RegionID("dnipro"),
		Operator: model.OperatorID("dnem"),
		Queue:    model.QueueKey("4.1"),
	}
	todayLabel := previewNow.In(kyiv).Format("2006-01-02")
	tomorrowLabel := previewNow.In(kyiv).AddDate(0, 0, 1).Format("2006-01-02")
	fetched := previewNow.Add(-time.Hour)
	today := model.Snapshot{
		ID: "snap-now", Source: "ranok", Region: scope.Region, Operator: scope.Operator,
		Queue: scope.Queue, DateLabel: todayLabel, State: model.StateScheduled,
		Intervals: []model.Interval{{
			ID:        "q/4.1/current",
			Queue:     scope.Queue,
			DateLabel: todayLabel,
			Start:     time.Date(2026, 12, 5, 19, 0, 0, 0, kyiv),
			End:       time.Date(2026, 12, 5, 21, 0, 0, 0, kyiv),
			Certainty: model.CertaintyDefinite,
		}},
		Provenance: model.Provenance{
			Source: "ranok", PayloadVersion: "ranok-nextjs-flight-v1", Digest: "digest-now",
			FetchedAt: fetched, FirstObservedAt: fetched,
		},
	}
	// Full-day tomorrow: a 90-second outage every third minute keeps the rows
	// separate and packs the reply against the message bound.
	tomorrowRows := make([]model.Interval, 0, 480)
	for index := range 480 {
		from := time.Date(2026, 12, 6, 0, 0, 0, 0, kyiv).Add(time.Duration(index) * 3 * time.Minute)
		tomorrowRows = append(tomorrowRows, model.Interval{
			ID:        fmt.Sprintf("q/4.1/%s-%03d", tomorrowLabel, index),
			Queue:     scope.Queue,
			DateLabel: tomorrowLabel,
			Start:     from,
			End:       from.Add(90 * time.Second),
			Certainty: model.CertaintyDefinite,
		})
	}
	tomorrow := model.Snapshot{
		ID: "snap-tomorrow", Source: "ranok", Region: scope.Region, Operator: scope.Operator,
		Queue: scope.Queue, DateLabel: tomorrowLabel, State: model.StateScheduled,
		Intervals: tomorrowRows,
		Provenance: model.Provenance{
			Source: "ranok", PayloadVersion: "ranok-nextjs-flight-v1", Digest: "digest-tomorrow",
			FetchedAt: fetched, FirstObservedAt: fetched,
		},
	}
	data := app.PreviewData{
		Snapshots:  []model.Snapshot{today, tomorrow},
		Scope:      scope,
		RegionName: "Дніпро",
		Emergency:  status.EmergencyNotApplicable,
		FetchedAt:  fetched,
		Now:        previewNow,
	}

	nowLabelled, err := renderPreview(data, "now", previewLabel)
	if err != nil {
		t.Fatalf("now: renderPreview: %v", err)
	}
	if len(nowLabelled) != 1 || !strings.HasPrefix(nowLabelled[0], previewLabel) {
		t.Fatalf("labelled /now = %d part(s), want one part prefixed with the test label", len(nowLabelled))
	}
	nowPlain, err := renderPreview(data, "now", "")
	if err != nil {
		t.Fatalf("now print-only: renderPreview: %v", err)
	}
	if len(nowPlain) != 1 || strings.Contains(nowPlain[0], previewLabel) {
		t.Fatal("print-only /now must render the production shape without the label")
	}

	unlabelled, err := renderPreview(data, "tomorrow", "")
	if err != nil {
		t.Fatalf("tomorrow print-only: renderPreview: %v", err)
	}
	if len(unlabelled) < 2 {
		t.Fatalf("the tomorrow fixture renders %d part(s), want a multi-part day", len(unlabelled))
	}
	labelUnits := utf16Units(previewLabel + "\n\n")
	packed := false
	for _, part := range unlabelled {
		if utf16Units(part) > previewMessageBound-labelUnits {
			packed = true
		}
	}
	if !packed {
		t.Fatal("the tomorrow fixture has no part too tight for the label; the reservation would be untested")
	}
	labelled, err := renderPreview(data, "tomorrow", previewLabel)
	if err != nil {
		t.Fatalf("tomorrow: renderPreview: %v", err)
	}
	if len(labelled) == 0 {
		t.Fatal("the labelled tomorrow rendered no parts")
	}
	stripped := make([]string, 0, len(labelled))
	for index, part := range labelled {
		if !strings.HasPrefix(part, previewLabel) {
			t.Fatalf("labelled tomorrow part %d does not start with the test label", index+1)
		}
		if units := utf16Units(part); units > previewMessageBound {
			t.Fatalf("labelled tomorrow part %d carries %d units, over the bound", index+1, units)
		}
		stripped = append(stripped, strings.TrimPrefix(part, previewLabel+"\n\n"))
	}
	if reflect.DeepEqual(stripped, unlabelled) {
		t.Fatal("the labelled tomorrow kept the unlabelled part boundaries; the label was not reserved before splitting")
	}
	wantRows := scheduleRows(unlabelled)
	if gotRows := scheduleRows(stripped); !reflect.DeepEqual(gotRows, wantRows) {
		t.Fatalf("the labelled tomorrow re-split carries %d row(s), want the unlabelled %d row(s) exactly once and in order",
			len(gotRows), len(wantRows))
	}
}

// parsePrintedParts splits the print-only framing the CLI writes between
// parts back into the bare part texts.
func parsePrintedParts(text string) []string {
	var parts, current []string
	for _, line := range strings.Split(strings.TrimRight(text, "\n"), "\n") {
		if strings.HasPrefix(line, "--- part ") {
			parts = append(parts, strings.Join(current, "\n"))
			current = nil
			continue
		}
		current = append(current, line)
	}
	if len(current) > 0 {
		parts = append(parts, strings.Join(current, "\n"))
	}
	return parts
}

// scheduleRows drops each part's repeated dated header line and the final
// part's freshness line, leaving the ordered whole schedule rows.
func scheduleRows(parts []string) []string {
	var rows []string
	for index, part := range parts {
		lines := strings.Split(part, "\n")
		if index == len(parts)-1 && len(lines) > 0 {
			lines = lines[:len(lines)-1]
		}
		if len(lines) > 1 {
			rows = append(rows, lines[1:]...)
		}
	}
	return rows
}

func TestCommandsExposeNoPreviewOrTestMessage(t *testing.T) {
	want := []string{"start", "now", "day", "tomorrow", "profiles", "config", "all", "dnd", "silence", "help"}
	commands := telegram.Commands()
	got := make([]string, 0, len(commands))
	for _, command := range commands {
		got = append(got, command.Name)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("bot commands = %v, want %v", got, want)
	}
	if len(telegram.Menu()) != len(want) {
		t.Fatalf("menu size = %d, want %d", len(telegram.Menu()), len(want))
	}
}

func TestDocumentedPreviewCommandsRunAgainstFixture(t *testing.T) {
	doc, err := os.ReadFile(filepath.Join("..", "..", "docs", "preview.md"))
	if err != nil {
		t.Fatalf("read operator documentation: %v", err)
	}
	var commands [][]string
	for _, line := range strings.Split(string(doc), "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "adminctl preview") {
			continue
		}
		fields := strings.Fields(line)
		fields = fields[1:]
		for index, field := range fields {
			if field == "-config" && index+1 < len(fields) {
				fields[index+1] = "@CONFIG@"
			}
		}
		commands = append(commands, fields)
	}
	if len(commands) < 2 {
		t.Fatalf("documentation shows %d preview command(s), want at least a print and a send example", len(commands))
	}
	for _, fields := range commands {
		t.Run(strings.Join(fields, "_"), func(t *testing.T) {
			dbPath := previewFixtureDB(t)
			fake := newFakeBotAPI(t, nil)
			configPath := writePreviewConfig(t, dayConfigBody(dbPath, 42))
			env := map[string]string{}
			for index, field := range fields {
				if field == "@CONFIG@" {
					fields[index] = configPath
				}
				if field == "-send" {
					env["ENERGYMK_TELEGRAM_BOT_TOKEN"] = "fixture-token"
					env["ENERGYMK_TELEGRAM_API_BASE_URL"] = fake.server.URL
				}
			}
			var stderr strings.Builder
			code := run(context.Background(), fields, envLookup(env), strings.NewReader(""), &strings.Builder{}, &stderr, Dependencies{Now: func() time.Time { return previewNow }})
			if code != 0 {
				t.Fatalf("documented command %v exited %d: %s", fields, code, stderr.String())
			}
			if strings.Contains(strings.Join(fields, " "), "-send") && len(fake.requests) == 0 {
				t.Fatal("the documented -send command made no request against the fake API")
			}
			if !strings.Contains(strings.Join(fields, " "), "-send") && len(fake.requests) != 0 {
				t.Fatal("a documented print-only command made a network request")
			}
		})
	}
}

// snapshotPreviewDBBytes captures the database and WAL of a disposable copy.
// A transient -shm file carries no database content and is not compared.
func snapshotPreviewDBBytes(t *testing.T, path string) map[string][]byte {
	t.Helper()
	files := make(map[string][]byte, 2)
	for _, suffix := range []string{"", "-wal"} {
		body, err := os.ReadFile(path + suffix)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			t.Fatalf("read %s: %v", path+suffix, err)
		}
		files[path+suffix] = body
	}
	return files
}

// TestCompletePreviewLeavesDatabaseAndWALByteIdentical runs every preview kind
// and a labelled multipart send against a disposable WAL-mode copy and proves
// the database and WAL bytes never change.
func TestCompletePreviewLeavesDatabaseAndWALByteIdentical(t *testing.T) {
	ctx := context.Background()
	path := longDayFixtureDB(t)
	before := snapshotPreviewDBBytes(t, path)
	if len(before) != 2 {
		t.Fatalf("fixture has %d database/WAL files, want both", len(before))
	}
	env := envLookup(map[string]string{"ENERGYMK_FETCH_RECENCY": "3h"})
	for _, kind := range []string{"now", "day", "tomorrow", "digest", "tomorrow_publication"} {
		configPath := writePreviewConfig(t, kindConfigBody(kind, path, 0))
		var stdout, stderr strings.Builder
		if code := run(ctx, []string{"preview", "-config", configPath}, env,
			strings.NewReader(""), &stdout, &stderr, Dependencies{Now: func() time.Time { return previewNow }}); code != 0 {
			t.Fatalf("%s: exit %d: %s", kind, code, stderr.String())
		}
		if stdout.Len() == 0 {
			t.Fatalf("%s: preview printed no schedule", kind)
		}
	}
	fake := newFakeBotAPI(t, nil)
	sendConfig := writePreviewConfig(t, publicationConfigBody(path, 42))
	var stderr strings.Builder
	code := run(ctx, []string{"preview", "-config", sendConfig, "-send"},
		envLookup(map[string]string{
			"ENERGYMK_TELEGRAM_BOT_TOKEN":    "fixture-token",
			"ENERGYMK_TELEGRAM_API_BASE_URL": fake.server.URL,
			"ENERGYMK_FETCH_RECENCY":         "3h",
		}), strings.NewReader(""), &strings.Builder{}, &stderr, Dependencies{Now: func() time.Time { return previewNow }})
	if code != 0 {
		t.Fatalf("send exit %d: %s", code, stderr.String())
	}
	if len(fake.requests) < 2 {
		t.Fatalf("send made %d request(s), want a multipart sequence", len(fake.requests))
	}
	after := snapshotPreviewDBBytes(t, path)
	for name, body := range before {
		if !bytes.Equal(body, after[name]) {
			t.Fatalf("%s changed during complete preview and send", name)
		}
	}
}

// oldPublicationFixtureDB ages source publication evidence past the bot's
// default maximum age while keeping the local fetch instant recent.
func oldPublicationFixtureDB(t *testing.T) string {
	t.Helper()
	ctx := context.Background()
	path := previewFixtureDB(t)
	db, err := store.Open(ctx, path)
	if err != nil {
		t.Fatalf("reopen fixture: %v", err)
	}
	defer db.Close()
	fresh := previewNow.Add(-time.Minute).Format(time.RFC3339Nano)
	old := previewNow.Add(-30 * time.Hour).Format(time.RFC3339Nano)
	for _, statement := range []string{
		`UPDATE source_health SET last_success_at = ` + fmt.Sprintf("%q", fresh),
		`UPDATE snapshots SET fetched_at = ` + fmt.Sprintf("%q", fresh) + `, published_at = ` + fmt.Sprintf("%q", old) + `, first_observed_at = ` + fmt.Sprintf("%q", old) + `, stale = 0`,
	} {
		if _, err := db.Exec(statement); err != nil {
			t.Fatalf("age publication: %v", err)
		}
	}
	return path
}

func TestPreviewAppliesMaxPublicationAgeOverride(t *testing.T) {
	ctx := context.Background()
	path := oldPublicationFixtureDB(t)
	fake := newFakeBotAPI(t, nil)
	configPath := writePreviewConfig(t, dayConfigBody(path, 42))
	sendArgs := []string{"preview", "-config", configPath, "-send"}
	baseEnv := map[string]string{
		"ENERGYMK_TELEGRAM_BOT_TOKEN":    "fixture-token",
		"ENERGYMK_TELEGRAM_API_BASE_URL": fake.server.URL,
	}
	var stdout, stderr strings.Builder
	if code := run(ctx, sendArgs, envLookup(baseEnv), strings.NewReader(""), &stdout, &stderr, Dependencies{Now: func() time.Time { return previewNow }}); code == 0 {
		t.Fatal("preview accepted a 30h-old publication under the 24h default")
	} else if !strings.Contains(stderr.String(), "stale") {
		t.Fatalf("default-threshold failure lacks staleness: %q", stderr.String())
	}
	if stdout.Len() != 0 || len(fake.requests) != 0 {
		t.Fatal("a stale preview printed or sent a schedule")
	}
	override := map[string]string{
		"ENERGYMK_TELEGRAM_BOT_TOKEN":    "fixture-token",
		"ENERGYMK_TELEGRAM_API_BASE_URL": fake.server.URL,
		"ENERGYMK_MAX_PUBLICATION_AGE":   "48h",
	}
	stdout.Reset()
	stderr.Reset()
	if code := run(ctx, sendArgs, envLookup(override), strings.NewReader(""), &stdout, &stderr, Dependencies{Now: func() time.Time { return previewNow }}); code != 0 {
		t.Fatalf("48h override rejected the publication: exit %d: %s", code, stderr.String())
	}
	if len(fake.requests) == 0 || !strings.Contains(fake.requests[0].Text, previewLabel) {
		t.Fatalf("the override preview rendered or sent no labelled test part (%d requests)", len(fake.requests))
	}
	if !strings.Contains(stderr.String(), "labelled test part(s)") {
		t.Fatalf("the override preview recorded no successful send: %q", stderr.String())
	}
}

// productionPreviewParts calls the same production renderer entry points the
// bot uses, from data read through the preview's dedicated connection, without
// going through the CLI's renderPreview switch.
func productionPreviewParts(t *testing.T, path, kind string, scope telegram.Scope) []string {
	t.Helper()
	ctx := context.Background()
	ro, err := store.OpenReadOnly(ctx, path)
	if err != nil {
		t.Fatalf("open read-only: %v", err)
	}
	defer ro.Close()
	data, err := app.LoadPreviewData(ctx, ro.Conn, app.PreviewRequest{
		Region: scope.Region, Operator: scope.Operator, Queue: scope.Queue, Message: app.PreviewMessage(kind), Now: previewNow,
		Thresholds: ranok.Thresholds{FetchRecency: 3 * time.Hour, MaxPublicationAge: 24 * time.Hour},
	})
	if err != nil {
		t.Fatalf("%s: LoadPreviewData: %v", kind, err)
	}
	switch kind {
	case "now":
		view, err := app.BuildNowView(data)
		if err != nil {
			t.Fatal(err)
		}
		return []string{telegram.RenderNow(view)}
	case "day", "tomorrow":
		view, err := app.BuildDayView(data, kind == "tomorrow")
		if err != nil {
			t.Fatal(err)
		}
		if kind == "day" {
			return telegram.RenderTodayMessages(view)
		}
		return telegram.RenderTomorrowMessages(view)
	case "digest":
		if data.DigestPrimary == nil {
			t.Fatal("digest has no authoritative primary")
		}
		parts, err := alert.RenderDigest(alertProfile(data, *data.DigestPrimary), *data.DigestPrimary, data.DigestPrevious, data.Now)
		if err != nil {
			t.Fatal(err)
		}
		return parts
	case "tomorrow_publication":
		day, err := app.BuildStatusDayView(data, true)
		if err != nil {
			t.Fatal(err)
		}
		snapshot, err := daySnapshot(data, true)
		if err != nil {
			t.Fatal(err)
		}
		parts, err := alert.RenderTomorrowPublication(alertProfile(data, snapshot), day, nil)
		if err != nil {
			t.Fatal(err)
		}
		return parts
	default:
		t.Fatalf("unexpected kind %q", kind)
	}
	return nil
}

func TestPrintedPreviewMatchesProductionRenderersForEveryKind(t *testing.T) {
	ctx := context.Background()
	path := longDayFixtureDB(t)
	multipart := 0
	for _, kind := range []string{"now", "day", "tomorrow", "digest", "tomorrow_publication"} {
		configPath := writePreviewConfig(t, kindConfigBody(kind, path, 0))
		var stdout, stderr strings.Builder
		if code := run(ctx, []string{"preview", "-config", configPath},
			envLookup(map[string]string{"ENERGYMK_FETCH_RECENCY": "3h"}),
			strings.NewReader(""), &stdout, &stderr, Dependencies{Now: func() time.Time { return previewNow }}); code != 0 {
			t.Fatalf("%s: exit %d: %s", kind, code, stderr.String())
		}
		got := parsePrintedParts(stdout.String())
		want := productionPreviewParts(t, path, kind, telegram.Scope{Region: "dnipro", Operator: "dnem", Queue: "4.1"})
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("%s printed parts differ from production\nCLI:\n%s\nproduction:\n%s", kind, strings.Join(got, "\n---\n"), strings.Join(want, "\n---\n"))
		}
		if len(got) > 1 {
			multipart++
		}
		for index, part := range got {
			if units := utf16Units(part); units > previewMessageBound {
				t.Fatalf("%s part %d carries %d units over the bound", kind, index+1, units)
			}
		}
		if markers := strings.Count(stdout.String(), "--- part "); markers != len(got)-1 {
			t.Fatalf("%s printed %d part markers, want %d", kind, markers, len(got)-1)
		}
		for index := 1; index < len(got); index++ {
			marker := fmt.Sprintf("--- part %d/%d ---", index+1, len(got))
			if !strings.Contains(stdout.String(), marker) {
				t.Fatalf("%s printed parts lack the %q framing marker", kind, marker)
			}
		}
	}
	if multipart < 3 {
		t.Fatalf("only %d kind(s) produced multipart output, want multipart parity for day, tomorrow, digest and publication", multipart)
	}
}

// TestPreviewActiveEmergencyMatchesLiveRenderer proves that a Mykolaiv
// preview with a confirmed active emergency renders exactly the live text.
func TestPreviewActiveEmergencyMatchesLiveRenderer(t *testing.T) {
	ctx := context.Background()
	path := previewFixtureDB(t)
	db, err := store.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	fresh := previewNow.Add(-time.Minute).Format(time.RFC3339Nano)
	updated := previewNow.UTC().Format(time.RFC3339Nano)
	for _, statement := range []string{
		`INSERT INTO regions(id, name) VALUES ('mykolaiv', 'Миколаїв')`,
		`INSERT INTO operators(region_id, id, name) VALUES ('mykolaiv', 'mykolaivoblenergo', 'Миколаївобленерго')`,
		`INSERT INTO queues(region_id, operator_id, queue_key, name) VALUES ('mykolaiv', 'mykolaivoblenergo', '1.1', '1.1')`,
		fmt.Sprintf(`INSERT INTO source_health(source_id, region_id, operator_id, last_success_at, incompatible) VALUES ('miyinvertor', 'mykolaiv', 'mykolaivoblenergo', %q, 0)`, fresh),
		fmt.Sprintf(`INSERT INTO snapshots(id, source_id, region_id, operator_id, queue_key, date_label, publication_state, fetched_at, published_at, has_published_at, first_observed_at, payload_version, canonical_digest, offset_mismatch, stale, unavailable_reason)
			VALUES ('snap-emergency', 'miyinvertor', 'mykolaiv', 'mykolaivoblenergo', '1.1', '2026-12-05', 'scheduled', %q, %q, 1, %q, 'miyinvertor-html-v3', 'emergency-digest', 0, 0, '')`, fresh, fresh, fresh),
		`INSERT INTO intervals(snapshot_id, interval_id, queue_key, date_label, start_utc, end_utc, certainty)
			VALUES ('snap-emergency', 'emergency-interval', '1.1', '2026-12-05', '2026-12-05T17:00:00Z', '2026-12-05T19:00:00Z', 'definite')`,
	} {
		if _, err := db.Exec(statement); err != nil {
			t.Fatalf("seed mykolaiv emergency fixture: %v", err)
		}
	}
	if _, err := db.Exec(`INSERT INTO emergency_episodes(source_id,region_id,operator_id,state,episode_id,evidence_digest,version,updated_at)
		VALUES (?,?,?,?,?,?,?,?)`, string(offenergy.SourceID), "mykolaiv", string(offenergy.Operator),
		"active", "preview-cli", "preview-cli-digest", 1, updated); err != nil {
		t.Fatalf("seed active emergency: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	configPath := writePreviewConfig(t, fmt.Sprintf(
		`{"db_path":%q,"region":"mykolaiv","operator":"mykolaivoblenergo","queue":"1.1","message":"now"}`, path))
	var stdout, stderr strings.Builder
	if code := run(ctx, []string{"preview", "-config", configPath}, envLookup(map[string]string{}),
		strings.NewReader(""), &stdout, &stderr, Dependencies{Now: func() time.Time { return previewNow }}); code != 0 {
		t.Fatalf("emergency preview exit %d: %s", code, stderr.String())
	}
	scope := telegram.Scope{Region: "mykolaiv", Operator: "mykolaivoblenergo", Queue: "1.1"}
	want := productionPreviewParts(t, path, "now", scope)
	got := parsePrintedParts(stdout.String())
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("active-emergency preview differs from production\nCLI: %q\nproduction: %q", got, want)
	}
	if len(got) != 1 {
		t.Fatalf("active emergency rendered %d parts, want 1", len(got))
	}
	text := got[0]
	if !strings.Contains(text, "<b>"+alert.EmergencyHeadline+"</b>") ||
		!strings.Contains(text, "Черга <b>1.1</b>") ||
		!strings.Contains(text, "Позначено активну чергу GAV/SGAV.") {
		t.Fatalf("active emergency did not reach the rendered text: %q", text)
	}
}

// TestPreviewTomorrowPublicationRejectsApplicabilityWarning pins the live
// alert eligibility policy at the CLI boundary: a tomorrow publication whose
// primary snapshot carries the operator applicability warning is not an
// eligible alert, so the preview fails closed before rendering or network and
// prints no schedule. The /tomorrow command keeps rendering that same snapshot
// as a qualified warning, and an eligible publication still prints and sends.
func TestPreviewTomorrowPublicationRejectsApplicabilityWarning(t *testing.T) {
	ctx := context.Background()
	warned := previewFixtureDB(t)
	db, err := store.Open(ctx, warned)
	if err != nil {
		t.Fatalf("reopen fixture: %v", err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE snapshots SET unavailable_reason = 'schedule_may_not_apply' WHERE id = 'snap-tomorrow'`); err != nil {
		t.Fatalf("apply applicability warning: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close fixture: %v", err)
	}

	t.Run("print rejects warned publication", func(t *testing.T) {
		configPath := writePreviewConfig(t, publicationConfigBody(warned, 0))
		var stdout, stderr strings.Builder
		code := run(ctx, []string{"preview", "-config", configPath},
			envLookup(map[string]string{"ENERGYMK_FETCH_RECENCY": "3h"}),
			strings.NewReader(""), &stdout, &stderr, Dependencies{Now: func() time.Time { return previewNow }})
		if code == 0 {
			t.Fatalf("warned publication printed a schedule: %q", stdout.String())
		}
		if stdout.Len() != 0 {
			t.Fatalf("warned publication printed a schedule: %q", stdout.String())
		}
		if !strings.Contains(stderr.String(), "applicability") {
			t.Fatalf("warned publication failure lacks its eligibility reason: %q", stderr.String())
		}
	})

	t.Run("send rejects warned publication", func(t *testing.T) {
		fake := newFakeBotAPI(t, nil)
		configPath := writePreviewConfig(t, publicationConfigBody(warned, 42))
		var stdout, stderr strings.Builder
		code := run(ctx, []string{"preview", "-config", configPath, "-send"},
			envLookup(map[string]string{
				"ENERGYMK_TELEGRAM_BOT_TOKEN":    "fixture-token",
				"ENERGYMK_TELEGRAM_API_BASE_URL": fake.server.URL,
				"ENERGYMK_FETCH_RECENCY":         "3h",
			}), strings.NewReader(""), &stdout, &stderr, Dependencies{Now: func() time.Time { return previewNow }})
		if code == 0 {
			t.Fatal("warned publication send succeeded")
		}
		if stdout.Len() != 0 {
			t.Fatalf("warned publication send printed a schedule: %q", stdout.String())
		}
		if len(fake.requests) != 0 {
			t.Fatalf("warned publication send made %d request(s), want 0", len(fake.requests))
		}
		if !strings.Contains(stderr.String(), "applicability") {
			t.Fatalf("warned publication send failure lacks its eligibility reason: %q", stderr.String())
		}
	})

	t.Run("tomorrow command keeps the qualified warning", func(t *testing.T) {
		configPath := writePreviewConfig(t, kindConfigBody("tomorrow", warned, 0))
		var stdout, stderr strings.Builder
		code := run(ctx, []string{"preview", "-config", configPath},
			envLookup(map[string]string{"ENERGYMK_FETCH_RECENCY": "3h"}),
			strings.NewReader(""), &stdout, &stderr, Dependencies{Now: func() time.Time { return previewNow }})
		if code != 0 {
			t.Fatalf("warning /tomorrow exit = %d, stderr = %q", code, stderr.String())
		}
		text := stdout.String()
		if !strings.Contains(text, "Стан невідомий") || !strings.Contains(text, "може не застосовуватися") {
			t.Fatalf("warning /tomorrow lost its qualified warning: %q", text)
		}
	})

	t.Run("tomorrow send keeps the qualified warning", func(t *testing.T) {
		fake := newFakeBotAPI(t, nil)
		configPath := writePreviewConfig(t, kindConfigBody("tomorrow", warned, 42))
		var stderr strings.Builder
		code := run(ctx, []string{"preview", "-config", configPath, "-send"},
			envLookup(map[string]string{
				"ENERGYMK_TELEGRAM_BOT_TOKEN":    "fixture-token",
				"ENERGYMK_TELEGRAM_API_BASE_URL": fake.server.URL,
				"ENERGYMK_FETCH_RECENCY":         "3h",
			}), strings.NewReader(""), &strings.Builder{}, &stderr, Dependencies{Now: func() time.Time { return previewNow }})
		if code != 0 {
			t.Fatalf("warning /tomorrow send exit = %d, stderr = %q", code, stderr.String())
		}
		if len(fake.requests) == 0 || !strings.Contains(fake.requests[0].Text, "може не застосовуватися") {
			t.Fatalf("warning /tomorrow send lost its qualified warning (%d requests)", len(fake.requests))
		}
	})

	eligible := previewFixtureDB(t)
	t.Run("eligible publication still prints", func(t *testing.T) {
		configPath := writePreviewConfig(t, publicationConfigBody(eligible, 0))
		var stdout, stderr strings.Builder
		code := run(ctx, []string{"preview", "-config", configPath},
			envLookup(map[string]string{"ENERGYMK_FETCH_RECENCY": "3h"}),
			strings.NewReader(""), &stdout, &stderr, Dependencies{Now: func() time.Time { return previewNow }})
		if code != 0 {
			t.Fatalf("eligible publication exit = %d, stderr = %q", code, stderr.String())
		}
		if !strings.Contains(stdout.String(), "Опубліковано графік на завтра") {
			t.Fatalf("eligible publication lost its headline: %q", stdout.String())
		}
	})

	t.Run("eligible publication still sends", func(t *testing.T) {
		fake := newFakeBotAPI(t, nil)
		configPath := writePreviewConfig(t, publicationConfigBody(eligible, 42))
		var stderr strings.Builder
		code := run(ctx, []string{"preview", "-config", configPath, "-send"},
			envLookup(map[string]string{
				"ENERGYMK_TELEGRAM_BOT_TOKEN":    "fixture-token",
				"ENERGYMK_TELEGRAM_API_BASE_URL": fake.server.URL,
				"ENERGYMK_FETCH_RECENCY":         "3h",
			}), strings.NewReader(""), &strings.Builder{}, &stderr, Dependencies{Now: func() time.Time { return previewNow }})
		if code != 0 {
			t.Fatalf("eligible publication send exit = %d, stderr = %q", code, stderr.String())
		}
		if len(fake.requests) == 0 || !strings.Contains(fake.requests[0].Text, "Опубліковано графік на завтра") {
			t.Fatalf("eligible publication send lost its headline (%d requests)", len(fake.requests))
		}
	})
}

// warnedLongDayFixtureDB turns the multipart day fixture into a fresh
// warning-qualified publication: the snapshots keep their published timelines,
// but the operator notice makes applicability unknown.
func warnedLongDayFixtureDB(t *testing.T) string {
	t.Helper()
	path := longDayFixtureDB(t)
	db, err := store.Open(context.Background(), path)
	if err != nil {
		t.Fatalf("reopen warned fixture: %v", err)
	}
	defer db.Close()
	if _, err := db.Exec(`UPDATE snapshots SET unavailable_reason = 'schedule_may_not_apply' WHERE id IN ('snap-today', 'snap-tomorrow')`); err != nil {
		t.Fatalf("apply applicability warning: %v", err)
	}
	return path
}

// TestWarningQualifiedPreviewMatchesProductionRenderer pins task 4.3 at the
// real CLI entry point: a long, fresh ДнЕМ warning-qualified day and tomorrow
// must print the exact production renderer parts, including colored published
// schedule rows, repeated warning/advisory/header framing, whole-row pagination
// and final-part-only freshness. The colors qualify the publication, not
// measured physical supply.
func TestWarningQualifiedPreviewMatchesProductionRenderer(t *testing.T) {
	ctx := context.Background()
	path := warnedLongDayFixtureDB(t)
	scope := telegram.Scope{Region: "dnipro", Operator: "dnem", Queue: "4.1"}
	warning := "<b>🟡 Стан невідомий</b>"
	advisory := "Опублікований графік може не застосовуватися."
	for _, kind := range []string{"day", "tomorrow"} {
		t.Run(kind, func(t *testing.T) {
			configPath := writePreviewConfig(t, kindConfigBody(kind, path, 0))
			var stdout, stderr strings.Builder
			if code := run(ctx, []string{"preview", "-config", configPath},
				envLookup(map[string]string{"ENERGYMK_FETCH_RECENCY": "3h"}),
				strings.NewReader(""), &stdout, &stderr, Dependencies{Now: func() time.Time { return previewNow }}); code != 0 {
				t.Fatalf("%s warning preview exit %d: %s", kind, code, stderr.String())
			}
			got := parsePrintedParts(stdout.String())
			want := productionPreviewParts(t, path, kind, scope)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("%s warning preview differs from production\nCLI:\n%s\nproduction:\n%s",
					kind, strings.Join(got, "\n---\n"), strings.Join(want, "\n---\n"))
			}
			if len(got) < 2 {
				t.Fatalf("%s warning preview rendered %d part(s), want multipart pagination", kind, len(got))
			}
			dayWord := "сьогодні"
			if kind == "tomorrow" {
				dayWord = "завтра"
			}
			header := "Черга <b>4.1</b> розклад на " + dayWord + " (2026-12-0" + map[string]string{"day": "5", "tomorrow": "6"}[kind] + "):"
			coloredRows := 0
			for index, part := range got {
				for _, frame := range []string{warning, advisory, header} {
					if !strings.Contains(part, frame) {
						t.Errorf("%s part %d misses repeated %q:\n%s", kind, index, frame, part)
					}
				}
				if hasFooter := strings.Contains(part, "Оновлено:"); hasFooter != (index == len(got)-1) {
					t.Errorf("%s part %d freshness placement is wrong:\n%s", kind, index, part)
				}
				for _, line := range strings.Split(part, "\n") {
					if strings.HasPrefix(line, "• ") {
						coloredRows++
						if !strings.HasPrefix(line, "• 🔴 ") && !strings.HasPrefix(line, "• 🟡 ") && !strings.HasPrefix(line, "• 🟢 ") {
							t.Errorf("%s part %d carries an uncolored schedule row %q", kind, index, line)
						}
					}
				}
			}
			if coloredRows == 0 {
				t.Fatalf("%s warning preview carried no schedule rows", kind)
			}
			if markers := strings.Count(stdout.String(), "--- part "); markers != len(got)-1 {
				t.Fatalf("%s printed %d part markers, want %d", kind, markers, len(got)-1)
			}
		})
	}
}
