package load_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"sort"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/announcement"
	"energy-mk/internal/app"
	"energy-mk/internal/clock"
	"energy-mk/internal/config"
	"energy-mk/internal/identity"
	"energy-mk/internal/profile"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/store"
	"energy-mk/internal/testutil"
)

// Trial day used by the load fixtures. The fake clock starts at noon Kyiv on
// this day, so a publication stamped ten minutes earlier is fresh.
const fixtureDay = "2026-11-17"

// kyivAt returns the instant for a Kyiv wall clock on the fixture day.
func kyivAt(t *testing.T, hour, minute int) time.Time {
	t.Helper()
	location, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		t.Fatalf("load Kyiv: %v", err)
	}
	return time.Date(2026, 11, 17, hour, minute, 0, 0, location).UTC()
}

// ranokHit is one request served for a source region.
type ranokHit struct {
	region string
	at     time.Time
}

// sendRecord is one sendMessage call with its start instant.
type sendRecord struct {
	chat int64
	at   time.Time
}

// recorder wraps the fake transport to observe polling requests and sends. It
// never changes a response; it only timestamps and counts what the pipeline
// asked for.
type recorder struct {
	inner http.RoundTripper

	mu          sync.Mutex
	ranok       []ranokHit
	sends       []sendRecord
	inFlight    map[int64]int
	maxInFlight map[int64]int
}

func newRecorder(inner http.RoundTripper) *recorder {
	return &recorder{
		inner:       inner,
		inFlight:    make(map[int64]int),
		maxInFlight: make(map[int64]int),
	}
}

func (r *recorder) RoundTrip(request *http.Request) (*http.Response, error) {
	switch request.URL.Host {
	case "ranok.test":
		region := filepath.Base(request.URL.Path)
		r.mu.Lock()
		r.ranok = append(r.ranok, ranokHit{region: region, at: time.Now()})
		r.mu.Unlock()
		return r.inner.RoundTrip(request)
	case "api.telegram.org":
		if filepath.Base(request.URL.Path) == "sendMessage" {
			return r.sendMessage(request)
		}
	}
	return r.inner.RoundTrip(request)
}

func (r *recorder) sendMessage(request *http.Request) (*http.Response, error) {
	body, err := io.ReadAll(request.Body)
	if err != nil {
		return nil, fmt.Errorf("load recorder: read sendMessage body: %w", err)
	}
	request.Body = io.NopCloser(bytes.NewReader(body))

	var payload struct {
		ChatID int64 `json:"chat_id"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, fmt.Errorf("load recorder: decode sendMessage: %w", err)
	}

	r.mu.Lock()
	r.sends = append(r.sends, sendRecord{chat: payload.ChatID, at: time.Now()})
	r.inFlight[payload.ChatID]++
	if r.inFlight[payload.ChatID] > r.maxInFlight[payload.ChatID] {
		r.maxInFlight[payload.ChatID] = r.inFlight[payload.ChatID]
	}
	r.mu.Unlock()

	response, sendErr := r.inner.RoundTrip(request)

	r.mu.Lock()
	r.inFlight[payload.ChatID]--
	r.mu.Unlock()
	return response, sendErr
}

// ranokHits returns the recorded polling requests in call order.
func (r *recorder) ranokHits() []ranokHit {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]ranokHit(nil), r.ranok...)
}

// sendRecords returns the recorded sendMessage calls in call order.
func (r *recorder) sendRecords() []sendRecord {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]sendRecord(nil), r.sends...)
}

// maxConcurrentPerChat returns the highest number of simultaneous in-flight
// sends observed for one chat.
func (r *recorder) maxConcurrentPerChat() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	highest := 0
	for _, value := range r.maxInFlight {
		if value > highest {
			highest = value
		}
	}
	return highest
}

// harness is one fully composed pipeline over a temporary database.
type harness struct {
	t     *testing.T
	db    *sql.DB
	clock *clock.FakeClock
	rec   *recorder
	pipe  *app.Pipeline
	prof  *profile.Service
}

func newHarness(t *testing.T, pages map[string][]byte, mutate func(*config.Config)) *harness {
	t.Helper()
	t.Setenv("ENERGYMK_RANOK_BASE_URL", "http://ranok.test")

	cfg := config.Config{
		DBPath:             t.TempDir() + "/load.db",
		TelegramBotToken:   "123:test-token",
		SessionKey:         "test-session-key-with-sufficient-entropy",
		TOTPEncryptionKey:  "test-totp-encryption-key-32-bytes",
		EvalInterval:       time.Minute,
		FetchRecency:       15 * time.Minute,
		MaxPublicationAge:  24 * time.Hour,
		RestorationWindow:  15 * time.Minute,
		DeliveryRetention:  180 * 24 * time.Hour,
		AggregateRetention: 730 * 24 * time.Hour,
		GlobalSendPerSec:   20,
		ChatSendPerSec:     20,
	}
	if mutate != nil {
		mutate(&cfg)
	}

	db, err := store.Open(context.Background(), cfg.DBPath)
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	testutil.SeedReference(t, db)

	fake := testutil.NewTransport()
	for region, page := range pages {
		fake.SetRanok(region, page)
	}
	rec := newRecorder(fake)
	now := clock.NewFakeClock(kyivAt(t, 12, 0))

	pipe, err := app.NewPipeline(context.Background(), app.PipelineDeps{
		Config:     cfg,
		DB:         db,
		Clock:      now,
		HTTPClient: &http.Client{Transport: rec},
	})
	if err != nil {
		t.Fatalf("build pipeline: %v", err)
	}
	prof, err := profile.New(db, profile.Options{Clock: now, Source: "ranok"})
	if err != nil {
		t.Fatalf("build profile service: %v", err)
	}
	return &harness{t: t, db: db, clock: now, rec: rec, pipe: pipe, prof: prof}
}

// trialPage is a complete, freshly published page for one enabled region. The
// enabled trial regions share the verified 1.1–6.2 identifiers.
func trialPage(t *testing.T) []byte {
	t.Helper()
	return testutil.Page(t,
		testutil.Operator{
			Name:     "Миколаївобленерго",
			Queues:   testutil.TrialQueues(),
			DataAsOf: "2026-11-17T09:50:00Z",
			Today: &testutil.Day{
				Date:   "2026-11-17T00:00:00+02:00",
				Status: "ScheduleApplies",
				Slots: []testutil.Slot{
					{Queue: "1.1", Start: 540, End: 600},
					{Queue: "1.2", Start: 600, End: 660},
				},
			},
			Tomorrow: &testutil.Day{Date: "2026-11-18T00:00:00+02:00", Status: "NoOutages"},
		})
}

// dniproPage is a complete page carrying both Dnipro operators.
func dniproPage(t *testing.T) []byte {
	t.Helper()
	return testutil.Page(t,
		testutil.Operator{
			Name:     "ДнЕМ (ДТЕК)",
			Queues:   testutil.TrialQueues(),
			DataAsOf: "2026-11-17T09:50:00Z",
			Today:    &testutil.Day{Date: "2026-11-17T00:00:00+02:00", Status: "NoOutages"},
			Tomorrow: &testutil.Day{Date: "2026-11-18T00:00:00+02:00", Status: "NoOutages"},
		},
		testutil.Operator{
			Name:     "ЦЕК",
			Queues:   testutil.TrialQueues(),
			DataAsOf: "2026-11-17T09:50:00Z",
			Today:    &testutil.Day{Date: "2026-11-17T00:00:00+02:00", Status: "NoOutages"},
			Tomorrow: &testutil.Day{Date: "2026-11-18T00:00:00+02:00", Status: "NoOutages"},
		})
}

// gapPageMykolaiv publishes one identifier with no verified mapping next to
// mapped identifiers.
func gapPageMykolaiv(t *testing.T) []byte {
	t.Helper()
	return testutil.Page(t,
		testutil.Operator{
			Name:     "Миколаївобленерго",
			Queues:   append(testutil.TrialQueues(), "7.1"),
			DataAsOf: "2026-11-17T09:50:00Z",
			Today: &testutil.Day{
				Date:   "2026-11-17T00:00:00+02:00",
				Status: "ScheduleApplies",
				Slots: []testutil.Slot{
					{Queue: "1.1", Start: 540, End: 600},
					{Queue: "7.1", Start: 660, End: 720},
				},
			},
		})
}

// gapPageDnipro publishes one unmapped identifier per operator.
func gapPageDnipro(t *testing.T) []byte {
	t.Helper()
	return testutil.Page(t,
		testutil.Operator{
			Name:     "ДнЕМ (ДТЕК)",
			Queues:   append(testutil.TrialQueues(), "7.1"),
			DataAsOf: "2026-11-17T09:50:00Z",
			Today: &testutil.Day{
				Date:   "2026-11-17T00:00:00+02:00",
				Status: "ScheduleApplies",
				Slots:  []testutil.Slot{{Queue: "7.1", Start: 540, End: 600}},
			},
		},
		testutil.Operator{
			Name:     "ЦЕК",
			Queues:   append(testutil.TrialQueues(), "7.2"),
			DataAsOf: "2026-11-17T09:50:00Z",
			Today: &testutil.Day{
				Date:   "2026-11-17T00:00:00+02:00",
				Status: "ScheduleApplies",
				Slots:  []testutil.Slot{{Queue: "7.2", Start: 660, End: 720}},
			},
		})
}

// member is one seeded audience profile.
type member struct {
	userID   identity.UserID
	chatID   identity.ChatID
	region   string
	operator string
	queue    string
}

// seedAudience creates active profiles across both enabled regions and all
// three trial operators, cycling through the verified queues.
func (h *harness) seedAudience(t *testing.T, perOperator int) []member {
	t.Helper()
	ctx := context.Background()
	queues := testutil.TrialQueues()
	buckets := []struct {
		region   string
		operator string
	}{
		{region: "mykolaiv", operator: "mykolaivoblenergo"},
		{region: "dnipro", operator: "dnem"},
		{region: "dnipro", operator: "tsek"},
	}

	members := make([]member, 0, perOperator*len(buckets))
	index := 0
	for _, bucket := range buckets {
		for range perOperator {
			user := identity.UserID(9000 + index)
			chat := identity.ChatID(500000 + index)
			if _, err := h.prof.Start(ctx, profile.Contact{
				UserID:       user,
				ChatID:       chat,
				Username:     fmt.Sprintf("trial%d", index),
				DisplayName:  "Тест",
				LanguageCode: "uk",
			}); err != nil {
				t.Fatalf("start audience profile %d: %v", index, err)
			}
			if _, err := h.prof.SelectRegion(ctx, user, model.RegionID(bucket.region)); err != nil {
				t.Fatalf("select region for audience profile %d: %v", index, err)
			}
			if bucket.region == "dnipro" {
				if _, err := h.prof.SelectOperator(ctx, user, model.OperatorID(bucket.operator)); err != nil {
					t.Fatalf("select operator for audience profile %d: %v", index, err)
				}
			}
			queue := queues[index%len(queues)]
			if _, err := h.prof.SelectQueue(ctx, user, model.QueueKey(queue)); err != nil {
				t.Fatalf("select queue for audience profile %d: %v", index, err)
			}
			members = append(members, member{
				userID:   user,
				chatID:   chat,
				region:   bucket.region,
				operator: bucket.operator,
				queue:    queue,
			})
			index++
		}
	}
	return members
}

// seedAnnouncement stores one already-previewed, due announcement. It uses the
// same columns the console writes so dispatch and pacing run through the real
// service.
func (h *harness) seedAnnouncement(t *testing.T, id, body string, emergency bool) {
	t.Helper()
	rendered, err := announcement.HTMLRenderer{}.Render(body)
	if err != nil {
		t.Fatalf("render announcement %s: %v", id, err)
	}
	now := h.clock.Now().UTC()
	scheduled := now.Add(-time.Minute)
	expires := now.Add(time.Hour)
	emergencyValue := 0
	if emergency {
		emergencyValue = 1
	}
	if _, err := h.db.ExecContext(context.Background(), `
INSERT INTO announcements(id,body,audience,emergency,state,scheduled_at,content_hash,previewed_at,
 expires_at,created_by,created_at,updated_at)
VALUES (?,?,'all',?,'scheduled',?,?,?,?,'admin-1',?,?)`,
		id, body, emergencyValue, testutil.FormatTime(scheduled), announcement.ContentHash(rendered),
		testutil.FormatTime(scheduled), testutil.FormatTime(expires),
		testutil.FormatTime(scheduled), testutil.FormatTime(scheduled)); err != nil {
		t.Fatalf("seed announcement %s: %v", id, err)
	}
}

// sortStrings returns a sorted copy.
func sortStrings(values []string) []string {
	sorted := append([]string(nil), values...)
	sort.Strings(sorted)
	return sorted
}
