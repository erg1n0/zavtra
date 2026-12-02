package e2e_test

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/app"
	"energy-mk/internal/clock"
	"energy-mk/internal/config"
	"energy-mk/internal/store"
	"energy-mk/internal/testutil"
)

// This file covers change task 6.1: a member that already exists on the
// pre-011 single-profile schema is migrated by the production runner, adds
// Work through the real /profiles callback flow, silences Home through the
// real /silence flow, receives alerts only for Work through the real
// ingestion/evaluation/delivery pipeline, and renders both named blocks and a
// per-profile-region /all after the silence is cleared. Only offline
// miyinvertor fixtures and the fake Bot API are contacted.

// upgradeFlow adds the pipeline clock and the offline source transport to the
// shared menu flow so the same fake Bot API drives commands and alerts.
type upgradeFlow struct {
	*menuFlow
	clk *clock.FakeClock
	miy *miyTransport
}

// upgradeTransport routes the fake Bot API to the menu transport and every
// source request to the offline miyinvertor fixture transport.
type upgradeTransport struct {
	tg  *menuFlowTransport
	miy *miyTransport
}

func (u *upgradeTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	if request.URL.Host == "api.telegram.org" {
		return u.tg.RoundTrip(request)
	}
	return u.miy.RoundTrip(request)
}

func newUpgradeFlow(t *testing.T) *upgradeFlow {
	t.Helper()
	t.Setenv("ENERGYMK_MIYINVERTOR_BASE_URL", "http://"+miyHost)
	ctx := context.Background()
	now, err := time.Parse(time.RFC3339, menuFlowNowUTC)
	if err != nil {
		t.Fatalf("parse frozen time: %v", err)
	}

	// Start from the real pre-011 schema, seed one configured Home member, and
	// then apply the pending migration through the production runner.
	path := t.TempDir() + "/upgrade.db"
	db := openPreUpgradeDB(ctx, t, path)
	t.Cleanup(func() { _ = db.Close() })
	applyPre011Migrations(ctx, t, db)
	testutil.SeedReference(t, db)
	for _, query := range []string{
		fmt.Sprintf(`INSERT INTO users(id,chat_id,username,display_name,created_at,updated_at)
VALUES (%d,%d,'menu_e2e','Тест','2026-11-01T00:00:00Z','2026-11-01T00:00:00Z')`,
			menuFlowUserID, menuFlowChatID),
		fmt.Sprintf(`INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,active,
notifications_enabled,created_at,updated_at)
VALUES ('pre-home-1',%d,'mykolaiv','mykolaivoblenergo','1.1',1,1,
'2026-11-01T00:00:00Z','2026-11-01T00:00:00Z')`, menuFlowUserID),
	} {
		if _, err := db.ExecContext(ctx, query); err != nil {
			t.Fatalf("seed pre-011 member: %v", err)
		}
	}
	if err := store.Migrate(ctx, db); err != nil {
		t.Fatalf("apply migration 011: %v", err)
	}
	seedClearEmergency(t, db, now)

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
	miy := newMiyTransport()
	// Both profiles have a definite 12:30–13:00 local window; the frozen
	// clock sits exactly at the 15-minute warning lead.
	window := miyQueueDays{Today: &miyDay{Definite: []miyWindow{{Start: 750, End: 780}}}}
	miy.SetPage("mykolaiv", miyPage(t, "mykolaiv", map[string]miyQueueDays{queueOneOne: window}))
	miy.SetPage("dnipro", miyPage(t, "dnipro", map[string]miyQueueDays{"1.2": window}))
	miy.SetPage("dnipro-cek", miyPage(t, "dnipro-cek", nil))

	clk := clock.NewFakeClock(now)
	pipe, err := app.NewPipeline(ctx, app.PipelineDeps{
		Config: cfg, DB: db, Clock: clk,
		HTTPClient: &http.Client{Transport: &upgradeTransport{tg: api, miy: miy}},
	})
	if err != nil {
		t.Fatalf("build composed pipeline: %v", err)
	}
	f := &menuFlow{t: t, ctx: ctx, db: db, pipe: pipe, api: api, now: now}
	return &upgradeFlow{menuFlow: f, clk: clk, miy: miy}
}

// setNow advances both the pipeline clock and the fake update timestamps.
func (f *upgradeFlow) setNow(t *testing.T, at time.Time) {
	t.Helper()
	f.clk.Set(at)
	f.now = at
}

// sendsSince returns the sendMessage texts recorded after one call boundary.
func (f *upgradeFlow) sendsSince(t *testing.T, before int) []string {
	t.Helper()
	var texts []string
	for _, call := range f.api.snapshot()[before:] {
		if call.Method == "sendMessage" {
			texts = append(texts, menuFlowString(t, call, "text"))
		}
	}
	return texts
}

func TestMigratedSingleProfileMemberGainsWorkOnlyAlertsAndNamedReplies(t *testing.T) {
	f := newUpgradeFlow(t)
	ctx := context.Background()

	// The production runner preserved the single pre-011 profile as Home.
	if got := testutil.MustCount(t, f.db, `SELECT COUNT(*) FROM schema_migrations`); got != 14 {
		t.Fatalf("applied migrations = %d, want 14", got)
	}
	if got := testutil.MustString(t, f.db,
		`SELECT id FROM profiles WHERE user_id=? AND active=1`, menuFlowUserID); got != "pre-home-1" {
		t.Fatalf("migrated Home id = %q, want the preserved pre-011 id", got)
	}
	if region, operator, queue, enabled := f.profileRow(t, "home"); region != "mykolaiv" ||
		operator != "mykolaivoblenergo" || queue != "1.1" || enabled != 1 {
		t.Fatalf("migrated Home = %s/%s/%s enabled=%d", region, operator, queue, enabled)
	}

	// /start and the guided /profiles flow add Work with its own scope; the
	// slot becomes enabled immediately after the queue commit.
	f.start(t)
	f.command(t, "/profiles")
	f.press(t, "add_profile", "add:work")
	f.press(t, "set_region", "region:dnipro")
	f.press(t, "set_operator", "operator:dnem")
	f.press(t, "set_queue", "queue:1.2")
	if region, operator, queue, enabled := f.profileRow(t, "work"); region != "dnipro" ||
		operator != "dnem" || queue != "1.2" || enabled != 1 {
		t.Fatalf("added Work = %s/%s/%s enabled=%d, want dnipro/dnem/1.2 enabled", region, operator, queue, enabled)
	}
	workID := testutil.MustString(t, f.db,
		`SELECT id FROM profiles WHERE user_id=? AND profile_name='work' AND active=1`, menuFlowUserID)

	// Silence Home through the real /silence keyboard. Work stays enabled.
	f.command(t, "/silence")
	f.press(t, "set_profile_silence", "home:off")
	if got := f.silenceProfile(t, "home"); got.enabled != 0 || got.paused.Valid {
		t.Fatalf("home after silence = %+v, want notifications off with no resume time", got)
	}
	if got := f.silenceProfile(t, "work"); got.enabled != 1 {
		t.Fatalf("work changed by silencing Home: %+v", got)
	}

	// 12:15 Kyiv: poll the offline source and evaluate the 12:30 window. Only
	// the unsilenced Work profile may produce and deliver an alert.
	f.setNow(t, mustUTC(t, "2026-11-21T10:15:00Z"))
	if err := f.pipe.PollRound(ctx); err != nil {
		t.Fatalf("poll offline source: %v", err)
	}
	if err := f.pipe.Evaluate(ctx); err != nil {
		t.Fatalf("evaluate alerts: %v", err)
	}
	if got := testutil.MustCount(t, f.db,
		`SELECT COUNT(*) FROM intents WHERE user_id=? AND kind IN ('prewarning','start')`, menuFlowUserID); got != 1 {
		t.Fatalf("alert intents for the member = %d, want only Work's one", got)
	}
	if got := testutil.MustString(t, f.db,
		`SELECT profile_id FROM intents WHERE user_id=? AND kind='prewarning'`, menuFlowUserID); got != workID {
		t.Fatalf("prewarning owner = %q, want the Work profile %q", got, workID)
	}
	if got := testutil.MustCount(t, f.db,
		`SELECT COUNT(*) FROM intents WHERE user_id=? AND profile_id<>?`, menuFlowUserID, workID); got != 0 {
		t.Fatalf("non-Work intents = %d, want 0 while Home is silenced", got)
	}

	before := len(f.api.snapshot())
	if err := f.pipe.Deliver(ctx); err != nil {
		t.Fatalf("deliver alerts: %v", err)
	}
	alertSends := f.sendsSince(t, before)
	if len(alertSends) != 1 || !strings.Contains(alertSends[0], "Наближається відключення") {
		t.Fatalf("alert sends = %#v, want exactly Work's prewarning", alertSends)
	}

	// Clear Home's silence through the real keyboard and render both named
	// blocks from each profile's own scope.
	f.command(t, "/silence")
	f.press(t, "set_profile_silence", "home:on")
	if got := f.silenceProfile(t, "home"); got.enabled != 1 || got.paused.Valid {
		t.Fatalf("home after clearing silence = %+v, want notifications on", got)
	}

	before = len(f.api.snapshot())
	f.command(t, "/day")
	day := strings.Join(f.sendsSince(t, before), "\n")
	for _, want := range []string{
		"<b>Home</b>", "<b>Work</b>",
		"Черга <b>1.1</b> розклад на сьогодні (2026-11-21):",
		"Черга <b>1.2</b> розклад на сьогодні (2026-11-21):",
	} {
		if !strings.Contains(day, want) {
			t.Fatalf("/day reply does not contain %q:\n%s", want, day)
		}
	}
	if strings.Index(day, "<b>Home</b>") > strings.Index(day, "<b>Work</b>") {
		t.Fatalf("/day reply is not in fixed Home, Work order:\n%s", day)
	}

	// /all renders each profile's own region, in fixed order, without mixing
	// the two regions inside one block.
	before = len(f.api.snapshot())
	f.command(t, "/all")
	all := strings.Join(f.sendsSince(t, before), "\n")
	homeIndex := strings.Index(all, "<b>Home</b>")
	workIndex := strings.Index(all, "<b>Work</b>")
	if homeIndex < 0 || workIndex < 0 || homeIndex > workIndex {
		t.Fatalf("/all reply does not contain both labels in Home, Work order:\n%s", all)
	}
	homeBlock := all[homeIndex:workIndex]
	workBlock := all[workIndex:]
	if !strings.Contains(homeBlock, "Миколаївська область") ||
		strings.Contains(homeBlock, "Дніпропетровська область") {
		t.Fatalf("/all Home block does not show only Home's region:\n%s", homeBlock)
	}
	if !strings.Contains(workBlock, "Дніпропетровська область") ||
		strings.Contains(workBlock, "Миколаївська область") {
		t.Fatalf("/all Work block does not show only Work's region:\n%s", workBlock)
	}
	if got := f.miy.RanokRequests(); got != 0 {
		t.Fatalf("Ranok requests = %d, want 0", got)
	}
	if missing := f.miy.MissingPages(); len(missing) != 0 {
		t.Fatalf("missing miyinvertor fixture pages = %v", missing)
	}
}

func mustUTC(t *testing.T, value string) time.Time {
	t.Helper()
	parsed, err := time.Parse(time.RFC3339, value)
	if err != nil {
		t.Fatalf("parse %q: %v", value, err)
	}
	return parsed
}
