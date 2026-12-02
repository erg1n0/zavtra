package e2e_test

import (
	"context"
	"database/sql"
	"net/http"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/announcement"
	"energy-mk/internal/app"
	"energy-mk/internal/clock"
	"energy-mk/internal/config"
	"energy-mk/internal/identity"
	"energy-mk/internal/privacy"
	"energy-mk/internal/profile"
	"energy-mk/internal/store"
	"energy-mk/internal/testutil"
)

const (
	today       = "2026-11-17"
	tomorrow    = "2026-11-18"
	queueOneOne = "1.1"
)

var (
	userID identity.UserID = 4242
	chatID identity.ChatID = 777000
)

// kyiv returns the instant for a Kyiv wall clock on the fixture day.
func kyiv(t *testing.T, hour, minute int) time.Time {
	t.Helper()
	location, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		t.Fatalf("load Kyiv: %v", err)
	}
	return time.Date(2026, 11, 17, hour, minute, 0, 0, location).UTC()
}

// seedClearEmergency records a fresh verified-clear official observation so
// ordinary schedule assertions are not suppressed by unresolved evidence.
func seedClearEmergency(t *testing.T, db *sql.DB, at time.Time) {
	t.Helper()
	if _, err := db.ExecContext(context.Background(), `
INSERT OR REPLACE INTO emergency_episodes(source_id,region_id,operator_id,state,episode_id,evidence_digest,version,updated_at)
VALUES ('official','mykolaiv','mykolaivoblenergo','clear','','clear',1,?)`,
		at.UTC().Add(24*time.Hour).Format(time.RFC3339Nano)); err != nil {
		t.Fatalf("seed clear emergency evidence: %v", err)
	}
	if _, err := db.ExecContext(context.Background(), `
INSERT OR REPLACE INTO emergency_evidence(source_id,region_id,operator_id,state,gav_state,sgav_state,gav_digest,sgav_digest,evidence_digest,observed_at,first_observed_at,recorded_at)
VALUES ('official','mykolaiv','mykolaivoblenergo','clear','clear','clear','clear','clear','clear',?,?,?)`,
		at.UTC().Add(24*time.Hour).Format(time.RFC3339Nano),
		at.UTC().Add(24*time.Hour).Format(time.RFC3339Nano),
		at.UTC().Add(24*time.Hour).Format(time.RFC3339Nano)); err != nil {
		t.Fatalf("seed clear emergency observation: %v", err)
	}
}

type fixture struct {
	t    *testing.T
	db   *sql.DB
	now  *clock.FakeClock
	fake *miyTransport
	pipe *app.Pipeline
	prof *profile.Service
}

// basePage describes the mykolaiv queue 1.1 days carried by every scenario.
// The 10:30 window stays possible in both variants so the quiet pre-window
// summary can label it; maybe controls whether the 11:00 window is published
// as possible or definite, which is the certainty transition under test.
// Every window start and end is on a half-hour boundary, as the miyinvertor
// parser requires.
func basePage(t *testing.T, maybe bool) map[string]miyQueueDays {
	t.Helper()
	second := miyWindow{Start: 630, End: 660}
	transition := miyWindow{Start: 660, End: 690} // 11:00–11:30, certainty toggles
	today := miyDay{Definite: []miyWindow{{Start: 540, End: 600}}, Possible: []miyWindow{second}}
	if maybe {
		today.Possible = append(today.Possible, transition)
	} else {
		today.Definite = append(today.Definite, transition)
	}
	return map[string]miyQueueDays{queueOneOne: {Today: &today}}
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	t.Setenv("ENERGYMK_MIYINVERTOR_BASE_URL", "http://"+miyHost)
	cfg := config.Config{
		DBPath:             t.TempDir() + "/e2e.db",
		ScheduleSource:     config.ScheduleSourceMiyinvertor,
		TelegramBotToken:   "123:test-token",
		SessionKey:         "test-session-key-with-sufficient-entropy",
		TOTPEncryptionKey:  "test-totp-encryption-key-32-bytes",
		EvalInterval:       time.Minute,
		FetchRecency:       15 * time.Minute,
		MaxPublicationAge:  24 * time.Hour,
		RestorationWindow:  15 * time.Minute,
		DeliveryRetention:  180 * 24 * time.Hour,
		AggregateRetention: 730 * 24 * time.Hour,
		GlobalSendPerSec:   30,
		ChatSendPerSec:     30,
	}
	db, err := store.Open(context.Background(), cfg.DBPath)
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	testutil.SeedReference(t, db)

	fake := newMiyTransport()
	fake.SetPage("mykolaiv", miyPage(t, "mykolaiv", basePage(t, true)))
	fake.SetPage("dnipro", miyPage(t, "dnipro", nil))
	fake.SetPage("dnipro-cek", miyPage(t, "dnipro-cek", nil))

	now := clock.NewFakeClock(kyiv(t, 8, 0))
	seedClearEmergency(t, db, now.Now())
	pipe, err := app.NewPipeline(context.Background(), app.PipelineDeps{
		Config: cfg, DB: db, Clock: now, HTTPClient: &http.Client{Transport: fake},
	})
	if err != nil {
		t.Fatalf("build pipeline: %v", err)
	}
	prof, err := profile.New(db, profile.Options{Clock: now, Source: "miyinvertor"})
	if err != nil {
		t.Fatalf("build profile service: %v", err)
	}
	return &fixture{t: t, db: db, now: now, fake: fake, pipe: pipe, prof: prof}
}

func (f *fixture) configure(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	if _, err := f.prof.Start(ctx, profile.Contact{
		UserID: userID, ChatID: chatID, Username: "trial", DisplayName: "Тест", LanguageCode: "uk",
	}); err != nil {
		t.Fatalf("start profile: %v", err)
	}
	if _, err := f.prof.SelectRegion(ctx, userID, "mykolaiv"); err != nil {
		t.Fatalf("select region: %v", err)
	}
	if _, err := f.prof.SelectQueue(ctx, userID, queueOneOne); err != nil {
		t.Fatalf("select queue: %v", err)
	}
	if _, err := f.prof.SetQuietHours(ctx, userID, &profile.QuietHours{StartMinute: 600, EndMinute: 630}); err != nil {
		t.Fatalf("set quiet hours: %v", err)
	}
	if _, err := f.prof.SetEmergencyBypass(ctx, userID, true); err != nil {
		t.Fatalf("set emergency bypass: %v", err)
	}
}

func (f *fixture) round(t *testing.T, at time.Time) {
	t.Helper()
	f.now.Set(at)
	if err := f.pipe.PollRound(context.Background()); err != nil {
		t.Fatalf("poll round at %s: %v", at.Format(time.RFC3339), err)
	}
	if err := f.pipe.Evaluate(context.Background()); err != nil {
		t.Fatalf("evaluate at %s: %v", at.Format(time.RFC3339), err)
	}
}

func (f *fixture) deliver(t *testing.T) []testutil.Send {
	t.Helper()
	if err := f.pipe.Deliver(context.Background()); err != nil {
		t.Fatalf("deliver: %v", err)
	}
	return f.fake.Sent()
}

func (f *fixture) profileID(t *testing.T) string {
	t.Helper()
	return testutil.ProfileID(t, f.db, int64(userID))
}

func TestEndToEndTrialFlow(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	f.configure(t)
	profileID := f.profileID(t)

	// 08:00 — first publication. The fixture carries one definite and two
	// possible intervals, and tomorrow is absent.
	f.round(t, kyiv(t, 8, 0))
	if got := testutil.MustCount(t, f.db, `SELECT COUNT(*) FROM intents`); got != 0 {
		t.Fatalf("intents after first evaluation = %d, want 0 (no alert is due yet)", got)
	}
	if got := testutil.MustCount(t, f.db, `SELECT COUNT(*) FROM intervals WHERE certainty='possible'`); got != 2 {
		t.Fatalf("possible intervals = %d, want 2 (maybe:true mapping)", got)
	}
	if got := testutil.MustCount(t, f.db, `SELECT COUNT(*) FROM intervals WHERE certainty='definite'`); got != 1 {
		t.Fatalf("definite intervals = %d, want 1", got)
	}
	if got := testutil.MustCount(t, f.db, `SELECT COUNT(*) FROM intents WHERE payload LIKE '%"certainty":"possible"%'`); got != 0 {
		t.Fatalf("intents for possible intervals = %d, want 0", got)
	}

	// 08:45 — T−15 prewarning for the definite 09:00 interval.
	f.round(t, kyiv(t, 8, 45))
	if got := testutil.MustCount(t, f.db, `SELECT COUNT(*) FROM intents WHERE kind='prewarning' AND state='pending'`); got != 1 {
		t.Fatalf("prewarning intents = %d, want 1", got)
	}
	if got := testutil.MustString(t, f.db, `SELECT dedup_key FROM intents WHERE kind='prewarning'`); !strings.HasPrefix(got, "pw|"+profileID+"|") {
		t.Fatalf("prewarning dedup key = %q, want pw|<profile>|<interval>", got)
	}
	sends := f.deliver(t)
	if len(sends) != 1 || !strings.Contains(sends[0].Text, "Наближається відключення") {
		t.Fatalf("prewarning send = %+v, want one prewarning message", sends)
	}

	// 09:00 — outage start.
	f.round(t, kyiv(t, 9, 0))
	if got := testutil.MustCount(t, f.db, `SELECT COUNT(*) FROM intents WHERE kind='start'`); got != 1 {
		t.Fatalf("start intents = %d, want 1", got)
	}
	sends = f.deliver(t)
	if len(sends) != 2 || !strings.Contains(sends[1].Text, "Почалося") {
		t.Fatalf("sends = %+v, want prewarning then start", sends)
	}
	if strings.Contains(sends[1].Text, "можливе") {
		t.Fatalf("start message reported a possible interval as definite: %q", sends[1].Text)
	}

	// 09:55 — DND pre-window summary five minutes before 10:00–10:30 quiet hours.
	f.round(t, kyiv(t, 9, 55))
	if got := testutil.MustCount(t, f.db, `SELECT COUNT(*) FROM intents WHERE kind='quiet_prewindow'`); got != 2 {
		t.Fatalf("quiet pre-window intents = %d, want one today view and one tomorrow view", got)
	}
	if got := testutil.MustString(t, f.db, `SELECT COALESCE(group_concat(DISTINCT json_extract(payload,'$.boundary_date')),'') FROM intents WHERE kind='quiet_prewindow'`); got != today+","+tomorrow {
		t.Fatalf("quiet pre-window boundary dates = %q, want %s and %s", got, today, tomorrow)
	}
	sends = f.deliver(t)
	joined := sends[2].Text + "\n" + sends[3].Text
	if len(sends) != 4 ||
		!strings.Contains(joined, "розклад на сьогодні") ||
		!strings.Contains(joined, "🟡") ||
		!strings.Contains(joined, "розклад на завтра") {
		t.Fatalf("DND pre-window views = %+v, want today's view labelling the possible interval and tomorrow's explicit view", sends)
	}

	// 10:32 — quiet hours have ended; the possible interval is active and must
	// still not be alerted.
	f.round(t, kyiv(t, 10, 32))
	if got := testutil.MustCount(t, f.db, `SELECT COUNT(*) FROM intents WHERE kind='quiet_postwindow'`); got != 1 {
		t.Fatalf("quiet post-window intents = %d, want 1", got)
	}
	if got := testutil.MustCount(t, f.db, `SELECT COUNT(*) FROM intents WHERE kind IN ('start','prewarning') AND payload LIKE '%"certainty":"possible"%'`); got != 0 {
		t.Fatalf("possible interval produced %d individual alerts, want 0", got)
	}
	sends = f.deliver(t)
	if len(sends) != 5 || !strings.Contains(sends[4].Text, "розклад на сьогодні") || !strings.Contains(sends[4].Text, "🟡") {
		t.Fatalf("post-window sends = %+v", sends)
	}

	// 12:00 — tomorrow is published for the first time. miyinvertor cannot
	// express a published no-outage day (deferred, D13), so the first
	// publication is a real schedule; only the publication transition matters.
	todayOnly := miyQueueDays{
		Today:    &miyDay{Definite: []miyWindow{{Start: 540, End: 600}}},
		Tomorrow: &miyDay{Definite: []miyWindow{{Start: 600, End: 660}}},
	}
	f.fake.SetPage("mykolaiv", miyPage(t, "mykolaiv", map[string]miyQueueDays{queueOneOne: todayOnly}))
	f.round(t, kyiv(t, 12, 0))
	if got := testutil.MustCount(t, f.db, `SELECT COUNT(*) FROM intents WHERE kind='tomorrow_publication'`); got != 1 {
		t.Fatalf("tomorrow publication intents = %d, want 1", got)
	}
	sends = f.deliver(t)
	if len(sends) != 6 || !strings.Contains(sends[5].Text, "Опубліковано графік на завтра") {
		t.Fatalf("tomorrow publication sends = %+v", sends)
	}

	revised := miyQueueDays{
		Today:    &miyDay{Definite: []miyWindow{{Start: 540, End: 600}}},
		Tomorrow: &miyDay{Definite: []miyWindow{{Start: 420, End: 480}}},
	}
	f.fake.SetPage("mykolaiv", miyPage(t, "mykolaiv", map[string]miyQueueDays{queueOneOne: revised}))
	f.round(t, kyiv(t, 12, 5))
	if got := testutil.MustCount(t, f.db, `SELECT COUNT(*) FROM intents WHERE kind='tomorrow_revision'`); got != 1 {
		t.Fatalf("tomorrow revision intents = %d, want 1", got)
	}
	if got := testutil.MustString(t, f.db, `SELECT dedup_key FROM intents WHERE kind='tomorrow_revision'`); !strings.HasPrefix(got, "tomrev|"+profileID+"|miyinvertor|mykolaivoblenergo|"+tomorrow+"|") {
		t.Fatalf("tomorrow revision dedup key = %q", got)
	}
	sends = f.deliver(t)
	if len(sends) != 7 || !strings.Contains(sends[6].Text, "Змінено графік на завтра") {
		t.Fatalf("tomorrow revision sends = %+v", sends)
	}

	// 12:10 — emergency announcement while the user's individual
	// notifications are silent; the opt-in emergency bypass still delivers.
	f.now.Set(kyiv(t, 12, 10))
	var profileIDForSilence string
	if err := f.db.QueryRowContext(ctx, `SELECT id FROM profiles WHERE user_id=? AND active=1`, int64(userID)).Scan(&profileIDForSilence); err != nil {
		t.Fatalf("find profile for silence: %v", err)
	}
	if _, err := f.prof.SetSilence(ctx, userID, profileIDForSilence, true); err != nil {
		t.Fatalf("silence: %v", err)
	}
	body := "Аварійне відключення: перевірте графік."
	rendered, err := announcement.HTMLRenderer{}.Render(body)
	if err != nil {
		t.Fatalf("render announcement: %v", err)
	}
	scheduled := kyiv(t, 12, 9)
	expires := kyiv(t, 12, 40)
	if _, err := f.db.ExecContext(ctx, `
INSERT INTO announcements(id,body,audience,emergency,state,scheduled_at,content_hash,previewed_at,
 expires_at,created_by,created_at,updated_at) VALUES ('ann-1',?,'all',1,'scheduled',?,?,?,?,'admin-1',?,?)`,
		body, testutil.FormatTime(scheduled), announcement.ContentHash(rendered), testutil.FormatTime(scheduled),
		testutil.FormatTime(expires), testutil.FormatTime(scheduled), testutil.FormatTime(scheduled)); err != nil {
		t.Fatalf("seed announcement: %v", err)
	}
	if err := f.pipe.DispatchAnnouncements(ctx); err != nil {
		t.Fatalf("dispatch announcements: %v", err)
	}
	if got := testutil.MustCount(t, f.db, `SELECT COUNT(*) FROM intents WHERE kind='announcement'`); got != 1 {
		t.Fatalf("announcement intents = %d, want 1", got)
	}
	sends = f.deliver(t)
	if len(sends) != 8 || sends[7].Text != body {
		t.Fatalf("announcement sends = %+v, want the emergency body as eighth message", sends)
	}
	if got := testutil.MustCount(t, f.db, `SELECT COUNT(*) FROM audit_log WHERE action='announcement.dispatch' AND outcome='started'`); got != 1 {
		t.Fatalf("announcement dispatch audit rows = %d, want 1", got)
	}

	// Deletion request and administrator completion.
	sender := &recordingSender{}
	privacyService, err := privacy.New(f.db, privacy.Options{Clock: f.now, Confirmation: sender})
	if err != nil {
		t.Fatalf("build privacy service: %v", err)
	}
	if _, err := privacyService.RequestDeletion(ctx, userID); err != nil {
		t.Fatalf("request deletion: %v", err)
	}
	if got := testutil.MustCount(t, f.db, `SELECT COUNT(*) FROM intents WHERE user_id=? AND state IN ('pending','processing')`, int64(userID)); got != 0 {
		t.Fatalf("pending intents after deletion request = %d, want 0", got)
	}
	completion, err := privacyService.CompleteDeletion(ctx, "admin", userID)
	if err != nil {
		t.Fatalf("complete deletion: %v", err)
	}
	if !completion.ConfirmationSent {
		t.Fatalf("deletion confirmation not sent: %+v", completion)
	}
	if len(sender.messages) != 1 || sender.messages[0] != privacy.ConfirmationText {
		t.Fatalf("confirmation messages = %+v", sender.messages)
	}
	for _, query := range []string{
		`SELECT COUNT(*) FROM users WHERE id=?`,
		`SELECT COUNT(*) FROM profiles WHERE user_id=?`,
		`SELECT COUNT(*) FROM intents WHERE user_id=?`,
		`SELECT COUNT(*) FROM deliveries WHERE user_id=?`,
		`SELECT COUNT(*) FROM deletion_requests WHERE user_id=?`,
	} {
		if got := testutil.MustCount(t, f.db, query, int64(userID)); got != 0 {
			t.Errorf("post-deletion %q = %d, want 0", query, got)
		}
	}
	if got := testutil.MustCount(t, f.db, `SELECT COUNT(*) FROM audit_log WHERE action IN ('user.deletion.request','user.deletion.complete')`); got != 2 {
		t.Fatalf("deletion audit rows = %d, want 2", got)
	}
}

type recordingSender struct{ messages []string }

func (s *recordingSender) Send(_ context.Context, _ identity.ChatID, text string) error {
	s.messages = append(s.messages, text)
	return nil
}

// TestCertaintyEndToEnd covers the maybe:true mapping, digest participation,
// DND labelling, and both certainty transitions. Publication history comes
// from the real pipeline journal: each poll appends the revision, so no
// synthetic snapshot rows are needed.
func TestCertaintyEndToEnd(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	f.configure(t)

	f.round(t, kyiv(t, 8, 0))
	if got := testutil.MustCount(t, f.db, `SELECT COUNT(*) FROM intents`); got != 0 {
		t.Fatalf("intents with possible-only future intervals = %d, want 0", got)
	}
	initialDigest := testutil.MustString(t, f.db, `SELECT canonical_digest FROM snapshots WHERE date_label=? AND queue_key=? AND region_id='mykolaiv' ORDER BY fetched_at DESC, id DESC LIMIT 1`, today, queueOneOne)

	// Widen the lead after the quiet first round so the 11:00 confirmation
	// produces its T−90 prewarning by 09:50. The 10:30 window stays possible
	// throughout, so the DND summary keeps a possible interval to label.
	if _, err := f.prof.SetLeadMinutes(ctx, userID, 90); err != nil {
		t.Fatalf("set lead: %v", err)
	}

	// 09:50 — possible → definite for the 11:00 interval before quiet hours.
	f.fake.SetPage("mykolaiv", miyPage(t, "mykolaiv", basePage(t, false)))
	f.round(t, kyiv(t, 9, 50))

	confirmed := testutil.MustString(t, f.db, `SELECT payload FROM intents WHERE kind='change' ORDER BY created_at DESC LIMIT 1`)
	if !strings.Contains(confirmed, `"certainty_from":"possible"`) || !strings.Contains(confirmed, `"certainty_to":"definite"`) || !strings.Contains(confirmed, "підтверджено") {
		t.Fatalf("possible→definite payload = %s", confirmed)
	}
	if got := testutil.MustCount(t, f.db, `SELECT COUNT(*) FROM intents WHERE kind='prewarning' AND state='pending'`); got != 1 {
		t.Fatalf("prewarning after confirmation = %d, want 1", got)
	}
	changedDigest := testutil.MustString(t, f.db, `SELECT canonical_digest FROM snapshots WHERE date_label=? AND queue_key=? AND region_id='mykolaiv' ORDER BY fetched_at DESC, id DESC LIMIT 1`, today, queueOneOne)
	if changedDigest == initialDigest {
		t.Fatal("canonical digest did not change when only interval certainty changed")
	}
	confirmedSnapshot := testutil.MustString(t, f.db, `SELECT id FROM snapshots WHERE date_label=? AND queue_key=? AND region_id='mykolaiv' ORDER BY fetched_at DESC, id DESC LIMIT 1`, today, queueOneOne)
	if got := testutil.MustCount(t, f.db, `SELECT COUNT(*) FROM intervals WHERE snapshot_id=? AND certainty='definite'`, confirmedSnapshot); got != 2 {
		t.Fatalf("definite intervals after transition = %d, want 2", got)
	}

	// 09:55 — the DND summary must label the still-possible interval as possible.
	f.round(t, kyiv(t, 9, 55))
	if got := testutil.MustCount(t, f.db, `SELECT COUNT(*) FROM intents WHERE kind='quiet_prewindow'`); got != 2 {
		t.Fatalf("quiet pre-window intents = %d, want one today view and one tomorrow view", got)
	}
	prewindow := testutil.MustString(t, f.db, `SELECT payload FROM intents WHERE kind='quiet_prewindow' AND json_extract(payload,'$.boundary_date')=?`, today)
	if !strings.Contains(prewindow, "🟡") {
		t.Fatalf("DND summary payload does not label the possible interval: %s", prewindow)
	}

	// 10:31 — definite → possible after quiet hours. The still-live pending
	// prewarning for the now-possible 11:00 interval must be cancelled by the
	// certainty loss, not merely by expiry, and the interval must not start.
	f.fake.SetPage("mykolaiv", miyPage(t, "mykolaiv", basePage(t, true)))
	f.round(t, kyiv(t, 10, 31))

	unconfirmed := testutil.MustString(t, f.db, `SELECT payload FROM intents WHERE kind='change' AND payload LIKE '%"certainty_to":"possible"%' ORDER BY created_at DESC LIMIT 1`)
	if !strings.Contains(unconfirmed, "більше не підтверджено") {
		t.Fatalf("definite→possible payload = %s", unconfirmed)
	}
	if got := testutil.MustCount(t, f.db, `SELECT COUNT(*) FROM intents WHERE kind='prewarning' AND state='cancelled'`); got == 0 {
		t.Fatal("definite→possible did not cancel the pending prewarning")
	}
	if got := testutil.MustCount(t, f.db, `SELECT COUNT(*) FROM intents WHERE kind='start' AND state IN ('pending','processing','sent')`); got != 0 {
		t.Fatalf("possible interval produced a start intent: %d", got)
	}

}
