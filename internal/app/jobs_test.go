package app

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"energy-mk/internal/announcement"
	"energy-mk/internal/clock"
	"energy-mk/internal/config"
	"energy-mk/internal/delivery"
	"energy-mk/internal/store"
)

type jobsFixture struct {
	db       *sql.DB
	clock    *clock.FakeClock
	pipeline *Pipeline
}

func newJobsFixture(t *testing.T, cfg config.Config) *jobsFixture {
	t.Helper()
	db, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "jobs.db"))
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	now := clock.NewFakeClock(time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC))
	logger := slog.New(slog.DiscardHandler)
	fanout, err := delivery.NewFanout(db, delivery.FanoutOptions{
		Clock:      now,
		Recipients: &deliveryRecipients{db: db, clock: now},
		Logger:     logger,
	})
	if err != nil {
		t.Fatalf("build fanout: %v", err)
	}
	if cfg.DeliveryRetention == 0 {
		cfg.DeliveryRetention = 180 * 24 * time.Hour
	}
	if cfg.AggregateRetention == 0 {
		cfg.AggregateRetention = 730 * 24 * time.Hour
	}
	if cfg.MinAggregateGroup == 0 {
		cfg.MinAggregateGroup = 5
	}
	pipeline := &Pipeline{cfg: cfg, db: db, clock: now, fanout: fanout, logger: logger}
	return &jobsFixture{db: db, clock: now, pipeline: pipeline}
}

func (f *jobsFixture) seedReferenceData(t *testing.T) {
	t.Helper()
	statements := []string{
		`INSERT INTO regions(id,name,enabled) VALUES ('mk','Миколаївщина',1)`,
		`INSERT INTO operators(id,region_id,name) VALUES ('mk-op','mk','Оператор')`,
		`INSERT INTO queues(region_id,operator_id,queue_key,name) VALUES ('mk','mk-op','1.1','Черга 1.1')`,
		`INSERT INTO admin_users(id,username,password_hash,totp_secret_encrypted,created_at,updated_at)
		 VALUES ('admin1','operator','hash',X'00','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')`,
	}
	for _, statement := range statements {
		if _, err := f.db.Exec(statement); err != nil {
			t.Fatalf("seed reference data: %v", err)
		}
	}
}

func (f *jobsFixture) addUser(t *testing.T, id int64) {
	t.Helper()
	now := formatTime(f.clock.Now())
	for _, statement := range []struct {
		query string
		args  []any
	}{
		{`INSERT INTO users(id,chat_id,display_name,created_at,updated_at) VALUES (?,?,?,?,?)`,
			[]any{id, id * 100, fmt.Sprintf("User %d", id), now, now}},
		{`INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,created_at,updated_at)
		  VALUES (?,?,'mk','mk-op','1.1',?,?)`,
			[]any{fmt.Sprintf("profile-%d", id), id, now, now}},
	} {
		if _, err := f.db.Exec(statement.query, statement.args...); err != nil {
			t.Fatalf("seed user %d: %v", id, err)
		}
	}
}

func (f *jobsFixture) addAnnouncement(t *testing.T, id string, scheduledAt time.Time, expiresAt *time.Time) {
	t.Helper()
	body := "Планове відключення о 18:00"
	rendered, err := announcement.HTMLRenderer{}.Render(body)
	if err != nil {
		t.Fatalf("render announcement body: %v", err)
	}
	now := formatTime(f.clock.Now())
	var expires any
	if expiresAt != nil {
		expires = formatTime(*expiresAt)
	}
	if _, err := f.db.Exec(`
INSERT INTO announcements(id,body,audience,emergency,state,scheduled_at,expires_at,previewed_at,
 content_hash,created_by,created_at,updated_at)
VALUES (?,?,'all',0,'scheduled',?,?,?,?, 'admin1',?,?)`,
		id, body, formatTime(scheduledAt), expires, now,
		announcement.ContentHash(rendered), now, now); err != nil {
		t.Fatalf("seed announcement: %v", err)
	}
}

func (f *jobsFixture) announcementState(t *testing.T, id string) string {
	t.Helper()
	var state string
	if err := f.db.QueryRow(`SELECT state FROM announcements WHERE id = ?`, id).Scan(&state); err != nil {
		t.Fatalf("read announcement state: %v", err)
	}
	return state
}

func (f *jobsFixture) count(t *testing.T, query string, args ...any) int {
	t.Helper()
	var count int
	if err := f.db.QueryRow(query, args...).Scan(&count); err != nil {
		t.Fatalf("count rows: %v", err)
	}
	return count
}

func (f *jobsFixture) addDelivery(t *testing.T, userID int64, state string, age time.Duration) {
	t.Helper()
	at := formatTime(f.clock.Now().Add(-age))
	for _, statement := range []struct {
		query string
		args  []any
	}{
		{`INSERT INTO intents(id,dedup_key,user_id,profile_id,kind,payload,state,not_before,expires_at,created_at,updated_at)
		  VALUES (?,?,?,?,'prewarning','{}',?,?,?,?,?)`,
			[]any{fmt.Sprintf("intent-%d", userID), fmt.Sprintf("key-%d", userID), userID,
				fmt.Sprintf("profile-%d", userID), state, at, at, at, at}},
		{`INSERT INTO deliveries(id,intent_id,user_id,chat_id,state,created_at,updated_at)
		  VALUES (?,?,?,?,?,?,?)`,
			[]any{fmt.Sprintf("delivery-%d", userID), fmt.Sprintf("intent-%d", userID), userID,
				userID * 100, state, at, at}},
	} {
		if _, err := f.db.Exec(statement.query, statement.args...); err != nil {
			t.Fatalf("seed delivery for user %d: %v", userID, err)
		}
	}
}

func TestDispatchAnnouncementsDispatchesDueAnnouncement(t *testing.T) {
	f := newJobsFixture(t, config.Config{})
	f.seedReferenceData(t)
	f.addUser(t, 1)
	f.addAnnouncement(t, "ann-due", f.clock.Now(), nil)

	if err := f.pipeline.DispatchAnnouncements(context.Background()); err != nil {
		t.Fatalf("dispatch announcements: %v", err)
	}
	if state := f.announcementState(t, "ann-due"); state != "dispatching" {
		t.Errorf("announcement state = %q, want dispatching", state)
	}
	if got := f.count(t, `SELECT COUNT(*) FROM deliveries`); got != 1 {
		t.Errorf("deliveries = %d, want 1", got)
	}
	if got := f.count(t, `SELECT COUNT(*) FROM intents`); got != 1 {
		t.Errorf("intents = %d, want 1", got)
	}

	// A second pass resumes the existing ledger instead of enqueuing again.
	if err := f.pipeline.DispatchAnnouncements(context.Background()); err != nil {
		t.Fatalf("second dispatch pass: %v", err)
	}
	if got := f.count(t, `SELECT COUNT(*) FROM deliveries`); got != 1 {
		t.Errorf("deliveries after resume = %d, want 1", got)
	}
}

func TestDispatchAnnouncementsSkipsFutureAnnouncement(t *testing.T) {
	f := newJobsFixture(t, config.Config{})
	f.seedReferenceData(t)
	f.addUser(t, 1)
	f.addAnnouncement(t, "ann-future", f.clock.Now().Add(time.Minute), nil)

	if err := f.pipeline.DispatchAnnouncements(context.Background()); err != nil {
		t.Fatalf("dispatch announcements: %v", err)
	}
	if state := f.announcementState(t, "ann-future"); state != "scheduled" {
		t.Errorf("announcement state = %q, want scheduled", state)
	}
	if got := f.count(t, `SELECT COUNT(*) FROM deliveries`); got != 0 {
		t.Errorf("deliveries = %d, want 0", got)
	}
}

func TestDispatchAnnouncementsExpiresOverdueAnnouncement(t *testing.T) {
	f := newJobsFixture(t, config.Config{})
	f.seedReferenceData(t)
	f.addUser(t, 1)
	expired := f.clock.Now().Add(-time.Hour)
	f.addAnnouncement(t, "ann-expired", f.clock.Now().Add(-2*time.Hour), &expired)

	if err := f.pipeline.DispatchAnnouncements(context.Background()); err != nil {
		t.Fatalf("dispatch announcements: %v", err)
	}
	if state := f.announcementState(t, "ann-expired"); state != "completed" {
		t.Errorf("announcement state = %q, want completed", state)
	}
	if got := f.count(t, `SELECT COUNT(*) FROM deliveries`); got != 0 {
		t.Errorf("deliveries = %d, want 0", got)
	}
	var outcome string
	if err := f.db.QueryRow(`SELECT outcome FROM audit_log WHERE action = 'announcement.dispatch' AND subject_ref = 'ann-expired'`).Scan(&outcome); err != nil {
		t.Fatalf("read dispatch audit: %v", err)
	}
	if outcome != "expired" {
		t.Errorf("audit outcome = %q, want expired", outcome)
	}
}

func TestRetentionPurgeRespectsBoundary(t *testing.T) {
	for _, test := range []struct {
		name     string
		cfg      config.Config
		ages     []time.Duration
		wantKept map[int64]int
	}{
		{
			name:     "default 180 day delivery policy",
			ages:     []time.Duration{181 * 24 * time.Hour, 180 * 24 * time.Hour, 179 * 24 * time.Hour},
			wantKept: map[int64]int{1: 0, 2: 0, 3: 1},
		},
		{
			name:     "configured 30 day delivery policy",
			cfg:      config.Config{DeliveryRetention: 30 * 24 * time.Hour},
			ages:     []time.Duration{31 * 24 * time.Hour, 29 * 24 * time.Hour},
			wantKept: map[int64]int{1: 0, 2: 1},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newJobsFixture(t, test.cfg)
			f.seedReferenceData(t)
			for index, age := range test.ages {
				userID := int64(index + 1)
				f.addUser(t, userID)
				f.addDelivery(t, userID, "sent", age)
			}
			if err := f.pipeline.purgeRetention(context.Background()); err != nil {
				t.Fatalf("purge retention: %v", err)
			}
			for userID, want := range test.wantKept {
				if got := f.count(t, `SELECT COUNT(*) FROM deliveries WHERE user_id = ?`, userID); got != want {
					t.Errorf("user %d deliveries = %d, want %d", userID, got, want)
				}
			}
		})
	}
}

func TestRetentionPurgeSharesBudgetWithAuxiliaryRecords(t *testing.T) {
	f := newJobsFixture(t, config.Config{})
	f.seedReferenceData(t)
	f.addUser(t, 1)
	f.addDelivery(t, 1, "sent", 181*24*time.Hour)
	expired := formatTime(f.clock.Now().Add(-time.Hour))
	for i := range 255 {
		if _, err := f.db.Exec(`INSERT INTO transient_confirmations(chat_id,user_id,expires_at) VALUES (?,1,?)`, i+1, expired); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.pipeline.purgeRetention(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := f.count(t, `SELECT COUNT(*) FROM deliveries`); got != 0 {
		t.Fatalf("expired deliveries remaining = %d", got)
	}
	if got := f.count(t, `SELECT COUNT(*) FROM intents`); got != 0 {
		t.Fatalf("expired intents remaining = %d", got)
	}
	if got := f.count(t, `SELECT COUNT(*) FROM transient_confirmations`); got != 1 {
		t.Fatalf("confirmations remaining after shared budget = %d, want 1", got)
	}
	if err := f.pipeline.purgeRetention(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := f.count(t, `SELECT COUNT(*) FROM transient_confirmations`); got != 0 {
		t.Fatalf("expired confirmations after second pass = %d", got)
	}
}

func TestRetentionPurgeExpiresLegacyAggregates(t *testing.T) {
	f := newJobsFixture(t, config.Config{})
	expired := formatTime(f.clock.Now().Add(-time.Hour))
	future := formatTime(f.clock.Now().Add(time.Hour))
	for _, row := range []struct{ metric, expiry string }{{"expired", expired}, {"fresh", future}} {
		if _, err := f.db.Exec(`INSERT INTO aggregates(period,metric,region_id,operator_id,queue_key,count,expires_at) VALUES ('2020-01',?,'','','',5,?)`, row.metric, row.expiry); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.pipeline.purgeRetention(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := f.count(t, `SELECT COUNT(*) FROM aggregates WHERE metric='expired'`); got != 0 {
		t.Fatalf("expired legacy aggregates = %d", got)
	}
	if got := f.count(t, `SELECT COUNT(*) FROM aggregates WHERE metric='fresh'`); got != 1 {
		t.Fatalf("fresh legacy aggregates = %d", got)
	}
}

func TestRetentionPurgeBoundsExpiredMenuFanout(t *testing.T) {
	f := newJobsFixture(t, config.Config{})
	f.seedReferenceData(t)
	f.addUser(t, 1)
	token := "abcdefghijklmnopqrstuv"
	expired := store.TelegramMenuTime(f.clock.Now().Add(-time.Hour))
	if _, err := f.db.Exec(`INSERT INTO telegram_menus(token,user_id,chat_id,screen,stack,draft,revision,expires_at,created_at,updated_at) VALUES (?,1,100,'home','[]','{}',1,?,?,?)`, token, expired, expired, expired); err != nil {
		t.Fatal(err)
	}
	for i := range 300 {
		if _, err := f.db.Exec(`INSERT INTO telegram_menu_buttons(handle,menu_token,action,target,issued_revision,created_at) VALUES (?,?,'navigate','home',1,?)`, fmt.Sprintf("%016d", i), token, expired); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.pipeline.purgeRetention(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := f.count(t, `SELECT COUNT(*) FROM telegram_menu_buttons`); got != 44 {
		t.Fatalf("remaining menu buttons after one pass = %d, want 44", got)
	}
	if got := f.count(t, `SELECT COUNT(*) FROM telegram_menus`); got != 1 {
		t.Fatalf("menu removed before its buttons: %d", got)
	}
	if err := f.pipeline.purgeRetention(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := f.count(t, `SELECT COUNT(*) FROM telegram_menus`); got != 0 {
		t.Fatalf("expired menus after second pass = %d", got)
	}
}

func TestRunScheduledJobsStopsCleanlyOnCancellation(t *testing.T) {
	f := newJobsFixture(t, config.Config{})
	f.seedReferenceData(t)
	f.addUser(t, 1)
	f.addAnnouncement(t, "ann-run", f.clock.Now(), nil)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- f.pipeline.RunScheduledJobs(ctx) }()

	jobsWaitFor(t, func() bool {
		return f.announcementState(t, "ann-run") == "dispatching"
	})
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("run scheduled jobs returned %v, want nil on cancellation", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("run scheduled jobs did not stop after cancellation")
	}
}

func TestScheduledJobsIdleCleanupProgressesEveryMinute(t *testing.T) {
	f := newJobsFixture(t, config.Config{})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	for i := range 3 {
		id := fmt.Sprintf("expired-%d", i)
		if err := store.ReserveSourceHistoryAttempt(ctx, f.db, store.SourceHistoryAttempt{
			ID: id, GroupID: id, Source: "official", Region: "mykolaiv",
			Endpoint: "gpv", Ordinal: 1, StartedAt: f.clock.Now().Add(-31 * 24 * time.Hour), Coordinator: true,
		}); err != nil {
			t.Fatal(err)
		}
	}
	ticks := make(chan time.Time)
	interval := make(chan time.Duration, 1)
	f.pipeline.scheduledTicks = func(d time.Duration) (<-chan time.Time, func()) {
		interval <- d
		return ticks, func() {}
	}
	done := make(chan error, 1)
	go func() { done <- f.pipeline.RunScheduledJobs(ctx) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("scheduled jobs: %v", err)
		}
	}()
	if d := <-interval; d > time.Minute || d <= 0 {
		t.Fatalf("cleanup cadence = %v, want at most one minute", d)
	}
	remaining := func() int { return f.count(t, `SELECT count(*) FROM source_attempts`) }
	jobsWaitFor(t, func() bool { return remaining() == 2 })
	for want := 1; want >= 0; want-- {
		f.clock.Advance(time.Minute)
		ticks <- f.clock.Now()
		jobsWaitFor(t, func() bool { return remaining() == want })
	}
}

func jobsWaitFor(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("condition not met before deadline")
}
