package app

import (
	"context"
	"database/sql"
	"log/slog"
	"testing"
	"time"

	"energy-mk/internal/announcement"
	"energy-mk/internal/clock"
	"energy-mk/internal/delivery"
)

// announcementE2E wires the production announcement stack over one disposable
// database: the real audience directory, repository, audit sink, fan-out, and
// the real delivery-time recipient adapter behind the outbox. Only the Telegram
// transport is replaced, so every assertion below follows the same path a live
// announcement takes from audience resolution to a sent message.
type announcementE2E struct {
	t       *testing.T
	db      *sql.DB
	clock   *clock.FakeClock
	sender  *isolationSender
	outbox  *delivery.Outbox
	service *announcement.Service
}

func newAnnouncementE2E(t *testing.T, now time.Time) *announcementE2E {
	t.Helper()
	cfg := pipelineConfig(t)
	db := openTestDB(t, cfg)
	fake := clock.NewFakeClock(now)
	sender := &isolationSender{}
	discard := slog.New(slog.DiscardHandler)
	recipients := &deliveryRecipients{db: db, clock: fake}
	outbox, err := delivery.NewOutbox(db, delivery.Options{
		Clock:      fake,
		Sender:     sender,
		Recipients: recipients,
		Pacer:      immediatePacer{},
		Logger:     discard,
		Config:     delivery.DefaultConfig(),
	})
	if err != nil {
		t.Fatalf("new outbox: %v", err)
	}
	fanout, err := delivery.NewFanout(db, delivery.FanoutOptions{
		Clock:      fake,
		Recipients: recipients,
		Logger:     discard,
	})
	if err != nil {
		t.Fatalf("new fanout: %v", err)
	}
	service, err := announcement.New(announcement.Options{
		Clock:      fake,
		Repository: &announcementRepository{db: db, clock: fake},
		Directory:  &announcementDirectory{db: db},
		Dispatcher: &announcementDispatcher{db: db, fanout: fanout, renderer: announcement.HTMLRenderer{}},
		Audit:      &announcementAudit{db: db},
	})
	if err != nil {
		t.Fatalf("new announcement service: %v", err)
	}
	f := &announcementE2E{t: t, db: db, clock: fake, sender: sender, outbox: outbox, service: service}
	f.exec(`INSERT INTO admin_users(id,username,password_hash,totp_secret_encrypted,created_at,updated_at)
VALUES ('admin-1','admin','hash',x'00',?,?)`, isolationStamp, isolationStamp)
	return f
}

func (f *announcementE2E) exec(query string, args ...any) {
	f.t.Helper()
	if _, err := f.db.ExecContext(context.Background(), query, args...); err != nil {
		f.t.Fatalf("exec %q: %v", query, err)
	}
}

func (f *announcementE2E) member(userID, chatID int64) {
	f.t.Helper()
	f.exec(`INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (?,?,?,?)`,
		userID, chatID, isolationStamp, isolationStamp)
}

// profile inserts one active named profile. Every named slot uses its own
// queue because an active member may not hold two active profiles on one
// scope. quietStart/quietEnd are the member-shared stored quiet window; an
// empty pair stores no window.
func (f *announcementE2E) profile(id string, userID int64, name string, enabled, bypass int, quietStart, quietEnd string) {
	f.t.Helper()
	queues := map[string]string{"home": "1.1", "work": "2.1", "family": "3.1"}
	queue, ok := queues[name]
	if !ok {
		f.t.Fatalf("profile %s: unknown profile name %q", id, name)
	}
	f.exec(`INSERT INTO regions(id,name) VALUES ('mykolaiv','Миколаїв') ON CONFLICT DO NOTHING`)
	f.exec(`INSERT INTO operators(id,region_id,name) VALUES ('mykolaivoblenergo','mykolaiv','Обленерго') ON CONFLICT DO NOTHING`)
	f.exec(`INSERT INTO queues(region_id,operator_id,queue_key) VALUES ('mykolaiv','mykolaivoblenergo',?) ON CONFLICT DO NOTHING`, queue)
	var start, end any
	if quietStart != "" {
		start, end = quietStart, quietEnd
	}
	f.exec(`INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,profile_name,
 notifications_enabled,emergency_bypass,dnd_start,dnd_end,created_at,updated_at)
VALUES (?,?,'mykolaiv','mykolaivoblenergo',?,?,?,?,?,?,?,?)`,
		id, userID, queue, name, enabled, bypass, start, end, isolationStamp, isolationStamp)
}

// announce drives the real console lifecycle: create, preview, schedule, and
// fan-out dispatch. Fan-out creates the ledger row and outbox intent that the
// outbox later gates and delivers.
func (f *announcementE2E) announce(priority announcement.Priority, at, expires time.Time) announcement.Announcement {
	f.t.Helper()
	ctx := context.Background()
	body := "Планові роботи " + at.Format(time.RFC3339) + " " + string(priority)
	created, err := f.service.Create(ctx, "admin", announcement.Draft{
		Body:        body,
		Priority:    priority,
		Audience:    announcement.AllUsers(),
		ScheduledAt: &at,
		ExpiresAt:   &expires,
	}, announcement.CreateOptions{})
	if err != nil {
		f.t.Fatalf("create announcement: %v", err)
	}
	if _, err := f.service.Preview(ctx, "admin", created.ID); err != nil {
		f.t.Fatalf("preview announcement: %v", err)
	}
	if _, err := f.service.Schedule(ctx, "admin", created.ID, at); err != nil {
		f.t.Fatalf("schedule announcement: %v", err)
	}
	if _, err := f.service.Dispatch(ctx, created.ID); err != nil {
		f.t.Fatalf("dispatch announcement: %v", err)
	}
	return created
}

func (f *announcementE2E) process() delivery.Batch {
	f.t.Helper()
	batch, err := f.outbox.ProcessOnce(context.Background())
	if err != nil {
		f.t.Fatalf("dispatch pass: %v", err)
	}
	return batch
}

// ledger asserts the fan-out ledger holds exactly one row and one intent per
// member, and that every member-level intent keeps a NULL profile.
func (f *announcementE2E) ledger(announcementID string, members int) {
	f.t.Helper()
	var rows, intents, profiled int
	if err := f.db.QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM announcement_recipients WHERE announcement_id=?`, announcementID).Scan(&rows); err != nil {
		f.t.Fatalf("count ledger rows: %v", err)
	}
	if err := f.db.QueryRowContext(context.Background(), `
SELECT COUNT(*), COALESCE(SUM(i.profile_id IS NOT NULL), 0)
FROM intents i JOIN announcement_recipients ar ON ar.intent_id = i.id
WHERE ar.announcement_id = ?`, announcementID).Scan(&intents, &profiled); err != nil {
		f.t.Fatalf("count ledger intents: %v", err)
	}
	if rows != members {
		f.t.Fatalf("ledger rows = %d, want one per member (%d)", rows, members)
	}
	if intents != members {
		f.t.Fatalf("ledger intents = %d, want one per member (%d)", intents, members)
	}
	if profiled != 0 {
		f.t.Fatalf("announcement intents with a profile = %d, want member-level NULL", profiled)
	}
}

func (f *announcementE2E) deliveryState(announcementID string, userID int64) string {
	f.t.Helper()
	var state string
	err := f.db.QueryRowContext(context.Background(), `
SELECT d.state FROM deliveries d JOIN announcement_recipients ar ON ar.intent_id = d.intent_id
WHERE ar.announcement_id = ? AND ar.user_id = ?`, announcementID, userID).Scan(&state)
	if err != nil {
		f.t.Fatalf("read delivery state for user %d: %v", userID, err)
	}
	return state
}

func (f *announcementE2E) notBefore(announcementID string, userID int64) time.Time {
	f.t.Helper()
	var raw string
	err := f.db.QueryRowContext(context.Background(), `
SELECT i.not_before FROM intents i JOIN announcement_recipients ar ON ar.intent_id = i.id
WHERE ar.announcement_id = ? AND ar.user_id = ?`, announcementID, userID).Scan(&raw)

	if err != nil {
		f.t.Fatalf("read intent deadline for user %d: %v", userID, err)
	}
	parsed, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		f.t.Fatalf("parse intent deadline %q: %v", raw, err)
	}
	return parsed.UTC()
}

// intentState reads the terminal intent state. Expiry is recorded on the
// intent as "expired" while the delivery row maps it to "skipped", so tests
// must check both columns to pin the expiry gate.
func (f *announcementE2E) intentState(announcementID string, userID int64) string {
	f.t.Helper()
	var state string
	err := f.db.QueryRowContext(context.Background(), `
SELECT i.state FROM intents i JOIN announcement_recipients ar ON ar.intent_id = i.id
WHERE ar.announcement_id = ? AND ar.user_id = ?`, announcementID, userID).Scan(&state)
	if err != nil {
		f.t.Fatalf("read intent state for user %d: %v", userID, err)
	}
	return state
}

// TestAnnouncementMemberSilenceAggregateEndToEnd pins D13 through the real
// audience directory, fan-out, ledger, and outbox: a normal announcement is
// admitted once while at least one active profile is unsilenced, suppressed
// only when every active profile is silenced, and a member whose profile rows
// are gone by delivery time keeps the enabled default. The last case removes
// the rows rather than deactivating them, so the delivery gate sees a member
// with genuinely zero profiles; a member is only in the audience while at
// least one profile exists at fan-out.
func TestAnnouncementMemberSilenceAggregateEndToEnd(t *testing.T) {
	at := time.Date(2026, 11, 26, 10, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name           string
		enabled        []int
		removeProfiles bool
		wantState      string
		wantSent       int
	}{
		{name: "all three profiles silenced", enabled: []int{0, 0, 0}, wantState: "skipped"},
		{name: "one unsilenced of three", enabled: []int{1, 0, 0}, wantState: "sent", wantSent: 1},
		{name: "no profile rows at delivery keeps the enabled default", enabled: []int{1}, removeProfiles: true, wantState: "sent", wantSent: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newAnnouncementE2E(t, at)
			f.member(1, 101)
			names := []string{"home", "work", "family"}
			for index, enabled := range tc.enabled {
				f.profile("p-"+names[index], 1, names[index], enabled, 0, "", "")
			}
			ann := f.announce(announcement.PriorityNormal, at, at.Add(2*time.Hour))
			if tc.removeProfiles {
				f.exec(`DELETE FROM profiles WHERE user_id = 1`)
				var remaining int
				if err := f.db.QueryRow(`SELECT COUNT(*) FROM profiles WHERE user_id = 1`).Scan(&remaining); err != nil {
					t.Fatalf("count member profiles: %v", err)
				}
				if remaining != 0 {
					t.Fatalf("member profiles after removal = %d, want 0", remaining)
				}
			}

			f.process()

			if got := f.sender.sent(); len(got) != tc.wantSent {
				t.Fatalf("sent = %v, want %d message(s)", got, tc.wantSent)
			}
			if state := f.deliveryState(ann.ID, 1); state != tc.wantState {
				t.Fatalf("delivery state = %q, want %q", state, tc.wantState)
			}
			f.ledger(ann.ID, 1)
		})
	}
}

// TestAnnouncementEmergencySharedBypassEndToEnd pins D13 for emergency
// announcements: the shared bypass read from the member's profile settings is
// the only way every-profile silence is bypassed.
func TestAnnouncementEmergencySharedBypassEndToEnd(t *testing.T) {
	at := time.Date(2026, 11, 26, 10, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name      string
		bypass    int
		wantState string
		wantSent  int
	}{
		{name: "shared bypass enabled", bypass: 1, wantState: "sent", wantSent: 1},
		{name: "shared bypass disabled", bypass: 0, wantState: "skipped"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newAnnouncementE2E(t, at)
			f.member(1, 101)
			names := []string{"home", "work", "family"}
			for _, name := range names {
				f.profile("p-"+name, 1, name, 0, tc.bypass, "", "")
			}
			ann := f.announce(announcement.PriorityEmergency, at, at.Add(2*time.Hour))

			f.process()

			if got := f.sender.sent(); len(got) != tc.wantSent {
				t.Fatalf("sent = %v, want %d message(s)", got, tc.wantSent)
			}
			if state := f.deliveryState(ann.ID, 1); state != tc.wantState {
				t.Fatalf("delivery state = %q, want %q", state, tc.wantState)
			}
			f.ledger(ann.ID, 1)
		})
	}
}

// TestAnnouncementFanoutOneLedgerRowPerMemberEndToEnd pins D13 fan-out: a
// member's three profiles still produce one ledger row, one intent, and one
// message, while another member is counted once in the same dispatch.
func TestAnnouncementFanoutOneLedgerRowPerMemberEndToEnd(t *testing.T) {
	at := time.Date(2026, 11, 26, 10, 0, 0, 0, time.UTC)
	f := newAnnouncementE2E(t, at)
	f.member(1, 101)
	f.member(2, 202)
	f.profile("p-home", 1, "home", 1, 0, "", "")
	f.profile("p-work", 1, "work", 0, 0, "", "")
	f.profile("p-family", 1, "family", 0, 0, "", "")
	f.profile("p-second", 2, "home", 1, 0, "", "")

	ann := f.announce(announcement.PriorityNormal, at, at.Add(2*time.Hour))
	f.process()

	if got := f.sender.sent(); len(got) != 2 {
		t.Fatalf("sent = %v, want one message per member", got)
	}
	f.ledger(ann.ID, 2)
	for _, userID := range []int64{1, 2} {
		if state := f.deliveryState(ann.ID, userID); state != "sent" {
			t.Fatalf("user %d delivery state = %q, want sent", userID, state)
		}
	}
	var perMember int
	if err := f.db.QueryRow(`SELECT COUNT(*) FROM announcement_recipients WHERE announcement_id=? AND user_id=1`, ann.ID).Scan(&perMember); err != nil {
		t.Fatalf("count member ledger rows: %v", err)
	}
	if perMember != 1 {
		t.Fatalf("member 1 ledger rows = %d, want 1 despite three profiles", perMember)
	}
}

// TestAnnouncementQuietHoursDefersEligibleAnnouncementEndToEnd pins the
// existing quiet-hours gate for a normal announcement admitted by the
// aggregate silence rule: it defers to the end of the shared window and is
// then delivered exactly once.
func TestAnnouncementQuietHoursDefersEligibleAnnouncementEndToEnd(t *testing.T) {
	// 21:00 UTC is 23:00 Kyiv, inside the shared 22:00-06:00 window.
	now := time.Date(2026, 11, 26, 21, 0, 0, 0, time.UTC)
	f := newAnnouncementE2E(t, now)
	f.member(1, 101)
	f.profile("p-home", 1, "home", 1, 0, "22:00", "06:00")
	f.profile("p-work", 1, "work", 1, 0, "22:00", "06:00")
	f.profile("p-family", 1, "family", 0, 0, "22:00", "06:00")

	ann := f.announce(announcement.PriorityNormal, now, now.Add(10*time.Hour))
	batch := f.process()

	if batch.Deferred != 1 || batch.Sent != 0 {
		t.Fatalf("first pass = %+v, want one deferred and no send", batch)
	}
	if got := f.sender.sent(); len(got) != 0 {
		t.Fatalf("sent during quiet hours = %v, want none", got)
	}
	if state := f.deliveryState(ann.ID, 1); state != "pending" {
		t.Fatalf("delivery state during quiet hours = %q, want pending", state)
	}
	windowEnd := time.Date(2026, 11, 27, 4, 0, 0, 0, time.UTC) // 06:00 Kyiv
	if got := f.notBefore(ann.ID, 1); !got.Equal(windowEnd) {
		t.Fatalf("intent deferred until %s, want %s", got, windowEnd)
	}

	f.clock.Advance(7*time.Hour + time.Minute)
	batch = f.process()
	if batch.Sent != 1 {
		t.Fatalf("after window end batch = %+v, want one send", batch)
	}
	if got := f.sender.sent(); len(got) != 1 {
		t.Fatalf("sent after window end = %v, want exactly one message", got)
	}
	if state := f.deliveryState(ann.ID, 1); state != "sent" {
		t.Fatalf("delivery state after window end = %q, want sent", state)
	}
}

// TestAnnouncementExpiryGatesEligibleAnnouncementEndToEnd pins the existing
// expiry gate: an eligible normal announcement is not forced out after its
// deadline, including when the deadline precedes the end of the quiet window.
func TestAnnouncementExpiryGatesEligibleAnnouncementEndToEnd(t *testing.T) {
	t.Run("expired before the first delivery pass", func(t *testing.T) {
		now := time.Date(2026, 11, 26, 21, 0, 0, 0, time.UTC)
		f := newAnnouncementE2E(t, now)
		f.member(1, 101)
		f.profile("p-home", 1, "home", 1, 0, "", "")
		ann := f.announce(announcement.PriorityNormal, now, now.Add(30*time.Minute))
		f.clock.Advance(time.Hour)
		batch := f.process()
		if batch.Suppressed != 1 || batch.Sent != 0 {
			t.Fatalf("batch = %+v, want one suppressed and no send", batch)
		}
		if got := f.sender.sent(); len(got) != 0 {
			t.Fatalf("sent expired announcement = %v, want none", got)
		}
		if state := f.intentState(ann.ID, 1); state != "expired" {
			t.Fatalf("intent state = %q, want expired", state)
		}
		if state := f.deliveryState(ann.ID, 1); state != "skipped" {
			t.Fatalf("delivery state = %q, want skipped for an expired intent", state)
		}
		f.ledger(ann.ID, 1)
	})

	t.Run("expiry precedes the quiet window end", func(t *testing.T) {
		now := time.Date(2026, 11, 26, 21, 0, 0, 0, time.UTC)
		f := newAnnouncementE2E(t, now)
		f.member(1, 101)
		f.profile("p-home", 1, "home", 1, 0, "22:00", "06:00")
		// Expiry (23:00 UTC) falls before the 06:00 Kyiv window end (04:00 UTC).
		ann := f.announce(announcement.PriorityNormal, now, now.Add(2*time.Hour))
		batch := f.process()
		if batch.Suppressed != 1 || batch.Deferred != 0 || batch.Sent != 0 {
			t.Fatalf("batch = %+v, want one suppressed, none deferred, none sent", batch)
		}
		if got := f.sender.sent(); len(got) != 0 {
			t.Fatalf("sent = %v, want none", got)
		}
		if state := f.intentState(ann.ID, 1); state != "expired" {
			t.Fatalf("intent state = %q, want expired", state)
		}
		if state := f.deliveryState(ann.ID, 1); state != "skipped" {
			t.Fatalf("delivery state = %q, want skipped for an expired intent", state)
		}
		f.ledger(ann.ID, 1)
	})
}
