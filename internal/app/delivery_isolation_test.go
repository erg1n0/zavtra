package app

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/delivery"
	"energy-mk/internal/identity"
	"energy-mk/internal/logging"
)

const isolationStamp = "2026-11-26T10:00:00Z"

type isolationSender struct {
	mu    sync.Mutex
	texts []string
	fail  map[string]error
}

func (s *isolationSender) Send(_ context.Context, request delivery.SendRequest) (delivery.SendResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.fail[request.Text]; err != nil {
		return delivery.SendResult{}, err
	}
	s.texts = append(s.texts, request.Text)
	return delivery.SendResult{MessageID: int64(len(s.texts))}, nil
}

func (s *isolationSender) sent() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.texts...)
}

// deliveryIsolationFixture is one migrated database plus the real recipient adapter
// and outbox. Tests seed profiles directly so each case controls only its own
// member's silence, bypass, and announcement surface.
type deliveryIsolationFixture struct {
	t      *testing.T
	db     *sql.DB
	clock  *clock.FakeClock
	sender *isolationSender
	outbox *delivery.Outbox
	logs   *bytes.Buffer
}

func newDeliveryIsolationFixture(t *testing.T) *deliveryIsolationFixture {
	t.Helper()
	cfg := pipelineConfig(t)
	db := openTestDB(t, cfg)
	now := clock.NewFakeClock(time.Date(2026, 11, 26, 10, 0, 0, 0, time.UTC))
	sender := &isolationSender{}
	logs := &bytes.Buffer{}
	outbox, err := delivery.NewOutbox(db, delivery.Options{
		Clock:      now,
		Sender:     sender,
		Recipients: &deliveryRecipients{db: db, clock: now},
		Pacer:      immediatePacer{},
		Logger:     newDeliveryDiagnostics(slog.New(slog.NewJSONHandler(logs, nil))),
	})
	if err != nil {
		t.Fatalf("new outbox: %v", err)
	}
	return &deliveryIsolationFixture{t: t, db: db, clock: now, sender: sender, outbox: outbox, logs: logs}
}

func (f *deliveryIsolationFixture) exec(query string, args ...any) {
	f.t.Helper()
	if _, err := f.db.ExecContext(context.Background(), query, args...); err != nil {
		f.t.Fatalf("exec %q: %v", query, err)
	}
}

func (f *deliveryIsolationFixture) member(userID, chatID int64) {
	f.t.Helper()
	f.exec(`INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (?,?,?,?)`,
		userID, chatID, isolationStamp, isolationStamp)
}

// profile inserts one active profile. enabled becomes the profile's indefinite
// silence state; bypass is the member-shared emergency bypass. Each named
// profile gets its own queue because an active member may not hold two active
// profiles on one scope.
func (f *deliveryIsolationFixture) profile(id string, userID int64, name string, enabled, bypass int) {
	f.t.Helper()
	queues := map[string]string{"home": "1.1", "work": "2.1", "family": "3.1"}
	queue, ok := queues[name]
	if !ok {
		f.t.Fatalf("profile %s: unknown profile name %q", id, name)
	}
	f.exec(`INSERT INTO regions(id,name) VALUES ('mykolaiv','Миколаїв') ON CONFLICT DO NOTHING`)
	f.exec(`INSERT INTO operators(id,region_id,name) VALUES ('mykolaivoblenergo','mykolaiv','Обленерго') ON CONFLICT DO NOTHING`)
	f.exec(`INSERT INTO queues(region_id,operator_id,queue_key) VALUES ('mykolaiv','mykolaivoblenergo',?) ON CONFLICT DO NOTHING`, queue)
	f.exec(`INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,profile_name,
 notifications_enabled,emergency_bypass,created_at,updated_at)
VALUES (?,?,'mykolaiv','mykolaivoblenergo',?,?,?,?,?,?)`,
		id, userID, queue, name, enabled, bypass, isolationStamp, isolationStamp)
}
func (f *deliveryIsolationFixture) enqueue(key, profileID, kind, text string, quiet delivery.QuietAction, emergency bool) {
	f.t.Helper()
	now := f.clock.Now()
	_, err := f.outbox.Enqueue(context.Background(), delivery.EnqueueRequest{
		Key:       key,
		UserID:    1,
		ChatID:    identity.ChatID(101),
		ProfileID: profileID,
		Kind:      kind,
		Text:      text,
		NotBefore: now,
		ExpiresAt: now.Add(time.Hour),
		Quiet:     quiet,
		Emergency: emergency,
	})
	if err != nil {
		f.t.Fatalf("enqueue %s: %v", key, err)
	}
}

func (f *deliveryIsolationFixture) deliveryState(key string) string {
	f.t.Helper()
	var state string
	err := f.db.QueryRowContext(context.Background(), `
SELECT d.state FROM deliveries d JOIN intents i ON i.id = d.intent_id WHERE i.dedup_key = ?`, key).Scan(&state)
	if err != nil {
		f.t.Fatalf("read delivery state for %s: %v", key, err)
	}
	return state
}

func (f *deliveryIsolationFixture) process() {
	f.t.Helper()
	if _, err := f.outbox.ProcessOnce(context.Background()); err != nil {
		f.t.Fatalf("dispatch pass: %v", err)
	}
}

// TestProfileKeyedDeliveryGateKeepsSiblingProfilesIndependent pins D7: an
// intent is gated by its owning profile, so one profile's silence cannot
// decide whether a sibling profile's message is delivered.
func TestProfileKeyedDeliveryGateKeepsSiblingProfilesIndependent(t *testing.T) {
	f := newDeliveryIsolationFixture(t)
	f.member(1, 101)
	f.profile("p-home", 1, "home", 0, 0)
	f.profile("p-work", 1, "work", 1, 0)
	f.enqueue("start|home", "p-home", "start", "home message", delivery.QuietSuppress, false)
	f.enqueue("start|work", "p-work", "start", "work message", delivery.QuietSuppress, false)

	f.process()

	if got := f.sender.sent(); len(got) != 1 || got[0] != "work message" {
		t.Fatalf("sent = %v, want only the unsilenced work profile", got)
	}
	if state := f.deliveryState("start|home"); state != "skipped" {
		t.Fatalf("home delivery = %q, want skipped by its own silence", state)
	}
	if state := f.deliveryState("start|work"); state != "sent" {
		t.Fatalf("work delivery = %q, want sent", state)
	}
}

// TestProfileKeyedDeliveryUsesOwningProfileBypass pins D7: an emergency intent
// consults the owning profile's shared bypass flag only, never a sibling
// profile's, and its own silence still suppresses it when no bypass is set.
func TestProfileKeyedDeliveryUsesOwningProfileBypass(t *testing.T) {
	for _, tc := range []struct {
		name      string
		bypass    int
		wantState string
	}{
		{name: "owning profile bypass enabled", bypass: 1, wantState: "sent"},
		{name: "owning profile bypass disabled", bypass: 0, wantState: "skipped"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newDeliveryIsolationFixture(t)
			f.member(1, 101)
			f.profile("p-home", 1, "home", 0, tc.bypass)
			f.profile("p-work", 1, "work", 1, 0)
			f.enqueue("start|home-emergency", "p-home", "start", "home emergency", delivery.QuietDefer, true)

			f.process()

			want := 0
			if tc.wantState == "sent" {
				want = 1
			}
			if got := f.sender.sent(); len(got) != want || (want == 1 && got[0] != "home emergency") {
				t.Fatalf("sent = %v, want %d messages from the owning profile", got, want)
			}
			if state := f.deliveryState("start|home-emergency"); state != tc.wantState {
				t.Fatalf("home emergency delivery = %q, want %q", state, tc.wantState)
			}
		})
	}
}

// TestMemberAnnouncementGateAggregatesProfileSilence pins D13: a member-level
// announcement stays one message per member, is eligible while at least one
// active profile is unsilenced, and is suppressed only when every active
// profile is silenced. A member without active profiles keeps the default.
func TestMemberAnnouncementGateAggregatesProfileSilence(t *testing.T) {
	cases := map[string]struct {
		profiles []struct {
			id           string
			enabled, byp int
		}
		wantState string
	}{
		"one unsilenced of two": {
			profiles: []struct {
				id           string
				enabled, byp int
			}{{"p-home", 0, 0}, {"p-work", 1, 0}},
			wantState: "sent",
		},
		"all silenced": {
			profiles: []struct {
				id           string
				enabled, byp int
			}{{"p-home", 0, 0}, {"p-work", 0, 0}},
			wantState: "skipped",
		},
		"no active profile": {
			wantState: "sent",
		},
	}
	names := []string{"home", "work"}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			f := newDeliveryIsolationFixture(t)
			f.member(1, 101)
			for index, profile := range tc.profiles {
				f.profile(profile.id, 1, names[index], profile.enabled, profile.byp)
			}
			f.enqueue("announcement|1", "", "announcement", "member announcement", delivery.QuietDefer, false)

			f.process()

			want := 0
			if tc.wantState == "sent" {
				want = 1
			}
			if got := f.sender.sent(); len(got) != want {
				t.Fatalf("sent = %v, want %d messages", got, want)
			}
			if state := f.deliveryState("announcement|1"); state != tc.wantState {
				t.Fatalf("announcement delivery = %q, want %q", state, tc.wantState)
			}
		})
	}
}

// TestEmergencyAnnouncementUsesSharedBypass pins D13: an emergency announcement
// bypasses every-profile silence only when the shared bypass is enabled.
func TestEmergencyAnnouncementUsesSharedBypass(t *testing.T) {
	for _, tc := range []struct {
		name      string
		bypass    int
		wantState string
	}{
		{name: "bypass enabled", bypass: 1, wantState: "sent"},
		{name: "bypass disabled", bypass: 0, wantState: "skipped"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newDeliveryIsolationFixture(t)
			f.member(1, 101)
			f.profile("p-home", 1, "home", 0, tc.bypass)
			f.profile("p-work", 1, "work", 0, tc.bypass)
			f.enqueue("announcement|emergency", "", "announcement", "emergency", delivery.QuietDefer, true)

			f.process()

			want := 0
			if tc.wantState == "sent" {
				want = 1
			}
			if got := f.sender.sent(); len(got) != want {
				t.Fatalf("sent = %v, want %d messages", got, want)
			}
			if state := f.deliveryState("announcement|emergency"); state != tc.wantState {
				t.Fatalf("emergency delivery = %q, want %q", state, tc.wantState)
			}
		})
	}
}

// TestAnnouncementFanoutStaysOneMessagePerMember pins D13: multi-profile
// fan-out still creates one ledger row and one intent per member, and the
// announcement intent keeps profile_id NULL.
func TestAnnouncementFanoutStaysOneMessagePerMember(t *testing.T) {
	f := newDeliveryIsolationFixture(t)
	f.member(1, 101)
	f.profile("p-home", 1, "home", 1, 0)
	f.profile("p-work", 1, "work", 1, 0)
	f.profile("p-family", 1, "family", 1, 0)
	f.exec(`INSERT INTO admin_users(id,username,password_hash,totp_secret_encrypted,created_at,updated_at)
VALUES ('admin-1','admin','hash',x'00',?,?)`, isolationStamp, isolationStamp)
	f.exec(`INSERT INTO announcements(id,body,audience,created_by,created_at,updated_at)
VALUES ('ann-1','text','{"kind":"all"}','admin-1',?,?)`, isolationStamp, isolationStamp)

	fanout, err := delivery.NewFanout(f.db, delivery.FanoutOptions{
		Clock:      f.clock,
		Recipients: &deliveryRecipients{db: f.db, clock: f.clock},
	})
	if err != nil {
		t.Fatalf("new fanout: %v", err)
	}
	request := delivery.FanoutRequest{
		AnnouncementID: "ann-1",
		Recipients:     []identity.UserID{1},
		Kind:           "announcement",
		Text:           "notice",
		ExpiresAt:      f.clock.Now().Add(time.Hour),
	}
	if _, err := fanout.Dispatch(context.Background(), request); err != nil {
		t.Fatalf("dispatch: %v", err)
	}

	var ledger, intents int
	if err := f.db.QueryRow(`SELECT COUNT(*) FROM announcement_recipients WHERE announcement_id='ann-1'`).Scan(&ledger); err != nil {
		t.Fatalf("count ledger: %v", err)
	}
	if ledger != 1 {
		t.Fatalf("ledger rows = %d, want one per member", ledger)
	}
	if err := f.db.QueryRow(`SELECT COUNT(*) FROM intents WHERE kind='announcement' AND user_id=1`).Scan(&intents); err != nil {
		t.Fatalf("count intents: %v", err)
	}
	if intents != 1 {
		t.Fatalf("announcement intents = %d, want one per member", intents)
	}
	var profileID sql.NullString
	if err := f.db.QueryRow(`SELECT profile_id FROM intents WHERE kind='announcement' AND user_id=1`).Scan(&profileID); err != nil {
		t.Fatalf("read intent profile: %v", err)
	}
	if profileID.Valid {
		t.Fatalf("announcement intent profile_id = %q, want NULL", profileID.String)
	}
}

// TestProfileDeliveryFailureLeavesSiblingDeliveredAndLogsOnce proves a
// transport rejection of one profile's intent settles only that delivery. The
// sibling profile still sends in the same pass, and the failure is forwarded
// once with only the opaque delivery identifier, attempt, class, state, kind,
// and decision reason. No profile, member, chat, group, or message value is
// forwarded.
func TestProfileDeliveryFailureLeavesSiblingDeliveredAndLogsOnce(t *testing.T) {
	f := newDeliveryIsolationFixture(t)
	f.member(1, 101)
	f.profile("p-home", 1, "home", 1, 0)
	f.profile("p-work", 1, "work", 1, 0)
	f.sender.fail = map[string]error{
		"home message": delivery.Permanent(errors.New("bot api rejected the message")),
	}
	f.enqueue("start|home", "p-home", "start", "home message", delivery.QuietSuppress, false)
	f.enqueue("start|work", "p-work", "start", "work message", delivery.QuietSuppress, false)

	f.process()

	if got := f.sender.sent(); len(got) != 1 || got[0] != "work message" {
		t.Fatalf("sent = %v, home=%q work=%q logs=%s", got, f.deliveryState("start|home"), f.deliveryState("start|work"), f.logs.String())
	}
	if state := f.deliveryState("start|home"); state != "failed" {
		t.Fatalf("home delivery = %q, want failed", state)
	}
	if state := f.deliveryState("start|work"); state != "sent" {
		t.Fatalf("work delivery = %q, want sent", state)
	}

	records := decodeDiagnosticRecords(t, f.logs)
	if len(records) != 1 {
		t.Fatalf("forwarded records = %d, want exactly the terminal failure: %v", len(records), records)
	}
	record := records[0]
	if record["msg"] != logging.MsgDeliveryTerminal {
		t.Fatalf("message = %v, want %q", record["msg"], logging.MsgDeliveryTerminal)
	}
	if record["level"] != "ERROR" || record["delivery_state"] != "failed" ||
		record["error_class"] != "permanent" || record["kind"] != "start" ||
		record["attempt"] != float64(1) {
		t.Fatalf("terminal record fields = %v", record)
	}
	deliveryID, ok := record["delivery_id"].(string)
	if !ok || !deliveryIDPattern.MatchString(deliveryID) {
		t.Fatalf("delivery_id = %v, want opaque 32-hex identifier", record["delivery_id"])
	}
	logged := f.logs.String()
	for _, forbidden := range []string{
		"p-home", "p-work", "home message", "work message", "profile_id",
		"intent_key", "user_id", "chat_id", "group", "bot api rejected",
	} {
		if strings.Contains(logged, forbidden) {
			t.Fatalf("terminal log leaks %q: %q", forbidden, logged)
		}
	}
}
