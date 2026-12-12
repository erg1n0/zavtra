package telegram

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/clock"
	"energy-mk/internal/identity"
	"energy-mk/internal/privacy"
	"energy-mk/internal/schedule/model"
	_ "energy-mk/internal/store"
)

type captureSender struct {
	texts []string
	err   error
}

func (s *captureSender) SendMessage(_ context.Context, _ identity.ChatID, text string) error {
	if s.err != nil {
		return s.err
	}
	s.texts = append(s.texts, text)
	return nil
}

type fakeProfiles struct {
	view       ProfileView
	viewErr    error
	active     []ScheduleProfile
	activeErr  error
	calls      []string
	quietCalls int
	lastWindow *QuietWindow
}

func (f *fakeProfiles) Start(_ context.Context, _ Contact) (ProfileView, error) {
	f.calls = append(f.calls, "start")
	return f.view, f.viewErr
}

// ActiveProfiles mirrors the profile service: a member without a configured
// profile gets an empty list and no fallback, while a configured member gets
// their Home slot and tests may pin an explicit fixed-order list.
func (f *fakeProfiles) ActiveProfiles(context.Context, identity.UserID) ([]ScheduleProfile, error) {
	if f.activeErr != nil {
		return nil, f.activeErr
	}
	if f.active != nil {
		return f.active, nil
	}
	if !f.view.Configured {
		return nil, nil
	}
	return []ScheduleProfile{{Name: "home", Scope: f.view.Scope(), Silent: f.view.Paused}}, nil
}

func (f *fakeProfiles) View(context.Context, identity.UserID) (ProfileView, error) {
	f.calls = append(f.calls, "view")
	return f.view, f.viewErr
}

func (f *fakeProfiles) SelectRegion(_ context.Context, _ identity.UserID, region model.RegionID) (ProfileView, error) {
	f.calls = append(f.calls, "region")
	f.view.Region = region
	return f.view, nil
}

func (f *fakeProfiles) SelectOperator(_ context.Context, _ identity.UserID, operator model.OperatorID) (ProfileView, error) {
	f.calls = append(f.calls, "operator")
	f.view.Operator = operator
	return f.view, nil
}

func (f *fakeProfiles) SelectQueue(_ context.Context, _ identity.UserID, queue model.QueueKey) (ProfileView, error) {
	f.calls = append(f.calls, "queue")
	f.view.Queue = queue
	return f.view, nil
}

func (f *fakeProfiles) SetAlerts(_ context.Context, _ identity.UserID, alerts AlertToggles) (ProfileView, error) {
	f.calls = append(f.calls, "alerts")
	f.view.Alerts = alerts
	return f.view, nil
}

func (f *fakeProfiles) SetLeadMinutes(_ context.Context, _ identity.UserID, minutes int) (ProfileView, error) {
	f.calls = append(f.calls, "lead")
	f.view.LeadMinutes = minutes
	return f.view, nil
}

func (f *fakeProfiles) SetQuietHours(_ context.Context, _ identity.UserID, window *QuietWindow) (ProfileView, error) {
	f.calls = append(f.calls, "quiet")
	f.quietCalls++
	f.lastWindow = window
	f.view.QuietHours = window
	return f.view, nil
}

func (f *fakeProfiles) SetEmergencyBypass(_ context.Context, _ identity.UserID, enabled bool) (ProfileView, error) {
	f.calls = append(f.calls, "bypass")
	f.view.EmergencyBypass = enabled
	return f.view, nil
}

func (f *fakeProfiles) RequestDeletion(context.Context, identity.UserID) (DeletionStatus, error) {
	f.calls = append(f.calls, "delete")
	f.view.DeletionRequested = true
	return DeletionStatus{Requested: true}, nil
}

type fakeStatus struct {
	now             NowView
	nowByScope      map[Scope]NowView
	scopes          []Scope
	day             DayView
	dayByScope      map[Scope]DayView
	tomorrow        DayView
	tomorrowByScope map[Scope]DayView
	region          RegionSummary
	regions         []model.RegionID
	regionByID      map[model.RegionID]RegionSummary
	errByScope      map[Scope]error
	regionErrByID   map[model.RegionID]error
	nowErr          error
	dayErr          error
	tomErr          error
	regionErr       error
	lastScope       Scope
}

func (s *fakeStatus) Now(_ context.Context, scope Scope) (NowView, error) {
	s.lastScope = scope
	s.scopes = append(s.scopes, scope)
	if err, ok := s.errByScope[scope]; ok {
		return NowView{}, err
	}
	if view, ok := s.nowByScope[scope]; ok {
		return view, s.nowErr
	}
	return s.now, s.nowErr
}

func (s *fakeStatus) Day(_ context.Context, scope Scope) (DayView, error) {
	s.lastScope = scope
	s.scopes = append(s.scopes, scope)
	if err, ok := s.errByScope[scope]; ok {
		return DayView{}, err
	}
	if view, ok := s.dayByScope[scope]; ok {
		return view, s.dayErr
	}
	return s.day, s.dayErr
}

func (s *fakeStatus) Tomorrow(_ context.Context, scope Scope) (DayView, error) {
	s.lastScope = scope
	s.scopes = append(s.scopes, scope)
	if err, ok := s.errByScope[scope]; ok {
		return DayView{}, err
	}
	if view, ok := s.tomorrowByScope[scope]; ok {
		return view, s.tomErr
	}
	return s.tomorrow, s.tomErr
}

func (s *fakeStatus) Region(_ context.Context, region model.RegionID) (RegionSummary, error) {
	s.regions = append(s.regions, region)
	if err, ok := s.regionErrByID[region]; ok {
		return RegionSummary{}, err
	}
	if summary, ok := s.regionByID[region]; ok {
		return summary, s.regionErr
	}
	return s.region, s.regionErr
}

type harness struct {
	router   *Router
	profiles *fakeProfiles
	status   *fakeStatus
	sender   *captureSender
	logs     *bytes.Buffer
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	logs := &bytes.Buffer{}
	h := &harness{
		profiles: &fakeProfiles{view: ProfileView{
			Configured:  true,
			Region:      "mykolaiv",
			Operator:    "mykolaivoblenergo",
			Queue:       "1.1",
			LeadMinutes: 15,
			Alerts:      AlertToggles{PreWarning: true, Start: true, Restoration: true},
			Regions:     []Option{{ID: "mykolaiv", Name: "Миколаївщина"}},
			Operators:   []Option{{ID: "mykolaivoblenergo", Name: "Миколаївобленерго"}},
			Queues:      []Option{{ID: "1.1", Name: "1.1"}},
		}},
		status: &fakeStatus{now: NowView{Region: "mykolaiv", Queue: "1.1", Source: "ranok", State: model.StateNoScheduledOutages}},
		sender: &captureSender{},
		logs:   logs,
	}
	router, err := NewRouter(RouterOptions{
		Sender:   h.sender,
		Profiles: h.profiles,
		Status:   h.status,
		Clock:    clock.NewFakeClock(time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC)),
		Logger:   slog.New(slog.NewTextHandler(logs, nil)),
	})
	if err != nil {
		t.Fatalf("new router: %v", err)
	}
	h.router = router
	return h
}

func updateFor(text string) Update {
	return Update{UpdateID: 1, Message: &Message{
		MessageID: 1,
		From:      &User{ID: 42, FirstName: "Оксана", LanguageCode: "uk"},
		Chat:      Chat{ID: 42, Type: "private"},
		Text:      text,
	}}
}

func (h *harness) sendAll(t *testing.T, text string) []string {
	t.Helper()
	h.sender.texts = nil
	if err := h.router.Handle(context.Background(), updateFor(text)); err != nil {
		t.Fatalf("handle %q: %v", text, err)
	}
	return append([]string(nil), h.sender.texts...)
}

func (h *harness) send(t *testing.T, text string) string {
	t.Helper()
	parts := h.sendAll(t, text)
	if len(parts) != 1 {
		t.Fatalf("handle %q sent %d messages, want 1", text, len(parts))
	}
	return parts[0]
}

func TestProfileCommandsArePrivateChatOnly(t *testing.T) {
	commands := []string{
		"/start", "/profiles", "/config", "/dnd", "/silence",
		"/now", "/all", "/day", "/tomorrow",
	}
	for _, chatType := range []string{"group", "supergroup"} {
		for _, command := range commands {
			t.Run(chatType+"/"+strings.TrimPrefix(command, "/"), func(t *testing.T) {
				h := newHarness(t)
				update := updateFor(command)
				update.Message.Chat = Chat{ID: -42, Type: chatType}
				if err := h.router.Handle(context.Background(), update); err != nil {
					t.Fatalf("handle: %v", err)
				}
				if len(h.profiles.calls) != 0 || len(h.status.scopes) != 0 || len(h.status.regions) != 0 {
					t.Fatalf("group command accessed profile or schedule state: profiles=%v scopes=%v regions=%v", h.profiles.calls, h.status.scopes, h.status.regions)
				}
				if len(h.sender.texts) != 1 || h.sender.texts[0] != privateChatOnlyText {
					t.Fatalf("reply = %q, want generic private-chat notice", h.sender.texts)
				}
			})
		}
	}
}

func TestPendingRedactedCallbackUpdateDoesNotReachCallbackOrProfiles(t *testing.T) {
	ctx := context.Background()
	db, err := sql.Open("turso", t.TempDir()+"/telegram-inbox.db")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	for _, stmt := range []string{
		`CREATE TABLE inbox_updates (update_id INTEGER PRIMARY KEY, payload TEXT NOT NULL, received_at TEXT NOT NULL, processed_at TEXT, failed_at TEXT, failure_reason TEXT)`,
		`CREATE TABLE telegram_offset (id INTEGER PRIMARY KEY, next_update_id INTEGER NOT NULL)`,
		`INSERT INTO telegram_offset (id, next_update_id) VALUES (1, 0)`,
		`INSERT INTO inbox_updates (update_id, payload, received_at) VALUES (91, '{"update_id":91}', '2026-11-17T12:00:00Z')`,
	} {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("fixture SQL: %v", err)
		}
	}

	inbox, err := NewSQLInbox(db, clock.NewFakeClock(time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC)))
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/bottest-token/getUpdates" {
			t.Errorf("unexpected Telegram method path %q", r.URL.Path)
		}
		_, _ = w.Write([]byte(`{"ok":true,"result":[]}`))
	}))
	defer srv.Close()
	api, err := NewAPI(srv.URL, "test-token", srv.Client())
	if err != nil {
		t.Fatal(err)
	}

	h := newHarness(t)
	router, err := NewRouter(RouterOptions{
		Sender: h.sender, Profiles: h.profiles, Status: h.status,
		Clock: clock.NewFakeClock(time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC)),
	})
	if err != nil {
		t.Fatal(err)
	}
	poller, err := NewPoller(PollerOptions{API: api, Inbox: inbox, Handler: router})
	if err != nil {
		t.Fatal(err)
	}
	if err := poller.PollOnce(ctx); err != nil {
		t.Fatalf("poll pending redacted callback: %v", err)
	}
	if len(h.profiles.calls) != 0 || len(h.sender.texts) != 0 || len(h.status.scopes) != 0 || len(h.status.regions) != 0 {
		t.Fatalf("redacted update caused callback/profile activity: profile=%v replies=%v scopes=%v regions=%v", h.profiles.calls, h.sender.texts, h.status.scopes, h.status.regions)
	}
	var payload string
	var processed sql.NullString
	if err := db.QueryRowContext(ctx, `SELECT payload, processed_at FROM inbox_updates WHERE update_id=91`).Scan(&payload, &processed); err != nil {
		t.Fatal(err)
	}
	if payload != inboxRedactedPayload || !processed.Valid {
		t.Fatalf("inbox acknowledgement payload=%q processed=%v; want redacted and processed", payload, processed.Valid)
	}
}

func TestPrivateProfileCommandsAndGroupHelp(t *testing.T) {
	for _, command := range []string{
		"/start", "/profiles", "/config", "/dnd", "/silence",
		"/now", "/all", "/day", "/tomorrow",
	} {
		t.Run(strings.TrimPrefix(command, "/"), func(t *testing.T) {
			h := newHarness(t)
			if err := h.router.Handle(context.Background(), updateFor(command)); err != nil {
				t.Fatalf("handle: %v", err)
			}
			if len(h.sender.texts) == 0 {
				t.Fatal("private command produced no response")
			}
		})
	}
	for _, chatType := range []string{"group", "supergroup"} {
		t.Run(chatType+"/help", func(t *testing.T) {
			h := newHarness(t)
			update := updateFor("/help")
			update.Message.Chat = Chat{ID: -42, Type: chatType}
			if err := h.router.Handle(context.Background(), update); err != nil {
				t.Fatalf("handle: %v", err)
			}
			if len(h.profiles.calls) != 0 || len(h.status.scopes) != 0 || len(h.status.regions) != 0 {
				t.Fatalf("help accessed profile or schedule state")
			}
			if len(h.sender.texts) != 1 || h.sender.texts[0] != helpText() {
				t.Fatalf("reply = %q, want generic help", h.sender.texts)
			}
		})
	}
}

func TestMenuMatchesTheSupportedCommandSetExactly(t *testing.T) {
	menu := Menu()
	want := []string{"start", "now", "day", "tomorrow", "profiles", "config", "all", "dnd", "silence", "help"}
	if len(menu) != len(want) {
		t.Fatalf("menu has %d commands, want %d", len(menu), len(want))
	}
	for i, name := range want {
		if menu[i].Command != name {
			t.Fatalf("menu[%d] = %q, want %q", i, menu[i].Command, name)
		}
		if strings.TrimSpace(menu[i].Description) == "" {
			t.Fatalf("menu[%d] has an empty description", i)
		}
	}
	for _, command := range menu {
		switch command.Command {
		case "admin", "broadcast", "export", "delete", "subscribe", "reload", "stats":
			t.Fatalf("administrative or unreleased command %q is exposed", command.Command)
		}
	}
}

func TestUnknownAndAdministrativeCommandsGetTheGenericHelpReply(t *testing.T) {
	h := newHarness(t)
	for _, text := range []string{"/admin", "/broadcast", "/export", "/subscribe", "/nonsense", "привіт"} {
		reply := h.send(t, text)
		if reply != unknownCommand {
			t.Fatalf("%q reply = %q, want the generic unknown-command message", text, reply)
		}
		if !strings.Contains(reply, "/help") {
			t.Fatalf("%q reply does not point to /help", text)
		}
	}
}

func TestNowRendersEveryScheduleState(t *testing.T) {
	current := &IntervalView{StartLocal: "14:00", EndLocal: "16:00", Certainty: model.CertaintyDefinite}
	next := &IntervalView{StartLocal: "18:00", EndLocal: "20:00", Certainty: model.CertaintyDefinite}
	possible := &IntervalView{StartLocal: "14:00", EndLocal: "16:00", Certainty: model.CertaintyPossible}
	cases := []struct {
		name     string
		view     NowView
		contains []string
		excludes []string
	}{
		{"current outage", NowView{Queue: "1.1", State: model.StateScheduled, Current: current, Source: "ranok"}, []string{"<b>🔴 Відключення за графіком</b>", "Черга <b>1.1</b>", "<b>до 16:00</b>"}, []string{"Джерело", "Ranok", "(Київ)", "наступне"}},
		{"no current with next", NowView{Queue: "1.1", State: model.StateScheduled, Next: next, Source: "ranok", PreviousDayCovered: true}, []string{"Немає даних"}, []string{"наступне", "🟢", "🔴", "🟡"}},
		{"no upcoming", NowView{Queue: "1.1", State: model.StateScheduled, PreviousDayCovered: true}, []string{"Немає даних"}, []string{"🟢"}},
		{"empty published day", NowView{Queue: "1.1", State: model.StateNoScheduledOutages, PreviousDayCovered: true}, []string{"<b>🟢 Відключень не заплановано</b>"}, []string{"невідомий"}},
		{"unpublished", NowView{Queue: "1.1", State: model.StateUnpublished}, []string{"Розклад на сьогодні ще не опубліковано"}, []string{"не заплановано"}},
		{"unknown stale", NowView{Queue: "1.1", State: model.StateUnknown, Stale: true}, []string{"невідомий", "застаріли"}, []string{"не заплановано"}},
		{"possible current", NowView{Queue: "1.1", State: model.StateScheduled, PossibleCurrent: possible}, []string{"<b>🟡 Можливе відключення за графіком</b>", "можливе відключення до 16:00"}, []string{"🔴 Відключення"}},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			h := newHarness(t)
			h.status.now = test.view
			reply := h.send(t, "/now")
			for _, want := range test.contains {
				if !strings.Contains(reply, want) {
					t.Fatalf("reply %q does not contain %q", reply, want)
				}
			}
			for _, forbidden := range test.excludes {
				if strings.Contains(reply, forbidden) {
					t.Fatalf("reply %q must not contain %q", reply, forbidden)
				}
			}
			if !strings.Contains(reply, "<b>Home</b>") {
				t.Fatalf("reply %q is missing the bold Home label", reply)
			}
			assertValidBotHTML(t, test.name, reply)
		})
	}
}

// TestNowRendersNamedProfilesInFixedOrderWithOwnScopes pins the named /now
// loop: one bold-labelled block per non-silenced profile in fixed Home, Work
// order, each block resolved from that profile's own scope.
func TestNowRendersNamedProfilesInFixedOrderWithOwnScopes(t *testing.T) {
	home := Scope{Region: "mykolaiv", Operator: "mykolaivoblenergo", Queue: "1.1"}
	work := Scope{Region: "dnipro", Operator: "dnem", Queue: "2.1"}
	h := newHarness(t)
	h.profiles.active = []ScheduleProfile{{Name: "home", Scope: home}, {Name: "work", Scope: work}}
	h.status.nowByScope = map[Scope]NowView{
		home: {Region: "mykolaiv", Queue: "1.1", State: model.StateNoScheduledOutages, PreviousDayCovered: true},
		work: {Queue: "2.1", State: model.StateScheduled, PreviousDayCovered: true,
			Next: &IntervalView{StartLocal: "18:00", EndLocal: "20:00", Certainty: model.CertaintyDefinite}},
	}
	reply := h.send(t, "/now")
	homeAt := strings.Index(reply, "<b>Home</b>")
	workAt := strings.Index(reply, "<b>Work</b>")
	if homeAt < 0 || workAt < 0 {
		t.Fatalf("reply %q lacks the bold Home or Work label", reply)
	}
	if homeAt > workAt {
		t.Fatalf("reply %q renders Work before Home", reply)
	}
	if !strings.Contains(reply, "\n\n<b>Work</b>") {
		t.Fatalf("reply %q does not separate the profile blocks with a blank line", reply)
	}
	if !strings.Contains(reply, "Черга <b>1.1</b>") || !strings.Contains(reply, "Черга <b>2.1</b>") {
		t.Fatalf("reply %q does not carry each profile's own queue", reply)
	}
	want := []Scope{home, work}
	if len(h.status.scopes) != len(want) {
		t.Fatalf("status lookups = %v, want %v", h.status.scopes, want)
	}
	for i := range want {
		if h.status.scopes[i] != want[i] {
			t.Fatalf("status lookups = %v, want %v", h.status.scopes, want)
		}
	}
	assertValidBotHTML(t, "named now", reply)
}

// TestNowOmitsSilencedProfilesWithoutLookingThemUp proves silence filtering:
// a silenced profile contributes no block, no label, and no schedule lookup.
func TestNowOmitsSilencedProfilesWithoutLookingThemUp(t *testing.T) {
	home := Scope{Region: "mykolaiv", Operator: "mykolaivoblenergo", Queue: "1.1"}
	work := Scope{Region: "dnipro", Operator: "dnem", Queue: "2.1"}
	family := Scope{Region: "dnipro", Operator: "dnem", Queue: "6.2"}
	h := newHarness(t)
	h.profiles.active = []ScheduleProfile{
		{Name: "home", Scope: home},
		{Name: "work", Scope: work, Silent: true},
		{Name: "family", Scope: family},
	}
	h.status.now = NowView{Queue: "6.2", State: model.StateNoScheduledOutages, PreviousDayCovered: true}
	reply := h.send(t, "/now")
	if strings.Contains(reply, "<b>Work</b>") || strings.Contains(reply, "2.1") {
		t.Fatalf("silenced Work leaked into %q", reply)
	}
	if !strings.Contains(reply, "<b>Home</b>") || !strings.Contains(reply, "<b>Family</b>") {
		t.Fatalf("reply %q is missing a non-silenced block", reply)
	}
	want := []Scope{home, family}
	if len(h.status.scopes) != len(want) {
		t.Fatalf("status lookups = %v, want %v", h.status.scopes, want)
	}
	for i := range want {
		if h.status.scopes[i] != want[i] {
			t.Fatalf("status lookups = %v, want %v", h.status.scopes, want)
		}
	}
}

// TestNowRendersOneLabelledBlockForAHomeOnlyMember keeps the migrated
// single-profile member on the named layout without inventing other slots.
func TestNowRendersOneLabelledBlockForAHomeOnlyMember(t *testing.T) {
	h := newHarness(t)
	h.status.now = NowView{Queue: "1.1", State: model.StateNoScheduledOutages, PreviousDayCovered: true}
	reply := h.send(t, "/now")
	if got := strings.Count(reply, "<b>Home</b>"); got != 1 {
		t.Fatalf("reply %q carries %d Home labels, want exactly 1", reply, got)
	}
	if strings.Contains(reply, "<b>Work</b>") || strings.Contains(reply, "<b>Family</b>") {
		t.Fatalf("reply %q invents a profile the member never configured", reply)
	}
	assertValidBotHTML(t, "home-only now", reply)
}

// TestNowWithoutConfiguredProfilesKeepsOnboardingSemantics pins the empty
// ActiveProfiles list: no label, no schedule lookup, and the unchanged
// onboarding or queue-setup answer instead of a placeholder block.
func TestNowWithoutConfiguredProfilesKeepsOnboardingSemantics(t *testing.T) {
	t.Run("member never started", func(t *testing.T) {
		h := newHarness(t)
		h.profiles.viewErr = apperr.ErrNotFound
		reply := h.send(t, "/now")
		if reply != "Спочатку надішліть /start, щоб створити профіль." {
			t.Fatalf("reply = %q, want the /start prompt", reply)
		}
		if len(h.status.scopes) != 0 {
			t.Fatalf("status lookups = %v, want none", h.status.scopes)
		}
		if strings.Contains(reply, "<b>Home</b>") {
			t.Fatalf("reply %q labels a profile that does not exist", reply)
		}
	})
	t.Run("started but unconfigured", func(t *testing.T) {
		h := newHarness(t)
		h.profiles.view = ProfileView{Step: "new"}
		reply := h.send(t, "/now")
		if !strings.Contains(reply, "виберіть чергу") {
			t.Fatalf("reply = %q, want the queue setup instruction", reply)
		}
		if len(h.status.scopes) != 0 {
			t.Fatalf("status lookups = %v, want none", h.status.scopes)
		}
		if strings.Contains(reply, "<b>Home</b>") {
			t.Fatalf("reply %q labels a profile that does not exist", reply)
		}
	})
}

// TestNowAnswersTheExactAllSilencedReplyWithoutALookup pins the exact
// all-silenced answer for /now before any schedule lookup.
func TestNowAnswersTheExactAllSilencedReplyWithoutALookup(t *testing.T) {
	h := newHarness(t)
	h.profiles.active = []ScheduleProfile{{
		Name: "home", Scope: Scope{Region: "mykolaiv", Operator: "mykolaivoblenergo", Queue: "1.1"}, Silent: true,
	}}
	reply := h.send(t, "/now")
	const want = "Усі профілі вимкнено. Увімкніть потрібний профіль через /silence."
	if reply != want {
		t.Fatalf("reply = %q, want exactly %q", reply, want)
	}
	if len(h.status.scopes) != 0 {
		t.Fatalf("status lookups = %v, want none", h.status.scopes)
	}
}

// TestDayRendersNamedProfilesInFixedOrderWithOwnScopes pins the named /day
// loop: one bold-labelled block per non-silenced profile in fixed order, each
// block resolved from that profile's own scope with sequential lookups.
func TestDayRendersNamedProfilesInFixedOrderWithOwnScopes(t *testing.T) {
	home := Scope{Region: "mykolaiv", Operator: "mykolaivoblenergo", Queue: "1.1"}
	work := Scope{Region: "dnipro", Operator: "dnem", Queue: "2.1"}
	h := newHarness(t)
	h.profiles.active = []ScheduleProfile{{Name: "home", Scope: home}, {Name: "work", Scope: work}}
	h.status.dayByScope = map[Scope]DayView{
		home: {Queue: "1.1", Label: "2026-11-21", State: model.StateNoScheduledOutages},
		work: {Queue: "2.1", Label: "2026-11-21", State: model.StateUnpublished},
	}
	reply := h.send(t, "/day")
	homeAt := strings.Index(reply, "<b>Home</b>")
	workAt := strings.Index(reply, "<b>Work</b>")
	if homeAt < 0 || workAt <= homeAt {
		t.Fatalf("/day reply %q does not keep the labelled Home before Work blocks", reply)
	}
	homeBlock, workBlock := reply[homeAt:workAt], reply[workAt:]
	if !strings.Contains(homeBlock, "Черга <b>1.1</b>") {
		t.Fatalf("home block %q does not carry the home queue", homeBlock)
	}
	if !strings.Contains(workBlock, "ще не опубліковано") {
		t.Fatalf("work block %q lacks its own unavailable state", workBlock)
	}
	if strings.Contains(homeBlock, "Черга <b>2.1</b>") || strings.Contains(workBlock, "Черга <b>1.1</b>") {
		t.Fatalf("profile blocks leak another profile's scope: %q", reply)
	}
	want := []Scope{home, work}
	if len(h.status.scopes) != len(want) {
		t.Fatalf("status lookups = %v, want %v", h.status.scopes, want)
	}
	for i := range want {
		if h.status.scopes[i] != want[i] {
			t.Fatalf("status lookups = %v, want %v", h.status.scopes, want)
		}
	}
	assertValidBotHTML(t, "named day", reply)
}

// TestTomorrowRendersNamedProfilesInFixedOrderWithOwnScopes pins /tomorrow
// onto the same named loop with each profile's own dated layout.
func TestTomorrowRendersNamedProfilesInFixedOrderWithOwnScopes(t *testing.T) {
	home := Scope{Region: "mykolaiv", Operator: "mykolaivoblenergo", Queue: "1.1"}
	work := Scope{Region: "dnipro", Operator: "dnem", Queue: "2.1"}
	h := newHarness(t)
	h.profiles.active = []ScheduleProfile{{Name: "home", Scope: home}, {Name: "work", Scope: work}}
	h.status.tomorrowByScope = map[Scope]DayView{
		home: {Queue: "1.1", Label: "2026-11-22", State: model.StateNoScheduledOutages},
		work: {Queue: "2.1", Label: "2026-11-22", State: model.StateNoScheduledOutages},
	}
	reply := h.send(t, "/tomorrow")
	homeAt := strings.Index(reply, "<b>Home</b>")
	workAt := strings.Index(reply, "<b>Work</b>")
	if homeAt < 0 || workAt <= homeAt {
		t.Fatalf("/tomorrow reply %q does not keep the labelled Home before Work blocks", reply)
	}
	homeBlock, workBlock := reply[homeAt:workAt], reply[workAt:]
	if !strings.Contains(homeBlock, "Черга <b>1.1</b>") || !strings.Contains(workBlock, "Черга <b>2.1</b>") {
		t.Fatalf("blocks %q do not carry their own queue", reply)
	}
	if !strings.Contains(homeBlock, "розклад на завтра") || !strings.Contains(workBlock, "розклад на завтра") {
		t.Fatalf("blocks %q do not use the dated tomorrow layout", reply)
	}
	want := []Scope{home, work}
	if len(h.status.scopes) != len(want) {
		t.Fatalf("status lookups = %v, want %v", h.status.scopes, want)
	}
	for i := range want {
		if h.status.scopes[i] != want[i] {
			t.Fatalf("status lookups = %v, want %v", h.status.scopes, want)
		}
	}
	assertValidBotHTML(t, "named tomorrow", reply)
}

// TestDayCommandsOmitSilencedProfilesWithoutLookingThemUp proves silence
// filtering on both day commands: a silenced profile contributes no block,
// no label, and no schedule lookup, while the rest keep their fixed order.
func TestDayCommandsOmitSilencedProfilesWithoutLookingThemUp(t *testing.T) {
	home := Scope{Region: "mykolaiv", Operator: "mykolaivoblenergo", Queue: "1.1"}
	work := Scope{Region: "dnipro", Operator: "dnem", Queue: "2.1"}
	family := Scope{Region: "dnipro", Operator: "dnem", Queue: "6.2"}
	for _, command := range []string{"/day", "/tomorrow"} {
		t.Run(command, func(t *testing.T) {
			h := newHarness(t)
			h.profiles.active = []ScheduleProfile{
				{Name: "home", Scope: home},
				{Name: "work", Scope: work, Silent: true},
				{Name: "family", Scope: family},
			}
			views := map[Scope]DayView{
				home:   {Queue: "1.1", Label: "2026-11-21", State: model.StateNoScheduledOutages},
				family: {Queue: "6.2", Label: "2026-11-21", State: model.StateNoScheduledOutages},
			}
			h.status.dayByScope = views
			h.status.tomorrowByScope = views
			reply := h.send(t, command)
			homeAt := strings.Index(reply, "<b>Home</b>")
			familyAt := strings.Index(reply, "<b>Family</b>")
			if homeAt < 0 || familyAt <= homeAt {
				t.Fatalf("%s reply %q is not labelled Home then Family", command, reply)
			}
			if strings.Contains(reply, "<b>Work</b>") || strings.Contains(reply, "Черга <b>2.1</b>") {
				t.Fatalf("%s reply %q renders the silenced Work profile", command, reply)
			}
			want := []Scope{home, family}
			if len(h.status.scopes) != len(want) {
				t.Fatalf("status lookups = %v, want %v", h.status.scopes, want)
			}
			for i := range want {
				if h.status.scopes[i] != want[i] {
					t.Fatalf("status lookups = %v, want %v", h.status.scopes, want)
				}
			}
		})
	}
}

// TestDayCommandsRenderOneLabelledBlockForAHomeOnlyMember keeps the migrated
// single-profile member on the named layout without inventing other slots.
func TestDayCommandsRenderOneLabelledBlockForAHomeOnlyMember(t *testing.T) {
	for _, command := range []string{"/day", "/tomorrow"} {
		t.Run(command, func(t *testing.T) {
			h := newHarness(t)
			h.status.day = DayView{Queue: "1.1", Label: "2026-11-21", State: model.StateNoScheduledOutages}
			h.status.tomorrow = DayView{Queue: "1.1", Label: "2026-11-22", State: model.StateNoScheduledOutages}
			parts := h.sendAll(t, command)
			if len(parts) != 1 {
				t.Fatalf("%s sent %d messages, want 1: %q", command, len(parts), parts)
			}
			if got := strings.Count(parts[0], "<b>Home</b>"); got != 1 {
				t.Fatalf("%s reply %q carries %d Home labels, want exactly 1", command, parts[0], got)
			}
			if strings.Contains(parts[0], "<b>Work</b>") || strings.Contains(parts[0], "<b>Family</b>") {
				t.Fatalf("%s reply %q invents a profile the member never configured", command, parts[0])
			}
			assertValidBotHTML(t, command, parts[0])
		})
	}
}

// TestDayCommandsWithoutConfiguredProfilesKeepsOnboardingSemantics pins the
// empty ActiveProfiles list: no label, no schedule lookup, and the unchanged
// onboarding or queue-setup answer instead of a placeholder block.
func TestDayCommandsWithoutConfiguredProfilesKeepsOnboardingSemantics(t *testing.T) {
	for _, command := range []string{"/day", "/tomorrow"} {
		t.Run(command+" never started", func(t *testing.T) {
			h := newHarness(t)
			h.profiles.viewErr = apperr.ErrNotFound
			parts := h.sendAll(t, command)
			if len(parts) != 1 || parts[0] != "Спочатку надішліть /start, щоб створити профіль." {
				t.Fatalf("%s reply = %q, want the /start prompt", command, parts)
			}
			if len(h.status.scopes) != 0 {
				t.Fatalf("status lookups = %v, want none", h.status.scopes)
			}
			if strings.Contains(strings.Join(parts, "\n"), "<b>Home</b>") {
				t.Fatalf("%s reply %q labels a profile that does not exist", command, parts)
			}
		})
		t.Run(command+" started but unconfigured", func(t *testing.T) {
			h := newHarness(t)
			h.profiles.view = ProfileView{Step: "new"}
			parts := h.sendAll(t, command)
			if len(parts) != 1 || !strings.Contains(parts[0], "виберіть чергу") {
				t.Fatalf("%s reply = %q, want the queue setup instruction", command, parts)
			}
			if len(h.status.scopes) != 0 {
				t.Fatalf("status lookups = %v, want none", h.status.scopes)
			}
			if strings.Contains(strings.Join(parts, "\n"), "<b>Home</b>") {
				t.Fatalf("%s reply %q labels a profile that does not exist", command, parts)
			}
		})
	}
}

// TestDayCommandsAnswerTheExactAllSilencedReplyWithoutALookup pins the exact
// all-silenced answer for both day commands before any schedule lookup.
func TestDayCommandsAnswerTheExactAllSilencedReplyWithoutALookup(t *testing.T) {
	const want = "Усі профілі вимкнено. Увімкніть потрібний профіль через /silence."
	for _, command := range []string{"/day", "/tomorrow"} {
		t.Run(command, func(t *testing.T) {
			h := newHarness(t)
			h.profiles.active = []ScheduleProfile{{
				Name: "home", Scope: Scope{Region: "mykolaiv", Operator: "mykolaivoblenergo", Queue: "1.1"}, Silent: true,
			}}
			parts := h.sendAll(t, command)
			if len(parts) != 1 || parts[0] != want {
				t.Fatalf("%s reply = %q, want exactly %q", command, parts, want)
			}
			if len(h.status.scopes) != 0 {
				t.Fatalf("status lookups = %v, want none", h.status.scopes)
			}
		})
	}
}

// TestAllSilencedReplyCoversAllCommandsWithoutLookups pins the exact
// all-silenced answer across /now, /day, /tomorrow, and /all: it is returned
// only when at least one active profile exists and every one is silenced, it
// precedes every schedule and region lookup, the view gate still answers
// first, and an empty profile list keeps the single-profile behaviour.
func TestAllSilencedReplyCoversAllCommandsWithoutLookups(t *testing.T) {
	const want = "Усі профілі вимкнено. Увімкніть потрібний профіль через /silence."
	commands := []string{"/now", "/day", "/tomorrow", "/all"}

	t.Run("every profile silenced", func(t *testing.T) {
		for _, command := range commands {
			t.Run(command, func(t *testing.T) {
				h := newHarness(t)
				h.profiles.active = []ScheduleProfile{
					{Name: "home", Scope: Scope{Region: "mykolaiv", Operator: "mykolaivoblenergo", Queue: "1.1"}, Silent: true},
					{Name: "work", Scope: Scope{Region: "dnipro", Operator: "dnem", Queue: "2.1"}, Silent: true},
				}
				parts := h.sendAll(t, command)
				if len(parts) != 1 || parts[0] != want {
					t.Fatalf("%s reply = %q, want exactly %q", command, parts, want)
				}
				if len(h.status.scopes) != 0 {
					t.Fatalf("%s schedule lookups = %v, want none", command, h.status.scopes)
				}
				if len(h.status.regions) != 0 {
					t.Fatalf("%s region lookups = %v, want none", command, h.status.regions)
				}
			})
		}
	})

	t.Run("empty profile list keeps single-profile behaviour", func(t *testing.T) {
		for _, command := range commands {
			t.Run(command, func(t *testing.T) {
				h := newHarness(t)
				h.profiles.active = []ScheduleProfile{}
				h.status.day = DayView{Queue: "1.1", Label: "2026-11-21", State: model.StateNoScheduledOutages}
				h.status.tomorrow = DayView{Queue: "1.1", Label: "2026-11-22", State: model.StateNoScheduledOutages}
				h.status.region = RegionSummary{Region: "mykolaiv", Label: "2026-11-21"}
				parts := h.sendAll(t, command)
				if len(parts) != 1 || parts[0] == want {
					t.Fatalf("%s reply = %q, want the single-profile answer instead of the all-silenced text", command, parts)
				}
				if command == "/all" {
					if len(h.status.regions) != 1 {
						t.Fatalf("/all region lookups = %v, want the single-region lookup", h.status.regions)
					}
					return
				}
				if len(h.status.scopes) != 1 {
					t.Fatalf("%s schedule lookups = %v, want the single-profile lookup", command, h.status.scopes)
				}
			})
		}
	})

	t.Run("view gate answers before the all-silenced check", func(t *testing.T) {
		for _, command := range commands {
			t.Run(command, func(t *testing.T) {
				h := newHarness(t)
				h.profiles.viewErr = apperr.ErrNotFound
				h.profiles.active = []ScheduleProfile{{
					Name: "home", Scope: Scope{Region: "mykolaiv", Operator: "mykolaivoblenergo", Queue: "1.1"}, Silent: true,
				}}
				parts := h.sendAll(t, command)
				if len(parts) != 1 || parts[0] != "Спочатку надішліть /start, щоб створити профіль." {
					t.Fatalf("%s reply = %q, want the /start prompt from the view gate", command, parts)
				}
				if len(h.status.scopes) != 0 || len(h.status.regions) != 0 {
					t.Fatalf("%s lookups = %v scopes, %v regions, want none", command, h.status.scopes, h.status.regions)
				}
			})
		}
	})
}

// TestAllRendersNamedProfilesInFixedOrderWithOwnRegions pins the named /all
// loop: one labelled region overview per non-silenced profile in fixed order,
// each resolved from that profile's own region, blocks separated by a blank
// line, and no scope leakage between the blocks.
func TestAllRendersNamedProfilesInFixedOrderWithOwnRegions(t *testing.T) {
	h := newHarness(t)
	h.profiles.active = []ScheduleProfile{
		{Name: "home", Scope: Scope{Region: "mykolaiv", Operator: "mykolaivoblenergo", Queue: "1.1"}},
		{Name: "work", Scope: Scope{Region: "dnipro", Operator: "dnem", Queue: "2.1"}},
	}
	h.status.regionByID = map[model.RegionID]RegionSummary{
		"mykolaiv": {
			Region: "mykolaiv", RegionName: "Миколаївщина", Label: "2026-11-21",
			Groups: []OperatorGroup{{Operator: "mykolaivoblenergo", OperatorName: "Миколаївобленерго",
				Queues: []NowView{{Queue: "1.1", State: model.StateNoScheduledOutages}}}},
		},
		"dnipro": {
			Region: "dnipro", RegionName: "Дніпропетровська область", Label: "2026-11-21",
			Groups: []OperatorGroup{{Operator: "dnem", OperatorName: "ДнЕМ (ДТЕК)",
				Queues: []NowView{{Queue: "2.1", State: model.StateNoScheduledOutages}}}},
		},
	}
	reply := h.send(t, "/all")
	homeAt := strings.Index(reply, "<b>Home</b>")
	workAt := strings.Index(reply, "<b>Work</b>")
	if homeAt < 0 || workAt < 0 {
		t.Fatalf("reply %q lacks the bold Home or Work label", reply)
	}
	if homeAt > workAt {
		t.Fatalf("reply %q renders Work before Home", reply)
	}
	if !strings.Contains(reply, "\n\n<b>Work</b>") {
		t.Fatalf("reply %q does not separate the profile blocks with a blank line", reply)
	}
	homeBlock, workBlock := reply[homeAt:workAt], reply[workAt:]
	for _, want := range []string{"Миколаївщина · 21.11.2026", "Черга <b>1.1</b>"} {
		if !strings.Contains(homeBlock, want) {
			t.Fatalf("home block %q does not contain %q", homeBlock, want)
		}
	}
	for _, want := range []string{"Дніпропетровська область · 21.11.2026", "Черга <b>2.1</b>"} {
		if !strings.Contains(workBlock, want) {
			t.Fatalf("work block %q does not contain %q", workBlock, want)
		}
	}
	if strings.Contains(homeBlock, "Дніпропетровська") || strings.Contains(homeBlock, "Черга <b>2.1</b>") {
		t.Fatalf("home block %q carries the work region", homeBlock)
	}
	if strings.Contains(workBlock, "Миколаївщина") || strings.Contains(workBlock, "Черга <b>1.1</b>") {
		t.Fatalf("work block %q carries the home region", workBlock)
	}
	want := []model.RegionID{"mykolaiv", "dnipro"}
	if len(h.status.regions) != len(want) {
		t.Fatalf("region lookups = %v, want %v", h.status.regions, want)
	}
	for i := range want {
		if h.status.regions[i] != want[i] {
			t.Fatalf("region lookups = %v, want %v", h.status.regions, want)
		}
	}
	assertValidBotHTML(t, "named all", reply)
}

// TestAllOmitsSilencedProfilesWithoutRegionLookups proves silence filtering on
// /all: a silenced profile contributes no block, no label, and no region
// lookup, while the rest keep their fixed order.
func TestAllOmitsSilencedProfilesWithoutRegionLookups(t *testing.T) {
	h := newHarness(t)
	h.profiles.active = []ScheduleProfile{
		{Name: "home", Scope: Scope{Region: "mykolaiv", Operator: "mykolaivoblenergo", Queue: "1.1"}},
		{Name: "work", Scope: Scope{Region: "dnipro", Operator: "dnem", Queue: "2.1"}, Silent: true},
		{Name: "family", Scope: Scope{Region: "odesa", Operator: "odesaoblenergo", Queue: "6.2"}},
	}
	h.status.regionByID = map[model.RegionID]RegionSummary{
		"mykolaiv": {
			Region: "mykolaiv", RegionName: "Миколаївщина", Label: "2026-11-21",
			Groups: []OperatorGroup{{Operator: "mykolaivoblenergo", OperatorName: "Миколаївобленерго",
				Queues: []NowView{{Queue: "1.1", State: model.StateNoScheduledOutages}}}},
		},
		"odesa": {
			Region: "odesa", RegionName: "Одеська область", Label: "2026-11-21",
			Groups: []OperatorGroup{{Operator: "odesaoblenergo", OperatorName: "ОДЕСАОБЛЕНЕРГО",
				Queues: []NowView{{Queue: "6.2", State: model.StateNoScheduledOutages}}}},
		},
	}
	reply := h.send(t, "/all")
	homeAt := strings.Index(reply, "<b>Home</b>")
	familyAt := strings.Index(reply, "<b>Family</b>")
	if homeAt < 0 || familyAt < 0 {
		t.Fatalf("reply %q lacks the bold Home or Family label", reply)
	}
	if homeAt > familyAt {
		t.Fatalf("reply %q renders Family before Home", reply)
	}
	if strings.Contains(reply, "<b>Work</b>") || strings.Contains(reply, "Дніпропетровська") {
		t.Fatalf("silenced Work leaked into %q", reply)
	}
	want := []model.RegionID{"mykolaiv", "odesa"}
	if len(h.status.regions) != len(want) {
		t.Fatalf("region lookups = %v, want %v", h.status.regions, want)
	}
	for i := range want {
		if h.status.regions[i] != want[i] {
			t.Fatalf("region lookups = %v, want %v", h.status.regions, want)
		}
	}
	assertValidBotHTML(t, "silenced all", reply)
}

// TestAllMissingRegionGuidanceIsPerProfile pins the per-profile missing-region
// boundary: only the profile without a region shows the existing /profiles
// guidance, the configured profile still renders its own overview, and no
// other region is substituted or looked up for the missing one.
func TestAllMissingRegionGuidanceIsPerProfile(t *testing.T) {
	h := newHarness(t)
	h.profiles.active = []ScheduleProfile{
		{Name: "home", Scope: Scope{}},
		{Name: "work", Scope: Scope{Region: "dnipro", Operator: "dnem", Queue: "2.1"}},
	}
	h.status.regionByID = map[model.RegionID]RegionSummary{
		"dnipro": {
			Region: "dnipro", RegionName: "Дніпропетровська область", Label: "2026-11-21",
			Groups: []OperatorGroup{{Operator: "dnem", OperatorName: "ДнЕМ (ДТЕК)",
				Queues: []NowView{{Queue: "2.1", State: model.StateNoScheduledOutages}}}},
		},
	}
	reply := h.send(t, "/all")
	homeAt := strings.Index(reply, "<b>Home</b>")
	workAt := strings.Index(reply, "<b>Work</b>")
	if homeAt < 0 || workAt < 0 {
		t.Fatalf("reply %q lacks the bold Home or Work label", reply)
	}
	if homeAt > workAt {
		t.Fatalf("reply %q renders Work before Home", reply)
	}
	homeBlock, workBlock := reply[homeAt:workAt], reply[workAt:]
	for _, want := range []string{"виберіть регіон", "/profiles"} {
		if !strings.Contains(homeBlock, want) {
			t.Fatalf("home block %q does not contain %q", homeBlock, want)
		}
	}
	if strings.Contains(homeBlock, "/config") {
		t.Fatalf("home block %q directs the member to /config", homeBlock)
	}
	if strings.Contains(homeBlock, "Дніпропетровська") {
		t.Fatalf("home block %q substitutes another region's overview", homeBlock)
	}
	for _, want := range []string{"Дніпропетровська область · 21.11.2026", "Черга <b>2.1</b>"} {
		if !strings.Contains(workBlock, want) {
			t.Fatalf("work block %q does not contain %q", workBlock, want)
		}
	}
	if len(h.status.regions) != 1 || h.status.regions[0] != "dnipro" {
		t.Fatalf("region lookups = %v, want only the configured region", h.status.regions)
	}
	assertValidBotHTML(t, "per-profile missing region", reply)
}

func TestScheduleCommandsRequireASelectedQueue(t *testing.T) {
	h := newHarness(t)
	h.profiles.view.Region = "mykolaiv"
	h.profiles.view.Queue = ""
	for _, command := range []string{"/now", "/day", "/tomorrow"} {
		if reply := h.send(t, command); !strings.Contains(reply, "виберіть чергу") {
			t.Fatalf("%s reply = %q, want a queue setup instruction", command, reply)
		}
	}
	h.profiles.view.Region = ""
	if reply := h.send(t, "/all"); !strings.Contains(reply, "виберіть регіон") {
		t.Fatalf("/all without a region reply = %q", reply)
	}
	h.profiles.view.Region = "dnipro"
	h.status.region = RegionSummary{Region: "dnipro", Label: "17.11.2026", Source: "ranok", Groups: []OperatorGroup{{Operator: "dnem", Queues: []NowView{{Queue: "1.1", State: model.StateNoScheduledOutages}}}}}
	if reply := h.send(t, "/all"); !strings.Contains(reply, "Черга <b>1.1</b>") {
		t.Fatalf("/all with only a region reply = %q", reply)
	}
}

func TestAllGroupsQueuesByOperatorAndKeepsUnpublishedQueues(t *testing.T) {
	h := newHarness(t)
	h.status.region = RegionSummary{
		Region: "dnipro", RegionName: "Дніпропетровська область", Label: "2026-11-21", Source: "ranok",
		FetchedAt: time.Date(2026, 11, 21, 12, 20, 0, 0, time.UTC),
		Groups: []OperatorGroup{
			{Operator: "dnem", OperatorName: "ДнЕМ (ДТЕК)", Queues: []NowView{
				{Queue: "1.1", State: model.StateScheduled, Next: &IntervalView{StartLocal: "14:00", EndLocal: "16:00", Certainty: model.CertaintyDefinite}},
				{Queue: "1.2", State: model.StateUnpublished},
				{Queue: "1.3", State: model.StateUnknown},
			}},
			{Operator: "tsek", OperatorName: "ЦЕК", Queues: []NowView{{Queue: "2.1", State: model.StateNoScheduledOutages}}},
		},
	}
	reply := h.send(t, "/all")
	for _, want := range []string{
		"<b>Дніпропетровська область · 21.11.2026</b>",
		"<b>ДнЕМ (ДТЕК)</b>",
		"<b>ЦЕК</b>",
		"Черга <b>1.1</b> — 🟢 · наступне: 🔴 14:00–16:00",
		"Черга <b>1.2</b> — розклад не опубліковано",
		"Черга <b>1.3</b> — стан невідомий",
		"Черга <b>2.1</b> — 🟢",
		"\n\nОновлено: 14:20",
	} {
		if !strings.Contains(reply, want) {
			t.Fatalf("reply %q does not contain %q", reply, want)
		}
	}
	for _, forbidden := range []string{"Зараз відключення", "Зараз і до кінця дня", "(Київ)", "потужн", "кВт", "dnipro", "dnem", "tsek"} {
		if strings.Contains(reply, forbidden) {
			t.Fatalf("/all reply %q contains %q", reply, forbidden)
		}
	}
	h.status.region.Groups = h.status.region.Groups[:1]
	if reply := h.send(t, "/all"); strings.Contains(reply, "<b>ДнЕМ (ДТЕК)</b>") {
		t.Fatalf("single-operator reply %q must not print an operator header", reply)
	}
}

func TestDayAndTomorrowRenderPositionsAndUnpublishedStates(t *testing.T) {
	h := newHarness(t)
	h.status.day = DayView{
		Queue: "1.1", Label: "2026-11-21", State: model.StateScheduled, Source: "ranok",
		Segments: []DaySegment{
			{Kind: DaySegmentOutage, StartLocal: "08:00", EndLocal: "10:00", Certainty: model.CertaintyDefinite, Position: PositionPast},
			{Kind: DaySegmentOutage, StartLocal: "14:00", EndLocal: "16:00", Certainty: model.CertaintyDefinite, Position: PositionCurrent},
			{Kind: DaySegmentOutage, StartLocal: "18:00", EndLocal: "20:00", Certainty: model.CertaintyPossible, Position: PositionUpcoming},
		},
	}
	reply := h.send(t, "/day")
	for _, want := range []string{"Черга <b>1.1</b> розклад на сьогодні (2026-11-21)", "• 🔴 − 08:00–10:00", "• 🔴 • <b>14:00–16:00</b>", "• 🟡 <b>+</b> 18:00–20:00"} {
		if !strings.Contains(reply, want) {
			t.Fatalf("day reply %q does not contain %q", reply, want)
		}
	}
	if strings.Contains(reply, dayLegend) {
		t.Fatalf("day reply repeats the color legend:\n%s", reply)
	}
	h.status.day = DayView{Queue: "1.1", Label: "2026-11-21", State: model.StateNoScheduledOutages}
	if reply := h.send(t, "/day"); !strings.Contains(reply, "відключень не заплановано") || strings.Contains(reply, dayLegend) {
		t.Fatalf("empty published day reply = %q", reply)
	}
	h.status.tomorrow = DayView{Queue: "1.1", Label: "2026-11-22", State: model.StateUnpublished}
	reply = h.send(t, "/tomorrow")
	if !strings.Contains(reply, "ще не опубліковано") || strings.Contains(reply, "не заплановано") {
		t.Fatalf("unpublished tomorrow reply = %q", reply)
	}
}

// TestDayAndTomorrowSplitOversizedTimelinesIntoOrderedMessages proves the
// multi-reply dispatch path sends every ordered day part. Oversized /now and
// /all replies share the path; see profile_split_test.go.
func TestDayAndTomorrowSplitOversizedTimelinesIntoOrderedMessages(t *testing.T) {
	fetchedAt := time.Date(2026, 11, 21, 12, 20, 0, 0, time.UTC)
	h := newHarness(t)
	h.status.day = DayView{
		Queue: "1.1", Label: "2026-11-21", State: model.StateScheduled,
		FetchedAt: fetchedAt, Segments: dayCycleSegments(200),
	}
	parts := h.sendAll(t, "/day")
	if len(parts) < 2 {
		t.Fatalf("/day sent %d messages, want an ordered split", len(parts))
	}
	header := "Черга <b>1.1</b> розклад на сьогодні (2026-11-21):"
	prefix := "<b>Home</b>\n" + header + "\n"
	bullets := 0
	for i, part := range parts {
		if units := testUTF16CodeUnits(part); units > maxMessageUTF16Units {
			t.Fatalf("/day part %d has %d UTF-16 units, above %d", i, units, maxMessageUTF16Units)
		}
		if !strings.HasPrefix(part, prefix) {
			t.Fatalf("/day part %d does not repeat the profile label and dated header:\n%s", i, part)
		}
		if strings.Contains(part, dayLegend) {
			t.Fatalf("/day part %d repeats the color legend:\n%s", i, part)
		}
		if strings.Contains(part, "Оновлено:") != (i == len(parts)-1) {
			t.Fatalf("/day part %d freshness placement is wrong:\n%s", i, part)
		}
		bullets += strings.Count(part, "\n• ")
	}
	if bullets != 200 {
		t.Fatalf("/day messages carry %d bullets, want 200", bullets)
	}

	h.status.tomorrow = DayView{
		Queue: "1.1", Label: "2026-11-22", State: model.StateScheduled,
		FetchedAt: fetchedAt, Segments: dayCycleSegments(200),
	}
	parts = h.sendAll(t, "/tomorrow")
	if len(parts) < 2 {
		t.Fatalf("/tomorrow sent %d messages, want an ordered split", len(parts))
	}
	tomorrowHeader := "Черга <b>1.1</b> розклад на завтра (2026-11-22):"
	tomorrowPrefix := "<b>Home</b>\n" + tomorrowHeader + "\n"
	for i, part := range parts {
		if !strings.HasPrefix(part, tomorrowPrefix) {
			t.Fatalf("/tomorrow part %d does not repeat the profile label and dated header:\n%s", i, part)
		}
	}

	for _, command := range []string{"/start", "/help", "/now", "/all", "/config", "/dnd", "/silence"} {
		if got := h.sendAll(t, command); len(got) != 1 {
			t.Fatalf("%s sent %d messages, want 1", command, len(got))
		}
	}
}

func TestPauseIsUnknownAndSilenceRejectsArguments(t *testing.T) {
	h := newHarness(t)
	if reply := h.send(t, "/pause 2 год"); reply != unknownCommand {
		t.Fatalf("/pause reply = %q, want the unknown-command reply", reply)
	}
	for _, text := range []string{"/silence 2 год", "/silence вимкнути", "/silence home:off"} {
		if reply := h.send(t, text); reply != unknownCommand {
			t.Fatalf("%q reply = %q, want the unknown-command reply", text, reply)
		}
	}
	if h.profiles.quietCalls != 0 {
		t.Fatal("pause or silence argument touched profile state")
	}
}

func TestQuietHoursAndSilenceStatusStayIndependent(t *testing.T) {
	h := newHarness(t)
	reply := h.send(t, "/dnd 23:00-07:00")
	if !strings.Contains(reply, "23:00–07:00") || !strings.Contains(reply, "Тиша не змінена") {
		t.Fatalf("dnd reply = %q", reply)
	}
	if h.profiles.lastWindow == nil || h.profiles.lastWindow.StartMinute != 23*60 || h.profiles.lastWindow.EndMinute != 7*60 {
		t.Fatalf("quiet window = %+v", h.profiles.lastWindow)
	}
	if h.profiles.quietCalls != 1 {
		t.Fatalf("quiet calls = %d, want one", h.profiles.quietCalls)
	}
	h.profiles.view.Paused = true
	reply = h.send(t, "/silence")
	if !strings.Contains(reply, "Сповіщення вимкнено") {
		t.Fatalf("silence status reply = %q", reply)
	}
	if h.profiles.view.QuietHours == nil {
		t.Fatal("silence status changed quiet hours")
	}
	reply = h.send(t, "/dnd")
	if !strings.Contains(reply, "23:00–07:00") {
		t.Fatalf("dnd show reply = %q", reply)
	}
	if reply := h.send(t, "/dnd вимк"); !strings.Contains(reply, "вимкнено") || h.profiles.lastWindow != nil {
		t.Fatalf("dnd clear reply = %q, window = %+v", reply, h.profiles.lastWindow)
	}
}

func TestSilenceStatusSurvivesQuietHoursChanges(t *testing.T) {
	h := newHarness(t)
	h.profiles.view.Paused = true
	reply := h.send(t, "/silence")
	if !strings.Contains(reply, "Сповіщення вимкнено") {
		t.Fatalf("silence status reply = %q", reply)
	}
	if h.profiles.quietCalls != 0 {
		t.Fatalf("silence status changed quiet hours: quiet calls = %d", h.profiles.quietCalls)
	}
	reply = h.send(t, "/dnd 23:00-07:00")
	if !strings.Contains(reply, "Тиша не змінена") {
		t.Fatalf("dnd reply = %q", reply)
	}
	if !h.profiles.view.Paused {
		t.Fatal("setting quiet hours changed the silence state")
	}
	if h.profiles.quietCalls != 1 {
		t.Fatalf("quiet calls = %d, want one", h.profiles.quietCalls)
	}
	reply = h.send(t, "/dnd вимк")
	if !strings.Contains(reply, "вимкнено") {
		t.Fatalf("dnd clear reply = %q", reply)
	}
	if !h.profiles.view.Paused {
		t.Fatal("clearing quiet hours changed the silence state")
	}
	reply = h.send(t, "/silence")
	if !strings.Contains(reply, "Сповіщення вимкнено") {
		t.Fatalf("silence status after quiet changes = %q", reply)
	}
}

func TestUserErrorsAreUkrainianAndTechnicalDetailsAreLoggedOnce(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want string
	}{
		{"source", apperr.WrapSource("ranok", "mykolaiv", "fetch", errors.New("upstream 502 token=abcdef")), "недоступні"},
		{"validation", apperr.WrapValidation("queue", errors.New("unmapped internal-id-987")), "перевірте вибране значення"},
		{"rate limit", apperr.ErrRateLimited, "Забагато запитів"},
		// A profile-level unclassified failure is a schedule answer, so it
		// renders the explicit unavailable copy instead of the member-level
		// generic command-failure copy.
		{"internal profile lookup", errors.New("sqlite: constraint failed at internal_table"), "Дані розкладу зараз недоступні"},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			h := newHarness(t)
			h.status.nowErr = test.err
			reply := h.send(t, "/now")
			if !strings.Contains(reply, test.want) {
				t.Fatalf("reply = %q, want %q", reply, test.want)
			}
			for _, forbidden := range []string{"token", "abcdef", "internal-id-987", "internal_table", "goroutine", "ranok:", "queue?"} {
				if strings.Contains(reply, forbidden) {
					t.Fatalf("reply leaks %q: %q", forbidden, reply)
				}
			}
			if _, lines := profileFailureLog(t, h.logs.String()); lines != 1 {
				t.Fatalf("logged %d profile failures, want 1: %s", lines, h.logs.String())
			}
		})
	}
}

// TestRouterRendersCanonicalPrivacyNoticeOncePerReply proves every entry point
// that shows the transparency notice renders exactly the approved copy, and
// that the notice names every stored field plus the deletion route.
func TestRouterRendersCanonicalPrivacyNoticeOncePerReply(t *testing.T) {
	notice := privacy.NoticeText()
	required := []string{
		"Навіщо цей бот",
		"графіків",
		"не вимірює фактичне",
		"не підтверджує відновлення",
		"Telegram ID",
		"ID чату",
		"ім'я та ім'я користувача",
		"мову інтерфейсу",
		"час попередження",
		"Видалити дані",
	}
	for _, command := range []string{"/start", "/help", "/config"} {
		t.Run(command, func(t *testing.T) {
			h := newHarness(t)
			reply := h.send(t, command)
			if count := strings.Count(reply, notice); count != 1 {
				t.Fatalf("%s renders the canonical notice %d times, want exactly 1:\n%s", command, count, reply)
			}
			for _, want := range required {
				if !strings.Contains(reply, want) {
					t.Fatalf("%s notice is missing %q:\n%s", command, want, reply)
				}
			}
			for _, forbidden := range []string{"резервн", "офіційне джерело", "кілька профілів", "/admin", "експорт"} {
				if strings.Contains(reply, forbidden) {
					t.Fatalf("%s advertises an unimplemented feature %q", command, forbidden)
				}
			}
		})
	}
}

func TestHelpListsEverySupportedCommand(t *testing.T) {
	help := helpText()
	for _, command := range commandList {
		if !strings.Contains(help, "/"+command.Name+" — ") {
			t.Fatalf("help does not list /%s", command.Name)
		}
	}
	for _, want := range []string{scheduleDisclaimer, "Навіщо цей бот", "Видалити дані"} {
		if !strings.Contains(help, want) {
			t.Fatalf("help does not contain %q", want)
		}
	}
	for _, forbidden := range []string{"Ranok", "Джерело", "Дані отримано"} {
		if strings.Contains(help, forbidden) {
			t.Fatalf("help names the source via %q", forbidden)
		}
	}
}

func TestStartIsRepeatableAndEscapesDataText(t *testing.T) {
	h := newHarness(t)
	first := h.send(t, "/start")
	second := h.send(t, "/start")
	if first != second {
		t.Fatal("repeated /start produced different copy")
	}
	h.status.day = DayView{Label: "17.11.2026 <script>&", State: model.StateNoScheduledOutages}
	reply := h.send(t, "/day")
	if strings.Contains(reply, "<script>") || !strings.Contains(reply, "&lt;script&gt;&amp;") {
		t.Fatalf("schedule text was not HTML-escaped: %q", reply)
	}
}

// Every supported command answer must omit the upstream provider name and any
// attribution line, including for unconfigured, stale, unpublished, and unknown
// profile data.
func TestEveryCommandReplyOmitsTheUpstreamSource(t *testing.T) {
	fetchedAt := time.Date(2026, 11, 17, 12, 20, 0, 0, time.UTC)
	interval := &IntervalView{StartLocal: "14:00", EndLocal: "16:00", Certainty: model.CertaintyDefinite}
	daySegment := DaySegment{Kind: DaySegmentOutage, StartLocal: "14:00", EndLocal: "16:00", Certainty: model.CertaintyDefinite}
	states := map[string]struct {
		profile  ProfileView
		now      NowView
		day      DayView
		tomorrow DayView
		region   RegionSummary
	}{
		"configured": {
			profile:  configuredProfile(),
			now:      NowView{State: model.StateScheduled, Source: "ranok", Current: interval},
			day:      DayView{Label: "17.11.2026", State: model.StateScheduled, Source: "ranok", FetchedAt: fetchedAt, Segments: []DaySegment{daySegment}},
			tomorrow: DayView{Label: "18.11.2026", State: model.StateScheduled, Source: "ranok", FetchedAt: fetchedAt, Segments: []DaySegment{daySegment}},
			region:   RegionSummary{Region: "mykolaiv", Label: "17.11.2026", Source: "ranok", FetchedAt: fetchedAt, Groups: []OperatorGroup{{Operator: "op", Queues: []NowView{{Queue: "1.1", State: model.StateScheduled, Source: "ranok", Current: interval}}}}},
		},
		"unconfigured": {
			profile: ProfileView{Step: "new"},
		},
		"stale": {
			profile:  configuredProfile(),
			now:      NowView{State: model.StateUnknown, Stale: true, Source: "ranok"},
			day:      DayView{Label: "17.11.2026", State: model.StateUnknown, Stale: true, Source: "ranok", FetchedAt: fetchedAt},
			tomorrow: DayView{Label: "18.11.2026", State: model.StateUnknown, Stale: true, Source: "ranok", FetchedAt: fetchedAt},
			region:   RegionSummary{Region: "mykolaiv", Label: "17.11.2026", Source: "ranok", FetchedAt: fetchedAt, Groups: []OperatorGroup{{Operator: "op", Queues: []NowView{{Queue: "1.1", State: model.StateUnknown, Stale: true, Source: "ranok"}}}}},
		},
		"unpublished": {
			profile:  configuredProfile(),
			now:      NowView{State: model.StateUnpublished, Source: "ranok"},
			day:      DayView{Label: "17.11.2026", State: model.StateUnpublished, Source: "ranok", FetchedAt: fetchedAt},
			tomorrow: DayView{Label: "18.11.2026", State: model.StateUnpublished, Source: "ranok", FetchedAt: fetchedAt},
			region:   RegionSummary{Region: "mykolaiv", Label: "17.11.2026", Source: "ranok", FetchedAt: fetchedAt, Groups: []OperatorGroup{{Operator: "op", Queues: []NowView{{Queue: "1.1", State: model.StateUnpublished, Source: "ranok"}}}}},
		},
		"unknown": {
			profile:  configuredProfile(),
			now:      NowView{State: model.StateUnknown, Source: "ranok"},
			day:      DayView{Label: "17.11.2026", State: model.StateUnknown, Source: "ranok", FetchedAt: fetchedAt},
			tomorrow: DayView{Label: "18.11.2026", State: model.StateUnknown, Source: "ranok", FetchedAt: fetchedAt},
			region:   RegionSummary{Region: "mykolaiv", Label: "17.11.2026", Source: "ranok", FetchedAt: fetchedAt, Groups: []OperatorGroup{{Operator: "op", Queues: []NowView{{Queue: "1.1", State: model.StateUnknown, Source: "ranok"}}}}},
		},
	}
	commands := []string{"/start", "/help", "/now", "/day", "/tomorrow", "/all", "/config", "/dnd", "/silence"}
	for stateName, state := range states {
		for _, command := range commands {
			t.Run(stateName+command, func(t *testing.T) {
				h := newHarness(t)
				h.profiles.view = state.profile
				h.status.now = state.now
				h.status.day = state.day
				h.status.tomorrow = state.tomorrow
				h.status.region = state.region
				reply := h.send(t, command)
				for _, forbidden := range []string{"Ranok", "ranok", "Джерело", "Дані отримано", "публічно опублікованих даних"} {
					if strings.Contains(reply, forbidden) {
						t.Errorf("%s reply names the source via %q:\n%s", command, forbidden, reply)
					}
				}
				assertValidBotHTML(t, command, reply)
			})
		}
	}
}

func configuredProfile() ProfileView {
	return ProfileView{
		Configured: true,
		Region:     "mykolaiv",
		Operator:   "op",
		Queue:      "1.1",
		Regions:    []Option{{ID: "mykolaiv", Name: "Миколаївщина"}},
		Operators:  []Option{{ID: "op", Name: "Оператор"}},
		Queues:     []Option{{ID: "1.1", Name: "1.1"}},
	}
}
