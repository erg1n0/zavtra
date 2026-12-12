package app

import (
	"context"
	"database/sql"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/identity"
	"energy-mk/internal/privacy"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/telegram"
)

const (
	persistedTelegramUser = int64(8801)
	persistedTelegramChat = int64(8801)
)

type persistedRouterTransport struct {
	mu      sync.Mutex
	sent    []string
	answers []string
	next    int64
}

func (s *persistedRouterTransport) SendMessage(_ context.Context, _ identity.ChatID, text string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sent = append(s.sent, text)
	return nil
}
func (s *persistedRouterTransport) SendMessageResult(_ context.Context, chat identity.ChatID, text string) (telegram.Message, error) {
	if err := s.SendMessage(context.Background(), chat, text); err != nil {
		return telegram.Message{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.next++
	return telegram.Message{MessageID: s.next, Chat: telegram.Chat{ID: int64(chat), Type: "private"}}, nil
}
func (s *persistedRouterTransport) AnswerCallbackQuery(_ context.Context, _, text string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.answers = append(s.answers, text)
	return nil
}
func (*persistedRouterTransport) EditMessageText(context.Context, identity.ChatID, int64, string, *telegram.InlineKeyboardMarkup) error {
	return nil
}
func (*persistedRouterTransport) EditMessageReplyMarkup(context.Context, identity.ChatID, int64, *telegram.InlineKeyboardMarkup) error {
	return nil
}
func (s *persistedRouterTransport) lastText() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.sent) == 0 {
		return ""
	}
	return s.sent[len(s.sent)-1]
}

type persistedRouterStatus struct{}

func (persistedRouterStatus) Now(context.Context, telegram.Scope) (telegram.NowView, error) {
	return telegram.NowView{State: "scheduled"}, nil
}
func (persistedRouterStatus) Day(context.Context, telegram.Scope) (telegram.DayView, error) {
	return telegram.DayView{}, nil
}
func (persistedRouterStatus) Tomorrow(context.Context, telegram.Scope) (telegram.DayView, error) {
	return telegram.DayView{}, nil
}
func (persistedRouterStatus) Region(context.Context, model.RegionID) (telegram.RegionSummary, error) {
	return telegram.RegionSummary{}, nil
}

// Embedded interfaces keep the real SQL adapters as the exercised boundary;
// counters make a group-side read observable without replacing persistence.
type countedTelegramProfiles struct {
	telegram.Profiles
	telegram.MenuProfiles
	calls int
}

func (p *countedTelegramProfiles) Start(ctx context.Context, c telegram.Contact) (telegram.ProfileView, error) {
	p.calls++
	return p.Profiles.Start(ctx, c)
}
func (p *countedTelegramProfiles) View(ctx context.Context, u identity.UserID) (telegram.ProfileView, error) {
	p.calls++
	return p.Profiles.View(ctx, u)
}
func (p *countedTelegramProfiles) ActiveProfiles(ctx context.Context, u identity.UserID) ([]telegram.ScheduleProfile, error) {
	p.calls++
	return p.Profiles.ActiveProfiles(ctx, u)
}
func (p *countedTelegramProfiles) RequestDeletion(ctx context.Context, u identity.UserID) (telegram.DeletionStatus, error) {
	p.calls++
	return p.Profiles.RequestDeletion(ctx, u)
}

type countedTelegramMenus struct {
	telegram.MenuStore
	resolves int
}

func (m *countedTelegramMenus) Resolve(ctx context.Context, tx *sql.Tx, data string, b telegram.MenuBinding, now time.Time) (telegram.MenuEntry, telegram.MenuButton, error) {
	m.resolves++
	return m.MenuStore.Resolve(ctx, tx, data, b, now)
}

type persistedRouterFixture struct {
	db        *sql.DB
	router    *telegram.Router
	transport *persistedRouterTransport
	profiles  *countedTelegramProfiles
	menus     *countedTelegramMenus
	now       time.Time
}

func newPersistedRouterFixture(t *testing.T) *persistedRouterFixture {
	t.Helper()
	ctx := context.Background()
	db, err := sql.Open("turso", t.TempDir()+"/router.db")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ddl := []string{
		`CREATE TABLE users(id INTEGER PRIMARY KEY,chat_id INTEGER NOT NULL,username TEXT,display_name TEXT,language_code TEXT,deletion_requested INTEGER NOT NULL DEFAULT 0,created_at TEXT NOT NULL,updated_at TEXT NOT NULL)`,
		`CREATE TABLE regions(id TEXT PRIMARY KEY,name TEXT NOT NULL,enabled INTEGER NOT NULL)`,
		`CREATE TABLE operators(id TEXT PRIMARY KEY,region_id TEXT NOT NULL,name TEXT NOT NULL)`,
		`CREATE TABLE queues(region_id TEXT NOT NULL,operator_id TEXT NOT NULL,queue_key TEXT NOT NULL,name TEXT NOT NULL,PRIMARY KEY(region_id,operator_id,queue_key))`,
		`CREATE TABLE profiles(id TEXT PRIMARY KEY,user_id INTEGER NOT NULL,region_id TEXT NOT NULL,operator_id TEXT NOT NULL,queue_key TEXT NOT NULL,active INTEGER NOT NULL DEFAULT 1,deletion_requested INTEGER NOT NULL DEFAULT 0,dnd_start TEXT,dnd_end TEXT,paused_until TEXT,notifications_enabled INTEGER NOT NULL DEFAULT 1,created_at TEXT NOT NULL,updated_at TEXT NOT NULL,lead_minutes INTEGER NOT NULL DEFAULT 15,alert_prewarning INTEGER NOT NULL DEFAULT 1,alert_start INTEGER NOT NULL DEFAULT 1,alert_change INTEGER NOT NULL DEFAULT 1,alert_cancel INTEGER NOT NULL DEFAULT 1,alert_restoration INTEGER NOT NULL DEFAULT 1,alert_tomorrow_publication INTEGER NOT NULL DEFAULT 1,alert_tomorrow_revision INTEGER NOT NULL DEFAULT 1,emergency_bypass INTEGER NOT NULL DEFAULT 0,localities TEXT NOT NULL DEFAULT '[]',profile_name TEXT NOT NULL DEFAULT 'home')`,
		`CREATE TABLE settings(key TEXT PRIMARY KEY,value TEXT NOT NULL,updated_at TEXT NOT NULL)`,
		`CREATE TABLE telegram_menus(token TEXT PRIMARY KEY,user_id INTEGER NOT NULL,chat_id INTEGER NOT NULL,message_id INTEGER,screen TEXT NOT NULL,stack TEXT NOT NULL,draft TEXT NOT NULL,revision INTEGER NOT NULL,expires_at TEXT NOT NULL,created_at TEXT NOT NULL,updated_at TEXT NOT NULL)`,
		`CREATE TABLE telegram_menu_buttons(handle TEXT PRIMARY KEY,menu_token TEXT NOT NULL,action TEXT NOT NULL,target TEXT NOT NULL,issued_revision INTEGER NOT NULL,created_at TEXT NOT NULL)`,
	}
	for _, q := range ddl {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("direct schema: %v", err)
		}
	}
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	stamp := now.Format(time.RFC3339)
	for _, q := range []string{
		`INSERT INTO users(id,chat_id,display_name,created_at,updated_at) VALUES (8801,8801,'Fixture Member','` + stamp + `','` + stamp + `')`,
		`INSERT INTO regions VALUES ('mykolaiv','Миколаївська область',1)`,
		`INSERT INTO operators VALUES ('obl','mykolaiv','Обленерго')`,
		`INSERT INTO queues VALUES ('mykolaiv','obl','1.1','1.1')`,
		`INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,active,created_at,updated_at,profile_name) VALUES ('persisted-home',8801,'mykolaiv','obl','1.1',1,'` + stamp + `','` + stamp + `','home')`,
	} {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("seed persisted user/catalog: %v", err)
		}
	}
	service, err := newProfileService(db, clock.NewFakeClock(now), "miyinvertor")
	if err != nil {
		t.Fatal(err)
	}
	privacyService, err := privacy.New(db, privacy.Options{Clock: clock.NewFakeClock(now)})
	if err != nil {
		t.Fatal(err)
	}
	adapter := &telegramProfiles{service: service, privacy: privacyService, db: db}
	profiles := &countedTelegramProfiles{Profiles: adapter, MenuProfiles: adapter}
	menus := &countedTelegramMenus{MenuStore: telegram.NewMenuRepository(db)}
	transport := &persistedRouterTransport{}
	router, err := telegram.NewRouter(telegram.RouterOptions{Sender: transport, Profiles: profiles, Status: persistedRouterStatus{}, Menus: menus, Clock: clock.NewFakeClock(now)})
	if err != nil {
		t.Fatal(err)
	}
	return &persistedRouterFixture{db: db, router: router, transport: transport, profiles: profiles, menus: menus, now: now}
}

func (f *persistedRouterFixture) update(command, chatType string, chatID int64) telegram.Update {
	return telegram.Update{UpdateID: 1, Message: &telegram.Message{MessageID: 2, From: &telegram.User{ID: persistedTelegramUser, FirstName: "Fixture"}, Chat: telegram.Chat{ID: chatID, Type: chatType}, Text: command}}
}
func (f *persistedRouterFixture) persistedState(t *testing.T) string {
	t.Helper()
	var state string
	err := f.db.QueryRow(`SELECT CAST(chat_id AS TEXT)||':'||region_id||':'||operator_id||':'||queue_key||':'||notifications_enabled||':'||COALESCE(dnd_start,'')||':'||COALESCE(dnd_end,'') FROM users JOIN profiles ON profiles.user_id=users.id WHERE users.id=?`, persistedTelegramUser).Scan(&state)
	if err != nil {
		t.Fatal(err)
	}
	return state
}

func TestRouterHandlePersistedProfileCommandsArePrivateOnly(t *testing.T) {
	commands := []string{"/start", "/profiles", "/config", "/dnd", "/silence", "/now", "/all", "/day", "/tomorrow"}
	for _, command := range commands {
		t.Run(command, func(t *testing.T) {
			f := newPersistedRouterFixture(t)
			if err := f.router.Handle(context.Background(), f.update(command, "private", persistedTelegramChat)); err != nil {
				t.Fatalf("private Handle: %v", err)
			}
			if f.transport.lastText() == "" && len(f.transport.answers) == 0 {
				t.Fatal("private command produced no meaningful response")
			}
		})
	}
	for _, kind := range []string{"group", "supergroup"} {
		for _, command := range commands {
			t.Run(kind+command, func(t *testing.T) {
				f := newPersistedRouterFixture(t)
				before := f.persistedState(t)
				if err := f.router.Handle(context.Background(), f.update(command, kind, -8801)); err != nil {
					t.Fatalf("group Handle: %v", err)
				}
				if f.transport.lastText() != "Ця команда доступна лише в приватному чаті." {
					t.Fatalf("reply disclosed data or was not generic: %q", f.transport.lastText())
				}
				if f.profiles.calls != 0 || f.menus.resolves != 0 {
					t.Fatalf("denied command touched profile/menu adapters: profile=%d menu=%d", f.profiles.calls, f.menus.resolves)
				}
				if after := f.persistedState(t); after != before {
					t.Fatalf("denied command changed persisted destination/profile: before %q after %q", before, after)
				}
			})
		}
	}
}

func TestRouterHandlePersistedMenuCallbackIsPrivateOnly(t *testing.T) {
	for _, kind := range []string{"private", "group", "supergroup"} {
		t.Run(kind, func(t *testing.T) {
			f := newPersistedRouterFixture(t)
			repo := telegram.NewMenuRepository(f.db)
			ctx := context.Background()
			var handle string
			err := repo.Transact(ctx, func(tx *sql.Tx) error {
				menu, e := repo.CreatePending(ctx, tx, persistedTelegramUser, persistedTelegramChat, telegram.MenuState{Screen: "settings_root"}, f.now)
				if e != nil {
					return e
				}
				handles, e := repo.Bind(ctx, tx, menu, 77, []telegram.MenuButton{{Action: "navigate", Target: "screen:alerts"}}, f.now)
				if e == nil {
					handle = handles[0]
				}
				return e
			})
			if err != nil {
				t.Fatal(err)
			}
			before := f.persistedState(t)
			chatID := persistedTelegramChat
			if kind != "private" {
				chatID = -8801
			}
			update := telegram.Update{UpdateID: 2, CallbackQuery: &telegram.CallbackQuery{ID: "persisted-callback", From: &telegram.User{ID: persistedTelegramUser}, Data: "v1:" + handle, Message: &telegram.Message{MessageID: 77, Date: f.now.Unix(), From: &telegram.User{ID: persistedTelegramUser}, Chat: telegram.Chat{ID: chatID, Type: kind}}}}
			if err := f.router.Handle(ctx, update); err != nil {
				t.Fatalf("callback Handle: %v", err)
			}
			if kind == "private" {
				if len(f.transport.answers) != 1 {
					t.Fatalf("private callback acknowledgements=%v", f.transport.answers)
				}
				if f.menus.resolves != 1 {
					t.Fatalf("private callback resolves=%d, want 1", f.menus.resolves)
				}
			} else {
				if f.menus.resolves != 0 || f.profiles.calls != 0 {
					t.Fatalf("group callback accessed adapters: profile=%d menu=%d", f.profiles.calls, f.menus.resolves)
				}
				if len(f.transport.answers) != 1 || f.transport.answers[0] == "" {
					t.Fatalf("group callback was not generically denied: %v", f.transport.answers)
				}
				if after := f.persistedState(t); after != before {
					t.Fatalf("group callback changed persisted state: before %q after %q", before, after)
				}
			}
		})
	}
}

var _ telegram.MenuTransport = (*persistedRouterTransport)(nil)
var _ telegram.Profiles = (*telegramProfiles)(nil)
