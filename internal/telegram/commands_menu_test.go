package telegram

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/identity"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/store"
)

var typedWriteNow = time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)

const (
	typedWriteUserID  = int64(7)
	typedWriteChatID  = int64(70)
	typedWriteMessage = int64(12)
)

// typedWriteProfiles is a Profiles and MenuProfiles implementation whose
// writes run through the transaction supplied by WithTx, so a rollback is
// observable in the database.
type typedWriteProfiles struct {
	db       *sql.DB
	tx       *sql.Tx
	view     ProfileView
	writeErr error
	commits  *int
}

func (p *typedWriteProfiles) record(ctx context.Context, kind string) (ProfileView, error) {
	if p.writeErr != nil {
		return ProfileView{}, p.writeErr
	}
	exec := p.db.ExecContext
	if p.tx != nil {
		exec = p.tx.ExecContext
	}
	if _, err := exec(ctx, `INSERT OR REPLACE INTO typed_write_probe(id,value) VALUES(?,?)`,
		typedWriteUserID, kind); err != nil {
		return ProfileView{}, err
	}
	return p.view, nil
}

func (p *typedWriteProfiles) Start(context.Context, Contact) (ProfileView, error) {
	return p.view, nil
}

func (p *typedWriteProfiles) ActiveProfiles(context.Context, identity.UserID) ([]ScheduleProfile, error) {
	return nil, nil
}

func (p *typedWriteProfiles) View(context.Context, identity.UserID) (ProfileView, error) {
	return p.view, nil
}

func (p *typedWriteProfiles) SelectRegion(ctx context.Context, _ identity.UserID, region model.RegionID) (ProfileView, error) {
	return p.record(ctx, "region:"+string(region))
}

func (p *typedWriteProfiles) SelectOperator(ctx context.Context, _ identity.UserID, operator model.OperatorID) (ProfileView, error) {
	return p.record(ctx, "operator:"+string(operator))
}

func (p *typedWriteProfiles) SelectQueue(ctx context.Context, _ identity.UserID, queue model.QueueKey) (ProfileView, error) {
	return p.record(ctx, "queue:"+string(queue))
}

func (p *typedWriteProfiles) SetAlerts(ctx context.Context, _ identity.UserID, _ AlertToggles) (ProfileView, error) {
	return p.record(ctx, "alerts")
}

func (p *typedWriteProfiles) SetLeadMinutes(ctx context.Context, _ identity.UserID, _ int) (ProfileView, error) {
	return p.record(ctx, "lead")
}

func (p *typedWriteProfiles) SetQuietHours(ctx context.Context, _ identity.UserID, _ *QuietWindow) (ProfileView, error) {
	return p.record(ctx, "quiet")
}

func (p *typedWriteProfiles) SetEmergencyBypass(ctx context.Context, _ identity.UserID, _ bool) (ProfileView, error) {
	return p.record(ctx, "bypass")
}

func (p *typedWriteProfiles) RequestDeletion(ctx context.Context, _ identity.UserID) (DeletionStatus, error) {
	if _, err := p.record(ctx, "delete"); err != nil {
		return DeletionStatus{}, err
	}
	return DeletionStatus{Requested: true}, nil
}

func (p *typedWriteProfiles) WithTx(tx *sql.Tx) MenuProfiles {
	copy := *p
	copy.tx = tx
	return &copy
}

func (p *typedWriteProfiles) EmitCommitted(context.Context) {
	if p.commits != nil {
		*p.commits++
	}
}

func (p *typedWriteProfiles) ApplyInteractive(context.Context, identity.UserID, MenuUpdate) (ProfileView, error) {
	return p.view, nil
}

// expireFailureStore delegates to the real repository except for expiry, which
// fails inside the caller's transaction.
type expireFailureStore struct {
	MenuStore
	err error
}

func (s expireFailureStore) ExpireOthers(context.Context, *sql.Tx, int64, string, time.Time) error {
	return s.err
}

func (s expireFailureStore) ExpireScoped(context.Context, *sql.Tx, int64, string, []string, string, time.Time) error {
	return s.err
}

func typedWriteDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "typed-writes.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	if _, err := db.Exec(`INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (7,70,'now','now')`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE typed_write_probe(id INTEGER PRIMARY KEY, value TEXT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	return db
}

func seedTypedWriteMenu(t *testing.T, repo *MenuRepository) string {
	t.Helper()
	ctx := context.Background()
	var handle string
	err := repo.Transact(ctx, func(tx *sql.Tx) error {
		menu, err := repo.CreatePending(ctx, tx, typedWriteUserID, typedWriteChatID,
			MenuState{Screen: "settings_root"}, typedWriteNow)
		if err != nil {
			return err
		}
		data, err := repo.Bind(ctx, tx, menu, typedWriteMessage,
			[]MenuButton{{Action: "navigate", Target: "screen:alerts"}}, typedWriteNow)
		if err != nil {
			return err
		}
		handle = data[0]
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return handle
}

type typedWriteCmd func(*Router) (string, error)

func typedWriteMessageUpdate() Message {
	return Message{
		MessageID: 1,
		From:      &User{ID: typedWriteUserID, FirstName: "Оксана"},
		Chat:      Chat{ID: typedWriteChatID, Type: "private"},
		Text:      "/config",
	}
}

func typedWriteCommands() map[string]struct {
	run   typedWriteCmd
	probe string
} {
	message := typedWriteMessageUpdate
	return map[string]struct {
		run   typedWriteCmd
		probe string
	}{
		"config lead": {
			run: func(r *Router) (string, error) {
				return r.cmdConfig(context.Background(), message(), []string{"попередження", "30"})
			},
			probe: "lead",
		},
		"config alerts": {
			run: func(r *Router) (string, error) {
				return r.cmdConfig(context.Background(), message(), []string{"сповіщення", "вимк"})
			},
			probe: "alerts",
		},
		"config quiet": {
			run: func(r *Router) (string, error) {
				return r.cmdConfig(context.Background(), message(), []string{"тихі", "23:00-07:00"})
			},
			probe: "quiet",
		},
		"dnd": {
			run: func(r *Router) (string, error) {
				return r.cmdDND(context.Background(), message(), []string{"23:00-07:00"})
			},
			probe: "quiet",
		},
	}
}

func TestTypedSettingsWriteInvalidatesMenusAtomically(t *testing.T) {
	binding := MenuBinding{UserID: typedWriteUserID, ChatID: typedWriteChatID, MessageID: typedWriteMessage, Private: true, Accessible: true}
	for name, tc := range typedWriteCommands() {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			db := typedWriteDB(t)
			repo := NewMenuRepository(db)
			handle := seedTypedWriteMenu(t, repo)
			commits := 0
			router, err := NewRouter(RouterOptions{
				Sender:   &fakeMenuTransport{},
				Profiles: &typedWriteProfiles{db: db, view: flowView(), commits: &commits},
				Status:   &fakeStatus{},
				Menus:    repo,
				Clock:    clock.NewFakeClock(typedWriteNow),
			})
			if err != nil {
				t.Fatalf("new router: %v", err)
			}
			text, err := tc.run(router)
			if err != nil {
				t.Fatalf("command: %v", err)
			}
			if commits != 1 {
				t.Fatalf("commit notifications = %d, want 1", commits)
			}
			if text == "" {
				t.Fatal("command produced no reply")
			}
			var probe string
			if err := db.QueryRow(`SELECT value FROM typed_write_probe WHERE id=?`, typedWriteUserID).Scan(&probe); err != nil {
				t.Fatalf("read probe: %v", err)
			}
			if probe != tc.probe {
				t.Fatalf("probe = %q, want %q", probe, tc.probe)
			}
			if _, _, err := repo.Resolve(ctx, nil, handle, binding, typedWriteNow); !errors.Is(err, ErrMenuExpired) {
				t.Fatalf("menu was not expired in the same transaction: %v", err)
			}
		})
	}
}

func TestTypedSettingsWriteRollsBackWhenMenuExpiryFails(t *testing.T) {
	binding := MenuBinding{UserID: typedWriteUserID, ChatID: typedWriteChatID, MessageID: typedWriteMessage, Private: true, Accessible: true}
	failure := errors.New("menu expiry failed")
	for name, tc := range typedWriteCommands() {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			db := typedWriteDB(t)
			repo := NewMenuRepository(db)
			handle := seedTypedWriteMenu(t, repo)
			commits := 0
			router, err := NewRouter(RouterOptions{
				Sender:   &fakeMenuTransport{},
				Profiles: &typedWriteProfiles{db: db, view: flowView(), commits: &commits},
				Status:   &fakeStatus{},
				Menus:    expireFailureStore{MenuStore: repo, err: failure},
				Clock:    clock.NewFakeClock(typedWriteNow),
			})
			if err != nil {
				t.Fatalf("new router: %v", err)
			}
			if _, err := tc.run(router); !errors.Is(err, failure) {
				t.Fatalf("command error = %v, want %v", err, failure)
			}
			if commits != 0 {
				t.Fatalf("rollback notifications = %d, want 0", commits)
			}
			var count int
			if err := db.QueryRow(`SELECT COUNT(*) FROM typed_write_probe WHERE id=?`, typedWriteUserID).Scan(&count); err != nil {
				t.Fatalf("read probe: %v", err)
			}
			if count != 0 {
				t.Fatalf("profile write was not rolled back: %d probe rows", count)
			}
			if _, _, err := repo.Resolve(ctx, nil, handle, binding, typedWriteNow); err != nil {
				t.Fatalf("menu must stay usable after rollback: %v", err)
			}
		})
	}
}
