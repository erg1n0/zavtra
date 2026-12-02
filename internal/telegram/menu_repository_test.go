package telegram

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"energy-mk/internal/profile"
	"energy-mk/internal/store"
)

func menuTestDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "menus.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	const userTimestamp = "2026-11-17T00:00:00Z"
	if _, err := db.Exec(`INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (7,70,?,?)`, userTimestamp, userTimestamp); err != nil {
		t.Fatal(err)
	}
	return db
}

func TestMenuRepositoryBindsAndRotatesExactButtons(t *testing.T) {
	db := menuTestDB(t)
	ctx := context.Background()
	now := time.Date(2026, 11, 20, 0, 0, 0, 0, time.UTC)
	repo := NewMenuRepository(db)
	var menu MenuEntry
	state := MenuState{Screen: "setup_region"}
	binding := MenuBinding{UserID: 7, ChatID: 70, MessageID: 12, Private: true, Accessible: true}
	commit := func(fn func(*sql.Tx) error) {
		t.Helper()
		if err := store.WithTx(ctx, db, fn); err != nil {
			t.Fatal(err)
		}
	}
	commit(func(tx *sql.Tx) error {
		var err error
		menu, err = repo.CreatePending(ctx, tx, 7, 70, state, now)
		return err
	})
	if menu.MessageID != 0 || menu.Revision != 1 || !menu.ExpiresAt.Equal(now.Add(24*time.Hour)) || len(menu.Token) != 22 {
		t.Fatalf("unexpected pending menu: %+v", menu)
	}
	// Even an inconsistent stored handle cannot authorize an unbound menu.
	const inject = `INSERT INTO telegram_menu_buttons(handle,menu_token,action,target,issued_revision,created_at)
VALUES ('AAAAAAAAAAAAAAAA',?,'set_region','region:mk',?,'now')`
	if _, err := db.Exec(inject, menu.Token, 1); err != nil {
		t.Fatal(err)
	}
	if _, _, err := repo.Resolve(ctx, nil, "v1:AAAAAAAAAAAAAAAA", binding, now); !errors.Is(err, ErrMenuUnbound) {
		t.Fatalf("unbound callback: %v", err)
	}
	if _, err := db.Exec(`DELETE FROM telegram_menu_buttons WHERE handle='AAAAAAAAAAAAAAAA'`); err != nil {
		t.Fatal(err)
	}
	button := MenuButton{Action: "set_region", Target: "region:mk"}
	var data []string
	commit(func(tx *sql.Tx) error {
		var err error
		data, err = repo.Bind(ctx, tx, menu, 12, []MenuButton{button, button}, now)
		return err
	})
	if len(data) != 2 || len(data[0]) != 19 || data[0] == data[1] {
		t.Fatal("each button must carry its own opaque 19-byte payload")
	}
	repo = NewMenuRepository(db)
	bound, gotButton, err := repo.Resolve(ctx, nil, data[0], binding, now)
	if err != nil || gotButton != button || bound.MessageID != 12 || !reflect.DeepEqual(bound.State, state) {
		t.Fatalf("resolve did not restore button and menu: %+v %+v %v", bound, gotButton, err)
	}
	for _, bad := range []MenuBinding{
		{8, 70, 12, true, true}, {7, 71, 12, true, true}, {7, 70, 13, true, true},
		{7, 70, 12, false, true}, {7, 70, 12, true, false},
	} {
		if _, _, err := repo.Resolve(ctx, nil, data[0], bad, now); !errors.Is(err, ErrCallbackRejected) {
			t.Fatalf("invalid binding accepted: %v", err)
		}
	}
	if _, _, err := repo.Resolve(ctx, nil, data[0], binding, now.Add(24*time.Hour)); !errors.Is(err, ErrMenuExpired) {
		t.Fatalf("expired menu: %v", err)
	}
	if _, _, err := repo.Resolve(ctx, nil, "v1:AAAAAAAAAAAAAAAA", binding, now); !errors.Is(err, ErrMenuExpired) {
		t.Fatalf("unknown handle: %v", err)
	}
	state = MenuState{Screen: "setup_operator", Stack: []MenuScreen{"setup_region"}}
	var updated []string
	commit(func(tx *sql.Tx) error {
		var err error
		updated, err = repo.Advance(ctx, tx, bound, state, []MenuButton{{Action: "back", Target: "screen:setup_region"}}, now)
		return err
	})
	if _, _, err := repo.Resolve(ctx, nil, data[0], binding, now); !errors.Is(err, ErrMenuExpired) {
		t.Fatalf("old handle still resolves: %v", err)
	}
	updatedMenu, _, err := repo.Resolve(ctx, nil, updated[0], binding, now)
	if err != nil || updatedMenu.Revision != 2 || !reflect.DeepEqual(updatedMenu.State, state) {
		t.Fatalf("transition did not restore next state: %+v %v", updatedMenu, err)
	}
	if _, err := db.Exec(inject, menu.Token, 1); err != nil {
		t.Fatal(err)
	}
	if _, _, err := repo.Resolve(ctx, nil, "v1:AAAAAAAAAAAAAAAA", binding, now); !errors.Is(err, ErrMenuExpired) {
		t.Fatalf("old-revision button: %v", err)
	}
}

func TestMenuButtonRegistry(t *testing.T) {
	for _, b := range []MenuButton{
		{"navigate", "screen:settings_root"}, {"set_region", "region:mk"}, {"set_operator", "operator:obl"},
		{"set_queue", "queue:1.1"}, {"toggle_alert", "start:on"}, {"set_all_alerts", "off"},
		{"step_lead", "minutes:5"}, {"set_lead", "minutes:120"}, {"set_quiet_hour", "hour:07"},
		{"set_quiet_minute", "minute:00"}, {"clear_quiet", "off"}, {"set_profile_silence", "home:off"},
		{"set_profile_silence", "work:on"}, {"set_profile_silence", "family:off"}, {"set_emergency", "on"},
		{"delete_request", "screen:delete_confirm"}, {"delete_confirm", "confirm"}, {"back", "screen:setup_region"}, {"cancel", "close"},
	} {
		if err := b.Validate(); err != nil {
			t.Errorf("valid button %+v: %v", b, err)
		}
	}
	for _, b := range []MenuButton{
		{"raw", "on"}, {"set_region", "region:mk:other"}, {"set_queue", "queue:1,1"}, {"set_operator", "operator:../obl"},
		{"navigate", "screen:address"}, {"toggle_alert", "unknown:on"}, {"set_lead", "minutes:0"}, {"step_lead", "minutes:121"},
		{"set_quiet_hour", "hour:24"}, {"set_quiet_hour", "hour:7"}, {"set_profile_silence", "home:minutes:90"}, {"set_profile_silence", "unknown:off"},
	} {
		if err := b.Validate(); !errors.Is(err, ErrCallbackRejected) {
			t.Errorf("invalid button %+v: %v", b, err)
		}
	}
}

// The profile service can use the same executor as the menu repository.
// Region/operator staging must not start an independent transaction.
type menuStagingExecutor struct{ *sql.Tx }

func (menuStagingExecutor) BeginTx(context.Context, *sql.TxOptions) (*sql.Tx, error) {
	return nil, errors.New("unexpected nested profile transaction")
}

func TestMenuTransitionRollsBackStagedProfileAndExpiryPreservesDraft(t *testing.T) {
	db := menuTestDB(t)
	ctx := context.Background()
	now := time.Date(2026, 11, 20, 0, 0, 0, 0, time.UTC)
	for _, query := range []string{
		`INSERT INTO regions(id,name,enabled) VALUES ('mk','Region',1)`,
		`INSERT INTO operators(id,region_id,name) VALUES ('one','mk','One'),('two','mk','Two')`,
	} {
		if _, err := db.Exec(query); err != nil {
			t.Fatal(err)
		}
	}
	profiles, err := profile.New(db, profile.Options{})
	if err != nil {
		t.Fatal(err)
	}
	repo := NewMenuRepository(db)
	var menu MenuEntry
	var data []string
	if err := repo.Transact(ctx, func(tx *sql.Tx) error {
		menu, err = repo.CreatePending(ctx, tx, 7, 70, MenuState{Screen: "setup_region"}, now)
		if err != nil {
			return err
		}
		data, err = repo.Bind(ctx, tx, menu, 12, []MenuButton{{"set_region", "region:mk"}}, now)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	binding := MenuBinding{7, 70, 12, true, true}
	fail := errors.New("interrupted between profile and menu writes")
	stage := func(interrupt bool) error {
		return repo.Transact(ctx, func(tx *sql.Tx) error {
			bound, _, err := repo.Resolve(ctx, tx, data[0], binding, now)
			if err != nil {
				return err
			}
			sharedProfiles, err := profile.New(menuStagingExecutor{tx}, profile.Options{})
			if err != nil {
				return err
			}
			if _, err := sharedProfiles.SelectRegion(ctx, 7, "mk"); err != nil {
				return err
			}
			if interrupt {
				return fail
			}
			_, err = repo.Advance(ctx, tx, bound, MenuState{Screen: "setup_operator"}, nil, now)
			return err
		})
	}
	if err := stage(true); !errors.Is(err, fail) {
		t.Fatalf("interrupted transition: %v", err)
	}
	var drafts int
	if err := db.QueryRow(`SELECT COUNT(*) FROM settings WHERE key='profile_setup:7'`).Scan(&drafts); err != nil || drafts != 0 {
		t.Fatalf("interrupted transition saved a draft: %d, %v", drafts, err)
	}
	if err := stage(false); err != nil {
		t.Fatal(err)
	}
	if err := repo.Transact(ctx, func(tx *sql.Tx) error {
		_, err := repo.CreatePending(ctx, tx, 7, 70, MenuState{Screen: "setup_operator"}, now.Add(24*time.Hour))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM telegram_menus WHERE token=?`, menu.Token).Scan(&count); err != nil || count != 0 {
		t.Fatalf("expired menu remains: %d, %v", count, err)
	}
	view, err := profiles.View(ctx, 7)
	if err != nil || len(view.Operators) != 2 {
		t.Fatalf("operator selection did not survive menu expiry: %+v, %v", view, err)
	}
}
