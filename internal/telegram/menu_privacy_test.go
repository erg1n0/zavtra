package telegram

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/identity"
	"energy-mk/internal/privacy"
	"energy-mk/internal/profile"
	"energy-mk/internal/store"
)

func TestMenuPrivacyPersistsOnlyAllowlistedState(t *testing.T) {
	ctx := context.Background()
	db := menuTestDB(t)
	repo := NewMenuRepository(db)
	now := time.Date(2026, 11, 21, 10, 0, 0, 0, time.UTC)
	state := MenuState{
		Screen: "quiet_start_minute",
		Stack:  []MenuScreen{"settings_root", "quiet_start_hour"},
		Draft:  MenuDraft{QuietBoundary: "start", QuietHour: 8},
	}
	menu, callback := persistPrivacyMenu(t, repo, 7, 70, 12, state, MenuButton{Action: "set_quiet_minute", Target: "minute:05"}, now)
	handle, ok := strings.CutPrefix(callback, "v1:")
	if !ok || len(handle) != 16 || len(menu.Token) != 22 {
		t.Fatalf("unexpected callback envelope or token length: %q, %d", callback, len(menu.Token))
	}
	// Read the whole row rather than projecting known fields: a new column or
	// an extra JSON field must be accounted for explicitly by this allowlist.
	assertPrivacyRow(t, db, `SELECT * FROM telegram_menus WHERE token=?`, menu.Token,
		[]string{"token", "user_id", "chat_id", "message_id", "screen", "stack", "draft", "revision", "expires_at", "created_at", "updated_at"},
		[]string{menu.Token, "7", "70", "12", "quiet_start_minute", `["settings_root","quiet_start_hour"]`, `{"quiet_boundary":"start","quiet_hour":8}`, "1",
			"2026-11-22T10:00:00.000000000Z", "2026-11-21T10:00:00.000000000Z", "2026-11-21T10:00:00.000000000Z"})
	assertPrivacyRow(t, db, `SELECT * FROM telegram_menu_buttons WHERE menu_token=?`, menu.Token,
		[]string{"handle", "menu_token", "action", "target", "issued_revision", "created_at"},
		[]string{handle, menu.Token, "set_quiet_minute", "minute:05", "1", "2026-11-21T10:00:00.000000000Z"})

	if err := repo.Transact(ctx, func(tx *sql.Tx) error {
		for _, text := range []string{"Synthetic Person", "123 Example Street", "<b>Rendered menu text</b>", "arbitrary user input"} {
			for _, state := range []MenuState{
				{Screen: MenuScreen(text)},
				{Screen: "settings_root", Stack: []MenuScreen{MenuScreen(text)}},
				{Screen: "settings_root", Draft: MenuDraft{QuietBoundary: text}},
			} {
				if _, err := repo.CreatePending(ctx, tx, 7, 70, state, now); !errors.Is(err, ErrCallbackRejected) {
					t.Fatalf("freeform navigation or draft accepted: %q, %v", text, err)
				}
			}
			if _, err := repo.Bind(ctx, tx, menu, 13, []MenuButton{{Action: "set_region", Target: "region:" + text}}, now); !errors.Is(err, ErrCallbackRejected) {
				t.Fatalf("freeform button target not rejected: %q, %v", text, err)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	assertPrivacyMenuCounts(t, db, menu.Token, 1, 1)
}

func TestMenuPrivacyCleanupAndRestartUseDurableProfileDraft(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "menu-privacy.db")
	open := func() *sql.DB {
		t.Helper()
		db, err := store.Open(ctx, path)
		if err != nil {
			t.Fatal(err)
		}
		return db
	}
	now := time.Date(2026, 11, 21, 10, 0, 0, 0, time.UTC)
	var expiredByRetention, live MenuEntry
	func() {
		db := open()
		defer func() {
			if err := db.Close(); err != nil {
				t.Error(err)
			}
		}()
		for _, query := range []string{
			`INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (7,70,'2026-11-21T10:00:00Z','2026-11-21T10:00:00Z'),(8,80,'2026-11-21T10:00:00Z','2026-11-21T10:00:00Z')`,
			`INSERT INTO regions(id,name,enabled) VALUES ('mk','Synthetic Region',1)`,
			`INSERT INTO operators(id,region_id,name) VALUES ('one','mk','Synthetic Operator One'),('two','mk','Synthetic Operator Two')`,
		} {
			if _, err := db.ExecContext(ctx, query); err != nil {
				t.Fatal(err)
			}
		}
		repo := NewMenuRepository(db)
		state := MenuState{Screen: "setup_region"}
		button := MenuButton{Action: "set_region", Target: "region:mk"}
		expiredByCreation, _ := persistPrivacyMenu(t, repo, 8, 80, 12, state, button, now)
		assertPrivacyMenuCounts(t, db, expiredByCreation.Token, 1, 1)
		// Use another chat so same-chat invalidation cannot explain the deletion.
		expiredByRetention, _ = persistPrivacyMenu(t, repo, 7, 70, 13, state, button, now.Add(25*time.Hour))
		assertPrivacyMenuCounts(t, db, expiredByCreation.Token, 0, 0)
		live, _ = persistPrivacyMenu(t, repo, 8, 80, 14, state, button, now.Add(26*time.Hour))
		profiles, err := profile.New(db, profile.Options{})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := profiles.SelectRegion(ctx, 7, "mk"); err != nil {
			t.Fatal(err)
		}
		assertPrivacyMenuCounts(t, db, expiredByRetention.Token, 1, 1)
	}()

	db := open()
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	fakeClock := clock.NewFakeClock(now.Add(49 * time.Hour))
	retention, err := privacy.NewRetention(db, fakeClock)
	if err != nil {
		t.Fatal(err)
	}
	report, err := retention.Purge(ctx, privacy.RetentionPolicy{})
	if err != nil {
		t.Fatal(err)
	}
	if report.MenusRemoved != 1 {
		t.Fatalf("retention removed %d menus, want 1", report.MenusRemoved)
	}
	assertPrivacyMenuCounts(t, db, expiredByRetention.Token, 0, 0)
	assertPrivacyMenuCounts(t, db, live.Token, 1, 1)

	profiles, err := profile.New(db, profile.Options{})
	if err != nil {
		t.Fatal(err)
	}
	handler, err := NewMenuHandler(MenuHandlerOptions{
		Profiles: privacyMenuProfileView{service: profiles}, Menus: NewMenuRepository(db),
		Transport: &fakeMenuTransport{}, Clock: fakeClock,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := handler.Open(ctx, 7, 70, MenuOpenStart); err != nil {
		t.Fatal(err)
	}
	var screen, stack, draft string
	if err := db.QueryRow(`SELECT screen,stack,draft FROM telegram_menus WHERE user_id=7 AND message_id=500`).Scan(&screen, &stack, &draft); err != nil {
		t.Fatal(err)
	}
	if screen != "setup_operator" || stack != `["setup_region"]` || draft != `{}` {
		t.Fatalf("reopened state = (%q, %s, %s), want operator step without a menu-local setup draft", screen, stack, draft)
	}
	var target string
	if err := db.QueryRow(`SELECT b.target FROM telegram_menu_buttons b JOIN telegram_menus m ON m.token=b.menu_token
WHERE m.user_id=7 AND m.message_id=500 AND b.action='set_operator' ORDER BY b.target LIMIT 1`).Scan(&target); err != nil {
		t.Fatal(err)
	}
	if target != "operator:one" {
		t.Fatalf("reopened operator target = %q, want operator:one", target)
	}
}

// Open requires only the read interface; source the step and options from the
// real profile service, rather than injecting the expected setup step.
type privacyMenuProfileView struct {
	MenuProfiles
	service *profile.Service
}

func (p privacyMenuProfileView) MenuViewFor(ctx context.Context, userID identity.UserID, target string) (MenuView, error) {
	name := profile.Name(target)
	if name == "" {
		name = profile.Home
	}
	view, err := p.service.MenuViewFor(ctx, userID, name)
	if err != nil {
		return MenuView{}, err
	}
	out := MenuView{Step: string(view.Step), Configured: view.Configured}
	for _, op := range view.Operators {
		out.Operators = append(out.Operators, Option{ID: string(op.ID), Name: op.Name})
	}
	return out, nil
}

func persistPrivacyMenu(t *testing.T, repo *MenuRepository, userID, chatID, messageID int64, state MenuState, button MenuButton, now time.Time) (MenuEntry, string) {
	t.Helper()
	ctx := context.Background()
	var menu MenuEntry
	var callbacks []string
	if err := repo.Transact(ctx, func(tx *sql.Tx) error {
		var err error
		menu, err = repo.CreatePending(ctx, tx, userID, chatID, state, now)
		if err != nil {
			return err
		}
		callbacks, err = repo.Bind(ctx, tx, menu, messageID, []MenuButton{button}, now)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if len(callbacks) != 1 {
		t.Fatalf("issued %d callbacks, want 1", len(callbacks))
	}
	return menu, callbacks[0]
}

func assertPrivacyRow(t *testing.T, db *sql.DB, query, token string, wantColumns, wantValues []string) {
	t.Helper()
	rows, err := db.Query(query, token)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(columns, wantColumns) {
		t.Fatalf("columns = %v, want %v", columns, wantColumns)
	}
	if !rows.Next() {
		t.Fatalf("missing persisted row: %v", rows.Err())
	}
	values := make([]string, len(columns))
	dest := make([]any, len(columns))
	for i := range values {
		dest[i] = &values[i]
	}
	if err := rows.Scan(dest...); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(values, wantValues) {
		t.Fatalf("values = %q, want %q", values, wantValues)
	}
	if rows.Next() || rows.Err() != nil {
		t.Fatalf("expected exactly one persisted row: %v", rows.Err())
	}
}

func assertPrivacyMenuCounts(t *testing.T, db *sql.DB, token string, wantMenus, wantButtons int) {
	t.Helper()
	var menus, buttons int
	if err := db.QueryRow(`SELECT (SELECT COUNT(*) FROM telegram_menus WHERE token=?),
(SELECT COUNT(*) FROM telegram_menu_buttons WHERE menu_token=?)`, token, token).Scan(&menus, &buttons); err != nil {
		t.Fatal(err)
	}
	if menus != wantMenus || buttons != wantButtons {
		t.Fatalf("menu/button counts = %d/%d, want %d/%d", menus, buttons, wantMenus, wantButtons)
	}
}
