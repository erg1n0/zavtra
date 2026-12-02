package telegram

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/store"
)

// insertScopedMenu persists one bound menu row directly so several live menus
// of one member can coexist; CreatePending replaces only its own screen group,
// so seeding rows directly keeps every group live at once.
func insertScopedMenu(t *testing.T, db *sql.DB, token, handle string, messageID int64, state MenuState, now time.Time) {
	t.Helper()
	stack, draft, err := state.encode()
	if err != nil {
		t.Fatalf("encode %s menu: %v", token, err)
	}
	stamp := store.TelegramMenuTime(now)
	if _, err := db.Exec(`INSERT INTO telegram_menus
(token,user_id,chat_id,message_id,screen,stack,draft,revision,expires_at,created_at,updated_at)
VALUES (?,?,?,?,?,?,?,1,?,?,?)`,
		token, replayUserID, replayChatID, messageID, state.Screen, stack, draft,
		store.TelegramMenuTime(now.Add(time.Hour)), stamp, stamp); err != nil {
		t.Fatalf("insert %s menu: %v", token, err)
	}
	if _, err := db.Exec(`INSERT INTO telegram_menu_buttons
(handle,menu_token,action,target,issued_revision,created_at)
VALUES (?,?,'navigate','screen:alerts',1,?)`, handle, token, stamp); err != nil {
		t.Fatalf("insert %s handle: %v", token, err)
	}
}

// TestScopedMenuInvalidationSeparatesProfileAndSharedMenus proves a shared
// settings write expires the shared-settings menu while leaving every profile
// scope menu valid, and a Work scope edit expires only menus bound to Work.
func TestScopedMenuInvalidationSeparatesProfileAndSharedMenus(t *testing.T) {
	ctx := context.Background()
	db := replayDB(t)
	repo := NewMenuRepository(db)
	now := fixedNow

	menus := []struct {
		name      string
		messageID int64
		state     MenuState
	}{
		{"work-scope", 101, MenuState{Screen: "setup_queue", Stack: []MenuScreen{"setup_region", "setup_operator"}, Draft: MenuDraft{TargetProfile: "work"}}},
		{"family-scope", 102, MenuState{Screen: "setup_queue", Stack: []MenuScreen{"setup_region", "setup_operator"}, Draft: MenuDraft{TargetProfile: "family"}}},
		{"shared", 103, MenuState{Screen: "settings_root"}},
		{"silence", 104, MenuState{Screen: "silence"}},
	}
	handles := make(map[string]string, len(menus))
	messages := make(map[string]int64, len(menus))
	for _, menu := range menus {
		token := fmt.Sprintf("%-22s", menu.name)
		handle := (menu.name + "________________")[:16]
		insertScopedMenu(t, db, token, handle, menu.messageID, menu.state, now)
		handles[menu.name], messages[menu.name] = handle, menu.messageID
	}
	resolve := func(name string) error {
		t.Helper()
		_, _, err := repo.Resolve(ctx, nil, menuCallbackPrefix+handles[name], MenuBinding{
			UserID: replayUserID, ChatID: replayChatID, MessageID: messages[name],
			Private: true, Accessible: true,
		}, now)
		return err
	}

	// A member-shared settings write expires the shared settings menu and
	// leaves both profile scope menus and the silence menu actionable.
	if err := repo.Transact(ctx, func(tx *sql.Tx) error {
		return repo.ExpireScoped(ctx, tx, replayUserID, "", sharedSettingsScreens, "", now)
	}); err != nil {
		t.Fatalf("expire shared menus: %v", err)
	}
	if err := resolve("shared"); !errors.Is(err, ErrMenuExpired) {
		t.Fatalf("shared menu resolve = %v, want expired after a shared write", err)
	}
	for _, name := range []string{"work-scope", "family-scope", "silence"} {
		if err := resolve(name); err != nil {
			t.Fatalf("%s menu resolve = %v, want it to stay valid after a shared write", name, err)
		}
	}

	// A Work scope edit expires only the menu bound to Work.
	if err := repo.Transact(ctx, func(tx *sql.Tx) error {
		return repo.ExpireScoped(ctx, tx, replayUserID, "", profileScopeScreens, "work", now)
	}); err != nil {
		t.Fatalf("expire work scope menus: %v", err)
	}
	if err := resolve("work-scope"); !errors.Is(err, ErrMenuExpired) {
		t.Fatalf("work menu resolve = %v, want expired after a Work scope edit", err)
	}
	for _, name := range []string{"family-scope", "silence"} {
		if err := resolve(name); err != nil {
			t.Fatalf("%s menu resolve = %v, want it untouched by a Work scope edit", name, err)
		}
	}
}

// TestScopedMenuInvalidationKeepsTheActingMenu proves the menu that committed
// the change keeps its handles even when its own scope group is invalidated.
func TestScopedMenuInvalidationKeepsTheActingMenu(t *testing.T) {
	ctx := context.Background()
	db := replayDB(t)
	repo := NewMenuRepository(db)
	now := fixedNow
	state := MenuState{Screen: "setup_queue", Draft: MenuDraft{TargetProfile: "work"}}
	insertScopedMenu(t, db, "keep-work-menu-token22", "keep-work-handle", 201, state, now)

	if err := repo.Transact(ctx, func(tx *sql.Tx) error {
		return repo.ExpireScoped(ctx, tx, replayUserID, "keep-work-menu-token22", profileScopeScreens, "work", now)
	}); err != nil {
		t.Fatalf("expire other work scope menus: %v", err)
	}
	if _, _, err := repo.Resolve(ctx, nil, menuCallbackPrefix+"keep-work-handle", MenuBinding{
		UserID: replayUserID, ChatID: replayChatID, MessageID: 201, Private: true, Accessible: true,
	}, now); err != nil {
		t.Fatalf("acting menu resolve = %v, want its revision to stay usable", err)
	}
}

// TestMenuAdvanceConcurrentSameRevisionKeepsOneWinner proves two concurrent
// presses on one menu revision cannot both commit: exactly one advances the
// revision and the loser is answered as expired.
func TestMenuAdvanceConcurrentSameRevisionKeepsOneWinner(t *testing.T) {
	ctx := context.Background()
	db := replayDB(t)
	repo := NewMenuRepository(db)
	now := fixedNow
	state := MenuState{Screen: "settings_root"}
	buttons := []MenuButton{{Action: "navigate", Target: "screen:alerts"}}
	var menu MenuEntry
	if err := repo.Transact(ctx, func(tx *sql.Tx) error {
		created, err := repo.CreatePending(ctx, tx, replayUserID, replayChatID, state, now)
		if err != nil {
			return err
		}
		if _, err := repo.Bind(ctx, tx, created, 301, buttons, now); err != nil {
			return err
		}
		// Bind records the sent message on the row; the entry handed to
		// Advance must carry the same bound message it validated.
		menu = created
		menu.MessageID = 301
		return nil
	}); err != nil {
		t.Fatalf("seed menu: %v", err)
	}

	var wg sync.WaitGroup
	results := make(chan error, 2)
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results <- repo.Transact(ctx, func(tx *sql.Tx) error {
				_, err := repo.Advance(ctx, tx, menu, state, buttons, now)
				return err
			})
		}()
	}
	wg.Wait()
	close(results)
	var winners, losers int
	for err := range results {
		switch {
		case err == nil:
			winners++
		case errors.Is(err, ErrMenuExpired):
			losers++
		default:
			t.Fatalf("concurrent advance = %v, want nil or expired", err)
		}
	}
	if winners != 1 || losers != 1 {
		t.Fatalf("winners=%d losers=%d, want exactly one of each", winners, losers)
	}
	var revision int64
	if err := db.QueryRow(`SELECT revision FROM telegram_menus WHERE token=?`, menu.Token).Scan(&revision); err != nil {
		t.Fatalf("read revision: %v", err)
	}
	if revision != 2 {
		t.Fatalf("revision = %d, want exactly one advance from 1", revision)
	}
}

// TestScopeAndSilenceCommitsExpireMemberLists proves a committed scope or
// silence change expires the member-level /profiles and /silence lists, whose
// displayed contents changed, while a shared settings menu stays valid.
func TestScopeAndSilenceCommitsExpireMemberLists(t *testing.T) {
	cases := []struct {
		name   string
		change *MenuUpdate
	}{
		{"scope", &MenuUpdate{Kind: menuKindQueue, TargetProfile: "work"}},
		{"silence", &MenuUpdate{Kind: menuKindSilence, ProfileName: "work", Silent: true}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			db := replayDB(t)
			repo := NewMenuRepository(db)
			now := fixedNow
			menus := []struct {
				name      string
				messageID int64
				state     MenuState
			}{
				{"profiles", 401, MenuState{Screen: "profiles"}},
				{"silence", 402, MenuState{Screen: "silence"}},
				{"shared", 403, MenuState{Screen: "settings_root"}},
			}
			handles := make(map[string]string, len(menus))
			messages := make(map[string]int64, len(menus))
			for _, menu := range menus {
				token := fmt.Sprintf("%-22s", tc.name+"-"+menu.name)
				handle := (tc.name + menu.name + "________")[:16]
				insertScopedMenu(t, db, token, handle, menu.messageID, menu.state, now)
				handles[menu.name], messages[menu.name] = handle, menu.messageID
			}
			resolve := func(name string) error {
				t.Helper()
				_, _, err := repo.Resolve(ctx, nil, menuCallbackPrefix+handles[name], MenuBinding{
					UserID: replayUserID, ChatID: replayChatID, MessageID: messages[name],
					Private: true, Accessible: true,
				}, now)
				return err
			}

			screens := menuListInvalidation(tc.change)
			if len(screens) == 0 {
				t.Fatalf("menuListInvalidation(%s) = none, want the member lists", tc.name)
			}
			if err := repo.Transact(ctx, func(tx *sql.Tx) error {
				return repo.ExpireScoped(ctx, tx, replayUserID, "", screens, "", now)
			}); err != nil {
				t.Fatalf("expire member lists: %v", err)
			}
			for _, name := range []string{"profiles", "silence"} {
				if err := resolve(name); !errors.Is(err, ErrMenuExpired) {
					t.Fatalf("%s list resolve = %v, want expired after a %s commit", name, err, tc.name)
				}
			}
			if err := resolve("shared"); err != nil {
				t.Fatalf("shared menu resolve = %v, want it unaffected by a %s commit", err, tc.name)
			}
		})
	}
}
