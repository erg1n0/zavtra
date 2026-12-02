package telegram

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	"energy-mk/internal/clock"
)

const (
	deletionUserID    = int64(7)
	deletionOtherID   = int64(8)
	deletionChatID    = int64(70)
	deletionOtherChat = int64(80)
)

func seedDeletionMenu(t *testing.T, repo *MenuRepository, userID, chatID, messageID int64) string {
	t.Helper()
	ctx := context.Background()
	var handle string
	err := repo.Transact(ctx, func(tx *sql.Tx) error {
		menu, err := repo.CreatePending(ctx, tx, userID, chatID,
			MenuState{Screen: "settings_root"}, typedWriteNow)
		if err != nil {
			return err
		}
		data, err := repo.Bind(ctx, tx, menu, messageID,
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

func deletionRouter(t *testing.T, db *sql.DB, menus MenuStore) *Router {
	t.Helper()
	router, err := NewRouter(RouterOptions{
		Sender:   &fakeMenuTransport{},
		Profiles: &typedWriteProfiles{db: db, view: flowView()},
		Status:   &fakeStatus{},
		Menus:    menus,
		Clock:    clock.NewFakeClock(typedWriteNow),
	})
	if err != nil {
		t.Fatalf("new router: %v", err)
	}
	return router
}

func deletionDB(t *testing.T) *sql.DB {
	t.Helper()
	db := typedWriteDB(t)
	if _, err := db.Exec(`INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (?,?,'now','now')`,
		deletionOtherID, deletionOtherChat); err != nil {
		t.Fatalf("seed unrelated user: %v", err)
	}
	return db
}

// The typed /config видалити route must record one request and remove every
// menu of the member while leaving another member's menus intact.
func TestTypedDeletionRemovesEveryMemberMenu(t *testing.T) {
	ctx := context.Background()
	db := deletionDB(t)
	repo := NewMenuRepository(db)
	seedDeletionMenu(t, repo, deletionUserID, deletionChatID, 12)
	seedDeletionMenu(t, repo, deletionUserID, deletionChatID, 13)
	otherHandle := seedDeletionMenu(t, repo, deletionOtherID, deletionOtherChat, 14)
	router := deletionRouter(t, db, repo)

	text, err := router.cmdConfig(ctx, typedWriteMessageUpdate(), []string{"видалити"})
	if err != nil {
		t.Fatalf("deletion command: %v", err)
	}
	if want := "Запит на видалення прийнято. Нові сповіщення не надсилатимуться."; text != want {
		t.Fatalf("reply = %q, want %q", text, want)
	}

	var probe string
	if err := db.QueryRow(`SELECT value FROM typed_write_probe WHERE id=?`, deletionUserID).Scan(&probe); err != nil {
		t.Fatalf("read probe: %v", err)
	}
	if probe != "delete" {
		t.Fatalf("probe = %q, want delete", probe)
	}

	assertMenuCount := func(userID int64, want int) {
		t.Helper()
		var got int
		if err := db.QueryRow(`SELECT COUNT(*) FROM telegram_menus WHERE user_id=?`, userID).Scan(&got); err != nil {
			t.Fatalf("count menus for %d: %v", userID, err)
		}
		if got != want {
			t.Fatalf("menus for user %d = %d, want %d", userID, got, want)
		}
	}
	assertMenuCount(deletionUserID, 0)
	assertMenuCount(deletionOtherID, 1)

	var orphaned int
	if err := db.QueryRow(`SELECT COUNT(*) FROM telegram_menu_buttons b
		LEFT JOIN telegram_menus m ON m.token = b.menu_token WHERE m.token IS NULL`).Scan(&orphaned); err != nil {
		t.Fatalf("count orphaned buttons: %v", err)
	}
	if orphaned != 0 {
		t.Fatalf("orphaned menu buttons = %d, want 0", orphaned)
	}

	binding := MenuBinding{UserID: deletionOtherID, ChatID: deletionOtherChat, MessageID: 14, Private: true, Accessible: true}
	if _, _, err := repo.Resolve(ctx, nil, otherHandle, binding, typedWriteNow); err != nil {
		t.Fatalf("unrelated member menu must stay usable: %v", err)
	}
}

// A failure to remove the menus must roll the recorded deletion request back so
// the member is never left with a request but live menus.
func TestTypedDeletionRollsBackWhenMenuRemovalFails(t *testing.T) {
	ctx := context.Background()
	db := deletionDB(t)
	repo := NewMenuRepository(db)
	handle := seedDeletionMenu(t, repo, deletionUserID, deletionChatID, 12)
	failure := errors.New("menu removal failed")
	router := deletionRouter(t, db, deleteFailureStore{MenuStore: repo, err: failure})

	if _, err := router.cmdConfig(ctx, typedWriteMessageUpdate(), []string{"видалити"}); !errors.Is(err, failure) {
		t.Fatalf("command error = %v, want %v", err, failure)
	}
	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM typed_write_probe WHERE id=?`, deletionUserID).Scan(&count); err != nil {
		t.Fatalf("read probe: %v", err)
	}
	if count != 0 {
		t.Fatalf("deletion request was not rolled back: %d probe rows", count)
	}
	binding := MenuBinding{UserID: deletionUserID, ChatID: deletionChatID, MessageID: 12, Private: true, Accessible: true}
	if _, _, err := repo.Resolve(ctx, nil, handle, binding, typedWriteNow); err != nil {
		t.Fatalf("menu must stay usable after rollback: %v", err)
	}
}

type deleteFailureStore struct {
	MenuStore
	err error
}

func (s deleteFailureStore) RemoveAll(context.Context, *sql.Tx, int64) error {
	return s.err
}
