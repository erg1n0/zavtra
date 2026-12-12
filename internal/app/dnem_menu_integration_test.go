package app

import (
	"context"
	"database/sql"
	"net/http"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/store"
	"energy-mk/internal/telegram"
)

func replaceDNEMMenuPublication(t *testing.T, db *sql.DB, at time.Time, digest string, queues ...string) {
	t.Helper()
	ctx := context.Background()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if err := store.ReplaceDNEMPublication(ctx, tx, store.DNEMPublication{Source: "miyinvertor", Region: "dnipro", Operator: "dnem", Digest: digest, FetchedAt: at, QueueIDs: queues}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

func TestDynamicDNEMMenuCallbacksSurviveRestartAndRemoval(t *testing.T) {
	f := newPipelineFixture(t)
	ctx := context.Background()
	const userID int64 = 9101
	replaceDNEMMenuPublication(t, f.db, f.now.Now(), "first", "9.7", "2.5")
	f.dispatchText(t, userID, "/start")
	f.press(t, userID, "set_region", "region:dnipro")
	f.press(t, userID, "set_operator", "operator:dnem")
	f.currentHandle(t, userID, "set_queue", "queue:9.7")
	f.currentHandle(t, userID, "set_queue", "queue:2.5")
	f.press(t, userID, "set_queue", "queue:9.7")

	// A later complete publication removes 9.7 but leaves the profile intact.
	replaceDNEMMenuPublication(t, f.db, f.now.Now().Add(time.Minute), "second", "2.5", "9.8")
	pipe, err := NewPipeline(ctx, PipelineDeps{Config: pipelineConfig(t), DB: f.db, Clock: f.now, HTTPClient: &http.Client{Transport: f.fake}})
	if err != nil {
		t.Fatalf("restart pipeline: %v", err)
	}
	f.pipe = pipe
	reply := f.dispatchText(t, userID, "/profiles")
	if !strings.Contains(reply, "9.7") || !strings.Contains(reply, "недоступна") {
		t.Fatalf("removed queue must remain visible as unavailable: %q", reply)
	}
	if got := countRows(t, f.db, `SELECT COUNT(*) FROM profiles WHERE user_id = ? AND active = 1 AND region_id = 'dnipro' AND operator_id = 'dnem' AND queue_key = '9.7'`, userID); got != 1 {
		t.Fatalf("retained exact selection count = %d, want 1", got)
	}

	// A new member sees the persisted replacement, not historical mappings.
	const otherID int64 = 9102
	f.dispatchText(t, otherID, "/start")
	f.press(t, otherID, "set_region", "region:dnipro")
	f.press(t, otherID, "set_operator", "operator:dnem")
	f.currentHandle(t, otherID, "set_queue", "queue:9.8")
	f.currentHandle(t, otherID, "set_queue", "queue:2.5")
	var removed int
	if err := f.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM telegram_menu_buttons WHERE menu_token = (SELECT token FROM telegram_menus WHERE user_id=? ORDER BY created_at DESC, rowid DESC LIMIT 1) AND action='set_queue' AND target='queue:9.7'`, otherID).Scan(&removed); err != nil {
		t.Fatal(err)
	}
	if removed != 0 {
		t.Fatal("removed queue offered to new member")
	}

	// An issued callback cannot select a queue removed after the menu was rendered.
	handle := f.currentHandle(t, otherID, "set_queue", "queue:9.8")
	_, _, messageID := f.currentMenu(t, otherID)
	replaceDNEMMenuPublication(t, f.db, f.now.Now().Add(2*time.Minute), "third", "2.5")
	f.updateID++
	if err := f.pipe.HandleUpdate(ctx, telegram.Update{UpdateID: f.updateID, CallbackQuery: &telegram.CallbackQuery{ID: "removed-callback", From: &telegram.User{ID: otherID}, Message: &telegram.Message{MessageID: messageID, Chat: telegram.Chat{ID: otherID, Type: "private"}, Date: f.now.Now().Unix()}, Data: "v1:" + handle}}); err != nil {
		t.Fatalf("removed callback: %v", err)
	}
	f.fake.mu.Lock()
	answers := append([]string(nil), f.fake.answerTexts...)
	f.fake.mu.Unlock()
	if len(answers) == 0 || answers[len(answers)-1] != "Цей варіант більше недоступний. Відкрийте /profiles або /config для оновлених варіантів." {
		t.Fatalf("removed choice answers = %v, want the unavailable explanation", answers)
	}
	if got := countRows(t, f.db, `SELECT COUNT(*) FROM profiles WHERE user_id = ? AND active = 1`, otherID); got != 0 {
		t.Fatalf("removed callback created %d profiles", got)
	}
}
