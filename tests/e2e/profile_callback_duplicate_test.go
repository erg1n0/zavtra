package e2e_test

import (
	"testing"

	"energy-mk/internal/telegram"
)

// TestProfilesDuplicateCallbackCommitsOnce replays the exact queue-commit
// callback that created Work. The replay is answered as expired, edits no
// menu, and never creates a second Work profile: the profile-scoped write is
// at-most-once through the real router, store, and menu stack.
func TestProfilesDuplicateCallbackCommitsOnce(t *testing.T) {
	f := newMenuFlow(t)
	f.start(t)
	f.press(t, "set_region", "region:mykolaiv")
	f.press(t, "set_operator", "operator:mykolaivoblenergo")
	f.press(t, "set_queue", "queue:1.1")

	f.command(t, "/profiles")
	f.press(t, "add_profile", "add:work")
	f.press(t, "set_region", "region:dnipro")
	f.press(t, "set_operator", "operator:dnem")

	handle := f.handle(t, "set_queue", "queue:1.2")
	f.press(t, "set_queue", "queue:1.2")
	if got := f.profileCount(t, "work"); got != 1 {
		t.Fatalf("work profiles after first commit = %d, want 1", got)
	}

	before := len(f.api.snapshot())
	_, err := f.dispatchCallback(t, 9001, menuFlowUserID, menuFlowChatID, f.messageID, "cb-dup-scope", handle)
	if err != nil {
		t.Fatalf("duplicate callback: %v", err)
	}
	calls := f.api.snapshot()[before:]
	if got := countCallbackAnswers(calls, telegram.MenuExpiredText); got != 1 {
		t.Fatalf("duplicate callback expired answers = %d, want exactly one: %#v", got, calls)
	}
	if edits := countMenuEdits(calls); edits != 0 {
		t.Fatalf("duplicate callback edited the menu %d times: %#v", edits, calls)
	}
	if got := f.profileCount(t, "work"); got != 1 {
		t.Fatalf("work profiles after replay = %d, want 1", got)
	}
	var active int
	if err := f.db.QueryRowContext(f.ctx,
		`SELECT COUNT(*) FROM profiles WHERE user_id=? AND active=1`, menuFlowUserID).Scan(&active); err != nil {
		t.Fatalf("count active profiles: %v", err)
	}
	if active != 2 {
		t.Fatalf("active profiles after replay = %d, want Home and Work", active)
	}
}
