package e2e_test

import (
	"testing"

	"energy-mk/internal/telegram"
)

const (
	// silenceOpenText is the /silence screen for enabled Home and silent Work.
	silenceOpenText = "<b>Тиша сповіщень</b>\n\n" +
		"Home: 🔔 увімкнено\n" +
		"Work: 🔕 вимкнено\n" +
		"Натисніть профіль, щоб перемкнути тишу. Тихі години не змінюються."
	// silenceHomeOffText is the same screen after Home becomes silent.
	silenceHomeOffText = "<b>Тиша сповіщень</b>\n\n" +
		"Home: 🔕 вимкнено\n" +
		"Work: 🔕 вимкнено\n" +
		"Натисніть профіль, щоб перемкнути тишу. Тихі години не змінюються."
	// silenceWorkOnText is the screen after Work is enabled while Home stays silent.
	silenceWorkOnText = "<b>Тиша сповіщень</b>\n\n" +
		"Home: 🔕 вимкнено\n" +
		"Work: 🔔 увімкнено\n" +
		"Натисніть профіль, щоб перемкнути тишу. Тихі години не змінюються."
	// silenceBothOnText is the screen with both profiles enabled.
	silenceBothOnText = "<b>Тиша сповіщень</b>\n\n" +
		"Home: 🔔 увімкнено\n" +
		"Work: 🔔 увімкнено\n" +
		"Натисніть профіль, щоб перемкнути тишу. Тихі години не змінюються."
)

func requireQuietHours(t *testing.T, f *menuFlow, start, end string) {
	t.Helper()
	for _, name := range []string{"home", "work"} {
		got := f.silenceProfile(t, name)
		if got.dndStart.String != start || got.dndEnd.String != end {
			t.Fatalf("%s quiet hours = %+v, want %s–%s unchanged", name, got, start, end)
		}
	}
}

// TestSilenceCallbackEditsExactStatusTextAndActionLabels drives the real
// /silence keyboard through one message in the member's exact live sequence:
// Home enabled -> Home silenced -> the newly issued Home action re-enables it.
// After each commit it asserts the exact edited message text, the current-state
// labels, the durable per-profile silence state, and unchanged
// quiet hours. The newly issued handle is resolved from the advanced revision,
// so a stale keyboard cannot pass this test.
func TestSilenceCallbackEditsExactStatusTextAndActionLabels(t *testing.T) {
	f := newSilenceFlow(t)
	f.command(t, "/silence")
	if got := f.lastSendText(t); got != silenceOpenText {
		t.Fatalf("opened silence text = %q, want %q", got, silenceOpenText)
	}
	quietStart := f.silenceProfile(t, "home").dndStart.String
	quietEnd := f.silenceProfile(t, "home").dndEnd.String

	// Enabled -> silenced: press the action button that silences Home.
	f.press(t, "set_profile_silence", "home:off")
	if got := f.lastEditText(t); got != silenceHomeOffText {
		t.Fatalf("edited text after home:off = %q, want %q", got, silenceHomeOffText)
	}
	requireLabels(t, f.keyboardLabels(t), "🔕 Home", "🔕 Work")
	if got := f.silenceProfile(t, "home"); got.enabled != 0 || got.paused.Valid {
		t.Fatalf("home durable state = %+v, want notifications off and no resume time", got)
	}
	if got := f.silenceProfile(t, "work"); got.enabled != 0 {
		t.Fatalf("work durable state changed by home toggle: %+v", got)
	}
	requireQuietHours(t, f, quietStart, quietEnd)

	// Silenced -> enabled: press the newly issued Home action on the same
	// message and prove the edited text reports the committed state.
	f.press(t, "set_profile_silence", "home:on")
	if got := f.lastEditText(t); got != silenceOpenText {
		t.Fatalf("edited text after home:on = %q, want %q", got, silenceOpenText)
	}
	requireLabels(t, f.keyboardLabels(t), "🔔 Home", "🔕 Work")
	if got := f.silenceProfile(t, "home"); got.enabled != 1 || got.paused.Valid {
		t.Fatalf("home durable state after re-enable = %+v, want notifications on and no resume time", got)
	}
	if got := f.silenceProfile(t, "work"); got.enabled != 0 {
		t.Fatalf("work durable state changed by home re-enable: %+v", got)
	}
	requireQuietHours(t, f, quietStart, quietEnd)

	// The independent Work toggle still renders from persisted state.
	f.press(t, "set_profile_silence", "work:on")
	if got := f.lastEditText(t); got != silenceBothOnText {
		t.Fatalf("edited text after work:on = %q, want %q", got, silenceBothOnText)
	}
	requireLabels(t, f.keyboardLabels(t), "🔔 Home", "🔔 Work")
	if got := f.silenceProfile(t, "work"); got.enabled != 1 || got.paused.Valid {
		t.Fatalf("work durable state = %+v, want notifications on and no resume time", got)
	}
	if got := f.silenceProfile(t, "home"); got.enabled != 1 {
		t.Fatalf("home durable state changed by work toggle: %+v", got)
	}
	requireQuietHours(t, f, quietStart, quietEnd)
}

// TestSilenceInterleavedMenusExpireOlderHandleAndRenderPersistedState opens
// /silence twice, keeps the first message's handle, and proves the older
// message is expired without an edit or write while the newer message acts on
// the committed state. A wrong-status edit from a stale snapshot would fail
// the exact text assertions after the toggle.
func TestSilenceInterleavedMenusExpireOlderHandleAndRenderPersistedState(t *testing.T) {
	f := newSilenceFlow(t)
	f.command(t, "/silence")
	olderMessageID := f.messageID
	olderHandle := f.handle(t, "set_profile_silence", "home:off")
	quietStart := f.silenceProfile(t, "home").dndStart.String
	quietEnd := f.silenceProfile(t, "home").dndEnd.String
	if got := f.lastSendText(t); got != silenceOpenText {
		t.Fatalf("first silence text = %q, want %q", got, silenceOpenText)
	}

	// Reopening /silence replaces only the same screen group; the first
	// message keeps its pixels but its handles are dead.
	f.command(t, "/silence")
	newerMessageID := f.messageID
	if newerMessageID == olderMessageID {
		t.Fatalf("second /silence bound the same message id %d", newerMessageID)
	}
	if got := f.lastSendText(t); got != silenceOpenText {
		t.Fatalf("second silence text = %q, want %q", got, silenceOpenText)
	}

	f.updateID++
	calls, err := f.dispatchCallback(t, f.updateID, menuFlowUserID, menuFlowChatID,
		olderMessageID, "cbq-old-silence", olderHandle)
	if err != nil {
		t.Fatalf("dispatch older silence handle: %v", err)
	}
	if got := countCallbackAnswers(calls, telegram.MenuExpiredText); got != 1 {
		t.Fatalf("older handle expired answers = %d, want 1; calls = %#v", got, calls)
	}
	if edits := countMenuEdits(calls); edits != 0 {
		t.Fatalf("older handle edited the stale message %d times, want none", edits)
	}
	if got := f.silenceProfile(t, "home"); got.enabled != 1 {
		t.Fatalf("home changed by expired older handle: %+v", got)
	}

	// The newer message still acts, and its edit must show the committed state.
	f.press(t, "set_profile_silence", "home:off")
	if got := f.lastEditText(t); got != silenceHomeOffText {
		t.Fatalf("newer menu edited text after home:off = %q, want %q", got, silenceHomeOffText)
	}
	requireLabels(t, f.keyboardLabels(t), "🔕 Home", "🔕 Work")
	if got := f.silenceProfile(t, "home"); got.enabled != 0 || got.paused.Valid {
		t.Fatalf("home durable state = %+v, want notifications off and no resume time", got)
	}
	requireQuietHours(t, f, quietStart, quietEnd)

	// The older handle stays expired even after the newer message advanced.
	f.updateID++
	calls, err = f.dispatchCallback(t, f.updateID, menuFlowUserID, menuFlowChatID,
		olderMessageID, "cbq-old-silence-replay", olderHandle)
	if err != nil {
		t.Fatalf("dispatch older silence handle after toggle: %v", err)
	}
	if got := countCallbackAnswers(calls, telegram.MenuExpiredText); got != 1 {
		t.Fatalf("older handle replay answers = %d, want 1; calls = %#v", got, calls)
	}
	if edits := countMenuEdits(calls); edits != 0 {
		t.Fatalf("older handle replay edited %d messages, want none", edits)
	}
	if got := f.silenceProfile(t, "home"); got.enabled != 0 {
		t.Fatalf("home changed by older replay: %+v", got)
	}

	// And the newer message re-renders the persisted state in the other
	// direction through the handle it issued after the toggle.
	f.press(t, "set_profile_silence", "home:on")
	if got := f.lastEditText(t); got != silenceOpenText {
		t.Fatalf("newer menu edited text after home:on = %q, want %q", got, silenceOpenText)
	}
	requireLabels(t, f.keyboardLabels(t), "🔔 Home", "🔕 Work")
	if got := f.silenceProfile(t, "home"); got.enabled != 1 || got.paused.Valid {
		t.Fatalf("home durable state after re-enable = %+v, want notifications on", got)
	}
	requireQuietHours(t, f, quietStart, quietEnd)
}

// TestSilenceFailedEditKeepsCommittedStateAndExpiresStaleButton proves the
// other live half of the report: when Telegram rejects the edit after the
// commit, the persisted state is still truth, the notice says so, and the
// stale message's button is answered as expired instead of silently acting
// on a render that never reached the member.
func TestSilenceFailedEditKeepsCommittedStateAndExpiresStaleButton(t *testing.T) {
	f := newSilenceFlow(t)
	f.command(t, "/silence")
	handle := f.handle(t, "set_profile_silence", "home:off")
	quietStart := f.silenceProfile(t, "home").dndStart.String
	quietEnd := f.silenceProfile(t, "home").dndEnd.String

	f.api.failEdits = 1
	f.press(t, "set_profile_silence", "home:off")
	if got := f.lastSendText(t); got != telegram.MenuSavedEditFailedText {
		t.Fatalf("failure notice = %q, want %q", got, telegram.MenuSavedEditFailedText)
	}
	if got := f.silenceProfile(t, "home"); got.enabled != 0 || got.paused.Valid {
		t.Fatalf("home durable state = %+v, want the committed silence", got)
	}
	requireQuietHours(t, f, quietStart, quietEnd)

	// The visible message still shows the pre-commit keyboard; pressing that
	// stale handle must not apply anything a second time.
	f.updateID++
	calls, err := f.dispatchCallback(t, f.updateID, menuFlowUserID, menuFlowChatID,
		f.messageID, "cbq-stale-after-failed-edit", handle)
	if err != nil {
		t.Fatalf("dispatch stale handle: %v", err)
	}
	if got := countCallbackAnswers(calls, telegram.MenuExpiredText); got != 1 {
		t.Fatalf("stale handle answers = %d, want 1; calls = %#v", got, calls)
	}
	if edits := countMenuEdits(calls); edits != 0 {
		t.Fatalf("stale handle edited %d messages, want none", edits)
	}
	if got := f.silenceProfile(t, "home"); got.enabled != 0 {
		t.Fatalf("stale handle changed home: %+v", got)
	}

	// Reopening /silence is the recovery path and shows the committed state.
	f.command(t, "/silence")
	if got := f.lastSendText(t); got != silenceHomeOffText {
		t.Fatalf("reopened silence text = %q, want %q", got, silenceHomeOffText)
	}
}
