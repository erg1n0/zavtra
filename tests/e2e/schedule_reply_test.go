package e2e_test

import (
	"context"
	"testing"

	"energy-mk/internal/telegram"
)

// TestMiyinvertorScheduleRepliesThroughBot covers the operator-facing schedule
// path end to end: one offline miyinvertor fixture is fetched by the real
// poller, normalized into snapshots, and answered by the existing bot router,
// resolver, and renderer. The published queue 1.1 day renders its definite and
// possible windows; an absent tomorrow is reported as unavailable instead of an
// all-clear. Only the miyinvertor origin and the fake Bot API are contacted.
func TestMiyinvertorScheduleRepliesThroughBot(t *testing.T) {
	f := newFixture(t)
	f.fake.SetPage("mykolaiv", miyPage(t, "mykolaiv", map[string]miyQueueDays{
		queueOneOne: {
			Today: &miyDay{
				Definite: []miyWindow{{Start: 540, End: 600}}, // 09:00–10:00
				Possible: []miyWindow{{Start: 630, End: 660}}, // 10:30–11:00
			},
			Tomorrow: &miyDay{Absent: true},
		},
	}))
	f.configure(t)

	f.now.Set(kyiv(t, 8, 0))
	if err := f.pipe.PollRound(context.Background()); err != nil {
		t.Fatalf("poll miyinvertor fixture: %v", err)
	}

	day := f.commandReply(t, 1, "/day")
	// The previous Kyiv day never appeared in the pulled fixture, so the
	// selected day renders only known-interval gaps: one interior green row
	// between the definite and possible windows and one trailing green row.
	wantDay := "<b>Home</b>\n" + "Черга <b>1.1</b> розклад на сьогодні (2026-11-17):\n" +
		"• 🔴 <b>+</b> 09:00–10:00\n" +
		"• 🟢 <b>+</b> 10:00–10:30\n" +
		"• 🟡 <b>+</b> 10:30–11:00\n" +
		"• 🟢 <b>+</b> 11:00–00:00\n\n" +
		"Оновлено: 08:00"
	if day != wantDay {
		t.Fatalf("/day reply = %q, want %q", day, wantDay)
	}

	tomorrow := f.commandReply(t, 2, "/tomorrow")
	wantTomorrow := "<b>Home</b>\n" + "Черга <b>1.1</b> розклад на завтра (2026-11-18): стан розкладу невідомий.\n\nОновлено: 08:00"
	if tomorrow != wantTomorrow {
		t.Fatalf("/tomorrow reply = %q, want %q", tomorrow, wantTomorrow)
	}

	// Only the miyinvertor origin supplied schedule data; the retired Ranok
	// source was never requested and no fixture page was missing.
	if got := f.fake.RanokRequests(); got != 0 {
		t.Fatalf("Ranok requests = %d, want 0", got)
	}
	if missing := f.fake.MissingPages(); len(missing) != 0 {
		t.Fatalf("missing miyinvertor fixture pages = %v, want none", missing)
	}
	hosts := f.fake.Hosts()
	if hosts[miyHost] == 0 {
		t.Fatalf("miyinvertor requests = 0, want every configured operator page fetched")
	}
	for host, count := range hosts {
		if host != miyHost && host != "api.telegram.org" {
			t.Fatalf("unexpected request host %q (%d requests)", host, count)
		}
		if count == 0 {
			t.Fatalf("host %q recorded zero requests", host)
		}
	}
}

// commandReply dispatches one normal bot command through the real composed
// router and returns the single reply text recorded by the fake Bot API.
func (f *fixture) commandReply(t *testing.T, updateID int64, text string) string {
	t.Helper()
	before := len(f.fake.Sent())
	update := telegram.Update{
		UpdateID: updateID,
		Message: &telegram.Message{
			MessageID: updateID,
			From: &telegram.User{
				ID: int64(userID), FirstName: "Тест", Username: "trial", LanguageCode: "uk",
			},
			Chat: telegram.Chat{ID: int64(chatID), Type: "private"},
			Text: text,
			Date: f.now.Now().Unix(),
		},
	}
	if err := f.pipe.HandleUpdate(context.Background(), update); err != nil {
		t.Fatalf("dispatch %s: %v", text, err)
	}
	sends := f.fake.Sent()
	if len(sends) != before+1 {
		t.Fatalf("%s sends = %+v, want exactly one reply", text, sends[before:])
	}
	if got := sends[before].ChatID; got != int64(chatID) {
		t.Fatalf("%s reply chat = %d, want %d", text, got, chatID)
	}
	return sends[before].Text
}
