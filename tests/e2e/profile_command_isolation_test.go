package e2e_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"energy-mk/internal/profile"
	"energy-mk/internal/telegram"
)

// This file covers change task 4.5 through the real composed command path:
// /now, /day, /tomorrow, and /all are dispatched as Telegram updates through
// the pipeline router and answered by the real profile loop, status resolver,
// and renderers. Each profile keeps its own region and queue, a silenced
// profile is omitted, a stale source is reported only under its own label,
// and a duplicate-scope edit is rejected before any reply is rendered. The
// only fakes are the offline miyinvertor pages and the Bot API transport.

const dniproPage = "dnipro"

// newTwoRegionFixture configures Home on mykolaiv queue 1.1 and Work on
// dnipro queue 1.2, then polls both regions once so every profile has its own
// published snapshot.
func newTwoRegionFixture(t *testing.T) *fixture {
	t.Helper()
	f := newFixture(t)
	f.fake.SetPage("mykolaiv", miyPage(t, "mykolaiv", map[string]miyQueueDays{
		queueOneOne: {
			Today: &miyDay{Definite: []miyWindow{{Start: 540, End: 600}}}, // 09:00–10:00
		},
	}))
	f.fake.SetPage(dniproPage, miyPage(t, dniproPage, map[string]miyQueueDays{
		"1.2": {
			Today: &miyDay{Definite: []miyWindow{{Start: 660, End: 720}}}, // 11:00–12:00
		},
	}))
	f.configure(t)
	if _, err := f.prof.CreateNamedProfile(context.Background(), userID, profile.Work,
		profile.Scope{Region: "dnipro", Operator: "dnem", Queue: "1.2"}); err != nil {
		t.Fatalf("create Work profile: %v", err)
	}
	if err := f.pipe.PollRound(context.Background()); err != nil {
		t.Fatalf("poll both regions: %v", err)
	}
	return f
}

// commandReplies dispatches one command through the composed router and
// returns every reply message it sent, in order.
func (f *fixture) commandReplies(t *testing.T, updateID int64, text string) []string {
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
	if len(sends) <= before {
		t.Fatalf("%s sent no reply", text)
	}
	replies := make([]string, 0, len(sends)-before)
	for _, send := range sends[before:] {
		if send.ChatID != int64(chatID) {
			t.Fatalf("%s reply chat = %d, want %d", text, send.ChatID, chatID)
		}
		replies = append(replies, send.Text)
	}
	return replies
}

// replyText joins all messages of one command so cross-message assertions see
// the whole ordered answer.
func replyText(replies []string) string { return strings.Join(replies, "\n") }

// blockBetween returns the slice of text from the start marker (inclusive) to
// the end marker (exclusive), so one profile's labelled block can be inspected
// without its siblings.
func blockBetween(t *testing.T, text, start, end string) string {
	t.Helper()
	from := strings.Index(text, start)
	if from < 0 {
		t.Fatalf("reply %q does not contain %q", text, start)
	}
	rest := text[from+len(start):]
	to := strings.Index(rest, end)
	if to < 0 {
		return text[from:]
	}
	return text[from : from+len(start)+to]
}

// profileScope reads one active profile's persisted scope and silence state.
func (f *fixture) profileScope(t *testing.T, name profile.Name) (region, operator, queue string, silent bool) {
	t.Helper()
	stored, err := f.prof.ActiveProfileByName(context.Background(), userID, name)
	if err != nil {
		t.Fatalf("load %s profile: %v", name, err)
	}
	return string(stored.Region), string(stored.Operator), string(stored.Queue), stored.Pause.Active
}

// TestNamedProfilesKeepTheirOwnScopeInEveryScheduleCommand checks the
// command-level isolation guarantees of task 4.5 with two configured profiles.
func TestNamedProfilesKeepTheirOwnScopeInEveryScheduleCommand(t *testing.T) {
	f := newTwoRegionFixture(t)

	// /day renders each profile from its own queue, never the shared view scope.
	day := f.commandReplies(t, 1, "/day")
	homeDay := blockBetween(t, replyText(day), "<b>Home</b>", "<b>Work</b>")
	workDay := blockBetween(t, replyText(day), "<b>Work</b>", "\x00absent")
	if !strings.Contains(homeDay, "Черга <b>1.1</b>") || strings.Contains(homeDay, "Черга <b>1.2</b>") {
		t.Fatalf("Home /day block = %q, want queue 1.1 only", homeDay)
	}
	if !strings.Contains(homeDay, "09:00–10:00") || strings.Contains(homeDay, "11:00–12:00") {
		t.Fatalf("Home /day block = %q, want the mykolaiv window only", homeDay)
	}
	if !strings.Contains(workDay, "Черга <b>1.2</b>") || strings.Contains(workDay, "Черга <b>1.1</b>") {
		t.Fatalf("Work /day block = %q, want queue 1.2 only", workDay)
	}
	if !strings.Contains(workDay, "11:00–12:00") || strings.Contains(workDay, "09:00–10:00") {
		t.Fatalf("Work /day block = %q, want the dnipro window only", workDay)
	}

	// /now resolves the same per-profile scopes.
	now := replyText(f.commandReplies(t, 2, "/now"))
	homeNow := blockBetween(t, now, "<b>Home</b>", "<b>Work</b>")
	workNow := blockBetween(t, now, "<b>Work</b>", "\x00absent")
	if !strings.Contains(homeNow, "Черга <b>1.1</b>") || strings.Contains(homeNow, "1.2") {
		t.Fatalf("Home /now block = %q, want queue 1.1 only", homeNow)
	}
	if !strings.Contains(workNow, "Черга <b>1.2</b>") || strings.Contains(workNow, "1.1") {
		t.Fatalf("Work /now block = %q, want queue 1.2 only", workNow)
	}

	// /tomorrow keeps the labelled per-profile blocks too.
	tomorrow := replyText(f.commandReplies(t, 3, "/tomorrow"))
	homeTomorrow := blockBetween(t, tomorrow, "<b>Home</b>", "<b>Work</b>")
	workTomorrow := blockBetween(t, tomorrow, "<b>Work</b>", "\x00absent")
	if !strings.Contains(homeTomorrow, "розклад на завтра") || strings.Contains(homeTomorrow, "1.2") {
		t.Fatalf("Home /tomorrow block = %q, want its own queue", homeTomorrow)
	}
	if !strings.Contains(workTomorrow, "1.2") || strings.Contains(workTomorrow, "1.1") {
		t.Fatalf("Work /tomorrow block = %q, want queue 1.2 only", workTomorrow)
	}

	// /all overviews each profile's own region, never the sibling region.
	all := replyText(f.commandReplies(t, 4, "/all"))
	homeAll := blockBetween(t, all, "<b>Home</b>", "<b>Work</b>")
	workAll := blockBetween(t, all, "<b>Work</b>", "\x00absent")
	if !strings.Contains(homeAll, "Миколаївська область") || strings.Contains(homeAll, "Дніпропетровська") {
		t.Fatalf("Home /all block = %q, want the mykolaiv overview only", homeAll)
	}
	if !strings.Contains(workAll, "Дніпропетровська область") || strings.Contains(workAll, "Миколаївська") {
		t.Fatalf("Work /all block = %q, want the dnipro overview only", workAll)
	}
	if strings.Index(all, "<b>Home</b>") > strings.Index(all, "<b>Work</b>") {
		t.Fatalf("/all blocks out of fixed order: %q", all)
	}

	// Moving Work onto Home's exact scope is rejected by the same named-slot
	// validation the /profiles menu uses, before any command reply is rendered
	// or either row changes.
	work, err := f.prof.ActiveProfileByName(context.Background(), userID, profile.Work)
	if err != nil {
		t.Fatalf("load Work: %v", err)
	}
	sendsBefore := len(f.fake.Sent())
	err = f.prof.UpdateProfileScope(context.Background(), userID, work.ID,
		profile.Scope{Region: "mykolaiv", Operator: "mykolaivoblenergo", Queue: queueOneOne})
	if !errors.Is(err, profile.ErrProfileScopeTaken) {
		t.Fatalf("duplicate-scope edit error = %v, want %v", err, profile.ErrProfileScopeTaken)
	}
	var conflict *profile.ProfileScopeConflict
	if !errors.As(err, &conflict) || conflict.Name != profile.Home {
		t.Fatalf("conflict = %#v, want the Home profile named", conflict)
	}
	if got := len(f.fake.Sent()); got != sendsBefore {
		t.Fatalf("rejected edit rendered %d replies", got-sendsBefore)
	}
	if region, operator, queue, _ := f.profileScope(t, profile.Work); region != "dnipro" || operator != "dnem" || queue != "1.2" {
		t.Fatalf("Work scope after rejected edit = %s/%s/%s", region, operator, queue)
	}
	if region, operator, queue, _ := f.profileScope(t, profile.Home); region != "mykolaiv" || operator != "mykolaivoblenergo" || queue != "1.1" {
		t.Fatalf("Home scope after rejected edit = %s/%s/%s", region, operator, queue)
	}
	// The very next render still shows each profile's own scope.
	dayAfter := replyText(f.commandReplies(t, 5, "/day"))
	if got := blockBetween(t, dayAfter, "<b>Home</b>", "<b>Work</b>"); !strings.Contains(got, "Черга <b>1.1</b>") {
		t.Fatalf("Home /day after rejected edit = %q", got)
	}
	if got := blockBetween(t, dayAfter, "<b>Work</b>", "\x00absent"); !strings.Contains(got, "Черга <b>1.2</b>") {
		t.Fatalf("Work /day after rejected edit = %q", got)
	}
}

// TestSilencedProfileIsOmittedFromEveryScheduleCommand silences Work and
// verifies each command renders Home alone, with no Work label and no dnipro
// lookup result.
func TestSilencedProfileIsOmittedFromEveryScheduleCommand(t *testing.T) {
	f := newTwoRegionFixture(t)
	work, err := f.prof.ActiveProfileByName(context.Background(), userID, profile.Work)
	if err != nil {
		t.Fatalf("load Work: %v", err)
	}
	if _, err := f.prof.SetSilence(context.Background(), userID, work.ID, true); err != nil {
		t.Fatalf("silence Work: %v", err)
	}

	for updateID, command := range map[int64]string{10: "/now", 11: "/day", 12: "/tomorrow", 13: "/all"} {
		replies := f.commandReplies(t, updateID, command)
		text := replyText(replies)
		if strings.Contains(text, "<b>Work</b>") || strings.Contains(text, "<b>Family</b>") {
			t.Fatalf("%s rendered a silenced profile block: %q", command, text)
		}
		if !strings.Contains(text, "<b>Home</b>") {
			t.Fatalf("%s dropped the enabled Home block: %q", command, text)
		}
		if strings.Contains(text, "Дніпропетровська") {
			t.Fatalf("%s rendered the silenced profile's region: %q", command, text)
		}
	}

	// The all-silenced reply is reached only when every profile is silenced.
	if _, err := f.prof.SetSilence(context.Background(), userID, work.ID, true); err != nil {
		t.Fatalf("repeat silence Work: %v", err)
	}
	home, err := f.prof.ActiveProfileByName(context.Background(), userID, profile.Home)
	if err != nil {
		t.Fatalf("load Home: %v", err)
	}
	if _, err := f.prof.SetSilence(context.Background(), userID, home.ID, true); err != nil {
		t.Fatalf("silence Home: %v", err)
	}
	for updateID, command := range map[int64]string{20: "/now", 21: "/day", 22: "/tomorrow", 23: "/all"} {
		text := replyText(f.commandReplies(t, updateID, command))
		if text != "Усі профілі вимкнено. Увімкніть потрібний профіль через /silence." {
			t.Fatalf("%s all-silenced reply = %q", command, text)
		}
	}
}

// TestStaleSourceIsReportedOnlyUnderItsOwnProfile ages the dnipro source past
// the fetch-recency limit while mykolaiv is refetched, and verifies the stale
// state appears only inside the Work block.
func TestStaleSourceIsReportedOnlyUnderItsOwnProfile(t *testing.T) {
	f := newTwoRegionFixture(t)
	work, err := f.prof.ActiveProfileByName(context.Background(), userID, profile.Work)
	if err != nil {
		t.Fatalf("load Work: %v", err)
	}
	if _, err := f.prof.SetSilence(context.Background(), userID, work.ID, false); err != nil {
		t.Fatalf("enable Work: %v", err)
	}

	// Drop the dnipro operator page and poll 20 minutes later: mykolaiv is
	// refetched successfully, dnipro keeps its 08:00 last success and becomes
	// stale under the configured 15-minute fetch recency. The failing operator
	// is the expected outcome of this round.
	f.fake.RemovePage(dniproPage)
	f.now.Set(kyiv(t, 8, 20))
	if err := f.pipe.PollRound(context.Background()); err == nil {
		t.Fatalf("poll with the dnipro page removed succeeded, want the operator failure")
	}

	day := replyText(f.commandReplies(t, 30, "/day"))
	homeDay := blockBetween(t, day, "<b>Home</b>", "<b>Work</b>")
	workDay := blockBetween(t, day, "<b>Work</b>", "\x00absent")
	if strings.Contains(homeDay, "застаріли") {
		t.Fatalf("Home /day inherited the stale Work source: %q", homeDay)
	}
	if !strings.Contains(homeDay, "09:00–10:00") || !strings.Contains(homeDay, "Оновлено: 08:20") {
		t.Fatalf("Home /day block = %q, want the fresh mykolaiv timeline", homeDay)
	}
	if !strings.Contains(workDay, "Черга <b>1.2</b>") || !strings.Contains(workDay, "дані джерела застаріли") {
		t.Fatalf("Work /day block = %q, want the stale sentence under queue 1.2", workDay)
	}

	now := replyText(f.commandReplies(t, 31, "/now"))
	homeNow := blockBetween(t, now, "<b>Home</b>", "<b>Work</b>")
	workNow := blockBetween(t, now, "<b>Work</b>", "\x00absent")
	if strings.Contains(homeNow, "застаріли") {
		t.Fatalf("Home /now inherited the stale Work source: %q", homeNow)
	}
	if !strings.Contains(workNow, "Черга <b>1.2</b>") || !strings.Contains(workNow, "застаріли") {
		t.Fatalf("Work /now block = %q, want the stale sentence under queue 1.2", workNow)
	}

	all := replyText(f.commandReplies(t, 32, "/all"))
	homeAll := blockBetween(t, all, "<b>Home</b>", "<b>Work</b>")
	workAll := blockBetween(t, all, "<b>Work</b>", "\x00absent")
	if strings.Contains(homeAll, "дані застаріли") {
		t.Fatalf("Home /all inherited the stale dnipro source: %q", homeAll)
	}
	if !strings.Contains(homeAll, "Миколаївська область") || !strings.Contains(homeAll, "09:00–10:00") {
		t.Fatalf("Home /all block = %q, want the fresh mykolaiv overview", homeAll)
	}
	if !strings.Contains(workAll, "Дніпропетровська область") || !strings.Contains(workAll, "Черга <b>1.2</b> — стан невідомий: дані застаріли") {
		t.Fatalf("Work /all block = %q, want the stale dnipro queue row", workAll)
	}
}

// TestMemberWithOnlyHomeRendersOneBlock confirms a member with only Home keeps
// exactly one labelled block and never fabricates Work or Family sections.
func TestMemberWithOnlyHomeRendersOneBlock(t *testing.T) {
	f := newFixture(t)
	f.configure(t)
	if err := f.pipe.PollRound(context.Background()); err != nil {
		t.Fatalf("poll: %v", err)
	}

	for updateID, command := range map[int64]string{40: "/now", 41: "/day", 42: "/tomorrow", 43: "/all"} {
		text := replyText(f.commandReplies(t, updateID, command))
		if !strings.HasPrefix(text, "<b>Home</b>\n") {
			t.Fatalf("%s reply = %q, want the Home label first", command, text)
		}
		for _, absent := range []string{"<b>Work</b>", "<b>Family</b>", "Дніпропетровська"} {
			if strings.Contains(text, absent) {
				t.Fatalf("%s reply = %q, contains %q for a Home-only member", command, text, absent)
			}
		}
	}
}
