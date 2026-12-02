package telegram

import (
	"errors"
	"strings"
	"testing"

	"energy-mk/internal/apperr"
	"energy-mk/internal/schedule/model"
)

// failingSourceError carries distinctive source, region, and raw-error text so
// the isolation tests can prove none of it reaches the reply or the log.
func failingSourceError() error {
	return apperr.WrapSource("ranok", "mykolaiv", "fetch",
		errors.New("upstream 502 token=abcdef"))
}

// isolatedUnavailableText is the existing command-level unavailable copy the
// per-profile block must show when its own lookup fails.
const isolatedUnavailableText = "Дані розкладу зараз недоступні. Спробуйте пізніше."

// profileFailureLog returns the single per-profile failure log line and its
// occurrence count so tests can pin "logged once" and bounded attributes.
func profileFailureLog(t *testing.T, logs string) (string, int) {
	t.Helper()
	const marker = "telegram profile lookup failed"
	var line string
	count := 0
	for _, candidate := range strings.Split(logs, "\n") {
		if strings.Contains(candidate, marker) {
			count++
			line = candidate
		}
	}
	return line, count
}

// assertBoundedProfileFailureLog pins one bounded failure record for a
// classified source failure: fixed command, fixed-slot profile token,
// low-cardinality error class, no scope or raw error text, and no member-level
// command failure.
func assertBoundedProfileFailureLog(t *testing.T, h *harness, command, profile string) {
	t.Helper()
	assertBoundedProfileFailureLogClass(t, h, command, profile, "source")
}

// assertBoundedProfileFailureLogClass pins one bounded failure record with the
// given low-cardinality class.
func assertBoundedProfileFailureLogClass(t *testing.T, h *harness, command, profile, class string) {
	t.Helper()
	line, count := profileFailureLog(t, h.logs.String())
	if count != 1 {
		t.Fatalf("profile failure logged %d times, want 1:\n%s", count, h.logs.String())
	}
	for _, want := range []string{"command=" + command, "profile=" + profile, "error_class=" + class} {
		if !strings.Contains(line, want) {
			t.Fatalf("failure log %q lacks %q", line, want)
		}
	}
	for _, leaked := range []string{"ranok", "mykolaiv", "dnipro", "token=abcdef"} {
		if strings.Contains(line, leaked) {
			t.Fatalf("failure log leaks %q: %q", leaked, line)
		}
	}
	if strings.Contains(h.logs.String(), "telegram command failed") {
		t.Fatalf("an isolated profile failure reached the command failure log:\n%s", h.logs.String())
	}
}

// TestNowIsolatesOneProfileFailureAndRendersSiblingInOrder pins /now failure
// isolation: the failing profile shows the explicit unavailable result under
// its own label, the sibling still renders in fixed order, and the failure is
// logged once with bounded context.
func TestNowIsolatesOneProfileFailureAndRendersSiblingInOrder(t *testing.T) {
	home := Scope{Region: "mykolaiv", Operator: "mykolaivoblenergo", Queue: "1.1"}
	work := Scope{Region: "dnipro", Operator: "dnem", Queue: "2.1"}
	h := newHarness(t)
	h.profiles.active = []ScheduleProfile{{Name: "home", Scope: home}, {Name: "work", Scope: work}}
	h.status.errByScope = map[Scope]error{home: failingSourceError()}
	h.status.nowByScope = map[Scope]NowView{
		work: {Queue: "2.1", State: model.StateNoScheduledOutages, PreviousDayCovered: true},
	}
	reply := h.send(t, "/now")
	if want := "<b>Home</b>\n" + isolatedUnavailableText; !strings.Contains(reply, want) {
		t.Fatalf("reply %q lacks the labelled unavailable home block %q", reply, want)
	}
	homeAt := strings.Index(reply, "<b>Home</b>")
	workAt := strings.Index(reply, "<b>Work</b>")
	if homeAt < 0 || workAt <= homeAt {
		t.Fatalf("reply %q does not keep Home before Work after the failure", reply)
	}
	if !strings.Contains(reply, "Черга <b>2.1</b>") {
		t.Fatalf("reply %q dropped the successful work block", reply)
	}
	for _, leaked := range []string{"ranok", "mykolaivoblenergo", "token=abcdef"} {
		if strings.Contains(reply, leaked) {
			t.Fatalf("reply leaks %q: %q", leaked, reply)
		}
	}
	assertValidBotHTML(t, "isolated now", reply)
	assertBoundedProfileFailureLog(t, h, "now", "home")
}

// TestDayIsolatesOneProfileFailureAndRendersSiblingInOrder pins the same
// isolation for /day: the failed Home message carries the explicit unavailable
// result and the Work block follows with its own layout.
func TestDayIsolatesOneProfileFailureAndRendersSiblingInOrder(t *testing.T) {
	home := Scope{Region: "mykolaiv", Operator: "mykolaivoblenergo", Queue: "1.1"}
	work := Scope{Region: "dnipro", Operator: "dnem", Queue: "2.1"}
	h := newHarness(t)
	h.profiles.active = []ScheduleProfile{{Name: "home", Scope: home}, {Name: "work", Scope: work}}
	h.status.errByScope = map[Scope]error{home: failingSourceError()}
	h.status.dayByScope = map[Scope]DayView{
		work: {Queue: "2.1", Label: "2026-11-21", State: model.StateNoScheduledOutages},
	}
	reply := h.send(t, "/day")
	homeAt := strings.Index(reply, "<b>Home</b>")
	workAt := strings.Index(reply, "<b>Work</b>")
	if want := "<b>Home</b>\n" + isolatedUnavailableText; !strings.Contains(reply, want) {
		t.Fatalf("day reply %q lacks the labelled unavailable home block %q", reply, want)
	}
	if homeAt < 0 || workAt <= homeAt {
		t.Fatalf("day reply %q does not keep Home before Work after the failure", reply)
	}
	if !strings.Contains(reply[workAt:], "Черга <b>2.1</b>") {
		t.Fatalf("day reply %q dropped the successful work block", reply)
	}
	for _, leaked := range []string{"ranok", "mykolaivoblenergo", "token=abcdef"} {
		if strings.Contains(reply, leaked) {
			t.Fatalf("day reply leaks %q: %q", leaked, reply)
		}
	}
	assertValidBotHTML(t, "isolated day", reply)
	assertBoundedProfileFailureLog(t, h, "day", "home")
}

// TestTomorrowIsolatesOneProfileFailureAndRendersSiblingInOrder pins the same
// isolation for /tomorrow on the shared named loop.
func TestTomorrowIsolatesOneProfileFailureAndRendersSiblingInOrder(t *testing.T) {
	home := Scope{Region: "mykolaiv", Operator: "mykolaivoblenergo", Queue: "1.1"}
	work := Scope{Region: "dnipro", Operator: "dnem", Queue: "2.1"}
	h := newHarness(t)
	h.profiles.active = []ScheduleProfile{{Name: "home", Scope: home}, {Name: "work", Scope: work}}
	h.status.errByScope = map[Scope]error{home: failingSourceError()}
	h.status.tomorrowByScope = map[Scope]DayView{
		work: {Queue: "2.1", Label: "2026-11-22", State: model.StateNoScheduledOutages},
	}
	reply := h.send(t, "/tomorrow")
	homeAt := strings.Index(reply, "<b>Home</b>")
	workAt := strings.Index(reply, "<b>Work</b>")
	if want := "<b>Home</b>\n" + isolatedUnavailableText; !strings.Contains(reply, want) {
		t.Fatalf("tomorrow reply %q lacks the labelled unavailable home block %q", reply, want)
	}
	if homeAt < 0 || workAt <= homeAt {
		t.Fatalf("tomorrow reply %q does not keep Home before Work after the failure", reply)
	}
	if !strings.Contains(reply[workAt:], "Черга <b>2.1</b>") {
		t.Fatalf("tomorrow reply %q dropped the successful work block", reply)
	}
	assertValidBotHTML(t, "isolated tomorrow", reply)
	assertBoundedProfileFailureLog(t, h, "tomorrow", "home")
}

// TestAllIsolatesOneProfileRegionFailureAndRendersSiblingInOrder pins /all
// region isolation: the failed Home region shows the explicit unavailable
// result and the Work overview still renders from its own region.
func TestAllIsolatesOneProfileRegionFailureAndRendersSiblingInOrder(t *testing.T) {
	home := Scope{Region: "mykolaiv", Operator: "mykolaivoblenergo", Queue: "1.1"}
	work := Scope{Region: "dnipro", Operator: "dnem", Queue: "2.1"}
	h := newHarness(t)
	h.profiles.active = []ScheduleProfile{{Name: "home", Scope: home}, {Name: "work", Scope: work}}
	h.status.regionErrByID = map[model.RegionID]error{"mykolaiv": failingSourceError()}
	h.status.regionByID = map[model.RegionID]RegionSummary{
		"dnipro": {
			Region: "dnipro", RegionName: "Дніпропетровська область", Label: "2026-11-21",
			Groups: []OperatorGroup{{Operator: "dnem", OperatorName: "ДнЕМ (ДТЕК)",
				Queues: []NowView{{Queue: "2.1", State: model.StateNoScheduledOutages}}}},
		},
	}
	reply := h.send(t, "/all")
	if want := "<b>Home</b>\n" + isolatedUnavailableText; !strings.Contains(reply, want) {
		t.Fatalf("reply %q lacks the labelled unavailable home block %q", reply, want)
	}
	homeAt := strings.Index(reply, "<b>Home</b>")
	workAt := strings.Index(reply, "<b>Work</b>")
	if homeAt < 0 || workAt <= homeAt {
		t.Fatalf("reply %q does not keep Home before Work after the failure", reply)
	}
	if !strings.Contains(reply, "Дніпропетровська область") || !strings.Contains(reply, "Черга <b>2.1</b>") {
		t.Fatalf("reply %q dropped the successful work overview", reply)
	}
	for _, leaked := range []string{"ranok", "mykolaivoblenergo", "token=abcdef"} {
		if strings.Contains(reply, leaked) {
			t.Fatalf("reply leaks %q: %q", leaked, reply)
		}
	}
	assertValidBotHTML(t, "isolated all", reply)
	assertBoundedProfileFailureLog(t, h, "all", "home")
}

// TestMemberLevelProfileFailuresKeepTheExistingErrorReply pins the boundary:
// a member-level ActiveProfiles failure still returns the existing error, is
// logged once as a command failure, and never becomes a profile block.
func TestMemberLevelProfileFailuresKeepTheExistingErrorReply(t *testing.T) {
	const want = "Не вдалося виконати запит. Спробуйте пізніше."
	for _, command := range []string{"/now", "/day", "/tomorrow", "/all"} {
		t.Run(command, func(t *testing.T) {
			h := newHarness(t)
			h.profiles.activeErr = errors.New("sqlite: constraint failed at internal_table")
			parts := h.sendAll(t, command)
			if len(parts) != 1 || parts[0] != want {
				t.Fatalf("%s reply = %q, want %q", command, parts, want)
			}
			if count := strings.Count(h.logs.String(), "telegram command failed"); count != 1 {
				t.Fatalf("%s logged %d command failures, want 1:\n%s", command, count, h.logs.String())
			}
			if _, count := profileFailureLog(t, h.logs.String()); count != 0 {
				t.Fatalf("%s logged %d profile failures, want none", command, count)
			}
		})
	}
}

// unclassifiedProfileFailure is an arbitrary backend error with distinctive
// internal text so the test can prove it never reaches the reply or the log.
func unclassifiedProfileFailure() error {
	return errors.New("sqlite: constraint failed at internal_table")
}

// TestUnclassifiedProfileFailuresShowTheExplicitUnavailableState pins the
// per-profile boundary for arbitrary errors on all four schedule commands: the
// failing profile renders the existing explicit schedule-unavailable copy under
// its label, never the member-level generic command-failure copy, the failure
// is logged once with a bounded internal class, and the sibling still renders
// in fixed order.
func TestUnclassifiedProfileFailuresShowTheExplicitUnavailableState(t *testing.T) {
	home := Scope{Region: "mykolaiv", Operator: "mykolaivoblenergo", Queue: "1.1"}
	work := Scope{Region: "dnipro", Operator: "dnem", Queue: "2.1"}
	cases := []struct {
		name    string
		command string
		setup   func(*harness)
	}{
		{"now", "/now", func(h *harness) {
			h.status.errByScope = map[Scope]error{home: unclassifiedProfileFailure()}
			h.status.nowByScope = map[Scope]NowView{
				work: {Queue: "2.1", State: model.StateNoScheduledOutages, PreviousDayCovered: true},
			}
		}},
		{"day", "/day", func(h *harness) {
			h.status.errByScope = map[Scope]error{home: unclassifiedProfileFailure()}
			h.status.dayByScope = map[Scope]DayView{
				work: {Queue: "2.1", Label: "2026-11-21", State: model.StateNoScheduledOutages},
			}
		}},
		{"tomorrow", "/tomorrow", func(h *harness) {
			h.status.errByScope = map[Scope]error{home: unclassifiedProfileFailure()}
			h.status.tomorrowByScope = map[Scope]DayView{
				work: {Queue: "2.1", Label: "2026-11-22", State: model.StateNoScheduledOutages},
			}
		}},
		{"all", "/all", func(h *harness) {
			h.status.regionErrByID = map[model.RegionID]error{"mykolaiv": unclassifiedProfileFailure()}
			h.status.regionByID = map[model.RegionID]RegionSummary{
				"dnipro": {Region: "dnipro", RegionName: "Дніпропетровська область", Label: "2026-11-21",
					Groups: []OperatorGroup{{Operator: "dnem", OperatorName: "ДнЕМ (ДТЕК)",
						Queues: []NowView{{Queue: "2.1", State: model.StateNoScheduledOutages}}}}},
			}
		}},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			h := newHarness(t)
			h.profiles.active = []ScheduleProfile{
				{Name: "home", Scope: home},
				{Name: "work", Scope: work},
			}
			testCase.setup(h)
			reply := h.send(t, testCase.command)
			if want := "<b>Home</b>\n" + scheduleUnavailableText; !strings.Contains(reply, want) {
				t.Fatalf("%s reply %q lacks the labelled unavailable home block %q", testCase.command, reply, want)
			}
			if strings.Contains(reply, genericFailureText) {
				t.Fatalf("%s reply %q renders the member-level generic failure copy", testCase.command, reply)
			}
			homeAt := strings.Index(reply, "<b>Home</b>")
			workAt := strings.Index(reply, "<b>Work</b>")
			if homeAt < 0 || workAt <= homeAt {
				t.Fatalf("%s reply %q does not keep Home before Work after the failure", testCase.command, reply)
			}
			if !strings.Contains(reply[workAt:], "Черга <b>2.1</b>") {
				t.Fatalf("%s reply %q dropped the successful work block", testCase.command, reply)
			}
			if strings.Contains(reply, "internal_table") {
				t.Fatalf("%s reply leaks the raw error: %q", testCase.command, reply)
			}
			assertValidBotHTML(t, "unclassified "+testCase.name, reply)
			assertBoundedProfileFailureLogClass(t, h, strings.TrimPrefix(testCase.command, "/"), "home", "internal")
			if line, _ := profileFailureLog(t, h.logs.String()); strings.Contains(line, "internal_table") {
				t.Fatalf("%s failure log leaks the raw error: %q", testCase.command, line)
			}
		})
	}
}
