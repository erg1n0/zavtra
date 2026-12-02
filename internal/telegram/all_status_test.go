package telegram

import (
	"strings"
	"testing"
	"time"
	"unicode/utf16"

	"energy-mk/internal/schedule/model"
)

func definite(start, end string) *IntervalView {
	return &IntervalView{StartLocal: start, EndLocal: end, Certainty: model.CertaintyDefinite}
}

func possible(start, end string) *IntervalView {
	return &IntervalView{StartLocal: start, EndLocal: end, Certainty: model.CertaintyPossible}
}

// TestQueueStatusText covers the /all status projection: exactly one compact
// status body per queue, definite current before possible current, both kept
// when simultaneous, green only for fresh published data with nothing current,
// and a later window appended to the same row.
func TestQueueStatusText(t *testing.T) {
	cases := []struct {
		name        string
		view        NowView
		want        string
		notContains []string
	}{
		{
			name: "definite current with next",
			view: NowView{State: model.StateScheduled, Current: definite("14:00", "16:00"), Next: definite("19:00", "21:00")},
			want: "🔴 · до 16:00 · наступне: 🔴 19:00–21:00",
		},
		{
			name: "definite current without next",
			view: NowView{State: model.StateScheduled, Current: definite("14:00", "16:00")},
			want: "🔴 · до 16:00",
		},
		{
			name: "definite current wins over possible current and keeps both",
			view: NowView{State: model.StateScheduled, Current: definite("14:00", "16:00"), PossibleCurrent: possible("15:00", "17:00")},
			want: "🔴 · до 16:00 · 🟡 · до 17:00",
		},
		{
			name: "definite and possible current with earliest later window",
			view: NowView{
				State:           model.StateScheduled,
				Current:         definite("14:00", "16:00"),
				PossibleCurrent: possible("15:00", "17:00"),
				Next:            definite("19:00", "21:00"),
				NextPossible:    possible("22:00", "23:00"),
			},
			want: "🔴 · до 16:00 · 🟡 · до 17:00 · наступне: 🔴 19:00–21:00",
		},
		{
			name: "possible current only",
			view: NowView{State: model.StateScheduled, PossibleCurrent: possible("15:00", "17:00")},
			want: "🟡 · до 17:00",
		},
		{
			name: "possible current with next",
			view: NowView{State: model.StateScheduled, PossibleCurrent: possible("15:00", "17:00"), Next: definite("19:00", "21:00")},
			want: "🟡 · до 17:00 · наступне: 🔴 19:00–21:00",
		},
		{
			name: "green with a later window",
			view: NowView{State: model.StateScheduled, Next: definite("19:00", "21:00")},
			want: "🟢 · наступне: 🔴 19:00–21:00",
		},
		{
			name: "green with a possible later window",
			view: NowView{State: model.StateScheduled, NextPossible: possible("19:00", "21:00")},
			want: "🟢 · наступне: 🟡 можливе 19:00–21:00",
		},
		{
			name: "fresh day with no intervals is green",
			view: NowView{State: model.StateNoScheduledOutages},
			want: "🟢",
		},
		{
			name: "fresh scheduled day with only past intervals is green",
			view: NowView{State: model.StateScheduled},
			want: "🟢",
		},
		{
			name:        "stale data is never green",
			view:        NowView{State: model.StateUnknown, Stale: true},
			want:        "стан невідомий: дані застаріли",
			notContains: []string{"🟢", "🔴", "🟣", "🟡", "не заплановано"},
		},
		{
			name:        "unknown data is never green",
			view:        NowView{State: model.StateUnknown},
			want:        "стан невідомий",
			notContains: []string{"🟢", "🔴", "🟣", "🟡", "не заплановано"},
		},
		{
			name:        "zero publication state is unknown rather than green",
			view:        NowView{},
			want:        "стан невідомий",
			notContains: []string{"🟢", "не заплановано"},
		},
		{
			name:        "unpublished data is never green",
			view:        NowView{State: model.StateUnpublished},
			want:        "розклад не опубліковано",
			notContains: []string{"🟢", "🔴", "🟣", "🟡", "не заплановано"},
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			got := queueStatusText(testCase.view)
			if got != testCase.want {
				t.Fatalf("status = %q, want %q", got, testCase.want)
			}
			for _, forbidden := range testCase.notContains {
				if strings.Contains(got, forbidden) {
					t.Fatalf("status %q contains forbidden %q", got, forbidden)
				}
			}
		})
	}
}

// TestQueueStatusTextKeepsCurrentAndNextCertainties checks independent markers.
func TestQueueStatusTextKeepsCurrentAndNextCertainties(t *testing.T) {
	got := queueStatusText(NowView{
		State:           model.StateScheduled,
		PossibleCurrent: possible("14:00", "16:00"),
		Next:            definite("19:00", "21:00"),
	})
	if got != "🟡 · до 16:00 · наступне: 🔴 19:00–21:00" {
		t.Fatalf("status = %q", got)
	}
}

// TestRenderRegionMatchesApprovedLayout pins the approved compact structure:
// one bold region/date header, bold operator sections only for a multi-operator
// region, exactly one bold row per queue, one legend line, and a source-free
// update line without a city suffix.
func TestRenderRegionMatchesApprovedLayout(t *testing.T) {
	fetchedAt := time.Date(2026, 11, 21, 12, 20, 0, 0, time.UTC)
	text := renderRegion(RegionSummary{
		Region:     "dnipro",
		RegionName: "Дніпропетровська область",
		Label:      "2026-11-21",
		FetchedAt:  fetchedAt,
		Groups: []OperatorGroup{
			{Operator: "dnem", OperatorName: "ДнЕМ (ДТЕК)", Queues: []NowView{
				{Queue: "2.2", State: model.StateScheduled, Current: definite("14:00", "16:00"), Next: definite("19:00", "21:00")},
				{Queue: "3.1", State: model.StateScheduled, PossibleCurrent: possible("15:00", "17:00")},
			}},
			{Operator: "tsek", OperatorName: "ЦЕК", Queues: []NowView{
				{Queue: "1.1", State: model.StateNoScheduledOutages},
			}},
		},
	})

	want := strings.Join([]string{
		"<b>Дніпропетровська область · 21.11.2026</b>",
		"<b>ДнЕМ (ДТЕК)</b>",
		"Черга <b>2.2</b> — 🔴 · до 16:00 · наступне: 🔴 19:00–21:00",
		"Черга <b>3.1</b> — 🟡 · до 17:00",
		"<b>ЦЕК</b>",
		"Черга <b>1.1</b> — 🟢",
		"",
		"Оновлено: 14:20",
	}, "\n")
	if text != want {
		t.Fatalf("region text:\n%s\nwant:\n%s", text, want)
	}
	if strings.Contains(text, "🔴 відключення · 🟣 можливе · 🟢 живлення · 🟡 наступне") {
		t.Fatalf("region text repeats the legend line:\n%s", text)
	}
	if strings.Contains(text, "(Київ)") {
		t.Fatalf("region update line has a city suffix:\n%s", text)
	}
	assertValidBotHTML(t, "region", text)
	// The update line always uses the report's fetch time; a queue snapshot
	// publication time must never replace it.
	published := renderSnapshotRef("2026-11-21", time.Date(2026, 11, 21, 9, 30, 0, 0, time.UTC))
	got := renderRegion(RegionSummary{
		RegionName: "Дніпропетровська область",
		Label:      "2026-11-21",
		FetchedAt:  fetchedAt,
		Groups:     []OperatorGroup{{Queues: []NowView{{Queue: "1.1", State: model.StateNoScheduledOutages, Snapshot: published}}}},
	})
	if strings.Contains(got, "11:30") {
		t.Fatalf("region update line uses the publication time:\n%s", got)
	}
	if !strings.HasSuffix(got, "\n\nОновлено: 14:20") {
		t.Fatalf("region update line is not the fetch time:\n%s", got)
	}
}

// TestRenderRegionUsesNeutralCatalogFallbacks covers a missing region or
// operator name and an unparsable date label: no internal identifier, source
// name, or long status sentence may leak into the report.
func TestRenderRegionUsesNeutralCatalogFallbacks(t *testing.T) {
	text := renderRegion(RegionSummary{
		Region: "dnipro",
		Label:  "не дата",
		Groups: []OperatorGroup{
			{Operator: "dnem", Queues: []NowView{{Queue: "1.1", State: model.StateUnpublished}}},
			{Operator: "tsek", OperatorName: "ЦЕК", Queues: []NowView{{Queue: "1.2", State: model.StateUnknown}}},
		},
	})
	for _, want := range []string{"<b>Обраний регіон · не дата</b>", "<b>Оператор без назви</b>", "Черга <b>1.1</b> — розклад не опубліковано", "Черга <b>1.2</b> — стан невідомий", "<b>ЦЕК</b>"} {
		if !strings.Contains(text, want) {
			t.Fatalf("region text %q does not contain %q", text, want)
		}
	}
	for _, forbidden := range []string{"dnipro", "dnem", "tsek", "Ranok", "Джерело", "Зараз відключення", "не заплановано"} {
		if strings.Contains(text, forbidden) {
			t.Fatalf("region text leaks %q:\n%s", forbidden, text)
		}
	}
	assertValidBotHTML(t, "region fallbacks", text)
}

// TestRenderRegionSingleOperatorHasNoOperatorHeader keeps one row per queue and
// drops the operator heading for a single-operator region.
func TestRenderRegionSingleOperatorHasNoOperatorHeader(t *testing.T) {
	text := renderRegion(RegionSummary{
		Region:     "mykolaiv",
		RegionName: "Миколаївська область",
		Label:      "2026-11-21",
		Groups: []OperatorGroup{{
			Operator: "mykolaivoblenergo", OperatorName: "Миколаївобленерго",
			Queues: []NowView{{Queue: "1.1", State: model.StateScheduled, Next: definite("19:00", "21:00")}},
		}},
	})
	if strings.Contains(text, "Миколаївобленерго") {
		t.Fatalf("single-operator report prints an operator header:\n%s", text)
	}
	if !strings.Contains(text, "Черга <b>1.1</b> — 🟢 · наступне: 🔴 19:00–21:00") {
		t.Fatalf("queue entry is not one compact row:\n%s", text)
	}
	if strings.Count(text, "Черга <b>1.1</b>") != 1 {
		t.Fatalf("queue is not rendered exactly once:\n%s", text)
	}
}

// maxDniproSummary is the largest enabled trial region: two operators with
// twelve queues each, every queue carrying a current, a possible current, a
// next, and a possible next window.
func maxDniproSummary() RegionSummary {
	queues := func(operator model.OperatorID) []NowView {
		out := make([]NowView, 0, 12)
		for group := 1; group <= 6; group++ {
			for half := 1; half <= 2; half++ {
				out = append(out, NowView{
					Region:          "dnipro",
					Operator:        operator,
					Queue:           model.QueueKey(string(rune('0'+group)) + "." + string(rune('0'+half))),
					State:           model.StateScheduled,
					Current:         definite("14:00", "16:00"),
					PossibleCurrent: possible("15:00", "17:00"),
					Next:            definite("19:00", "21:00"),
					NextPossible:    possible("22:00", "23:00"),
				})
			}
		}
		return out
	}
	return RegionSummary{
		Region:     "dnipro",
		RegionName: "Дніпропетровська область",
		Label:      "2026-11-21",
		FetchedAt:  time.Date(2026, 11, 21, 12, 20, 0, 0, time.UTC),
		Groups: []OperatorGroup{
			{Operator: "dnem", OperatorName: "ДнЕМ (ДТЕК)", Queues: queues("dnem")},
			{Operator: "tsek", OperatorName: "ЦЕК", Queues: queues("tsek")},
		},
	}
}

func testUTF16Units(text string) int {
	return len(utf16.Encode([]rune(text)))
}

// TestRenderRegionMaximumDniproFitsTelegramLimit bounds the largest enabled
// /all report by the announcement rule: 4096 UTF-16 code units of escaped HTML,
// legend and update line included.
func TestRenderRegionMaximumDniproFitsTelegramLimit(t *testing.T) {
	summary := maxDniproSummary()
	if got := len(summary.Groups[0].Queues) + len(summary.Groups[1].Queues); got != 24 {
		t.Fatalf("max summary has %d queues, want 24", got)
	}
	text := renderRegion(summary)
	assertValidBotHTML(t, "max region", text)
	units := testUTF16Units(text)
	if units > 4096 {
		t.Fatalf("maximum /all report is %d UTF-16 units, want at most 4096", units)
	}
	if strings.Contains(text, "🔴 відключення · 🟣 можливе") {
		t.Fatalf("maximum /all report repeats a legend line")
	}
	if !strings.HasSuffix(text, "\nОновлено: 14:20") {
		t.Fatalf("maximum /all report does not end with the source-free update line:\n%s", text)
	}

	plain := strings.NewReplacer("<b>", "", "</b>", "").Replace(text)
	for _, want := range []string{"Дніпропетровська область", "Черга 1.1", "🔴 · до 16:00", "🟡 · до 17:00", "наступне: 🔴 19:00–21:00"} {
		if !strings.Contains(plain, want) {
			t.Fatalf("plain wording lost %q:\n%s", want, plain)
		}
	}
	for _, forbidden := range []string{"потужн", "кВт", "вимір", "dnipro", "dnem", "tsek", "(Київ)"} {
		if strings.Contains(text, forbidden) {
			t.Fatalf("maximum /all report contains %q", forbidden)
		}
	}
}

// TestMessageSizeRuleCountsUTF16Units documents the counting rule shared with
// the outbound limit: non-BMP emoji cost two units and each escaped HTML byte
// sequence is counted literally. It is not a size bound for other renderers.
func TestMessageSizeRuleCountsUTF16Units(t *testing.T) {
	cases := []struct {
		name string
		text string
		want int
	}{
		{"4096 ASCII units", strings.Repeat("a", 4096), 4096},
		{"4097 ASCII units", strings.Repeat("a", 4097), 4097},
		{"4096 units ending in a non-BMP emoji", strings.Repeat("a", 4094) + "😀", 4096},
		{"4097 units ending in a non-BMP emoji", strings.Repeat("a", 4095) + "😀", 4097},
		{"escaped less-than is four units", "&lt;", 4},
		{"escaped amp surrounded by bold tags", "<b>&amp;</b>", 12},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			if got := testUTF16Units(testCase.text); got != testCase.want {
				t.Fatalf("utf16 units = %d, want %d", got, testCase.want)
			}
		})
	}
}

// TestAllCommandNeedsOnlyARegion covers the command seam: no region yields the
// /config guidance, a partial profile still renders, and catalog labels are
// used with neutral fallbacks instead of internal identifiers.
func TestAllCommandNeedsOnlyARegion(t *testing.T) {
	h := newHarness(t)

	h.profiles.view.Region = ""
	h.profiles.view.Queue = ""
	if reply := h.send(t, "/all"); !strings.Contains(reply, "виберіть регіон") || !strings.Contains(reply, "/profiles") {
		t.Fatalf("/all without a region reply = %q", reply)
	}

	h.profiles.view.Region = "dnipro"
	h.profiles.view.Queue = ""
	h.status.region = RegionSummary{
		Region:     "dnipro",
		RegionName: "Дніпропетровська область",
		Label:      "2026-11-21",
		Groups:     []OperatorGroup{{Operator: "dnem", OperatorName: "ДнЕМ (ДТЕК)", Queues: []NowView{{Queue: "1.1", State: model.StateNoScheduledOutages}}}},
	}
	reply := h.send(t, "/all")
	for _, want := range []string{"Дніпропетровська область · 21.11.2026", "Черга <b>1.1</b> — 🟢"} {
		if !strings.Contains(reply, want) {
			t.Fatalf("/all with only a region reply %q does not contain %q", reply, want)
		}
	}
	if strings.Contains(reply, "dnipro") || strings.Contains(reply, "dnem") {
		t.Fatalf("/all leaks an internal identifier: %q", reply)
	}

	h.status.region = RegionSummary{
		Region: "dnipro",
		Label:  "2026-11-21",
		Groups: []OperatorGroup{
			{Operator: "dnem", Queues: []NowView{{Queue: "1.1", State: model.StateUnpublished}}},
			{Operator: "tsek", Queues: []NowView{{Queue: "2.1", State: model.StateScheduled, Current: definite("14:00", "16:00")}}},
		},
	}
	reply = h.send(t, "/all")
	for _, want := range []string{"<b>Обраний регіон · 21.11.2026</b>", "<b>Оператор без назви</b>", "Черга <b>2.1</b> — 🔴 · до 16:00"} {
		if !strings.Contains(reply, want) {
			t.Fatalf("/all missing-catalog reply %q does not contain %q", reply, want)
		}
	}
	if strings.Contains(reply, "dnipro") || strings.Contains(reply, "dnem") || strings.Contains(reply, "tsek") {
		t.Fatalf("/all leaks an internal identifier when names are missing: %q", reply)
	}
}

// TestConfigRetiresTypedScopeForms covers change task 3.4: typed scope forms
// change nothing and point to /profiles instead of a hidden per-profile route.
func TestConfigRetiresTypedScopeForms(t *testing.T) {
	h := newHarness(t)
	region, operator, queue := h.profiles.view.Region, h.profiles.view.Operator, h.profiles.view.Queue
	for _, text := range []string{
		"/config регіон dnipro", "/config оператор dnem", "/config черга 1.1",
		"/config region dnipro", "/config operator dnem", "/config queue 1.1",
	} {
		if reply := h.send(t, text); reply != scopeInProfiles {
			t.Fatalf("%q reply = %q, want the /profiles pointer", text, reply)
		}
	}
	if len(h.profiles.calls) != 0 {
		t.Fatalf("typed scope forms wrote through profiles: %v", h.profiles.calls)
	}
	if h.profiles.view.Region != region || h.profiles.view.Operator != operator || h.profiles.view.Queue != queue {
		t.Fatalf("typed scope forms changed the scope: %+v", h.profiles.view)
	}
}

// TestConfigSharedFormsNeverWriteScope covers change task 3.4 command routing:
// shared /config forms use only member-shared writes. The multi-profile fan-out
// itself is covered by TestSharedSettingsFanOutAndIdempotence, which checks
// every profile keeps its scope and silence.
func TestConfigSharedFormsNeverWriteScope(t *testing.T) {
	h := newHarness(t)
	for _, text := range []string{
		"/config попередження 30",
		"/config сповіщення увімк",
		"/config тихі 23:00-07:00",
		"/config екстрені увімк",
	} {
		h.send(t, text)
	}
	for _, call := range h.profiles.calls {
		if call == "region" || call == "operator" || call == "queue" || call == "delete" {
			t.Fatalf("shared /config form wrote per-profile state: %v", h.profiles.calls)
		}
	}
}
