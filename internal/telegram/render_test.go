package telegram

import (
	"strings"
	"testing"
	"time"

	"energy-mk/internal/schedule/model"
)

// assertValidBotHTML fails when text contains a raw '<' that does not open an
// allowed Telegram HTML tag (only <b> and </b> are emitted by the renderer).
func assertValidBotHTML(t *testing.T, label, text string) {
	t.Helper()
	for i := 0; i < len(text); {
		next := strings.IndexByte(text[i:], '<')
		if next < 0 {
			return
		}
		i += next
		switch {
		case strings.HasPrefix(text[i:], "<b>"):
			i += len("<b>")
		case strings.HasPrefix(text[i:], "</b>"):
			i += len("</b>")
		default:
			end := i + 40
			if end > len(text) {
				end = len(text)
			}
			t.Fatalf("%s contains an unsupported raw tag near %q", label, text[i:end])
		}
	}
}

// Telegram rejects unknown HTML tags, so static placeholders must be escaped
// while staying readable to the user.
func TestRenderedTextsEscapePlaceholdersAndKeepHTMLValid(t *testing.T) {
	cases := []struct {
		name    string
		text    string
		want    []string
		notWant []string
	}{
		{
			name:    "start new user",
			text:    startText(ProfileView{Step: "new"}),
			want:    []string{"Виберіть регіон", "/profiles"},
			notWant: []string{"<код>"},
		},
		{
			name: "start choose operator",
			text: startText(ProfileView{
				Step:      "choose_operator",
				Operators: []Option{{ID: "dnem", Name: "ДТЕК"}},
			}),
			want:    []string{"Виберіть оператора", "/profiles", "dnem"},
			notWant: []string{"<код>"},
		},
		{
			name: "start choose queue",
			text: startText(ProfileView{
				Step:   "choose_queue",
				Queues: []Option{{ID: "1.1", Name: "Черга 1.1"}},
			}),
			want:    []string{"Виберіть чергу", "/profiles", "1.1"},
			notWant: []string{"<код>"},
		},
		{
			name: "config",
			text: configText(ProfileView{
				Step:        "ready",
				Configured:  true,
				Region:      "dnipro",
				Operator:    "dnem",
				Queue:       "1.1",
				LeadMinutes: 30,
				Alerts: AlertToggles{
					PreWarning:          true,
					Start:               true,
					Change:              true,
					Cancellation:        true,
					Restoration:         true,
					TomorrowPublication: true,
					TomorrowRevision:    true,
				},
				QuietHours: &QuietWindow{StartMinute: 23 * 60, EndMinute: 7 * 60},
				Regions:    []Option{{ID: "dnipro", Name: "Дніпропетровська область"}},
				Operators:  []Option{{ID: "dnem", Name: "ДТЕК"}},
				Queues:     []Option{{ID: "1.1", Name: "Черга 1.1"}},
			}),
			want:    []string{"&lt;хвилини&gt;", "&lt;тип&gt;", "Спільні налаштування для всіх профілів"},
			notWant: []string{"<хвилини>", "<тип>", "Регіон: ", "Оператор: ", "Черга: "},
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			for _, want := range testCase.want {
				if !strings.Contains(testCase.text, want) {
					t.Errorf("output does not contain %q:\n%s", want, testCase.text)
				}
			}
			for _, notWant := range testCase.notWant {
				if strings.Contains(testCase.text, notWant) {
					t.Errorf("output contains raw placeholder %q:\n%s", notWant, testCase.text)
				}
			}
			assertValidBotHTML(t, testCase.name, testCase.text)
		})
	}
}

func interval(start, end string, certainty model.Certainty, position IntervalPosition) IntervalView {
	return IntervalView{StartLocal: start, EndLocal: end, Certainty: certainty, Position: position}
}

// segment builds one day timeline segment for the shared day renderer tests.
func segment(kind DaySegmentKind, start, end string, certainty model.Certainty, position IntervalPosition) DaySegment {
	return DaySegment{Kind: kind, StartLocal: start, EndLocal: end, Certainty: certainty, Position: position}
}

// singleDayMessage asserts that a day reply stays one message and returns it.
func singleDayMessage(t *testing.T, parts []string) string {
	t.Helper()
	if len(parts) != 1 {
		t.Fatalf("day reply has %d messages, want 1: %q", len(parts), parts)
	}
	return parts[0]
}

var renderFetchedAt = time.Date(2026, 11, 21, 12, 20, 0, 0, time.UTC)

// Command replies keep the last-update time and the stale/unknown wording but
// never name the upstream schedule source or print an attribution line.
func TestScheduleRepliesShowUpdateTimeWithoutSourceName(t *testing.T) {
	cases := []struct {
		name string
		text string
		want []string
	}{
		{
			name: "now current interval",
			text: renderNow(NowView{
				RegionName: "Київ",
				Queue:      "1.1",
				Label:      "17.11.2026",
				State:      model.StateScheduled,
				Source:     "ranok",
				Snapshot:   renderSnapshotRef("2026-11-17", renderFetchedAt),
				Current:    &IntervalView{StartLocal: "14:00", EndLocal: "16:00", Certainty: model.CertaintyDefinite, Snapshot: renderSnapshotRef("2026-11-17", renderFetchedAt)},
			}),
			want: []string{"<b>🔴 Відключення за графіком</b>", "Київ · Черга <b>1.1</b>", "17.11.2026 · <b>до 16:00</b>", "Оновлено: 14:20"},
		},
		{
			name: "now stale",
			text: renderNow(NowView{Queue: "1.1", State: model.StateUnknown, Stale: true, Source: "ranok", Snapshot: renderSnapshotRef("2026-11-17", renderFetchedAt)}),
			want: []string{"дані джерела застаріли", "Оновлено: 14:20"},
		},
		{
			name: "now unknown",
			text: renderNow(NowView{Queue: "1.1", State: model.StateUnknown, Source: "ranok", Snapshot: renderSnapshotRef("2026-11-17", renderFetchedAt)}),
			want: []string{"Стан розкладу зараз невідомий", "Оновлено: 14:20"},
		},
		{
			name: "today",
			text: singleDayMessage(t, todayMessages(DayView{
				Queue:     "1.1",
				Label:     "2026-11-21",
				State:     model.StateScheduled,
				Source:    "ranok",
				FetchedAt: renderFetchedAt,
				Segments:  []DaySegment{segment(DaySegmentOutage, "18:00", "20:00", model.CertaintyDefinite, PositionUpcoming)},
			})),
			want: []string{"Черга <b>1.1</b> розклад на сьогодні (2026-11-21)", "Оновлено: 14:20"},
		},
		{
			name: "tomorrow unpublished",
			text: singleDayMessage(t, tomorrowMessages(DayView{Queue: "1.1", Label: "2026-11-22", State: model.StateUnpublished, Source: "ranok", FetchedAt: renderFetchedAt})),
			want: []string{"ще не опубліковано", "Оновлено: 14:20"},
		},
		{
			name: "region",
			text: renderRegion(RegionSummary{
				Region:    "dnipro",
				Label:     "2026-11-21",
				Source:    "ranok",
				FetchedAt: renderFetchedAt,
				Groups:    []OperatorGroup{{Operator: "dnem", Queues: []NowView{{Queue: "1.1", State: model.StateNoScheduledOutages, Source: "ranok"}}}},
			}),
			want: []string{"Обраний регіон", "Черга <b>1.1</b> — 🟢", "Оновлено: 14:20"},
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			for _, want := range testCase.want {
				if !strings.Contains(testCase.text, want) {
					t.Errorf("output does not contain %q:\n%s", want, testCase.text)
				}
			}
			if strings.Contains(testCase.text, "(Київ)") {
				t.Errorf("output keeps a city suffix:\n%s", testCase.text)
			}
			for _, forbidden := range []string{"Ranok", "Джерело", "Дані отримано"} {
				if strings.Contains(testCase.text, forbidden) {
					t.Errorf("output names the source via %q:\n%s", forbidden, testCase.text)
				}
			}
			assertValidBotHTML(t, testCase.name, testCase.text)
		})
	}
}

// renderSnapshotRef builds a comparable identity for one publication instant.
func renderSnapshotRef(label string, published time.Time) model.SnapshotRef {
	return model.SnapshotRef{
		ID:        "snap-" + label,
		DateLabel: label,
		Provenance: model.Provenance{
			Source:          "ranok",
			PayloadVersion:  "v1",
			Digest:          "digest-" + label,
			FetchedAt:       published.Add(time.Hour),
			FirstObservedAt: published,
			PublishedAt:     published,
			HasPublishedAt:  !published.IsZero(),
		},
	}
}

// TestNowRendersSharedLayout pins the approved single-queue grammar for every
// trustworthy /now state, including the publication-time footer rule.
func TestNowRendersSharedLayout(t *testing.T) {
	published := time.Date(2026, 11, 17, 12, 20, 0, 0, time.UTC)
	previousPublished := time.Date(2026, 11, 16, 20, 5, 0, 0, time.UTC)
	today := renderSnapshotRef("17.11.2026", published)
	previous := renderSnapshotRef("16.11.2026", previousPublished)
	unknownPublication := renderSnapshotRef("17.11.2026", time.Time{})
	equalTimeDistinct := renderSnapshotRef("other-snapshot", published)

	interval := func(start, end string, certainty model.Certainty, ref model.SnapshotRef) *IntervalView {
		return &IntervalView{StartLocal: start, EndLocal: end, Certainty: certainty, Snapshot: ref}
	}
	base := func(state model.PublicationState, ref model.SnapshotRef) NowView {
		return NowView{
			RegionName:         "Київ",
			Queue:              "1.1",
			Label:              "17.11.2026",
			State:              state,
			PreviousDayCovered: true,
			Snapshot:           ref,
		}
	}

	current := func() NowView {
		view := base(model.StateScheduled, today)
		view.Current = interval("16:00", "18:00", model.CertaintyDefinite, today)
		return view
	}

	cases := []struct {
		name string
		view NowView
		want string
	}{
		{
			name: "definite current with possible",
			view: func() NowView {
				view := current()
				view.PossibleCurrent = interval("17:00", "19:30", model.CertaintyPossible, today)
				return view
			}(),
			want: "<b>🔴 Відключення за графіком</b>\n" +
				"Київ · Черга <b>1.1</b>\n" +
				"17.11.2026 · <b>до 18:00</b>\n" +
				"🟡 можливе відключення до 19:30\n\n" +
				"Оновлено: 14:20",
		},
		{
			name: "possible current",
			view: func() NowView {
				view := base(model.StateScheduled, today)
				view.PossibleCurrent = interval("17:00", "19:30", model.CertaintyPossible, today)
				return view
			}(),
			want: "<b>🟡 Можливе відключення за графіком</b>\n" +
				"Київ · Черга <b>1.1</b>\n" +
				"17.11.2026 · <b>можливе відключення до 19:30</b>\n\n" +
				"Оновлено: 14:20",
		},
		{
			name: "definite current without an end keeps its range",
			view: func() NowView {
				view := base(model.StateScheduled, today)
				view.Current = interval("16:00", "18:00", model.CertaintyDefinite, today)
				view.Current.EndLocal = ""
				view.Current.StartLocal = "14:00"
				return view
			}(),
			want: "<b>🔴 Відключення за графіком</b>\n" +
				"Київ · Черга <b>1.1</b>\n" +
				"17.11.2026 · <b>14:00–</b>\n\n" +
				"Оновлено: 14:20",
		},
		{
			name: "possible current without an end keeps its range",
			view: func() NowView {
				view := base(model.StateScheduled, today)
				view.PossibleCurrent = interval("14:00", "17:00", model.CertaintyPossible, today)
				view.PossibleCurrent.EndLocal = ""
				return view
			}(),
			want: "<b>🟡 Можливе відключення за графіком</b>\n" +
				"Київ · Черга <b>1.1</b>\n" +
				"17.11.2026 · <b>можливе відключення 14:00–</b>\n\n" +
				"Оновлено: 14:20",
		},
		{
			name: "later interval is never displayed",
			view: func() NowView {
				view := base(model.StateScheduled, today)
				view.Next = interval("21:00", "23:00", model.CertaintyDefinite, today)
				view.NextPossible = interval("23:00", "01:00", model.CertaintyPossible, today)
				return view
			}(),
			want: "Черга <b>1.1</b> Немає даних\n\nОновлено: 14:20",
		},
		{
			name: "published-empty never shows a later window",
			view: func() NowView {
				view := base(model.StateNoScheduledOutages, today)
				view.Next = interval("21:00", "23:00", model.CertaintyDefinite, today)
				return view
			}(),
			want: "<b>🟢 Відключень не заплановано</b>\n" +
				"Київ · Черга <b>1.1</b>\n" +
				"17.11.2026\n\n" +
				"Оновлено: 14:20",
		},
		{
			name: "clear with nothing later",
			view: base(model.StateNoScheduledOutages, today),
			want: "<b>🟢 Відключень не заплановано</b>\n" +
				"Київ · Черга <b>1.1</b>\n" +
				"17.11.2026\n\n" +
				"Оновлено: 14:20",
		},
		{
			name: "missing region name falls back to the neutral label",
			view: func() NowView {
				view := base(model.StateNoScheduledOutages, today)
				view.RegionName = ""
				return view
			}(),
			want: "<b>🟢 Відключень не заплановано</b>\n" +
				"Обраний регіон · Черга <b>1.1</b>\n" +
				"17.11.2026\n\n" +
				"Оновлено: 14:20",
		},
		{
			name: "previous-day current uses its own publication time",
			view: func() NowView {
				view := base(model.StateScheduled, today)
				view.Current = interval("22:00", "00:30", model.CertaintyDefinite, previous)
				return view
			}(),
			want: "<b>🔴 Відключення за графіком</b>\n" +
				"Київ · Черга <b>1.1</b>\n" +
				"17.11.2026 · <b>до 00:30</b>\n\n" +
				"Оновлено: 22:05",
		},
		{
			name: "mixed-day current and possible omit the footer",
			view: func() NowView {
				view := base(model.StateScheduled, today)
				view.Current = interval("22:00", "00:30", model.CertaintyDefinite, previous)
				view.PossibleCurrent = interval("23:00", "23:30", model.CertaintyPossible, today)
				return view
			}(),
			want: "<b>🔴 Відключення за графіком</b>\n" +
				"Київ · Черга <b>1.1</b>\n" +
				"17.11.2026 · <b>до 00:30</b>\n" +
				"🟡 можливе відключення до 23:30",
		},
		{
			name: "equal publication times from distinct snapshots omit the footer",
			view: func() NowView {
				view := base(model.StateScheduled, today)
				view.Current = interval("16:00", "18:00", model.CertaintyDefinite, equalTimeDistinct)
				view.PossibleCurrent = interval("18:30", "19:00", model.CertaintyPossible, today)
				return view
			}(),
			want: "<b>🔴 Відключення за графіком</b>\n" +
				"Київ · Черга <b>1.1</b>\n" +
				"17.11.2026 · <b>до 18:00</b>\n" +
				"🟡 можливе відключення до 19:00",
		},
		{
			name: "unknown publication time omits the footer",
			view: func() NowView {
				view := base(model.StateScheduled, unknownPublication)
				view.Current = interval("16:00", "18:00", model.CertaintyDefinite, unknownPublication)
				return view
			}(),
			want: "<b>🔴 Відключення за графіком</b>\n" +
				"Київ · Черга <b>1.1</b>\n" +
				"17.11.2026 · <b>до 18:00</b>",
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			got := renderNow(testCase.view)
			if got != testCase.want {
				t.Fatalf("renderNow:\n%s\nwant:\n%s", got, testCase.want)
			}
			if strings.Contains(got, "(Київ)") {
				t.Fatalf("renderNow keeps a city suffix: %q", got)
			}
			assertValidBotHTML(t, testCase.name, got)
		})
	}
}

// TestNowUnavailableStatesKeepSafetySentences keeps every untrustworthy state
// explicit: no event emoji, no all-clear, and a footer only from today's known
// publication time.
func TestNowUnavailableStatesKeepSafetySentences(t *testing.T) {
	today := renderSnapshotRef("17.11.2026", time.Date(2026, 11, 17, 12, 20, 0, 0, time.UTC))
	pointer := &IntervalView{StartLocal: "16:00", EndLocal: "18:00", Certainty: model.CertaintyDefinite, Snapshot: today}
	cases := []struct {
		name string
		view NowView
		want string
	}{
		{
			name: "stale today hides a previous current pointer",
			view: NowView{Queue: "4.1", State: model.StateScheduled, Stale: true, Snapshot: today, Current: pointer, PreviousDayCovered: true},
			want: "Черга <b>4.1</b> Стан розкладу зараз невідомий: дані джерела застаріли.\n\nОновлено: 14:20",
		},
		{
			name: "unpublished today",
			view: NowView{Queue: "4.1", State: model.StateUnpublished, Snapshot: today, Current: pointer},
			want: "Черга <b>4.1</b> Розклад на сьогодні ще не опубліковано.\n\nОновлено: 14:20",
		},
		{
			name: "unknown today",
			view: NowView{Queue: "4.1", State: model.StateUnknown, Snapshot: today},
			want: "Черга <b>4.1</b> Стан розкладу зараз невідомий.\n\nОновлено: 14:20",
		},
		{
			name: "uncovered previous day is not an all-clear",
			view: NowView{Queue: "4.1", State: model.StateScheduled, Snapshot: today},
			want: "Черга <b>4.1</b> Немає даних\n\nОновлено: 14:20",
		},
		{
			name: "unknown publication time omits the footer",
			view: NowView{Queue: "4.1", State: model.StateUnknown},
			want: "Черга <b>4.1</b> Стан розкладу зараз невідомий.",
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			got := renderNow(testCase.view)
			if got != testCase.want {
				t.Fatalf("renderNow = %q, want %q", got, testCase.want)
			}
			for _, forbidden := range []string{"🔴", "🟡", "🟢", "не заплановано"} {
				if strings.Contains(got, forbidden) {
					t.Fatalf("unavailable state %q contains %q", got, forbidden)
				}
			}
			assertValidBotHTML(t, testCase.name, got)
		})
	}
}

// TestNowEscapesValuesAndNeverRendersInternalIdentifiers keeps source-derived
// values inert and proves the internal region id is never displayed.
func TestNowEscapesValuesAndNeverRendersInternalIdentifiers(t *testing.T) {
	ref := renderSnapshotRef("2026-11-17<script>", renderFetchedAt)
	text := renderNow(NowView{
		Region:     "mykolaiv",
		RegionName: "Миколаївщина <b>&",
		Queue:      "1.1<script>",
		Label:      "2026-11-17<b>",
		State:      model.StateScheduled,
		Snapshot:   ref,
		Current:    &IntervalView{StartLocal: "14:00", EndLocal: "16:00<b>", Certainty: model.CertaintyDefinite, Snapshot: ref},
	})
	for _, forbidden := range []string{"mykolaiv", "<script>", "16:00<b>"} {
		if strings.Contains(text, forbidden) {
			t.Fatalf("renderNow leaks %q:\n%s", forbidden, text)
		}
	}
	for _, want := range []string{"Миколаївщина &lt;b&gt;&amp;", "1.1&lt;script&gt;", "2026-11-17&lt;b&gt;", "16:00&lt;b&gt;"} {
		if !strings.Contains(text, want) {
			t.Fatalf("renderNow %q does not contain %q", text, want)
		}
	}
	assertValidBotHTML(t, "now escaping", text)
}

// TestDayViewsShareHeaderAndBullets pins the exact shared day layout for both
// commands, including the green schedule gaps and every marker, with no legend.
func TestDayViewsShareHeaderAndBullets(t *testing.T) {
	today := DayView{
		Queue:     "1.1",
		Label:     "2026-11-21",
		State:     model.StateScheduled,
		FetchedAt: renderFetchedAt,
		Segments: []DaySegment{
			segment(DaySegmentPowerGap, "00:00", "08:00", model.CertaintyDefinite, PositionPast),
			segment(DaySegmentOutage, "08:00", "10:00", model.CertaintyDefinite, PositionPast),
			segment(DaySegmentPowerGap, "10:00", "14:00", model.CertaintyDefinite, PositionCurrent),
			segment(DaySegmentOutage, "14:00", "16:00", model.CertaintyDefinite, PositionCurrent),
			segment(DaySegmentOutage, "18:00", "20:00", model.CertaintyPossible, PositionUpcoming),
			segment(DaySegmentPowerGap, "20:00", "00:00", model.CertaintyDefinite, PositionUpcoming),
		},
	}
	wantToday := strings.Join([]string{
		"Черга <b>1.1</b> розклад на сьогодні (2026-11-21):",
		"• 🟢 − 00:00–08:00",
		"• 🔴 − 08:00–10:00",
		"• 🟢 • <b>10:00–14:00</b>",
		"• 🔴 • <b>14:00–16:00</b>",
		"• 🟡 <b>+</b> 18:00–20:00",
		"• 🟢 <b>+</b> 20:00–00:00",
		"",
		"Оновлено: 14:20",
	}, "\n")
	gotToday := singleDayMessage(t, todayMessages(today))
	if gotToday != wantToday {
		t.Fatalf("today:\n%s\nwant:\n%s", gotToday, wantToday)
	}

	tomorrow := DayView{
		Queue:     "2.2",
		Label:     "2026-11-22",
		State:     model.StateScheduled,
		FetchedAt: renderFetchedAt,
		Segments: []DaySegment{
			segment(DaySegmentOutage, "09:00", "11:00", model.CertaintyDefinite, PositionUpcoming),
			segment(DaySegmentPowerGap, "11:00", "00:00", model.CertaintyDefinite, PositionUpcoming),
		},
	}
	wantTomorrow := strings.Join([]string{
		"Черга <b>2.2</b> розклад на завтра (2026-11-22):",
		"• 🔴 <b>+</b> 09:00–11:00",
		"• 🟢 <b>+</b> 11:00–00:00",
		"",
		"Оновлено: 14:20",
	}, "\n")
	gotTomorrow := singleDayMessage(t, tomorrowMessages(tomorrow))
	if gotTomorrow != wantTomorrow {
		t.Fatalf("tomorrow:\n%s\nwant:\n%s", gotTomorrow, wantTomorrow)
	}

	for _, text := range []string{gotToday, gotTomorrow} {
		if strings.Contains(text, dayLegend) {
			t.Fatalf("day view repeats the color legend:\n%s", text)
		}
		if strings.Contains(text, "наступне") || strings.Contains(text, "(Київ)") {
			t.Fatalf("day suffix is wrong:\n%s", text)
		}
		if !strings.HasSuffix(text, "\n\nОновлено: 14:20") {
			t.Fatalf("update line is not separated by a blank line:\n%s", text)
		}
		assertValidBotHTML(t, "day", text)
	}
}

// TestDayKeyLivesInHelpNotInDayViews pins the approved three-colour key in
// /help and proves the day views do not repeat it.
func TestDayKeyLivesInHelpNotInDayViews(t *testing.T) {
	if want := "🔴 відключення · 🟡 можливе · 🟢 живлення"; dayLegend != want {
		t.Fatalf("dayLegend = %q, want %q", dayLegend, want)
	}
	if help := helpText(); !strings.Contains(help, "У розкладі дня: "+dayLegend) {
		t.Fatalf("help does not carry the day key:\n%s", help)
	}
	text := singleDayMessage(t, todayMessages(DayView{
		Queue: "1.1", Label: "2026-11-21", State: model.StateScheduled,
		Segments: []DaySegment{segment(DaySegmentPowerGap, "00:00", "06:00", model.CertaintyDefinite, PositionUpcoming)},
	}))
	if strings.Contains(text, dayLegend) || strings.Contains(text, "наступне") {
		t.Fatalf("day view repeats the color key:\n%s", text)
	}
}

// TestDayUnavailableStatesAreDistinct separates published-empty, unpublished,
// unknown, and stale days.
func TestDayUnavailableStatesAreDistinct(t *testing.T) {
	base := DayView{Queue: "1.1", Label: "2026-11-21", FetchedAt: renderFetchedAt}
	cases := []struct {
		name     string
		view     DayView
		want     string
		excludes []string
	}{
		{"published empty", DayView{Queue: base.Queue, Label: base.Label, State: model.StateNoScheduledOutages}, "відключень не заплановано.", []string{"ще не опубліковано", "невідомий", dayLegend}},
		{"scheduled with no intervals", DayView{Queue: base.Queue, Label: base.Label, State: model.StateScheduled}, "відключень не заплановано.", []string{"ще не опубліковано", dayLegend}},
		{"unpublished", DayView{Queue: base.Queue, Label: base.Label, State: model.StateUnpublished}, "ще не опубліковано.", []string{"не заплановано"}},
		{"unknown", DayView{Queue: base.Queue, Label: base.Label, State: model.StateUnknown}, "стан розкладу невідомий.", []string{"не заплановано"}},
		{"stale", DayView{Queue: base.Queue, Label: base.Label, State: model.StateUnknown, Stale: true}, "дані джерела застаріли.", []string{"не заплановано"}},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			got := singleDayMessage(t, todayMessages(testCase.view))
			if !strings.Contains(got, testCase.want) {
				t.Fatalf("renderToday %q does not contain %q", got, testCase.want)
			}
			for _, forbidden := range testCase.excludes {
				if strings.Contains(got, forbidden) {
					t.Fatalf("renderToday %q contains %q", got, forbidden)
				}
			}
			assertValidBotHTML(t, testCase.name, got)
		})
	}
}

// TestDayHeaderEscapesTheStoredLabel keeps source-derived text inert.
func TestDayHeaderEscapesTheStoredLabel(t *testing.T) {
	text := singleDayMessage(t, todayMessages(DayView{
		Queue: "1.1<script>",
		Label: "2026-11-21<b>&",
		State: model.StateNoScheduledOutages,
	}))
	for _, raw := range []string{"1.1<script>", "2026-11-21<b>&"} {
		if strings.Contains(text, raw) {
			t.Fatalf("day view exposes raw value %q: %q", raw, text)
		}
	}
	for _, want := range []string{"1.1&lt;script&gt;", "2026-11-21&lt;b&gt;&amp;"} {
		if !strings.Contains(text, want) {
			t.Fatalf("day view %q does not contain escaped %q", text, want)
		}
	}
	assertValidBotHTML(t, "escaped day", text)
}

// TestHelpDocumentsStatusKey lists the /all meanings on separate lines, the
// exact day key, and the neutral schedule-ended restoration notice without a
// source name.
func TestHelpDocumentsStatusKey(t *testing.T) {
	help := helpText()
	wantLines := []string{
		"· 🔴 відключення",
		"· 🟡 можливе",
		"· 🟢 відключень за графіком не заплановано",
		"Наступний інтервал показує лише /all: 🔴 наступне відключення · 🟡 наступне можливе відключення; /now наступний інтервал не показує.",
		"У розкладі дня: " + dayLegend,
		"Після відключення: ⏱️ Відключення за графіком завершилося — кінець запланованого вікна, не підтвердження живлення.",
	}
	for _, want := range wantLines {
		if !strings.Contains(help, want) {
			t.Fatalf("help does not document %q:\n%s", want, help)
		}
	}
	if strings.Contains(help, "🔴 → 🟢") {
		t.Fatalf("help still shows a colour transition:\n%s", help)
	}
	for _, forbidden := range []string{"Ranok", "Джерело", "Дані отримано"} {
		if strings.Contains(help, forbidden) {
			t.Fatalf("help names the source via %q", forbidden)
		}
	}
	assertValidBotHTML(t, "help", help)
}

// dayCycleSegments builds count outage segments cycling every position so a
// split test can verify bullet order across messages.
func dayCycleSegments(count int) []DaySegment {
	positions := []IntervalPosition{PositionPast, PositionCurrent, PositionUpcoming}
	out := make([]DaySegment, count)
	for i := range out {
		out[i] = segment(DaySegmentOutage, "08:00", "09:00", model.CertaintyDefinite, positions[i%len(positions)])
	}
	return out
}

// dayCycleBullets is the expected rendering of dayCycleSegments in the same
// position cycle, written independently of dayBullet.
var dayCycleBullets = []string{
	"• 🔴 − 08:00–09:00",
	"• 🔴 • <b>08:00–09:00</b>",
	"• 🔴 <b>+</b> 08:00–09:00",
}

// TestDayTimelineSplitsOversizedBulletsIntoFewestOrderedParts proves an
// oversized schedule is delivered as the fewest messages at whole bullet
// boundaries: each message repeats the dated header, only the final one carries
// the freshness line, every message fits the UTF-16 limit, and no adjacent pair
// could be merged.
func TestDayTimelineSplitsOversizedBulletsIntoFewestOrderedParts(t *testing.T) {
	segments := dayCycleSegments(200)
	view := DayView{
		Queue: "1.1", Label: "2026-11-21", State: model.StateScheduled,
		FetchedAt: renderFetchedAt, Segments: segments,
	}
	parts := todayMessages(view)
	if len(parts) < 2 {
		t.Fatalf("day reply has %d messages, want a split timeline", len(parts))
	}
	header := "Черга <b>1.1</b> розклад на сьогодні (2026-11-21):"
	suffix := "\n\nОновлено: 14:20"
	blocks := make([][]string, len(parts))
	var rendered []string
	for i, part := range parts {
		if units := testUTF16CodeUnits(part); units > maxMessageUTF16Units {
			t.Fatalf("part %d has %d UTF-16 units, above %d", i, units, maxMessageUTF16Units)
		}
		if !strings.HasPrefix(part, header+"\n") {
			t.Fatalf("part %d does not repeat the dated header:\n%s", i, part)
		}
		last := i == len(parts)-1
		if strings.Contains(part, dayLegend) {
			t.Fatalf("part %d repeats the color legend:\n%s", i, part)
		}
		if strings.Contains(part, "Оновлено:") != last {
			t.Fatalf("part %d freshness placement is wrong:\n%s", i, part)
		}
		body := strings.TrimPrefix(part, header+"\n")
		if last {
			if !strings.HasSuffix(body, suffix) {
				t.Fatalf("final part does not end with the freshness line:\n%s", part)
			}
			body = strings.TrimSuffix(body, suffix)
		}
		if strings.TrimSpace(body) == "" {
			t.Fatalf("part %d carries no bullets:\n%s", i, part)
		}
		blocks[i] = strings.Split(body, "\n")
		rendered = append(rendered, blocks[i]...)
		assertValidBotHTML(t, "day split", part)
	}
	if len(rendered) != len(segments) {
		t.Fatalf("rendered %d bullets, want %d", len(rendered), len(segments))
	}
	for i, bullet := range rendered {
		if want := dayCycleBullets[i%len(dayCycleBullets)]; bullet != want {
			t.Fatalf("bullet %d = %q, want %q", i, bullet, want)
		}
	}
	for i := 0; i+1 < len(parts); i++ {
		merged := append(append([]string{}, blocks[i]...), blocks[i+1]...)
		text := header + "\n" + strings.Join(merged, "\n")
		if i+1 == len(parts)-1 {
			text += suffix
		}
		if units := testUTF16CodeUnits(text); units <= maxMessageUTF16Units {
			t.Fatalf("parts %d and %d could be merged into %d units", i, i+1, units)
		}
	}
}
func TestUnknownApplicabilityDayTimelineRepeatsQualificationAcrossParts(t *testing.T) {
	segments := dayCycleSegments(200)
	view := DayView{
		Queue: "1.1", Label: "2026-11-21", State: model.StateScheduled,
		Trust: TrustApplicabilityUnknown, FetchedAt: renderFetchedAt, Segments: segments,
	}
	for _, render := range []struct {
		name string
		fn   func(DayView) []string
	}{
		{name: "day", fn: RenderTodayMessages},
		{name: "tomorrow", fn: RenderTomorrowMessages},
	} {
		t.Run(render.name, func(t *testing.T) {
			parts := render.fn(view)
			if len(parts) < 2 {
				t.Fatalf("got %d part(s), want multipart qualification", len(parts))
			}
			qualification := "<b>" + unknownApplicabilityLabel + "</b>"
			advisory := unknownApplicabilityNotice
			header := "Черга <b>1.1</b> розклад на " + map[string]string{"day": "сьогодні", "tomorrow": "завтра"}[render.name] + " (2026-11-21):"
			var rows []string
			for i, part := range parts {
				if units := testUTF16CodeUnits(part); units > maxMessageUTF16Units {
					t.Fatalf("part %d has %d UTF-16 units", i, units)
				}
				for _, repeated := range []string{qualification, advisory, header} {
					if !strings.Contains(part, repeated) {
						t.Errorf("part %d misses repeated %q:\n%s", i, repeated, part)
					}
				}
				last := i == len(parts)-1
				if strings.Contains(part, "Оновлено:") != last {
					t.Errorf("part %d freshness placement incorrect:\n%s", i, part)
				}
				body := strings.TrimPrefix(part, qualification+"\n")
				body = strings.TrimPrefix(body, advisory+"\n")
				body = strings.TrimPrefix(body, header+"\n")
				if last {
					body = strings.TrimSuffix(body, "\n\nОновлено: 14:20")
				}
				if strings.TrimSpace(body) != "" {
					rows = append(rows, strings.Split(body, "\n")...)
				}
			}
			if len(rows) != len(segments) {
				t.Fatalf("got %d rows, want %d", len(rows), len(segments))
			}
			for i, row := range rows {
				if want := dayCycleBullets[i%len(dayCycleBullets)]; row != want {
					t.Fatalf("row %d = %q, want %q", i, row, want)
				}
			}
		})
	}
}

// TestDayTimelineSplitsWithTheBoldCurrentSegmentAtTheBoundary pins a split
// whose first part ends exactly on the bold current bullet, so the extra bold
// markup is measured at the part boundary rather than only inside a part.
func TestDayTimelineSplitsWithTheBoldCurrentSegmentAtTheBoundary(t *testing.T) {
	longStart := strings.Repeat("9", 40)
	past := "• 🔴 − " + longStart + "–10:00"
	current := "• 🔴 • <b>08:00–09:00</b>"
	headerBase := "Черга <b>1.1</b> розклад на сьогодні ():"
	// Size the label so the header and the two joining newlines leave room for
	// exactly the past bullet and the bold current bullet, forcing the boundary
	// after the current segment.
	label := strings.Repeat("я", maxMessageUTF16Units-testUTF16CodeUnits(headerBase)-testUTF16CodeUnits(past)-2-testUTF16CodeUnits(current))
	view := DayView{
		Queue: "1.1", Label: label, State: model.StateScheduled, FetchedAt: renderFetchedAt,
		Segments: []DaySegment{
			segment(DaySegmentOutage, longStart, "10:00", model.CertaintyDefinite, PositionPast),
			segment(DaySegmentOutage, "08:00", "09:00", model.CertaintyDefinite, PositionCurrent),
			segment(DaySegmentOutage, longStart, "10:00", model.CertaintyDefinite, PositionPast),
		},
	}
	parts := todayMessages(view)
	header := "Черга <b>1.1</b> розклад на сьогодні (" + label + "):"
	want := []string{
		header + "\n" + past + "\n" + current,
		header + "\n" + past + "\n\nОновлено: 14:20",
	}
	if len(parts) != len(want) {
		t.Fatalf("day reply has %d messages, want %d", len(parts), len(want))
	}
	for i := range want {
		if parts[i] != want[i] {
			t.Fatalf("part %d = %q, want %q", i, parts[i], want[i])
		}
	}
	if !strings.HasSuffix(parts[0], current) {
		t.Fatalf("first part does not end on the bold current bullet: %q", parts[0])
	}
}

// TestDayTimelineCountsUTF16CodeUnitsAtTheLimit pins the measurement unit:
// exactly 4096 UTF-16 code units still fit in one message and one more unit
// splits the timeline.
func TestDayTimelineCountsUTF16CodeUnitsAtTheLimit(t *testing.T) {
	view := DayView{
		Queue: "1.1", Label: "я", State: model.StateScheduled, FetchedAt: renderFetchedAt,
		Segments: []DaySegment{segment(DaySegmentOutage, "18:00", "20:00", model.CertaintyDefinite, PositionUpcoming)},
	}
	base := singleDayMessage(t, todayMessages(view))
	fill := maxMessageUTF16Units - testUTF16CodeUnits(base)
	if fill <= 0 {
		t.Fatalf("base day reply already exceeds the limit: %d units", testUTF16CodeUnits(base))
	}
	view.Label = strings.Repeat("я", 1+fill)
	parts := todayMessages(view)
	if len(parts) != 1 {
		t.Fatalf("exactly %d units produced %d messages", maxMessageUTF16Units, len(parts))
	}
	if units := testUTF16CodeUnits(parts[0]); units != maxMessageUTF16Units {
		t.Fatalf("single message has %d units, want %d", units, maxMessageUTF16Units)
	}
	view.Label += "я"
	if parts := todayMessages(view); len(parts) < 2 {
		t.Fatalf("one unit above the limit produced %d messages, want a split", len(parts))
	}
}

// TestDayTimelineFallsBackWhenTheAtomicHeaderExceedsTheUTF16Limit proves the
// header is measured in UTF-16 units, not runes: 2100 emoji are 2100 runes but
// more than 4096 code units, so the reply is the single safe fallback.
func TestDayTimelineFallsBackWhenTheAtomicHeaderExceedsTheUTF16Limit(t *testing.T) {
	view := DayView{
		Queue: "1.1", Label: strings.Repeat("🔴", 2100), State: model.StateScheduled, FetchedAt: renderFetchedAt,
		Segments: []DaySegment{segment(DaySegmentOutage, "18:00", "20:00", model.CertaintyDefinite, PositionUpcoming)},
	}
	parts := todayMessages(view)
	if len(parts) != 1 || parts[0] != messageTooLongFallback {
		t.Fatalf("oversized header reply = %q, want the safe fallback", parts)
	}
}

// TestDayTimelineFallsBackWhenOneBulletCannotFit covers the other atomic part:
// a single bullet above the per-message body budget cannot be split.
func TestDayTimelineFallsBackWhenOneBulletCannotFit(t *testing.T) {
	view := DayView{
		Queue: "1.1", Label: "2026-11-21", State: model.StateScheduled, FetchedAt: renderFetchedAt,
		Segments: []DaySegment{segment(DaySegmentOutage, strings.Repeat("9", 5000), "10:00", model.CertaintyDefinite, PositionUpcoming)},
	}
	parts := todayMessages(view)
	if len(parts) != 1 || parts[0] != messageTooLongFallback {
		t.Fatalf("oversized bullet reply = %q, want the safe fallback", parts)
	}
}

// TestDayTimelineKeepsABulletOutOfTheFinalFreshnessLine covers an oversized but
// still atomic bullet that cannot share the final message with the freshness
// line: the timeline gets one extra ordered message instead of collapsing into
// the too-long fallback.
func TestDayTimelineKeepsABulletOutOfTheFinalFreshnessLine(t *testing.T) {
	header := "Черга <b>1.1</b> розклад на сьогодні (2026-11-21):"
	suffix := "\n\nОновлено: 14:20"
	// Mirror the split budgets: every part repeats the header, and only the
	// final part pays for the freshness line.
	perPart := maxMessageUTF16Units - testUTF16CodeUnits(header) - 1
	finalCapacity := perPart - testUTF16CodeUnits(suffix)
	const bulletHead, bulletTail = "• 🔴 <b>+</b> ", "–10:00"
	// One unit above the final capacity so the bullet fits a regular part but
	// never the part that must also carry the freshness line.
	start := strings.Repeat("9", finalCapacity-testUTF16CodeUnits(bulletHead+bulletTail)+1)
	bullet := bulletHead + start + bulletTail
	if units := testUTF16CodeUnits(bullet); units != finalCapacity+1 || units > perPart {
		t.Fatalf("fixture bullet has %d units, want %d within the regular capacity %d", units, finalCapacity+1, perPart)
	}
	segments := []DaySegment{
		segment(DaySegmentOutage, start, "10:00", model.CertaintyDefinite, PositionUpcoming),
		segment(DaySegmentOutage, start, "10:00", model.CertaintyDefinite, PositionUpcoming),
	}
	view := DayView{
		Queue: "1.1", Label: "2026-11-21", State: model.StateScheduled,
		FetchedAt: renderFetchedAt, Segments: segments,
	}
	want := []string{
		header + "\n" + bullet,
		header + "\n" + bullet,
		header + suffix,
	}
	got := todayMessages(view)
	if len(got) != len(want) {
		t.Fatalf("day reply has %d messages, want %d: %q", len(got), len(want), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("part %d = %q, want %q", i, got[i], want[i])
		}
	}
}

// TestDayPowerGapStaysGreenWhateverItsCertainty keeps green meaning a schedule
// gap: a power gap never takes the outage or possible circle.
func TestDayPowerGapStaysGreenWhateverItsCertainty(t *testing.T) {
	view := DayView{
		Queue: "1.1", Label: "2026-11-21", State: model.StateScheduled, FetchedAt: renderFetchedAt,
		Segments: []DaySegment{
			segment(DaySegmentPowerGap, "00:00", "06:00", model.CertaintyPossible, PositionPast),
			segment(DaySegmentPowerGap, "06:00", "12:00", model.CertaintyPossible, PositionCurrent),
			segment(DaySegmentPowerGap, "12:00", "00:00", model.CertaintyDefinite, PositionUpcoming),
		},
	}
	text := singleDayMessage(t, todayMessages(view))
	for _, want := range []string{
		"• 🟢 − 00:00–06:00",
		"• 🟢 • <b>06:00–12:00</b>",
		"• 🟢 <b>+</b> 12:00–00:00",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("day reply %q does not contain %q", text, want)
		}
	}
	if strings.Contains(text, "🟡") {
		t.Fatalf("day reply marks a power gap as possible:\n%s", text)
	}
}

// TestHelpStatusKeyHasExactApprovedLayout pins the legend block in order,
// including certainty-specific next markers and the neutral restoration notice.
func TestHelpStatusKeyHasExactApprovedLayout(t *testing.T) {
	help := helpText()
	want := "<b>Позначки статусу</b>\n" +
		"У /now та /all:\n" +
		"· 🔴 відключення\n" +
		"· 🟡 можливе\n" +
		"· 🟢 відключень за графіком не заплановано\n" +
		"Наступний інтервал показує лише /all: 🔴 наступне відключення · 🟡 наступне можливе відключення; /now наступний інтервал не показує.\n" +
		"У розкладі дня: 🔴 відключення · 🟡 можливе · 🟢 живлення\n" +
		"Після відключення: ⏱️ Відключення за графіком завершилося — кінець запланованого вікна, не підтвердження живлення.\n"
	if !strings.Contains(help, want) {
		t.Fatalf("help legend block is not the approved layout:\n%s", help)
	}
	if strings.Count(help, "<b>Позначки статусу</b>") != 1 {
		t.Fatalf("help repeats the status key heading:\n%s", help)
	}
	if !strings.Contains(help, scheduleDisclaimer) {
		t.Fatalf("help lost the schedule disclaimer:\n%s", help)
	}
	for _, forbidden := range []string{"Ranok", "Джерело", "Дані отримано"} {
		if strings.Contains(help, forbidden) {
			t.Fatalf("help names the source via %q", forbidden)
		}
	}
	assertValidBotHTML(t, "help", help)
}

// TestHelpNamesFixedProfilesAndAllProfileDeletion covers change task 6.2:
// /help names the fixed profile labels, describes per-profile scope and
// silence, and states that deletion covers every named profile.
func TestHelpNamesFixedProfilesAndAllProfileDeletion(t *testing.T) {
	help := helpText()
	for _, want := range []string{
		"Home, Work і Family",
		"/profiles",
		"/silence",
		"усі профілі",
		"/config видалити",
	} {
		if !strings.Contains(help, want) {
			t.Fatalf("help is missing %q:\n%s", want, help)
		}
	}
	for _, forbidden := range []string{"/pause", "триваліст", "хвилин"} {
		if strings.Contains(help, forbidden) {
			t.Fatalf("help advertises a pause duration via %q:\n%s", forbidden, help)
		}
	}
	assertValidBotHTML(t, "help", help)
}
