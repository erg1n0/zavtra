package alert

import (
	"strings"
	"testing"
	"time"

	"energy-mk/internal/schedule/model"
	"energy-mk/internal/schedule/status"
)

func renderTestEvaluator(t *testing.T) *Evaluator {
	t.Helper()
	location, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		t.Fatalf("load Kyiv: %v", err)
	}
	return &Evaluator{kyiv: location}
}

func renderTestProfile() Profile {
	return Profile{
		ID:          "profile-1",
		Region:      model.RegionID("mykolaiv"),
		RegionLabel: "Миколаївщина",
		Queue:       model.QueueKey("1.1"),
	}
}

func renderTestItem(certainty model.Certainty) Item {
	start := time.Date(2026, 11, 17, 14, 0, 0, 0, time.UTC)
	return Item{
		ID:         "iv-1",
		Start:      start,
		End:        start.Add(time.Hour),
		StartLocal: "14:00",
		EndLocal:   "15:00",
		Certainty:  certainty,
	}
}

func TestPossibleChangeUsesYellow(t *testing.T) {
	e := renderTestEvaluator(t)
	item := renderTestItem(model.CertaintyDefinite)
	got := e.renderChange(renderTestProfile(), Payload{Primary: &item, CertaintyFrom: model.CertaintyDefinite, CertaintyTo: model.CertaintyPossible}, model.Snapshot{})
	if !strings.Contains(got, "🟡 Можливе відключення за графіком") {
		t.Fatalf("possible change = %q", got)
	}
}

// renderTestInterval builds a schedule interval whose local window is the
// Kyiv wall-clock times of the given date label.
func renderTestInterval(t *testing.T, location *time.Location, label, startLocal, endLocal string, certainty model.Certainty) model.Interval {
	t.Helper()
	start, err := time.ParseInLocation("2006-01-02 15:04", label+" "+startLocal, location)
	if err != nil {
		t.Fatalf("parse start: %v", err)
	}
	end, err := time.ParseInLocation("2006-01-02 15:04", label+" "+endLocal, location)
	if err != nil {
		t.Fatalf("parse end: %v", err)
	}
	return model.Interval{DateLabel: label, Start: start, End: end, Certainty: certainty}
}

func timeAt(t *testing.T, label, local string) time.Time {
	t.Helper()
	location, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		t.Fatalf("load Kyiv: %v", err)
	}
	parsed, err := time.ParseInLocation("2006-01-02 15:04", label+" "+local, location)
	if err != nil {
		t.Fatalf("parse %s %s: %v", label, local, err)
	}
	return parsed
}

// assertAlertText asserts the wording every alert must carry and the wording
// it must never carry: no upstream source name or attribution, no internal
// region id, no measured-power claim, no city suffix, and no legacy long
// schedule sentence.
func assertAlertText(t *testing.T, text string, want ...string) {
	t.Helper()
	for _, w := range want {
		if !strings.Contains(text, w) {
			t.Errorf("alert lacks %q:\n%s", w, text)
		}
	}
	for _, forbidden := range []string{
		"Джерело",
		"ranok",
		"Ranok",
		"mykolaiv",
		"(Київ)",
		"За розкладом",
		"кВт",
		"Вт·",
		"спожит",
		"потужніст",
		"вимір",
		"відновлення електропостачання",
	} {
		if strings.Contains(text, forbidden) {
			t.Errorf("alert contains forbidden %q:\n%s", forbidden, text)
		}
	}
}

// TestEveryAlertUsesApprovedCompactShape covers change tasks 3.2 and 3.4 for
// every alert other than the restoration exception: a bold headline from the
// approved map, a region/queue line, a Kyiv date and window line, and at most
// one short detail line that only change and quiet-hours kinds may add. The
// restoration line is covered by TestRestorationRendersSingleLineTransition.
func TestEveryAlertUsesApprovedCompactShape(t *testing.T) {
	e := renderTestEvaluator(t)
	profile := renderTestProfile()
	definite := renderTestItem(model.CertaintyDefinite)
	possible := renderTestItem(model.CertaintyPossible)
	previous := definite
	previous.StartLocal, previous.EndLocal = "13:00", "14:00"

	tomorrow := "2026-11-18"
	tomorrowDefinite := renderTestInterval(t, e.kyiv, tomorrow, "14:00", "15:00", model.CertaintyDefinite)
	tomorrowPossible := renderTestInterval(t, e.kyiv, tomorrow, "16:00", "17:00", model.CertaintyPossible)
	removed := renderTestInterval(t, e.kyiv, tomorrow, "16:00", "17:00", model.CertaintyDefinite)

	quietStart := timeAt(t, "2026-11-17", "22:00")
	quietEnd := timeAt(t, "2026-11-18", "06:00")

	const (
		context      = "Миколаївщина · Черга <b>1.1</b>"
		itemWhen     = "17.11.2026 · <b>14:00–15:00</b>"
		tomorrowWhen = "18.11.2026 · <b>14:00–15:00</b>"
		quietWhen    = "17.11.2026 · <b>22:00–06:00</b>"
	)

	cases := []struct {
		name     string
		text     string
		headline string
		when     string
		detail   bool
		want     []string
	}{
		{
			name:     "pre-warning",
			text:     e.renderPrewarning(profile, definite, observedInterval{}),
			headline: headlineWarning,
			when:     itemWhen,
		},
		{
			name:     "late warning",
			text:     e.renderLateWarning(profile, definite, observedInterval{}),
			headline: headlineWarning,
			when:     itemWhen,
		},
		{
			name:     "start",
			text:     e.renderStart(profile, definite, observedInterval{}),
			headline: headlineStart,
			when:     itemWhen,
		},
		{
			name:     "cancellation",
			text:     e.renderCancellation(profile, definite, model.Snapshot{}),
			headline: headlineCancelled,
			when:     itemWhen,
		},
		{
			name:     "change rescheduled",
			text:     e.renderChange(profile, Payload{Primary: &definite, Previous: &previous, Change: "rescheduled"}, model.Snapshot{}),
			headline: headlineChanged,
			when:     itemWhen,
			detail:   true,
			want:     []string{"13:00–14:00 → 14:00–15:00"},
		},
		{
			name:     "change became possible",
			text:     e.renderChange(profile, Payload{Primary: &possible, CertaintyFrom: model.CertaintyDefinite, CertaintyTo: model.CertaintyPossible}, model.Snapshot{}),
			headline: headlinePossible,
			when:     itemWhen,
			detail:   true,
			want:     []string{"більше не підтверджено"},
		},
		{
			name:     "change became definite",
			text:     e.renderChange(profile, Payload{Primary: &definite, CertaintyFrom: model.CertaintyPossible, CertaintyTo: model.CertaintyDefinite}, model.Snapshot{}),
			headline: headlineWarning,
			when:     itemWhen,
			detail:   true,
			want:     []string{"можливе → підтверджено"},
		},
		{
			name:     "tomorrow publication",
			text:     e.renderTomorrowPublication(profile, tomorrow, model.Snapshot{State: model.StateScheduled, Intervals: []model.Interval{tomorrowDefinite}}),
			headline: headlineTomorrow,
			when:     tomorrowWhen,
		},
		{
			name:     "tomorrow publication without outages",
			text:     e.renderTomorrowPublication(profile, tomorrow, model.Snapshot{State: model.StateNoScheduledOutages}),
			headline: headlineTomorrow,
			when:     "18.11.2026 · <b>відключень не заплановано</b>",
		},
		{
			name:     "tomorrow revision",
			text:     e.renderTomorrowRevision(profile, tomorrow, model.Snapshot{State: model.StateScheduled}, []status.Change{{Kind: status.ChangeAdded, Interval: &tomorrowDefinite}}),
			headline: headlineTomorrowRevision,
			when:     tomorrowWhen,
			detail:   true,
			want:     []string{"додано 14:00–15:00"},
		},
		{
			name:     "tomorrow revision listing every window",
			text:     e.renderTomorrowRevision(profile, tomorrow, model.Snapshot{State: model.StateScheduled, Intervals: []model.Interval{tomorrowDefinite, tomorrowPossible}}, nil),
			headline: headlineTomorrowRevision,
			when:     "18.11.2026 · <b>14:00–15:00, можливе відключення 16:00–17:00</b>",
		},
		{
			name:     "removal detail names the removed window",
			text:     e.renderTomorrowRevision(profile, tomorrow, model.Snapshot{State: model.StateScheduled}, []status.Change{{Kind: status.ChangeRemoved, Previous: &removed}}),
			headline: headlineTomorrowRevision,
			when:     "18.11.2026 · <b>16:00–17:00</b>",
			detail:   true,
			want:     []string{"скасовано 16:00–17:00"},
		},
		{
			name: "quiet pre-window",
			text: e.renderQuietPrewindow(profile, Payload{
				QuietWindowStart: quietStart,
				QuietWindowEnd:   quietEnd,
				Intervals:        []Item{definite, possible},
			}),
			headline: headlineQuiet,
			when:     quietWhen,
			detail:   true,
			want:     []string{"17.11.2026 14:00–15:00 — відключення", "17.11.2026 14:00–15:00 — можливе відключення"},
		},
		{
			name: "quiet post-window",
			text: e.renderQuietPostwindow(profile, Payload{
				DateLabel:        "2026-11-17",
				State:            model.StateScheduled,
				Current:          &definite,
				QuietWindowStart: quietStart,
				QuietWindowEnd:   quietEnd,
				Changes:          []ChangeNote{{Kind: "removed", DateLabel: "2026-11-17", StartLocal: "12:00", EndLocal: "13:00"}},
			}),
			headline: headlineQuiet,
			when:     quietWhen,
			detail:   true,
			want:     []string{"Зараз триває відключення 14:00–15:00", "17.11.2026 12:00–13:00 скасовано"},
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			lines := strings.Split(testCase.text, "\n")
			wantLines := 3
			if testCase.detail {
				wantLines = 4
			}
			if len(lines) != wantLines {
				t.Fatalf("alert has %d lines, want %d:\n%s", len(lines), wantLines, testCase.text)
			}
			if lines[0] != "<b>"+testCase.headline+"</b>" {
				t.Errorf("headline = %q, want %q", lines[0], testCase.headline)
			}
			if lines[1] != context {
				t.Errorf("context line = %q, want %q", lines[1], context)
			}
			if lines[2] != testCase.when {
				t.Errorf("date/window line = %q, want %q", lines[2], testCase.when)
			}
			assertAlertText(t, testCase.text, testCase.want...)
		})
	}
}

// TestTomorrowAlertsDistinguishPublicationRevisionAndRemoval covers change
// tasks 3.2 and 3.4: publication, revision, and removal have distinct
// headlines and a removal names the removed window without presenting the day
// as outage-free. The test asserts wording only, not how many revisions the
// evaluator detects.
func TestTomorrowAlertsDistinguishPublicationRevisionAndRemoval(t *testing.T) {
	e := renderTestEvaluator(t)
	profile := renderTestProfile()
	tomorrow := "2026-11-18"
	added := renderTestInterval(t, e.kyiv, tomorrow, "14:00", "15:00", model.CertaintyDefinite)
	removed := renderTestInterval(t, e.kyiv, tomorrow, "16:00", "17:00", model.CertaintyDefinite)

	publication := e.renderTomorrowPublication(profile, tomorrow, model.Snapshot{
		State:     model.StateScheduled,
		Intervals: []model.Interval{added},
	})
	revision := e.renderTomorrowRevision(profile, tomorrow, model.Snapshot{State: model.StateScheduled}, []status.Change{
		{Kind: status.ChangeAdded, Interval: &added},
	})
	removal := e.renderTomorrowRevision(profile, tomorrow, model.Snapshot{State: model.StateScheduled}, []status.Change{
		{Kind: status.ChangeRemoved, Previous: &removed},
	})

	if !strings.Contains(publication, "<b>"+headlineTomorrow+"</b>") {
		t.Errorf("publication headline is not the publication headline:\n%s", publication)
	}
	if !strings.Contains(revision, "<b>"+headlineTomorrowRevision+"</b>") {
		t.Errorf("revision headline is not the revision headline:\n%s", revision)
	}
	if !strings.Contains(removal, "<b>"+headlineTomorrowRevision+"</b>") {
		t.Errorf("removal headline is not the revision headline:\n%s", removal)
	}
	if strings.Contains(publication, "оновлено") || strings.Contains(publication, "скасовано") {
		t.Errorf("publication is not distinguishable from revision/removal:\n%s", publication)
	}
	if !strings.Contains(revision, "додано 14:00–15:00") {
		t.Errorf("revision does not state the added window:\n%s", revision)
	}
	if !strings.Contains(removal, "скасовано 16:00–17:00") {
		t.Errorf("removal does not name the removed window:\n%s", removal)
	}
	if strings.Contains(removal, "відключень не заплановано") {
		t.Errorf("removal presents the day as outage-free:\n%s", removal)
	}
}

// TestPossibleIntervalsKeepPossibleWording covers change task 3.4: possible
// intervals stay labelled «можливе відключення» and are never rendered as
// definite outages.
func TestPossibleIntervalsKeepPossibleWording(t *testing.T) {
	e := renderTestEvaluator(t)
	profile := renderTestProfile()
	possible := renderTestItem(model.CertaintyPossible)
	tomorrow := "2026-11-18"
	tomorrowPossible := renderTestInterval(t, e.kyiv, tomorrow, "16:00", "17:00", model.CertaintyPossible)

	texts := map[string]string{
		"pre-warning": e.renderPrewarning(profile, possible, observedInterval{}),
		"publication": e.renderTomorrowPublication(profile, tomorrow, model.Snapshot{
			State:     model.StateScheduled,
			Intervals: []model.Interval{tomorrowPossible},
		}),
		"quiet pre-window": e.renderQuietPrewindow(profile, Payload{
			QuietWindowStart: timeAt(t, "2026-11-17", "22:00"),
			QuietWindowEnd:   timeAt(t, "2026-11-18", "06:00"),
			Intervals:        []Item{possible},
		}),
		"quiet post-window": e.renderQuietPostwindow(profile, Payload{
			DateLabel:        "2026-11-17",
			State:            model.StateScheduled,
			PossibleCurrent:  &possible,
			PossibleNext:     &possible,
			QuietWindowStart: timeAt(t, "2026-11-17", "22:00"),
			QuietWindowEnd:   timeAt(t, "2026-11-18", "06:00"),
		}),
	}
	for name, text := range texts {
		if !strings.Contains(text, "можливе відключення") {
			t.Errorf("%s lacks «можливе відключення»:\n%s", name, text)
		}
		if strings.Contains(text, "— відключення") || strings.Contains(text, "триває відключення") {
			t.Errorf("%s renders a possible interval as definite:\n%s", name, text)
		}
	}
}

// TestPossibleWindowsCarryCompactVisibleLabel covers change task 3.4 for the
// alerts that can name a possible interval: the window keeps the approved
// «можливе відключення» label on the existing date/window line, so the compact
// three-line shape and the no-fourth-line rule are preserved.
func TestPossibleWindowsCarryCompactVisibleLabel(t *testing.T) {
	e := renderTestEvaluator(t)
	profile := renderTestProfile()
	possible := renderTestItem(model.CertaintyPossible)
	tomorrow := "2026-11-18"
	tomorrowPossible := renderTestInterval(t, e.kyiv, tomorrow, "16:00", "17:00", model.CertaintyPossible)

	cases := []struct {
		name string
		text string
		want string
	}{
		{
			name: "pre-warning",
			text: e.renderPrewarning(profile, possible, observedInterval{}),
			want: "17.11.2026 · <b>можливе відключення 14:00–15:00</b>",
		},
		{
			name: "tomorrow publication",
			text: e.renderTomorrowPublication(profile, tomorrow, model.Snapshot{
				State:     model.StateScheduled,
				Intervals: []model.Interval{tomorrowPossible},
			}),
			want: "18.11.2026 · <b>можливе відключення 16:00–17:00</b>",
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			lines := strings.Split(testCase.text, "\n")
			if len(lines) != 3 {
				t.Fatalf("alert has %d lines, want 3:\n%s", len(lines), testCase.text)
			}
			if lines[2] != testCase.want {
				t.Errorf("date/window line = %q, want %q", lines[2], testCase.want)
			}
		})
	}
}

// TestQuietPostwindowChangesCarryTheirOwnDate covers change task 3.2 for the
// selected quiet-hours changes: the summary's date line is the quiet window's
// date, so each listed change names its own date and is never assigned that
// summary date.
func TestQuietPostwindowChangesCarryTheirOwnDate(t *testing.T) {
	e := renderTestEvaluator(t)
	profile := renderTestProfile()
	current := renderTestItem(model.CertaintyDefinite)

	text := e.renderQuietPostwindow(profile, Payload{
		DateLabel:        "2026-11-16",
		State:            model.StateScheduled,
		Current:          &current,
		QuietWindowStart: timeAt(t, "2026-11-16", "22:00"),
		QuietWindowEnd:   timeAt(t, "2026-11-17", "06:00"),
		Changes: []ChangeNote{
			{Kind: "removed", DateLabel: "2026-11-16", StartLocal: "23:00", EndLocal: "00:00"},
			{Kind: "rescheduled", Start: timeAt(t, "2026-11-17", "12:00"), StartLocal: "12:00", EndLocal: "13:00"},
		},
	})
	lines := strings.Split(text, "\n")
	if len(lines) != 4 {
		t.Fatalf("alert has %d lines, want 4:\n%s", len(lines), text)
	}
	if lines[2] != "16.11.2026 · <b>22:00–06:00</b>" {
		t.Errorf("date/window line = %q, want %q", lines[2], "16.11.2026 · <b>22:00–06:00</b>")
	}
	assertAlertText(t, text,
		"16.11.2026 23:00–00:00 скасовано",
		"17.11.2026 12:00–13:00 змінено",
	)
}

// TestAlertContextIsEscapedAndNeverUsesInternalIDs covers change tasks 3.2 and
// 3.4 for the dynamic parts of the shape: HTML is escaped, a missing catalog
// label falls back to the neutral region name, and no alert contains an
// internal id.
func TestAlertContextIsEscapedAndNeverUsesInternalIDs(t *testing.T) {
	e := renderTestEvaluator(t)
	profile := renderTestProfile()
	profile.RegionLabel = "A&B <ok>"
	profile.Queue = model.QueueKey("1&1")

	text := e.renderPrewarning(profile, renderTestItem(model.CertaintyDefinite), observedInterval{})
	assertAlertText(t, text, "A&amp;B &lt;ok&gt; · Черга <b>1&amp;1</b>")
	if strings.Contains(text, "A&B") || strings.Contains(text, "<ok>") {
		t.Fatalf("alert context is not escaped:\n%s", text)
	}

	profile.RegionLabel = ""
	text = e.renderStart(profile, renderTestItem(model.CertaintyDefinite), observedInterval{})
	assertAlertText(t, text, RegionFallback)
	if strings.Contains(text, string(profile.Region)) {
		t.Fatalf("alert renders the internal region id:\n%s", text)
	}

	text = e.renderRestoration(profile, renderTestItem(model.CertaintyDefinite), model.Snapshot{})
	assertAlertText(t, text, RegionFallback)
	if strings.Contains(text, string(profile.Region)) {
		t.Fatalf("restoration alert renders the internal region id:\n%s", text)
	}
}

// TestRestorationRendersNeutralThreeLineShape covers change tasks 2.1 and 2.2:
// the headline is the constant neutral schedule-ended statement regardless of
// the observing snapshot's state, and no status mark, green, unavailable mark,
// transition arrow, or restoration claim appears. The observing snapshot's
// publication time is the only optional extra line.
func TestRestorationRendersNeutralThreeLineShape(t *testing.T) {
	e := renderTestEvaluator(t)
	profile := renderTestProfile()
	item := renderTestItem(model.CertaintyDefinite)

	neutral := "<b>⏱️ Відключення за графіком завершилося</b>\n" +
		"Миколаївщина · Черга <b>1.1</b>\n" +
		"17.11.2026 · <b>14:00–15:00</b>"

	states := []model.Snapshot{
		{},
		{State: model.StateScheduled},
		{State: model.StateNoScheduledOutages},
		{State: model.StateScheduled, Stale: true},
		{State: model.StateUnpublished},
		{State: model.StateUnknown},
	}
	for _, snapshot := range states {
		text := e.renderRestoration(profile, item, snapshot)
		if text != neutral {
			t.Fatalf("restoration text = %q, want %q", text, neutral)
		}
		if strings.Count(text, "\n") != 2 {
			t.Errorf("restoration text is not three lines: %q", text)
		}
		if strings.Count(text, "<b>") != strings.Count(text, "</b>") {
			t.Errorf("restoration HTML is unbalanced: %q", text)
		}
		assertAlertText(t, text,
			"<b>⏱️ Відключення за графіком завершилося</b>",
			"Черга <b>1.1</b>",
			"17.11.2026 · <b>14:00–15:00</b>",
		)
		for _, forbidden := range []string{"🟢", "🔴", "🟣", "Немає даних", "→", "Завершився час"} {
			if strings.Contains(text, forbidden) {
				t.Errorf("restoration text carries %q: %q", forbidden, text)
			}
		}
	}

	t.Run("escaped queue", func(t *testing.T) {
		escaped := renderTestProfile()
		escaped.Queue = model.QueueKey("4&1<")
		want := "<b>⏱️ Відключення за графіком завершилося</b>\n" +
			"Миколаївщина · Черга <b>4&amp;1&lt;</b>\n" +
			"17.11.2026 · <b>14:00–15:00</b>"
		if text := e.renderRestoration(escaped, item, model.Snapshot{}); text != want {
			t.Fatalf("restoration text = %q, want %q", text, want)
		}
	})
}

// TestRestorationFooterUsesObservingSnapshot covers change task 2.2: the
// footer is the observing snapshot's publication time, omitted with its blank
// line when that time is unknown even if a retrieval time exists, and a
// cross-midnight ended interval keeps its whole window on the dated line.
func TestRestorationFooterUsesObservingSnapshot(t *testing.T) {
	e := renderTestEvaluator(t)
	profile := renderTestProfile()
	published := model.Snapshot{Provenance: model.Provenance{
		FetchedAt:      time.Date(2026, 11, 17, 9, 45, 0, 0, time.UTC),
		PublishedAt:    time.Date(2026, 11, 17, 9, 30, 0, 0, time.UTC),
		HasPublishedAt: true,
	}}
	item := renderTestItem(model.CertaintyDefinite)
	want := "<b>⏱️ Відключення за графіком завершилося</b>\n" +
		"Миколаївщина · Черга <b>1.1</b>\n" +
		"17.11.2026 · <b>14:00–15:00</b>\n" +
		"\nОновлено: 11:30"
	if text := e.renderRestoration(profile, item, published); text != want {
		t.Fatalf("restoration text = %q, want %q", text, want)
	}

	fetchedOnly := model.Snapshot{Provenance: model.Provenance{FetchedAt: time.Date(2026, 11, 17, 9, 45, 0, 0, time.UTC)}}
	withoutFooter := strings.TrimSuffix(want, "\n\nОновлено: 11:30")
	if text := e.renderRestoration(profile, item, fetchedOnly); text != withoutFooter {
		t.Fatalf("restoration text = %q, want %q", text, withoutFooter)
	}

	crossMidnight := item
	crossMidnight.End = time.Date(2026, 11, 18, 0, 20, 0, 0, time.UTC)
	crossMidnight.EndLocal = "00:20"
	crossMidnight.StartLocal = "23:00"
	text := e.renderRestoration(profile, crossMidnight, model.Snapshot{})
	if !strings.Contains(text, "17.11.2026 · <b>23:00–00:20</b>") {
		t.Fatalf("restoration dated line does not keep the whole window:\n%s", text)
	}
}

// TestNonRestorationAlertShapesStayFrozen covers change task 1.4: change,
// cancellation, and quiet-hours alerts keep their prior three-line shape and
// optional fourth detail line byte for byte.
func TestNonRestorationAlertShapesStayFrozen(t *testing.T) {
	e := renderTestEvaluator(t)
	profile := renderTestProfile()
	definite := renderTestItem(model.CertaintyDefinite)
	previous := definite
	previous.StartLocal, previous.EndLocal = "13:00", "14:00"

	cases := []struct {
		name string
		text string
		want string
	}{
		{
			name: "change",
			text: e.renderChange(profile, Payload{Primary: &definite, Previous: &previous, Change: "rescheduled"}, model.Snapshot{}),
			want: "<b>🔁 Змінено час відключення</b>\n" +
				"Миколаївщина · Черга <b>1.1</b>\n" +
				"17.11.2026 · <b>14:00–15:00</b>\n" +
				"13:00–14:00 → 14:00–15:00",
		},
		{
			name: "cancellation",
			text: e.renderCancellation(profile, definite, model.Snapshot{}),
			want: "<b>🚫 Скасовано відключення</b>\n" +
				"Миколаївщина · Черга <b>1.1</b>\n" +
				"17.11.2026 · <b>14:00–15:00</b>",
		},
		{
			name: "quiet pre-window",
			text: e.renderQuietPrewindow(profile, Payload{
				QuietWindowStart: timeAt(t, "2026-11-17", "22:00"),
				QuietWindowEnd:   timeAt(t, "2026-11-18", "06:00"),
				Intervals:        []Item{definite},
			}),
			want: "<b>🌙 Підсумок тихих годин</b>\n" +
				"Миколаївщина · Черга <b>1.1</b>\n" +
				"17.11.2026 · <b>22:00–06:00</b>\n" +
				"17.11.2026 14:00–15:00 — відключення",
		},
		{
			name: "quiet post-window",
			text: e.renderQuietPostwindow(profile, Payload{
				DateLabel:        "2026-11-17",
				State:            model.StateScheduled,
				Current:          &definite,
				QuietWindowStart: timeAt(t, "2026-11-17", "22:00"),
				QuietWindowEnd:   timeAt(t, "2026-11-18", "06:00"),
				Changes:          []ChangeNote{{Kind: "removed", DateLabel: "2026-11-17", StartLocal: "12:00", EndLocal: "13:00"}},
			}),
			want: "<b>🌙 Підсумок тихих годин</b>\n" +
				"Миколаївщина · Черга <b>1.1</b>\n" +
				"17.11.2026 · <b>22:00–06:00</b>\n" +
				"Зараз триває відключення 14:00–15:00; 17.11.2026 12:00–13:00 скасовано",
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			if testCase.text != testCase.want {
				t.Fatalf("alert text changed:\n got %q\nwant %q", testCase.text, testCase.want)
			}
		})
	}
}
