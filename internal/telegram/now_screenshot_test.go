package telegram

import (
	"strings"
	"testing"
	"time"

	"energy-mk/internal/schedule/model"
)

// The 2026-12-05 ДнЕМ screenshots: device clock 17:55, bot footer 19:51,
// capture 19:55:36 Kyiv. The views mirror what status.Resolver.Current and the
// app adapter produce for those snapshots; internal/app pins that mapping, so
// these tests render the resolved shape, not a re-derived one.
func screenshotView(queue string, ref model.SnapshotRef) NowView {
	return NowView{
		RegionName: "Дніпропетровська область",
		Queue:      model.QueueKey(queue),
		Label:      "05.12.2026",
		State:      model.StateScheduled,
		Snapshot:   ref,
		Trust:      TrustTrusted,
	}
}

func screenshotRef(published time.Time) model.SnapshotRef {
	return renderSnapshotRef("2026-12-05", published)
}

// TestNowScreenshotPowerGapIsGreenWithoutEndDetailOrNext pins the queue 4.1
// screenshot: the 16:30–00:00 trailing power gap covers now, so /now is the
// green schedule-coverage headline with the Kyiv date and today's publication
// footer, and never an end-time detail, a next clause, or a red outage.
func TestNowScreenshotPowerGapIsGreenWithoutEndDetailOrNext(t *testing.T) {
	ref := screenshotRef(time.Date(2026, 12, 5, 17, 51, 0, 0, time.UTC))
	view := screenshotView("4.1", ref)
	view.ClearCovered = true
	got := renderNow(view)
	want := "<b>🟢 Відключень не заплановано</b>\n" +
		"Дніпропетровська область · Черга <b>4.1</b>\n" +
		"05.12.2026\n\n" +
		"Оновлено: 19:51"
	if got != want {
		t.Fatalf("renderNow:\n%s\nwant:\n%s", got, want)
	}
	for _, banned := range []string{"наступне", "до ", "🔴", "🟡"} {
		if strings.Contains(got, banned) {
			t.Fatalf("power-gap now contains %q:\n%s", banned, got)
		}
	}
	assertValidBotHTML(t, "now power gap", got)
}

// TestNowScreenshotDefiniteCurrentKeepsDatedEnd pins the queue 6.1
// screenshot: the current 19:00–22:30 definite interval renders the red
// headline with its dated end and no next clause.
func TestNowScreenshotDefiniteCurrentKeepsDatedEnd(t *testing.T) {
	ref := screenshotRef(time.Date(2026, 12, 5, 17, 51, 0, 0, time.UTC))
	view := screenshotView("6.1", ref)
	current := definite("19:00", "22:30")
	current.Snapshot = ref
	view.Current = current
	got := renderNow(view)
	want := "<b>🔴 Відключення за графіком</b>\n" +
		"Дніпропетровська область · Черга <b>6.1</b>\n" +
		"05.12.2026 · <b>до 22:30</b>\n\n" +
		"Оновлено: 19:51"
	if got != want {
		t.Fatalf("renderNow:\n%s\nwant:\n%s", got, want)
	}
	if strings.Contains(got, "наступне") {
		t.Fatalf("definite current now shows a next clause:\n%s", got)
	}
	assertValidBotHTML(t, "now definite current", got)
}

// TestNowClearStatesFollowDayResolution covers the remaining /now states:
// gaps stay green without previous-day coverage, the unmarked leading window
// and uncovered published-empty days stay unavailable and uncoloured, and
// stale data never turns a resolver-established gap green.
func TestNowClearStatesFollowDayResolution(t *testing.T) {
	ref := screenshotRef(time.Date(2026, 12, 5, 17, 51, 0, 0, time.UTC))
	cases := []struct {
		name   string
		view   NowView
		want   string
		absent []string
	}{
		{
			name: "trailing gap is green without previous-day coverage",
			view: func() NowView {
				view := screenshotView("4.1", ref)
				view.ClearCovered = true
				return view
			}(),
			want: "<b>🟢 Відключень не заплановано</b>\n" +
				"Дніпропетровська область · Черга <b>4.1</b>\n" +
				"05.12.2026\n\n" +
				"Оновлено: 19:51",
			absent: []string{"Немає даних", "наступне"},
		},
		{
			name: "unmarked leading window with a later window stays unavailable",
			view: func() NowView {
				view := screenshotView("4.1", ref)
				view.ClearCovered = false
				view.Next = definite("21:00", "23:00")
				return view
			}(),
			want:   "Немає даних",
			absent: []string{"🟢", "🔴", "🟡", "наступне"},
		},
		{
			name: "published-empty with trustworthy previous day is green",
			view: func() NowView {
				view := screenshotView("4.1", ref)
				view.State = model.StateNoScheduledOutages
				view.PreviousDayCovered = true
				return view
			}(),
			want:   "<b>🟢 Відключень не заплановано</b>",
			absent: []string{"Немає даних", "наступне"},
		},
		{
			name: "published-empty without previous-day coverage is unavailable",
			view: func() NowView {
				view := screenshotView("4.1", ref)
				view.State = model.StateNoScheduledOutages
				return view
			}(),
			want:   "Немає даних",
			absent: []string{"🟢", "наступне"},
		},
		{
			name: "stale data never renders a gap green",
			view: func() NowView {
				view := screenshotView("4.1", ref)
				view.Stale = true
				return view
			}(),
			want:   "Стан розкладу зараз невідомий: дані джерела застаріли.",
			absent: []string{"🟢", "🔴", "🟡"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := renderNow(tc.view)
			if !strings.Contains(got, tc.want) {
				t.Fatalf("renderNow:\n%s\nwant it to contain %q", got, tc.want)
			}
			for _, banned := range tc.absent {
				if strings.Contains(got, banned) {
					t.Fatalf("renderNow contains banned %q:\n%s", banned, got)
				}
			}
			assertValidBotHTML(t, tc.name, got)
		})
	}
}

// TestNowFooterUsesOneSnapshotIdentity pins the footer identity rule for the
// new states: a current power gap and a published-empty day carry today's
// publication time, a previous-day crossing current carries that snapshot's
// own publication time, and mixed identities omit the footer entirely.
func TestNowFooterUsesOneSnapshotIdentity(t *testing.T) {
	today := screenshotRef(time.Date(2026, 12, 5, 17, 51, 0, 0, time.UTC))
	previous := renderSnapshotRef("2026-12-04", time.Date(2026, 12, 4, 18, 5, 0, 0, time.UTC))
	cases := []struct {
		name       string
		view       NowView
		wantFooter string
		noFooter   bool
	}{
		{
			name:       "current power gap uses today's publication",
			view:       screenshotView("4.1", today),
			wantFooter: "Оновлено: 19:51",
		},
		{
			name: "previous-day crossing current uses its own publication",
			view: func() NowView {
				view := screenshotView("6.1", today)
				current := definite("22:00", "00:30")
				current.Snapshot = previous
				view.Current = current
				return view
			}(),
			wantFooter: "Оновлено: 20:05",
		},
		{
			name: "mixed current and possible omit the footer",
			view: func() NowView {
				view := screenshotView("6.1", today)
				current := definite("22:00", "00:30")
				current.Snapshot = previous
				view.Current = current
				possibleCurrent := possible("22:30", "23:00")
				possibleCurrent.Snapshot = today
				view.PossibleCurrent = possibleCurrent
				return view
			}(),
			noFooter: true,
		},
		{
			name: "published-empty uses today's publication",
			view: func() NowView {
				view := screenshotView("4.1", today)
				view.State = model.StateNoScheduledOutages
				view.PreviousDayCovered = true
				return view
			}(),
			wantFooter: "Оновлено: 19:51",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := renderNow(tc.view)
			if tc.noFooter {
				if strings.Contains(got, "Оновлено:") {
					t.Fatalf("renderNow shows a footer for mixed identities:\n%s", got)
				}
				return
			}
			if !strings.Contains(got, tc.wantFooter) {
				t.Fatalf("renderNow:\n%s\nwant footer %q", got, tc.wantFooter)
			}
		})
	}
}
