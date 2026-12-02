package alert

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/schedule/model"
	"energy-mk/internal/schedule/status"
)

// publishedSnapshot returns a snapshot whose only relevant provenance is a
// known publication time; the retrieval clock is deliberately different.
func publishedSnapshot(published time.Time) model.Snapshot {
	return model.Snapshot{Provenance: model.Provenance{
		FetchedAt:      published.Add(15 * time.Minute),
		PublishedAt:    published,
		HasPublishedAt: true,
	}}
}

// TestAlertFooterUsesPublicationTime covers change task 1.1 and 1.2: every
// in-scope individual renderer appends the generating snapshot's publication
// time after a blank line, never the retrieval time, and quiet/resume summaries
// carry no footer at all.
func TestAlertFooterUsesPublicationTime(t *testing.T) {
	e := renderTestEvaluator(t)
	profile := renderTestProfile()
	item := renderTestItem(model.CertaintyDefinite)
	published := publishedSnapshot(time.Date(2026, 11, 17, 9, 30, 0, 0, time.UTC))
	const footer = "\n\nОновлено: 11:30"

	cases := []struct {
		name string
		text string
	}{
		{"prewarning", e.renderPrewarning(profile, item, observedInterval{snapshot: published})},
		{"late warning", e.renderLateWarning(profile, item, observedInterval{snapshot: published})},
		{"start", e.renderStart(profile, item, observedInterval{snapshot: published})},
		{"restoration", e.renderRestoration(profile, item, published)},
		{"cancellation", e.renderCancellation(profile, item, published)},
		{"change", e.renderChange(profile, Payload{Primary: &item, Change: "added"}, published)},
		{"tomorrow publication", e.renderTomorrowPublication(profile, "2026-11-18", model.Snapshot{
			State:     model.StateScheduled,
			Intervals: []model.Interval{renderTestInterval(t, e.kyiv, "2026-11-18", "14:00", "15:00", model.CertaintyDefinite)},
			Provenance: model.Provenance{
				PublishedAt:    time.Date(2026, 11, 17, 9, 30, 0, 0, time.UTC),
				HasPublishedAt: true,
			},
		})},
		{"tomorrow revision", e.renderTomorrowRevision(profile, "2026-11-18", published, nil)},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			if !strings.HasSuffix(testCase.text, footer) {
				t.Fatalf("text does not end with the publication footer:\n%s", testCase.text)
			}
			if strings.Count(testCase.text, "Оновлено:") != 1 {
				t.Fatalf("text has more than one footer:\n%s", testCase.text)
			}
		})
	}

	fetchedOnly := model.Snapshot{Provenance: model.Provenance{
		FetchedAt: time.Date(2026, 11, 17, 9, 45, 0, 0, time.UTC),
	}}
	text := e.renderStart(profile, item, observedInterval{snapshot: fetchedOnly})
	if strings.Contains(text, "Оновлено") || strings.HasSuffix(text, "\n") {
		t.Fatalf("alert with only a retrieval time gained a footer: %q", text)
	}

	withoutFooter := []string{
		e.renderQuietPrewindow(profile, Payload{
			QuietWindowStart: timeAt(t, "2026-11-17", "22:00"),
			QuietWindowEnd:   timeAt(t, "2026-11-18", "06:00"),
			Intervals:        []Item{item},
		}),
		e.renderQuietPostwindow(profile, Payload{
			DateLabel:        "2026-11-17",
			State:            model.StateScheduled,
			Current:          &item,
			QuietWindowStart: timeAt(t, "2026-11-17", "22:00"),
			QuietWindowEnd:   timeAt(t, "2026-11-18", "06:00"),
		}),
	}
	for _, summary := range withoutFooter {
		if strings.Contains(summary, "Оновлено:") {
			t.Fatalf("multi-source summary gained a footer: %q", summary)
		}
	}
}

// TestEveryApprovedHeadlineIsExact covers change task 3.1: every automatic
// alert headline carries its approved event emoji.
func TestEveryApprovedHeadlineIsExact(t *testing.T) {
	want := map[string]string{
		headlineWarning:          "🔔 Наближається відключення",
		headlineStart:            "🔴 Почалося відключення за графіком",
		headlinePossible:         "🟡 Можливе відключення за графіком",
		headlineChanged:          "🔁 Змінено час відключення",
		headlineCancelled:        "🚫 Скасовано відключення",
		headlineTomorrow:         "📅 Опубліковано графік на завтра",
		headlineTomorrowRevision: "📅 Змінено графік на завтра",
		headlineRestoration:      "⏱️ Відключення за графіком завершилося",
		headlineQuiet:            "🌙 Підсумок тихих годин",
		headlineDigest:           "🔄 Оновлено графік відключень",
	}
	// Quiet summaries are notification-control summaries, not event alerts,
	// so they keep their approved copy without an event emoji.
	summaries := map[string]bool{headlineQuiet: true}
	for got, expected := range want {
		if got != expected {
			t.Errorf("headline = %q, want %q", got, expected)
		}
		if summaries[got] {
			continue
		}
		if first := []rune(got)[0]; first < 0x2000 {
			t.Errorf("headline %q has no leading event emoji", got)
		}
	}
}

// TestDigestFooterInEveryOutcome covers change task 4.1: all three digest
// outcomes end with the publication footer, and the footer is reserved before
// the window bound so windows are omitted instead.
func TestDigestFooterInEveryOutcome(t *testing.T) {
	profile := renderTestProfile()
	location, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		t.Fatalf("load Kyiv: %v", err)
	}
	now := time.Date(2026, 11, 17, 13, 0, 0, 0, location)
	published := time.Date(2026, 11, 17, 9, 30, 0, 0, time.UTC)
	footer := "\n\nОновлено: 11:30"

	makeSnapshot := func(state model.PublicationState, intervals ...model.Interval) model.Snapshot {
		snapshot := model.Snapshot{
			DateLabel:  "2026-11-17",
			State:      state,
			Intervals:  intervals,
			Provenance: model.Provenance{FetchedAt: published.Add(15 * time.Minute), PublishedAt: published, HasPublishedAt: true},
		}
		return snapshot
	}
	window := renderTestInterval(t, location, "2026-11-17", "16:00", "17:00", model.CertaintyDefinite)
	ended := renderTestInterval(t, location, "2026-11-17", "10:00", "11:00", model.CertaintyDefinite)

	for name, snapshot := range map[string]model.Snapshot{
		"windows":      makeSnapshot(model.StateScheduled, window),
		"no outages":   makeSnapshot(model.StateNoScheduledOutages),
		"no remaining": makeSnapshot(model.StateScheduled, ended),
	} {
		t.Run(name, func(t *testing.T) {
			text, err := RenderDigest(profile, snapshot, now)
			if err != nil {
				t.Fatalf("render digest: %v", err)
			}
			if !strings.HasSuffix(text, footer) {
				t.Fatalf("digest does not end with the footer:\n%s", text)
			}
		})
	}

	if text, err := RenderDigest(profile, model.Snapshot{DateLabel: "2026-11-17", State: model.StateNoScheduledOutages}, now); err != nil || strings.Contains(text, "\n\nОновлено:") {
		t.Fatalf("unknown publication time produced a footer: %q, %v", text, err)
	}

	long := digestWindowSnapshot(t, location, 200)
	long.Provenance = model.Provenance{FetchedAt: published.Add(15 * time.Minute), PublishedAt: published, HasPublishedAt: true}
	text, err := RenderDigest(profile, long, now)
	if err != nil {
		t.Fatalf("render bounded digest: %v", err)
	}
	if !strings.HasSuffix(text, footer) {
		t.Fatalf("bounded digest dropped or truncated the footer:\n%s", text)
	}
	if digestUTF16Units(text) > maxDigestUTF16 {
		t.Fatalf("digest = %d UTF-16 units, want <= %d", digestUTF16Units(text), maxDigestUTF16)
	}
}

// TestDigestErrorsKeepMeaning covers change task 4.2: sentinels stay
// inspectable through wrapping, errors return empty text, and DigestAtPreSend
// propagates the render error unchanged instead of suppressing.
func TestDigestErrorsKeepMeaning(t *testing.T) {
	profile := renderTestProfile()
	location, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		t.Fatalf("load Kyiv: %v", err)
	}
	now := time.Date(2026, 11, 17, 13, 0, 0, 0, location)

	missingLabel := model.Snapshot{State: model.StateScheduled}
	text, err := RenderDigest(profile, missingLabel, now)
	if !errors.Is(err, ErrDigestUnusable) || text != "" {
		t.Fatalf("missing label = %q, %v; want empty text and ErrDigestUnusable", text, err)
	}

	huge := renderTestProfile()
	huge.RegionLabel = strings.Repeat("я", maxDigestUTF16)
	text, err = RenderDigest(huge, digestSnapshot(t, "2026-11-17", model.StateNoScheduledOutages), now)
	if !errors.Is(err, ErrDigestTooLong) || text != "" {
		t.Fatalf("over-bound header = %q, %v; want empty text and ErrDigestTooLong", text, err)
	}

	window := renderTestInterval(t, location, "2026-11-17", "16:00", "17:00", model.CertaintyDefinite)
	generation := BatchGeneration{State: GenerationOpen}
	state := BatchState{State: model.StateScheduled, Windows: []model.Interval{window}}
	text, reason, ok, err := DigestAtPreSend(profile, generation, state, missingLabel, now)
	if !errors.Is(err, ErrDigestUnusable) || ok || text != "" || reason != "" {
		t.Fatalf("pre-send render error = %q, %q, %v, %v; want the propagated error and no suppression", text, reason, ok, err)
	}
}

// TestDigestRendersFromEachAttemptSnapshot covers change task 4.3: every
// attempt renders its windows and footer from that attempt's pre-send
// snapshot, never from the generation or the send clock.
func TestDigestRendersFromEachAttemptSnapshot(t *testing.T) {
	profile := renderTestProfile()
	location, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		t.Fatalf("load Kyiv: %v", err)
	}
	now := time.Date(2026, 11, 17, 13, 0, 0, 0, location)
	first := renderTestInterval(t, location, "2026-11-17", "16:00", "17:00", model.CertaintyDefinite)
	second := renderTestInterval(t, location, "2026-11-17", "18:00", "19:00", model.CertaintyDefinite)

	older := digestSnapshot(t, "2026-11-17", model.StateScheduled, first)
	older.Provenance = model.Provenance{PublishedAt: time.Date(2026, 11, 17, 8, 0, 0, 0, time.UTC), HasPublishedAt: true}
	newer := digestSnapshot(t, "2026-11-17", model.StateScheduled, first, second)
	newer.Provenance = model.Provenance{PublishedAt: time.Date(2026, 11, 17, 10, 0, 0, 0, time.UTC), HasPublishedAt: true}

	generation := BatchGeneration{State: GenerationOpen}
	state := BatchState{State: model.StateScheduled, Windows: []model.Interval{first}}

	firstText, _, ok, err := DigestAtPreSend(profile, generation, state, older, now)
	if err != nil || !ok {
		t.Fatalf("first attempt = %q, %v", firstText, err)
	}
	if !strings.Contains(firstText, "16:00–17:00") || strings.Contains(firstText, "18:00") || !strings.HasSuffix(firstText, "\n\nОновлено: 10:00") {
		t.Fatalf("first attempt mixed snapshots:\n%s", firstText)
	}

	secondText, _, ok, err := DigestAtPreSend(profile, generation, state, newer, now)
	if err != nil || !ok {
		t.Fatalf("second attempt = %q, %v", secondText, err)
	}
	if !strings.Contains(secondText, "16:00–17:00, 18:00–19:00") || !strings.HasSuffix(secondText, "\n\nОновлено: 12:00") {
		t.Fatalf("second attempt did not use its own snapshot:\n%s", secondText)
	}
	if firstText == secondText {
		t.Fatal("a safe retry must re-render from the newer pre-send snapshot")
	}
}

// TestDigestFooterReservesBoundBeforeWindows covers change task 4.1: a known
// publication footer is reserved inside every admission candidate before the
// window list is measured, so a tighter effective bound drops whole windows and
// increases the omission count instead of truncating a window or losing the
// footer.
func TestDigestFooterReservesBoundBeforeWindows(t *testing.T) {
	profile := renderTestProfile()
	profile.RegionLabel = strings.Repeat("я", 3800)
	location, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		t.Fatalf("load Kyiv: %v", err)
	}
	now := time.Date(2026, 11, 17, 13, 0, 0, 0, location)
	published := time.Date(2026, 11, 17, 9, 30, 0, 0, time.UTC)
	const footer = "\n\nОновлено: 11:30"

	unknown := digestWindowSnapshot(t, location, 200)
	known := unknown
	known.Provenance = model.Provenance{PublishedAt: published, HasPublishedAt: true}

	knownText, err := RenderDigest(profile, known, now)
	if err != nil {
		t.Fatalf("render known footer digest: %v", err)
	}
	unknownText, err := RenderDigest(profile, unknown, now)
	if err != nil {
		t.Fatalf("render unknown footer digest: %v", err)
	}
	if !strings.HasSuffix(knownText, footer) {
		t.Fatalf("bounded digest lost its footer:\n%s", knownText)
	}
	knownOmitted := digestOmittedWindows(t, knownText)
	unknownOmitted := digestOmittedWindows(t, unknownText)
	if knownOmitted < 1 {
		t.Fatalf("known footer omitted no windows: %d", knownOmitted)
	}
	if knownOmitted <= unknownOmitted {
		t.Fatalf("footer did not force an extra whole-window omission: known=%d unknown=%d", knownOmitted, unknownOmitted)
	}
	for _, label := range digestAdmittedWindows(t, knownText) {
		if !digestWindowLabel.MatchString(label) {
			t.Fatalf("window was truncated instead of omitted: %q", label)
		}
	}
}

var digestWindowLabel = regexp.MustCompile(`^\d{2}:\d{2}–\d{2}:\d{2}( або можливе відключення)?$`)

func digestOmittedWindows(t *testing.T, text string) int {
	t.Helper()
	index := strings.Index(text, "… та ще ")
	if index < 0 {
		return 0
	}
	var omitted int
	if _, err := fmt.Sscanf(text[index:], "… та ще %d відключень", &omitted); err != nil {
		t.Fatalf("parse omission from %q: %v", text[index:], err)
	}
	return omitted
}

func digestAdmittedWindows(t *testing.T, text string) []string {
	t.Helper()
	line := text[strings.LastIndex(text, "<b>")+len("<b>"):]
	line = line[:strings.Index(line, "</b>")]
	line = strings.ReplaceAll(line, "… та ще", "")
	parts := strings.Split(line, ", ")
	admitted := make([]string, 0, len(parts))
	for _, part := range parts {
		if strings.Contains(part, "відключень") {
			continue
		}
		admitted = append(admitted, part)
	}
	return admitted
}

// TestDigestTooLongCountsKnownFooterAtHeaderBound covers the remainder of
// change task 4.2: the unavoidable header is measured together with the known
// publication footer, so a label that fits without a footer still fails with
// ErrDigestTooLong and empty text once the footer is counted.
func TestDigestTooLongCountsKnownFooterAtHeaderBound(t *testing.T) {
	location, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		t.Fatalf("load Kyiv: %v", err)
	}
	now := time.Date(2026, 11, 17, 13, 0, 0, 0, location)
	snapshot := digestSnapshot(t, "2026-11-17", model.StateNoScheduledOutages)

	fits := func(length int) bool {
		profile := renderTestProfile()
		profile.RegionLabel = strings.Repeat("я", length)
		_, err := RenderDigest(profile, snapshot, now)
		return err == nil
	}
	low, high := 0, maxDigestUTF16
	for low < high {
		mid := (low + high + 1) / 2
		if fits(mid) {
			low = mid
		} else {
			high = mid - 1
		}
	}
	if low == maxDigestUTF16 {
		t.Fatal("test premise: an oversized header still fit the bound")
	}

	known := snapshot
	known.Provenance = model.Provenance{
		PublishedAt:    time.Date(2026, 11, 17, 9, 30, 0, 0, time.UTC),
		HasPublishedAt: true,
	}
	profile := renderTestProfile()
	profile.RegionLabel = strings.Repeat("я", low)
	text, err := RenderDigest(profile, known, now)
	if !errors.Is(err, ErrDigestTooLong) || text != "" {
		t.Fatalf("footer at bound = %q, %v; want empty text and ErrDigestTooLong", text, err)
	}
	if _, err := RenderDigest(profile, snapshot, now); err != nil {
		t.Fatalf("premise: the same header without a footer must fit: %v", err)
	}
}

// TestRenderedHeadlinesCarryApprovedEmoji covers change task 3.1 at the
// renderer boundary: the first line the renderer actually selects for every
// alert kind is the approved headline, not merely the matching constant.
func TestRenderedHeadlinesCarryApprovedEmoji(t *testing.T) {
	e := renderTestEvaluator(t)
	profile := renderTestProfile()
	definite := renderTestItem(model.CertaintyDefinite)
	previous := definite
	previous.StartLocal, previous.EndLocal = "13:00", "14:00"
	tomorrowSnapshot := model.Snapshot{State: model.StateScheduled}
	now := timeAt(t, "2026-11-17", "13:00")
	digest, err := RenderDigest(profile, model.Snapshot{DateLabel: "2026-11-17", State: model.StateNoScheduledOutages}, now)
	if err != nil {
		t.Fatalf("render digest: %v", err)
	}

	cases := []struct {
		name  string
		text  string
		first string
	}{
		{"prewarning", e.renderPrewarning(profile, definite, observedInterval{}), "🔔 Наближається відключення"},
		{"late warning", e.renderLateWarning(profile, definite, observedInterval{}), "🔔 Наближається відключення"},
		{"start", e.renderStart(profile, definite, observedInterval{}), "🔴 Почалося відключення за графіком"},
		{"change", e.renderChange(profile, Payload{Primary: &definite, Previous: &previous, Change: "rescheduled"}, model.Snapshot{}), "🔁 Змінено час відключення"},
		{"change to possible", e.renderChange(profile, Payload{Primary: &definite, CertaintyFrom: model.CertaintyDefinite, CertaintyTo: model.CertaintyPossible}, model.Snapshot{}), "🟡 Можливе відключення за графіком"},
		{"certainty confirmed", e.renderChange(profile, Payload{Primary: &definite, CertaintyFrom: model.CertaintyPossible, CertaintyTo: model.CertaintyDefinite}, model.Snapshot{}), "🔔 Наближається відключення"},
		{"cancellation", e.renderCancellation(profile, definite, model.Snapshot{}), "🚫 Скасовано відключення"},
		{"tomorrow publication", e.renderTomorrowPublication(profile, "2026-11-18", tomorrowSnapshot), "📅 Опубліковано графік на завтра"},
		{"tomorrow revision", e.renderTomorrowRevision(profile, "2026-11-18", tomorrowSnapshot, nil), "📅 Змінено графік на завтра"},
		{"restoration", e.renderRestoration(profile, definite, model.Snapshot{}), "⏱️ Відключення за графіком завершилося"},
		{"digest", digest, "🔄 Оновлено графік відключень"},
		{"quiet pre-window", e.renderQuietPrewindow(profile, Payload{QuietWindowStart: timeAt(t, "2026-11-17", "22:00"), QuietWindowEnd: timeAt(t, "2026-11-18", "06:00"), Intervals: []Item{definite}}), "🌙 Підсумок тихих годин"},
		{"quiet post-window", e.renderQuietPostwindow(profile, Payload{DateLabel: "2026-11-17", State: model.StateScheduled, Current: &definite, QuietWindowStart: timeAt(t, "2026-11-17", "22:00"), QuietWindowEnd: timeAt(t, "2026-11-18", "06:00")}), "🌙 Підсумок тихих годин"},
	}
	summaries := map[string]bool{"quiet pre-window": true, "quiet post-window": true}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			first := strings.SplitN(testCase.text, "\n", 2)[0]
			want := "<b>" + testCase.first + "</b>"
			if first != want {
				t.Fatalf("headline = %q, want %q in\n%s", first, want, testCase.text)
			}
			if summaries[testCase.name] {
				return
			}
			if first := []rune(testCase.first)[0]; first < 0x2000 {
				t.Errorf("event headline %q lacks its approved emoji", testCase.first)
			}
		})
	}
}

// TestDigestUnknownPublicationAddsNoSeparator covers the unknown-provenance
// half of change task 4.1 for every digest outcome: no footer and no trailing
// blank-line separator, even when a retrieval time exists.
func TestDigestUnknownPublicationAddsNoSeparator(t *testing.T) {
	profile := renderTestProfile()
	location, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		t.Fatalf("load Kyiv: %v", err)
	}
	now := time.Date(2026, 11, 17, 13, 0, 0, 0, location)
	fetched := time.Date(2026, 11, 17, 9, 45, 0, 0, time.UTC)

	window := renderTestInterval(t, location, "2026-11-17", "16:00", "17:00", model.CertaintyDefinite)
	ended := renderTestInterval(t, location, "2026-11-17", "10:00", "11:00", model.CertaintyDefinite)
	cases := map[string]model.Snapshot{
		"no outages":   {DateLabel: "2026-11-17", State: model.StateNoScheduledOutages, Provenance: model.Provenance{FetchedAt: fetched}},
		"no remaining": {DateLabel: "2026-11-17", State: model.StateScheduled, Intervals: []model.Interval{ended}, Provenance: model.Provenance{FetchedAt: fetched}},
		"windows":      {DateLabel: "2026-11-17", State: model.StateScheduled, Intervals: []model.Interval{window}, Provenance: model.Provenance{FetchedAt: fetched}},
	}
	for name, snapshot := range cases {
		t.Run(name, func(t *testing.T) {
			text, err := RenderDigest(profile, snapshot, now)
			if err != nil {
				t.Fatalf("render digest: %v", err)
			}
			if strings.Contains(text, "\n\n") {
				t.Fatalf("unknown publication produced a footer or separator:\n%q", text)
			}
			if !strings.HasSuffix(text, "</b>") {
				t.Fatalf("unknown publication lost the bound close:\n%q", text)
			}
		})
	}
}

// TestRestorationNeutralForEveryResolvedView covers change task 2.1 across the
// views the removed conditional renderer used to branch on. The view is no
// longer an input, so every case must render the same neutral three-line text
// with no status mark or restoration claim.
func TestRestorationNeutralForEveryResolvedView(t *testing.T) {
	e := renderTestEvaluator(t)
	profile := renderTestProfile()
	item := renderTestItem(model.CertaintyDefinite)
	current := status.IntervalView{StartLocal: "15:00", EndLocal: "16:00"}
	possible := status.IntervalView{StartLocal: "14:30", EndLocal: "16:00"}
	want := "<b>⏱️ Відключення за графіком завершилося</b>\n" +
		"Миколаївщина · Черга <b>1.1</b>\n" +
		"17.11.2026 · <b>14:00–15:00</b>"

	cases := []struct {
		name string
		view status.NowView
	}{
		{"clear", status.NowView{State: model.StateScheduled, PreviousDayCovered: true}},
		{"definite current", status.NowView{State: model.StateScheduled, Current: &current}},
		{"possible current", status.NowView{State: model.StateScheduled, PossibleCurrent: &possible}},
		{"stale", status.NowView{State: model.StateScheduled, Stale: true}},
		{"unpublished", status.NowView{State: model.StateUnpublished}},
		{"unknown", status.NowView{State: model.StateUnknown}},
		{"uncovered previous day", status.NowView{State: model.StateScheduled}},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			text := e.renderRestoration(profile, item, model.Snapshot{})
			if text != want {
				t.Fatalf("restoration text = %q, want %q", text, want)
			}
			for _, forbidden := range []string{"🟢", "🔴", "🟣", "Немає даних", "відновлено електропостачання", "Оновлено:"} {
				if strings.Contains(text, forbidden) {
					t.Errorf("restoration text carries %q: %q", forbidden, text)
				}
			}
		})
	}
}
