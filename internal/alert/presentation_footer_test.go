package alert

import (
	"errors"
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

// publicationAlertText renders the tomorrow-publication alert for the given
// publication time and joins its parts, so footer assertions read the whole
// alert exactly as delivery would.
func publicationAlertText(t *testing.T, profile Profile, e *Evaluator, publishedAt time.Time, hasPublishedAt bool) string {
	t.Helper()
	day := status.DayView{
		Label: "2026-11-18",
		State: model.StateScheduled,
		Snapshot: model.SnapshotRef{Provenance: model.Provenance{
			PublishedAt:    publishedAt,
			HasPublishedAt: hasPublishedAt,
		}},
		Segments: []status.DaySegment{{
			Kind:       status.DaySegmentOutage,
			StartLocal: "14:00",
			EndLocal:   "15:00",
			Certainty:  model.CertaintyDefinite,
			Position:   status.PositionUpcoming,
		}},
	}
	parts, err := RenderTomorrowPublication(profile, day, e.kyiv)
	if err != nil {
		t.Fatalf("render tomorrow publication: %v", err)
	}
	return strings.Join(parts, "\n")
}

// TestAlertFooterUsesPublicationTime covers the footer rule for every
// renderer: the publication alert, individual alerts, and the digest end with
// the generating snapshot's publication time after a blank line, never the
// retrieval time, and quiet summaries carry no footer at all.
func TestAlertFooterUsesPublicationTime(t *testing.T) {
	e := renderTestEvaluator(t)
	profile := renderTestProfile()
	item := renderTestItem(model.CertaintyDefinite)
	published := publishedSnapshot(time.Date(2026, 11, 17, 9, 30, 0, 0, time.UTC))
	const footer = "\n\nОновлено: 11:30"

	t.Run("tomorrow publication", func(t *testing.T) {
		text := publicationAlertText(t, profile, e, published.Provenance.PublishedAt, true)
		if !strings.HasSuffix(text, footer) {
			t.Fatalf("text does not end with the publication footer:\n%s", text)
		}
		if strings.Count(text, "Оновлено:") != 1 {
			t.Fatalf("text has more than one footer:\n%s", text)
		}
	})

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

	// A publication alert without a known publication time omits the footer
	// instead of substituting the retrieval clock.
	withoutFooter := []string{
		publicationAlertText(t, profile, e, time.Time{}, false),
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
			t.Fatalf("summary without a publication time gained a footer: %q", summary)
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

// TestDigestFooterInEveryOutcome covers the digest footer rule: every digest
// outcome ends with the publication footer, and a multipart digest keeps the
// footer on the final part only, with every part inside the bound.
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
			parts, err := RenderDigest(profile, snapshot, nil, now)
			if err != nil {
				t.Fatalf("render digest: %v", err)
			}
			text := strings.Join(parts, "\n")
			if !strings.HasSuffix(text, footer) {
				t.Fatalf("digest does not end with the footer:\n%s", text)
			}
			if strings.Count(text, "Оновлено:") != 1 {
				t.Fatalf("digest has more than one footer:\n%s", text)
			}
		})
	}

	if parts, err := RenderDigest(profile, model.Snapshot{DateLabel: "2026-11-17", State: model.StateNoScheduledOutages}, nil, now); err != nil || strings.Contains(strings.Join(parts, "\n"), "\n\nОновлено:") {
		t.Fatalf("unknown publication time produced a footer: %q, %v", parts, err)
	}

	// A digest too long for one message keeps its footer on the final part
	// only, and every part stays within the bound.
	long := digestSnapshot(t, "2026-11-17", model.StateScheduled, digestHourWindows(t, location, "2026-11-17", 24)...)
	long.Provenance = model.Provenance{FetchedAt: published.Add(15 * time.Minute), PublishedAt: published, HasPublishedAt: true}
	oversized := profile
	oversized.RegionLabel = strings.Repeat("я", 3800)
	parts, err := RenderDigest(oversized, long, nil, now)
	if err != nil {
		t.Fatalf("render bounded digest: %v", err)
	}
	if len(parts) < 2 {
		t.Fatalf("oversized digest parts = %d, want multipart", len(parts))
	}
	for i, part := range parts {
		if digestUnits(part) > maxDigestUTF16 {
			t.Errorf("part %d = %d UTF-16 units, want <= %d", i+1, digestUnits(part), maxDigestUTF16)
		}
		if i == len(parts)-1 {
			if !strings.HasSuffix(part, footer) {
				t.Errorf("final part dropped or truncated the footer:\n%s", part)
			}
		} else if strings.Contains(part, "Оновлено:") {
			t.Errorf("non-final part %d carries a footer:\n%s", i+1, part)
		}
	}
}

// TestDigestErrorsKeepMeaning covers the error contract: sentinels stay
// inspectable through wrapping, errors return no parts, and DigestAtPreSend
// propagates the render error unchanged instead of suppressing.
func TestDigestErrorsKeepMeaning(t *testing.T) {
	profile := renderTestProfile()
	location, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		t.Fatalf("load Kyiv: %v", err)
	}
	now := time.Date(2026, 11, 17, 13, 0, 0, 0, location)

	missingLabel := model.Snapshot{State: model.StateScheduled}
	parts, err := RenderDigest(profile, missingLabel, nil, now)
	if !errors.Is(err, ErrDigestUnusable) || parts != nil {
		t.Fatalf("missing label = %q, %v; want no parts and ErrDigestUnusable", parts, err)
	}

	huge := renderTestProfile()
	huge.RegionLabel = strings.Repeat("я", maxDigestUTF16)
	parts, err = RenderDigest(huge, digestSnapshot(t, "2026-11-17", model.StateNoScheduledOutages), nil, now)
	if !errors.Is(err, ErrDigestTooLong) || parts != nil {
		t.Fatalf("over-bound header = %q, %v; want no parts and ErrDigestTooLong", parts, err)
	}

	window := renderTestInterval(t, location, "2026-11-17", "16:00", "17:00", model.CertaintyDefinite)
	generation := BatchGeneration{State: GenerationOpen}
	state := BatchState{State: model.StateScheduled, Windows: []model.Interval{window}}
	parts, reason, ok, err := DigestAtPreSend(profile, generation, state, missingLabel, nil, now)
	if !errors.Is(err, ErrDigestUnusable) || ok || parts != nil || reason != "" {
		t.Fatalf("pre-send render error = %q, %q, %v, %v; want the propagated error and no suppression", parts, reason, ok, err)
	}
}

// TestDigestRendersFromEachAttemptSnapshot covers the per-attempt rule: every
// attempt renders its rows and footer from that attempt's pre-send snapshot,
// never from the generation or the send clock.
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

	firstParts, _, ok, err := DigestAtPreSend(profile, generation, state, older, nil, now)
	if err != nil || !ok {
		t.Fatalf("first attempt = %q, %v", firstParts, err)
	}
	firstText := strings.Join(firstParts, "\n")
	if !strings.Contains(firstText, "16:00–17:00") || strings.Contains(firstText, "18:00") || !strings.HasSuffix(firstText, "\n\nОновлено: 10:00") {
		t.Fatalf("first attempt mixed snapshots:\n%s", firstText)
	}

	secondParts, _, ok, err := DigestAtPreSend(profile, generation, state, newer, nil, now)
	if err != nil || !ok {
		t.Fatalf("second attempt = %q, %v", secondParts, err)
	}
	secondText := strings.Join(secondParts, "\n")
	if !strings.Contains(secondText, "16:00–17:00") || !strings.Contains(secondText, "18:00–19:00") || !strings.HasSuffix(secondText, "\n\nОновлено: 12:00") {
		t.Fatalf("second attempt did not use its own snapshot:\n%s", secondText)
	}
	if firstText == secondText {
		t.Fatal("a safe retry must re-render from the newer pre-send snapshot")
	}
}

// TestDigestTooLongCountsKnownFooterAtHeaderBound covers the footer-at-bound
// rule: a frame that fits without a footer fails with ErrDigestTooLong and no
// parts once the footer is counted.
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
		_, err := RenderDigest(profile, snapshot, nil, now)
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
	parts, err := RenderDigest(profile, known, nil, now)
	if !errors.Is(err, ErrDigestTooLong) || parts != nil {
		t.Fatalf("footer at bound = %q, %v; want no parts and ErrDigestTooLong", parts, err)
	}
	if _, err := RenderDigest(profile, snapshot, nil, now); err != nil {
		t.Fatalf("premise: the same header without a footer must fit: %v", err)
	}
}

// TestRenderedHeadlinesCarryApprovedEmoji covers the headline rule at the
// renderer boundary: the first line the renderer actually selects for every
// alert kind is the approved headline, not merely the matching constant.
func TestRenderedHeadlinesCarryApprovedEmoji(t *testing.T) {
	e := renderTestEvaluator(t)
	profile := renderTestProfile()
	definite := renderTestItem(model.CertaintyDefinite)
	previous := definite
	previous.StartLocal, previous.EndLocal = "13:00", "14:00"
	now := timeAt(t, "2026-11-17", "13:00")
	digestParts, err := RenderDigest(profile, model.Snapshot{DateLabel: "2026-11-17", State: model.StateNoScheduledOutages}, nil, now)
	if err != nil {
		t.Fatalf("render digest: %v", err)
	}
	digest := strings.Join(digestParts, "\n")
	publication := publicationAlertText(t, profile, e, time.Time{}, false)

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
		{"tomorrow publication", publication, "📅 Опубліковано графік на завтра"},
		{"tomorrow revision", e.renderTomorrowRevision(profile, "2026-11-18", model.Snapshot{State: model.StateScheduled}, nil), "📅 Змінено графік на завтра"},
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
// rule for every digest outcome: no footer and no trailing blank-line
// separator, even when a retrieval time exists.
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
		"no outages":   {Queue: "1.1", DateLabel: "2026-11-17", State: model.StateNoScheduledOutages, Provenance: model.Provenance{FetchedAt: fetched}},
		"no remaining": {Queue: "1.1", DateLabel: "2026-11-17", State: model.StateScheduled, Intervals: []model.Interval{ended}, Provenance: model.Provenance{FetchedAt: fetched}},
		"windows":      {Queue: "1.1", DateLabel: "2026-11-17", State: model.StateScheduled, Intervals: []model.Interval{window}, Provenance: model.Provenance{FetchedAt: fetched}},
	}
	for name, snapshot := range cases {
		t.Run(name, func(t *testing.T) {
			parts, err := RenderDigest(profile, snapshot, nil, now)
			if err != nil {
				t.Fatalf("render digest: %v", err)
			}
			text := strings.Join(parts, "\n")
			if strings.Contains(text, "\n\n") {
				t.Fatalf("unknown publication produced a footer or separator:\n%q", text)
			}
			if strings.Contains(text, "\n\nОновлено:") {
				t.Fatalf("unknown publication produced a footer:\n%q", text)
			}
		})
	}
}

// TestRestorationNeutralForEveryResolvedView covers the restoration rule
// across the views the removed conditional renderer used to branch on. The
// view is no longer an input, so every case must render the same neutral
// three-line text with no status mark or restoration claim.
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
