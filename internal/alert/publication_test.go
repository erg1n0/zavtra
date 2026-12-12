package alert

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/identity"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/schedule/presentation"
	"energy-mk/internal/schedule/status"
)

// renderTestPublication renders the publication alert for one resolved day and
// joins its parts, so wording assertions read against the whole alert.
func renderTestPublication(t *testing.T, profile Profile, e *Evaluator, label string, segments []status.DaySegment) string {
	t.Helper()
	day := status.DayView{Label: label, State: model.StateScheduled, Segments: segments}
	parts, err := RenderTomorrowPublication(profile, day, e.kyiv)
	if err != nil {
		t.Fatalf("render tomorrow publication: %v", err)
	}
	return strings.Join(parts, "\n")
}

// publicationDayView builds the 2026-12-06 queue 4.1 publication fixture: the
// same scheduled rows /tomorrow renders, ending with the trailing green gap,
// and a known publication time.
func publicationDayView(t *testing.T, kyiv *time.Location) status.DayView {
	t.Helper()
	published := time.Date(2026, 12, 5, 17, 51, 0, 0, time.UTC)
	segments := []status.DaySegment{
		{Kind: status.DaySegmentOutage, StartLocal: "17:00", EndLocal: "17:30", Certainty: model.CertaintyDefinite, Position: status.PositionUpcoming},
		{Kind: status.DaySegmentOutage, StartLocal: "17:30", EndLocal: "20:00", Certainty: model.CertaintyDefinite, Position: status.PositionUpcoming},
		{Kind: status.DaySegmentOutage, StartLocal: "20:00", EndLocal: "20:30", Certainty: model.CertaintyDefinite, Position: status.PositionUpcoming},
		{Kind: status.DaySegmentPowerGap, StartLocal: "20:30", EndLocal: "00:00", Position: status.PositionUpcoming},
	}
	return status.DayView{
		Queue:    "4.1",
		Label:    "2026-12-06",
		State:    model.StateScheduled,
		Snapshot: model.SnapshotRef{ID: "snap-4.1", DateLabel: "2026-12-06", Provenance: model.Provenance{PublishedAt: published, HasPublishedAt: true}},
		Segments: segments,
	}
}

func TestRenderTomorrowPublicationMatchesTomorrowRows(t *testing.T) {
	e := renderTestEvaluator(t)
	profile := renderTestProfile()
	profile.Queue = "4.1"
	day := publicationDayView(t, e.kyiv)

	parts, err := RenderTomorrowPublication(profile, day, e.kyiv)
	if err != nil {
		t.Fatalf("render publication: %v", err)
	}
	if len(parts) != 1 {
		t.Fatalf("publication parts = %d, want one message for a fitting timeline", len(parts))
	}
	want := "<b>📅 Опубліковано графік на завтра</b>\n" +
		"Миколаївщина · Черга <b>4.1</b>\n" +
		"Розклад на завтра (2026-12-06):\n" +
		"• 🔴 <b>+</b> 17:00–17:30\n" +
		"• 🔴 <b>+</b> 17:30–20:00\n" +
		"• 🔴 <b>+</b> 20:00–20:30\n" +
		"• 🟢 <b>+</b> 20:30–00:00" +
		"\n\nОновлено: 19:51"
	if parts[0] != want {
		t.Fatalf("publication = %q, want %q", parts[0], want)
	}
	if strings.Contains(parts[0], "Черга <b>4.1</b> розклад") {
		t.Errorf("publication repeats the queue in the dated header:\n%s", parts[0])
	}
}

func TestRenderTomorrowPublicationNoOutagesKeepsSentence(t *testing.T) {
	e := renderTestEvaluator(t)
	profile := renderTestProfile()
	day := status.DayView{
		Label:    "2026-12-06",
		State:    model.StateNoScheduledOutages,
		Snapshot: model.SnapshotRef{DateLabel: "2026-12-06", Provenance: model.Provenance{PublishedAt: time.Date(2026, 12, 5, 17, 51, 0, 0, time.UTC), HasPublishedAt: true}},
	}
	parts, err := RenderTomorrowPublication(profile, day, e.kyiv)
	if err != nil {
		t.Fatalf("render publication: %v", err)
	}
	if len(parts) != 1 {
		t.Fatalf("publication parts = %d, want one", len(parts))
	}
	if !strings.Contains(parts[0], "06.12.2026 · <b>відключень не заплановано</b>") {
		t.Fatalf("publication lacks the explicit no-outages sentence:\n%s", parts[0])
	}
	if !strings.HasSuffix(parts[0], "\n\nОновлено: 19:51") {
		t.Fatalf("publication lacks the publication-time footer:\n%s", parts[0])
	}
}

// publicationSnapshot builds one fixed-label snapshot for the publication
// regression: the provenance keeps the supplied publication time so the alert
// footer stays deterministic.
func publicationSnapshot(label string, state model.PublicationState, fetched, published time.Time, intervals ...model.Interval) model.Snapshot {
	return model.Snapshot{
		ID:        "snap-" + label,
		Source:    model.SourceID("ranok"),
		Region:    model.RegionID("mykolaiv"),
		Operator:  model.OperatorID("mykolaivoblenergo"),
		Queue:     model.QueueKey("1.1"),
		DateLabel: label,
		State:     state,
		Intervals: intervals,
		Provenance: model.Provenance{
			Source:          "ranok",
			PayloadVersion:  "ranok-v1",
			Digest:          "digest-" + label,
			FetchedAt:       fetched,
			FirstObservedAt: fetched,
			PublishedAt:     published,
			HasPublishedAt:  !published.IsZero(),
		},
	}
}

// TestRenderTomorrowPublicationPublishedEmptyCrossingRows pins the published-
// empty tomorrow case: a trusted previous-day outage crossing Kyiv midnight
// resolves to outage and gap segments even though tomorrow itself published no
// outages, so the publication must render the same shared day-timeline rows
// /tomorrow renders instead of the explicit no-outages sentence. Without such
// a crossing the published-empty day keeps its no-outages sentence.
func TestRenderTomorrowPublicationPublishedEmptyCrossingRows(t *testing.T) {
	kyiv, err := time.LoadLocation(status.KyivZone)
	if err != nil {
		t.Fatalf("load Kyiv: %v", err)
	}
	e := renderTestEvaluator(t)
	profile := renderTestProfile()
	queue := model.QueueKey("1.1")
	now := time.Date(2026, 12, 5, 15, 51, 0, 0, time.UTC)
	resolver, err := status.New(clock.NewFakeClock(now))
	if err != nil {
		t.Fatalf("new resolver: %v", err)
	}
	crossing := model.Interval{
		ID:        "iv-crossing",
		Queue:     queue,
		DateLabel: "2026-12-05",
		Start:     time.Date(2026, 12, 5, 23, 0, 0, 0, kyiv),
		End:       time.Date(2026, 12, 6, 1, 0, 0, 0, kyiv),
		Certainty: model.CertaintyDefinite,
	}
	previous := publicationSnapshot("2026-12-05", model.StateScheduled, now.Add(-2*time.Hour), now.Add(-2*time.Hour), crossing)
	tomorrow := publicationSnapshot("2026-12-06", model.StateNoScheduledOutages, now, now)

	t.Run("crossing renders the shared rows", func(t *testing.T) {
		day := resolver.Tomorrow([]model.Snapshot{previous, tomorrow}, queue)
		if day.State != model.StateNoScheduledOutages {
			t.Fatalf("state = %q, want published-empty", day.State)
		}
		if len(day.Segments) != 2 {
			t.Fatalf("segments = %d, want the crossing outage and its trailing gap", len(day.Segments))
		}
		parts, err := RenderTomorrowPublication(profile, day, e.kyiv)
		if err != nil {
			t.Fatalf("render publication: %v", err)
		}
		if len(parts) != 1 {
			t.Fatalf("publication parts = %d, want one fitting message", len(parts))
		}
		joined := parts[0]
		if strings.Contains(joined, "відключень не заплановано") {
			t.Fatalf("publication replaced the crossing rows with the no-outages sentence:\n%s", joined)
		}
		wantRows := presentation.RenderDay(day, e.kyiv).Rows
		if len(wantRows) != len(day.Segments) {
			t.Fatalf("shared renderer rows = %d, want one per segment %d", len(wantRows), len(day.Segments))
		}
		for _, row := range wantRows {
			if !strings.Contains(joined, row) {
				t.Fatalf("publication lacks shared row %q:\n%s", row, joined)
			}
		}
		if !strings.Contains(joined, "Розклад на завтра (2026-12-06):") {
			t.Fatalf("publication lacks the dated tomorrow header:\n%s", joined)
		}
		if !strings.HasSuffix(joined, "\n\nОновлено: 17:51") {
			t.Fatalf("publication footer is not the tomorrow publication time:\n%s", joined)
		}
	})

	t.Run("no crossing keeps the no-outages sentence", func(t *testing.T) {
		day := resolver.Tomorrow([]model.Snapshot{tomorrow}, queue)
		if day.State != model.StateNoScheduledOutages || len(day.Segments) != 0 {
			t.Fatalf("state = %q segments = %d, want published-empty without segments", day.State, len(day.Segments))
		}
		parts, err := RenderTomorrowPublication(profile, day, e.kyiv)
		if err != nil {
			t.Fatalf("render publication: %v", err)
		}
		if len(parts) != 1 {
			t.Fatalf("publication parts = %d, want one", len(parts))
		}
		if !strings.Contains(parts[0], "06.12.2026 · <b>відключень не заплановано</b>") {
			t.Fatalf("publication lost the no-outages sentence:\n%s", parts[0])
		}
	})
}

// TestRenderTomorrowPublicationMultipartReplacesCompactFallback pins task 5.7:
// a longest synthetic publication fixture exceeds the 4096 UTF-16 bound and a
// fitting timeline stays one message, so the renderer must split the oversized
// one into N>1 ordered whole-row parts that together carry every timeline row
// exactly once and in order, keep each part within the bound, produce no
// omission, ellipsis, or compact substitute, put a visible "(k/N)" marker on
// every part including the final one, and place the publication-time footer on
// the final part only; re-evaluating the same frozen publication reproduces no
// new parts.
func TestRenderTomorrowPublicationMultipartReplacesCompactFallback(t *testing.T) {
	e := renderTestEvaluator(t)
	profile := renderTestProfile()
	profile.RegionLabel = strings.Repeat("а", 3800)
	label := "2026-12-06"
	published := time.Date(2026, 12, 5, 17, 51, 0, 0, time.UTC)

	const total = 40
	segments := make([]status.DaySegment, 0, total)
	for i := range total {
		start := i * 30
		segments = append(segments, status.DaySegment{
			Kind:       status.DaySegmentOutage,
			StartLocal: minuteLabel(start),
			EndLocal:   minuteLabel(start + 30),
			Certainty:  model.CertaintyDefinite,
			Position:   status.PositionUpcoming,
		})
	}
	day := status.DayView{
		Label: label, State: model.StateScheduled,
		Snapshot: model.SnapshotRef{DateLabel: label, Provenance: model.Provenance{
			PublishedAt: published, HasPublishedAt: true,
		}},
		Segments: segments,
	}

	// The expected unsplit message and its rows, derived from the fixture
	// arithmetic, are the independent source of truth the splitter must
	// reproduce exactly once and in order.
	frame := "<b>📅 Опубліковано графік на завтра</b>\n" + profile.RegionLabel + " · Черга <b>1.1</b>\n" +
		"Розклад на завтра (2026-12-06):\n"
	wantRows := make([]string, 0, total)
	for i := range total {
		wantRows = append(wantRows, "• 🔴 <b>+</b> "+minuteLabel(i*30)+"–"+minuteLabel(i*30+30))
	}
	footer := "\n\nОновлено: 19:51"

	// The fixture's single unsplit message really exceeds the bound, so the
	// split is forced and not a defensive re-partition of a fitting timeline.
	if units := digestUnits(frame + strings.Join(wantRows, "\n") + footer); units <= maxDigestUTF16 {
		t.Fatalf("oversized publication fixture is %d units, want > %d", units, maxDigestUTF16)
	}

	parts, err := RenderTomorrowPublication(profile, day, e.kyiv)
	if err != nil {
		t.Fatalf("render publication: %v", err)
	}
	n := len(parts)
	if n < 2 {
		t.Fatalf("publication parts = %d, want an ordered multipart sequence", n)
	}

	var gotRows []string
	for i, part := range parts {
		if units := digestUnits(part); units > maxDigestUTF16 {
			t.Errorf("part %d is %d units, want at most %d", i+1, units, maxDigestUTF16)
		}
		if !strings.HasPrefix(part, frame) {
			t.Errorf("part %d lacks the repeated frame:\n%s", i+1, part)
		}
		marker := "(" + strconv.Itoa(i+1) + "/" + strconv.Itoa(n) + ")"
		if !strings.Contains(part, marker) {
			t.Errorf("part %d lacks the %q part marker:\n%s", i+1, marker, part)
		}
		// The marker ends the part body on every part, including the final one,
		// and only the final part carries the footer after it.
		tail := part
		if i == n-1 {
			if !strings.HasSuffix(part, footer) {
				t.Errorf("final part lacks the publication-time footer:\n%s", part)
			}
			tail = strings.TrimSuffix(part, footer)
		} else if strings.Contains(part, "Оновлено:") {
			t.Errorf("non-final part %d carries a footer:\n%s", i+1, part)
		}
		if !strings.HasSuffix(tail, marker) {
			t.Errorf("part %d does not end with the exact %q marker:\n%s", i+1, marker, part)
		}
		if strings.Contains(part, "…") {
			t.Errorf("part %d carries an ellipsis / omission marker:\n%s", i+1, part)
		}
		for _, line := range strings.Split(part, "\n") {
			if strings.HasPrefix(line, "• ") {
				gotRows = append(gotRows, line)
			}
		}
	}

	// Every timeline row appears exactly once, in order, as a whole row: no
	// omission, ellipsis, or compact substitute can satisfy all of these.
	if len(gotRows) != len(wantRows) {
		t.Fatalf("publication carries %d rows, want %d", len(gotRows), len(wantRows))
	}
	for i := range wantRows {
		if gotRows[i] != wantRows[i] {
			t.Errorf("row %d = %q, want %q (in order)", i, gotRows[i], wantRows[i])
		}
	}
	for _, row := range wantRows {
		if strings.Count(strings.Join(parts, "\n"), row) != 1 {
			t.Errorf("row %q does not appear exactly once across the parts", row)
		}
	}

	// Re-evaluating the already-frozen publication reproduces no new parts: the
	// group store reports the predecessor outcome and nothing is created.
	t.Run("re-evaluation reproduces no new parts", func(t *testing.T) {
		store := &freezeRecorder{outcome: FreezeDuplicate}
		eval := &Evaluator{intents: store}
		base := Payload{
			DateLabel:      label,
			SnapshotDigest: "digest-1",
			Source:         "offenergy",
			State:          model.StateScheduled,
		}
		now := time.Date(2026, 12, 5, 18, 0, 0, 0, e.kyiv)
		expiresAt := time.Date(2026, 12, 6, 0, 0, 0, 0, e.kyiv)
		var report Report
		if err := eval.freezePublication(context.Background(), profile, label, base, parts, now, expiresAt, now, &report); err != nil {
			t.Fatalf("freeze publication: %v", err)
		}
		if report.Created != 0 {
			t.Errorf("re-evaluation created %d parts, want none", report.Created)
		}
		if store.calls != 1 {
			t.Errorf("FreezeGroup calls = %d, want 1", store.calls)
		}
		for i, part := range store.parts {
			if part.PlannedFacts.PartIndex != i+1 || part.PlannedFacts.PartCount != len(parts) {
				t.Errorf("part %d provenance = %+v", i+1, part.PlannedFacts)
			}
		}
	})
}

// TestRenderTomorrowPublicationMultipartExactMarkersBoundsLabels pins the
// splitter contract for a labelled multipart publication: every part repeats
// the label and the exact "(k/N)" marker, only the final part carries the
// publication-time footer, each part stays within the digest UTF-16 bound,
// and the concatenated rows are the unsplit timeline exactly once and in
// order. The label is reserved before any part is formed, so no labelled part
// can exceed the bound.
func TestRenderTomorrowPublicationMultipartExactMarkersBoundsLabels(t *testing.T) {
	e := renderTestEvaluator(t)
	profile := renderTestProfile()
	profile.RegionLabel = strings.Repeat("а", 3800)
	label := "🧪 ТЕСТОВЕ ПОВІДОМЛЕННЯ (не сповіщення)"

	const total = 40
	segments := make([]status.DaySegment, 0, total+1)
	for i := range total {
		start := i * 30
		end := start + 30
		segments = append(segments, status.DaySegment{
			Kind:       status.DaySegmentOutage,
			StartLocal: minuteLabel(start),
			EndLocal:   minuteLabel(end),
			Certainty:  model.CertaintyDefinite,
			Position:   status.PositionUpcoming,
		})
	}
	segments = append(segments, status.DaySegment{
		Kind: status.DaySegmentPowerGap, StartLocal: "20:00", EndLocal: "00:00", Position: status.PositionUpcoming,
	})
	day := status.DayView{
		Label: "2026-12-06", State: model.StateScheduled,
		Snapshot: model.SnapshotRef{DateLabel: "2026-12-06", Provenance: model.Provenance{
			PublishedAt: time.Date(2026, 12, 5, 17, 51, 0, 0, time.UTC), HasPublishedAt: true,
		}},
		Segments: segments,
	}

	// The expected rows, derived from the fixture arithmetic, are the exact
	// ordered whole-row bullets the splitter must reproduce once each.
	wantRows := make([]string, 0, total+1)
	for i := range total {
		start := i * 30
		wantRows = append(wantRows, "• 🔴 <b>+</b> "+minuteLabel(start)+"–"+minuteLabel(start+30))
	}
	wantRows = append(wantRows, "• 🟢 <b>+</b> 20:00–00:00")

	parts, err := RenderTomorrowPublicationLabelled(profile, day, e.kyiv, label)
	if err != nil {
		t.Fatalf("render labelled multipart publication: %v", err)
	}
	n := len(parts)
	if n < 2 {
		t.Fatalf("parts = %d, want an ordered multipart sequence", n)
	}
	frame := label + "\n<b>📅 Опубліковано графік на завтра</b>\n" +
		profile.RegionLabel + " · Черга <b>1.1</b>\nРозклад на завтра (2026-12-06):\n"

	var gotRows []string
	for i, part := range parts {
		if digestUnits(part) > maxDigestUTF16 {
			t.Errorf("part %d is %d units, want at most %d", i+1, digestUnits(part), maxDigestUTF16)
		}
		if !strings.HasPrefix(part, frame) {
			t.Errorf("part %d lacks the repeated frame with the reserved label:\n%s", i+1, part)
		}
		marker := "(" + strconv.Itoa(i+1) + "/" + strconv.Itoa(n) + ")"
		if i == n-1 {
			if !strings.HasSuffix(part, "\n\nОновлено: 19:51") {
				t.Errorf("final part %d lacks the publication-time footer:\n%s", i+1, part)
			}
			if strings.HasSuffix(part, marker) {
				t.Errorf("final part %d carries a row marker it must not:\n%s", i+1, part)
			}
		} else {
			if !strings.HasSuffix(part, marker) {
				t.Errorf("part %d lacks the exact %q marker:\n%s", i+1, marker, part)
			}
			if strings.Contains(part, "Оновлено:") {
				t.Errorf("non-final part %d carries a footer:\n%s", i+1, part)
			}
		}
		for _, line := range strings.Split(part, "\n") {
			if strings.HasPrefix(line, "• ") {
				gotRows = append(gotRows, line)
			}
		}
	}
	if len(gotRows) != len(wantRows) {
		t.Fatalf("publication carries %d rows, want %d", len(gotRows), len(wantRows))
	}
	for i := range wantRows {
		if gotRows[i] != wantRows[i] {
			t.Errorf("row %d = %q, want %q (in order)", i, gotRows[i], wantRows[i])
		}
	}
	for _, row := range wantRows {
		if strings.Count(strings.Join(parts, "\n"), row) != 1 {
			t.Errorf("row %q does not appear exactly once across the parts", row)
		}
	}
}

func minuteLabel(minutes int) string {
	hh := minutes / 60 % 24
	mm := minutes % 60
	return twoDigits(hh) + ":" + twoDigits(mm)
}

func twoDigits(value int) string {
	if value < 10 {
		return "0" + itoa(value)
	}
	return itoa(value)
}

// freezeRecorder captures one FreezeGroup decision.
type freezeRecorder struct {
	outcome FreezeOutcome
	group   string
	parts   []Intent
	calls   int
}

func (s *freezeRecorder) FreezeGroup(_ context.Context, group string, parts []Intent) (FreezeOutcome, error) {
	s.calls++
	s.group = group
	s.parts = parts
	return s.outcome, nil
}

// noFreezeStore lacks FreezeGroup, so a multipart publication must fail closed.
type noFreezeStore struct{}

func (s *freezeRecorder) Pending(_ context.Context, _ identity.UserID) ([]Intent, error) {
	return nil, nil
}

func (s *freezeRecorder) Exists(_ context.Context, _ string) (bool, error) {
	return false, nil
}

func (s *freezeRecorder) Insert(_ context.Context, _ Intent) (bool, error) {
	return false, nil
}

func (s *freezeRecorder) Cancel(_ context.Context, _ []string) error {
	return nil
}

func (noFreezeStore) Pending(_ context.Context, _ identity.UserID) ([]Intent, error) {
	return nil, nil
}

func (noFreezeStore) Exists(_ context.Context, _ string) (bool, error) {
	return false, nil
}

func (noFreezeStore) Insert(_ context.Context, _ Intent) (bool, error) {
	return false, nil
}

func (noFreezeStore) Cancel(_ context.Context, _ []string) error {
	return nil
}

func TestEvaluatorFreezesMultipartPublicationParts(t *testing.T) {
	profile := renderTestProfile()
	label := "2026-12-06"
	kyiv, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		t.Fatalf("load Kyiv: %v", err)
	}
	now := time.Date(2026, 12, 5, 18, 0, 0, 0, kyiv)
	expiresAt := time.Date(2026, 12, 6, 0, 0, 0, 0, kyiv)
	base := Payload{
		DateLabel:      label,
		SnapshotDigest: "digest-1",
		Source:         "offenergy",
		State:          model.StateScheduled,
	}
	parts := []string{"part one", "part two", "part three"}

	t.Run("inserted", func(t *testing.T) {
		store := &freezeRecorder{outcome: FreezeInserted}
		e := &Evaluator{intents: store}
		var report Report
		if err := e.freezePublication(context.Background(), profile, label, base, parts, now, expiresAt, now, &report); err != nil {
			t.Fatalf("freeze publication: %v", err)
		}
		if store.calls != 1 || store.group != tompubGroupKey(profile, label) {
			t.Fatalf("freeze group = %q after %d calls, want %q once", store.group, store.calls, tompubGroupKey(profile, label))
		}
		if !strings.HasPrefix(store.group, "tompub-group|") {
			t.Errorf("group key %q is not in the tompub-group namespace", store.group)
		}
		if len(store.parts) != len(parts) {
			t.Fatalf("frozen parts = %d, want %d", len(store.parts), len(parts))
		}
		for i, intent := range store.parts {
			if intent.Kind != KindTomorrowPublication {
				t.Errorf("part %d kind = %s, want tomorrow_publication", i, intent.Kind)
			}
			payload, err := intent.Decode()
			if err != nil {
				t.Fatalf("decode part %d: %v", i, err)
			}
			if payload.Text != parts[i] {
				t.Errorf("part %d text = %q, want %q", i, payload.Text, parts[i])
			}
			if payload.DateLabel != label || payload.SnapshotDigest != "digest-1" || payload.Queue != profile.Queue {
				t.Errorf("part %d payload lacks the publication identity: %+v", i, payload)
			}
			if !intent.NotBefore.Equal(now) || !intent.ExpiresAt.Equal(expiresAt) {
				t.Errorf("part %d bounds = %v..%v, want the publication expiry", i, intent.NotBefore, intent.ExpiresAt)
			}
			if intent.SemanticSubject == "" {
				t.Errorf("part %d lacks the cross-source semantic subject", i)
			}
		}
		if report.Created != len(parts) {
			t.Errorf("report.Created = %d, want %d", report.Created, len(parts))
		}
	})

	t.Run("duplicate inserts nothing", func(t *testing.T) {
		store := &freezeRecorder{outcome: FreezeDuplicate}
		e := &Evaluator{intents: store}
		var report Report
		if err := e.freezePublication(context.Background(), profile, label, base, parts, now, expiresAt, now, &report); err != nil {
			t.Fatalf("freeze publication: %v", err)
		}
		if report.Created != 0 {
			t.Errorf("re-evaluation created %d parts, want none", report.Created)
		}
	})

	t.Run("no group support fails closed", func(t *testing.T) {
		e := &Evaluator{intents: noFreezeStore{}}
		var report Report
		if err := e.freezePublication(context.Background(), profile, label, base, parts, now, expiresAt, now, &report); err == nil {
			t.Fatal("multipart publication without a group store must fail closed")
		}
		if report.Created != 0 {
			t.Errorf("failed freeze created %d parts", report.Created)
		}
	})
}
