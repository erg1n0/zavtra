package miyinvertor

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
)

func kyivFetch(year int, month time.Month, day, hour, minute int) time.Time {
	return time.Date(year, month, day, hour, minute, 0, 0, kyivLocation)
}

func defaultRegistry(t *testing.T) *source.RegionRegistry {
	t.Helper()
	registry, err := source.NewRegionRegistry(source.DefaultRegions())
	if err != nil {
		t.Fatalf("region registry: %v", err)
	}
	return registry
}

func mustNormalize(t *testing.T, raw source.RawPayload, registry *source.RegionRegistry) Result {
	t.Helper()
	result, err := Normalize(raw, registry)
	if err != nil {
		t.Fatalf("normalize: %v", err)
	}
	return result
}

func snapshotFor(result Result, operator model.OperatorID, queue model.QueueKey, label string) model.Snapshot {
	for _, snapshot := range result.Snapshots {
		if snapshot.Operator == operator && snapshot.Queue == queue && snapshot.DateLabel == label {
			return snapshot
		}
	}
	return model.Snapshot{}
}

func replaceOnce(t *testing.T, body []byte, old, new string) []byte {
	t.Helper()
	if !bytes.Contains(body, []byte(old)) {
		t.Fatalf("fixture does not contain %q", old)
	}
	return []byte(strings.Replace(string(body), old, new, 1))
}

// dnemFixture derives the ДнЕМ page from the observed ЦЕК document: the
// source serves the same layout, and the operator identity appears in the
// title, headings, metadata and breadcrumb. A title-only edit would leave a
// contradictory heading and must be rejected by identity validation.
func dnemFixture(t *testing.T, cek []byte) []byte {
	t.Helper()
	const cekIdentity = "Дніпропетровська область (ЦЕК)"
	if !bytes.Contains(cek, []byte(cekIdentity)) {
		t.Fatalf("fixture does not contain %q", cekIdentity)
	}
	return []byte(strings.ReplaceAll(string(cek), cekIdentity, "Дніпропетровська область"))
}

// --- parsing observed fixtures (tasks 1.3, 1.5, 1.6) ---

func TestParseObservedOperatorPages(t *testing.T) {
	fetchedAt := kyivFetch(2026, time.November, 23, 12, 0)
	cases := []struct {
		name          string
		page          Page
		updated       string
		firstToday    []Window
		firstPossible []Window
		tomorrowWait  bool
	}{
		{
			name:    "mykolaiv",
			page:    PageMykolaiv,
			updated: "23 листопада о 21:54",
			firstToday: []Window{
				{StartMinutes: 7*60 + 30, EndMinutes: 10 * 60},
				{StartMinutes: 14*60 + 30, EndMinutes: 19 * 60},
			},
			firstPossible: []Window{
				{StartMinutes: 10 * 60, EndMinutes: 10*60 + 30},
				{StartMinutes: 19 * 60, EndMinutes: 20*60 + 30},
			},
		},
		{
			name:    "dnipro-cek",
			page:    PageDniproCEK,
			updated: "23 листопада о 16:29",
			firstToday: []Window{
				{StartMinutes: 11 * 60, EndMinutes: 14*60 + 30},
				{StartMinutes: 18 * 60, EndMinutes: 21*60 + 30},
			},
			tomorrowWait: true,
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			publication, err := Parse(fixture(t, testCase.name), fetchedAt)
			if err != nil {
				t.Fatalf("parse: %v", err)
			}
			if publication.Page != testCase.page {
				t.Fatalf("page = %s, want %s", publication.Page, testCase.page)
			}
			if publication.StructureVersion != PayloadStructureVersion {
				t.Fatalf("structure version = %q, want %q", publication.StructureVersion, PayloadStructureVersion)
			}
			if !publication.HasUpdated || publication.UpdatedRaw != testCase.updated {
				t.Fatalf("updated = %q (set %v), want %q", publication.UpdatedRaw, publication.HasUpdated, testCase.updated)
			}
			if publication.Suspended {
				t.Fatal("fixture is not suspended")
			}
			if got := len(publication.Queues); got != 12 {
				t.Fatalf("queues = %d, want 12", got)
			}
			queue := publication.Queues[0]
			if queue.External != "1.1" || len(queue.Days) != 2 {
				t.Fatalf("first queue = %+v, want 1.1 with two days", queue)
			}
			today, tomorrow := queue.Days[0], queue.Days[1]
			if today.Label != "2026-11-23" || today.Relative != "today" || today.State != DayScheduled {
				t.Fatalf("today = %+v", today)
			}
			if len(today.Definite) != len(testCase.firstToday) || len(today.Possible) != len(testCase.firstPossible) {
				t.Fatalf("today windows = %+v/%+v, want %+v/%+v",
					today.Definite, today.Possible, testCase.firstToday, testCase.firstPossible)
			}
			for index := range testCase.firstToday {
				if today.Definite[index] != testCase.firstToday[index] {
					t.Fatalf("definite[%d] = %+v, want %+v", index, today.Definite[index], testCase.firstToday[index])
				}
			}
			for index := range testCase.firstPossible {
				if today.Possible[index] != testCase.firstPossible[index] {
					t.Fatalf("possible[%d] = %+v, want %+v", index, today.Possible[index], testCase.firstPossible[index])
				}
			}
			if tomorrow.Label != "2026-11-24" {
				t.Fatalf("tomorrow label = %s, want 2026-11-24", tomorrow.Label)
			}
			if testCase.tomorrowWait {
				if tomorrow.State != DayUnpublished || len(tomorrow.Definite)+len(tomorrow.Possible) != 0 {
					t.Fatalf("tomorrow = %+v, want the unpublished marker", tomorrow)
				}
			} else if tomorrow.State != DayScheduled {
				t.Fatalf("tomorrow state = %s, want scheduled", tomorrow.State)
			}
			wantQueues := make(map[string]bool, 12)
			for group := 1; group <= 6; group++ {
				for half := 1; half <= 2; half++ {
					wantQueues[fmt.Sprintf("%d.%d", group, half)] = true
				}
			}
			hasPossible := len(testCase.firstPossible) > 0
			for _, queue := range publication.Queues {
				if !wantQueues[queue.External] {
					t.Fatalf("unexpected queue %q", queue.External)
				}
				delete(wantQueues, queue.External)
				if len(queue.Days) != 2 {
					t.Fatalf("queue %s days = %d, want today and tomorrow", queue.External, len(queue.Days))
				}
				for _, day := range queue.Days {
					if day.Label != "2026-11-23" && day.Label != "2026-11-24" {
						t.Fatalf("queue %s day label = %s", queue.External, day.Label)
					}
					if got := len(day.Possible) > 0; got != hasPossible {
						t.Fatalf("queue %s day %s possible windows = %d, want hasPossible=%v",
							queue.External, day.Label, len(day.Possible), hasPossible)
					}
					if testCase.tomorrowWait && day.Label == "2026-11-24" {
						if day.State != DayUnpublished || len(day.Definite)+len(day.Possible) != 0 {
							t.Fatalf("queue %s tomorrow = %+v, want unpublished", queue.External, day)
						}
						continue
					}
					if day.State != DayScheduled {
						t.Fatalf("queue %s day %s state = %s, want scheduled", queue.External, day.Label, day.State)
					}
					if len(day.Definite) == 0 {
						t.Fatalf("queue %s day %s has no definite windows", queue.External, day.Label)
					}
					for _, window := range append(append([]Window(nil), day.Definite...), day.Possible...) {
						if window.StartMinutes < 0 || window.EndMinutes > 24*60 || window.EndMinutes <= window.StartMinutes {
							t.Fatalf("queue %s day %s window = %+v", queue.External, day.Label, window)
						}
					}
				}
			}
			if len(wantQueues) != 0 {
				t.Fatalf("missing queues = %v", wantQueues)
			}
		})
	}
}

func TestParseRetainsPageTimestampAsDiagnosticsOnly(t *testing.T) {
	publication, err := Parse(fixture(t, "mykolaiv"), kyivFetch(2026, time.November, 23, 12, 0))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if !publication.HasUpdated || publication.UpdatedRaw == "" {
		t.Fatal("page updated text must be retained as diagnostics")
	}
	for _, queue := range publication.Queues {
		for _, day := range queue.Days {
			if day.Label != "2026-11-23" && day.Label != "2026-11-24" {
				t.Fatalf("day label %s is not anchored to the fetch date", day.Label)
			}
		}
	}
}

type incompatiblePayloadCase struct {
	name string
	body []byte
}

// incompatiblePayloadCases mutates the committed fixtures into each form the
// adapter must reject as incompatible. Parse and Normalize share the cases so
// a rejected page can never store a partial or wrong snapshot.
func incompatiblePayloadCases(t *testing.T) []incompatiblePayloadCase {
	t.Helper()
	base := fixture(t, "mykolaiv")
	removeFirstTimes := regexp.MustCompile(`(?s)<p class="times">.*?</p>`)
	return []incompatiblePayloadCase{
		{"no queue list", replaceOnce(t, base, `<ul class="queues" id="queues">`, `<ul class="other">`)},
		{"no title", []byte(regexp.MustCompile(`(?s)<title>.*?</title>`).ReplaceAllString(string(base), ""))},
		{"unrecognized title", replaceOnce(t, base, "Миколаївська область", "Невідома область")},
		{"unrecognized unpublished marker", replaceOnce(t, fixture(t, "dnipro-cek"), "Графік ще не опублікований", "Графік невідомо")},
		{"day without marker", removeFirstTimes.ReplaceAll(base, []byte(`<p class="other">x</p>`))},
		{"emergency wording", replaceOnce(t, base, "<body", "<body>Аварійні відключення</body><body")},
		{"unrecognized emergency form", replaceOnce(t, base, "<body", "<body>Графік не діє</body><body")},
		{"no-outage wording", replaceOnce(t, base, "<body", "<body>не оголошувало відключень</body><body")},
		{"today not-published wording", replaceOnce(t, base, "<body", "<body>Графік на сьогодні не опубліковано</body><body")},
		{"queue without data-q", replaceOnce(t, base, `id="q-1-1" data-q="1.1"`, `id="q-1-1" data-x="1.1"`)},
		{"duplicate queue", replaceOnce(t, base, `id="q-1-2" data-q="1.2"`, `id="q-1-2" data-q="1.1"`)},
		{"queue without days", replaceOnce(t, base, `</ul>`, `<li class="qc" data-q="9.9"></li></ul>`)},
		{"day without heading", replaceOnce(t, base, `<div class="day-h"><b>`, `<div class="day-head"><b>`)},
		{"reversed window", replaceOnce(t, base, "07:30–10:00", "10:00–07:30")},
		{"out of day window", replaceOnce(t, base, "07:30–10:00", "25:00–26:00")},
		{"invalid terminal time", replaceOnce(t, base, "22:00–24:00", "22:00–24:30")},
		{"minute outside range", replaceOnce(t, base, "07:30–10:00", "08:60–10:00")},
		{"impossible terminal clock", replaceOnce(t, base, "07:30–10:00", "23:60–24:00")},
		{"unrecognized window qualifier", replaceOnce(t, base, "07:30–10:00", "07:30–10:00 скасовано")},
	}
}

func TestParseRejectsIncompatibleForms(t *testing.T) {
	fetchedAt := kyivFetch(2026, time.November, 23, 12, 0)
	for _, testCase := range incompatiblePayloadCases(t) {
		t.Run(testCase.name, func(t *testing.T) {
			_, err := Parse(testCase.body, fetchedAt)
			if !errors.Is(err, apperr.ErrPayloadIncompatible) {
				t.Fatalf("error = %v, want %v", err, apperr.ErrPayloadIncompatible)
			}
		})
	}
}

func TestNormalizeRejectsIncompatiblePayloadsWithoutSnapshots(t *testing.T) {
	registry := defaultRegistry(t)
	fetchedAt := kyivFetch(2026, time.November, 23, 12, 0)
	for _, testCase := range incompatiblePayloadCases(t) {
		t.Run(testCase.name, func(t *testing.T) {
			result, err := Normalize(source.RawPayload{
				Region: "mykolaiv", Kind: source.CapabilitySchedules, Body: testCase.body, FetchedAt: fetchedAt,
			}, registry)
			if !errors.Is(err, apperr.ErrPayloadIncompatible) {
				t.Fatalf("error = %v, want %v", err, apperr.ErrPayloadIncompatible)
			}
			if len(result.Snapshots) != 0 || result.Source != "" {
				t.Fatalf("rejected payload stored %d snapshots from %q", len(result.Snapshots), result.Source)
			}
		})
	}
}

func TestParseSuspensionBanner(t *testing.T) {
	publication, err := Parse(fixture(t, "suspended"), kyivFetch(2026, time.November, 23, 12, 0))
	if err != nil {
		t.Fatalf("parse suspended page: %v", err)
	}
	if !publication.Suspended || publication.SuspensionReason != suspensionStatement {
		t.Fatalf("suspension = %v/%q", publication.Suspended, publication.SuspensionReason)
	}
	if len(publication.Queues) != 0 {
		t.Fatalf("queues = %d, want none in the suspended fixture", len(publication.Queues))
	}
}

func TestParseStaleTodayBlockAfterMidnightIsRejected(t *testing.T) {
	if _, err := Parse(fixture(t, "mykolaiv"), kyivFetch(2026, time.November, 23, 23, 59)); err != nil {
		t.Fatalf("parse just before midnight: %v", err)
	}
	_, err := Parse(fixture(t, "mykolaiv"), kyivFetch(2026, time.November, 24, 0, 1))
	if !errors.Is(err, apperr.ErrPayloadIncompatible) {
		t.Fatalf("error = %v, want the stale today block rejected", err)
	}
}

// --- date anchoring (tasks 1.5, 1.7) ---

func TestResolveHeadingDateRules(t *testing.T) {
	cases := []struct {
		name    string
		anchor  time.Time
		heading string
		label   string
		wantErr bool
	}{
		{"today agrees", kyivFetch(2026, time.November, 23, 12, 0), "Сьогодні, 23 листопада", "2026-11-23", false},
		{"tomorrow agrees", kyivFetch(2026, time.November, 23, 12, 0), "Завтра, 24 листопада", "2026-11-24", false},
		{"undated tomorrow", kyivFetch(2026, time.November, 23, 12, 0), "Завтра", "2026-11-24", false},
		{"today disagrees", kyivFetch(2026, time.November, 23, 12, 0), "Сьогодні, 22 листопада", "", true},
		{"dated previous day within tolerance", kyivFetch(2026, time.November, 24, 12, 0), "23 листопада", "2026-11-23", false},
		{"dated outside tolerance", kyivFetch(2026, time.November, 23, 12, 0), "25 листопада", "", true},
		{"december heading after new year", kyivFetch(2027, time.January, 1, 12, 0), "31 грудня", "2026-12-31", false},
		{"january heading before new year", kyivFetch(2026, time.December, 31, 12, 0), "1 січня", "2027-01-01", false},
		{"december heading two days after new year", kyivFetch(2027, time.January, 2, 12, 0), "31 грудня", "", true},
		{"december heading labelled today after new year", kyivFetch(2027, time.January, 1, 12, 0), "Сьогодні, 31 грудня", "", true},
		{"yesterday is unsupported", kyivFetch(2026, time.November, 23, 12, 0), "Вчора", "", true},
		{"impossible date", kyivFetch(2026, time.November, 23, 12, 0), "31 листопада", "", true},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			label, _, _, err := resolveHeading(testCase.anchor, testCase.heading)
			if testCase.wantErr {
				if !errors.Is(err, apperr.ErrPayloadIncompatible) {
					t.Fatalf("error = %v, want incompatible", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("resolve: %v", err)
			}
			if label != testCase.label {
				t.Fatalf("label = %s, want %s", label, testCase.label)
			}
		})
	}
}

// --- normalization (tasks 1.2, 1.4, 1.5, 1.6, 2.3) ---

func TestNormalizeMykolaivAndCEK(t *testing.T) {
	registry := defaultRegistry(t)
	fetchedAt := kyivFetch(2026, time.November, 23, 12, 0)

	mykolaiv := mustNormalize(t, source.RawPayload{
		Region: "mykolaiv", Kind: source.CapabilitySchedules, Body: fixture(t, "mykolaiv"), FetchedAt: fetchedAt,
	}, registry)
	if mykolaiv.Operator != "mykolaivoblenergo" || len(mykolaiv.Snapshots) != 24 {
		t.Fatalf("mykolaiv = %s/%d, want mykolaivoblenergo/24", mykolaiv.Operator, len(mykolaiv.Snapshots))
	}
	if len(mykolaiv.MappingGaps) != 0 {
		t.Fatalf("mapping gaps = %v, want none", mykolaiv.MappingGaps)
	}
	today := snapshotFor(mykolaiv, "mykolaivoblenergo", "1.1", "2026-11-23")
	if today.State != model.StateScheduled || len(today.Intervals) != 4 {
		t.Fatalf("today = %s/%d, want scheduled with 4 intervals", today.State, len(today.Intervals))
	}
	if today.Provenance.Source != string(SourceID) || today.Provenance.HasPublishedAt {
		t.Fatalf("provenance = %+v, want miyinvertor without publication time", today.Provenance)
	}
	if !today.Provenance.FetchedAt.Equal(fetchedAt.UTC()) || !today.Provenance.FirstObservedAt.Equal(fetchedAt.UTC()) {
		t.Fatalf("provenance times = %+v", today.Provenance)
	}
	hasUpdatedDiagnostic := false
	for _, diagnostic := range mykolaiv.Diagnostics {
		if strings.Contains(diagnostic, "page updated: 23 листопада о 21:54") {
			hasUpdatedDiagnostic = true
		}
	}
	if !hasUpdatedDiagnostic {
		t.Fatalf("diagnostics = %v, want the page timestamp retained as diagnostics", mykolaiv.Diagnostics)
	}

	cek := mustNormalize(t, source.RawPayload{
		Region: "dnipro", Kind: source.CapabilitySchedules, Body: fixture(t, "dnipro-cek"), FetchedAt: fetchedAt,
	}, registry)
	if cek.Operator != "tsek" || len(cek.Snapshots) != 24 {
		t.Fatalf("cek = %s/%d, want tsek/24", cek.Operator, len(cek.Snapshots))
	}
	unpublished := snapshotFor(cek, "tsek", "1.1", "2026-11-24")
	if unpublished.State != model.StateUnpublished || len(unpublished.Intervals) != 0 {
		t.Fatalf("tomorrow = %s/%d, want unpublished without intervals", unpublished.State, len(unpublished.Intervals))
	}
	midnight := snapshotFor(cek, "tsek", "2.1", "2026-11-23")
	last := midnight.Intervals[len(midnight.Intervals)-1]
	wantEnd := time.Date(2026, time.November, 24, 0, 0, 0, 0, kyivLocation)
	if !last.End.Equal(wantEnd) {
		t.Fatalf("24:00 end = %s, want %s", last.End, wantEnd)
	}
}

func TestNormalizeDNEMOperator(t *testing.T) {
	body := dnemFixture(t, fixture(t, "dnipro-cek"))
	result := mustNormalize(t, source.RawPayload{
		Region: "dnipro", Kind: source.CapabilitySchedules, Body: body,
		FetchedAt: kyivFetch(2026, time.November, 23, 12, 0),
	}, defaultRegistry(t))
	if result.Operator != "dnem" {
		t.Fatalf("operator = %s, want dnem", result.Operator)
	}
	if len(result.Snapshots) != 24 {
		t.Fatalf("snapshots = %d, want 24", len(result.Snapshots))
	}
	for _, snapshot := range result.Snapshots {
		if snapshot.Operator != "dnem" {
			t.Fatalf("snapshot operator = %s, want dnem", snapshot.Operator)
		}
	}
}

func TestNormalizeObservedDonetskCombinedMarkerIsUnpublished(t *testing.T) {
	// Observed on the Донецька область page: the queue header carries a
	// no-outage-looking state flag while the day block only carries the
	// "awaiting publication" marker. The flag is not a publication; the day is
	// unpublished and never an all-clear.
	base := fixture(t, "dnipro-cek")
	body := regexp.MustCompile(`(?s)<p class="times">.*?</p>`).
		ReplaceAll(base, []byte(`<p class="wait">Графік ще не опублікований</p>`))
	if !strings.Contains(string(body), `<span class="state on">`) {
		t.Fatal("fixture must retain the no-outage-looking state flag")
	}
	result := mustNormalize(t, source.RawPayload{
		Region: "dnipro", Kind: source.CapabilitySchedules, Body: body,
		FetchedAt: kyivFetch(2026, time.November, 23, 12, 0),
	}, defaultRegistry(t))
	snapshot := snapshotFor(result, "tsek", "1.1", "2026-11-23")
	if snapshot.State != model.StateUnpublished || len(snapshot.Intervals) != 0 {
		t.Fatalf("snapshot = %s/%d, want unpublished", snapshot.State, len(snapshot.Intervals))
	}
	for _, candidate := range result.Snapshots {
		if candidate.State == model.StateNoScheduledOutages {
			t.Fatal("the parser must never emit no_scheduled_outages")
		}
	}
}

func TestNormalizeSuspendedScopeIsUnknown(t *testing.T) {
	result := mustNormalize(t, source.RawPayload{
		Region: "mykolaiv", Kind: source.CapabilitySchedules, Body: fixture(t, "suspended"),
		FetchedAt: kyivFetch(2026, time.November, 23, 12, 0),
	}, defaultRegistry(t))
	if !result.Suspended {
		t.Fatal("result must record suspension")
	}
	if len(result.Snapshots) != 24 {
		t.Fatalf("snapshots = %d, want 24 unknown queue-days", len(result.Snapshots))
	}
	for _, snapshot := range result.Snapshots {
		if snapshot.State != model.StateUnknown || len(snapshot.Intervals) != 0 {
			t.Fatalf("snapshot = %s/%d, want unknown", snapshot.State, len(snapshot.Intervals))
		}
	}
}

func TestNormalizeRecordsMappingGapWithoutGuessing(t *testing.T) {
	base := fixture(t, "mykolaiv")
	body := replaceOnce(t, base, `</ul>`, `<li class="qc" id="q-9-9" data-q="9.9"><div class="day"><div class="day-h"><b>Сьогодні, 23 листопада</b></div><p class="times">Без світла: <span>01:00–02:00</span></p></div></li></ul>`)
	result := mustNormalize(t, source.RawPayload{
		Region: "mykolaiv", Kind: source.CapabilitySchedules, Body: body,
		FetchedAt: kyivFetch(2026, time.November, 23, 12, 0),
	}, defaultRegistry(t))
	if len(result.MappingGaps) != 1 || result.MappingGaps[0] != "Миколаївобленерго/9.9" {
		t.Fatalf("mapping gaps = %v, want the unmapped identifier", result.MappingGaps)
	}
	for _, snapshot := range result.Snapshots {
		if snapshot.Queue == "9.9" {
			t.Fatal("an unmapped queue must never be guessed")
		}
	}
	if _, err := defaultRegistry(t).ResolveQueue("mykolaiv", "Миколаївобленерго", "9.9"); !errors.Is(err, apperr.ErrUnmappedQueue) {
		t.Fatalf("resolve unmapped = %v, want %v", err, apperr.ErrUnmappedQueue)
	}
}

func TestNormalizeReportsMappingGapsWhenPayloadIsRejected(t *testing.T) {
	// The spec's precedence rule: a structural defect rejects the whole
	// operator payload, but the mapping gap observed on the same page must
	// still reach failure health.
	base := fixture(t, "mykolaiv")
	extra := replaceOnce(t, base, `</ul>`, `<li class="qc" id="q-9-9" data-q="9.9"><div class="day"><div class="day-h"><b>Сьогодні, 23 листопада</b></div><p class="times">Без світла: <span>01:00–02:00</span></p></div></li></ul>`)
	cases := []struct {
		name string
		body []byte
	}{
		{
			name: "missing required queue",
			body: regexp.MustCompile(`(?s)<li class="qc" id="q-6-2".*?</li>`).ReplaceAll(extra, nil),
		},
		{
			name: "unexpected day label",
			body: replaceOnce(t, extra, "Сьогодні, 23 листопада", "22 листопада"),
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			result, err := Normalize(source.RawPayload{
				Region: "mykolaiv", Kind: source.CapabilitySchedules, Body: testCase.body,
				FetchedAt: kyivFetch(2026, time.November, 23, 12, 0),
			}, defaultRegistry(t))
			if !errors.Is(err, apperr.ErrPayloadIncompatible) {
				t.Fatalf("error = %v, want %v", err, apperr.ErrPayloadIncompatible)
			}
			if len(result.Snapshots) != 0 || result.Source != "" {
				t.Fatalf("rejected payload produced %d snapshots from %q", len(result.Snapshots), result.Source)
			}
			gaps := MappingGapsForError(err)
			if len(gaps) != 1 || gaps[0] != "Миколаївобленерго/9.9" {
				t.Fatalf("mapping gaps = %v, want the unmapped identifier from the rejected page", gaps)
			}
		})
	}
}

func TestMappingGapsForErrorWithoutMappingGaps(t *testing.T) {
	if gaps := MappingGapsForError(nil); gaps != nil {
		t.Fatalf("nil error gaps = %v, want none", gaps)
	}
	if gaps := MappingGapsForError(apperr.ErrPayloadIncompatible); gaps != nil {
		t.Fatalf("plain error gaps = %v, want none", gaps)
	}
}

func TestResolveDayAbsentDayIsUnknown(t *testing.T) {
	state, intervals, err := resolveDay(false, QueueDays{
		External: "1.1",
		Days:     []Day{{Label: "2026-11-23", State: DayScheduled, Definite: []Window{{StartMinutes: 60, EndMinutes: 120}}}},
	}, "2026-11-24")
	if err != nil {
		t.Fatalf("resolve absent day: %v", err)
	}
	if state != model.StateUnknown || len(intervals) != 0 {
		t.Fatalf("absent day = %s/%d, want unknown", state, len(intervals))
	}
}

func TestNormalizeRejectsUnexpectedDayLabel(t *testing.T) {
	body := replaceOnce(t, fixture(t, "mykolaiv"), "Сьогодні, 23 листопада", "22 листопада")
	_, err := Normalize(source.RawPayload{
		Region: "mykolaiv", Kind: source.CapabilitySchedules, Body: body,
		FetchedAt: kyivFetch(2026, time.November, 23, 12, 0),
	}, defaultRegistry(t))
	if !errors.Is(err, apperr.ErrPayloadIncompatible) {
		t.Fatalf("error = %v, want an unexpected day label rejection", err)
	}
}

func TestNormalizeAbsentDayBlockIsUnknownNotRejected(t *testing.T) {
	absentTomorrow := regexp.MustCompile(`(?s)<div class="day"><div class="day-h"><b>Завтра[^<]*</b>.*?</div></li>`)
	body := absentTomorrow.ReplaceAll(fixture(t, "mykolaiv"), []byte("</li>"))
	if bytes.Equal(body, fixture(t, "mykolaiv")) {
		t.Fatal("fixture mutation removed no tomorrow block")
	}
	result := mustNormalize(t, source.RawPayload{
		Region: "mykolaiv", Kind: source.CapabilitySchedules, Body: body,
		FetchedAt: kyivFetch(2026, time.November, 23, 12, 0),
	}, defaultRegistry(t))
	if len(result.Snapshots) != 24 {
		t.Fatalf("snapshots = %d, want today plus an unknown tomorrow per queue", len(result.Snapshots))
	}
	for _, snapshot := range result.Snapshots {
		if snapshot.DateLabel == "2026-11-24" {
			if snapshot.State != model.StateUnknown || len(snapshot.Intervals) != 0 {
				t.Fatalf("absent tomorrow = %s/%d, want unknown", snapshot.State, len(snapshot.Intervals))
			}
			continue
		}
		if snapshot.State != model.StateScheduled {
			t.Fatalf("present today = %s, want scheduled", snapshot.State)
		}
	}
}

func TestNormalizeEmptyWindowContentIsUnknown(t *testing.T) {
	body := regexp.MustCompile(`(?s)<p class="times">.*?</p>`).
		ReplaceAll(fixture(t, "mykolaiv"), []byte(`<p class="times">Без світла:</p>`))
	result := mustNormalize(t, source.RawPayload{
		Region: "mykolaiv", Kind: source.CapabilitySchedules, Body: body,
		FetchedAt: kyivFetch(2026, time.November, 23, 12, 0),
	}, defaultRegistry(t))
	if len(result.Snapshots) != 24 {
		t.Fatalf("snapshots = %d, want one per queue/day", len(result.Snapshots))
	}
	for _, snapshot := range result.Snapshots {
		if snapshot.State != model.StateUnknown || len(snapshot.Intervals) != 0 {
			t.Fatalf("empty window content = %s/%d, want unknown", snapshot.State, len(snapshot.Intervals))
		}
	}
}

func TestNormalizeNeverEmitsNoScheduledOutages(t *testing.T) {
	cek := fixture(t, "dnipro-cek")
	dnem := dnemFixture(t, cek)
	cases := []struct {
		name   string
		region model.RegionID
		body   []byte
	}{
		{"mykolaiv", "mykolaiv", fixture(t, "mykolaiv")},
		{"dnipro-dnem", "dnipro", dnem},
		{"dnipro-tsek", "dnipro", cek},
		{"suspended", "mykolaiv", fixture(t, "suspended")},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			result := mustNormalize(t, source.RawPayload{
				Region: testCase.region, Kind: source.CapabilitySchedules, Body: testCase.body,
				FetchedAt: kyivFetch(2026, time.November, 23, 12, 0),
			}, defaultRegistry(t))
			for _, snapshot := range result.Snapshots {
				if snapshot.State == model.StateNoScheduledOutages {
					t.Fatalf("queue %s %s emitted no_scheduled_outages", snapshot.Queue, snapshot.DateLabel)
				}
				if snapshot.State != model.StateScheduled && len(snapshot.Intervals) != 0 {
					t.Fatalf("queue %s %s state %s carries intervals", snapshot.Queue, snapshot.DateLabel, snapshot.State)
				}
			}
		})
	}
}

func TestIntervalIdentityExcludesCertainty(t *testing.T) {
	dayDefinite := &Day{Definite: []Window{{StartMinutes: 450, EndMinutes: 600}}}
	dayPossible := &Day{Possible: []Window{{StartMinutes: 450, EndMinutes: 600}}}
	definite, err := buildIntervals("1.1", "2026-11-23", dayDefinite)
	if err != nil {
		t.Fatalf("build definite: %v", err)
	}
	possible, err := buildIntervals("1.1", "2026-11-23", dayPossible)
	if err != nil {
		t.Fatalf("build possible: %v", err)
	}
	if definite[0].ID != possible[0].ID {
		t.Fatalf("interval ids differ by certainty: %s vs %s", definite[0].ID, possible[0].ID)
	}
	if definite[0].Certainty != model.CertaintyDefinite || possible[0].Certainty != model.CertaintyPossible {
		t.Fatal("certainty was not preserved")
	}
	if definite[0].Queue != "1.1" || definite[0].DateLabel != "2026-11-23" {
		t.Fatalf("interval scope = %s/%s", definite[0].Queue, definite[0].DateLabel)
	}
}

func TestBuildIntervalsMapsTerminalMidnightToNextDay(t *testing.T) {
	day := &Day{
		Definite: []Window{{StartMinutes: 22 * 60, EndMinutes: 24 * 60}},
		Possible: []Window{{StartMinutes: 22 * 60, EndMinutes: 24 * 60}},
	}
	intervals, err := buildIntervals("2.1", "2026-11-23", day)
	if err != nil {
		t.Fatalf("build intervals: %v", err)
	}
	if len(intervals) != 2 {
		t.Fatalf("intervals = %d, want definite and possible", len(intervals))
	}
	wantEnd := time.Date(2026, time.November, 24, 0, 0, 0, 0, kyivLocation)
	for _, interval := range intervals {
		if !interval.End.Equal(wantEnd) {
			t.Fatalf("terminal midnight end = %s, want %s", interval.End, wantEnd)
		}
		if interval.DateLabel != "2026-11-23" || interval.Queue != "2.1" {
			t.Fatalf("interval scope = %s/%s", interval.Queue, interval.DateLabel)
		}
	}
	if intervals[0].ID != intervals[1].ID {
		t.Fatalf("interval ids differ by certainty: %s vs %s", intervals[0].ID, intervals[1].ID)
	}
}

// --- source.OperatorSource boundary (task 1.2) ---

func TestOperatorRegistrySelectsOnlyTheMiyinvertorPlugin(t *testing.T) {
	body := fixture(t, "mykolaiv")
	var requests int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path != "/grafik/mykolaiv" {
			t.Errorf("path = %s", request.URL.Path)
		}
		requests++
		_, _ = writer.Write(body)
	}))
	defer server.Close()

	plugin, err := NewSource(newTestClient(t, server.URL))
	if err != nil {
		t.Fatalf("new source: %v", err)
	}
	registry, err := source.NewOperatorRegistry(plugin)
	if err != nil {
		t.Fatalf("operator registry: %v", err)
	}
	if keys := registry.SelectionKeys(); len(keys) != 2 {
		t.Fatalf("selection keys = %v, want mykolaiv and dnipro", keys)
	}
	selection, ok := registry.Select("mykolaiv", source.CapabilitySchedules)
	if !ok {
		t.Fatal("mykolaiv must be selected")
	}
	fetches, err := selection.Fetch(context.Background())
	if err != nil {
		t.Fatalf("selection fetch: %v", err)
	}
	if len(fetches) != 1 || fetches[0].Operator != "mykolaivoblenergo" {
		t.Fatalf("outcomes = %+v, want one mykolaivoblenergo payload", fetches)
	}
	payload := fetches[0].Payload
	if payload.Source != SourceID || payload.Region != "mykolaiv" || payload.Kind != source.CapabilitySchedules {
		t.Fatalf("payload provenance = %s/%s/%s", payload.Source, payload.Region, payload.Kind)
	}
	if payload.StructureVersion != PayloadStructureVersion || len(payload.Body) == 0 {
		t.Fatalf("payload structure = %q, body %d", payload.StructureVersion, len(payload.Body))
	}
	if got := atomic.LoadInt32(&requests); got != 1 {
		t.Fatalf("requests = %d, want 1", got)
	}
}

// TestOperatorRegistrySelectionFetchesDniproOperatorProvenance proves the
// registry selection for dnipro fetches both operator pages once and stamps
// the plugin's provenance on each independent outcome (task 1.2).
func TestOperatorRegistrySelectionFetchesDniproOperatorProvenance(t *testing.T) {
	cek := fixture(t, "dnipro-cek")
	dnem := dnemFixture(t, cek)
	var requests int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		atomic.AddInt32(&requests, 1)
		switch request.URL.Path {
		case "/grafik/dnipro":
			_, _ = writer.Write(dnem)
		case "/grafik/dnipro-cek":
			_, _ = writer.Write(cek)
		default:
			http.NotFound(writer, request)
		}
	}))
	defer server.Close()

	plugin, err := NewSource(newTestClient(t, server.URL))
	if err != nil {
		t.Fatalf("new source: %v", err)
	}
	registry, err := source.NewOperatorRegistry(plugin)
	if err != nil {
		t.Fatalf("operator registry: %v", err)
	}
	keys := registry.SelectionKeys()
	if len(keys) != 2 || keys[0].Region != "dnipro" || keys[1].Region != "mykolaiv" {
		t.Fatalf("selection keys = %+v, want dnipro then mykolaiv", keys)
	}
	selection, ok := registry.Select("dnipro", source.CapabilitySchedules)
	if !ok {
		t.Fatal("dnipro must be selected")
	}
	fetches, err := selection.Fetch(context.Background())
	if err != nil {
		t.Fatalf("selection fetch: %v", err)
	}
	if len(fetches) != 2 {
		t.Fatalf("outcomes = %d, want one per dnipro operator", len(fetches))
	}
	wantOperators := map[model.OperatorID]bool{"dnem": true, "tsek": true}
	for _, fetch := range fetches {
		if fetch.Err != nil {
			t.Fatalf("operator %s error = %v", fetch.Operator, fetch.Err)
		}
		if !wantOperators[fetch.Operator] {
			t.Fatalf("unexpected operator %s", fetch.Operator)
		}
		delete(wantOperators, fetch.Operator)
		payload := fetch.Payload
		if payload.Source != SourceID || payload.Region != "dnipro" || payload.Kind != source.CapabilitySchedules {
			t.Fatalf("operator %s provenance = %s/%s/%s", fetch.Operator, payload.Source, payload.Region, payload.Kind)
		}
		if payload.StructureVersion != PayloadStructureVersion || len(payload.Body) == 0 {
			t.Fatalf("operator %s payload structure = %q, body %d", fetch.Operator, payload.StructureVersion, len(payload.Body))
		}
	}
	if len(wantOperators) != 0 {
		t.Fatalf("missing outcomes for %v", wantOperators)
	}
	if got := atomic.LoadInt32(&requests); got != 2 {
		t.Fatalf("requests = %d, want one per operator page", got)
	}
}

func TestSourceFetchReturnsIndependentOutcomePerDniproOperator(t *testing.T) {
	cek := fixture(t, "dnipro-cek")
	dnem := dnemFixture(t, cek)
	var requests int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		atomic.AddInt32(&requests, 1)
		switch request.URL.Path {
		case "/grafik/dnipro":
			_, _ = writer.Write(dnem)
		case "/grafik/dnipro-cek":
			_, _ = writer.Write(cek)
		default:
			writer.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	plugin, err := NewSource(newTestClient(t, server.URL))
	if err != nil {
		t.Fatalf("new source: %v", err)
	}
	fetches, err := plugin.Fetch(context.Background(), source.FetchRequest{Region: "dnipro", Kind: source.CapabilitySchedules})
	if err != nil {
		t.Fatalf("fetch dnipro: %v", err)
	}
	if len(fetches) != 2 {
		t.Fatalf("outcomes = %d, want one per operator", len(fetches))
	}
	wantOperators := map[model.OperatorID]bool{"dnem": true, "tsek": true}
	for _, fetch := range fetches {
		if fetch.Err != nil {
			t.Fatalf("operator %s error = %v", fetch.Operator, fetch.Err)
		}
		if !wantOperators[fetch.Operator] {
			t.Fatalf("unexpected operator %s", fetch.Operator)
		}
		delete(wantOperators, fetch.Operator)
		if fetch.Payload.Source != SourceID || fetch.Payload.Region != "dnipro" || fetch.Payload.Kind != source.CapabilitySchedules {
			t.Fatalf("operator %s provenance = %s/%s/%s", fetch.Operator, fetch.Payload.Source, fetch.Payload.Region, fetch.Payload.Kind)
		}
	}
	if len(wantOperators) != 0 {
		t.Fatalf("missing outcomes for %v", wantOperators)
	}
	if got := atomic.LoadInt32(&requests); got != 2 {
		t.Fatalf("requests = %d, want one per operator page", got)
	}
}

func TestNormalizeMapsEveryVerifiedQueuePerOperator(t *testing.T) {
	cek := fixture(t, "dnipro-cek")
	dnem := dnemFixture(t, cek)
	cases := []struct {
		name         string
		region       model.RegionID
		body         []byte
		operator     model.OperatorID
		operatorName string
	}{
		{"mykolaiv", "mykolaiv", fixture(t, "mykolaiv"), "mykolaivoblenergo", "Миколаївобленерго"},
		{"dnipro-dnem", "dnipro", dnem, "dnem", "ДнЕМ (ДТЕК)"},
		{"dnipro-tsek", "dnipro", cek, "tsek", "ЦЕК"},
	}
	registry := defaultRegistry(t)
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			result := mustNormalize(t, source.RawPayload{
				Region: testCase.region, Kind: source.CapabilitySchedules, Body: testCase.body,
				FetchedAt: kyivFetch(2026, time.November, 23, 12, 0),
			}, registry)
			if result.Operator != testCase.operator || result.OperatorName != testCase.operatorName {
				t.Fatalf("operator = %s/%s, want %s/%s",
					result.Operator, result.OperatorName, testCase.operator, testCase.operatorName)
			}
			if len(result.MappingGaps) != 0 {
				t.Fatalf("mapping gaps = %v, want none", result.MappingGaps)
			}
			if len(result.Snapshots) != 24 {
				t.Fatalf("snapshots = %d, want two per verified queue", len(result.Snapshots))
			}
			counts := make(map[model.QueueKey]int, 12)
			for _, snapshot := range result.Snapshots {
				if snapshot.Source != SourceID || snapshot.Region != testCase.region || snapshot.Operator != testCase.operator {
					t.Fatalf("snapshot provenance = %s/%s/%s",
						snapshot.Source, snapshot.Region, snapshot.Operator)
				}
				if snapshot.Provenance.HasPublishedAt {
					t.Fatalf("queue %s %s has a publication time", snapshot.Queue, snapshot.DateLabel)
				}
				counts[snapshot.Queue]++
			}
			if len(counts) != 12 {
				t.Fatalf("queues = %d, want 12", len(counts))
			}
			for group := 1; group <= 6; group++ {
				for half := 1; half <= 2; half++ {
					external := fmt.Sprintf("%d.%d", group, half)
					if counts[model.QueueKey(external)] != 2 {
						t.Fatalf("queue %s snapshots = %d, want today and tomorrow",
							external, counts[model.QueueKey(external)])
					}
					resolved, err := registry.ResolveQueue(testCase.region, testCase.operatorName, external)
					if err != nil {
						t.Fatalf("resolve %s/%s: %v", testCase.operatorName, external, err)
					}
					if resolved.Operator != testCase.operator || resolved.Queue != model.QueueKey(external) {
						t.Fatalf("resolved %s/%s = %s/%s", testCase.operatorName, external, resolved.Operator, resolved.Queue)
					}
				}
			}
		})
	}
}

func TestOperatorOutcomesKeepIndependentErrorClassesForRoundJoin(t *testing.T) {
	invalidCEK := replaceOnce(t, fixture(t, "dnipro-cek"), "Дніпропетровська область (ЦЕК)", "Невідома область")
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/grafik/dnipro":
			writer.WriteHeader(http.StatusInternalServerError)
		case "/grafik/dnipro-cek":
			_, _ = writer.Write(invalidCEK)
		default:
			writer.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	plugin, err := NewSource(newTestClient(t, server.URL, WithRetryDelay(0)))
	if err != nil {
		t.Fatalf("new source: %v", err)
	}
	fetches, err := plugin.Fetch(context.Background(), source.FetchRequest{Region: "dnipro", Kind: source.CapabilitySchedules})
	if err != nil {
		t.Fatalf("fetch dnipro: %v", err)
	}
	byOperator := make(map[model.OperatorID]source.OperatorFetch, len(fetches))
	for _, fetch := range fetches {
		byOperator[fetch.Operator] = fetch
	}
	dnem, ok := byOperator["dnem"]
	if !ok || dnem.Err == nil || !errors.Is(dnem.Err, apperr.ErrSourceUnavailable) {
		t.Fatalf("dnem outcome = %+v, want an independent fetch failure", dnem)
	}
	tsek, ok := byOperator["tsek"]
	if !ok || tsek.Err != nil {
		t.Fatalf("tsek outcome = %+v, want its own fetched payload", tsek)
	}
	_, normalizeErr := Normalize(tsek.Payload, defaultRegistry(t))
	if !errors.Is(normalizeErr, apperr.ErrPayloadIncompatible) {
		t.Fatalf("tsek normalize error = %v, want %v", normalizeErr, apperr.ErrPayloadIncompatible)
	}
	joined := errors.Join(dnem.Err, normalizeErr)
	if !errors.Is(joined, apperr.ErrSourceUnavailable) || !errors.Is(joined, apperr.ErrPayloadIncompatible) {
		t.Fatalf("joined round error = %v, want both operator failure classes", joined)
	}
}
