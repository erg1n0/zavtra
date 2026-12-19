package miyinvertor

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
)

func TestDNEMVisibleIdentityAndCatalogue(t *testing.T) {
	body := strings.Replace(string(dnemDocument(dnemQueueEntry("8.3"))), `<h1>Дніпропетровська область</h1>`, `<section hidden><h1>ЦЕК</h1>`+dnemQueueEntry("9.9")+`</section><h1>Дніпропетровська область</h1>`, 1)
	result, err := Normalize(source.RawPayload{Region: "dnipro", Kind: source.CapabilitySchedules, Body: []byte(body), FetchedAt: kyivFetch(2026, time.November, 23, 12, 0)}, defaultRegistry(t))
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Observed) != 1 || result.Observed[0].External != "8.3" {
		t.Fatalf("visible catalogue = %+v", result.Observed)
	}
	hiddenOnly := strings.Replace(body, `<h1>Дніпропетровська область</h1>`, `<h1 hidden>Дніпропетровська область</h1>`, 1)
	if _, err := Parse([]byte(hiddenOnly), kyivFetch(2026, time.November, 23, 12, 0)); !errors.Is(err, apperr.ErrPayloadIncompatible) {
		t.Fatalf("hidden identity error = %v", err)
	}
}

func TestDNEMVisibleInvalidQueueCannotBeSkipped(t *testing.T) {
	for _, invalid := range []string{
		`<li data-q="not-a-queue" class="selected qc"></li>`,
		`<li class='qc' data-q=''></li>`,
	} {
		if _, err := Parse(dnemDocument(dnemQueueEntry("8.3"), invalid), kyivFetch(2026, time.November, 23, 12, 0)); !errors.Is(err, apperr.ErrPayloadIncompatible) {
			t.Fatalf("invalid visible queue accepted: %v", err)
		}
	}
}

func TestDNEMEncodedCancellationConflictsWithWarning(t *testing.T) {
	body := dnemPage(`<div class="note bad"><p>Аварійні відключення скасовано о 12:00. Графік погодинних відключень може не діяти.</p></div>`)
	body = []byte(strings.Replace(string(body), "скасовано", "скас&#1086;вано", 1))
	if _, err := Parse(body, kyivFetch(2026, time.November, 23, 12, 0)); !errors.Is(err, apperr.ErrPayloadIncompatible) {
		t.Fatalf("encoded conflict error = %v", err)
	}
}

func TestDNEMDynamicExactQueues(t *testing.T) {
	body := []byte(`<html><head><title>Графік відключень світла Дніпропетровська область — сьогодні і завтра</title></head><body><h1>Дніпропетровська область</h1><ul class="queues" id="queues"><li class="qc" data-q="8.3"><div class="day"><div class="day-h"><b>Сьогодні</b></div><p class="times">Без світла: 08:00–09:00</p></div></li></ul></body></html>`)
	result, err := Normalize(source.RawPayload{Region: "dnipro", Kind: source.CapabilitySchedules, Body: body, FetchedAt: kyivFetch(2026, time.November, 23, 12, 0)}, defaultRegistry(t))
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Snapshots) != 2 || result.Snapshots[0].Queue != "8.3" || len(result.MappingGaps) != 0 {
		t.Fatalf("unexpected result: %+v", result)
	}
}

func TestDNEMApprovedUncertaintyRetainsSchedule(t *testing.T) {
	for _, phrase := range []string{
		"Графік погодинних відключень може не діяти",
		"Графік погодинних відключень зараз не діє",
		"Графік погодинних відключень зараз може не діяти",
	} {
		t.Run(phrase, func(t *testing.T) {
			body := []byte(`<html><head><title>Графік відключень світла Дніпропетровська область — сьогодні і завтра</title></head><body><h1>Дніпропетровська область</h1><p>` + phrase + `</p><ul class="queues" id="queues"><li class="qc" data-q="8.3"><div class="day"><div class="day-h"><b>Сьогодні</b></div><p class="times">Без світла: 08:00–09:00</p></div></li></ul></body></html>`)
			result, err := Normalize(source.RawPayload{Region: "dnipro", Kind: source.CapabilitySchedules, Body: body, FetchedAt: kyivFetch(2026, time.November, 23, 12, 0)}, defaultRegistry(t))
			if err != nil {
				t.Fatal(err)
			}
			s := result.Snapshots[0]
			if s.UnavailableReason != "schedule_may_not_apply" || len(s.Intervals) != 1 {
				t.Fatalf("snapshot = %+v", s)
			}
		})
	}
}

func TestDNEMRejectsWarningWithUnrecognizedEmergency(t *testing.T) {
	body := []byte(`<html><head><title>Графік відключень світла Дніпропетровська область — сьогодні і завтра</title></head><body><h1>Дніпропетровська область</h1><p>Графік погодинних відключень може не діяти</p><p>Аварійні відключення</p><ul class="queues" id="queues"><li class="qc" data-q="8.3"><div class="day"><div class="day-h"><b>Сьогодні</b></div><p class="times">Без світла: 08:00–09:00</p></div></li></ul></body></html>`)
	if _, err := Parse(body, kyivFetch(2026, time.November, 23, 12, 0)); err == nil {
		t.Fatal("mixed unrecognized emergency was accepted")
	}
}

func TestDNEMRejectsTitleBearingFragment(t *testing.T) {
	body := []byte(`<title>Графік відключень світла Дніпропетровська область — сьогодні і завтра</title><ul class="queues" id="queues"><li class="qc" data-q="8.3"><div class="day"><div class="day-h"><b>Сьогодні</b></div><p class="times">Без світла: 08:00–09:00</p></div></li></ul>`)
	if _, err := Parse(body, kyivFetch(2026, time.November, 23, 12, 0)); err == nil {
		t.Fatal("title-bearing fragment was accepted")
	}
}

func TestDNEMWarningInScriptIsNotEvidence(t *testing.T) {
	body := []byte(`<html><head><title>Графік відключень світла Дніпропетровська область — сьогодні і завтра</title><script>const text = "Графік погодинних відключень може не діяти";</script></head><body><h1>Дніпропетровська область</h1><ul class="queues" id="queues"><li class="qc" data-q="8.3"><div class="day"><div class="day-h"><b>Сьогодні</b></div><p class="times">Без світла: 08:00–09:00</p></div></li></ul></body></html>`)
	publication, err := Parse(body, kyivFetch(2026, time.November, 23, 12, 0))
	if err != nil {
		t.Fatal(err)
	}
	if publication.ApplicabilityUnknown {
		t.Fatal("script text classified as a warning")
	}
}

func TestDNEMRejectsContradictoryHeading(t *testing.T) {
	body := []byte(`<html><head><title>Графік відключень світла Дніпропетровська область — сьогодні і завтра</title></head><body><h1>Графік відключень світла Дніпропетровська область (ЦЕК)</h1><ul class="queues" id="queues"><li class="qc" data-q="8.3"><div class="day"><div class="day-h"><b>Сьогодні</b></div><p class="times">Без світла: 08:00–09:00</p></div></li></ul></body></html>`)
	if _, err := Parse(body, kyivFetch(2026, time.November, 23, 12, 0)); err == nil {
		t.Fatal("contradictory operator heading accepted")
	}
}

func dnemDocument(entries ...string) []byte {
	return []byte(`<html><head><title>Графік відключень світла Дніпропетровська область — сьогодні і завтра</title></head><body><h1>Дніпропетровська область</h1><ul class="queues" id="queues">` + strings.Join(entries, "") + `</ul></body></html>`)
}

func dnemQueueEntry(key string) string {
	return `<li class="qc" data-q="` + key + `"><div class="day"><div class="day-h"><b>Сьогодні</b></div><p class="times">Без світла: 08:00–09:00</p></div></li>`
}

func TestDNEMCatalogueBounds(t *testing.T) {
	entries := func(count int) []string {
		out := make([]string, 0, count)
		for index := 1; index <= count; index++ {
			out = append(out, dnemQueueEntry(fmt.Sprintf("%d.1", index)))
		}
		return out
	}
	longID := strings.Repeat("1", 30) + ".4"    // 32 bytes: accepted
	tooLongID := strings.Repeat("1", 31) + ".4" // 33 bytes: rejected
	for _, test := range []struct {
		name    string
		body    []byte
		wantErr bool
	}{
		{"empty catalogue", dnemDocument(), true},
		{"maximum count", dnemDocument(entries(256)...), false},
		{"count above maximum", dnemDocument(entries(257)...), true},
		{"maximum key length", dnemDocument(dnemQueueEntry(longID)), false},
		{"key above maximum", dnemDocument(dnemQueueEntry(tooLongID)), true},
		{"non numeric identifier", dnemDocument(dnemQueueEntry("1-1")), true},
		{"missing identifier", dnemDocument(`<li class="qc">`), true},
		{"duplicate identifier", dnemDocument(dnemQueueEntry("8.3"), dnemQueueEntry("8.3")), true},
	} {
		t.Run(test.name, func(t *testing.T) {
			publication, err := Parse(test.body, kyivFetch(2026, time.November, 23, 12, 0))
			if test.wantErr {
				if err == nil {
					t.Fatalf("accepted invalid catalogue: %+v", publication)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if len(publication.Queues) == 0 {
				t.Fatal("accepted catalogue parsed no queues")
			}
		})
	}
}

func TestDNEMRejectsHeadingOnlyInNonContent(t *testing.T) {
	body := []byte(`<html><head><title>Графік відключень світла Дніпропетровська область — сьогодні і завтра</title></head><body><script><h1>Дніпропетровська область</h1></script><ul class="queues" id="queues">` + dnemQueueEntry("8.3") + `</ul></body></html>`)
	if _, err := Parse(body, kyivFetch(2026, time.November, 23, 12, 0)); err == nil {
		t.Fatal("script-only heading accepted as identity")
	}
}

func TestDNEMNegatedApprovedWordingIsNotEvidence(t *testing.T) {
	body := []byte(`<html><head><title>Графік відключень світла Дніпропетровська область — сьогодні і завтра</title></head><body><h1>Дніпропетровська область</h1><p>Неправда, що графік погодинних відключень може не діяти</p><ul class="queues" id="queues">` + dnemQueueEntry("8.3") + `</ul></body></html>`)
	if _, err := Parse(body, kyivFetch(2026, time.November, 23, 12, 0)); err == nil {
		t.Fatal("negated advisory wording accepted as recognized warning")
	}
}

// dnemPage builds a complete synthetic ДнЕМ document around one advisory
// fragment and one published queue.
func dnemPage(prefix string) []byte {
	return []byte(`<html><head><title>Графік відключень світла Дніпропетровська область — сьогодні і завтра</title></head><body><h1>Дніпропетровська область</h1>` + prefix + `<ul class="queues" id="queues">` + dnemQueueEntry("8.3") + `</ul></body></html>`)
}

func TestDNEMNoteBadCompoundWarningIsRecognized(t *testing.T) {
	for _, phrase := range []string{
		"Графік погодинних відключень може не діяти",
		"Графік погодинних відключень зараз не діє",
		"Графік погодинних відключень зараз може не діяти",
	} {
		t.Run(phrase, func(t *testing.T) {
			body := dnemPage(`<div class="note bad"><b>Увага</b><p>Аварійні відключення. ` + phrase + `.</p></div>`)
			publication, err := Parse(body, kyivFetch(2026, time.November, 23, 12, 0))
			if err != nil {
				t.Fatal(err)
			}
			if !publication.ApplicabilityUnknown {
				t.Fatal("compound note block not classified as unknown applicability")
			}
			if publication.Suspended {
				t.Fatal("note advisory suspended the whole scope")
			}
			if len(publication.Queues) != 1 || len(publication.Queues[0].Days) != 1 {
				t.Fatalf("queues = %+v", publication.Queues)
			}
			if day := publication.Queues[0].Days[0]; day.State != DayScheduled || len(day.Definite) != 1 {
				t.Fatalf("day = %+v", day)
			}
		})
	}
}

func TestDNEMRejectsNegatedOrEmbeddedNoteWording(t *testing.T) {
	for _, test := range []struct {
		name    string
		content string
	}{
		{"negated note", `<div class="note bad"><p>Неправда, що графік погодинних відключень зараз може не діяти</p></div>`},
		{"embedded note", `<div class="note bad"><p>Сьогодні графік погодинних відключень зараз може не діяти</p></div>`},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := Parse(dnemPage(test.content), kyivFetch(2026, time.November, 23, 12, 0)); !errors.Is(err, apperr.ErrPayloadIncompatible) {
				t.Fatalf("unapproved note wording err = %v, want %v", err, apperr.ErrPayloadIncompatible)
			}
		})
	}
}

func TestDNEMRejectsNoteBlockWithoutApprovedStatement(t *testing.T) {
	body := dnemPage(`<div class="note bad"><b>Увага</b><p>Аварійні відключення</p></div>`)
	if _, err := Parse(body, kyivFetch(2026, time.November, 23, 12, 0)); !errors.Is(err, apperr.ErrPayloadIncompatible) {
		t.Fatalf("note block without approved statement err = %v, want %v", err, apperr.ErrPayloadIncompatible)
	}
}

func TestDNEMRejectsUnrecognizedEmergencyInCompoundBlock(t *testing.T) {
	body := dnemPage(`<div class="note bad"><p>Аварійні відключення. ГАВ. Графік погодинних відключень зараз може не діяти.</p></div>`)
	if _, err := Parse(body, kyivFetch(2026, time.November, 23, 12, 0)); !errors.Is(err, apperr.ErrPayloadIncompatible) {
		t.Fatalf("compound block with unrelated emergency err = %v, want %v", err, apperr.ErrPayloadIncompatible)
	}
}

func TestDNEMHiddenNoteBadIsNotAdvisoryEvidence(t *testing.T) {
	body := dnemPage(`<div class="note bad" hidden><p>Аварійні відключення. Графік погодинних відключень зараз може не діяти.</p></div>`)
	publication, err := Parse(body, kyivFetch(2026, time.November, 23, 12, 0))
	if err != nil {
		t.Fatal(err)
	}
	if publication.ApplicabilityUnknown {
		t.Fatal("hidden note block classified as visible advisory evidence")
	}
}

func TestDNEMNoteInsideHiddenAncestorIsNotEvidence(t *testing.T) {
	body := dnemPage(`<div hidden><div class="note bad"><p>Аварійні відключення. Графік погодинних відключень зараз може не діяти.</p></div></div>`)
	publication, err := Parse(body, kyivFetch(2026, time.November, 23, 12, 0))
	if err != nil {
		t.Fatal(err)
	}
	if publication.ApplicabilityUnknown {
		t.Fatal("note inside a hidden ancestor classified as evidence")
	}
}

func TestDNEMHiddenDescendantTextIsNotEvidence(t *testing.T) {
	body := dnemPage(`<div class="note bad"><span hidden>Графік погодинних відключень зараз може не діяти.</span>Текст без попередження.</div>`)
	if _, err := Parse(body, kyivFetch(2026, time.November, 23, 12, 0)); !errors.Is(err, apperr.ErrPayloadIncompatible) {
		t.Fatalf("hidden descendant supplied advisory evidence: err = %v, want %v", err, apperr.ErrPayloadIncompatible)
	}
}

func TestDNEMRejectsDuplicateEmergencyContextInNote(t *testing.T) {
	body := dnemPage(`<div class="note bad"><p>Аварійні відключення. Аварійні відключення. Графік погодинних відключень зараз може не діяти.</p></div>`)
	if _, err := Parse(body, kyivFetch(2026, time.November, 23, 12, 0)); !errors.Is(err, apperr.ErrPayloadIncompatible) {
		t.Fatalf("duplicate emergency context err = %v, want %v", err, apperr.ErrPayloadIncompatible)
	}
}

func TestDNEMStyleHiddenDescendantTextIsNotEvidence(t *testing.T) {
	body := dnemPage(`<div class="note bad"><span style="display:none">Графік погодинних відключень зараз може не діяти.</span>Текст без попередження.</div>`)
	if _, err := Parse(body, kyivFetch(2026, time.November, 23, 12, 0)); !errors.Is(err, apperr.ErrPayloadIncompatible) {
		t.Fatalf("style-hidden descendant supplied advisory evidence: err = %v, want %v", err, apperr.ErrPayloadIncompatible)
	}
}

func TestDNEMNoteInsideHiddenSectionIsNotEvidence(t *testing.T) {
	body := dnemPage(`<section hidden><div class="note bad"><p>Аварійні відключення. Графік погодинних відключень зараз може не діяти.</p></div></section>`)
	publication, err := Parse(body, kyivFetch(2026, time.November, 23, 12, 0))
	if err != nil {
		t.Fatal(err)
	}
	if publication.ApplicabilityUnknown {
		t.Fatal("note inside a hidden section classified as evidence")
	}
}

func TestDNEMNoteInsideHiddenMainIsNotEvidence(t *testing.T) {
	body := dnemPage(`<main hidden><div class="note bad"><p>Аварійні відключення. Графік погодинних відключень зараз може не діяти.</p></div></main>`)
	publication, err := Parse(body, kyivFetch(2026, time.November, 23, 12, 0))
	if err != nil {
		t.Fatal(err)
	}
	if publication.ApplicabilityUnknown {
		t.Fatal("note inside a hidden main element classified as evidence")
	}
}

func TestDNEMHiddenAttributeVariantsAreNotEvidence(t *testing.T) {
	for name, ancestor := range map[string]string{
		"aria-hidden unquoted": `<div aria-hidden=true>`,
		"single-quoted class":  `<div class='hidden'>`,
		"spaced display none":  `<div style="display:  none">`,
	} {
		t.Run(name, func(t *testing.T) {
			body := dnemPage(ancestor + `<div class="note bad"><p>Аварійні відключення. Графік погодинних відключень зараз може не діяти.</p></div></div>`)
			publication, err := Parse(body, kyivFetch(2026, time.November, 23, 12, 0))
			if err != nil {
				t.Fatal(err)
			}
			if publication.ApplicabilityUnknown {
				t.Fatal("note inside a hidden variant classified as evidence")
			}
		})
	}
}

func TestDNEMQuotedAttributeTextDoesNotMaskHidden(t *testing.T) {
	body := dnemPage(`<div title="x aria-hidden='false'" aria-hidden="true"><div class="note bad"><p>Аварійні відключення. Графік погодинних відключень зараз може не діяти.</p></div></div>`)
	publication, err := Parse(body, kyivFetch(2026, time.November, 23, 12, 0))
	if err != nil {
		t.Fatal(err)
	}
	if publication.ApplicabilityUnknown {
		t.Fatal("note inside hidden element classified as evidence")
	}
}

func TestDNEMHiddenTextInQuotedTitleIsNotHidden(t *testing.T) {
	body := dnemPage(`<div title="x hidden"><div class="note bad"><p>Аварійні відключення. Графік погодинних відключень зараз може не діяти.</p></div></div>`)
	publication, err := Parse(body, kyivFetch(2026, time.November, 23, 12, 0))
	if err != nil {
		t.Fatal(err)
	}
	if !publication.ApplicabilityUnknown {
		t.Fatal("visible note was hidden by quoted title text")
	}
}

func TestDNEMQuotedGreaterThanAndEntityHidden(t *testing.T) {
	for name, ancestor := range map[string]string{
		"quoted greater-than": `<div title="a > b" hidden>`,
		"entity style":        `<div style="display&#58;none">`,
	} {
		t.Run(name, func(t *testing.T) {
			body := dnemPage(ancestor + `<div class="note bad"><p>Аварійні відключення. Графік погодинних відключень зараз може не діяти.</p></div></div>`)
			publication, err := Parse(body, kyivFetch(2026, time.November, 23, 12, 0))
			if err != nil {
				t.Fatal(err)
			}
			if publication.ApplicabilityUnknown {
				t.Fatal("note inside hidden variant classified as evidence")
			}
		})
	}
}

func TestDNEMNoteTagWithQuotedGreaterThanIsVisible(t *testing.T) {
	body := dnemPage(`<div data-label="a > b" class="note bad"><p>Аварійні відключення. Графік погодинних відключень зараз може не діяти.</p></div>`)
	publication, err := Parse(body, kyivFetch(2026, time.November, 23, 12, 0))
	if err != nil {
		t.Fatal(err)
	}
	if !publication.ApplicabilityUnknown {
		t.Fatal("visible note tag with quoted greater-than was not recognized")
	}
}

func TestDNEMHiddenParagraphIsNotAdvisoryEvidence(t *testing.T) {
	for name, content := range map[string]string{
		"hidden p":     `<p hidden>Графік погодинних відключень зараз може не діяти.</p>`,
		"hidden div p": `<div hidden><p>Графік погодинних відключень зараз може не діяти.</p></div>`,
	} {
		t.Run(name, func(t *testing.T) {
			publication, err := Parse(dnemPage(content), kyivFetch(2026, time.November, 23, 12, 0))
			if err != nil {
				t.Fatal(err)
			}
			if publication.ApplicabilityUnknown {
				t.Fatal("hidden paragraph classified as advisory evidence")
			}
		})
	}
}

func TestDNEMCommentedTitleCannotSupplyIdentity(t *testing.T) {
	body := []byte(`<html><head><!-- <title>Графік відключень світла Дніпропетровська область</title> --><title>Графік відключень світла Дніпропетровська область (ЦЕК)</title></head><body><h1>Дніпропетровська область</h1><ul class="queues" id="queues">` + dnemQueueEntry("8.3") + `</ul></body></html>`)
	if _, err := Normalize(source.RawPayload{Region: "dnipro", Kind: source.CapabilitySchedules, Body: body, FetchedAt: kyivFetch(2026, time.November, 23, 12, 0)}, defaultRegistry(t)); !errors.Is(err, apperr.ErrPayloadIncompatible) {
		t.Fatalf("commented title supplied identity: err = %v, want %v", err, apperr.ErrPayloadIncompatible)
	}
}

func TestDNEMWarningFixtureParsesCompoundBlock(t *testing.T) {
	publication, err := Parse(fixture(t, "dnipro-dnem-warning"), kyivFetch(2026, time.November, 23, 12, 0))
	if err != nil {
		t.Fatal(err)
	}
	if PayloadStructureVersion != "miyinvertor-html-v5" {
		t.Fatalf("PayloadStructureVersion = %q, want miyinvertor-html-v5", PayloadStructureVersion)
	}
	if publication.StructureVersion != PayloadStructureVersion {
		t.Fatalf("structure version = %q, want %q", publication.StructureVersion, PayloadStructureVersion)
	}
	if !publication.ApplicabilityUnknown || publication.Suspended {
		t.Fatalf("applicability unknown = %v, suspended = %v", publication.ApplicabilityUnknown, publication.Suspended)
	}
	if len(publication.Queues) != 2 {
		t.Fatalf("queues = %+v", publication.Queues)
	}
	days := make(map[string]Day, 4)
	for _, queue := range publication.Queues {
		for _, day := range queue.Days {
			days[queue.External+"/"+day.Label] = day
		}
	}
	today := days["1.1/2026-11-23"]
	if today.State != DayScheduled || len(today.Definite) != 2 {
		t.Fatalf("queue 1.1 today = %+v", today)
	}
	if tomorrow := days["1.1/2026-11-24"]; tomorrow.State != DayUnpublished {
		t.Fatalf("queue 1.1 tomorrow = %+v", tomorrow)
	}
	if other := days["2.1/2026-11-23"]; other.State != DayScheduled || len(other.Definite) != 1 {
		t.Fatalf("queue 2.1 today = %+v", other)
	}
}

func TestDNEMWarningFixtureNormalizesUnknownApplicability(t *testing.T) {
	result, err := Normalize(source.RawPayload{
		Region:    "dnipro",
		Kind:      source.CapabilitySchedules,
		Body:      fixture(t, "dnipro-dnem-warning"),
		FetchedAt: kyivFetch(2026, time.November, 23, 12, 0),
	}, defaultRegistry(t))
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Snapshots) != 4 {
		t.Fatalf("snapshots = %d, want 4", len(result.Snapshots))
	}
	scheduled := 0
	for _, snapshot := range result.Snapshots {
		if snapshot.UnavailableReason != "schedule_may_not_apply" {
			t.Fatalf("snapshot %s/%s reason = %q", snapshot.Queue, snapshot.DateLabel, snapshot.UnavailableReason)
		}
		if snapshot.Provenance.PayloadVersion != "miyinvertor-html-v5" {
			t.Fatalf("snapshot payload version = %q", snapshot.Provenance.PayloadVersion)
		}
		if snapshot.State != model.StateScheduled {
			continue
		}
		scheduled++
		switch {
		case snapshot.Queue == "1.1" && snapshot.DateLabel == "2026-11-23":
			if len(snapshot.Intervals) != 2 {
				t.Fatalf("queue 1.1 today intervals = %+v", snapshot.Intervals)
			}
		case snapshot.Queue == "2.1" && snapshot.DateLabel == "2026-11-23":
			if len(snapshot.Intervals) != 1 {
				t.Fatalf("queue 2.1 today intervals = %+v", snapshot.Intervals)
			}
		default:
			t.Fatalf("unexpected scheduled snapshot %s/%s", snapshot.Queue, snapshot.DateLabel)
		}
	}
	if scheduled != 2 {
		t.Fatalf("scheduled snapshots = %d, want 2", scheduled)
	}
}
