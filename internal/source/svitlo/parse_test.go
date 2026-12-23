package svitlo

import (
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/apperr"
)

var kyiv = mustKyiv()

func mustKyiv() *time.Location {
	location, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		panic(err)
	}
	return location
}

func kyivTime(year int, month time.Month, day, hour, minute int) time.Time {
	return time.Date(year, month, day, hour, minute, 0, 0, kyiv)
}

type fixtureCell struct {
	Class string
	Title string
}

type fixtureDay struct {
	Label      string
	LabelStyle string // "" => day__lab with bold label and summary; "times" => p.times; "plain" => day__lab without bold
	Cells      []fixtureCell
}

type fixtureCard struct {
	Key     string
	Suffix  string
	Extra   string
	Days    []fixtureDay
	Classes string
}

type fixtureDoc struct {
	RegionLabel string
	Anchor      string
	AnchorAttr  string
	Cards       []fixtureCard
	ExtraHTML   string
	CardOrder   []int
	BarCursor   bool
}

func defaultOptions(bindings []Binding) Options {
	return Options{
		Bindings:     bindings,
		CaptureDay:   "2026-12-17",
		CaptureStart: kyivTime(2026, time.December, 17, 9, 0),
		CaptureEnd:   kyivTime(2026, time.December, 17, 9, 5),
	}
}

func odesaBinding() Binding {
	queues := []string{"1.1", "1.2", "2.1", "2.2", "3.1", "3.2", "4.1", "4.2", "5.1", "5.2", "6.1", "6.2"}
	return Binding{
		Region:      "odesa",
		Operator:    "dtek-odesa",
		RegionLabel: "Одеська область",
		CardSuffix:  "ДТЕК Одеські електромережі",
		Queues:      queues,
	}
}

func renderCellClass(class string) string {
	fields := strings.Fields(class)
	if len(fields) == 0 {
		return ""
	}
	rendered := make([]string, len(fields))
	for i, field := range fields {
		if i == 0 && !strings.HasPrefix(field, "bar__cell") {
			rendered[i] = "bar__cell--" + field
		} else {
			rendered[i] = field
		}
	}
	return strings.Join(rendered, " ")
}

func renderDayLabel(day fixtureDay) string {
	switch day.LabelStyle {
	case "times":
		return `<p class="times">` + day.Label + `</p>`
	case "plain":
		return `<div class="day__lab">` + day.Label + `</div>`
	default:
		return `<div class="day__lab"><b>` + day.Label + `</b><span>без світла 7 год</span></div>`
	}
}

func renderFixtures(doc fixtureDoc) string {
	var b strings.Builder
	b.WriteString(`<!doctype html><html lang="uk"><head><meta charset="utf-8"><title>Графік</title></head><body>`)
	if doc.ExtraHTML != "" {
		b.WriteString(doc.ExtraHTML)
	}
	if doc.RegionLabel != "" {
		b.WriteString(`<h1 class="region-heading">` + doc.RegionLabel + `</h1>`)
	}
	if doc.Anchor != "" {
		if doc.AnchorAttr != "" {
			b.WriteString(`<time class="capture-day" datetime="` + doc.AnchorAttr + `">` + doc.Anchor + `</time>`)
		} else {
			b.WriteString(`<time class="capture-day">` + doc.Anchor + `</time>`)
		}
	}
	b.WriteString(`<ul class="queues">`)
	order := doc.CardOrder
	if len(order) == 0 {
		order = make([]int, len(doc.Cards))
		for i := range order {
			order[i] = i
		}
	}
	for _, index := range order {
		card := doc.Cards[index]
		classes := "qc"
		if card.Classes != "" {
			classes += " " + card.Classes
		}
		b.WriteString(`<li class="` + classes + `" data-q="` + card.Key + `">`)
		if card.Extra != "" {
			b.WriteString(card.Extra)
		}
		heading := `Черга ` + card.Key
		if card.Suffix != "" {
			heading += ` — ` + card.Suffix
		}
		b.WriteString(`<div class="qc-h"><h3>` + heading + `</h3></div>`)
		for _, day := range card.Days {
			b.WriteString(`<div class="day">`)
			b.WriteString(renderDayLabel(day))
			b.WriteString(`<div class="bar bar--plain" role="img" aria-label="Графік на день">`)
			for _, cell := range day.Cells {
				class := renderCellClass(cell.Class)
				if class == "" {
					b.WriteString(`<i title="` + cell.Title + `"></i>`)
				} else {
					b.WriteString(`<i class="` + class + `" style="flex:2 1 0" title="` + cell.Title + `"></i>`)
				}
			}
			if doc.BarCursor {
				b.WriteString(`<span class="bar__now" style="--at:0.5"></span>`)
			}
			b.WriteString(`</div></div>`)
		}
		b.WriteString(`</li>`)
	}
	b.WriteString(`</ul></body></html>`)
	return b.String()
}

func fullDefiniteDay() []fixtureCell {
	return []fixtureCell{
		{Class: "on", Title: "00:00–00:30 — світло є"},
		{Class: "off", Title: "00:30–04:30 — світла немає"},
		{Class: "on", Title: "04:30–11:00 — світло є"},
		{Class: "off", Title: "11:00–18:30 — світла немає"},
		{Class: "on", Title: "18:30–21:30 — світло є"},
		{Class: "off", Title: "21:30–24:00 — світла немає"},
	}
}

func odesaFixture() fixtureDoc {
	binding := odesaBinding()
	cards := make([]fixtureCard, 0, len(binding.Queues))
	for _, queue := range binding.Queues {
		cards = append(cards, fixtureCard{
			Key:    queue,
			Suffix: binding.CardSuffix,
			Days: []fixtureDay{{
				Label: "сьогодні",
				Cells: fullDefiniteDay(),
			}, {
				Label: "завтра",
				Cells: []fixtureCell{
					{Class: "maybe", Title: "00:00–08:00 — можливо"},
					{Class: "unknown", Title: "08:00–24:00 — невідомо"},
				},
			}},
		})
	}
	return fixtureDoc{
		RegionLabel: binding.RegionLabel,
		Anchor:      "17.12.2026",
		Cards:       cards,
	}
}

func TestParseOdesaFixture(t *testing.T) {
	result, err := Parse([]byte(renderFixtures(odesaFixture())), defaultOptions([]Binding{odesaBinding()}))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if len(result.Operators) != 1 {
		t.Fatalf("operators = %d, want 1", len(result.Operators))
	}
	op := result.Operators[0]
	if op.Region != "odesa" || op.Operator != "dtek-odesa" {
		t.Fatalf("scope = %s/%s", op.Region, op.Operator)
	}
	if len(op.Queues) != 12 {
		t.Fatalf("queues = %d, want 12", len(op.Queues))
	}
	queue := op.Queues[0]
	if queue.Queue != "1.1" {
		t.Fatalf("first queue = %q", queue.Queue)
	}
	if len(queue.Days) != 2 {
		t.Fatalf("days = %d, want 2", len(queue.Days))
	}
	today := queue.Days[0]
	if today.DateLabel != "2026-12-17" || today.Tentative {
		t.Fatalf("today = %+v", today)
	}
	wantToday := []Cell{
		{Kind: KindOn, StartMinute: 0, EndMinute: 30},
		{Kind: KindDefinite, StartMinute: 30, EndMinute: 270},
		{Kind: KindOn, StartMinute: 270, EndMinute: 660},
		{Kind: KindDefinite, StartMinute: 660, EndMinute: 1110},
		{Kind: KindOn, StartMinute: 1110, EndMinute: 1290},
		{Kind: KindDefinite, StartMinute: 1290, EndMinute: 1440},
	}
	if len(today.Cells) != len(wantToday) {
		t.Fatalf("cells = %+v", today.Cells)
	}
	for i := range wantToday {
		if today.Cells[i] != wantToday[i] {
			t.Fatalf("cell %d = %+v, want %+v", i, today.Cells[i], wantToday[i])
		}
	}
	tomorrow := queue.Days[1]
	if tomorrow.DateLabel != "2026-12-18" || !tomorrow.Tentative {
		t.Fatalf("tomorrow = %+v", tomorrow)
	}
	wantTomorrow := []Cell{
		{Kind: KindPossible, StartMinute: 0, EndMinute: 480},
		{Kind: KindUnknown, StartMinute: 480, EndMinute: 1440},
	}
	if len(tomorrow.Cells) != 2 || tomorrow.Cells[0] != wantTomorrow[0] || tomorrow.Cells[1] != wantTomorrow[1] {
		t.Fatalf("tomorrow cells = %+v", tomorrow.Cells)
	}
	if op.Hash == "" {
		t.Fatal("empty semantic hash")
	}
}

func TestParseRejectsInvalidInput(t *testing.T) {
	_, err := Parse([]byte(renderFixtures(odesaFixture())), defaultOptions(nil))
	if err == nil || !errors.Is(err, apperr.ErrPayloadIncompatible) {
		t.Fatalf("err = %v, want incompatible payload", err)
	}
}

func TestParseRejectsNonCanonicalUTF8(t *testing.T) {
	opts := defaultOptions([]Binding{odesaBinding()})
	html := renderFixtures(odesaFixture())
	tests := []struct {
		name string
		body []byte
	}{
		{name: "overlong two-byte", body: []byte{0xc0, 0xaf}},
		{name: "overlong three-byte", body: []byte{0xe0, 0x80, 0xaf}},
		{name: "overlong four-byte", body: []byte{0xf0, 0x80, 0x80, 0xaf}},
		{name: "encoded surrogate", body: []byte{0xed, 0xa0, 0x80}},
		{name: "above max code point", body: []byte{0xf4, 0x90, 0x80, 0x80}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			body := strings.Replace(html, "<body>", "<body><!--"+string(test.body)+"-->", 1)
			if body == html {
				t.Fatal("fixture substitution did not apply")
			}
			requireIncompatible(t, []byte(body), opts)
		})
	}
}

func twelveQueues() []string {
	return []string{"1.1", "1.2", "2.1", "2.2", "3.1", "3.2", "4.1", "4.2", "5.1", "5.2", "6.1", "6.2"}
}

func mykolaivBinding() Binding {
	return Binding{
		Region:      "mykolaiv",
		Operator:    "mykolaivoblenergo",
		RegionLabel: "Миколаївська область",
		CardSuffix:  "Миколаївобленерго",
		Queues:      twelveQueues(),
	}
}

func dniproBindings() []Binding {
	return []Binding{
		{
			Region:      "dnipro",
			Operator:    "dnem",
			RegionLabel: "Дніпропетровська область",
			CardSuffix:  "ДТЕК",
			Queues:      []string{"1.1", "1.2", "1.3", "2.1", "2.2", "2.3", "3.1", "3.2", "3.3", "4.1", "4.2", "4.3", "5.1", "5.2", "5.3", "6.1", "6.2", "6.3"},
		},
		{
			Region:      "dnipro",
			Operator:    "tsek",
			RegionLabel: "Дніпропетровська область",
			CardSuffix:  "ЦЕК",
			Queues:      twelveQueues(),
		},
	}
}

func simpleDay(class string) []fixtureCell {
	return []fixtureCell{
		{Class: class, Title: "00:00–12:00"},
		{Class: "unknown", Title: "12:00–24:00"},
	}
}

func TestParseMykolaivIgnoresLocalWorksAndScripts(t *testing.T) {
	binding := mykolaivBinding()
	cards := make([]fixtureCard, 0, len(binding.Queues))
	for i, queue := range binding.Queues {
		cells := []fixtureCell{
			{Class: "off", Title: "00:00–06:00"},
			{Class: "maybe", Title: "06:00–12:00"},
			{Class: "unknown", Title: "12:00–24:00"},
		}
		if i == 0 {
			cells = simpleDay("maybe")
		}
		cards = append(cards, fixtureCard{
			Key:    queue,
			Suffix: binding.CardSuffix,
			Days:   []fixtureDay{{Label: "сьогодні", Cells: cells}},
		})
	}
	doc := fixtureDoc{
		RegionLabel: binding.RegionLabel,
		Anchor:      "17.12.2026",
		Cards:       cards,
		ExtraHTML: `
<section class="local-works"><li class="qc" data-q="9.9"><h3>Черга 9.9 — Локальні роботи</h3><div class="day"><div class="day__lab"><b>сьогодні</b></div><i class="bar__cell--off" title="00:00–24:00"></i></div></li></section>
<script>document.write('<li class="qc" data-q="9.8"><h3>Черга 9.8 — Миколаївобленерго</h3></li>')</script>
<a href="https://example.invalid/"><li class="qc" data-q="9.7"><h3>Черга 9.7 — Миколаївобленерго</h3></li></a>
<address>вулиця Прикладна, 1</address>`,
	}
	result, err := Parse([]byte(renderFixtures(doc)), defaultOptions([]Binding{binding}))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if len(result.Operators) != 1 || len(result.Operators[0].Queues) != 12 {
		t.Fatalf("unexpected result shape: %+v", result)
	}
	first := result.Operators[0].Queues[0]
	if first.Queue != "1.1" {
		t.Fatalf("first queue = %q", first.Queue)
	}
	want := []Cell{
		{Kind: KindPossible, StartMinute: 0, EndMinute: 720},
		{Kind: KindUnknown, StartMinute: 720, EndMinute: 1440},
	}
	if len(first.Days) != 1 || len(first.Days[0].Cells) != 2 ||
		first.Days[0].Cells[0] != want[0] || first.Days[0].Cells[1] != want[1] {
		t.Fatalf("cells = %+v", first.Days)
	}
}

func dniproFixture(variant bool) fixtureDoc {
	bindings := dniproBindings()
	var cards []fixtureCard
	for bindingIndex, binding := range bindings {
		for queueIndex, queue := range binding.Queues {
			firstKind := "off"
			if queueIndex%2 == 1 {
				firstKind = "maybe"
			}
			if bindingIndex == 0 && queueIndex == 0 {
				firstKind = "off"
			}
			if bindingIndex == 1 && queueIndex == 0 {
				firstKind = "maybe"
			}
			labelToday, labelTomorrow := "сьогодні", "завтра"
			style := ""
			if variant {
				labelToday, labelTomorrow = "Сьогодні, 17.12.2026", "18.12.2026"
				style = "times"
			}
			todaySecond := fixtureCell{Class: "unknown", Title: "12:00–24:00"}
			tomorrowSecond := fixtureCell{Class: "unknown", Title: "06:00–24:00"}
			if variant {
				todaySecond.Title = "12:00–24:00 — невідомо"
				tomorrowSecond.Title = "06:00–24:00 — невідомо"
			}
			cards = append(cards, fixtureCard{
				Key:    queue,
				Suffix: binding.CardSuffix,
				Days: []fixtureDay{
					{Label: labelToday, LabelStyle: style, Cells: []fixtureCell{
						{Class: firstKind, Title: "00:00–12:00"},
						todaySecond,
					}},
					{Label: labelTomorrow, LabelStyle: style, Cells: []fixtureCell{
						{Class: "maybe", Title: "00:00–06:00"},
						tomorrowSecond,
					}},
				},
			})
		}
	}
	doc := fixtureDoc{
		RegionLabel: bindings[0].RegionLabel,
		Anchor:      "17.12.2026",
		Cards:       cards,
	}
	if variant {
		for i := range doc.Cards {
			doc.Cards[i].Days[0].Cells[0].Class += " cursor"
		}
		for i, j := 0, len(doc.Cards)-1; i < j; i, j = i+1, j-1 {
			doc.Cards[i], doc.Cards[j] = doc.Cards[j], doc.Cards[i]
		}
		doc.AnchorAttr = "2026-12-17"
		doc.BarCursor = true
		doc.ExtraHTML = `<aside class="works"><li class="qc" data-q="9.9"></li></aside><!-- presentation -->`
	}
	return doc
}

func TestParsePairedDniproAndPresentationEquality(t *testing.T) {
	bodyA := []byte(renderFixtures(dniproFixture(false)))
	bodyB := []byte(renderFixtures(dniproFixture(true)))
	bodyB = []byte(strings.ReplaceAll(string(bodyB), "><", ">\n  <"))
	optionsA := defaultOptions(dniproBindings())
	optionsB := defaultOptions(dniproBindings())
	optionsB.CaptureStart = kyivTime(2026, time.December, 17, 23, 50)
	optionsB.CaptureEnd = kyivTime(2026, time.December, 17, 23, 59)
	resultA, err := Parse(bodyA, optionsA)
	if err != nil {
		t.Fatalf("parse A: %v", err)
	}
	resultB, err := Parse(bodyB, optionsB)
	if err != nil {
		t.Fatalf("parse B: %v", err)
	}
	if len(resultA.Operators) != 2 || len(resultB.Operators) != 2 {
		t.Fatalf("operators = %d/%d", len(resultA.Operators), len(resultB.Operators))
	}
	if len(resultA.Operators[0].Queues) != 18 || len(resultA.Operators[1].Queues) != 12 {
		t.Fatalf("queue counts = %d/%d", len(resultA.Operators[0].Queues), len(resultA.Operators[1].Queues))
	}
	if resultA.Operators[0].Hash != resultB.Operators[0].Hash || resultA.Operators[1].Hash != resultB.Operators[1].Hash {
		t.Fatal("semantic hash changed across presentation-only changes")
	}
	if resultA.Operators[0].Hash == resultA.Operators[1].Hash {
		t.Fatal("distinct operator scopes share a hash")
	}
	for operatorIndex := range resultA.Operators {
		for queueIndex := range resultA.Operators[operatorIndex].Queues {
			queueA := resultA.Operators[operatorIndex].Queues[queueIndex]
			queueB := resultB.Operators[operatorIndex].Queues[queueIndex]
			if queueA.Queue != queueB.Queue || len(queueA.Days) != len(queueB.Days) {
				t.Fatalf("queue mismatch at %d/%d", operatorIndex, queueIndex)
			}
			for dayIndex := range queueA.Days {
				dayA := queueA.Days[dayIndex]
				dayB := queueB.Days[dayIndex]
				if dayA.DateLabel != dayB.DateLabel || dayA.Tentative != dayB.Tentative ||
					len(dayA.Cells) != len(dayB.Cells) {
					t.Fatalf("day mismatch at %d/%d/%d", operatorIndex, queueIndex, dayIndex)
				}
				for cellIndex := range dayA.Cells {
					if dayA.Cells[cellIndex] != dayB.Cells[cellIndex] {
						t.Fatalf("cell mismatch at %d/%d/%d/%d", operatorIndex, queueIndex, dayIndex, cellIndex)
					}
				}
			}
		}
	}
	// Overlapping queue key 1.1 remains isolated per operator.
	dtekFirst := resultA.Operators[0].Queues[0]
	tsekFirst := resultA.Operators[1].Queues[0]
	if dtekFirst.Queue != "1.1" || tsekFirst.Queue != "1.1" {
		t.Fatalf("overlapping queue keys = %q/%q", dtekFirst.Queue, tsekFirst.Queue)
	}
	if dtekFirst.Days[0].Cells[0] == tsekFirst.Days[0].Cells[0] {
		t.Fatal("overlapping operator queues were conflated")
	}
}

func TestSemanticHashSensitivity(t *testing.T) {
	base := odesaFixture()
	options := defaultOptions([]Binding{odesaBinding()})
	first, err := Parse([]byte(renderFixtures(base)), options)
	if err != nil {
		t.Fatalf("parse base: %v", err)
	}
	changed := odesaFixture()
	changed.Cards[0].Days[1].Cells[0] = fixtureCell{Class: "unknown", Title: "00:00–08:00"}
	second, err := Parse([]byte(renderFixtures(changed)), options)
	if err != nil {
		t.Fatalf("parse changed: %v", err)
	}
	if first.Operators[0].Hash == second.Operators[0].Hash {
		t.Fatal("certainty change did not change semantic hash")
	}
	boundary := odesaFixture()
	boundary.Cards[0].Days[0].Cells = []fixtureCell{
		{Class: "off", Title: "00:00–05:00"},
		{Class: "on", Title: "05:00–11:00"},
		{Class: "off", Title: "11:00–18:30"},
		{Class: "on", Title: "18:30–21:30"},
		{Class: "off", Title: "21:30–24:00"},
	}
	third, err := Parse([]byte(renderFixtures(boundary)), options)
	if err != nil {
		t.Fatalf("parse boundary: %v", err)
	}
	if first.Operators[0].Hash == third.Operators[0].Hash {
		t.Fatal("interval boundary change did not change semantic hash")
	}
}

func requireIncompatible(t *testing.T, body []byte, opts Options) {
	t.Helper()
	_, err := Parse(body, opts)
	if err == nil || !errors.Is(err, apperr.ErrPayloadIncompatible) {
		t.Fatalf("err = %v, want incompatible payload", err)
	}
}

func cloneOdesa() (fixtureDoc, []Binding) {
	return odesaFixture(), []Binding{odesaBinding()}
}

func TestParseCoverageAndMidnightEdgeCases(t *testing.T) {
	doc, bindings := cloneOdesa()
	doc.Cards[0].Days[0].Cells = []fixtureCell{{Class: "off", Title: "00:00–24:00"}}
	result, err := Parse([]byte(renderFixtures(doc)), defaultOptions(bindings))
	if err != nil {
		t.Fatalf("full-day single cell: %v", err)
	}
	cells := result.Operators[0].Queues[0].Days[0].Cells
	if len(cells) != 1 || cells[0] != (Cell{Kind: KindDefinite, StartMinute: 0, EndMinute: 1440}) {
		t.Fatalf("cells = %+v", cells)
	}
	doc.Cards[0].Days[0].Cells = []fixtureCell{
		{Class: "off", Title: "00:00-01:30"},
		{Class: "on", Title: "01:30–24:00"},
	}
	if _, err := Parse([]byte(renderFixtures(doc)), defaultOptions(bindings)); err != nil {
		t.Fatalf("ascii hyphen range: %v", err)
	}
}

func TestParseObservedMarkupVariants(t *testing.T) {
	doc, bindings := cloneOdesa()
	html := renderFixtures(doc)
	// Presentation-only changes: day__lab without bold, p.times label variant,
	// lowercase relative label spelling, title descriptions, and bar cursor.
	plainToday := strings.Replace(html, `<div class="day__lab"><b>сьогодні</b><span>без світла 7 год</span></div>`, `<div class="day__lab">сьогодні</div>`, 1)
	if _, err := Parse([]byte(plainToday), defaultOptions(bindings)); err != nil {
		t.Fatalf("plain day__lab: %v", err)
	}
	timesLabel := strings.Replace(html, `<div class="day__lab"><b>сьогодні</b><span>без світла 7 год</span></div>`, `<p class="times">Сьогодні, 17.12.2026</p>`, 1)
	if _, err := Parse([]byte(timesLabel), defaultOptions(bindings)); err != nil {
		t.Fatalf("p.times day label: %v", err)
	}
	doc.BarCursor = true
	if _, err := Parse([]byte(renderFixtures(doc)), defaultOptions(bindings)); err != nil {
		t.Fatalf("bar cursor: %v", err)
	}
}

func TestParsePreservesVisibleTextOrderAroundInlineElements(t *testing.T) {
	doc, bindings := cloneOdesa()
	html := renderFixtures(doc)
	opts := defaultOptions(bindings)
	baseline, err := Parse([]byte(html), opts)
	if err != nil {
		t.Fatalf("parse baseline: %v", err)
	}
	heading := `<h3>Черга 1.1 — ` + bindings[0].CardSuffix + `</h3>`
	formatted := strings.Replace(html, heading, `<h3>Черга <b>1.1</b> — <span>`+bindings[0].CardSuffix+`</span></h3>`, 1)
	if formatted == html {
		t.Fatal("fixture substitution did not apply")
	}
	got, err := Parse([]byte(formatted), opts)
	if err != nil {
		t.Fatalf("parse formatted heading: %v", err)
	}
	if !reflect.DeepEqual(got, baseline) {
		t.Fatal("formatted heading parsed differently from unformatted text")
	}
	ignored := strings.Replace(html, heading, `<h3>Черга 1.1 — `+bindings[0].CardSuffix+`<span class="works">ігноровано</span></h3>`, 1)
	if ignored == html {
		t.Fatal("ignored substitution did not apply")
	}
	if _, err := Parse([]byte(ignored), opts); err != nil {
		t.Fatalf("ignored inline content affected heading: %v", err)
	}
	hidden := strings.Replace(html, heading, `<h3>Черга <span hidden>1.1</span> — `+bindings[0].CardSuffix+`</h3>`, 1)
	if hidden == html {
		t.Fatal("hidden substitution did not apply")
	}
	requireIncompatible(t, []byte(hidden), opts)
}

func TestParseJoinsInlineTextAndKeepsBlockBoundaries(t *testing.T) {
	binding := Binding{
		Region:      "odesa",
		Operator:    "dtek-odesa",
		RegionLabel: "Одеська область",
		CardSuffix:  "Одеська область",
		Queues:      []string{"1.1"},
	}
	doc := fixtureDoc{
		RegionLabel: binding.RegionLabel,
		Anchor:      "17.12.2026",
		Cards: []fixtureCard{{
			Key:   "1.1",
			Extra: `<div class="op"><span>Одесь</span><b>ка</b><div>область</div></div>`,
			Days: []fixtureDay{{
				Label:      "сьогодні",
				LabelStyle: "plain",
				Cells:      fullDefiniteDay(),
			}},
		}},
	}
	html := renderFixtures(doc)
	plainRegion := `<h1 class="region-heading">Одеська область</h1>`
	splitRegion := `<h1 class="region-heading"><span>Одесь</span><b>ка</b><div>область</div></h1>`
	html = strings.Replace(html, plainRegion, splitRegion, 1)
	if html == renderFixtures(doc) {
		t.Fatal("fixture substitution did not apply")
	}
	result, err := Parse([]byte(html), defaultOptions([]Binding{binding}))
	if err != nil {
		t.Fatalf("parse inline-boundary fixture: %v", err)
	}
	if len(result.Operators) != 1 || len(result.Operators[0].Queues) != 1 {
		t.Fatalf("result = %+v", result)
	}
	queue := result.Operators[0].Queues[0]
	if len(queue.Days) != 1 || queue.Days[0].DateLabel != "2026-12-17" {
		t.Fatalf("days = %+v", queue.Days)
	}
}

func TestParseDayLabelSkipsIgnoredHiddenBold(t *testing.T) {
	doc, bindings := cloneOdesa()
	html := renderFixtures(doc)
	opts := defaultOptions(bindings)
	baseline, err := Parse([]byte(html), opts)
	if err != nil {
		t.Fatalf("parse baseline: %v", err)
	}
	label := `<div class="day__lab"><b>сьогодні</b><span>без світла 7 год</span></div>`
	variants := []struct {
		name string
		html string
	}{
		{
			name: "ignored hidden anchor after visible day",
			html: `<div class="day__lab">Сьогодні<a hidden><b>Завтра</b></a></div>`,
		},
		{
			name: "ignored hidden anchor before visible day",
			html: `<div class="day__lab"><a hidden><b>Завтра</b></a>Сьогодні</div>`,
		},
		{
			name: "ignored works block with bold day",
			html: `<div class="day__lab">Сьогодні<span class="works"><b>Завтра</b></span></div>`,
		},
	}
	for _, variant := range variants {
		t.Run(variant.name, func(t *testing.T) {
			replaced := strings.Replace(html, label, variant.html, 1)
			if replaced == html {
				t.Fatal("fixture substitution did not apply")
			}
			got, err := Parse([]byte(replaced), opts)
			if err != nil {
				t.Fatalf("parse: %v", err)
			}
			if !reflect.DeepEqual(got, baseline) {
				t.Fatalf("ignored hidden label changed result: %+v", got)
			}
		})
	}
	t.Run("visible hidden bold content", func(t *testing.T) {
		replaced := strings.Replace(html, label, `<div class="day__lab">Сьогодні<span hidden><b>Завтра</b></span></div>`, 1)
		if replaced == html {
			t.Fatal("fixture substitution did not apply")
		}
		requireIncompatible(t, []byte(replaced), opts)
	})
}

func TestParseDayLabelCSSCommentHiddenBold(t *testing.T) {
	doc, bindings := cloneOdesa()
	doc.Cards[0].Days = doc.Cards[0].Days[:1]
	html := renderFixtures(doc)
	opts := defaultOptions(bindings)
	baseline, err := Parse([]byte(html), opts)
	if err != nil {
		t.Fatalf("parse baseline: %v", err)
	}
	if got := baseline.Operators[0].Queues[0].Days[0].DateLabel; got != "2026-12-17" {
		t.Fatalf("baseline date = %q, want 2026-12-17", got)
	}
	const label = `<div class="day__lab"><b>сьогодні</b><span>без світла 7 год</span></div>`
	hidden := []struct {
		name  string
		label string
	}{
		{
			name:  "comment between value",
			label: `<div class="day__lab"><b style="display:/**/none">Завтра</b>Сьогодні</div>`,
		},
		{
			name:  "comment between property and colon",
			label: `<div class="day__lab"><b style="display/**/:none">Завтра</b>Сьогодні</div>`,
		},
		{
			name:  "comment after colon",
			label: `<div class="day__lab"><b style="display:/*x*/none">Завтра</b>Сьогодні</div>`,
		},
		{
			name:  "comment inside value token",
			label: `<div class="day__lab"><b style="display:no/**/ne">Завтра</b>Сьогодні</div>`,
		},
		{
			name:  "comment before property",
			label: `<div class="day__lab"><b style="/*x*/display:none">Завтра</b>Сьогодні</div>`,
		},
		{
			name:  "mixed case with comment",
			label: `<div class="day__lab"><b style="DISPLAY:/*x*/NONE">Завтра</b>Сьогодні</div>`,
		},
		{
			name:  "comment containing declaration separators",
			label: `<div class="day__lab"><b style="/*;:*/display:none">Завтра</b>Сьогодні</div>`,
		},
		{
			name:  "visibility hidden with comment",
			label: `<div class="day__lab"><b style="visibility:/*x*/hidden">Завтра</b>Сьогодні</div>`,
		},
		{
			name:  "comment after non-hiding declaration",
			label: `<div class="day__lab"><b style="flex:2 1 0; display:/*x*/none">Завтра</b>Сьогодні</div>`,
		},
		{
			name:  "unterminated comment fails closed",
			label: `<div class="day__lab"><b style="display:/*none">Завтра</b>Сьогодні</div>`,
		},
		{
			name:  "comment markers inside string do not swallow declaration",
			label: `<div class="day__lab"><b style="--x:'/*'; display:none; --y:'*/'">Завтра</b>Сьогодні</div>`,
		},
	}
	for _, variant := range hidden {
		t.Run(variant.name, func(t *testing.T) {
			replaced := strings.Replace(html, label, variant.label, 1)
			if replaced == html {
				t.Fatal("fixture substitution did not apply")
			}
			requireIncompatible(t, []byte(replaced), opts)
		})
	}
	visible := []struct {
		name  string
		label string
	}{
		{
			name:  "observed flex style with comment",
			label: `<div class="day__lab"><b style="flex:/*x*/2 1 0">сьогодні</b><span>без світла 7 год</span></div>`,
		},
		{
			name:  "observed custom property style",
			label: `<div class="day__lab"><b style="--at:0.5; display:block">сьогодні</b><span>без світла 7 год</span></div>`,
		},
		{
			name:  "comment markers inside string are not hidden",
			label: `<div class="day__lab"><b style="--x:'/*not hidden*/'">сьогодні</b><span>без світла 7 год</span></div>`,
		},
	}
	for _, variant := range visible {
		t.Run(variant.name, func(t *testing.T) {
			replaced := strings.Replace(html, label, variant.label, 1)
			if replaced == html {
				t.Fatal("fixture substitution did not apply")
			}
			got, err := Parse([]byte(replaced), opts)
			if err != nil {
				t.Fatalf("parse: %v", err)
			}
			if !reflect.DeepEqual(got, baseline) {
				t.Fatalf("non-hiding style changed result: %+v", got)
			}
		})
	}
}

func TestParseDayLabelUnterminatedCSSQuoteFailsClosed(t *testing.T) {
	doc, bindings := cloneOdesa()
	html := renderFixtures(doc)
	opts := defaultOptions(bindings)
	if _, err := Parse([]byte(html), opts); err != nil {
		t.Fatalf("parse baseline: %v", err)
	}
	const label = `<div class="day__lab"><b>сьогодні</b><span>без світла 7 год</span></div>`
	replaced := strings.Replace(html, label, `<div class="day__lab"><b>сьогодні</b><span style="--x:'unterminated">без світла 7 год</span></div>`, 1)
	if replaced == html {
		t.Fatal("fixture substitution did not apply")
	}
	requireIncompatible(t, []byte(replaced), opts)
}

func TestParseDayLabelQuotedCustomPropertyWithSemicolonsNotHidden(t *testing.T) {
	doc, bindings := cloneOdesa()
	html := renderFixtures(doc)
	opts := defaultOptions(bindings)
	baseline, err := Parse([]byte(html), opts)
	if err != nil {
		t.Fatalf("parse baseline: %v", err)
	}
	const label = `<div class="day__lab"><b>сьогодні</b><span>без світла 7 год</span></div>`
	replaced := strings.Replace(html, label, `<div class="day__lab"><b style="--x:'/*;display:none;*/'">сьогодні</b><span>без світла 7 год</span></div>`, 1)
	if replaced == html {
		t.Fatal("fixture substitution did not apply")
	}
	got, err := Parse([]byte(replaced), opts)
	if err != nil {
		t.Fatalf("parse quoted custom property: %v", err)
	}
	if !reflect.DeepEqual(got, baseline) {
		t.Fatalf("quoted custom property changed result: %+v", got)
	}
}

func TestParseDayLabelEscapedApostropheOutsideStringFailsClosed(t *testing.T) {
	doc, bindings := cloneOdesa()
	html := renderFixtures(doc)
	opts := defaultOptions(bindings)
	if _, err := Parse([]byte(html), opts); err != nil {
		t.Fatalf("parse baseline: %v", err)
	}
	const label = `<div class="day__lab"><b>сьогодні</b><span>без світла 7 год</span></div>`
	replaced := strings.Replace(html, label, `<div class="day__lab"><b style="--x:\'; display:/**/none; --y:'">сьогодні</b><span>без світла 7 год</span></div>`, 1)
	if replaced == html {
		t.Fatal("fixture substitution did not apply")
	}
	requireIncompatible(t, []byte(replaced), opts)
}

func TestParseDayLabelUnquotedCSSURLFailsClosed(t *testing.T) {
	doc, bindings := cloneOdesa()
	doc.Cards[0].Days = doc.Cards[0].Days[:1]
	html := renderFixtures(doc)
	opts := defaultOptions(bindings)
	baseline, err := Parse([]byte(html), opts)
	if err != nil {
		t.Fatalf("parse baseline: %v", err)
	}
	if got := baseline.Operators[0].Queues[0].Days[0].DateLabel; got != "2026-12-17" {
		t.Fatalf("baseline date = %q, want 2026-12-17", got)
	}
	const label = `<div class="day__lab"><b>сьогодні</b><span>без світла 7 год</span></div>`
	replaced := strings.Replace(html, label, `<div class="day__lab">Сьогодні<b style="--x:url(/*);display:none;--y:url(*/)">Завтра</b></div>`, 1)
	if replaced == html {
		t.Fatal("fixture substitution did not apply")
	}
	requireIncompatible(t, []byte(replaced), opts)
}

func TestParseDayLabelCSSQuotedFormFeedFailsClosed(t *testing.T) {
	doc, bindings := cloneOdesa()
	doc.Cards[0].Days = doc.Cards[0].Days[:1]
	html := renderFixtures(doc)
	opts := defaultOptions(bindings)
	baseline, err := Parse([]byte(html), opts)
	if err != nil {
		t.Fatalf("parse baseline: %v", err)
	}
	if got := baseline.Operators[0].Queues[0].Days[0].DateLabel; got != "2026-12-17" {
		t.Fatalf("baseline date = %q, want 2026-12-17", got)
	}
	const label = `<div class="day__lab"><b>сьогодні</b><span>без світла 7 год</span></div>`
	replaced := strings.Replace(html, label, `<div class="day__lab">Сьогодні<b style="--x:'&#12;;display:none;--y:'">Завтра</b></div>`, 1)
	if replaced == html {
		t.Fatal("fixture substitution did not apply")
	}
	requireIncompatible(t, []byte(replaced), opts)
}

func TestParseRejectionMatrix(t *testing.T) {
	baseOpts := func() Options {
		return defaultOptions([]Binding{odesaBinding()})
	}
	firstHeading := `<h3>Черга 1.1 — ` + odesaBinding().CardSuffix + `</h3>`
	firstLabel := `<div class="day__lab"><b>сьогодні</b><span>без світла 7 год</span></div>`
	tests := []struct {
		name   string
		body   func() []byte
		modify func(*Options)
	}{
		{
			name: "empty body",
			body: func() []byte { return nil },
		},
		{
			name: "oversized body",
			body: func() []byte { return []byte(strings.Repeat("a", MaxBodyBytes+1)) },
		},
		{
			name: "invalid utf8",
			body: func() []byte { return []byte{0xff, 0xfe} },
		},
		{
			name: "nul byte",
			body: func() []byte {
				doc, _ := cloneOdesa()
				return append([]byte(renderFixtures(doc)), 0)
			},
		},
		{
			name: "missing operator binding",
			body: func() []byte {
				doc, _ := cloneOdesa()
				return []byte(renderFixtures(doc))
			},
			modify: func(o *Options) { o.Bindings = nil },
		},
		{
			name: "duplicate binding suffix",
			body: func() []byte {
				doc, _ := cloneOdesa()
				return []byte(renderFixtures(doc))
			},
			modify: func(o *Options) {
				other := odesaBinding()
				other.Operator = "other"
				o.Bindings = append(o.Bindings, other)
			},
		},
		{
			name: "contradictory region binding",
			body: func() []byte {
				doc, _ := cloneOdesa()
				return []byte(renderFixtures(doc))
			},
			modify: func(o *Options) {
				other := odesaBinding()
				other.Operator = "other"
				other.CardSuffix = "Інший"
				other.RegionLabel = "Інша область"
				o.Bindings = append(o.Bindings, other)
			},
		},
		{
			name: "invalid binding identifier",
			body: func() []byte {
				doc, _ := cloneOdesa()
				return []byte(renderFixtures(doc))
			},
			modify: func(o *Options) { o.Bindings[0].Region = "Odessa Region" },
		},
		{
			name: "empty configured queues",
			body: func() []byte {
				doc, _ := cloneOdesa()
				return []byte(renderFixtures(doc))
			},
			modify: func(o *Options) { o.Bindings[0].Queues = nil },
		},
		{
			name: "duplicate configured queues",
			body: func() []byte {
				doc, _ := cloneOdesa()
				return []byte(renderFixtures(doc))
			},
			modify: func(o *Options) { o.Bindings[0].Queues = append(o.Bindings[0].Queues, "1.1") },
		},
		{
			name: "invalid capture day",
			body: func() []byte {
				doc, _ := cloneOdesa()
				return []byte(renderFixtures(doc))
			},
			modify: func(o *Options) { o.CaptureDay = "2026-02-30" },
		},
		{
			name: "missing capture start",
			body: func() []byte {
				doc, _ := cloneOdesa()
				return []byte(renderFixtures(doc))
			},
			modify: func(o *Options) { o.CaptureStart = time.Time{} },
		},
		{
			name: "missing capture end",
			body: func() []byte {
				doc, _ := cloneOdesa()
				return []byte(renderFixtures(doc))
			},
			modify: func(o *Options) { o.CaptureEnd = time.Time{} },
		},
		{
			name: "capture end before start",
			body: func() []byte {
				doc, _ := cloneOdesa()
				return []byte(renderFixtures(doc))
			},
			modify: func(o *Options) {
				o.CaptureStart, o.CaptureEnd = o.CaptureEnd, o.CaptureStart
			},
		},
		{
			name: "capture timestamps wrong day",
			body: func() []byte {
				doc, _ := cloneOdesa()
				return []byte(renderFixtures(doc))
			},
			modify: func(o *Options) {
				o.CaptureStart = kyivTime(2026, time.December, 16, 23, 50)
				o.CaptureEnd = kyivTime(2026, time.December, 16, 23, 55)
			},
		},
		{
			name: "capture span crosses midnight",
			body: func() []byte {
				doc, _ := cloneOdesa()
				return []byte(renderFixtures(doc))
			},
			modify: func(o *Options) {
				o.CaptureStart = kyivTime(2026, time.December, 17, 23, 50)
				o.CaptureEnd = kyivTime(2026, time.December, 18, 0, 10)
			},
		},
		{
			name: "missing region anchor",
			body: func() []byte {
				doc, _ := cloneOdesa()
				doc.RegionLabel = ""
				return []byte(renderFixtures(doc))
			},
		},
		{
			name: "contradictory region anchor",
			body: func() []byte {
				doc, _ := cloneOdesa()
				doc.RegionLabel = "Інша область"
				return []byte(renderFixtures(doc))
			},
		},
		{
			name: "duplicate region anchor",
			body: func() []byte {
				doc, _ := cloneOdesa()
				doc.ExtraHTML = `<h1 class="region-heading">` + doc.RegionLabel + `</h1>`
				return []byte(renderFixtures(doc))
			},
		},
		{
			name: "missing capture anchor",
			body: func() []byte {
				doc, _ := cloneOdesa()
				doc.Anchor = ""
				return []byte(renderFixtures(doc))
			},
		},
		{
			name: "contradictory capture anchor",
			body: func() []byte {
				doc, _ := cloneOdesa()
				doc.Anchor = "18.12.2026"
				return []byte(renderFixtures(doc))
			},
		},
		{
			name: "contradictory capture anchor attribute",
			body: func() []byte {
				doc, _ := cloneOdesa()
				doc.AnchorAttr = "2026-12-18"
				return []byte(renderFixtures(doc))
			},
		},
		{
			name: "invalid capture anchor format",
			body: func() []byte {
				doc, _ := cloneOdesa()
				doc.Anchor = "2026-12-17"
				return []byte(renderFixtures(doc))
			},
		},
		{
			name: "missing card suffix",
			body: func() []byte {
				doc, _ := cloneOdesa()
				doc.Cards[0].Suffix = ""
				return []byte(renderFixtures(doc))
			},
		},
		{
			name: "unbound card suffix",
			body: func() []byte {
				doc, _ := cloneOdesa()
				doc.Cards[0].Suffix = "Невідомий оператор"
				return []byte(renderFixtures(doc))
			},
		},
		{
			name: "unconfigured queue key",
			body: func() []byte {
				doc, _ := cloneOdesa()
				doc.Cards[0].Key = "9.9"
				return []byte(renderFixtures(doc))
			},
		},
		{
			name: "missing configured queue card",
			body: func() []byte {
				doc, _ := cloneOdesa()
				doc.Cards = doc.Cards[:len(doc.Cards)-1]
				return []byte(renderFixtures(doc))
			},
		},
		{
			name: "duplicate queue card",
			body: func() []byte {
				doc, _ := cloneOdesa()
				doc.Cards[1] = doc.Cards[0]
				return []byte(renderFixtures(doc))
			},
		},
		{
			name: "missing card heading",
			body: func() []byte {
				doc, _ := cloneOdesa()
				html := renderFixtures(doc)
				return []byte(strings.Replace(html, `<div class="qc-h">`+firstHeading+`</div>`, "", 1))
			},
		},
		{
			name: "unexplained heading text",
			body: func() []byte {
				doc, _ := cloneOdesa()
				html := renderFixtures(doc)
				return []byte(strings.Replace(html, firstHeading, `<h3>Черга 1.1 — `+odesaBinding().CardSuffix+` зайве</h3>`, 1))
			},
		},
		{
			name: "duplicate queue heading",
			body: func() []byte {
				doc, _ := cloneOdesa()
				doc.Cards[0].Extra = firstHeading
				return []byte(renderFixtures(doc))
			},
		},
		{
			name: "unknown card class vocabulary",
			body: func() []byte {
				doc, _ := cloneOdesa()
				doc.Cards[0].Classes = "danger"
				return []byte(renderFixtures(doc))
			},
		},
		{
			name: "missing day block",
			body: func() []byte {
				doc, _ := cloneOdesa()
				doc.Cards[0].Days = nil
				return []byte(renderFixtures(doc))
			},
		},
		{
			name: "missing day label",
			body: func() []byte {
				doc, _ := cloneOdesa()
				html := renderFixtures(doc)
				return []byte(strings.Replace(html, firstLabel, "", 1))
			},
		},
		{
			name: "duplicate day label",
			body: func() []byte {
				doc, _ := cloneOdesa()
				html := renderFixtures(doc)
				return []byte(strings.Replace(html, firstLabel, firstLabel+firstLabel, 1))
			},
		},
		{
			name: "unrecognized day label",
			body: func() []byte {
				doc, _ := cloneOdesa()
				doc.Cards[0].Days[0].Label = "Післязавтра"
				return []byte(renderFixtures(doc))
			},
		},
		{
			name: "invalid calendar date label",
			body: func() []byte {
				doc, _ := cloneOdesa()
				doc.Cards[0].Days[0].Label = "32.12.2026"
				return []byte(renderFixtures(doc))
			},
		},
		{
			name: "contradictory day labels",
			body: func() []byte {
				doc, _ := cloneOdesa()
				doc.Cards[0].Days[0].Label = "Сьогодні, 18.12.2026"
				return []byte(renderFixtures(doc))
			},
		},
		{
			name: "day outside capture window",
			body: func() []byte {
				doc, _ := cloneOdesa()
				doc.Cards[0].Days[0].Label = "19.12.2026"
				return []byte(renderFixtures(doc))
			},
		},
		{
			name: "duplicate day block date",
			body: func() []byte {
				doc, _ := cloneOdesa()
				doc.Cards[0].Days[1].Label = "17.12.2026"
				return []byte(renderFixtures(doc))
			},
		},
		{
			name: "more than two days per card",
			body: func() []byte {
				doc, _ := cloneOdesa()
				doc.Cards[0].Days = append(doc.Cards[0].Days, fixtureDay{Label: "17.12.2026", Cells: fullDefiniteDay()})
				return []byte(renderFixtures(doc))
			},
		},
		{
			name: "more than 288 cells per day",
			body: func() []byte {
				doc, _ := cloneOdesa()
				cells := make([]fixtureCell, MaxCellsPerDay+1)
				for i := range cells {
					cells[i] = fixtureCell{Class: "off", Title: "00:00–24:00"}
				}
				doc.Cards[0].Days[0].Cells = cells
				return []byte(renderFixtures(doc))
			},
		},
		{
			name: "more than 256 cards per operator",
			body: func() []byte {
				doc, _ := cloneOdesa()
				cards := make([]fixtureCard, 0, MaxCardsPerOperator+1)
				for i := 0; i <= MaxCardsPerOperator; i++ {
					card := doc.Cards[i%len(doc.Cards)]
					if len(cards) >= MaxCardsPerOperator {
						card.Key = doc.Cards[0].Key
					}
					cards = append(cards, card)
				}
				doc.Cards = cards
				return []byte(renderFixtures(doc))
			},
		},
		{
			name: "empty day block",
			body: func() []byte {
				doc, _ := cloneOdesa()
				doc.Cards[0].Days[0].Cells = nil
				return []byte(renderFixtures(doc))
			},
		},
		{
			name: "coverage gap",
			body: func() []byte {
				doc, _ := cloneOdesa()
				doc.Cards[0].Days[0].Cells = []fixtureCell{
					{Class: "off", Title: "00:00–01:00"},
					{Class: "on", Title: "02:00–24:00"},
				}
				return []byte(renderFixtures(doc))
			},
		},
		{
			name: "coverage overlap",
			body: func() []byte {
				doc, _ := cloneOdesa()
				doc.Cards[0].Days[0].Cells = []fixtureCell{
					{Class: "off", Title: "00:00–02:00"},
					{Class: "on", Title: "01:30–24:00"},
				}
				return []byte(renderFixtures(doc))
			},
		},
		{
			name: "coverage reversed or midnight crossover",
			body: func() []byte {
				doc, _ := cloneOdesa()
				doc.Cards[0].Days[0].Cells = []fixtureCell{
					{Class: "off", Title: "00:00–23:00"},
					{Class: "on", Title: "23:00–01:00"},
				}
				return []byte(renderFixtures(doc))
			},
		},
		{
			name: "invalid 24:00 start",
			body: func() []byte {
				doc, _ := cloneOdesa()
				doc.Cards[0].Days[0].Cells = []fixtureCell{{Class: "off", Title: "24:00–24:00"}}
				return []byte(renderFixtures(doc))
			},
		},
		{
			name: "zero length time range",
			body: func() []byte {
				doc, _ := cloneOdesa()
				doc.Cards[0].Days[0].Cells = []fixtureCell{{Class: "off", Title: "00:00–00:00"}}
				return []byte(renderFixtures(doc))
			},
		},
		{
			name: "missing cell title",
			body: func() []byte {
				doc, _ := cloneOdesa()
				doc.Cards[0].Days[0].Cells[0].Title = ""
				return []byte(renderFixtures(doc))
			},
		},
		{
			name: "malformed cell title",
			body: func() []byte {
				doc, _ := cloneOdesa()
				doc.Cards[0].Days[0].Cells[0].Title = "00:00 to 00:30"
				return []byte(renderFixtures(doc))
			},
		},
		{
			name: "cell title with trailing non-description text",
			body: func() []byte {
				doc, _ := cloneOdesa()
				doc.Cards[0].Days[0].Cells[0].Title = "00:00–00:30 світло є"
				return []byte(renderFixtures(doc))
			},
		},
		{
			name: "unknown cell class",
			body: func() []byte {
				doc, _ := cloneOdesa()
				doc.Cards[0].Days[0].Cells[0].Class = "suspected"
				return []byte(renderFixtures(doc))
			},
		},
		{
			name: "unknown extra cell class",
			body: func() []byte {
				doc, _ := cloneOdesa()
				doc.Cards[0].Days[0].Cells[0].Class = "off danger"
				return []byte(renderFixtures(doc))
			},
		},
		{
			name: "cell without semantic class",
			body: func() []byte {
				doc, _ := cloneOdesa()
				doc.Cards[0].Days[0].Cells[0].Class = ""
				return []byte(renderFixtures(doc))
			},
		},
		{
			name: "invented queue-card class",
			body: func() []byte {
				doc, _ := cloneOdesa()
				html := renderFixtures(doc)
				return []byte(strings.Replace(html, `<li class="qc" data-q="1.1">`, `<li class="queue-card" data-q="1.1">`, 1))
			},
		},
		{
			name: "invented day-label class",
			body: func() []byte {
				doc, _ := cloneOdesa()
				html := renderFixtures(doc)
				return []byte(strings.Replace(html, `class="day__lab"`, `class="day-label"`, 1))
			},
		},
		{
			name: "invented cell class",
			body: func() []byte {
				doc, _ := cloneOdesa()
				html := renderFixtures(doc)
				return []byte(strings.Replace(html, `class="bar__cell--off"`, `class="cell off"`, 1))
			},
		},
		{
			name: "semantic class without cell",
			body: func() []byte {
				doc, _ := cloneOdesa()
				html := renderFixtures(doc)
				return []byte(strings.Replace(html, `class="bar__cell--on"`, `class="on"`, 1))
			},
		},
		{
			name: "cell outside day",
			body: func() []byte {
				doc, _ := cloneOdesa()
				doc.Cards[0].Extra = `<i class="bar__cell--off" title="00:00–24:00"></i>`
				return []byte(renderFixtures(doc))
			},
		},
		{
			name: "hidden card class",
			body: func() []byte {
				doc, _ := cloneOdesa()
				doc.Cards[0].Classes = "hidden"
				return []byte(renderFixtures(doc))
			},
		},
		{
			name: "hidden card attribute",
			body: func() []byte {
				doc, _ := cloneOdesa()
				html := renderFixtures(doc)
				return []byte(strings.Replace(html, `<li class="qc" data-q="1.1">`, `<li class="qc" data-q="1.1" hidden>`, 1))
			},
		},
		{
			name: "hidden card ancestor",
			body: func() []byte {
				doc, _ := cloneOdesa()
				html := renderFixtures(doc)
				html = strings.Replace(html, `<li class="qc" data-q="1.1">`, `<div style="display: none"><li class="qc" data-q="1.1">`, 1)
				html = strings.Replace(html, `</li>`, `</li></div>`, 1)
				return []byte(html)
			},
		},
		{
			name: "hidden cell aria",
			body: func() []byte {
				doc, _ := cloneOdesa()
				html := renderFixtures(doc)
				return []byte(strings.Replace(html, `<i class="bar__cell--on" style="flex:2 1 0" title="00:00–00:30 — світло є">`, `<i class="bar__cell--on" aria-hidden="true" style="flex:2 1 0" title="00:00–00:30 — світло є">`, 1))
			},
		},
		{
			name: "hidden capture anchor",
			body: func() []byte {
				doc, _ := cloneOdesa()
				html := renderFixtures(doc)
				return []byte(strings.Replace(html, `<time class="capture-day">`, `<time class="capture-day" style="visibility: hidden">`, 1))
			},
		},
		{
			name: "malformed unclosed tag",
			body: func() []byte {
				doc, _ := cloneOdesa()
				html := renderFixtures(doc)
				return []byte(strings.Replace(html, `</li>`, "", 1))
			},
		},
		{
			name: "duplicate html attribute",
			body: func() []byte {
				doc, _ := cloneOdesa()
				html := renderFixtures(doc)
				return []byte(strings.Replace(html, `<h1 class="region-heading">`, `<h1 class="region-heading" class="x">`, 1))
			},
		},
		{
			name: "unterminated html comment",
			body: func() []byte {
				doc, _ := cloneOdesa()
				html := renderFixtures(doc)
				return []byte(strings.Replace(html, `<body>`, `<body><!--`, 1))
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			opts := baseOpts()
			if test.modify != nil {
				test.modify(&opts)
			}
			requireIncompatible(t, test.body(), opts)
		})
	}
}

func TestParseIgnoresHiddenLocalWorks(t *testing.T) {
	doc, bindings := cloneOdesa()
	doc.ExtraHTML = `<section class="local-works" hidden><li class="qc" data-q="9.9"><h3>Черга 9.9 — Локальні роботи</h3></li></section>`
	if _, err := Parse([]byte(renderFixtures(doc)), defaultOptions(bindings)); err != nil {
		t.Fatalf("hidden local works should be ignored: %v", err)
	}
}
