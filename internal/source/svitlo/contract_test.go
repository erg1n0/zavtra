package svitlo

import (
	"errors"
	"html"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/apperr"
)

func testProfiles() map[string]Profile { return ApprovedProfiles() }

func pageCell(class, title string) fixtureCell { return fixtureCell{Class: class, Title: title} }

type pageCardSpec struct {
	externalID string
	hidden     bool
	days       []fixtureDay
}

type pageCard struct {
	externalID string
	hidden     bool
	days       []fixtureDay
}

func renderApprovedPage(profile Profile, cards []pageCard) string {
	var b strings.Builder
	b.WriteString("<!doctype html><html><body><h1>" + profile.RegionLabel + "</h1>")
	for _, card := range cards {
		b.WriteString("<article class=\"card\"")
		if card.hidden {
			b.WriteString(" hidden")
		}
		b.WriteString("><div class=\"sched-head\"><h3 class=\"h\">Черга " + card.externalID + "</h3></div>")
		for _, day := range card.days {
			b.WriteString("<div class=\"day\"><div class=\"day__lab\"><b>" + day.Label + "</b></div><div class=\"bar bar--plain\">")
			for _, cell := range day.Cells {
				b.WriteString("<i class=\"bar__cell--" + cell.Class + "\" title=\"" + cell.Title + "\"></i>")
			}
			b.WriteString("</div></div>")
		}
		b.WriteString("</article>")
	}
	b.WriteString("</body></html>")
	return b.String()
}

func fullDatedDay(label string) fixtureDay {
	return fixtureDay{Label: label, Cells: []fixtureCell{
		{Class: "on", Title: "00:00–06:00"},
		{Class: "off", Title: "06:00–12:00"},
		{Class: "maybe", Title: "12:00–18:00"},
		{Class: "unknown", Title: "18:00–24:00"},
	}}
}

func profileCards(profile Profile, label string) []pageCard {
	cards := make([]pageCard, 0, len(profile.Bindings))
	for _, binding := range profile.Bindings {
		cards = append(cards, pageCard{externalID: binding.ExternalID, days: []fixtureDay{fullDatedDay(label)}})
	}
	return cards
}

func TestApprovedProfilesContract(t *testing.T) {
	profiles := ApprovedProfiles()
	wantIDs := []string{"mykolaiv", "dnipro-dnem", "dnipro-cek", "odesa"}
	if len(profiles) != len(wantIDs) {
		t.Fatalf("profiles = %d, want %d", len(profiles), len(wantIDs))
	}
	wantCounts := map[string]int{"mykolaiv": 12, "dnipro-dnem": 18, "dnipro-cek": 12, "odesa": 12}
	digests := map[string]bool{}
	for _, id := range wantIDs {
		p, ok := profiles[id]
		if !ok || p.ID != id {
			t.Fatalf("missing/incorrect profile %q: %+v", id, p)
		}
		if len(p.Digest) != 64 || strings.Trim(p.Digest, "0123456789abcdef") != "" {
			t.Fatalf("%s digest = %q, want 64 hex", id, p.Digest)
		}
		if digests[p.Digest] {
			t.Fatalf("duplicate profile digest for %s", id)
		}
		digests[p.Digest] = true
		if p.Version != PageContractVersion || p.Endpoint == "" || p.Region == "" || p.Operator == "" || p.RegionLabel == "" {
			t.Fatalf("incomplete profile %s: %+v", id, p)
		}
		if len(p.Bindings) != wantCounts[id] {
			t.Fatalf("%s bindings = %d, want %d", id, len(p.Bindings), wantCounts[id])
		}
	}
	if profiles["dnipro-dnem"].Operator != "dnem" || profiles["dnipro-cek"].Operator != "tsek" ||
		profiles["odesa"].Operator != "dtek-odesa" || profiles["mykolaiv"].Operator != "mykolaivoblenergo" {
		t.Fatal("operator identity mismatch")
	}
	if _, ok := profiles["dnipro-dnem"].bindingFor("1.1 (ДТЕК)"); !ok {
		t.Fatal("dnipro-dnem lacks exact 1.1 (ДТЕК) binding")
	}
	if _, ok := profiles["dnipro-cek"].bindingFor("1.1 (ЦЕК)"); !ok {
		t.Fatal("dnipro-cek lacks exact 1.1 (ЦЕК) binding")
	}
	// Returned profiles are defensive copies.
	profiles["odesa"].Bindings[0].QueueKey = "tampered"
	again := ApprovedProfiles()
	if again["odesa"].Bindings[0].QueueKey == "tampered" {
		t.Fatal("ApprovedProfiles returned shared mutable bindings")
	}
}

var allowedFixtureText = regexp.MustCompile(`^(Миколаївська область|Одеська область|Дніпропетровська область|сьогодні|завтра|Черга [0-9]+\.[0-9]+(?: \((?:ДТЕК|ЦЕК)\))?)$`)

func reviewSanitizedFixture(body []byte) error {
	s := string(body)
	banned := []string{
		"<script", "<style", "<template", "<link", "<meta", "<nav", "<footer", "<address",
		"local-works", "class=\"works", "data-kind", "href=", "src=", "style=", "hidden",
		"aria-hidden", "datePosted", "dateModified", "datetime=", "вулиц", "http", "@",
	}
	lower := strings.ToLower(s)
	for _, token := range banned {
		if strings.Contains(lower, strings.ToLower(token)) {
			return errors.New("banned content token present")
		}
	}
	tagRe := regexp.MustCompile(`<[^>]*>`)
	for _, segment := range tagRe.Split(s, -1) {
		text := strings.TrimSpace(html.UnescapeString(segment))
		if text == "" || allowedFixtureText.MatchString(text) {
			continue
		}
		return errors.New("unapproved visible text token")
	}
	return nil
}

func TestSanitizedCaptureFixturesReview(t *testing.T) {
	expected := map[string]bool{
		"mykolaivska.html": true, "odeska.html": true,
		"dnipropetrovska.html": true, "dnipropetrovska2.html": true,
	}
	entries, err := os.ReadDir(filepath.Join("testdata", "captures"))
	if err != nil {
		t.Fatalf("read fixtures: %v", err)
	}
	if len(entries) != len(expected) {
		t.Fatalf("fixture count = %d, want %d", len(entries), len(expected))
	}
	for _, entry := range entries {
		if !expected[entry.Name()] || entry.IsDir() {
			t.Fatalf("unexpected fixture %q", entry.Name())
		}
		body, err := os.ReadFile(filepath.Join("testdata", "captures", entry.Name()))
		if err != nil {
			t.Fatalf("read %s: %v", entry.Name(), err)
		}
		if err := reviewSanitizedFixture(body); err != nil {
			t.Fatalf("%s failed review: %v", entry.Name(), err)
		}
	}
	mutations := []string{
		`s<script>alert(1)</script>`, `<address>вулиця Прикладна 1</address>`,
		`<span class="local-works">free text</span>`, `<a href="https://example.invalid">x</a>`,
		`<meta dateModified="2026-12-17">`, `Вільний текст`,
	}
	for _, mutation := range mutations {
		if err := reviewSanitizedFixture([]byte(`<h1>Одеська область</h1>` + mutation)); err == nil {
			t.Fatalf("review accepted banned content %q", mutation)
		}
	}
}

func TestRealShapedSanitizedCapturesRemainRejectionControls(t *testing.T) {
	profiles := ApprovedProfiles()
	cases := []struct {
		file    string
		profile Profile
	}{
		{"mykolaivska.html", profiles["mykolaiv"]},
		{"odeska.html", profiles["odesa"]},
		{"dnipropetrovska.html", profiles["dnipro-dnem"]},
		{"dnipropetrovska.html", profiles["dnipro-cek"]},
		{"dnipropetrovska2.html", profiles["dnipro-dnem"]},
		{"dnipropetrovska2.html", profiles["dnipro-cek"]},
	}
	obs := ObservationInterval{
		Start: kyivTime(2026, time.December, 17, 9, 0),
		End:   kyivTime(2026, time.December, 17, 9, 5),
	}
	for _, tc := range cases {
		body, err := os.ReadFile(filepath.Join("testdata", "captures", tc.file))
		if err != nil {
			t.Fatalf("read %s: %v", tc.file, err)
		}
		// Old synthetic-only grammar must reject real-shaped captures.
		if _, err := Parse(body, defaultOptions([]Binding{odesaBinding()})); !errors.Is(err, apperr.ErrPayloadIncompatible) {
			t.Fatalf("%s old synthetic Parse err = %v, want incompatible", tc.file, err)
		}
		// Real profile also rejects because no current capture proves a visible concrete date.
		if _, err := ParsePage(body, PageOptions{Profile: tc.profile, Observation: obs}); !errors.Is(err, apperr.ErrPayloadIncompatible) {
			t.Fatalf("%s ParsePage err = %v, want incompatible", tc.file, err)
		}
	}
}

func TestParsePageDatedPositiveAndCoverageStates(t *testing.T) {
	profile := testProfiles()["odesa"]
	day := fixtureDay{Label: "Сьогодні, 17.12.2026", Cells: []fixtureCell{
		pageCell("on", "00:00–06:00 — світло є"),
		pageCell("off", "06:00–12:00 — світла немає"),
		pageCell("maybe", "12:00–18:00 — можливе"),
		pageCell("unknown", "18:00–24:00 — невідомо"),
	}}
	tomorrow := fixtureDay{Label: "Завтра, 18.12.2026", Cells: []fixtureCell{
		pageCell("on", "00:00–24:00"),
	}}
	cards := profileCards(profile, "Сьогодні, 17.12.2026")
	cards[0].days = []fixtureDay{day, tomorrow}
	body := renderApprovedPage(profile, cards)
	obs := ObservationInterval{Start: kyivTime(2026, time.December, 17, 9, 0), End: kyivTime(2026, time.December, 17, 9, 5)}
	result, err := ParsePage([]byte(body), PageOptions{Profile: profile, Observation: obs})
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	op := result.Operators[0]
	if len(op.Queues) != 12 {
		t.Fatalf("queues = %d, want 12", len(op.Queues))
	}
	q := op.Queues[0]
	if q.Queue != "1.1" || q.ExternalID != "1.1" || len(q.Days) != 2 {
		t.Fatalf("queue = %+v", q)
	}
	today := q.Days[0]
	if today.DateLabel != "2026-12-17" || today.Tentative || today.State != DayStateScheduled || len(today.Coverage) != 4 {
		t.Fatalf("today = %+v", today)
	}
	if today.Coverage[0].Kind != KindOn || today.Coverage[1].Kind != KindDefinite ||
		today.Coverage[2].Kind != KindPossible || today.Coverage[3].Kind != KindUnknown {
		t.Fatalf("coverage atoms = %+v", today.Coverage)
	}
	tomorrowDay := q.Days[1]
	if tomorrowDay.DateLabel != "2026-12-18" || !tomorrowDay.Tentative || tomorrowDay.State != DayStateUnknown {
		t.Fatalf("clearance-only tomorrow = %+v, want unknown tentative", tomorrowDay)
	}
	if tomorrowDay.Coverage[0].Kind != KindOn {
		t.Fatalf("clearance atom lost: %+v", tomorrowDay.Coverage)
	}
}

func TestParsePageDateDSTAndAbsentDayControls(t *testing.T) {
	profile := testProfiles()["odesa"]
	obs := ObservationInterval{Start: kyivTime(2026, time.December, 17, 9, 0), End: kyivTime(2026, time.December, 17, 9, 5)}
	invalidLabels := []string{"Сьогодні, 18.12.2026", "Завтра, 17.12.2026", "19.12.2026", "Післязавтра"}
	for _, label := range invalidLabels {
		body := renderApprovedPage(profile, profileCards(profile, label))
		requirePageIncompatible(t, body, profile, obs)
	}
	// Absent day block is whole-day unknown, not all-clear.
	noDays := pageCard{externalID: "1.1"}
	body := renderApprovedPage(profile, []pageCard{noDays})
	result, err := ParsePage([]byte(body), PageOptions{Profile: profile, Observation: ObservationInterval{Start: kyivTime(2026, time.December, 17, 9, 0), End: kyivTime(2026, time.December, 17, 9, 5)}})
	if err != nil {
		t.Fatalf("absent day block: %v", err)
	}
	got := result.Operators[0].Queues[0].Days[0]
	if got.DateLabel != "2026-12-17" || got.State != DayStateUnknown || len(got.Cells) != 1 || got.Cells[0].Kind != KindUnknown {
		t.Fatalf("absent day = %+v", got)
	}
	// Present but malformed day block rejects.
	malformed := pageCard{externalID: "1.1", days: []fixtureDay{{Label: "Сьогодні, 17.12.2026", Cells: []fixtureCell{
		pageCell("off", "00:00–12:00"),
	}}}}
	requirePageIncompatible(t, renderApprovedPage(profile, []pageCard{malformed}), profile, obs)

	// 24:00 terminal accepted; 24:00 start and gap rejected.
	terminal := pageCard{externalID: "1.1", days: []fixtureDay{{Label: "Сьогодні, 17.12.2026", Cells: []fixtureCell{
		pageCell("off", "00:00–24:00"),
	}}}}
	if _, err := ParsePage([]byte(renderApprovedPage(profile, []pageCard{terminal})), PageOptions{Profile: profile, Observation: obs}); err != nil {
		t.Fatalf("24:00 terminal: %v", err)
	}
	requirePageIncompatible(t, renderApprovedPage(profile, []pageCard{{externalID: "1.1", days: []fixtureDay{{Label: "Сьогодні, 17.12.2026", Cells: []fixtureCell{
		pageCell("off", "24:00–24:00"),
	}}}}}), profile, obs)

	// DST nonexistent and ambiguous local boundary times reject.
	springObs := ObservationInterval{Start: kyivTime(2026, time.March, 29, 12, 0), End: kyivTime(2026, time.March, 29, 12, 5)}
	spring := pageCard{externalID: "1.1", days: []fixtureDay{{Label: "Сьогодні, 29.03.2026", Cells: []fixtureCell{
		pageCell("off", "00:00–03:00"), pageCell("on", "03:00–24:00"),
	}}}}
	requirePageIncompatible(t, renderApprovedPage(profile, []pageCard{spring}), profile, springObs)
	fallObs := ObservationInterval{Start: kyivTime(2026, time.October, 25, 12, 0), End: kyivTime(2026, time.October, 25, 12, 5)}
	fall := pageCard{externalID: "1.1", days: []fixtureDay{{Label: "Сьогодні, 25.10.2026", Cells: []fixtureCell{
		pageCell("off", "00:00–03:30"), pageCell("on", "03:30–24:00"),
	}}}}
	requirePageIncompatible(t, renderApprovedPage(profile, []pageCard{fall}), profile, fallObs)

	// Crossing midnight accepts a single proven civil date and rejects multiple dates.
	crossObs := ObservationInterval{Start: kyivTime(2026, time.December, 17, 23, 55), End: kyivTime(2026, time.December, 18, 0, 5)}
	oneDate := renderApprovedPage(profile, profileCards(profile, "Сьогодні, 17.12.2026"))
	if _, err := ParsePage([]byte(oneDate), PageOptions{Profile: profile, Observation: crossObs}); err != nil {
		t.Fatalf("crossing midnight single date: %v", err)
	}
	twoDates := profileCards(profile, "Сьогодні, 17.12.2026")
	twoDates[0].days = append(twoDates[0].days, fullDatedDay("Завтра, 18.12.2026"))
	requirePageIncompatible(t, renderApprovedPage(profile, twoDates), profile, crossObs)
}

func requirePageIncompatible(t *testing.T, body string, profile Profile, obs ObservationInterval) {
	t.Helper()
	_, err := ParsePage([]byte(body), PageOptions{Profile: profile, Observation: obs})
	if !errors.Is(err, apperr.ErrPayloadIncompatible) {
		t.Fatalf("err = %v, want incompatible payload", err)
	}
}

func TestParsePageBindingsIsolationAndSemanticHashes(t *testing.T) {
	profiles := ApprovedProfiles()
	obs := ObservationInterval{Start: kyivTime(2026, time.December, 17, 9, 0), End: kyivTime(2026, time.December, 17, 9, 5)}
	// Both Dnipro sections share one page; each profile parses only its own section.
	dnem := profiles["dnipro-dnem"]
	cek := profiles["dnipro-cek"]
	var cards []pageCard
	for _, binding := range dnem.Bindings {
		c := pageCard{externalID: binding.ExternalID, days: []fixtureDay{fullDatedDay("Сьогодні, 17.12.2026")}}
		if binding.QueueKey == "1.1" {
			c.days[0].Cells[1] = pageCell("unknown", "06:00–12:00")
		}
		cards = append(cards, c)
	}
	for _, binding := range cek.Bindings {
		cards = append(cards, pageCard{externalID: binding.ExternalID, days: []fixtureDay{fullDatedDay("Сьогодні, 17.12.2026")}})
	}
	body := renderApprovedPage(dnem, cards)
	dnemRes, err := ParsePage([]byte(body), PageOptions{Profile: dnem, Observation: obs})
	if err != nil {
		t.Fatalf("dnem parse: %v", err)
	}
	cekRes, err := ParsePage([]byte(body), PageOptions{Profile: cek, Observation: obs})
	if err != nil {
		t.Fatalf("cek parse: %v", err)
	}
	if len(dnemRes.Operators[0].Queues) != 18 || len(cekRes.Operators[0].Queues) != 12 {
		t.Fatalf("queue counts = %d/%d, want 18/12", len(dnemRes.Operators[0].Queues), len(cekRes.Operators[0].Queues))
	}
	if dnemRes.Operators[0].Hash == cekRes.Operators[0].Hash {
		t.Fatal("distinct Dnipro operators share semantic hash")
	}
	// Malformed sibling section does not contaminate valid profile.
	corrupt := strings.Replace(body, `<div class="day"><div class="day__lab"><b>Сьогодні, 17.12.2026</b></div><div class="bar bar--plain"><i class="bar__cell--on" title="00:00–06:00"></i>`, `<div class="day"><div class="day__lab"><b>Сьогодні, 17.12.2026</b></div><div class="bar bar--plain"><i class="bar__cell--on" title="00:00–01:00"></i>`, 1)
	if corrupt == body {
		t.Fatal("corruption substitution did not apply")
	}
	if _, err := ParsePage([]byte(corrupt), PageOptions{Profile: cek, Observation: obs}); err != nil {
		t.Fatalf("corrupted DTEK section contaminated CEK parse: %v", err)
	}
	if _, err := ParsePage([]byte(corrupt), PageOptions{Profile: dnem, Observation: obs}); !errors.Is(err, apperr.ErrPayloadIncompatible) {
		t.Fatalf("corrupted DTEK section err = %v, want incompatible", err)
	}
	// Odesa wrong suffix/unmapped extra is a gap, missing card is explicit unavailable, duplicate/hidden reject.
	odesa := profiles["odesa"]
	baseCards := profileCards(odesa, "Сьогодні, 17.12.2026")
	baseCards = append(baseCards, pageCard{externalID: "1.1 (ІНШЕ)", days: []fixtureDay{fullDatedDay("Сьогодні, 17.12.2026")}})
	res, err := ParsePage([]byte(renderApprovedPage(odesa, baseCards)), PageOptions{Profile: odesa, Observation: obs})
	if err != nil {
		t.Fatalf("unmapped extra: %v", err)
	}
	if res.Operators[0].UnmappedCards != 1 {
		t.Fatalf("unmapped cards = %d, want 1", res.Operators[0].UnmappedCards)
	}
	missingCards := profileCards(odesa, "Сьогодні, 17.12.2026")[1:]
	res, err = ParsePage([]byte(renderApprovedPage(odesa, missingCards)), PageOptions{Profile: odesa, Observation: obs})
	if err != nil {
		t.Fatalf("missing card: %v", err)
	}
	if len(res.Operators[0].Queues) != 11 || len(res.Operators[0].MissingQueues) != 1 || res.Operators[0].MissingQueues[0] != "1.1" {
		t.Fatalf("missing queue gap = %+v / %+v", res.Operators[0].Queues, res.Operators[0].MissingQueues)
	}
	requirePageIncompatible(t, renderApprovedPage(odesa, append(profileCards(odesa, "Сьогодні, 17.12.2026"), profileCards(odesa, "Сьогодні, 17.12.2026")[0])), odesa, obs)
	hiddenCards := profileCards(odesa, "Сьогодні, 17.12.2026")
	hiddenCards[0].hidden = true
	requirePageIncompatible(t, renderApprovedPage(odesa, hiddenCards), odesa, obs)

	// Semantic digest is stable across presentation/serialization and sensitive to semantics.
	stable := profileCards(odesa, "Сьогодні, 17.12.2026")
	first, err := ParsePage([]byte(renderApprovedPage(odesa, stable)), PageOptions{Profile: odesa, Observation: obs})
	if err != nil {
		t.Fatalf("stable parse: %v", err)
	}
	presented := profileCards(odesa, "сьогодні, 17.12.2026")
	for i := range presented {
		presented[i].days[0].Cells[0].Title = "00:00–06:00 — опис"
		presented[i].days[0].Cells[0].Class = "on cursor"
	}
	for i, j := 0, len(presented)-1; i < j; i, j = i+1, j-1 {
		presented[i], presented[j] = presented[j], presented[i]
	}
	reorderedHTML := strings.ReplaceAll(renderApprovedPage(odesa, presented), "><", ">\n  <")
	second, err := ParsePage([]byte(reorderedHTML), PageOptions{Profile: odesa, Observation: obs})
	if err != nil {
		t.Fatalf("presentation parse: %v", err)
	}
	if first.Operators[0].Hash != second.Operators[0].Hash {
		t.Fatal("presentation-only changes changed semantic hash")
	}
	changed := stable
	changed[0].days[0].Cells[1] = pageCell("unknown", "06:00–12:00")
	third, err := ParsePage([]byte(renderApprovedPage(odesa, changed)), PageOptions{Profile: odesa, Observation: obs})
	if err != nil {
		t.Fatalf("changed parse: %v", err)
	}
	if first.Operators[0].Hash == third.Operators[0].Hash {
		t.Fatal("semantic change did not change hash")
	}
}

func TestParserFixedResourceCaps(t *testing.T) {
	opts := defaultOptions([]Binding{odesaBinding()})
	profiles := ApprovedProfiles()
	pageOpts := PageOptions{Profile: profiles["odesa"], Observation: ObservationInterval{Start: kyivTime(2026, time.December, 17, 9, 0), End: kyivTime(2026, time.December, 17, 9, 5)}}
	bodies := map[string][]byte{
		"nodes": []byte(strings.Repeat("<br>", MaxDOMNodes)),
		"depth": []byte(strings.Repeat("<div>", MaxNestingDepth+1) + strings.Repeat("</div>", MaxNestingDepth+1)),
		"attributes": func() []byte {
			var b strings.Builder
			b.WriteString("<div")
			for i := 0; i <= MaxAttributes; i++ {
				b.WriteString(" a")
				b.WriteString(strings.TrimSpace(time.Duration(i).String()))
			}
			b.WriteString("></div>")
			return []byte(b.String())
		}(),
	}
	for name, body := range bodies {
		t.Run(name, func(t *testing.T) {
			for _, call := range []func() error{
				func() error { _, err := Parse(body, opts); return err },
				func() error { _, err := ParsePage(body, pageOpts); return err },
			} {
				err := call()
				if !errors.Is(err, apperr.ErrPayloadIncompatible) {
					t.Fatalf("err = %v, want payload incompatible", err)
				}
				for _, raw := range []string{"<div", "<br", "bar__cell", "a1"} {
					if strings.Contains(err.Error(), raw) {
						t.Fatalf("error leaked raw diagnostic %q: %v", raw, err)
					}
				}
			}
		})
	}
}
