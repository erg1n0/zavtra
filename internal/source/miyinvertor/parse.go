package miyinvertor

import (
	"fmt"
	"html"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
	_ "time/tzdata" // keep Europe/Kyiv DST rules available in a minimal runtime image

	"energy-mk/internal/apperr"
	"energy-mk/internal/schedule/model"
)

// DayState is the publication state of one parsed day block.
type DayState string

const (
	// DayScheduled is a present, published day block with windows.
	DayScheduled DayState = "scheduled"
	// DayUnpublished is the source's explicit not-yet-published marker.
	DayUnpublished DayState = "unpublished"
	// DayUnknown is a present block without windows; it is never an all-clear.
	DayUnknown DayState = "unknown"
	// DayNoScheduledOutages is the source's exact published no-outage marker.
	DayNoScheduledOutages DayState = "no_scheduled_outages"
)

// Window is one parsed outage window as minutes from midnight of its day.
// A terminal 24:00 is preserved as EndMinutes 1440.
type Window struct {
	StartMinutes int
	EndMinutes   int
}

// Day is one parsed day block of one queue.
type Day struct {
	Label    string // resolved literal YYYY-MM-DD label
	Relative string // observed relative label, if any
	Dated    string // observed yearless day-month label, if any
	State    DayState
	Definite []Window
	Possible []Window
}

// QueueDays is all parsed day blocks of one queue.
type QueueDays struct {
	External string
	Days     []Day
}

// Publication is one parsed operator page. The parser either returns the
// page or rejects it; it never returns a partial page.
type Publication struct {
	StructureVersion     string
	Page                 Page
	UpdatedRaw           string
	HasUpdated           bool
	Suspended            bool
	ApplicabilityUnknown bool
	// EmergencyCancelled records a recognized affirmative emergency
	// cancellation notice. It is evidence about the emergency episode only:
	// it never marks the schedule applicability unknown or suspends it.
	EmergencyCancelled bool
	SuspensionReason   string
	Queues             []QueueDays
	Diagnostics        []string
}

// noScheduledOutagesMarker is the only verified explicit no-outage day
// wording. Any wrapped, qualified, hidden or differently worded variant is
// rejected instead of being inferred as an all-clear.
const noScheduledOutagesMarker = "Відключень немає"

const (
	suspensionStatement = "Графік погодинних відключень зараз не діє"
	// possibleSuspensionStatement and currentPossibleSuspensionStatement are
	// the operator's two other verified advisory wordings. All three are only
	// evidence when they appear as a whole sentence.
	possibleSuspensionStatement        = "Графік погодинних відключень може не діяти"
	currentPossibleSuspensionStatement = "Графік погодинних відключень зараз може не діяти"
)

// approvedAdvisoryStatements are the exact advisory sentences the operator
// publishes. A page-level occurrence makes the operator scope's applicability
// unknown; any other advisory-looking wording is unclassified and rejected.
var approvedAdvisoryStatements = []string{
	possibleSuspensionStatement,
	suspensionStatement,
	currentPossibleSuspensionStatement,
}

var (
	titlePattern       = regexp.MustCompile(`(?s)<title>(.*?)</title>`)
	updatedPattern     = regexp.MustCompile(`Оновлено\s+([^<]+)`)
	headingPattern     = regexp.MustCompile(`(?s)<div class="day-h">.*?<b>(.*?)</b>`)
	timesPattern       = regexp.MustCompile(`(?s)<p class="times">(.*?)</p>`)
	waitPattern        = regexp.MustCompile(`(?s)<p class="wait">(.*?)</p>`)
	windowPattern      = regexp.MustCompile(`(\d{2}):(\d{2})[–-](\d{2}):(\d{2})`)
	queuePattern       = regexp.MustCompile(`<li class="qc(?: [^"]*)?"`)
	dnemQueuePattern   = regexp.MustCompile(`^[0-9]+\.[0-9]+$`)
	tagPattern         = regexp.MustCompile(`<[^>]*>`)
	datedPattern       = regexp.MustCompile(`(\d{1,2})\s+([А-Яа-яІіЇїЄє]+)`)
	nonContentPattern  = regexp.MustCompile(`(?is)<!--.*?-->|<(script|style|template)\b[^>]*>.*?</(?:script|style|template)\s*>`)
	paragraphPattern   = regexp.MustCompile(`(?is)<p(?:\s[^>]*)?>(.*?)</p\s*>`)
	pageHeadingPattern = regexp.MustCompile(`(?is)<h1(?:\s[^>]*)?>(.*?)</h1\s*>`)
	divOpenPattern     = regexp.MustCompile(`(?i)<div(?:\s|>)`)
	divClosePattern    = regexp.MustCompile(`(?i)</div\s*>`)
	// blockBoundaryPattern marks block-level element edges so text from
	// separate elements is not joined into one advisory sentence.
	blockBoundaryPattern    = regexp.MustCompile(`(?is)</?(?:br|p|div|li|ul|ol|section|article|header|footer|h[1-6]|table|thead|tbody|tr|td|th)\b[^>]*>`)
	advisorySentencePattern = regexp.MustCompile(`[.!?…;]+`)
	hiddenAttributePattern  = regexp.MustCompile(`(?:^|\s)hidden(?:\s|=|>|$)`)
)

var kyivLocation = mustLoadKyivLocation()

// Parse extracts and validates one observed operator page. fetchedAt is the
// local fetch instant and the only date anchor; the page-level last-updated
// text is retained as diagnostics and never becomes a publication time.
func Parse(body []byte, fetchedAt time.Time) (*Publication, error) {
	if fetchedAt.IsZero() {
		return nil, fmt.Errorf("%w: missing fetch time", apperr.ErrSourceUnavailable)
	}
	text := string(body)
	// Identity and document structure come only from rendered content, not
	// comments, scripts, styles or templates.
	identity := nonContentPattern.ReplaceAllString(text, "")

	if strings.Contains(identity, noScheduledOutagesMarker) && containsHiddenNoOutagesMarker(identity) {
		return nil, incompatible("hidden no-outage marker")
	}
	// The explicit no-outage marker is only evidence from rendered content:
	// comments, scripts, styles and templates cannot supply it on any page.
	if strings.Contains(text, noScheduledOutagesMarker) {
		text = identity
	}

	titleMatch := titlePattern.FindStringSubmatch(identity)
	if titleMatch == nil {
		return nil, incompatible("page has no title")
	}
	page, err := DetectPage(titleMatch[1])
	if err != nil {
		return nil, err
	}
	if page == PageOdesa {
		lower := strings.ToLower(identity)
		bodyStart, bodyEnd := strings.Index(lower, "<body"), strings.LastIndex(lower, "</body>")
		if bodyStart < 0 || bodyEnd <= bodyStart {
			return nil, incompatible("odesa page has no body")
		}
		visibleBody := removeHiddenDescendants(identity[bodyStart:bodyEnd])
		scope, scopeErr := ScopeForPage(page)
		if scopeErr != nil {
			return nil, scopeErr
		}
		if err := validateOdesaAttribution(visibleBody, scope.OperatorName); err != nil {
			return nil, err
		}
	}
	if page == PageDnipro {
		lower := strings.ToLower(identity)
		htmlStart, headStart, headEnd := strings.Index(lower, "<html"), strings.Index(lower, "<head"), strings.Index(lower, "</head>")
		bodyStart, bodyEnd, htmlEnd := strings.Index(lower, "<body"), strings.LastIndex(lower, "</body>"), strings.LastIndex(lower, "</html>")
		titleAt := strings.Index(lower, "<title>")
		if htmlStart < 0 || headStart <= htmlStart || titleAt <= headStart || headEnd <= titleAt || bodyStart <= headEnd || bodyEnd <= bodyStart || htmlEnd <= bodyEnd {
			return nil, incompatible("dnem page is not a complete document")
		}
		visibleBody := removeHiddenDescendants(identity[bodyStart:bodyEnd])
		heading := pageHeadingPattern.FindStringSubmatch(visibleBody)
		if heading == nil {
			return nil, incompatible("dnem page has no identity heading")
		}
		visible := html.UnescapeString(tagPattern.ReplaceAllString(heading[1], " "))
		headingPage, headingErr := DetectPage(visible)
		if headingErr != nil || headingPage != PageDnipro {
			return nil, incompatible("dnem heading contradicts page identity")
		}
	}

	if page == PageDnipro || page == PageOdesa {
		text = removeHiddenDescendants(identity)
	}

	publication := &Publication{StructureVersion: PayloadStructureVersion, Page: page}
	if updated := updatedPattern.FindStringSubmatch(text); updated != nil {
		publication.UpdatedRaw = strings.TrimSpace(updated[1])
		publication.HasUpdated = true
	}

	if err := classifyEmergency(text, publication); err != nil {
		return nil, err
	}
	if !strings.Contains(text, `<ul class="queues" id="queues">`) {
		return nil, incompatible("page has no queue list")
	}

	if page == PageDnipro {
		text, err = canonicalDNEMQueueTags(text)
		if err != nil {
			return nil, err
		}
	}
	queues, err := parseQueues(text, fetchedAt)
	if err != nil {
		return nil, err
	}
	if publication.Page == PageDnipro {
		if len(queues) == 0 || len(queues) > 256 {
			return nil, incompatible("invalid dnem queue count")
		}
		for _, queue := range queues {
			if len(queue.External) > 32 || !dnemQueuePattern.MatchString(queue.External) {
				return nil, incompatible("invalid dnem queue identifier %q", queue.External)
			}
		}
	}
	if len(queues) == 0 && !publication.Suspended {
		return nil, incompatible("page lists no queues")
	}
	publication.Queues = queues
	return publication, nil
}

// validateOdesaAttribution requires the page's actual attribution element:
// one <p class="meta"><span>Джерело: сайт …</span></p> source statement in the
// visible body whose source name exactly matches the catalogue operator. Other
// page text, such as FAQ mentions of operator names, is not attribution.
func validateOdesaAttribution(body, operatorName string) error {
	const attributionPrefix = "Джерело: сайт "
	sources := make([]string, 0, 1)
	for _, block := range metaBlocks(body) {
		for _, span := range spanInnerHTML(block) {
			text := visibleText(span)
			if !strings.HasPrefix(text, "Джерело:") {
				continue
			}
			if !strings.HasPrefix(text, attributionPrefix) {
				return incompatible("odesa page has malformed operator attribution")
			}
			source := strings.TrimSpace(strings.TrimPrefix(text, attributionPrefix))
			if source == "" {
				return incompatible("odesa page has malformed operator attribution")
			}
			sources = append(sources, source)
		}
	}
	if len(sources) == 0 {
		return incompatible("odesa page has no operator attribution")
	}
	if len(sources) > 1 {
		return incompatible("odesa page has ambiguous operator attribution")
	}
	if sources[0] != operatorName {
		return incompatible("odesa page operator attribution does not match")
	}
	return nil
}

var spanPattern = regexp.MustCompile(`(?is)<span(?:\s[^>]*)?>(.*?)</span\s*>`)

// metaBlocks returns the inner HTML of every <p class="meta"> element. The
// input is already non-hidden visible body markup.
func metaBlocks(body string) []string {
	blocks := make([]string, 0, 1)
	for _, match := range paragraphPattern.FindAllStringSubmatch(body, -1) {
		full := match[0]
		openEnd := strings.Index(full, ">")
		if openEnd < 0 {
			continue
		}
		if !hasClassToken(full[:openEnd+1], "meta") {
			continue
		}
		blocks = append(blocks, match[1])
	}
	return blocks
}

func spanInnerHTML(fragment string) []string {
	spans := make([]string, 0, 2)
	for _, match := range spanPattern.FindAllStringSubmatch(fragment, -1) {
		spans = append(spans, match[1])
	}
	return spans
}

func classifyEmergency(text string, publication *Publication) error {
	if publication.Page == PageDnipro {
		// Only visible body content can be advisory statements. Metadata,
		// scripts, comments and attribute values are not source evidence.
		lower := strings.ToLower(text)
		start, end := strings.Index(lower, "<body"), strings.LastIndex(lower, "</body>")
		if start < 0 || end <= start {
			return incompatible("dnem page has no body")
		}
		text = nonContentPattern.ReplaceAllString(text[start:end], "")
		// Hidden containers are not evidence and are removed before advisory
		// classification so a hidden ancestor cannot supply a visible note.
		text = removeHiddenDescendants(text)
		remaining, err := classifyWarningBlocks(text, publication)
		if err != nil {
			return err
		}
		text = remaining
		for _, match := range paragraphPattern.FindAllStringSubmatch(text, -1) {
			sentence := visibleText(match[1])
			if sentence == suspensionStatement {
				publication.Suspended = true
				publication.SuspensionReason = suspensionStatement
				text = strings.Replace(text, match[0], "", 1)
				continue
			}
			if isApprovedAdvisory(sentence) {
				publication.ApplicabilityUnknown = true
				text = strings.Replace(text, match[0], "", 1)
			}
		}
		residual := strings.ToLower(visibleText(text))
		for _, phrase := range approvedAdvisoryStatements {
			if strings.Contains(residual, strings.ToLower(phrase)) {
				return incompatible("unclassified dnem advisory wording")
			}
		}
		for _, token := range []string{"аварійні відключення", "гав", "не діє", "не оголошувало відключень", "графік на сьогодні не опубліковано"} {
			if strings.Contains(residual, token) {
				return incompatible("unrecognized emergency wording")
			}
		}
		if publication.EmergencyCancelled && (publication.ApplicabilityUnknown || publication.Suspended) {
			return incompatible("dnem cancellation conflicts with an applicability warning")
		}
	}
	if strings.Contains(text, suspensionStatement) {
		if publication.EmergencyCancelled {
			return incompatible("dnem cancellation conflicts with a suspension statement")
		}
		publication.Suspended = true
		publication.SuspensionReason = suspensionStatement
		return nil
	}
	if strings.Contains(text, "не оголошувало відключень") ||
		strings.Contains(text, "Графік на сьогодні не опубліковано") {
		return incompatible("unclassifiable no-outage wording")
	}
	if strings.Contains(text, "Аварійні відключення") || strings.Contains(text, "ГАВ") || strings.Contains(text, "не діє") {
		return incompatible("unrecognized emergency wording")
	}
	return nil
}

// noteBlock is one visible <div class="note …"> region of the body.
type noteBlock struct {
	start, end               int // whole block including tags
	contentStart, contentEnd int
	hidden                   bool
	bad                      bool // note-bad applicability warning
	wait                     bool // note-wait emergency cancellation notice
}

// classifyWarningBlocks treats every visible div.note block as an advisory
// container. A block is evidence only when it carries one of the approved
// advisory statements as a whole sentence; the observed compound block also
// contains "Аварійні відключення", which is recognized only because the whole
// block is removed from the residual emergency scan. Any other note block is
// unclassified and rejects the payload.
func classifyWarningBlocks(text string, publication *Publication) (string, error) {
	blocks, err := noteBlocks(text)
	if err != nil {
		return "", err
	}
	cancellationTimes := make(map[string]bool, 1)
	// Remove from the end so earlier offsets stay valid.
	for index := len(blocks) - 1; index >= 0; index-- {
		block := blocks[index]
		if block.hidden {
			// Hidden markup is never visible advisory evidence.
			text = text[:block.start] + text[block.end:]
			continue
		}
		visible := removeHiddenDescendants(text[block.contentStart:block.contentEnd])
		switch {
		case block.bad && block.wait:
			// One block cannot be both an applicability warning and a
			// cancellation notice.
			return "", incompatible("ambiguous dnem note block")
		case block.bad:
			if strings.Contains(visibleText(visible), cancellationSentencePrefix) {
				return "", incompatible("dnem cancellation conflicts with an applicability warning")
			}
			approved := false
			contexts := 0
			for _, sentence := range advisorySentences(visible) {
				if isApprovedAdvisory(sentence) {
					approved = true
					continue
				}
				if !benignCompoundSentence(sentence) {
					return "", incompatible("unclassified dnem advisory wording in a note block")
				}
				if strings.Contains(sentence, "Аварійні відключення") {
					contexts++
				}
			}
			if contexts > 1 {
				return "", incompatible("duplicate dnem emergency context in a note block")
			}
			if !approved {
				return "", incompatible("unclassified dnem advisory wording in a note block")
			}
			publication.ApplicabilityUnknown = true
			text = text[:block.start] + text[block.end:]
		case block.wait:
			times, err := classifyCancellation(visible)
			if err != nil {
				return "", err
			}
			if len(times) == 0 {
				// Not a cancellation notice: leave the block to the existing
				// paragraph and residual emergency checks.
				continue
			}
			for _, clock := range times {
				cancellationTimes[clock] = true
			}
			publication.EmergencyCancelled = true
			text = text[:block.start] + text[block.end:]
		}
	}
	if len(cancellationTimes) > 1 {
		return "", incompatible("multiple cancellation times on one page")
	}
	return text, nil
}

// cancellationSentencePattern is the exact affirmative emergency-cancellation
// sentence published inside a visible div.note.wait block. The clock is
// validated separately because a cancellation is not a schedule window and
// may fall on any minute.
var cancellationSentencePattern = regexp.MustCompile(`^Аварійні відключення скасовано о ([0-9]{2}):([0-9]{2})$`)

const cancellationSentencePrefix = "Аварійні відключення скасовано"

// classifyCancellation recognizes the exact cancellation sentence inside one
// visible note-wait block. It returns the observed clocks, or nil when the
// block carries no cancellation wording. Malformed, negated, embedded, or
// conflicting content rejects the payload rather than clearing an emergency.
func classifyCancellation(fragment string) ([]string, error) {
	sentences := advisorySentences(fragment)
	clocks := make([]string, 0, 1)
	for _, sentence := range sentences {
		match := cancellationSentencePattern.FindStringSubmatch(sentence)
		if match == nil {
			continue
		}
		hour, _ := strconv.Atoi(match[1])
		minute, _ := strconv.Atoi(match[2])
		if hour > 23 || minute > 59 {
			return nil, incompatible("invalid cancellation time %s:%s", match[1], match[2])
		}
		clocks = append(clocks, match[1]+":"+match[2])
	}
	if len(clocks) == 0 {
		for _, sentence := range sentences {
			if strings.HasPrefix(sentence, cancellationSentencePrefix) {
				return nil, incompatible("malformed cancellation sentence %q", sentence)
			}
		}
		return nil, nil
	}
	for _, sentence := range sentences {
		if cancellationSentencePattern.MatchString(sentence) {
			continue
		}
		if isApprovedAdvisory(sentence) || containsApprovedAdvisory(sentence) {
			return nil, incompatible("dnem cancellation conflicts with an advisory statement")
		}
		if hasEmergencyWording(sentence) {
			return nil, incompatible("unrecognized emergency wording in a note block")
		}
	}
	return clocks, nil
}

func containsApprovedAdvisory(sentence string) bool {
	for _, phrase := range approvedAdvisoryStatements {
		if strings.Contains(sentence, phrase) {
			return true
		}
	}
	return false
}

func hasEmergencyWording(sentence string) bool {
	lower := strings.ToLower(sentence)
	for _, term := range emergencyVocabulary {
		if strings.Contains(lower, strings.ToLower(term)) {
			return true
		}
	}
	return false
}

func noteBlocks(text string) ([]noteBlock, error) {
	blocks := make([]noteBlock, 0, 1)
	for offset := 0; offset < len(text); {
		loc := divOpenPattern.FindStringIndex(text[offset:])
		if loc == nil {
			break
		}
		open := offset + loc[0]
		openEnd := tagEndAt(text, open)
		if openEnd <= open {
			break
		}
		tag := text[open:openEnd]
		bad := hasClassToken(tag, "bad")
		wait := hasClassToken(tag, "wait")
		if !hasClassToken(tag, "note") || (!bad && !wait) {
			offset = openEnd
			continue
		}
		closeStart, blockEnd, ok := matchingDivClose(text, openEnd)
		if !ok {
			return nil, incompatible("unterminated dnem note block")
		}
		blocks = append(blocks, noteBlock{
			start: open, end: blockEnd, contentStart: openEnd, contentEnd: closeStart,
			hidden: tagHidden(tag),
			bad:    bad,
			wait:   wait,
		})
		offset = blockEnd
	}
	return blocks, nil
}

// matchingDivClose returns the span of the </div> that closes the div opened
// before afterOpen, honouring nested divs.
func matchingDivClose(text string, afterOpen int) (start, end int, ok bool) {
	depth := 1
	for position := afterOpen; position < len(text); {
		open := divOpenPattern.FindStringIndex(text[position:])
		close := divClosePattern.FindStringIndex(text[position:])
		if close == nil {
			return 0, 0, false
		}
		if open != nil && open[0] < close[0] {
			depth++
			position += open[1]
			continue
		}
		depth--
		if depth == 0 {
			return position + close[0], position + close[1], true
		}
		position += close[1]
	}
	return 0, 0, false
}

func hasClassToken(tag, token string) bool {
	classes, ok := attributeValueFlexible(tag, "class")
	if !ok {
		return false
	}
	for _, candidate := range strings.Fields(classes) {
		if candidate == token {
			return true
		}
	}
	return false
}

// attributeValueFlexible reads one attribute value from the tag, parsing
// actual attribute boundaries so text inside another quoted value cannot be
// mistaken for an attribute.
func attributeValueFlexible(tag, name string) (string, bool) {
	attrs := parseTagAttributes(tag)
	value, ok := attrs[strings.ToLower(name)]
	return value, ok
}

// parseTagAttributes tokenizes the attributes of one start tag. It supports
// bare names, double-quoted, single-quoted and unquoted values.
func parseTagAttributes(tag string) map[string]string {
	attrs := make(map[string]string)
	body := strings.TrimSpace(tag)
	if strings.HasPrefix(body, "<") {
		body = body[1:]
	}
	if index := strings.IndexAny(body, " \t\r\n/>"); index >= 0 {
		body = body[index:]
	} else {
		return attrs
	}
	position := 0
	for position < len(body) {
		for position < len(body) && (body[position] == ' ' || body[position] == '\t' || body[position] == '\r' || body[position] == '\n') {
			position++
		}
		if position >= len(body) || body[position] == '>' || body[position] == '/' {
			break
		}
		nameStart := position
		for position < len(body) && body[position] != '=' && body[position] != ' ' && body[position] != '\t' && body[position] != '\r' && body[position] != '\n' && body[position] != '>' && body[position] != '/' {
			position++
		}
		attrName := strings.ToLower(body[nameStart:position])
		for position < len(body) && (body[position] == ' ' || body[position] == '\t' || body[position] == '\r' || body[position] == '\n') {
			position++
		}
		value := ""
		if position < len(body) && body[position] == '=' {
			position++
			for position < len(body) && (body[position] == ' ' || body[position] == '\t' || body[position] == '\r' || body[position] == '\n') {
				position++
			}
			if position < len(body) && (body[position] == '"' || body[position] == '\'') {
				quote := body[position]
				position++
				valueStart := position
				for position < len(body) && body[position] != quote {
					position++
				}
				value = body[valueStart:position]
				if position < len(body) {
					position++
				}
			} else {
				valueStart := position
				for position < len(body) && body[position] != ' ' && body[position] != '\t' && body[position] != '\r' && body[position] != '\n' && body[position] != '>' {
					position++
				}
				value = body[valueStart:position]
			}
		}
		if attrName != "" {
			attrs[attrName] = html.UnescapeString(value)
		}
	}
	return attrs
}

// tagHidden reports whether an element's start tag marks it as hidden.
func tagHidden(tag string) bool {
	attrs := parseTagAttributes(tag)
	if _, ok := attrs["hidden"]; ok {
		return true
	}
	if value, ok := attrs["aria-hidden"]; ok && strings.EqualFold(strings.TrimSpace(value), "true") {
		return true
	}
	if value, ok := attrs["style"]; ok {
		style := strings.Join(strings.Fields(strings.ToLower(value)), "")
		if strings.Contains(style, "display:none") || strings.Contains(style, "visibility:hidden") {
			return true
		}
	}
	if value, ok := attrs["class"]; ok {
		for _, candidate := range strings.Fields(value) {
			if candidate == "hidden" {
				return true
			}
		}
	}
	return false
}

// emergencyVocabulary lists the wording forms that must never be accepted as
// incidental text inside a recognized advisory block.
var emergencyVocabulary = []string{
	"Аварійні відключення",
	"ГАВ",
	"не діє",
	"не оголошувало відключень",
	"Графік на сьогодні не опубліковано",
	"екстрен",
}

// benignCompoundSentence reports whether a non-approved sentence inside a
// recognized compound advisory block is the verified emergency context or
// benign explanatory text. Only the observed "Аварійні відключення …" context
// is allowed once; every other emergency form stays fail-closed.
func benignCompoundSentence(sentence string) bool {
	for _, phrase := range approvedAdvisoryStatements {
		if strings.Contains(sentence, phrase) {
			return false
		}
	}
	lower := strings.ToLower(sentence)
	emergency := false
	for _, term := range emergencyVocabulary {
		if strings.Contains(lower, strings.ToLower(term)) {
			emergency = true
			break
		}
	}
	if !emergency {
		return true
	}
	if !strings.HasPrefix(sentence, "Аварійні відключення") ||
		strings.Count(sentence, "Аварійні відключення") != 1 {
		return false
	}
	for _, term := range emergencyVocabulary[1:] {
		if strings.Contains(lower, strings.ToLower(term)) {
			return false
		}
	}
	return true
}

var hiddenVoidElements = map[string]bool{
	"area": true, "base": true, "br": true, "col": true, "embed": true,
	"hr": true, "img": true, "input": true, "link": true, "meta": true,
	"param": true, "source": true, "track": true, "wbr": true,
}

type hiddenFrame struct {
	name   string
	start  int
	hidden bool
}

// tagEndAt returns the offset just past the '>' closing the tag that starts at
// start, ignoring '>' inside quoted attribute values.
func tagEndAt(text string, start int) int {
	var quote byte
	for index := start + 1; index < len(text); index++ {
		switch {
		case quote != 0:
			if text[index] == quote {
				quote = 0
			}
		case text[index] == '"' || text[index] == '\'':
			quote = text[index]
		case text[index] == '>':
			return index + 1
		}
	}
	return -1
}

// findTags returns the spans of tags, ignoring '>' inside quoted attribute
// values.
func findTags(text string) [][2]int {
	ranges := make([][2]int, 0, 32)
	for index := 0; index < len(text); index++ {
		if text[index] != '<' {
			continue
		}
		var quote byte
		end := index + 1
		for ; end < len(text); end++ {
			switch {
			case quote != 0:
				if text[end] == quote {
					quote = 0
				}
			case text[end] == '"' || text[end] == '\'':
				quote = text[end]
			case text[end] == '>':
				goto found
			}
		}
	found:
		if end < len(text) {
			ranges = append(ranges, [2]int{index, end + 1})
			index = end
		}
	}
	return ranges
}

// removeHiddenDescendants removes every element carrying a hidden marker,
// regardless of tag name, together with its content. A hidden ancestor cannot
// supply visible advisory evidence.
func removeHiddenDescendants(fragment string) string {
	merged := hiddenDescendantRanges(fragment)
	for index := len(merged) - 1; index >= 0; index-- {
		fragment = fragment[:merged[index][0]] + fragment[merged[index][1]:]
	}
	return fragment
}

// hiddenDescendantRanges returns the merged byte ranges of every element
// carrying a hidden marker together with its content.
func hiddenDescendantRanges(fragment string) [][2]int {
	namePattern := regexp.MustCompile(`(?is)^<\s*/?\s*([a-zA-Z][a-zA-Z0-9:-]*)`)
	stack := make([]hiddenFrame, 0, 16)
	ranges := make([][2]int, 0, 2)
	for _, loc := range findTags(fragment) {
		tag := fragment[loc[0]:loc[1]]
		match := namePattern.FindStringSubmatch(tag)
		if match == nil {
			continue
		}
		name := strings.ToLower(match[1])
		closing := strings.HasPrefix(strings.TrimSpace(strings.TrimPrefix(tag, "<")), "/")
		if closing {
			for index := len(stack) - 1; index >= 0; index-- {
				if stack[index].name != name {
					continue
				}
				if stack[index].hidden {
					ranges = append(ranges, [2]int{stack[index].start, loc[1]})
				}
				stack = stack[:index]
				break
			}
			continue
		}
		if hiddenVoidElements[name] || strings.HasSuffix(strings.TrimSpace(tag), "/>") {
			continue
		}
		stack = append(stack, hiddenFrame{name: name, start: loc[0], hidden: tagHidden(tag)})
	}
	for _, frame := range stack {
		if frame.hidden {
			ranges = append(ranges, [2]int{frame.start, len(fragment)})
		}
	}
	if len(ranges) == 0 {
		return nil
	}
	sort.Slice(ranges, func(i, j int) bool { return ranges[i][0] < ranges[j][0] })
	merged := ranges[:0]
	for _, current := range ranges {
		if len(merged) == 0 || current[0] > merged[len(merged)-1][1] {
			merged = append(merged, current)
			continue
		}
		if current[1] > merged[len(merged)-1][1] {
			merged[len(merged)-1][1] = current[1]
		}
	}
	return merged
}

// containsHiddenNoOutagesMarker reports whether a hidden element or hidden
// ancestor contains the explicit no-outage marker. Hidden markup is never
// evidence and is rejected rather than treated as an unknown day.
func containsHiddenNoOutagesMarker(fragment string) bool {
	for _, span := range hiddenDescendantRanges(fragment) {
		if strings.Contains(visibleText(fragment[span[0]:span[1]]), noScheduledOutagesMarker) {
			return true
		}
	}
	return false
}

// advisorySentences splits one advisory container into visible sentences.
// Block-level element edges and sentence terminators separate them, so an
// approved statement must still fill a whole sentence; negated or embedded
// occurrences never become a match.
func advisorySentences(fragment string) []string {
	marked := blockBoundaryPattern.ReplaceAllString(fragment, " . ")
	text := html.UnescapeString(tagPattern.ReplaceAllString(marked, " "))
	sentences := make([]string, 0, 2)
	for _, part := range advisorySentencePattern.Split(text, -1) {
		if sentence := strings.Join(strings.Fields(part), " "); sentence != "" {
			sentences = append(sentences, sentence)
		}
	}
	return sentences
}

func visibleText(fragment string) string {
	return strings.Join(strings.Fields(html.UnescapeString(tagPattern.ReplaceAllString(fragment, " "))), " ")
}

func isApprovedAdvisory(sentence string) bool {
	for _, approved := range approvedAdvisoryStatements {
		if sentence == approved {
			return true
		}
	}
	return false
}

// canonicalDNEMQueueTags identifies every visible queue element using parsed
// attributes, then presents its exact decoded identifier to the shared parser.
func canonicalDNEMQueueTags(text string) (string, error) {
	for _, span := range reverseTagSpans(findTags(text)) {
		tag := text[span[0]:span[1]]
		lower := strings.ToLower(tag)
		if !strings.HasPrefix(lower, "<li") || len(lower) < 4 || !strings.ContainsAny(lower[3:4], " \t\r\n>") || !hasClassToken(tag, "qc") {
			continue
		}
		id, ok := attributeValueFlexible(tag, "data-q")
		if !ok || len(id) > 32 || !dnemQueuePattern.MatchString(id) {
			return "", incompatible("invalid dnem queue identifier")
		}
		text = text[:span[0]] + `<li class="qc" data-q="` + id + `">` + text[span[1]:]
	}
	return text, nil
}

func reverseTagSpans(spans [][2]int) [][2]int {
	for left, right := 0, len(spans)-1; left < right; left, right = left+1, right-1 {
		spans[left], spans[right] = spans[right], spans[left]
	}
	return spans
}

func parseQueues(text string, fetchedAt time.Time) ([]QueueDays, error) {
	queues := make([]QueueDays, 0, 12)
	seen := make(map[string]bool, 12)
	remaining := text
	for {
		loc := queuePattern.FindStringIndex(remaining)
		if loc == nil {
			break
		}
		start := loc[0]
		tagEnd := strings.Index(remaining[start:], ">")
		if tagEnd < 0 {
			return nil, incompatible("unterminated queue element")
		}
		tag := remaining[start : start+tagEnd+1]
		external, ok := attributeValue(tag, "data-q")
		if !ok {
			return nil, incompatible("queue element without data-q")
		}
		if seen[external] {
			return nil, incompatible("duplicate queue %q", external)
		}
		seen[external] = true

		after := remaining[start+tagEnd+1:]
		var end int
		switch next := queuePattern.FindStringIndex(after); {
		case next != nil:
			end = next[0]
		default:
			if listEnd := strings.Index(after, "</ul>"); listEnd >= 0 {
				end = listEnd
			} else {
				end = len(after)
			}
		}
		block := after[:end]
		days, err := parseDays(block, fetchedAt)
		if err != nil {
			return nil, fmt.Errorf("queue %q: %w", external, err)
		}
		queues = append(queues, QueueDays{External: external, Days: days})
		remaining = after[end:]
	}
	return queues, nil
}

func parseDays(block string, fetchedAt time.Time) ([]Day, error) {
	const dayStart = `<div class="day">`
	days := make([]Day, 0, 2)
	labels := make(map[string]bool, 2)
	remaining := block
	for {
		start := strings.Index(remaining, dayStart)
		if start < 0 {
			break
		}
		after := remaining[start+len(dayStart):]
		end := strings.Index(after, dayStart)
		if end < 0 {
			if queueEnd := strings.Index(after, "</li>"); queueEnd >= 0 {
				end = queueEnd
			} else {
				end = len(after)
			}
		}
		day, err := parseDay(after[:end], fetchedAt)
		if err != nil {
			return nil, err
		}
		if labels[day.Label] {
			return nil, incompatible("duplicate day block %s", day.Label)
		}
		labels[day.Label] = true
		days = append(days, day)
		remaining = after[end:]
	}
	if len(days) == 0 {
		return nil, incompatible("queue has no day blocks")
	}
	return days, nil
}

func parseDay(fragment string, fetchedAt time.Time) (Day, error) {
	headingMatch := headingPattern.FindStringSubmatch(fragment)
	if headingMatch == nil {
		return Day{}, incompatible("day block has no heading")
	}
	label, relative, dated, err := resolveHeading(fetchedAt, strings.TrimSpace(headingMatch[1]))
	if err != nil {
		return Day{}, err
	}
	day := Day{Label: label, Relative: relative, Dated: dated}

	waitMatch := waitPattern.FindStringSubmatch(fragment)
	timesMatches := timesPattern.FindAllStringSubmatch(fragment, -1)
	if len(timesMatches) > 1 {
		return Day{}, incompatible("multiple times blocks in one day")
	}
	var timesMatch []string
	if len(timesMatches) == 1 {
		timesMatch = timesMatches[0]
	}
	switch {
	case waitMatch != nil:
		if strings.TrimSpace(waitMatch[1]) != "Графік ще не опублікований" {
			return Day{}, incompatible("unrecognized unpublished marker %q", strings.TrimSpace(waitMatch[1]))
		}
		if timesMatch != nil {
			return Day{}, incompatible("unpublished day carries windows")
		}
		day.State = DayUnpublished
		return day, nil
	case timesMatch != nil:
		definite, possible, noOutages, err := parseWindows(timesMatch[1])
		if err != nil {
			return Day{}, err
		}
		day.Definite = definite
		day.Possible = possible
		switch {
		case noOutages:
			day.State = DayNoScheduledOutages
		case len(definite)+len(possible) == 0:
			day.State = DayUnknown
		default:
			day.State = DayScheduled
		}
		return day, nil
	default:
		return Day{}, incompatible("day block has no recognized marker")
	}
}

func parseWindows(content string) ([]Window, []Window, bool, error) {
	trimmed := strings.TrimSpace(content)
	if trimmed == noScheduledOutagesMarker {
		return nil, nil, true, nil
	}
	if strings.Contains(content, noScheduledOutagesMarker) {
		possible, err := parsePossibleOnlyNoOutages(content)
		if err != nil {
			return nil, nil, false, err
		}
		return nil, possible, false, nil
	}
	definiteText := content
	possibleText := ""
	if index := strings.Index(content, "<em>"); index >= 0 {
		definiteText = content[:index]
		possibleText = content[index:]
	}
	definite, err := windowsIn(definiteText)
	if err != nil {
		return nil, nil, false, err
	}
	possible, err := windowsIn(possibleText)
	if err != nil {
		return nil, nil, false, err
	}
	return definite, possible, false, nil
}

// possibleOnlyNoOutagesPattern is the exact verified no-outage marker with
// possible windows carried by the standard em/span schema.
var possibleOnlyNoOutagesPattern = regexp.MustCompile(`^` + regexp.QuoteMeta(noScheduledOutagesMarker) + ` · <em>можливо (<span>[0-9]{2}:[0-9]{2}[–-][0-9]{2}:[0-9]{2}</span>(?:, <span>[0-9]{2}:[0-9]{2}[–-][0-9]{2}:[0-9]{2}</span>)*)</em>$`)

// parsePossibleOnlyNoOutages accepts only the verified no-outage marker with
// possible windows carried by the standard em/span schema and delegates clock
// validation to windowsIn.
func parsePossibleOnlyNoOutages(content string) ([]Window, error) {
	match := possibleOnlyNoOutagesPattern.FindStringSubmatch(strings.TrimSpace(content))
	if match == nil {
		return nil, incompatible("malformed no-outage possible windows")
	}
	return windowsIn(match[1])
}

func windowsIn(text string) ([]Window, error) {
	stripped := tagPattern.ReplaceAllString(text, " ")
	stripped = strings.ReplaceAll(stripped, "&nbsp;", " ")
	if strings.Contains(stripped, "можливо") {
		stripped = strings.ReplaceAll(stripped, "можливо", " ")
	}
	windows := make([]Window, 0, 4)
	for _, match := range windowPattern.FindAllStringSubmatch(stripped, -1) {
		start, err := parseClock(match[1], match[2])
		if err != nil {
			return nil, err
		}
		end, err := parseClock(match[3], match[4])
		if err != nil {
			return nil, err
		}
		if start >= 24*60 {
			return nil, incompatible("window start %s:%s is outside its day", match[1], match[2])
		}
		if end > 24*60 || end <= start {
			return nil, incompatible("window %s:%s-%s:%s does not advance within its day", match[1], match[2], match[3], match[4])
		}
		windows = append(windows, Window{StartMinutes: start, EndMinutes: end})
	}
	residual := windowPattern.ReplaceAllString(stripped, " ")
	residual = strings.NewReplacer("Без світла:", " ", ",", " ", "·", " ").Replace(residual)
	if residual = strings.TrimSpace(residual); residual != "" {
		// Any leftover text is a qualifier the parser does not understand
		// (for example a cancellation marker). Ignoring it would silently
		// present a withdrawn window, so the payload is rejected instead.
		return nil, incompatible("unrecognized window text %q", residual)
	}
	return windows, nil
}

func parseClock(hour, minute string) (int, error) {
	hours, err := strconv.Atoi(hour)
	if err != nil {
		return 0, incompatible("invalid window hour %q", hour)
	}
	minutes, err := strconv.Atoi(minute)
	if err != nil {
		return 0, incompatible("invalid window minute %q", minute)
	}
	if minutes > 59 {
		return 0, incompatible("invalid window minute %s:%s", hour, minute)
	}
	if hours == 24 && minutes != 0 {
		return 0, incompatible("invalid terminal time %s:%s", hour, minute)
	}
	total := hours*60 + minutes
	if total%30 != 0 {
		return 0, incompatible("window time %s:%s is not on a half hour", hour, minute)
	}
	return total, nil
}

func resolveHeading(fetchedAt time.Time, heading string) (string, string, string, error) {
	anchor := fetchedAt.In(kyivLocation)
	anchorDate := time.Date(anchor.Year(), anchor.Month(), anchor.Day(), 0, 0, 0, 0, time.UTC)
	anchorLabel := anchorDate.Format("2006-01-02")

	relative := ""
	base := time.Time{}
	switch {
	case strings.Contains(heading, "Сьогодні"):
		relative = "today"
		base = anchorDate
	case strings.Contains(heading, "Завтра"):
		relative = "tomorrow"
		base = anchorDate.AddDate(0, 0, 1)
	case strings.Contains(heading, "Вчора"):
		return "", "", "", incompatible("unsupported relative day label %q", heading)
	}

	dated := ""
	datedDate := time.Time{}
	if match := datedPattern.FindStringSubmatch(heading); match != nil {
		day, err := strconv.Atoi(match[1])
		if err != nil {
			return "", "", "", incompatible("invalid day label %q", heading)
		}
		month, ok := monthNumber(match[2])
		if !ok {
			return "", "", "", incompatible("unrecognized month in %q", heading)
		}
		dated = strings.TrimSpace(match[0])
		resolved, err := resolveYear(anchorDate, day, month)
		if err != nil {
			return "", "", "", err
		}
		datedDate = resolved
	}

	switch {
	case relative != "" && dated != "":
		if !base.Equal(datedDate) {
			return "", "", "", incompatible("relative and dated labels disagree in %q", heading)
		}
	case relative != "":
		// base already derived from the anchor.
	case dated != "":
		base = datedDate
	default:
		return "", "", "", incompatible("heading %q is neither relative nor dated", heading)
	}

	label := base.Format("2006-01-02")
	if label != anchorLabel {
		delta := base.Sub(anchorDate)
		if delta < -24*time.Hour || delta > 24*time.Hour {
			return "", "", "", incompatible("heading %q is outside the anchor tolerance", heading)
		}
	}
	return label, relative, dated, nil
}

func resolveYear(anchorDate time.Time, day, month int) (time.Time, error) {
	// Time.Date normalizes an impossible day (for example 31 November) into
	// the following month, so reject a normalized month mismatch explicitly.
	for offset := -1; offset <= 1; offset++ {
		candidate := time.Date(anchorDate.Year()+offset, time.Month(month), day, 0, 0, 0, 0, time.UTC)
		if candidate.Month() != time.Month(month) || candidate.Day() != day {
			continue
		}
		delta := candidate.Sub(anchorDate)
		if delta >= -24*time.Hour && delta <= 24*time.Hour {
			return candidate, nil
		}
	}
	return time.Time{}, incompatible("day-month label has no anchor-compatible year")
}

func monthNumber(name string) (int, bool) {
	months := map[string]int{
		"січня": 1, "лютого": 2, "березня": 3, "квітня": 4, "травня": 5, "червня": 6,
		"липня": 7, "серпня": 8, "вересня": 9, "жовтня": 10, "листопада": 11, "грудня": 12,
	}
	value, ok := months[strings.ToLower(name)]
	return value, ok
}

func attributeValue(tag, name string) (string, bool) {
	prefix := name + `="`
	index := strings.Index(tag, prefix)
	if index < 0 {
		return "", false
	}
	rest := tag[index+len(prefix):]
	end := strings.Index(rest, `"`)
	if end < 0 {
		return "", false
	}
	return rest[:end], true
}

func incompatible(format string, args ...any) error {
	return fmt.Errorf("%w: %s", apperr.ErrPayloadIncompatible, fmt.Sprintf(format, args...))
}

func contains(text, sub string) bool { return strings.Contains(text, sub) }

func mustLoadKyivLocation() *time.Location {
	location, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		panic("energy-mk: load Europe/Kyiv: " + err.Error())
	}
	return location
}

// model import guard used by the package-level contract tests.
var _ = model.StateScheduled
