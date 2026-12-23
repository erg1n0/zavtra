// Package svitlo contains an isolated, offline-only parser for synthetic
// Svitlo regional schedule fixtures. It has no transport, registry, storage,
// health, or delivery integration and must not be used as a live source.
package svitlo

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"
	_ "time/tzdata" // keep Europe/Kyiv rules available in a minimal runtime image
	"unicode/utf8"

	"energy-mk/internal/apperr"
)

const (
	// MaxBodyBytes bounds the accepted fixture document.
	MaxBodyBytes = 2 << 20
	// MaxCardsPerOperator bounds one operator's queue cards.
	MaxCardsPerOperator = 256
	// MaxDaysPerCard bounds the days carried by one queue card.
	MaxDaysPerCard = 2
	// MaxCellsPerDay bounds the explicit cells covering one day.
	MaxCellsPerDay = 288
)

var errIncompatible = apperr.ErrPayloadIncompatible

// CellKind is the semantic meaning of one normalized schedule cell.
type CellKind string

const (
	KindDefinite CellKind = "definite"
	KindPossible CellKind = "possible"
	KindUnknown  CellKind = "unknown"
	KindOn       CellKind = "on"
)

// Binding declares the exact, fixture-only identity of one operator.
type Binding struct {
	Region      string
	Operator    string
	RegionLabel string
	CardSuffix  string
	Queues      []string
}

// Options carries the trusted capture anchors and explicit operator bindings.
type Options struct {
	Bindings     []Binding
	CaptureDay   string
	CaptureStart time.Time
	CaptureEnd   time.Time
}

// Cell is a normalized maximal run of one semantic kind in [StartMinute, EndMinute).
type Cell struct {
	Kind        CellKind
	StartMinute int
	EndMinute   int
}

// DayState classifies a fully specified coverage partition.
type DayState string

const (
	DayStateScheduled DayState = "scheduled"
	DayStateUnknown   DayState = "unknown"
)

// Day is one normalized Kyiv calendar day of one queue. DateLabel is a concrete
// Europe/Kyiv calendar date (YYYY-MM-DD). Cells and Coverage are the same
// ordered complete partition of local [00:00, 24:00) into explicit atoms.
type Day struct {
	DateLabel string
	Tentative bool
	State     DayState
	Cells     []Cell
	Coverage  []Cell
}

// Queue is one normalized queue schedule.
type Queue struct {
	Queue      string
	ExternalID string
	Days       []Day
}

// OperatorSchedule is one resolved operator scope.
type OperatorSchedule struct {
	Region        string
	Operator      string
	Queues        []Queue
	MissingQueues []string
	UnmappedCards int
	Hash          string
}

// Result is the complete parsed fixture. Any invalid input rejects the whole
// result; no partial operator or queue is returned.
type Result struct {
	Region    string
	Operators []OperatorSchedule
}

// Parse parses one bounded synthetic Svitlo fixture. It performs no I/O.
func Parse(body []byte, opts Options) (*Result, error) {
	location, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		return nil, rejectf("kyiv timezone unavailable")
	}
	if len(body) == 0 {
		return nil, rejectf("empty document")
	}
	if len(body) > MaxBodyBytes {
		return nil, rejectf("document exceeds byte bound")
	}
	if !isValidUTF8(body) {
		return nil, rejectf("document is not valid utf-8")
	}
	if containsNUL(body) {
		return nil, rejectf("document contains NUL")
	}

	bindings, err := validateBindings(opts.Bindings)
	if err != nil {
		return nil, err
	}
	captureDay, err := parseCaptureDay(opts.CaptureDay, location)
	if err != nil {
		return nil, err
	}
	if err := validateTimestamps(opts, captureDay, location); err != nil {
		return nil, err
	}

	root, err := parseHTMLDocument(body)
	if err != nil {
		return nil, err
	}

	collector := &collector{}
	if err := collector.walk(root, walkCtx{}); err != nil {
		return nil, err
	}

	if len(collector.regionHeadings) != 1 {
		return nil, rejectf("missing or duplicate region anchor")
	}
	regionHeading, err := visibleText(collector.regionHeadings[0])
	if err != nil {
		return nil, err
	}
	if regionHeading != bindings[0].RegionLabel {
		return nil, rejectf("region anchor contradicts binding")
	}
	if len(collector.captureDays) != 1 {
		return nil, rejectf("missing or duplicate capture day anchor")
	}
	if err := validateCaptureAnchor(collector.captureDays[0], opts.CaptureDay, captureDay, location); err != nil {
		return nil, err
	}

	resolved := make([]OperatorSchedule, len(bindings))
	bindingIndex := make(map[string]int, len(bindings))
	for i, binding := range bindings {
		resolved[i] = OperatorSchedule{Region: binding.Region, Operator: binding.Operator}
		bindingIndex[binding.CardSuffix] = i
	}

	queueByBinding := make([]map[string]Queue, len(bindings))
	for i := range queueByBinding {
		queueByBinding[i] = make(map[string]Queue)
	}
	cardCounts := make([]int, len(bindings))
	queueSet := make([]map[string]bool, len(bindings))
	for i, binding := range bindings {
		queueSet[i] = make(map[string]bool, len(binding.Queues))
		for _, queue := range binding.Queues {
			queueSet[i][queue] = true
		}
	}

	for _, rawCard := range collector.cards {
		if rawCard.heading == nil {
			return nil, rejectf("queue card has no heading")
		}
		keyText := rawCard.key
		headingText, err := visibleText(rawCard.heading)
		if err != nil {
			return nil, err
		}
		suffixText, err := extractCardIdentity(headingText, keyText)
		if err != nil {
			return nil, err
		}
		headerText, err := cardHeaderText(rawCard.node, rawCard.heading)
		if err != nil {
			return nil, err
		}
		if headerText != "" {
			if suffixText != "" {
				suffixText += " " + headerText
			} else {
				suffixText = headerText
			}
		}
		if suffixText == "" {
			return nil, rejectf("queue card heading lacks visible identity")
		}
		index, ok := bindingIndex[suffixText]
		if !ok {
			return nil, rejectf("queue card suffix has no operator binding")
		}
		if !queueSet[index][keyText] {
			return nil, rejectf("queue card key is not a configured identity")
		}
		cardCounts[index]++
		if cardCounts[index] > MaxCardsPerOperator {
			return nil, rejectf("operator card limit exceeded")
		}
		if _, duplicate := queueByBinding[index][keyText]; duplicate {
			return nil, rejectf("duplicate queue card for operator")
		}
		if len(rawCard.days) == 0 {
			return nil, rejectf("queue card has no day block")
		}

		days := make([]Day, 0, len(rawCard.days))
		seenDates := make(map[string]bool, len(rawCard.days))
		for _, rawDay := range rawCard.days {
			if rawDay.labelNode == nil {
				return nil, rejectf("day block has no label")
			}
			labelText, err := dayLabelText(rawDay.labelNode)
			if err != nil {
				return nil, err
			}
			dateLabel, tentative, err := resolveDayLabel(labelText, captureDay, location)
			if err != nil {
				return nil, err
			}
			if seenDates[dateLabel] {
				return nil, rejectf("duplicate day block for card")
			}
			seenDates[dateLabel] = true
			if len(rawDay.cells) == 0 {
				return nil, rejectf("day block has no cells")
			}
			cells, err := normalizeCells(rawDay.cells)
			if err != nil {
				return nil, err
			}
			days = append(days, newDay(dateLabel, tentative, cells))
		}
		sort.Slice(days, func(i, j int) bool { return days[i].DateLabel < days[j].DateLabel })
		queueByBinding[index][keyText] = Queue{Queue: keyText, ExternalID: keyText, Days: days}
	}

	for i, binding := range bindings {
		if len(queueByBinding[i]) != len(binding.Queues) {
			return nil, rejectf("configured queue is missing from operator cards")
		}
		for _, queueKey := range binding.Queues {
			if _, ok := queueByBinding[i][queueKey]; !ok {
				return nil, rejectf("configured queue is missing from operator cards")
			}
		}
		queues := make([]Queue, 0, len(binding.Queues))
		for _, queueKey := range binding.Queues {
			queues = append(queues, queueByBinding[i][queueKey])
		}
		sort.Slice(queues, func(a, b int) bool { return queues[a].Queue < queues[b].Queue })
		resolved[i].Queues = queues
		resolved[i].Hash = semanticHash(resolved[i])
	}

	return &Result{Region: bindings[0].Region, Operators: resolved}, nil
}

func rejectf(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{errIncompatible}, args...)...)
}

func isValidUTF8(body []byte) bool {
	return utf8.Valid(body)
}

func containsNUL(body []byte) bool {
	for _, b := range body {
		if b == 0 {
			return true
		}
	}
	return false
}

var safeIdentifierPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)

func validateBindings(input []Binding) ([]Binding, error) {
	if len(input) == 0 {
		return nil, rejectf("missing operator binding")
	}
	if len(input) > 64 {
		return nil, rejectf("too many operator bindings")
	}
	bindings := make([]Binding, len(input))
	operators := make(map[string]bool, len(input))
	suffixes := make(map[string]bool, len(input))
	for i, binding := range input {
		if !safeIdentifierPattern.MatchString(binding.Region) || !safeIdentifierPattern.MatchString(binding.Operator) {
			return nil, rejectf("invalid operator binding identifier")
		}
		if binding.RegionLabel == "" || strings.TrimSpace(binding.RegionLabel) != binding.RegionLabel || len(binding.RegionLabel) > 128 {
			return nil, rejectf("invalid region label binding")
		}
		if binding.CardSuffix == "" || strings.TrimSpace(binding.CardSuffix) != binding.CardSuffix || len(binding.CardSuffix) > 128 {
			return nil, rejectf("invalid card suffix binding")
		}
		if i > 0 && (binding.Region != bindings[0].Region || binding.RegionLabel != bindings[0].RegionLabel) {
			return nil, rejectf("contradictory region binding")
		}
		if operators[binding.Operator] || suffixes[binding.CardSuffix] {
			return nil, rejectf("duplicate or ambiguous operator binding")
		}
		operators[binding.Operator] = true
		suffixes[binding.CardSuffix] = true
		if len(binding.Queues) == 0 || len(binding.Queues) > MaxCardsPerOperator {
			return nil, rejectf("invalid configured queue count")
		}
		seen := make(map[string]bool, len(binding.Queues))
		queues := make([]string, len(binding.Queues))
		for j, queue := range binding.Queues {
			if queue == "" || strings.TrimSpace(queue) != queue || len(queue) > 64 || strings.ContainsAny(queue, " \t\r\n") {
				return nil, rejectf("invalid configured queue identity")
			}
			if seen[queue] {
				return nil, rejectf("duplicate configured queue identity")
			}
			seen[queue] = true
			queues[j] = queue
		}
		bindings[i] = binding
		bindings[i].Queues = queues
	}
	return bindings, nil
}

var captureDayPattern = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}$`)

func parseCaptureDay(value string, location *time.Location) (time.Time, error) {
	if !captureDayPattern.MatchString(value) {
		return time.Time{}, rejectf("invalid capture day")
	}
	day, err := time.ParseInLocation("2006-01-02", value, location)
	if err != nil || day.Format("2006-01-02") != value {
		return time.Time{}, rejectf("invalid capture day")
	}
	return day, nil
}

func validateTimestamps(opts Options, captureDay time.Time, location *time.Location) error {
	if opts.CaptureStart.IsZero() || opts.CaptureEnd.IsZero() {
		return rejectf("missing capture timestamp")
	}
	if opts.CaptureEnd.Before(opts.CaptureStart) {
		return rejectf("capture end precedes start")
	}
	start := opts.CaptureStart.In(location)
	end := opts.CaptureEnd.In(location)
	if !sameDay(start, captureDay) || !sameDay(end, captureDay) {
		return rejectf("capture timestamps do not match trusted Kyiv day")
	}
	if start.Year() != end.Year() || start.Month() != end.Month() || start.Day() != end.Day() {
		return rejectf("capture span crosses Kyiv midnight")
	}
	return nil
}

func sameDay(a, b time.Time) bool {
	ay, am, ad := a.Date()
	by, bm, bd := b.Date()
	return ay == by && am == bm && ad == bd
}

func validateCaptureAnchor(node *htmlNode, expected string, captureDay time.Time, location *time.Location) error {
	text, err := visibleText(node)
	if err != nil {
		return err
	}
	parsed, err := parseExplicitDate(text, location)
	if err != nil {
		return err
	}
	if parsed.Format("2006-01-02") != expected {
		return rejectf("capture day anchor contradicts trusted day")
	}
	if attr, ok := node.attr("datetime"); ok {
		attrTime, err := parseCaptureDay(strings.TrimSpace(attr), location)
		if err != nil {
			return err
		}
		if !sameDay(attrTime, captureDay) {
			return rejectf("capture day anchor attributes contradict")
		}
	}
	return nil
}

var explicitDatePattern = regexp.MustCompile(`^[0-9]{2}\.[0-9]{2}\.[0-9]{4}$`)

func parseExplicitDate(text string, location *time.Location) (time.Time, error) {
	if !explicitDatePattern.MatchString(text) {
		return time.Time{}, rejectf("invalid calendar date label")
	}
	parsed, err := time.ParseInLocation("02.01.2006", text, location)
	if err != nil || parsed.Format("02.01.2006") != text {
		return time.Time{}, rejectf("invalid calendar date label")
	}
	return parsed, nil
}

var relativeDayLabelPattern = regexp.MustCompile(`(?i)^(?:(Сьогодні|Завтра)(?:\s*[,·—–-]\s*([0-9]{2}\.[0-9]{2}\.[0-9]{4}))?|([0-9]{2}\.[0-9]{2}\.[0-9]{4}))$`)

func resolveDayLabel(text string, captureDay time.Time, location *time.Location) (string, bool, error) {
	matches := relativeDayLabelPattern.FindStringSubmatch(text)
	if matches == nil {
		return "", false, rejectf("unrecognized day label")
	}
	var resolved time.Time
	if matches[1] != "" {
		if strings.EqualFold(matches[1], "Сьогодні") {
			resolved = captureDay
		} else {
			resolved = captureDay.AddDate(0, 0, 1)
		}
		if matches[2] != "" {
			explicit, err := parseExplicitDate(matches[2], location)
			if err != nil {
				return "", false, err
			}
			if !sameDay(explicit, resolved) {
				return "", false, rejectf("contradictory relative and dated day labels")
			}
		}
	} else {
		explicit, err := parseExplicitDate(matches[3], location)
		if err != nil {
			return "", false, err
		}
		resolved = explicit
	}
	if !sameDay(resolved, captureDay) && !sameDay(resolved, captureDay.AddDate(0, 0, 1)) {
		return "", false, rejectf("day label outside trusted capture window")
	}
	dateLabel := resolved.Format("2006-01-02")
	return dateLabel, sameDay(resolved, captureDay.AddDate(0, 0, 1)), nil
}

// --- document tree collection ---

type rawCard struct {
	node    *htmlNode
	key     string
	heading *htmlNode
	days    []*rawDay
}

type rawDay struct {
	node      *htmlNode
	labelNode *htmlNode
	cells     []rawCell
}

type rawCell struct {
	node *htmlNode
	kind CellKind
}

type collector struct {
	cards          []*rawCard
	regionHeadings []*htmlNode
	captureDays    []*htmlNode
}

type walkCtx struct {
	card   *rawCard
	day    *rawDay
	sealed bool
	hidden bool
}

type nodeClass struct {
	kind     string
	cellKind CellKind
}

var legacyStructuralTokens = map[string]bool{
	"queue-card": true, "queue-heading": true, "queue-key": true, "op-suffix": true,
	"day-label": true, "cell": true,
}

var observedSemanticTokens = map[string]CellKind{
	"off": KindDefinite, "maybe": KindPossible, "unknown": KindUnknown, "on": KindOn,
}

var presentationTokens = map[string]bool{
	"now": true, "cursor": true, "current": true,
}

func classifyNode(n *htmlNode) (nodeClass, error) {
	kind := ""
	extraTokens := []string{}
	cellCount := 0
	var cellKind CellKind
	hasCell := false
	for _, token := range n.classes {
		if legacyStructuralTokens[token] || token == "bar__cell" ||
			(strings.HasPrefix(token, "bar__cell-") && !strings.HasPrefix(token, "bar__cell--")) {
			return nodeClass{}, rejectf("unknown class vocabulary")
		}
		if strings.HasPrefix(token, "bar__cell--") {
			semantic, ok := observedSemanticTokens[strings.TrimPrefix(token, "bar__cell--")]
			if !ok {
				return nodeClass{}, rejectf("unknown cell class vocabulary")
			}
			cellCount++
			cellKind = semantic
			hasCell = true
			continue
		}
		switch token {
		case "region-heading", "capture-day", "day":
			if kind != "" {
				return nodeClass{}, rejectf("conflicting structural classes")
			}
			kind = token
		case "day__lab":
			if kind != "" {
				return nodeClass{}, rejectf("conflicting structural classes")
			}
			kind = "day-label"
		case "times":
			if n.tag == "p" {
				if kind != "" {
					return nodeClass{}, rejectf("conflicting structural classes")
				}
				kind = "day-label"
			} else {
				extraTokens = append(extraTokens, token)
			}
		case "qc":
			if n.tag != "li" {
				return nodeClass{}, rejectf("queue card must be a list item")
			}
			if kind != "" {
				return nodeClass{}, rejectf("conflicting structural classes")
			}
			kind = "card"
		case "hidden":
			// Hidden content is classified by nodeHidden before structure checks.
		default:
			if presentationTokens[token] {
				continue
			}
			extraTokens = append(extraTokens, token)
		}
	}
	if hasCell {
		if kind != "" {
			return nodeClass{}, rejectf("conflicting structural classes")
		}
		if cellCount != 1 {
			return nodeClass{}, rejectf("cell must declare exactly one semantic class")
		}
		if len(extraTokens) > 0 {
			return nodeClass{}, rejectf("unknown cell class vocabulary")
		}
		return nodeClass{kind: "cell", cellKind: cellKind}, nil
	}
	if kind != "" {
		if len(extraTokens) > 0 {
			return nodeClass{}, rejectf("unknown class vocabulary on structural element")
		}
		return nodeClass{kind: kind}, nil
	}
	return nodeClass{}, nil
}

func nodeIgnored(n *htmlNode) bool {
	switch n.tag {
	case "head", "script", "style", "template", "link", "meta", "a", "address", "nav", "footer":
		return true
	}
	if n.hasClass("local-works") || n.hasClass("works") {
		return true
	}
	if kind, ok := n.attr("data-kind"); ok && strings.EqualFold(strings.TrimSpace(kind), "local-works") {
		return true
	}
	return false
}

func nodeHidden(n *htmlNode) bool {
	if _, ok := n.attr("hidden"); ok {
		return true
	}
	if value, ok := n.attr("aria-hidden"); ok && strings.EqualFold(strings.TrimSpace(value), "true") {
		return true
	}
	if n.hasClass("hidden") {
		return true
	}
	if style, ok := n.attr("style"); ok && cssStyleHidden(style) {
		return true
	}
	return false
}

// cssStyleHidden scans the supported inline CSS subset in one bounded linear
// pass: comments, quoted strings, and declarations split on ; and : outside
// strings and comments. Malformed or unsupported syntax (unterminated comment
// or string, escapes, URL tokens, quotes across lines including form feeds)
// fails closed.
func cssStyleHidden(style string) bool {
	var name, value strings.Builder
	inValue := false
	declarationHidden := func() bool {
		n := strings.TrimSpace(name.String())
		v := strings.TrimSpace(value.String())
		name.Reset()
		value.Reset()
		inValue = false
		if strings.EqualFold(n, "display") {
			return len(v) >= 4 && strings.EqualFold(v[:4], "none")
		}
		if strings.EqualFold(n, "visibility") {
			return len(v) >= 6 && strings.EqualFold(v[:6], "hidden")
		}
		return false
	}
	for i := 0; i < len(style); {
		c := style[i]
		switch {
		case c == '\\':
			return true
		case c == '"' || c == '\'':
			quote := c
			i++
			closed := false
			for i < len(style) {
				sc := style[i]
				if sc == '\\' || sc == '\n' || sc == '\r' || sc == '\f' || sc == 0 {
					return true
				}
				if sc == quote {
					i++
					closed = true
					break
				}
				i++
			}
			if !closed {
				return true
			}
			if inValue {
				value.WriteByte(' ')
			} else {
				name.WriteByte(' ')
			}
		case c == '/' && i+1 < len(style) && style[i+1] == '*':
			rel := strings.Index(style[i+2:], "*/")
			if rel < 0 {
				return true
			}
			i += 2 + rel + 2
		case c == ';':
			if declarationHidden() {
				return true
			}
			i++
		case c == ':':
			if !inValue {
				inValue = true
			} else {
				value.WriteByte(c)
			}
			i++
		default:
			if (c == 'u' || c == 'U') && i+4 <= len(style) && strings.EqualFold(style[i:i+4], "url(") {
				return true
			}
			if inValue {
				value.WriteByte(c)
			} else {
				name.WriteByte(c)
			}
			i++
		}
	}
	return declarationHidden()
}

func (c *collector) walk(n *htmlNode, ctx walkCtx) error {
	if n.tag == "#document" {
		for _, child := range n.children {
			if err := c.walk(child, ctx); err != nil {
				return err
			}
		}
		return nil
	}
	if nodeIgnored(n) {
		return nil
	}
	hidden := ctx.hidden || nodeHidden(n)
	classification, err := classifyNode(n)
	if err != nil {
		return err
	}
	if classification.kind != "" && hidden {
		return rejectf("hidden schedule content")
	}
	if classification.kind != "" && ctx.sealed {
		return rejectf("unexpected structure inside sealed element")
	}
	isHeading := n.tag == "h3" && ctx.card != nil && ctx.day == nil && classification.kind == ""
	if isHeading {
		if ctx.card.heading != nil {
			return rejectf("misplaced or duplicate queue heading")
		}
		if hidden {
			return rejectf("hidden heading content")
		}
		if ctx.sealed {
			return rejectf("unexpected structure inside sealed element")
		}
		ctx.card.heading = n
	}

	next := ctx
	next.hidden = hidden
	if isHeading {
		next.sealed = true
	}
	switch classification.kind {
	case "region-heading":
		if ctx.card != nil || ctx.day != nil {
			return rejectf("misplaced region anchor")
		}
		c.regionHeadings = append(c.regionHeadings, n)
		next.sealed = true
	case "capture-day":
		if ctx.card != nil || ctx.day != nil {
			return rejectf("misplaced capture day anchor")
		}
		c.captureDays = append(c.captureDays, n)
		next.sealed = true
	case "card":
		if ctx.card != nil || ctx.day != nil {
			return rejectf("misplaced queue card")
		}
		key, ok := n.attr("data-q")
		if !ok || key == "" || strings.TrimSpace(key) != key {
			return rejectf("queue card lacks queue identity")
		}
		card := &rawCard{node: n, key: key}
		c.cards = append(c.cards, card)
		next = walkCtx{hidden: hidden, card: card}
	case "day":
		if ctx.card == nil || ctx.day != nil {
			return rejectf("misplaced queue day block")
		}
		if len(ctx.card.days) >= MaxDaysPerCard {
			return rejectf("card day limit exceeded")
		}
		day := &rawDay{node: n}
		ctx.card.days = append(ctx.card.days, day)
		next.day = day
		next.sealed = false
	case "day-label":
		if ctx.day == nil || ctx.day.labelNode != nil {
			return rejectf("misplaced or duplicate day label")
		}
		ctx.day.labelNode = n
		next.sealed = true
	case "cell":
		if ctx.day == nil {
			return rejectf("misplaced cell")
		}
		if len(ctx.day.cells) >= MaxCellsPerDay {
			return rejectf("day cell limit exceeded")
		}
		ctx.day.cells = append(ctx.day.cells, rawCell{node: n, kind: classification.cellKind})
		next.sealed = true
	}
	for _, child := range n.children {
		if err := c.walk(child, next); err != nil {
			return err
		}
	}
	return nil
}

func visibleText(n *htmlNode) (string, error) {
	var b strings.Builder
	var walk func(*htmlNode) error
	walk = func(cur *htmlNode) error {
		if cur != n && nodeIgnored(cur) {
			return nil
		}
		if nodeHidden(cur) {
			return rejectf("hidden text content")
		}
		block := blockTextElements[cur.tag]
		if block {
			b.WriteByte(' ')
		}
		own := cur.textContent()
		for _, segment := range cur.segments {
			if segment.child != nil {
				if err := walk(segment.child); err != nil {
					return err
				}
				continue
			}
			b.WriteString(own[segment.start:segment.end])
		}
		if block {
			b.WriteByte(' ')
		}
		return nil
	}
	if err := walk(n); err != nil {
		return "", err
	}
	return strings.Join(strings.Fields(b.String()), " "), nil
}

var blockTextElements = map[string]bool{
	"address": true, "article": true, "aside": true, "blockquote": true,
	"br": true, "caption": true, "dd": true, "details": true, "dialog": true,
	"div": true, "dl": true, "dt": true, "fieldset": true, "figcaption": true,
	"figure": true, "footer": true, "form": true, "h1": true, "h2": true,
	"h3": true, "h4": true, "h5": true, "h6": true, "header": true,
	"hgroup": true, "hr": true, "li": true, "main": true, "nav": true,
	"ol": true, "p": true, "pre": true, "section": true, "summary": true,
	"table": true, "tbody": true, "td": true, "tfoot": true, "th": true,
	"thead": true, "tr": true, "ul": true,
}

var headingSeparatorTrim = " \t\r\n—–-·,()"

func extractCardIdentity(headingText, queueKey string) (string, error) {
	const queueWord = "черга"
	text := strings.TrimSpace(headingText)
	if len(text) < len(queueWord) || !strings.EqualFold(text[:len(queueWord)], queueWord) {
		return "", rejectf("queue card heading does not declare queue")
	}
	rest := strings.TrimSpace(text[len(queueWord):])
	if !strings.HasPrefix(rest, queueKey) {
		return "", rejectf("queue card heading contradicts queue identity")
	}
	after := rest[len(queueKey):]
	if after == "" {
		return "", nil
	}
	trimmed := strings.Trim(after, headingSeparatorTrim)
	if trimmed == after && !strings.HasPrefix(after, " ") && !strings.HasPrefix(after, "\t") {
		return "", rejectf("queue card heading contradicts queue identity")
	}
	return strings.TrimSpace(trimmed), nil
}

func cardHeaderText(card, heading *htmlNode) (string, error) {
	var b strings.Builder
	var walk func(*htmlNode) error
	walk = func(cur *htmlNode) error {
		if cur == heading {
			return nil
		}
		if cur != card {
			if nodeIgnored(cur) {
				return nil
			}
			if nodeHidden(cur) {
				return rejectf("hidden text content")
			}
			if cur.hasClass("day") || cur.hasClass("bar") {
				return nil
			}
			for _, class := range cur.classes {
				if strings.HasPrefix(class, "bar__cell") {
					return nil
				}
			}
		}
		block := blockTextElements[cur.tag]
		if block {
			b.WriteByte(' ')
		}
		own := cur.textContent()
		for _, segment := range cur.segments {
			if segment.child == nil {
				b.WriteString(own[segment.start:segment.end])
				continue
			}
			if err := walk(segment.child); err != nil {
				return err
			}
		}
		if block {
			b.WriteByte(' ')
		}
		return nil
	}
	if err := walk(card); err != nil {
		return "", err
	}
	return strings.Trim(strings.Join(strings.Fields(b.String()), " "), headingSeparatorTrim), nil
}

func dayLabelText(n *htmlNode) (string, error) {
	full, err := visibleText(n)
	if err != nil {
		return "", err
	}
	var bold *htmlNode
	var find func(*htmlNode)
	find = func(cur *htmlNode) {
		if bold != nil || nodeIgnored(cur) || nodeHidden(cur) {
			return
		}
		if cur.tag == "b" {
			bold = cur
			return
		}
		for _, child := range cur.children {
			find(child)
		}
	}
	for _, child := range n.children {
		find(child)
	}
	if bold != nil {
		return visibleText(bold)
	}
	return full, nil
}

var timeRangePattern = regexp.MustCompile(`^([0-9]{2}):([0-9]{2})[–-]([0-9]{2}):([0-9]{2})(.*)$`)

func parseTimeRange(value string) (int, int, error) {
	matches := timeRangePattern.FindStringSubmatch(strings.TrimSpace(value))
	if matches == nil {
		return 0, 0, rejectf("cell title is not an explicit time range")
	}
	rest := strings.TrimSpace(matches[5])
	if rest != "" {
		description := ""
		switch {
		case strings.HasPrefix(rest, "—"):
			description = strings.TrimSpace(strings.TrimPrefix(rest, "—"))
		case strings.HasPrefix(rest, "–"):
			description = strings.TrimSpace(strings.TrimPrefix(rest, "–"))
		case strings.HasPrefix(rest, "-"):
			description = strings.TrimSpace(strings.TrimPrefix(rest, "-"))
		default:
			return 0, 0, rejectf("cell title is not an explicit time range")
		}
		if description == "" {
			return 0, 0, rejectf("cell title has an empty description")
		}
	}
	parsePair := func(hourText, minuteText string) (int, int, bool) {
		hour := int(hourText[0]-'0')*10 + int(hourText[1]-'0')
		minute := int(minuteText[0]-'0')*10 + int(minuteText[1]-'0')
		if minute > 59 || hour > 24 {
			return 0, 0, false
		}
		if hour == 24 && minute != 0 {
			return 0, 0, false
		}
		return hour, minute, true
	}
	startHour, startMinute, ok := parsePair(matches[1], matches[2])
	if !ok || startHour == 24 {
		return 0, 0, rejectf("invalid time range start")
	}
	endHour, endMinute, ok := parsePair(matches[3], matches[4])
	if !ok {
		return 0, 0, rejectf("invalid time range end")
	}
	start := startHour*60 + startMinute
	end := endHour*60 + endMinute
	if end <= start || end == 0 || end > 1440 {
		return 0, 0, rejectf("time range must advance within the day")
	}
	return start, end, nil
}

func normalizeCells(raw []rawCell) ([]Cell, error) {
	if len(raw) == 0 || len(raw) > MaxCellsPerDay {
		return nil, rejectf("invalid cell count")
	}
	cells := make([]Cell, 0, len(raw))
	previousEnd := 0
	for i, rawCell := range raw {
		title, ok := rawCell.node.attr("title")
		if !ok || strings.TrimSpace(title) == "" {
			return nil, rejectf("cell has no explicit title")
		}
		start, end, err := parseTimeRange(title)
		if err != nil {
			return nil, err
		}
		if start != previousEnd || start >= 1440 {
			return nil, rejectf("cell coverage has gap, overlap, or wrong order")
		}
		if i == len(raw)-1 {
			if end != 1440 {
				return nil, rejectf("cell coverage does not reach end of day")
			}
		} else if end == 1440 {
			return nil, rejectf("cell coverage ends before trailing cells")
		}
		if len(cells) > 0 && cells[len(cells)-1].Kind == rawCell.kind && cells[len(cells)-1].EndMinute == start {
			cells[len(cells)-1].EndMinute = end
		} else {
			cells = append(cells, Cell{Kind: rawCell.kind, StartMinute: start, EndMinute: end})
		}
		previousEnd = end
	}
	if previousEnd != 1440 {
		return nil, rejectf("cell coverage is incomplete")
	}
	return cells, nil
}

func semanticHash(schedule OperatorSchedule) string {
	hasher := sha256.New()
	writeHashField := func(name, value string) {
		fmt.Fprintf(hasher, "%s=%d:%s\n", name, len(value), value)
	}
	writeHashField("region", schedule.Region)
	writeHashField("operator", schedule.Operator)
	for _, queue := range schedule.Queues {
		writeHashField("queue", queue.Queue)
		writeHashField("external", queue.ExternalID)
		for _, day := range queue.Days {
			writeHashField("day", day.DateLabel)
			writeHashField("state", string(day.State))
			if day.Tentative {
				writeHashField("tentative", "true")
			} else {
				writeHashField("tentative", "false")
			}
			for _, cell := range day.Cells {
				writeHashField("kind", string(cell.Kind))
				writeHashField("start", fmt.Sprintf("%d", cell.StartMinute))
				writeHashField("end", fmt.Sprintf("%d", cell.EndMinute))
			}
		}
	}
	for _, missing := range schedule.MissingQueues {
		writeHashField("missing", missing)
	}
	writeHashField("unmapped", fmt.Sprintf("%d", schedule.UnmappedCards))
	return hex.EncodeToString(hasher.Sum(nil))
}
