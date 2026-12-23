package svitlo

import (
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"
)

// ObservationInterval is the trusted service-clock interval of one observation.
type ObservationInterval struct {
	Start time.Time
	End   time.Time
}

// PageOptions selects an approved profile and the trusted observation interval.
// It deliberately carries no caller-supplied capture date or day.
type PageOptions struct {
	Profile     Profile
	Observation ObservationInterval
}

type pageContext struct {
	location  *time.Location
	current   time.Time
	pageDate  *time.Time
	crossing  bool
	covered   map[string]bool
	provenSet map[string]bool
}

// ParsePage parses one bounded Svitlo regional page under an approved versioned
// profile. Dates must be proven from visible page structure within the trusted
// observation interval; caller-supplied capture dates are not accepted.
func ParsePage(body []byte, opts PageOptions) (*Result, error) {
	location, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		return nil, rejectf("kyiv timezone unavailable")
	}
	profile, err := approvedProfile(opts.Profile)
	if err != nil {
		return nil, err
	}
	ctx, err := newPageContext(opts.Observation, location)
	if err != nil {
		return nil, err
	}
	if err := validatePageBody(body); err != nil {
		return nil, err
	}
	root, err := parseHTMLDocument(body)
	if err != nil {
		return nil, err
	}
	collector := &pageGlobalCollector{}
	if err := collector.collect(root, false); err != nil {
		return nil, err
	}
	if len(collector.regionHeadings) != 1 {
		return nil, rejectf("missing or duplicate region anchor")
	}
	if len(collector.regionHeadings[0].classes) != 0 {
		return nil, rejectf("unexpected region anchor classes")
	}
	regionText, err := headingVisibleText(collector.regionHeadings[0])
	if err != nil {
		return nil, err
	}
	if regionText != profile.RegionLabel {
		return nil, rejectf("region anchor contradicts profile")
	}
	if len(collector.dateAnchors) > 1 {
		return nil, rejectf("duplicate page date anchor")
	}
	if len(collector.dateAnchors) == 1 {
		anchor, err := parsePageDateAnchor(collector.dateAnchors[0], ctx.location)
		if err != nil {
			return nil, err
		}
		ctx.pageDate = &anchor
	}

	queuesByKey := make(map[string]Queue)
	seenQueues := make(map[string]bool)
	unmapped := 0
	cardCount := 0
	for _, card := range collector.cards {
		cardCount++
		if cardCount > MaxCardsPerOperator {
			return nil, rejectf("page card limit exceeded")
		}
		heading, headingHidden, err := findCardHeading(card.node)
		if err != nil {
			return nil, err
		}
		headingText, err := headingVisibleText(heading)
		if err != nil {
			return nil, err
		}
		externalID, ok := parsePageHeading(headingText)
		if !ok {
			return nil, rejectf("queue card heading does not declare exact identity")
		}
		binding, mapped := profile.bindingFor(externalID)
		if !mapped {
			if approvedSiblingBinding(profile, externalID) {
				continue
			}
			unmapped++
			continue
		}
		if card.hidden || headingHidden || nodeHidden(heading) {
			return nil, rejectf("hidden schedule content")
		}
		if len(card.node.classes) != 1 || card.node.classes[0] != "card" {
			return nil, rejectf("queue card anchor has unexpected classes")
		}
		if seenQueues[binding.QueueKey] {
			return nil, rejectf("duplicate queue card for operator")
		}
		seenQueues[binding.QueueKey] = true
		rawDays, err := collectPageCardDays(card.node, heading)
		if err != nil {
			return nil, err
		}
		var days []Day
		if len(rawDays) == 0 {
			unknown := unknownWholeDay(ctx.current.Format("2006-01-02"))
			days = append(days, unknown)
		} else {
			seenDates := make(map[string]bool, len(rawDays))
			for _, rawDay := range rawDays {
				if rawDay.labelNode == nil {
					return nil, rejectf("day block has no label")
				}
				labelText, err := dayLabelText(rawDay.labelNode)
				if err != nil {
					return nil, err
				}
				date, tentative, err := resolvePageDayLabel(labelText, ctx)
				if err != nil {
					return nil, err
				}
				dateLabel := date.Format("2006-01-02")
				if seenDates[dateLabel] {
					return nil, rejectf("duplicate day block for card")
				}
				seenDates[dateLabel] = true
				if len(rawDay.cells) == 0 {
					return nil, rejectf("day block has no cells")
				}
				if len(rawDay.cells) > MaxCellsPerDay {
					return nil, rejectf("day cell limit exceeded")
				}
				cells, err := normalizeCells(rawDay.cells)
				if err != nil {
					return nil, err
				}
				if err := validateDayBoundaries(date, cells, ctx.location); err != nil {
					return nil, err
				}
				days = append(days, newDay(dateLabel, tentative, cells))
			}
			sort.Slice(days, func(i, j int) bool { return days[i].DateLabel < days[j].DateLabel })
		}
		for _, day := range days {
			ctx.provenSet[day.DateLabel] = true
		}
		queuesByKey[binding.QueueKey] = Queue{Queue: binding.QueueKey, ExternalID: binding.ExternalID, Days: days}
	}
	if ctx.crossing && len(ctx.provenSet) > 1 {
		return nil, rejectf("proven dates disagree across midnight observation")
	}
	if len(queuesByKey) > 0 && ctx.crossing {
		for date := range ctx.provenSet {
			if !ctx.covered[date] {
				return nil, rejectf("proven date outside observation interval")
			}
		}
	}

	var queues []Queue
	for _, queue := range queuesByKey {
		queues = append(queues, queue)
	}
	sort.Slice(queues, func(i, j int) bool { return queues[i].Queue < queues[j].Queue })
	var missing []string
	for _, binding := range profile.Bindings {
		if _, ok := queuesByKey[binding.QueueKey]; !ok {
			missing = append(missing, binding.QueueKey)
		}
	}
	sort.Strings(missing)
	op := OperatorSchedule{
		Region: profile.Region, Operator: profile.Operator, Queues: queues,
		MissingQueues: missing, UnmappedCards: unmapped,
	}
	op.Hash = semanticHash(op)
	return &Result{Region: profile.Region, Operators: []OperatorSchedule{op}}, nil
}

func validatePageBody(body []byte) error {
	if len(body) == 0 {
		return rejectf("empty document")
	}
	if len(body) > MaxBodyBytes {
		return rejectf("document exceeds byte bound")
	}
	if !isValidUTF8(body) {
		return rejectf("document is not valid utf-8")
	}
	if containsNUL(body) {
		return rejectf("document contains NUL")
	}
	return nil
}

func newPageContext(interval ObservationInterval, location *time.Location) (*pageContext, error) {
	if interval.Start.IsZero() || interval.End.IsZero() {
		return nil, rejectf("missing observation interval")
	}
	if interval.End.Before(interval.Start) {
		return nil, rejectf("observation end precedes start")
	}
	startLocal := interval.Start.In(location)
	endLocal := interval.End.In(location)
	startDay := kyivMidnight(startLocal, location)
	endDay := kyivMidnight(endLocal, location)
	diffDays := int(endDay.Sub(startDay) / (24 * time.Hour))
	if diffDays < 0 || diffDays > 1 {
		return nil, rejectf("observation interval spans more than one midnight")
	}
	ctx := &pageContext{
		location: location, current: startDay, crossing: diffDays != 0,
		covered: map[string]bool{startDay.Format("2006-01-02"): true}, provenSet: map[string]bool{},
	}
	if ctx.crossing {
		ctx.covered[endDay.Format("2006-01-02")] = true
	}
	return ctx, nil
}

func kyivMidnight(t time.Time, location *time.Location) time.Time {
	local := t.In(location)
	return time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, location)
}

func validateDateInContext(date time.Time, ctx *pageContext) error {
	label := date.Format("2006-01-02")
	if ctx.crossing {
		if !ctx.covered[label] {
			return rejectf("proven date outside observation interval")
		}
		return nil
	}
	today := ctx.current.Format("2006-01-02")
	tomorrow := ctx.current.AddDate(0, 0, 1).Format("2006-01-02")
	if label != today && label != tomorrow {
		return rejectf("proven date outside trusted observation window")
	}
	return nil
}

var pageHeadingPattern = regexp.MustCompile(`^Черга ([0-9]+\.[0-9]+)(?: \(([^()]+)\))?$`)

func parsePageHeading(text string) (string, bool) {
	matches := pageHeadingPattern.FindStringSubmatch(text)
	if matches == nil {
		return "", false
	}
	if matches[2] == "" {
		return matches[1], true
	}
	return matches[1] + " (" + matches[2] + ")", true
}

func headingVisibleText(n *htmlNode) (string, error) {
	if nodeHidden(n) {
		return "", rejectf("hidden text content")
	}
	var b strings.Builder
	var walk func(*htmlNode) error
	walk = func(cur *htmlNode) error {
		if cur != n {
			if headingIgnored(cur) {
				return nil
			}
			if nodeHidden(cur) {
				return rejectf("hidden text content")
			}
		}
		block := blockTextElements[cur.tag] && cur.tag != "a"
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

func headingIgnored(n *htmlNode) bool {
	if n.tag == "a" {
		return false
	}
	return nodeIgnored(n)
}

func parsePageDateAnchor(n *htmlNode, location *time.Location) (time.Time, error) {
	if nodeHidden(n) {
		return time.Time{}, rejectf("hidden page date anchor")
	}
	text, err := headingVisibleText(n)
	if err != nil {
		return time.Time{}, err
	}
	date, err := parseExplicitDate(text, location)
	if err != nil {
		return time.Time{}, err
	}
	if attr, ok := n.attr("datetime"); ok {
		attrDate, err := parseCaptureDay(strings.TrimSpace(attr), location)
		if err != nil || !sameDay(attrDate, date) {
			return time.Time{}, rejectf("page date anchor attributes contradict")
		}
	}
	return date, nil
}

var relativePageDayPattern = regexp.MustCompile(`(?i)^(?:(Сьогодні|Завтра)(?:\s*[,·—–-]\s*([0-9]{2}\.[0-9]{2}\.[0-9]{4}))?|([0-9]{2}\.[0-9]{2}\.[0-9]{4}))$`)

func resolvePageDayLabel(text string, ctx *pageContext) (time.Time, bool, error) {
	matches := relativePageDayPattern.FindStringSubmatch(text)
	if matches == nil {
		return time.Time{}, false, rejectf("unrecognized day label")
	}
	var explicitDate time.Time
	hasExplicit := false
	if matches[2] != "" {
		parsed, err := parseExplicitDate(matches[2], ctx.location)
		if err != nil {
			return time.Time{}, false, err
		}
		explicitDate, hasExplicit = parsed, true
	} else if matches[3] != "" {
		parsed, err := parseExplicitDate(matches[3], ctx.location)
		if err != nil {
			return time.Time{}, false, err
		}
		explicitDate, hasExplicit = parsed, true
	}
	var date time.Time
	if matches[1] != "" {
		expected := ctx.current
		if strings.EqualFold(matches[1], "Завтра") {
			expected = ctx.current.AddDate(0, 0, 1)
		}
		if hasExplicit {
			if !sameDay(explicitDate, expected) {
				return time.Time{}, false, rejectf("contradictory relative and dated day labels")
			}
			date = explicitDate
		} else if ctx.pageDate != nil {
			if !sameDay(*ctx.pageDate, expected) {
				return time.Time{}, false, rejectf("contradictory page date anchor")
			}
			date = *ctx.pageDate
		} else {
			return time.Time{}, false, rejectf("relative day label lacks visible concrete date")
		}
	} else {
		date = explicitDate
	}
	if hasExplicit && ctx.pageDate != nil && !sameDay(explicitDate, *ctx.pageDate) {
		return time.Time{}, false, rejectf("contradictory page and day date anchors")
	}
	if err := validateDateInContext(date, ctx); err != nil {
		return time.Time{}, false, err
	}
	day := kyivMidnight(date, ctx.location)
	tentative := !ctx.crossing && sameDay(day, ctx.current.AddDate(0, 0, 1))
	return day, tentative, nil
}

type pageGlobalCollector struct {
	regionHeadings []*htmlNode
	dateAnchors    []*htmlNode
	cards          []pageCardRef
}

type pageCardRef struct {
	node   *htmlNode
	hidden bool
}

func (c *pageGlobalCollector) collect(n *htmlNode, hidden bool) error {
	if n.tag == "#document" {
		for _, child := range n.children {
			if err := c.collect(child, hidden); err != nil {
				return err
			}
		}
		return nil
	}
	if nodeIgnored(n) {
		return nil
	}
	hidden = hidden || nodeHidden(n)
	if n.tag == "h1" {
		if hidden {
			return rejectf("hidden region anchor")
		}
		c.regionHeadings = append(c.regionHeadings, n)
		return nil
	}
	if n.tag == "time" && n.hasClass("capture-day") {
		if hidden {
			return rejectf("hidden page date anchor")
		}
		c.dateAnchors = append(c.dateAnchors, n)
		return nil
	}
	if n.tag == "article" && n.hasClass("card") {
		c.cards = append(c.cards, pageCardRef{node: n, hidden: hidden})
		return nil
	}
	if n.tag == "article" && !n.hasClass("card") {
		return rejectf("queue card anchor has unexpected classes")
	}
	if n.hasClass("day") || n.hasClass("day__lab") || isCellClassNode(n) || n.hasClass("card") {
		if hidden {
			return rejectf("hidden schedule content")
		}
		return rejectf("misplaced page schedule structure")
	}
	for _, child := range n.children {
		if err := c.collect(child, hidden); err != nil {
			return err
		}
	}
	return nil
}

func isCellClassNode(n *htmlNode) bool {
	for _, class := range n.classes {
		if strings.HasPrefix(class, "bar__cell") {
			return true
		}
	}
	return false
}

func findCardHeading(card *htmlNode) (*htmlNode, bool, error) {
	var heading *htmlNode
	var headingHidden bool
	var walk func(*htmlNode, bool) error
	walk = func(n *htmlNode, hidden bool) error {
		if n == card {
			hidden = hidden || nodeHidden(n)
			for _, child := range n.children {
				if err := walk(child, hidden); err != nil {
					return err
				}
			}
			return nil
		}
		if nodeIgnored(n) {
			return nil
		}
		hidden = hidden || nodeHidden(n)
		if n.tag == "h3" {
			if heading == nil {
				heading = n
				headingHidden = hidden
			}
			return nil
		}
		for _, child := range n.children {
			if err := walk(child, hidden); err != nil {
				return err
			}
		}
		return nil
	}
	if err := walk(card, false); err != nil {
		return nil, false, err
	}
	if heading == nil {
		return nil, false, rejectf("queue card has no heading")
	}
	return heading, headingHidden, nil
}

func collectPageCardDays(card, heading *htmlNode) ([]*rawDay, error) {
	var days []*rawDay
	var walk func(*htmlNode, *rawDay, bool, bool) error
	walk = func(n *htmlNode, day *rawDay, hidden, sealed bool) error {
		if n == heading {
			return nil
		}
		if n != card && nodeIgnored(n) {
			return nil
		}
		hidden = hidden || nodeHidden(n)
		if n != card {
			classification, err := classifyNode(n)
			if err != nil {
				return err
			}
			if classification.kind != "" && hidden {
				return rejectf("hidden schedule content")
			}
			if classification.kind != "" && sealed {
				return rejectf("unexpected structure inside sealed element")
			}
			if n.tag == "article" && n.hasClass("card") {
				return rejectf("misplaced queue card")
			}
			switch classification.kind {
			case "day":
				if day != nil || len(days) >= MaxDaysPerCard {
					return rejectf("misplaced queue day block")
				}
				if len(n.classes) != 1 || n.classes[0] != "day" {
					return rejectf("queue day anchor has unexpected classes")
				}
				raw := &rawDay{node: n}
				days = append(days, raw)
				day = raw
			case "day-label":
				if day == nil || day.labelNode != nil {
					return rejectf("misplaced or duplicate day label")
				}
				if !(n.hasClass("day__lab") && len(n.classes) == 1) && !(n.tag == "p" && n.hasClass("times") && len(n.classes) == 1) {
					return rejectf("day label anchor has unexpected classes")
				}
				day.labelNode = n
				sealed = true
			case "cell":
				if day == nil {
					return rejectf("misplaced cell")
				}
				if len(day.cells) >= MaxCellsPerDay {
					return rejectf("day cell limit exceeded")
				}
				day.cells = append(day.cells, rawCell{node: n, kind: classification.cellKind})
				sealed = true
			case "card":
				return rejectf("misplaced queue card")
			case "region-heading", "capture-day":
				return rejectf("misplaced page anchor")
			}
		}
		for _, child := range n.children {
			if err := walk(child, day, hidden, sealed); err != nil {
				return err
			}
		}
		return nil
	}
	if err := walk(card, nil, false, false); err != nil {
		return nil, err
	}
	return days, nil
}

func unknownWholeDay(dateLabel string) Day {
	cells := []Cell{{Kind: KindUnknown, StartMinute: 0, EndMinute: 1440}}
	return newDay(dateLabel, false, cells)
}

func newDay(dateLabel string, tentative bool, cells []Cell) Day {
	return Day{
		DateLabel: dateLabel, Tentative: tentative, State: dayState(cells),
		Cells: cells, Coverage: cells,
	}
}

func dayState(cells []Cell) DayState {
	for _, cell := range cells {
		if cell.Kind == KindDefinite || cell.Kind == KindPossible {
			return DayStateScheduled
		}
	}
	return DayStateUnknown
}

func validateDayBoundaries(date time.Time, cells []Cell, location *time.Location) error {
	seen := make(map[int]bool)
	for _, cell := range cells {
		for _, minute := range []int{cell.StartMinute, cell.EndMinute} {
			if seen[minute] {
				continue
			}
			seen[minute] = true
			if err := validateKyivWallTime(date, minute, location); err != nil {
				return err
			}
		}
	}
	return nil
}

func validateKyivWallTime(date time.Time, minute int, location *time.Location) error {
	day := date
	if minute == 1440 {
		day = date.AddDate(0, 0, 1)
		minute = 0
	}
	if minute < 0 || minute >= 1440 {
		return rejectf("invalid local wall time")
	}
	hour, min := minute/60, minute%60
	candidate := time.Date(day.Year(), day.Month(), day.Day(), hour, min, 0, 0, location)
	if candidate.Year() != day.Year() || candidate.Month() != day.Month() || candidate.Day() != day.Day() ||
		candidate.Hour() != hour || candidate.Minute() != min {
		return rejectf("nonexistent Kyiv wall time")
	}
	matches := 0
	for delta := -2 * time.Hour; delta <= 2*time.Hour; delta += time.Minute {
		instant := candidate.Add(delta).In(location)
		if instant.Year() == day.Year() && instant.Month() == day.Month() && instant.Day() == day.Day() &&
			instant.Hour() == hour && instant.Minute() == min && instant.Second() == 0 {
			matches++
		}
	}
	if matches > 1 {
		return rejectf("ambiguous Kyiv wall time")
	}
	return nil
}

func (r *Result) String() string {
	return fmt.Sprintf("svitlo result region=%s operators=%d", r.Region, len(r.Operators))
}
