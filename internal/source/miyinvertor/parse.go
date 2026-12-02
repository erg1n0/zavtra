package miyinvertor

import (
	"fmt"
	"regexp"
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
	StructureVersion string
	Page             Page
	UpdatedRaw       string
	HasUpdated       bool
	Suspended        bool
	SuspensionReason string
	Queues           []QueueDays
	Diagnostics      []string
}

const suspensionStatement = "Графік погодинних відключень зараз не діє"

var (
	titlePattern   = regexp.MustCompile(`(?s)<title>(.*?)</title>`)
	updatedPattern = regexp.MustCompile(`Оновлено\s+([^<]+)`)
	headingPattern = regexp.MustCompile(`(?s)<div class="day-h">.*?<b>(.*?)</b>`)
	timesPattern   = regexp.MustCompile(`(?s)<p class="times">(.*?)</p>`)
	waitPattern    = regexp.MustCompile(`(?s)<p class="wait">(.*?)</p>`)
	windowPattern  = regexp.MustCompile(`(\d{2}):(\d{2})[–-](\d{2}):(\d{2})`)
	queuePattern   = regexp.MustCompile(`<li class="qc(?: [^"]*)?"`)
	tagPattern     = regexp.MustCompile(`<[^>]*>`)
	datedPattern   = regexp.MustCompile(`(\d{1,2})\s+([А-Яа-яІіЇїЄє]+)`)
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

	titleMatch := titlePattern.FindStringSubmatch(text)
	if titleMatch == nil {
		return nil, incompatible("page has no title")
	}
	page, err := DetectPage(titleMatch[1])
	if err != nil {
		return nil, err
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

	queues, err := parseQueues(text, fetchedAt)
	if err != nil {
		return nil, err
	}
	if len(queues) == 0 && !publication.Suspended {
		return nil, incompatible("page lists no queues")
	}
	publication.Queues = queues
	return publication, nil
}

func classifyEmergency(text string, publication *Publication) error {
	if strings.Contains(text, suspensionStatement) {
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
	timesMatch := timesPattern.FindStringSubmatch(fragment)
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
		definite, possible, err := parseWindows(timesMatch[1])
		if err != nil {
			return Day{}, err
		}
		day.Definite = definite
		day.Possible = possible
		if len(definite)+len(possible) == 0 {
			day.State = DayUnknown
		} else {
			day.State = DayScheduled
		}
		return day, nil
	default:
		return Day{}, incompatible("day block has no recognized marker")
	}
}

func parseWindows(content string) ([]Window, []Window, error) {
	definiteText := content
	possibleText := ""
	if index := strings.Index(content, "<em>"); index >= 0 {
		definiteText = content[:index]
		possibleText = content[index:]
	}
	definite, err := windowsIn(definiteText)
	if err != nil {
		return nil, nil, err
	}
	possible, err := windowsIn(possibleText)
	if err != nil {
		return nil, nil, err
	}
	return definite, possible, nil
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
