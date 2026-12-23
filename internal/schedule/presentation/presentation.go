// Package presentation renders the shared schedule day timeline: the coloured
// whole-row bullets used by /day and /tomorrow, the tomorrow-publication
// alert, the batched digest, and the operator preview. It owns only pure
// rendering of resolved status views into escaped-HTML text plus one
// whole-row splitter; trust decisions, state policy, and command envelopes
// stay with the callers.
package presentation

import (
	"errors"
	"fmt"
	"html"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"

	"energy-mk/internal/schedule/model"
	"energy-mk/internal/schedule/status"
)

// DaySegmentKind and Position alias the status view enums, so a resolved
// status segment passes into the renderer without conversion and the status
// package stays the single source of the values.
type (
	DaySegmentKind = status.DaySegmentKind
	Position       = status.Position
)

// Segment is one day-timeline row input. Kind selects the circle colour,
// Certainty is meaningful only for an outage row, and Position selects the
// marker and the bold current range.
type Segment struct {
	Kind       DaySegmentKind
	StartLocal string
	EndLocal   string
	Certainty  model.Certainty
	Position   Position
}

// Timeline is the shared day-timeline rendering of one resolved day: an
// optional bold escaped headline, optional escaped context lines, an optional
// escaped dated header, the ordered escaped whole-row lines, and an optional
// footer block. Footer carries its own leading blank line (for example
// "\n\nОновлено: 19:51") so Message and the split parts are exact
// concatenations, and it stays empty when the publication time is unknown.
type Timeline struct {
	Headline string   // optional bold escaped event headline
	Context  []string // optional escaped region/queue lines
	Header   string   // optional escaped dated header
	Rows     []string // escaped whole-row lines, in order
	Footer   string   // optional trailing block including its blank line
}

// ErrTooLong reports that the timeline cannot fit the requested bound without
// breaking or dropping a row. Callers fail closed on it; nothing is ever
// truncated, omitted, or replaced by a compact shape.
var ErrTooLong = errors.New("presentation: timeline exceeds the message bound")

// Qualification frame wording shared by every qualified schedule presentation.
const (
	QualificationStatusLabel  = "🟡 Стан невідомий"
	QualificationNotice       = "Опублікований графік може не застосовуватися."
	QualificationPlannedLabel = "За графіком"
	QualificationFrameID      = "qualified-v1"
)

// QualificationFrame returns the canonical three-line qualification frame in
// display order as a fresh slice.
func QualificationFrame() []string {
	return []string{QualificationStatusLabel, QualificationNotice, QualificationPlannedLabel}
}

// WithQualification returns a new Timeline carrying the canonical
// qualification frame in its context. It prepends the frame unless it is
// already present, never mutates or aliases the input context, and does not
// duplicate the frame.
func WithQualification(t Timeline) Timeline {
	frame := QualificationFrame()
	context := make([]string, 0, len(t.Context)+len(frame))
	if hasExactLines(t.Context, frame) {
		context = append(context, t.Context...)
	} else {
		context = append(context, frame...)
		context = append(context, t.Context...)
	}
	t.Context = context
	return t
}

// HasQualificationFrameText reports whether text contains the exact three
// qualification frame lines consecutively in order.
func HasQualificationFrameText(text string) bool {
	return hasExactLines(strings.Split(text, "\n"), QualificationFrame())
}

// hasExactLines reports whether frame occurs as a contiguous sequence in
// lines with exact line equality.
func hasExactLines(lines, frame []string) bool {
	if len(frame) == 0 || len(lines) < len(frame) {
		return false
	}
	for i := 0; i+len(frame) <= len(lines); i++ {
		match := true
		for j := range frame {
			if lines[i+j] != frame[j] {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}
	return false
}

// Row renders one coloured day-timeline row: bullet, certainty circle,
// position marker, and the escaped range. Outages keep 🔴 for definite and 🟡
// for possible; a power gap is green and carries no certainty, because green
// describes published schedule coverage only and never measured supply. A
// past row marks −, a current row marks • and bolds only its range, and an
// upcoming row marks +.
func Row(seg Segment) string {
	circle := "🟢"
	if seg.Kind == status.DaySegmentUnknown {
		circle = "⚪"
	} else if seg.Kind == status.DaySegmentOutage {
		circle = "🔴"
		if seg.Certainty == model.CertaintyPossible {
			circle = "🟡"
		}
	}
	marker := "<b>+</b>"
	rangeText := html.EscapeString(seg.StartLocal + "–" + seg.EndLocal)
	switch seg.Position {
	case status.PositionPast:
		marker = "−"
	case status.PositionCurrent:
		marker = "•"
		rangeText = "<b>" + rangeText + "</b>"
	}
	return "• " + circle + " " + marker + " " + rangeText
}

// ListedRow renders the uncoloured listing row used where no current-status
// colour is allowed: «• start–end», with «(можливе)» appended for a possible
// interval when labelPossible is set. It never carries a colour or marker.
func ListedRow(seg Segment, labelPossible bool) string {
	line := "• " + html.EscapeString(seg.StartLocal+"–"+seg.EndLocal)
	if labelPossible && seg.Certainty == model.CertaintyPossible {
		line += " (можливе)"
	}
	return line
}

// DayHeader renders the shared dated schedule header: an optional bold queue
// heading, the day wording (сьогодні / завтра), and the escaped literal
// stored label. The queue number is the only bold part and the label is
// escaped, never recomputed.
func DayHeader(queue model.QueueKey, day, label string) string {
	heading := ""
	if queue != "" {
		heading = "Черга <b>" + html.EscapeString(string(queue)) + "</b>"
	}
	if day != "" {
		if heading == "" {
			heading = "Розклад на " + day
		} else {
			heading += " розклад на " + day
		}
	}
	if label != "" {
		heading += " (" + html.EscapeString(label) + ")"
	}
	return heading
}

// RenderDay renders a resolved day view into the shared timeline. The rows
// are exactly the coloured bullets /day and /tomorrow render for the same
// segments; the resolver fills Segments only for a fresh scheduled day, so any
// other state yields no rows and the caller keeps its explicit state sentence.
// Headline, Context, Header, and Footer stay caller-owned envelope inputs: the
// footer instant is passed explicitly by every caller, never derived here.
// kyiv is the caller's rendering calendar and is accepted for signature
// symmetry, because segments already carry Kyiv-local HH:MM labels.
func RenderDay(day status.DayView, kyiv *time.Location) Timeline {
	rows := make([]string, 0, len(day.Segments))
	for _, seg := range day.Segments {
		rows = append(rows, Row(Segment{
			Kind:       seg.Kind,
			StartLocal: seg.StartLocal,
			EndLocal:   seg.EndLocal,
			Certainty:  seg.Certainty,
			Position:   seg.Position,
		}))
	}
	return Timeline{Rows: rows}
}

// Message renders the timeline as one escaped-HTML message: the headline,
// context lines, dated header, and whole rows joined by newlines, followed by
// the footer block when one is set.
func (t Timeline) Message() string {
	lines := make([]string, 0, len(t.Context)+len(t.Rows)+2)
	if t.Headline != "" {
		lines = append(lines, t.Headline)
	}
	lines = append(lines, t.Context...)
	if t.Header != "" {
		lines = append(lines, t.Header)
	}
	lines = append(lines, t.Rows...)
	return strings.Join(lines, "\n") + t.Footer
}

// SplitTimeline emits the timeline as ordered whole-row parts within the
// escaped-HTML UTF-16-unit bound the way Telegram counts it. Every part
// repeats the label (when set), the headline, the context lines, and the
// dated header; every part of a multi-part sequence carries a visible
// "(k/N)" marker, and only the final part carries the footer, so a single
// part is the unmarked Message with the label prefix. The marker width is
// reserved for the part count about to be produced and the split repeats
// until the count and its digit width agree, so a widening count (9 -> 10)
// cannot push a part over the bound. Rows are never broken or dropped: a
// single whole row, or the repeated frame together with the footer, that
// cannot fit one part fails closed with ErrTooLong instead of truncating.
func (t Timeline) SplitTimeline(bound int, label string) ([]string, error) {
	if bound < 1 {
		return nil, fmt.Errorf("%w: bound %d is not positive", ErrTooLong, bound)
	}
	head := t.headLines(label)
	for i, row := range t.Rows {
		if utf16Units(row) == 0 {
			return nil, fmt.Errorf("%w: row %d is empty", ErrTooLong, i)
		}
	}
	width := 1
	for {
		groups, err := t.splitOnce(bound, head, width)
		if err != nil {
			return nil, err
		}
		digits := digitWidth(len(groups))
		if digits == width {
			return t.emit(bound, head, groups)
		}
		width = digits
	}
}

// headLines returns the frame repeated on every part: the label, the
// headline, the context lines, and the dated header.
func (t Timeline) headLines(label string) []string {
	lines := make([]string, 0, len(t.Context)+3)
	if label != "" {
		lines = append(lines, label)
	}
	if t.Headline != "" {
		lines = append(lines, t.Headline)
	}
	lines = append(lines, t.Context...)
	if t.Header != "" {
		lines = append(lines, t.Header)
	}
	return lines
}

// partText renders one part: the head lines, the part's whole rows, the part
// marker, and the footer block only on the final part.
func (t Timeline) partText(head []string, rows []string, marker string, final bool) string {
	lines := make([]string, 0, len(head)+len(rows)+2)
	lines = append(lines, head...)
	lines = append(lines, rows...)
	if marker != "" {
		lines = append(lines, marker)
	}
	text := strings.Join(lines, "\n")
	if final {
		text += t.Footer
	}
	return text
}

// splitOnce fills the fewest ordered whole-row parts that fit the bound when
// the part marker reserves markerWidth digits per side. The frame and each
// whole row are measured exactly; nothing is ever broken or dropped.
func (t Timeline) splitOnce(bound int, head []string, markerWidth int) ([][]string, error) {
	// One part carries no marker: try the complete timeline, footer included,
	// before any part marker is reserved.
	if groups, ok := t.fill(bound, head, 1); ok {
		return groups, nil
	}
	marker := markerFrame(markerWidth)
	frameNonFinal := t.frameUnits(head, marker, false)
	frameFinal := t.frameUnits(head, marker, true)
	if frameFinal > bound {
		return nil, fmt.Errorf("%w: repeated timeline frame with the footer needs %d of %d units",
			ErrTooLong, frameFinal, bound)
	}
	for i, row := range t.Rows {
		if !rowFits(bound, head, frameNonFinal, frameFinal, row) {
			return nil, fmt.Errorf("%w: row %d (%d units) cannot fit one message with the repeated frame",
				ErrTooLong, i, utf16Units(row))
		}
	}
	for count := 2; count <= len(t.Rows)+1; count++ {
		if groups, ok := t.fill(bound, head, count); ok {
			return groups, nil
		}
	}
	return nil, fmt.Errorf("%w: rows cannot fit the bound", ErrTooLong)
}

// fill greedily fills count ordered parts, measuring every candidate part
// exactly. Filling each non-final part as far as it fits leaves the smallest
// remainder for the final part, so a failed final part proves no partition
// with this count exists.
func (t Timeline) fill(bound int, head []string, count int) ([][]string, bool) {
	groups := make([][]string, 0, count)
	next := 0
	for i := range count {
		final := i == count-1
		marker := ""
		if count > 1 {
			marker = partMarker(i+1, count)
		}
		var group []string
		for next < len(t.Rows) {
			candidate := append(group, t.Rows[next])
			if utf16Units(t.partText(head, candidate, marker, final)) > bound {
				break
			}
			group = candidate
			next++
		}
		if utf16Units(t.partText(head, group, marker, final)) > bound {
			return nil, false
		}
		if !final && len(group) == 0 {
			return nil, false
		}
		groups = append(groups, group)
	}
	if next < len(t.Rows) {
		return nil, false
	}
	return groups, true
}

// emit renders the row groups into message parts and asserts every part
// stays within the bound, so a failed reservation can never truncate.
func (t Timeline) emit(bound int, head []string, groups [][]string) ([]string, error) {
	count := len(groups)
	parts := make([]string, 0, count)
	for i, group := range groups {
		marker := ""
		if count > 1 {
			marker = partMarker(i+1, count)
		}
		text := t.partText(head, group, marker, i == count-1)
		if utf16Units(text) > bound {
			return nil, fmt.Errorf("%w: part %d exceeds the bound", ErrTooLong, i+1)
		}
		parts = append(parts, text)
	}
	return parts, nil
}

// rowFits reports whether one whole row can join the repeated frame in a
// part, both without the footer (a non-final part) and with it (the final
// part). Rows are never broken, so a row that fits neither form fails closed.
func rowFits(bound int, head []string, frameNonFinal, frameFinal int, row string) bool {
	cost := utf16Units(row) + 1 // a joining newline before the row
	if len(head) == 0 {
		cost = utf16Units(row)
	}
	return cost+frameNonFinal <= bound || cost+frameFinal <= bound
}

// frameUnits measures a part that carries the repeated frame and no rows: the
// head lines, the part marker, and the footer block only on the final part.
func (t Timeline) frameUnits(head []string, marker string, final bool) int {
	lines := make([]string, 0, len(head)+1)
	lines = append(lines, head...)
	if marker != "" {
		lines = append(lines, marker)
	}
	total := joinUnits(lines)
	if final {
		total += utf16Units(t.Footer)
	}
	return total
}

// markerFrame renders the widest marker the part count can carry at the given
// digit width: "(N/N)" with both sides at markerWidth digits.
func markerFrame(markerWidth int) string {
	nines := strings.Repeat("9", markerWidth)
	return "(" + nines + "/" + nines + ")"
}

// partMarker renders the visible "(k/N)" marker of one part.
func partMarker(k, count int) string {
	return "(" + strconv.Itoa(k) + "/" + strconv.Itoa(count) + ")"
}

// digitWidth reports the decimal digit width of n.
func digitWidth(n int) int {
	return len(strconv.Itoa(n))
}

// joinUnits measures lines joined by single newlines.
func joinUnits(lines []string) int {
	total := 0
	for i, line := range lines {
		if i > 0 {
			total++
		}
		total += utf16Units(line)
	}
	return total
}

// utf16Units counts escaped HTML the way Telegram does.
func utf16Units(text string) int {
	return len(utf16.Encode([]rune(text)))
}
