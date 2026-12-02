package ranok

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"
	_ "time/tzdata" // keep Europe/Kyiv DST rules available in a minimal runtime image

	"energy-mk/internal/apperr"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
)

// Status is an observed Ranok day publication status. Only values recorded
// from the source are accepted; a new value is a structure change, not a
// schedule to guess.
type Status string

// Observed day publication statuses.
const (
	StatusScheduleApplies    Status = "ScheduleApplies"
	StatusNoOutages          Status = "NoOutages"
	StatusWaitingForSchedule Status = "WaitingForSchedule"
)

// Slot is one published outage slot before mapping. StartMinutes and
// EndMinutes are source values interpreted as minutes from midnight of the
// labelled Kyiv day.
type Slot struct {
	ExternalQueue string
	StartMinutes  int
	EndMinutes    int
	Certainty     model.Certainty
}

// Day is one published calendar day for one operator. Label is the literal
// YYYY-MM-DD date part of the source's date field; it is never recomputed.
type Day struct {
	Label          string
	RawDate        string
	OffsetMismatch bool
	Status         Status
	Slots          []Slot
}

// Operator is one source operator together with its declared queues. Each
// queue carries its own today/tomorrow publication: statuses and dates are
// queue-level, so data from one queue is never applied to another.
type Operator struct {
	ID          int
	Name        string
	Status      string
	Queues      []string
	DataAsOf    time.Time
	HasDataAsOf bool
	Schedules   map[string]QueueSchedule
}

// QueueSchedule is the publication pair of one declared queue. A nil day is
// absent from the payload; the parser never invents it.
type QueueSchedule struct {
	Today    *Day
	Tomorrow *Day
}

// Publication is one complete parsed source payload, ordered as published.
// The parser either returns every declared operator or nothing.
type Publication struct {
	StructureVersion string
	Operators        []Operator
}

// Parse extracts and validates the embedded Next.js Flight payload. Any
// unsupported or changed shape rejects the whole payload with
// ErrPayloadIncompatible and returns no partial publication.
func Parse(body []byte) (*Publication, error) {
	text, err := flightText(body)
	if err != nil {
		return nil, err
	}
	raw, err := operatorContainer(text)
	if err != nil {
		return nil, err
	}

	var container payloadContainer
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&container); err != nil {
		return nil, incompatible("decode operator schedule container: %v", err)
	}
	if err := ensureJSONEnd(decoder); err != nil {
		return nil, err
	}

	publication := &Publication{StructureVersion: source.PayloadStructureVersion}
	if len(container.Operators) == 0 {
		return nil, incompatible("payload declares no operators")
	}
	operatorNames := make(map[string]bool, len(container.Operators))
	for _, rawOperator := range container.Operators {
		operator, err := normalizeOperatorPayload(rawOperator)
		if err != nil {
			return nil, err
		}
		if operatorNames[operator.Name] {
			return nil, incompatible("duplicate operator %q", operator.Name)
		}
		operatorNames[operator.Name] = true
		publication.Operators = append(publication.Operators, operator)
	}
	return publication, nil
}

const flightCall = "self.__next_f.push("

// flightText concatenates the decoded text of every Flight push chunk. A
// response without the marker, or with an undecodable chunk, is incompatible.
func flightText(body []byte) (string, error) {
	var builder strings.Builder
	remaining := body
	found := false
	for {
		index := bytes.Index(remaining, []byte(flightCall))
		if index < 0 {
			break
		}
		found = true
		rest := remaining[index+len(flightCall):]
		argument, consumed, err := jsonValue(rest)
		if err != nil {
			return "", incompatible("read flight push argument: %v", err)
		}
		remaining = rest[consumed:]

		var chunk []json.RawMessage
		if err := json.Unmarshal(argument, &chunk); err != nil {
			return "", incompatible("flight push argument is not a chunk array: %v", err)
		}
		if len(chunk) != 2 {
			return "", incompatible("unexpected flight chunk shape with %d elements", len(chunk))
		}
		var text string
		if err := json.Unmarshal(chunk[1], &text); err != nil {
			return "", incompatible("flight chunk payload is not a string")
		}
		builder.WriteString(text)
		builder.WriteByte('\n')
	}
	if !found {
		return "", incompatible("response is not a next.js flight payload")
	}
	if builder.Len() == 0 {
		return "", incompatible("flight payload carries no chunks")
	}
	return builder.String(), nil
}

// jsonValue returns the first balanced JSON array or object in data and how
// many bytes it consumed. Strings and escapes are respected.
func jsonValue(data []byte) ([]byte, int, error) {
	start := -1
	for index, char := range data {
		if char == ' ' || char == '\t' || char == '\r' || char == '\n' {
			continue
		}
		if char != '[' && char != '{' {
			return nil, 0, fmt.Errorf("unexpected %q", char)
		}
		start = index
		break
	}
	if start < 0 {
		return nil, 0, errors.New("missing json value")
	}

	depth := 0
	inString := false
	escaped := false
	for index := start; index < len(data); index++ {
		char := data[index]
		if inString {
			switch {
			case escaped:
				escaped = false
			case char == '\\':
				escaped = true
			case char == '"':
				inString = false
			}
			continue
		}
		switch char {
		case '"':
			inString = true
		case '[', '{':
			depth++
		case ']', '}':
			depth--
			if depth == 0 {
				return data[start : index+1], index + 1, nil
			}
		}
	}
	return nil, 0, errors.New("unterminated json value")
}

// operatorContainer finds exactly one object carrying the operators list. Zero
// or several candidates are an unsupported shape: schedules from several
// candidates are never merged.
func operatorContainer(text string) (json.RawMessage, error) {
	var candidates []json.RawMessage
	for _, line := range strings.Split(text, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		if index := strings.IndexByte(line, ':'); index > 0 && isFlightRowID(line[:index]) {
			line = strings.TrimSpace(line[index+1:])
		}
		if line == "" || (line[0] != '[' && line[0] != '{') {
			continue
		}
		var value any
		if err := json.Unmarshal([]byte(line), &value); err != nil {
			continue
		}
		collectOperatorContainers(value, &candidates)
	}
	switch len(candidates) {
	case 0:
		return nil, incompatible("payload carries no operator schedule container")
	case 1:
		return candidates[0], nil
	default:
		return nil, incompatible("payload carries %d operator schedule containers", len(candidates))
	}
}

func isFlightRowID(prefix string) bool {
	if prefix == "" {
		return false
	}
	for _, char := range prefix {
		if (char < '0' || char > '9') && (char < 'a' || char > 'f') && (char < 'A' || char > 'F') {
			return false
		}
	}
	return true
}

func collectOperatorContainers(value any, out *[]json.RawMessage) {
	switch typed := value.(type) {
	case map[string]any:
		if _, ok := typed["operators"]; ok {
			if raw, err := json.Marshal(typed); err == nil {
				*out = append(*out, raw)
			}
		}
		for _, nested := range typed {
			collectOperatorContainers(nested, out)
		}
	case []any:
		for _, nested := range typed {
			collectOperatorContainers(nested, out)
		}
	}
}

func ensureJSONEnd(decoder *json.Decoder) error {
	var trailing json.RawMessage
	if err := decoder.Decode(&trailing); err != io.EOF {
		return incompatible("operator schedule container has trailing data")
	}
	return nil
}

type payloadContainer struct {
	Operators []operatorPayload `json:"operators"`
}

type operatorPayload struct {
	ID       *int           `json:"id"`
	Name     string         `json:"name"`
	Status   *string        `json:"status"`
	Queues   []queuePayload `json:"queues"`
	DataAsOf *string        `json:"dataAsOf"`
}

// queuePayload is one queue together with the days published for it. The
// queue identifier is the parent of every slot in its days; slots carry no
// queue field of their own in the current structure.
type queuePayload struct {
	Queue    *string     `json:"queue"`
	Today    *dayPayload `json:"today"`
	Tomorrow *dayPayload `json:"tomorrow"`
}

type dayPayload struct {
	Date   *string       `json:"date"`
	Status *string       `json:"status"`
	Slots  []slotPayload `json:"slots"`
}

type slotPayload struct {
	Start *int            `json:"start"`
	End   *int            `json:"end"`
	Maybe json.RawMessage `json:"maybe"`
}

func normalizeOperatorPayload(raw operatorPayload) (Operator, error) {
	if strings.TrimSpace(raw.Name) == "" {
		return Operator{}, incompatible("operator without a name")
	}
	if raw.ID == nil {
		return Operator{}, incompatible("operator %q has no source id", raw.Name)
	}
	if *raw.ID <= 0 {
		return Operator{}, incompatible("operator %q has invalid source id %d", raw.Name, *raw.ID)
	}
	if raw.Status == nil || strings.TrimSpace(*raw.Status) == "" {
		return Operator{}, incompatible("operator %q has no source status", raw.Name)
	}
	// "ok" is the only source-level status observed for a usable publication.
	// Any other value is a structure change, not something to interpret.
	if *raw.Status != "ok" {
		return Operator{}, incompatible("operator %q reports unrecognized source status %q", raw.Name, *raw.Status)
	}
	if len(raw.Queues) == 0 {
		return Operator{}, incompatible("operator %q declares no queues", raw.Name)
	}

	queues := make([]string, 0, len(raw.Queues))
	declared := make(map[string]bool, len(raw.Queues))
	for index, rawQueue := range raw.Queues {
		if rawQueue.Queue == nil || strings.TrimSpace(*rawQueue.Queue) == "" {
			return Operator{}, incompatible("operator %q queue %d has no identifier", raw.Name, index)
		}
		queue := *rawQueue.Queue
		if declared[queue] {
			return Operator{}, incompatible("operator %q declares duplicate queue %q", raw.Name, queue)
		}
		declared[queue] = true
		queues = append(queues, queue)
	}

	operator := Operator{
		ID:        *raw.ID,
		Name:      raw.Name,
		Status:    *raw.Status,
		Queues:    queues,
		Schedules: make(map[string]QueueSchedule, len(queues)),
	}
	if raw.DataAsOf != nil {
		parsed, err := time.Parse(time.RFC3339, *raw.DataAsOf)
		if err != nil {
			return Operator{}, incompatible("operator %q dataAsOf is not an RFC3339 instant: %v", raw.Name, err)
		}
		if _, offset := parsed.Zone(); offset != 0 {
			return Operator{}, incompatible("operator %q dataAsOf is not a UTC instant", raw.Name)
		}
		operator.DataAsOf = parsed.UTC()
		operator.HasDataAsOf = true
	}

	for _, rawQueue := range raw.Queues {
		queue := *rawQueue.Queue
		if rawQueue.Today == nil && rawQueue.Tomorrow == nil {
			return Operator{}, incompatible("operator %q queue %q publishes neither today nor tomorrow", raw.Name, queue)
		}
		var schedule QueueSchedule
		var err error
		if rawQueue.Today != nil {
			schedule.Today, err = normalizeDayPayload(*rawQueue.Today, queue)
			if err != nil {
				return Operator{}, fmt.Errorf("operator %q queue %q today: %w", raw.Name, queue, err)
			}
		}
		if rawQueue.Tomorrow != nil {
			schedule.Tomorrow, err = normalizeDayPayload(*rawQueue.Tomorrow, queue)
			if err != nil {
				return Operator{}, fmt.Errorf("operator %q queue %q tomorrow: %w", raw.Name, queue, err)
			}
		}
		if schedule.Today != nil && schedule.Tomorrow != nil && schedule.Today.Label == schedule.Tomorrow.Label {
			return Operator{}, incompatible("operator %q queue %q labels both days %s", raw.Name, queue, schedule.Today.Label)
		}
		operator.Schedules[queue] = schedule
	}
	if err := validateOperatorCalendar(operator); err != nil {
		return Operator{}, err
	}
	return operator, nil
}

// validateOperatorCalendar requires every queue to name the same calendar
// days and requires tomorrow to be adjacent to today whenever both labels are
// published anywhere in the operator. Per-queue statuses may differ, but one
// operator publication cannot describe two different days.
func validateOperatorCalendar(operator Operator) error {
	var todayLabel, tomorrowLabel string
	for _, queue := range operator.Queues {
		schedule := operator.Schedules[queue]
		if schedule.Today != nil {
			if todayLabel == "" {
				todayLabel = schedule.Today.Label
			} else if todayLabel != schedule.Today.Label {
				return incompatible("operator %q mixes today labels %s and %s", operator.Name, todayLabel, schedule.Today.Label)
			}
		}
		if schedule.Tomorrow != nil {
			if tomorrowLabel == "" {
				tomorrowLabel = schedule.Tomorrow.Label
			} else if tomorrowLabel != schedule.Tomorrow.Label {
				return incompatible("operator %q mixes tomorrow labels %s and %s", operator.Name, tomorrowLabel, schedule.Tomorrow.Label)
			}
		}
	}
	if todayLabel == "" || tomorrowLabel == "" {
		return nil
	}
	expected, err := adjacentLabel(todayLabel, 1)
	if err != nil {
		return fmt.Errorf("operator %q: %w", operator.Name, err)
	}
	if tomorrowLabel != expected {
		return incompatible("operator %q labels tomorrow %s but today %s", operator.Name, tomorrowLabel, todayLabel)
	}
	return nil
}

func normalizeDayPayload(raw dayPayload, queue string) (*Day, error) {
	if raw.Date == nil || strings.TrimSpace(*raw.Date) == "" {
		return nil, incompatible("day without a date label")
	}
	if raw.Status == nil {
		return nil, incompatible("day without a publication status")
	}
	status := Status(*raw.Status)
	switch status {
	case StatusScheduleApplies, StatusNoOutages, StatusWaitingForSchedule:
	default:
		return nil, incompatible("unrecognized publication status %q", *raw.Status)
	}

	label, mismatch, err := parseDateLabel(*raw.Date)
	if err != nil {
		return nil, err
	}
	if status != StatusScheduleApplies && len(raw.Slots) > 0 {
		return nil, incompatible("day with status %q carries slots", status)
	}

	day := &Day{Label: label, RawDate: *raw.Date, OffsetMismatch: mismatch, Status: status}
	seen := make(map[[2]int]bool, len(raw.Slots))
	for index, rawSlot := range raw.Slots {
		if rawSlot.Start == nil || rawSlot.End == nil {
			return nil, incompatible("slot %d for queue %q lacks a start or end", index, queue)
		}
		if err := validateSlotMinutes(*rawSlot.Start, *rawSlot.End); err != nil {
			return nil, fmt.Errorf("slot %d for queue %q: %w", index, queue, err)
		}
		certainty, err := source.CertaintyFromMaybe(rawSlot.Maybe)
		if err != nil {
			return nil, fmt.Errorf("slot %d for queue %q: %w", index, queue, err)
		}
		identity := [2]int{*rawSlot.Start, *rawSlot.End}
		if seen[identity] {
			return nil, incompatible("duplicate slot for queue %q at %d-%d", queue, *rawSlot.Start, *rawSlot.End)
		}
		seen[identity] = true
		day.Slots = append(day.Slots, Slot{
			ExternalQueue: queue,
			StartMinutes:  *rawSlot.Start,
			EndMinutes:    *rawSlot.End,
			Certainty:     certainty,
		})
	}
	return day, nil
}

func validateSlotMinutes(start, end int) error {
	if start < 0 || start >= 24*60 {
		return incompatible("start %d is outside the labelled day", start)
	}
	if end < 0 || end > 24*60 {
		return incompatible("end %d is outside the labelled day", end)
	}
	if start == end {
		return incompatible("slot start and end are equal at %d", start)
	}
	return nil
}

// parseDateLabel reads the literal YYYY-MM-DD date part and checks any
// embedded offset against Europe/Kyiv at that same instant. The offset is
// never used to move the labelled day or the slot clock.
func parseDateLabel(raw string) (string, bool, error) {
	trimmed := strings.TrimSpace(raw)
	if len(trimmed) < len("2006-01-02") {
		return "", false, incompatible("date %q is not a calendar-day label", raw)
	}
	label := trimmed[:10]
	if _, err := time.Parse("2006-01-02", label); err != nil {
		return "", false, incompatible("date %q is not a calendar-day label: %v", raw, err)
	}
	if len(trimmed) == 10 {
		return label, false, nil
	}
	if trimmed[10] != 'T' {
		return "", false, incompatible("date %q is not an ISO timestamp with a literal date part", raw)
	}
	instant, err := time.Parse(time.RFC3339, trimmed)
	if err != nil {
		return "", false, incompatible("date %q is not an RFC3339 timestamp: %v", raw, err)
	}
	_, sourceOffset := instant.Zone()
	_, kyivOffset := instant.In(kyivLocation).Zone()
	return label, sourceOffset != kyivOffset, nil
}

// kyivLocation is Europe/Kyiv backed by embedded tzdata. DST correctness is a
// hard requirement, so a missing zone is a programming error, not a runtime
// degradation.
var kyivLocation = mustLoadKyivLocation()

func mustLoadKyivLocation() *time.Location {
	location, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		panic("energy-mk: embedded tzdata lacks Europe/Kyiv: " + err.Error())
	}
	return location
}

func incompatible(format string, arguments ...any) error {
	return fmt.Errorf("%w: %s", apperr.ErrPayloadIncompatible, fmt.Sprintf(format, arguments...))
}
