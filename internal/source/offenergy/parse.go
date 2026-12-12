package offenergy

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"energy-mk/internal/apperr"
)

// endpointBundle contains the decoded endpoint bodies, not the transport
// envelope itself. Legacy envelopes contain JSON values directly.
type endpointBundle struct {
	GPV        json.RawMessage   `json:"gpv,omitempty"`
	GAV        json.RawMessage   `json:"gav,omitempty"`
	SGAV       json.RawMessage   `json:"sgav,omitempty"`
	TimeSeries json.RawMessage   `json:"time_series,omitempty"`
	Active     json.RawMessage   `json:"active,omitempty"`
	Errors     map[string]string `json:"errors,omitempty"`
}

// losslessEndpointBundle is an internal transport envelope: byte slices are
// base64-encoded by encoding/json so endpoint whitespace survives round trips.
type losslessEndpointBundle struct {
	Format     string            `json:"_endpoint_format"`
	GPV        []byte            `json:"gpv,omitempty"`
	GAV        []byte            `json:"gav,omitempty"`
	SGAV       []byte            `json:"sgav,omitempty"`
	TimeSeries []byte            `json:"time_series,omitempty"`
	Active     []byte            `json:"active,omitempty"`
	Errors     map[string]string `json:"errors,omitempty"`
}

const losslessEndpointFormat = "base64-v1"

func (e *endpointBundle) UnmarshalJSON(body []byte) error {
	var marker struct {
		Format json.RawMessage `json:"_endpoint_format"`
	}
	if err := json.Unmarshal(body, &marker); err != nil {
		return err
	}
	if string(marker.Format) == `"`+losslessEndpointFormat+`"` {
		var wire losslessEndpointBundle
		if err := json.Unmarshal(body, &wire); err != nil {
			return err
		}
		*e = endpointBundle{
			GPV: wire.GPV, GAV: wire.GAV, SGAV: wire.SGAV,
			TimeSeries: wire.TimeSeries, Active: wire.Active, Errors: wire.Errors,
		}
		return nil
	}
	type legacyBundle endpointBundle
	return json.Unmarshal(body, (*legacyBundle)(e))
}

func (e endpointBundle) marshalLossless() ([]byte, error) {
	for _, raw := range []json.RawMessage{e.GPV, e.GAV, e.SGAV, e.TimeSeries, e.Active} {
		if len(raw) != 0 && !json.Valid(raw) {
			return nil, fmt.Errorf("invalid endpoint JSON")
		}
	}
	return json.Marshal(losslessEndpointBundle{
		Format: losslessEndpointFormat,
		GPV:    e.GPV, GAV: e.GAV, SGAV: e.SGAV,
		TimeSeries: e.TimeSeries, Active: e.Active, Errors: e.Errors,
	})
}

type wireQueue struct {
	ID      int64           `json:"id"`
	Name    string          `json:"name"`
	TypeID  json.RawMessage `json:"type_id"`
	Enabled json.RawMessage `json:"enabled"`
}

type wireTimeSeries struct {
	ID    int64  `json:"id"`
	Start string `json:"start"`
	End   string `json:"end"`
}

type wireCell struct {
	OutageQueueID int64  `json:"outage_queue_id"`
	TimeSeriesID  int64  `json:"time_series_id"`
	Type          string `json:"type"`
}

type wireDay struct {
	ID        int64      `json:"id"`
	From      string     `json:"from"`
	To        string     `json:"to"`
	Series    []wireCell `json:"series"`
	Schedules []wireCell `json:"schedules"`
}

// ParseBundle decodes a raw envelope and validates every endpoint's shape. A
// malformed GAV or SGAV catalogue does not reject the schedule payload: it is
// retained as invalid evidence so emergency state fails closed. Malformed
// queue, time-series, or active-day data rejects the whole payload.
func ParseBundle(body []byte, fetchedAt time.Time) (Bundle, error) {
	if fetchedAt.IsZero() {
		return Bundle{}, fmt.Errorf("%w: missing fetch time", apperr.ErrSourceUnavailable)
	}
	var envelope endpointBundle
	if err := json.Unmarshal(body, &envelope); err != nil {
		return Bundle{}, incompatible("decode endpoint envelope: %v", err)
	}
	for name, raw := range map[string]json.RawMessage{
		pathGPMID:        envelope.GPV,
		pathTimeSeriesID: envelope.TimeSeries,
		pathActiveID:     envelope.Active,
	} {
		if len(raw) == 0 || string(bytes.TrimSpace(raw)) == "null" {
			return Bundle{}, fmt.Errorf("%w: endpoint %s unavailable", apperr.ErrSourceUnavailable, endpointPath(name))
		}
	}

	queues, err := parseQueues(envelope.GPV, 3, "type-3 queue catalogue")
	if err != nil {
		return Bundle{}, err
	}
	series, err := parseTimeSeries(envelope.TimeSeries)
	if err != nil {
		return Bundle{}, err
	}
	days, err := parseDays(envelope.Active, queues, series)
	if err != nil {
		return Bundle{}, err
	}

	return Bundle{
		GPV:        queues,
		TimeSeries: series,
		Days:       days,
		GAV:        parseCatalogue(envelope.GAV, envelope.Errors[pathGAVID], CatalogueGAV, fetchedAt),
		SGAV:       parseCatalogue(envelope.SGAV, envelope.Errors[pathSGAVID], CatalogueSGAV, fetchedAt),
		FetchedAt:  fetchedAt.UTC(),
	}, nil
}

func endpointPath(name string) string {
	switch name {
	case pathGPMID:
		return PathGPVQueues
	case pathTimeSeriesID:
		return PathTimeSeries
	case pathActiveID:
		return PathActiveDays
	case pathGAVID:
		return PathGAVQueues
	case pathSGAVID:
		return PathSGAVQueues
	default:
		return name
	}
}

func parseQueues(raw json.RawMessage, expectedType int, label string) ([]QueueRow, error) {
	var wire []wireQueue
	if err := json.Unmarshal(raw, &wire); err != nil {
		return nil, incompatible("decode %s: %v", label, err)
	}
	rows := make([]QueueRow, 0, len(wire))
	names := make(map[string]bool, len(wire))
	ids := make(map[int64]bool, len(wire))
	for index, row := range wire {
		if row.ID <= 0 {
			return nil, incompatible("%s row %d has no positive id", label, index)
		}
		if strings.TrimSpace(row.Name) == "" {
			return nil, incompatible("%s row %d has no name", label, index)
		}
		if err := requireExactNumber(row.TypeID, expectedType); err != nil {
			return nil, incompatible("%s row %q: %v", label, row.Name, err)
		}
		if names[row.Name] {
			return nil, incompatible("%s has duplicate name %q", label, row.Name)
		}
		if ids[row.ID] {
			return nil, incompatible("%s has duplicate numeric id %d", label, row.ID)
		}
		names[row.Name] = true
		ids[row.ID] = true
		rows = append(rows, QueueRow{ID: row.ID, Name: row.Name})
	}
	return rows, nil
}

func parseTimeSeries(raw json.RawMessage) ([]TimeSeriesRow, error) {
	var wire []wireTimeSeries
	if err := json.Unmarshal(raw, &wire); err != nil {
		return nil, incompatible("decode time series: %v", err)
	}
	rows := make([]TimeSeriesRow, 0, len(wire))
	seen := make(map[int64]bool, len(wire))
	for index, row := range wire {
		if row.ID <= 0 {
			return nil, incompatible("time series row %d has no positive id", index)
		}
		if seen[row.ID] {
			return nil, incompatible("time series has duplicate id %d", row.ID)
		}
		seen[row.ID] = true
		start, err := parseClock(row.Start, false)
		if err != nil {
			return nil, fmt.Errorf("time series %d range %s-%s start: %w", row.ID, row.Start, row.End, err)
		}
		end, err := parseClock(row.End, true)
		if err != nil {
			return nil, fmt.Errorf("time series %d range %s-%s end: %w", row.ID, row.Start, row.End, err)
		}
		// The official payload spells the terminal half-hour as
		// 23:30:00-00:00:00. Accept that zero end as 1440 minutes only for
		// that exact row, compared on the raw wire spelling so signed-zero
		// variants such as 23:30:+0 cannot slip through; every other zero
		// end stays an ordinary clock and fails the advance rule below.
		if row.Start == "23:30:00" && row.End == "00:00:00" {
			end = 24 * 60
		}
		if end <= start {
			return nil, incompatible("time series %d range %s-%s does not advance", row.ID, row.Start, row.End)
		}
		rows = append(rows, TimeSeriesRow{ID: row.ID, StartMinute: start, EndMinute: end})
	}
	return rows, nil
}

// parseClock parses the payload's HH:MM:SS clock into minutes from midnight.
// A terminal 24:00 is accepted only where allowTerminal is set.
func parseClock(value string, allowTerminal bool) (int, error) {
	parts := strings.Split(value, ":")
	if len(parts) != 3 || len(parts[0]) != 2 || len(parts[1]) != 2 || len(parts[2]) != 2 {
		return 0, incompatible("malformed clock %q", value)
	}
	hour, hourErr := strconv.Atoi(parts[0])
	minute, minuteErr := strconv.Atoi(parts[1])
	second, secondErr := strconv.Atoi(parts[2])
	if hourErr != nil || minuteErr != nil || secondErr != nil || hour < 0 || minute < 0 || second < 0 {
		return 0, incompatible("malformed clock %q", value)
	}
	if minute > 59 || second != 0 {
		return 0, incompatible("clock %q is not on a minute boundary", value)
	}
	if hour == 24 {
		if !allowTerminal || minute != 0 {
			return 0, incompatible("terminal clock %q is not allowed here", value)
		}
		return 24 * 60, nil
	}
	if hour > 23 {
		return 0, incompatible("clock %q is outside its day", value)
	}
	total := hour*60 + minute
	if total%30 != 0 {
		return 0, incompatible("clock %q is not on a half hour", value)
	}
	return total, nil
}
func parseDays(raw json.RawMessage, queues []QueueRow, series []TimeSeriesRow) ([]Day, error) {
	var wire []wireDay
	if err := json.Unmarshal(raw, &wire); err != nil {
		return nil, incompatible("decode active schedule: %v", err)
	}
	queueIDs := make(map[int64]bool, len(queues))
	for _, queue := range queues {
		queueIDs[queue.ID] = true
	}
	seriesIDs := make(map[int64]TimeSeriesRow, len(series))

	for _, row := range series {
		seriesIDs[row.ID] = row
	}

	days := make([]Day, 0, len(wire))
	labels := make(map[string]bool, len(wire))
	for index, entry := range wire {
		day, err := parseDay(entry, index, queueIDs, seriesIDs)
		if err != nil {
			return nil, err
		}
		if labels[day.Label] {
			return nil, incompatible("duplicate schedule day %s", day.Label)
		}
		labels[day.Label] = true
		days = append(days, day)
	}
	return days, nil
}

func parseDay(entry wireDay, index int, queueIDs map[int64]bool, seriesIDs map[int64]TimeSeriesRow) (Day, error) {
	from, err := time.Parse(time.RFC3339Nano, entry.From)
	if err != nil {
		return Day{}, incompatible("day %d from %q is not an instant", index, entry.From)
	}
	to, err := time.Parse(time.RFC3339Nano, entry.To)
	if err != nil {
		return Day{}, incompatible("day %d to %q is not an instant", index, entry.To)
	}
	localFrom := from.In(kyivLocation)
	label := localFrom.Format("2006-01-02")
	midnight := time.Date(localFrom.Year(), localFrom.Month(), localFrom.Day(), 0, 0, 0, 0, kyivLocation)
	if !localFrom.Equal(midnight) {
		return Day{}, incompatible("day %d from %q is not the Kyiv midnight of %s", index, entry.From, label)
	}
	localTo := to.In(kyivLocation)
	lastMinute := time.Date(localFrom.Year(), localFrom.Month(), localFrom.Day(), 23, 59, 0, 0, kyivLocation)
	if !localTo.Equal(lastMinute) {
		return Day{}, incompatible("day %d to %q does not end local day %s", index, entry.To, label)
	}
	next := time.Date(localFrom.Year(), localFrom.Month(), localFrom.Day()+1, 0, 0, 0, 0, kyivLocation)

	series := entry.Series
	if len(entry.Schedules) > 0 {
		if len(series) > 0 {
			return Day{}, incompatible("day %d carries both series and schedules", index)
		}
		series = entry.Schedules
	}

	cells := make([]Cell, 0, len(series))
	seen := make(map[[2]int64]CellType, len(series))
	for _, row := range series {
		if !queueIDs[row.OutageQueueID] {
			return Day{}, incompatible("day %d series references unknown outage queue %d", index, row.OutageQueueID)
		}
		if _, ok := seriesIDs[row.TimeSeriesID]; !ok {
			return Day{}, incompatible("day %d series references unknown time series %d", index, row.TimeSeriesID)
		}
		marker := CellType(row.Type)
		if _, ok := marker.Certainty(); !ok {
			return Day{}, incompatible("day %d series has unverified type %q", index, row.Type)
		}
		key := [2]int64{row.OutageQueueID, row.TimeSeriesID}
		if prior, exists := seen[key]; exists {
			if prior != marker {
				return Day{}, incompatible("day %d has conflicting duplicate cell queue %d time series %d", index, row.OutageQueueID, row.TimeSeriesID)
			}
			continue
		}
		seen[key] = marker
		cells = append(cells, Cell{QueueID: row.OutageQueueID, TimeSeriesID: row.TimeSeriesID, Type: marker})
	}

	return Day{
		Label:    label,
		From:     midnight.UTC(),
		To:       lastMinute.UTC(),
		Duration: next.Sub(midnight),
		Cells:    cells,
	}, nil
}

// requireExactNumber accepts only the exact JSON number spelling of want. A
// quoted, fractional, null, or absent value is not the observed contract.
func requireExactNumber(raw json.RawMessage, want int) error {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || string(trimmed) == "null" {
		return fmt.Errorf("missing numeric value %d", want)
	}
	if string(trimmed) != fmt.Sprint(want) {
		return fmt.Errorf("unexpected numeric value %s, want %d", trimmed, want)
	}
	return nil
}
