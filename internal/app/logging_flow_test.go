package app

import (
	"bytes"
	"context"
	"encoding/json"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/logging"
	"energy-mk/internal/source/offenergy"
)

// decodeLogRecords returns the structured records of one encoding as maps, so
// a JSON and a text run can be compared field by field instead of by spelling.
func decodeLogRecords(t *testing.T, text, format string) []map[string]any {
	t.Helper()
	var records []map[string]any
	if format == "json" {
		decoder := json.NewDecoder(strings.NewReader(text))
		for decoder.More() {
			var record map[string]any
			if err := decoder.Decode(&record); err != nil {
				t.Fatalf("decode json record: %v", err)
			}
			for key, value := range record {
				if text, ok := value.(string); ok {
					record[key] = normalizeLogValue(text)
				}
			}
			records = append(records, record)
		}
		return records
	}
	for _, line := range strings.Split(strings.TrimSpace(text), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		records = append(records, decodeTextRecord(t, line))
	}
	return records
}

// decodeTextRecord parses one slog text line. Values that are numbers become
// float64 like their JSON counterparts; quoted strings are unquoted.
func decodeTextRecord(t *testing.T, line string) map[string]any {
	t.Helper()
	record := make(map[string]any)
	for i := 0; i < len(line); {
		for i < len(line) && line[i] == ' ' {
			i++
		}
		if i == len(line) {
			break
		}
		eq := strings.IndexByte(line[i:], '=')
		if eq < 0 {
			t.Fatalf("text record token without '=': %q", line[i:])
		}
		key := line[i : i+eq]
		i += eq + 1
		var value string
		if i < len(line) && line[i] == '"' {
			end := i + 1
			for end < len(line) {
				if line[end] == '\\' {
					end += 2
					continue
				}
				if line[end] == '"' {
					break
				}
				end++
			}
			if end >= len(line) {
				t.Fatalf("unterminated quoted value in %q", line[i:])
			}
			unquoted, err := strconv.Unquote(line[i : end+1])
			if err != nil {
				t.Fatalf("unquote %q: %v", line[i:end+1], err)
			}
			value = unquoted
			i = end + 1
		} else {
			end := i
			for end < len(line) && line[end] != ' ' {
				end++
			}
			value = line[i:end]
			i = end
		}
		record[key] = normalizeLogValue(value)
	}
	return record
}

// normalizeLogValue gives both encodings the same scalar domain. slog's text
// handler writes booleans and numbers unquoted and does not quote numeric- or
// boolean-looking strings, so a text token such as retained_state_known=true or
// queue=1.1 is spelling-identical whether the attribute was a bool, a number, or
// a string. Applying the same normalization to JSON string values mirrors that
// inherent text-encoding ambiguity instead of reporting it as a field
// difference; field presence, names, and non-ambiguous values are still compared.
func normalizeLogValue(value string) any {
	if value == "true" || value == "false" {
		return value == "true"
	}
	if number, err := strconv.ParseFloat(value, 64); err == nil {
		return number
	}
	return value
}

// recordsWithMessage selects generated records by their fixed message.
func recordsWithMessage(records []map[string]any, message string) []map[string]any {
	var matched []map[string]any
	for _, record := range records {
		if record["msg"] == message {
			matched = append(matched, record)
		}
	}
	return matched
}

// recordsWithReason selects records by their bounded reason field.
func recordsWithReason(records []map[string]any, reason string) []map[string]any {
	var matched []map[string]any
	for _, record := range records {
		if record["reason"] == reason {
			matched = append(matched, record)
		}
	}
	return matched
}

// withoutTime removes the fields that legitimately differ between two
// encodings of the same event: the record stamp and the text handler's
// fixed-millisecond rendering of stored RFC3339 timestamps.
func withoutTime(records []map[string]any) []map[string]any {
	stripped := make([]map[string]any, len(records))
	for index, record := range records {
		copy := make(map[string]any, len(record))
		for key, value := range record {
			if key == "time" {
				continue
			}
			if text, ok := value.(string); ok {
				if at, err := time.Parse(time.RFC3339Nano, text); err == nil {
					value = at.UTC().Format(time.RFC3339Nano)
				}
			}
			copy[key] = value
		}
		stripped[index] = copy
	}
	return stripped
}

// primaryPollRecords runs one real Mykolaiv round against the usable official
// primary and returns the parsed records for one encoding and level.
func primaryPollRecords(t *testing.T, format, level string) []map[string]any {
	t.Helper()
	f := newReliabilityFixture(t)
	var out bytes.Buffer
	log, err := logging.New(&out, level, format)
	if err != nil {
		t.Fatalf("logger: %v", err)
	}
	f.poller.logger = log
	f.poller.diagnostics = newSourceDiagnostics(log, f.now)
	if round := f.poller.PollScope(context.Background(), RefreshScope{Region: "mykolaiv"}); round.Err != nil {
		t.Fatalf("primary round: %v", round.Err)
	}
	return decodeLogRecords(t, out.String(), format)
}

// TestPrimarySuccessContentChangeAcrossLevelsAndEncodings proves a usable
// primary reports the committed content change at INFO, keeps the routine
// evidence detail at DEBUG for INFO and above, adds no TRACE copy, and writes
// the same parsed records in JSON and text.
func TestPrimarySuccessContentChangeAcrossLevelsAndEncodings(t *testing.T) {
	for _, level := range []string{"info", "debug", "trace"} {
		t.Run(level, func(t *testing.T) {
			var byFormat [2][]map[string]any
			for index, format := range []string{"json", "text"} {
				records := primaryPollRecords(t, format, level)
				for _, record := range records {
					if record["level"] == "TRACE" {
						t.Fatalf("%s/%s emitted routine TRACE detail: %v", format, level, record)
					}
				}
				content := recordsWithMessage(records, logging.MsgContentChanged)
				if len(content) != 1 || content[0]["level"] != "INFO" || content[0]["component"] != "poller" {
					t.Fatalf("%s/%s content change records = %v", format, level, content)
				}
				evidence := recordsWithMessage(records, "schedule emergency evidence changed")
				wantEvidence := 1
				if level == "info" {
					wantEvidence = 0
				}
				if len(evidence) != wantEvidence {
					t.Fatalf("%s/%s evidence records = %d, want %d: %v", format, level, len(evidence), wantEvidence, records)
				}
				for _, record := range evidence {
					if record["level"] != "DEBUG" || record["source"] != "official" || record["operator"] != string(offenergy.Operator) {
						t.Fatalf("%s/%s evidence severity or scope changed: %v", format, level, record)
					}
				}
				// INFO suppresses every DEBUG detail, so the committed change
				// is the only record. DEBUG and TRACE add bounded evidence and
				// per-queue revision detail, still without a TRACE record.
				if level == "info" && len(records) != 1 {
					t.Fatalf("%s/%s records = %d, want 1: %v", format, level, len(records), records)
				}
				byFormat[index] = records
			}
			jsonRecords, textRecords := withoutTime(byFormat[0]), withoutTime(byFormat[1])
			if len(jsonRecords) != len(textRecords) {
				t.Fatalf("%s record counts differ: json=%d text=%d", level, len(jsonRecords), len(textRecords))
			}
			for index := range jsonRecords {
				for key, want := range jsonRecords[index] {
					if got := textRecords[index][key]; !reflect.DeepEqual(want, got) {
						t.Fatalf("%s record %d field %q: json=%v text=%v", level, index, key, want, got)
					}
				}
				if len(textRecords[index]) != len(jsonRecords[index]) {
					t.Fatalf("%s record %d field sets differ: json=%v text=%v", level, index, jsonRecords[index], textRecords[index])
				}
			}
		})
	}
}
