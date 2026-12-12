package app

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/clock"
	"energy-mk/internal/logging"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
)

var diagnosticTestNow = time.Date(2026, time.December, 2, 12, 0, 0, 0, time.UTC)

func newDiagnosticTestLogger(t *testing.T, level string) (*sourceDiagnostics, *bytes.Buffer, *clock.FakeClock) {
	t.Helper()
	var buf bytes.Buffer
	log, err := logging.New(&buf, level)
	if err != nil {
		t.Fatalf("logging.New(%q): %v", level, err)
	}
	clk := clock.NewFakeClock(diagnosticTestNow)
	return newSourceDiagnostics(log, clk), &buf, clk
}

func decodeDiagnosticRecords(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()
	var records []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		if line == "" {
			continue
		}
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("decode diagnostic record %q: %v", line, err)
		}
		records = append(records, record)
	}
	return records
}

func diagnosticTestResult() OperatorResult {
	return OperatorResult{
		Source:      "official",
		Region:      "mykolaiv",
		Operator:    "mykolaivoblenergo",
		Role:        source.OperatorRolePrimary,
		FetchedAt:   diagnosticTestNow,
		Snapshots:   []model.Snapshot{{DateLabel: "2026-12-02"}},
		Diagnostics: []string{"raw operator page body"},
	}
}

func diagnosticTestFailure(class error) OperatorFailure {
	return OperatorFailure{
		Source:   "official",
		Region:   "mykolaiv",
		Operator: "mykolaivoblenergo",
		Role:     source.OperatorRolePrimary,
		Err:      class,
	}
}
func diagnosticPollResult(region model.RegionID, role source.OperatorRole, usable, suspended bool) OperatorResult {
	result := OperatorResult{
		Source:    "official",
		Region:    region,
		Operator:  model.OperatorID("operator-" + string(region)),
		Role:      role,
		FetchedAt: diagnosticTestNow,
		Suspended: suspended,
	}
	if usable {
		result.Snapshots = []model.Snapshot{{DateLabel: "2026-12-02", State: model.StateScheduled}}
	}
	return result
}

func diagnosticPollFailure(region model.RegionID, role source.OperatorRole) OperatorFailure {
	return OperatorFailure{
		Source:   "official",
		Region:   region,
		Operator: model.OperatorID("operator-" + string(region)),
		Role:     role,
		Err:      apperr.ErrSourceUnavailable,
	}
}

// pollRoundSummary returns the single round-summary record and its raw JSON.
func pollRoundSummary(t *testing.T, buf *bytes.Buffer) (map[string]any, json.RawMessage) {
	t.Helper()
	var (
		found map[string]any
		raw   json.RawMessage
		count int
	)
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		if line == "" {
			continue
		}
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("decode diagnostic record %q: %v", line, err)
		}
		if record["msg"] != msgPollRound {
			continue
		}
		count++
		found = record
		raw = json.RawMessage(line)
	}
	if count != 1 {
		t.Fatalf("got %d %q records, want exactly 1", count, msgPollRound)
	}
	return found, raw
}

// pollRoundCountsOrder returns the region keys and per-region role keys in
// their emitted order.
func pollRoundCountsOrder(t *testing.T, raw json.RawMessage) ([]string, map[string][]string) {
	t.Helper()
	var record struct {
		Counts json.RawMessage `json:"counts"`
	}
	if err := json.Unmarshal(raw, &record); err != nil {
		t.Fatalf("decode round summary: %v", err)
	}
	dec := json.NewDecoder(bytes.NewReader(record.Counts))
	if token, err := dec.Token(); err != nil || token != json.Delim('{') {
		t.Fatalf("counts opening token = %v, err = %v, want '{'", token, err)
	}
	var regions []string
	roles := make(map[string][]string)
	for dec.More() {
		token, err := dec.Token()
		if err != nil {
			t.Fatalf("decode counts region: %v", err)
		}
		region, ok := token.(string)
		if !ok {
			t.Fatalf("counts region key = %v, want string", token)
		}
		regions = append(regions, region)
		if token, err := dec.Token(); err != nil || token != json.Delim('{') {
			t.Fatalf("counts region %q opening token = %v, err = %v, want '{'", region, token, err)
		}
		for dec.More() {
			token, err := dec.Token()
			if err != nil {
				t.Fatalf("decode counts role: %v", err)
			}
			role, ok := token.(string)
			if !ok {
				t.Fatalf("counts role key = %v, want string", token)
			}
			roles[region] = append(roles[region], role)
			var discard json.RawMessage
			if err := dec.Decode(&discard); err != nil {
				t.Fatalf("decode counts role %q body: %v", role, err)
			}
		}
		if token, err := dec.Token(); err != nil || token != json.Delim('}') {
			t.Fatalf("counts region %q closing token = %v, err = %v, want '}'", region, token, err)
		}
	}
	return regions, roles
}

func TestPollRoundEmitsSingleSummaryWithCountsPerRegionAndRole(t *testing.T) {
	d, buf, _ := newDiagnosticTestLogger(t, "debug")

	d.PollRound(OperatorPollRound{
		StartedAt: diagnosticTestNow,
		Results: []OperatorResult{
			diagnosticPollResult("dnipro", source.OperatorRolePrimary, true, false),
			diagnosticPollResult("dnipro", source.OperatorRolePrimary, false, true),
			diagnosticPollResult("dnipro", source.OperatorRoleFallback, true, false),
			diagnosticPollResult("mykolaiv", source.OperatorRoleFallback, false, true),
		},
		Failures: []OperatorFailure{
			diagnosticPollFailure("dnipro", source.OperatorRolePrimary),
			diagnosticPollFailure("mykolaiv", source.OperatorRolePrimary),
		},
	}, 2*time.Second)

	if got := len(decodeDiagnosticRecords(t, buf)); got != 1 {
		t.Fatalf("PollRound emitted %d records, want exactly 1", got)
	}
	summary, raw := pollRoundSummary(t, buf)
	if got, ok := summary["duration_ms"].(float64); !ok || got != 2000 {
		t.Fatalf("duration_ms = %v, want 2000", summary["duration_ms"])
	}
	if _, ok := summary["started_at"].(string); !ok {
		t.Fatalf("started_at = %v, want a timestamp", summary["started_at"])
	}

	counts, ok := summary["counts"].(map[string]any)
	if !ok {
		t.Fatalf("counts = %v, want a nested group", summary["counts"])
	}
	want := map[string]map[string]map[string]int{
		"dnipro": {
			"primary":  {"accepted": 2, "failed": 1, "suspended": 1, "unusable": 1},
			"fallback": {"accepted": 1, "failed": 0, "suspended": 0, "unusable": 0},
		},
		"mykolaiv": {
			"primary":  {"accepted": 0, "failed": 1, "suspended": 0, "unusable": 0},
			"fallback": {"accepted": 1, "failed": 0, "suspended": 1, "unusable": 1},
		},
	}
	if len(counts) != len(want) {
		t.Fatalf("counts regions = %v, want %v", counts, want)
	}
	for region, wantRoles := range want {
		gotRoles, ok := counts[region].(map[string]any)
		if !ok {
			t.Fatalf("counts[%q] = %v, want a role group", region, counts[region])
		}
		if len(gotRoles) != len(wantRoles) {
			t.Fatalf("counts[%q] roles = %v, want %v", region, gotRoles, wantRoles)
		}
		for role, wantCounts := range wantRoles {
			gotCounts, ok := gotRoles[role].(map[string]any)
			if !ok || len(gotCounts) != 4 {
				t.Fatalf("counts[%q][%q] = %v, want four counts", region, role, gotRoles[role])
			}
			for key, wantValue := range wantCounts {
				if gotCounts[key] != float64(wantValue) {
					t.Fatalf("counts[%q][%q][%q] = %v, want %d", region, role, key, gotCounts[key], wantValue)
				}
			}
		}
	}

	regions, roles := pollRoundCountsOrder(t, raw)
	if len(regions) != 2 || regions[0] != "dnipro" || regions[1] != "mykolaiv" {
		t.Fatalf("counts region order = %v, want [dnipro mykolaiv]", regions)
	}
	for region, wantRoles := range map[string][]string{
		"dnipro":   {"fallback", "primary"},
		"mykolaiv": {"fallback", "primary"},
	} {
		if len(roles[region]) != len(wantRoles) || roles[region][0] != wantRoles[0] || roles[region][1] != wantRoles[1] {
			t.Fatalf("counts[%q] role order = %v, want %v", region, roles[region], wantRoles)
		}
	}
}

func TestPollRoundEmitsSummaryWithoutOutcomes(t *testing.T) {
	d, buf, _ := newDiagnosticTestLogger(t, "debug")

	d.PollRound(OperatorPollRound{StartedAt: diagnosticTestNow}, time.Second)

	if got := len(decodeDiagnosticRecords(t, buf)); got != 1 {
		t.Fatalf("empty round emitted %d records, want exactly 1", got)
	}
	summary, _ := pollRoundSummary(t, buf)
	counts, ok := summary["counts"].(map[string]any)
	if !ok {
		t.Fatalf("counts = %v, want an empty group", summary["counts"])
	}
	if len(counts) != 0 {
		t.Fatalf("counts = %v, want an empty group", counts)
	}
}

func TestSourceDiagnosticsPollRoundEmitsAtDebug(t *testing.T) {
	d, buf, _ := newDiagnosticTestLogger(t, "debug")

	d.PollRound(OperatorPollRound{
		StartedAt: diagnosticTestNow,
		Results:   []OperatorResult{diagnosticTestResult()},
		Failures:  []OperatorFailure{diagnosticTestFailure(apperr.ErrSourceUnavailable)},
	}, 2*time.Second)

	records := decodeDiagnosticRecords(t, buf)
	if len(records) == 0 {
		t.Fatal("PollRound emitted no record at debug")
	}
	found := false
	for _, record := range records {
		if record["msg"] != "schedule poll round completed" {
			continue
		}
		found = true
		if record["level"] != "DEBUG" {
			t.Fatalf("round record level = %v, want DEBUG", record["level"])
		}
	}
	if !found {
		t.Fatalf("no schedule poll round completed record in %v", records)
	}
}

func TestSourceDiagnosticsSilentAtInfo(t *testing.T) {
	d, buf, _ := newDiagnosticTestLogger(t, "info")

	d.PollRound(OperatorPollRound{
		StartedAt: diagnosticTestNow,
		Results:   []OperatorResult{diagnosticTestResult()},
		Failures:  []OperatorFailure{diagnosticTestFailure(apperr.ErrSourceUnavailable)},
	}, time.Second)
	d.OperatorOutcome(diagnosticTestResult())
	d.OperatorFailure(diagnosticTestFailure(apperr.ErrSourceUnavailable))
	d.Selection("mykolaiv", "official", "miyinvertor", source.OperatorRoleFallback, 2, "fallback_after_primary_failure", "source_unavailable")
	d.SelectionUnavailable(apperr.ErrSourceUnavailable)
	d.FreshnessSweep(diagnosticTestNow)
	d.Freshness(freshnessObservation{
		Source:         "official",
		Region:         "mykolaiv",
		Operator:       "mykolaivoblenergo",
		Queue:          "1.1",
		DateLabel:      "2026-12-02",
		Usable:         true,
		Reason:         "fresh_valid",
		EvaluatedAt:    diagnosticTestNow,
		LastSuccessAt:  diagnosticTestNow,
		HasLastSuccess: true,
	})
	d.Evidence(evidenceObservation{
		Source:        "official",
		Region:        "mykolaiv",
		Operator:      "mykolaivoblenergo",
		ObservedState: "clear",
		GAVState:      "clear",
		SGAVState:     "clear",
		EvaluatedAt:   diagnosticTestNow,
	})

	if buf.Len() != 0 {
		t.Fatalf("info level emitted diagnostics: %s", buf.String())
	}
}

func TestSourceDiagnosticsOperatorOutcomeSuppressesRepeats(t *testing.T) {
	d, buf, _ := newDiagnosticTestLogger(t, "debug")

	d.OperatorOutcome(diagnosticTestResult())
	d.OperatorOutcome(diagnosticTestResult())
	if got := len(decodeDiagnosticRecords(t, buf)); got != 1 {
		t.Fatalf("repeated unchanged outcome emitted %d records, want 1", got)
	}

	buf.Reset()
	d.OperatorOutcome(diagnosticTestResult())
	if got := len(decodeDiagnosticRecords(t, buf)); got != 0 {
		t.Fatalf("unchanged outcome after reset emitted %d records, want 0", got)
	}

	d.OperatorFailure(diagnosticTestFailure(apperr.ErrRateLimited))
	records := decodeDiagnosticRecords(t, buf)
	if len(records) != 1 {
		t.Fatalf("changed outcome emitted %d records, want 1", len(records))
	}
	if records[0]["outcome"] != "failed" {
		t.Fatalf("changed outcome record = %v, want outcome failed", records[0])
	}
}

func TestSourceDiagnosticsNilReceiverAndNilDependencies(t *testing.T) {
	var nilDiagnostics *sourceDiagnostics
	nilDiagnostics.PollRound(OperatorPollRound{}, 0)
	nilDiagnostics.OperatorOutcome(OperatorResult{})
	nilDiagnostics.OperatorFailure(OperatorFailure{})
	nilDiagnostics.Selection("", "", "", "", 0, "", "")
	nilDiagnostics.SelectionUnavailable(errors.New("boom"))
	nilDiagnostics.FreshnessSweep(diagnosticTestNow)
	nilDiagnostics.Freshness(freshnessObservation{})
	nilDiagnostics.Evidence(evidenceObservation{})

	d := newSourceDiagnostics(nil, nil)
	d.OperatorOutcome(diagnosticTestResult())
	d.FreshnessSweep(diagnosticTestNow)
	d.Evidence(evidenceObservation{})
}

func diagnosticRecordKeys(t *testing.T, record map[string]any) []string {
	t.Helper()
	keys := make([]string, 0, len(record))
	for key := range record {
		keys = append(keys, key)
	}
	return keys
}

const diagnosticSecret = "payload page body token=abc chat_id=42 user_id=7 profile_id=9 catalogue row Alpha problem"

func TestSourceDiagnosticsRecordsOnlyAllowlistedSafeAttributes(t *testing.T) {
	rawErr := errors.New(diagnosticSecret)
	d, buf, _ := newDiagnosticTestLogger(t, "debug")

	emitters := map[string]func(){
		"poll round": func() {
			d.PollRound(OperatorPollRound{
				StartedAt: diagnosticTestNow,
				Results:   []OperatorResult{diagnosticTestResult()},
				Failures:  []OperatorFailure{diagnosticTestFailure(rawErr)},
			}, time.Second)
		},
		"operator outcome": func() { d.OperatorOutcome(diagnosticTestResult()) },
		"operator failure": func() { d.OperatorFailure(diagnosticTestFailure(rawErr)) },
		"selection": func() {
			d.Selection("mykolaiv", "official", "miyinvertor", source.OperatorRoleFallback, 3, "fallback_after_primary_failure", diagnosticSecret)
		},
		"selection unavailable": func() { d.SelectionUnavailable(rawErr) },
		"freshness": func() {
			d.Freshness(freshnessObservation{
				Source: "official", Region: "mykolaiv", Operator: "mykolaivoblenergo",
				Queue: "1.1", DateLabel: "2026-12-02", Usable: false,
				Reason:      diagnosticSecret,
				EvaluatedAt: diagnosticTestNow,
				MaxAge:      time.Minute,
			})
		},
		"evidence": func() {
			d.Evidence(evidenceObservation{
				Source: "official", Region: "mykolaiv", Operator: "mykolaivoblenergo",
				ObservedState: diagnosticSecret, ObservedReason: diagnosticSecret,
				GAVState: diagnosticSecret, GAVReason: diagnosticSecret,
				SGAVState: diagnosticSecret, SGAVReason: diagnosticSecret,
				RetainedState: diagnosticSecret, RetainedKnown: true,
				EvaluatedAt: diagnosticTestNow,
			})
		},
	}
	for name, emit := range emitters {
		buf.Reset()
		emit()
		records := decodeDiagnosticRecords(t, buf)
		if len(records) == 0 {
			t.Fatalf("%s emitted no record", name)
		}
		for _, record := range records {
			for _, key := range diagnosticRecordKeys(t, record) {
				if key == "level" || key == "msg" || key == "time" {
					continue
				}
				if _, ok := diagnosticAttributeKeys[diagKey(key)]; !ok {
					t.Fatalf("%s record key %q is outside the allowlist: %v", name, key, record)
				}
			}
			encoded, err := json.Marshal(record)
			if err != nil {
				t.Fatalf("marshal %s record: %v", name, err)
			}
			text := string(encoded)
			if strings.Contains(text, "payload page body") || strings.Contains(text, "chat_id") ||
				strings.Contains(text, "user_id") || strings.Contains(text, "profile_id") ||
				strings.Contains(text, "Alpha") || strings.Contains(text, "token=abc") {
				t.Fatalf("%s record leaked sensitive text: %s", name, text)
			}
			if strings.Contains(text, "0001-01-01T00:00:00") {
				t.Fatalf("%s record marshaled a zero instant: %s", name, text)
			}
		}
	}
}

func TestSourceDiagnosticsUnknownTimestampUsesKnownFlag(t *testing.T) {
	d, buf, _ := newDiagnosticTestLogger(t, "debug")

	d.Freshness(freshnessObservation{
		Source: "official", Region: "mykolaiv", Operator: "mykolaivoblenergo",
		Queue: "1.1", DateLabel: "2026-12-02", Usable: true,
		Reason:      "fresh_valid",
		EvaluatedAt: diagnosticTestNow,
	})
	records := decodeDiagnosticRecords(t, buf)
	if len(records) != 1 {
		t.Fatalf("got %d freshness records, want 1", len(records))
	}
	if _, ok := records[0]["last_success_at"]; ok {
		t.Fatalf("unknown last_success_at was emitted: %v", records[0])
	}
	if known, _ := records[0]["last_success_at_known"].(bool); known {
		t.Fatalf("last_success_at_known = %v, want false", records[0]["last_success_at_known"])
	}

	buf.Reset()
	d.Evidence(evidenceObservation{
		Source: "official", Region: "mykolaiv", Operator: "mykolaivoblenergo",
		ObservedState: "unknown", GAVState: "unknown", SGAVState: "unknown",
		RetainedKnown: false,
	})
	records = decodeDiagnosticRecords(t, buf)
	if len(records) != 1 {
		t.Fatalf("got %d evidence records, want 1", len(records))
	}
	for _, key := range []string{"gav_observed_at", "sgav_observed_at", "evaluated_at"} {
		if _, ok := records[0][key]; ok {
			t.Fatalf("unknown %s was emitted: %v", key, records[0])
		}
	}
	if retained, ok := records[0]["retained_emergency_state"]; ok {
		t.Fatalf("unknown retained state was emitted: %v", retained)
	}
	if known, _ := records[0]["retained_state_known"].(bool); known {
		t.Fatalf("retained_state_known = %v, want false", records[0]["retained_state_known"])
	}
}

func kyivDateLabel(t *testing.T, now time.Time, offsetDays int) string {
	t.Helper()
	loc, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		t.Fatalf("load Europe/Kyiv: %v", err)
	}
	return now.In(loc).AddDate(0, 0, offsetDays).Format(time.DateOnly)
}

func TestFreshnessScopeDropsOutOfWindowLabels(t *testing.T) {
	d, buf, _ := newDiagnosticTestLogger(t, "debug")

	for _, offset := range []int{-2, 2, -30, 30} {
		d.Freshness(freshnessObservation{
			Source: "official", Region: "mykolaiv", Operator: "mykolaivoblenergo",
			Queue: "1.1", DateLabel: kyivDateLabel(t, diagnosticTestNow, offset),
			Usable: true, Reason: "fresh_valid", EvaluatedAt: diagnosticTestNow,
		})
	}
	if buf.Len() != 0 {
		t.Fatalf("out-of-window labels emitted: %s", buf.String())
	}
	d.mu.Lock()
	size := len(d.freshness)
	d.mu.Unlock()
	if size != 0 {
		t.Fatalf("retained %d out-of-window freshness scopes, want 0", size)
	}
}

func TestFreshnessScopeNeverExceedsCap(t *testing.T) {
	d, _, clk := newDiagnosticTestLogger(t, "debug")
	label := kyivDateLabel(t, diagnosticTestNow, 0)

	for index := 0; index < freshnessScopeMaxEntries+900; index++ {
		clk.Advance(time.Millisecond)
		d.Freshness(freshnessObservation{
			Source:      "official",
			Region:      "mykolaiv",
			Operator:    model.OperatorID("operator"),
			Queue:       model.QueueKey("queue-" + itoa(index)),
			DateLabel:   label,
			Usable:      index%2 == 0,
			Reason:      "fresh_valid",
			EvaluatedAt: clk.Now(),
		})
		d.mu.Lock()
		size := len(d.freshness)
		d.mu.Unlock()
		if size > freshnessScopeMaxEntries {
			t.Fatalf("freshness cache size %d exceeds cap %d", size, freshnessScopeMaxEntries)
		}
	}
}

func itoa(value int) string {
	if value == 0 {
		return "0"
	}
	var digits [20]byte
	position := len(digits)
	for value > 0 {
		position--
		digits[position] = byte('0' + value%10)
		value /= 10
	}
	return string(digits[position:])
}

func TestFreshnessDroppedScopeIsFirstObservation(t *testing.T) {
	d, buf, clk := newDiagnosticTestLogger(t, "debug")
	label := kyivDateLabel(t, diagnosticTestNow, 0)

	// Fill the cache to the cap, oldest first.
	for index := 0; index < freshnessScopeMaxEntries; index++ {
		clk.Advance(time.Millisecond)
		d.Freshness(freshnessObservation{
			Source: "official", Region: "mykolaiv", Operator: "mykolaivoblenergo",
			Queue: model.QueueKey("queue-" + itoa(index)), DateLabel: label,
			Usable: true, Reason: "fresh_valid", EvaluatedAt: clk.Now(),
		})
	}
	buf.Reset()

	// One more distinct scope evicts the least-recently-seen entry.
	clk.Advance(time.Millisecond)
	d.Freshness(freshnessObservation{
		Source: "official", Region: "mykolaiv", Operator: "mykolaivoblenergo",
		Queue: "queue-new", DateLabel: label,
		Usable: true, Reason: "fresh_valid", EvaluatedAt: clk.Now(),
	})
	buf.Reset()

	// The evicted scope's changed verdict is an explicit first observation.
	clk.Advance(time.Millisecond)
	d.Freshness(freshnessObservation{
		Source: "official", Region: "mykolaiv", Operator: "mykolaivoblenergo",
		Queue: "queue-0", DateLabel: label,
		Usable: false, Reason: "fetch_recency", EvaluatedAt: clk.Now(),
	})
	records := decodeDiagnosticRecords(t, buf)
	if len(records) != 1 {
		t.Fatalf("got %d records for dropped scope, want 1", len(records))
	}
	if first, _ := records[0]["first_observation"].(bool); !first {
		t.Fatalf("first_observation = %v, want true", records[0]["first_observation"])
	}
	if _, ok := records[0]["previous_usable"]; ok {
		t.Fatalf("dropped scope claimed a previous state: %v", records[0])
	}
}

func TestFreshnessEmitsOneExpiryAndOneRecovery(t *testing.T) {
	d, buf, clk := newDiagnosticTestLogger(t, "debug")
	obs := freshnessObservation{
		Source: "official", Region: "mykolaiv", Operator: "mykolaivoblenergo",
		Queue: "1.1", DateLabel: "2026-12-02", Usable: true,
		Reason: "fresh_valid", EvaluatedAt: clk.Now(),
		LastSuccessAt: clk.Now(), HasLastSuccess: true,
	}
	d.Freshness(obs)
	if got := len(decodeDiagnosticRecords(t, buf)); got != 1 {
		t.Fatalf("first observation emitted %d records, want 1", got)
	}
	if first, _ := decodeDiagnosticRecords(t, buf)[0]["first_observation"].(bool); !first {
		t.Fatal("first observation did not set first_observation")
	}

	buf.Reset()
	obs.Usable = false
	obs.Reason = "fetch_recency"
	obs.Age = 2 * time.Hour
	obs.HasAge = true
	d.Freshness(obs)
	records := decodeDiagnosticRecords(t, buf)
	if len(records) != 1 {
		t.Fatalf("expiry emitted %d records, want 1", len(records))
	}
	if first, _ := records[0]["first_observation"].(bool); first {
		t.Fatal("expiry claimed a first observation")
	}
	if records[0]["reason"] != "fetch_recency" {
		t.Fatalf("expiry reason = %v, want fetch_recency", records[0]["reason"])
	}

	buf.Reset()
	d.Freshness(obs)
	if got := len(decodeDiagnosticRecords(t, buf)); got != 0 {
		t.Fatalf("repeated stale emitted %d records, want 0", got)
	}

	obs.Usable = true
	obs.Reason = "fresh_valid"
	d.Freshness(obs)
	records = decodeDiagnosticRecords(t, buf)
	if len(records) != 1 {
		t.Fatalf("recovery emitted %d records, want 1", len(records))
	}
	if usable, _ := records[0]["usable"].(bool); !usable {
		t.Fatal("recovery did not report usable")
	}
	d.Freshness(obs)
	if got := len(decodeDiagnosticRecords(t, buf)); got != 1 {
		t.Fatalf("repeat recovery emitted %d records, want 1", got)
	}
}

func TestSelectionEmitsOnlyOnChangeAndSkipsCancellation(t *testing.T) {
	d, buf, _ := newDiagnosticTestLogger(t, "debug")

	d.Selection("mykolaiv", "official", "official", source.OperatorRolePrimary, 1, "primary_selected", "")
	if buf.Len() != 0 {
		t.Fatalf("same-target selection emitted: %s", buf.String())
	}
	d.Selection("mykolaiv", "official", "miyinvertor", source.OperatorRoleFallback, 2, "fallback_after_primary_failure", "source_unavailable")
	records := decodeDiagnosticRecords(t, buf)
	if len(records) != 1 || records[0]["previous_source"] != "official" || records[0]["source"] != "miyinvertor" {
		t.Fatalf("selection records = %v", records)
	}

	buf.Reset()
	d.SelectionUnavailable(context.Canceled)
	if buf.Len() != 0 {
		t.Fatalf("cancelled selection unavailable emitted: %s", buf.String())
	}
	d.SelectionUnavailable(errors.New(diagnosticSecret))
	records = decodeDiagnosticRecords(t, buf)
	if len(records) != 1 || records[0]["msg"] != "selection_commit_unavailable" {
		t.Fatalf("selection unavailable records = %v", records)
	}
	for _, key := range []string{"region", "previous_source", "source", "role", "epoch"} {
		if _, ok := records[0][key]; ok {
			t.Fatalf("selection unavailable record carried non-class field %q: %v", key, records[0])
		}
	}
	if _, ok := records[0]["error_class"]; !ok {
		t.Fatalf("selection unavailable record omitted error_class: %v", records[0])
	}
}

// TestDebugLoggerKeepsDiagnosticAndOperationalRecordsDistinct proves the
// debug transition diagnostic and the operational record coexist at the same
// logger without either message being duplicated.
func TestDebugLoggerKeepsDiagnosticAndOperationalRecordsDistinct(t *testing.T) {
	d, buf, _ := newDiagnosticTestLogger(t, "debug")

	d.Selection("mykolaiv", "official", "miyinvertor", source.OperatorRoleFallback, 2, "fallback_after_primary_failure", "source_unavailable")
	logging.Emit(d.log, slog.LevelInfo, logging.MsgSourceSwitchCommitted,
		logging.Component("pipeline"),
		logging.Stage("select"),
		logging.Region("mykolaiv"),
		logging.PreviousSource("official"),
		logging.Source("miyinvertor"),
		logging.Role("fallback"),
		logging.Reason("fallback_after_primary_failure"),
		logging.Epoch(2),
	)

	records := decodeDiagnosticRecords(t, buf)
	if len(records) != 2 {
		t.Fatalf("records = %d, want exactly 2: %v", len(records), records)
	}
	byMessage := make(map[string]map[string]any, len(records))
	for _, record := range records {
		message, _ := record["msg"].(string)
		if _, exists := byMessage[message]; exists {
			t.Fatalf("message %q duplicated: %v", message, records)
		}
		byMessage[message] = record
	}
	diagnostic, ok := byMessage["schedule source selection changed"]
	if !ok || diagnostic["level"] != "DEBUG" {
		t.Fatalf("missing debug selection diagnostic: %v", records)
	}
	operational, ok := byMessage[logging.MsgSourceSwitchCommitted]
	if !ok || operational["level"] != "INFO" {
		t.Fatalf("missing info operational record: %v", records)
	}
	if operational["region"] != "mykolaiv" || operational["previous_source"] != "official" ||
		operational["source"] != "miyinvertor" || operational["role"] != "fallback" ||
		operational["reason"] != "fallback_after_primary_failure" {
		t.Fatalf("operational attribution = %v", operational)
	}
}
