package store_test

import (
	"encoding/json"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/logging"
)

type txReport struct {
	output, stage, outcome, rollback, class string
	poolTimeout                             bool
}

func transactionMatrix(t *testing.T, name string, run func(*testing.T, string, string) txReport) {
	t.Helper()
	for _, level := range []string{"info", "debug", "trace"} {
		t.Run(name+"/"+level, func(t *testing.T) {
			var baseline []map[string]any
			for _, format := range []string{"json", "text"} {
				report := run(t, level, format)
				records := report.check(t, level, format)
				if format == "json" {
					baseline = records
				} else if !reflect.DeepEqual(baseline, records) {
					t.Fatalf("transaction records differ: json=%v text=%v", baseline, records)
				}
			}
		})
	}
}

func (want txReport) check(t *testing.T, level, format string) []map[string]any {
	t.Helper()
	var records []map[string]any
	for line := range strings.SplitSeq(strings.TrimSuffix(want.output, "\n"), "\n") {
		if want.output == "" {
			break
		}
		r := make(map[string]any)
		if format == "json" {
			if err := json.Unmarshal([]byte(line), &r); err != nil {
				t.Fatal(err)
			}
		} else {
			parseTxText(t, line, r)
		}
		stamp, _ := r["time"].(string)
		if _, err := time.Parse(time.RFC3339Nano, stamp); err != nil {
			t.Fatal(err)
		}
		delete(r, "time")
		if r["component"] != "storage" || r["operation"] != "transaction" || r["affected_rows"] != nil {
			t.Fatalf("unexpected %s transaction fields %v", format, r)
		}
		records = append(records, r)
	}
	pending := records
	next := func(severity, msg, stage, outcome string) map[string]any {
		t.Helper()
		if len(pending) == 0 {
			t.Fatalf("missing %s %s in %s", severity, msg, format)
		}
		r := pending[0]
		pending = pending[1:]
		if r["level"] != severity || r["msg"] != msg || r["stage"] != stage || r["outcome"] != outcome {
			t.Fatalf("want %s %s %s %s, got %s %v", severity, msg, stage, outcome, format, r)
		}
		return r
	}
	var step map[string]any
	if level == "trace" {
		outcome := "success"
		if want.stage == "acquire" {
			outcome = want.outcome
		}
		step = next("TRACE", logging.MsgDatabaseStep, "acquire", outcome)
	}
	if level != "info" {
		r := next("DEBUG", logging.MsgDatabaseTransaction, want.stage, want.outcome)
		if want.rollback != "" && r["rollback"] != want.rollback || want.class != "" && r["error_class"] != want.class {
			t.Fatalf("unexpected %s summary %v", format, r)
		}
		wait, wok := r["wait_ms"].(float64)
		duration, dok := r["duration_ms"].(float64)
		if !wok || !dok || wait < 0 || duration < wait || want.poolTimeout && (wait != 23 || duration != 23) {
			t.Fatalf("unexpected %s timing %v", format, r)
		}
		if step != nil && (step["duration_ms"] != wait || step["wait_ms"] != wait || want.stage == "acquire" && step["error_class"] != r["error_class"]) {
			t.Fatalf("inconsistent %s acquisition %v summary %v", format, step, r)
		}
		// Real elapsed times vary between executions; the pool timeout uses a virtual clock.
		if !want.poolTimeout {
			for _, event := range []map[string]any{step, r} {
				delete(event, "duration_ms")
				delete(event, "wait_ms")
			}
		}
	}
	if want.rollback == "failed" {
		next("WARN", logging.MsgDatabaseCleanup, "rollback", "failed")
	}
	if len(pending) != 0 {
		t.Fatalf("unexpected %s records %v", format, pending)
	}
	return records
}

func parseTxText(t *testing.T, line string, record map[string]any) {
	t.Helper()
	for line != "" {
		key, rest, ok := strings.Cut(line, "=")
		if !ok || key == "" || strings.Contains(key, " ") || record[key] != nil {
			t.Fatal("invalid transaction text field")
		}
		if strings.HasPrefix(rest, `"`) {
			quoted, err := strconv.QuotedPrefix(rest)
			if err != nil {
				t.Fatal(err)
			}
			record[key], err = strconv.Unquote(quoted)
			if err != nil {
				t.Fatal(err)
			}
			line = strings.TrimPrefix(rest[len(quoted):], " ")
			continue
		}
		value, tail, _ := strings.Cut(rest, " ")
		line = tail
		if key == "duration_ms" || key == "wait_ms" {
			n, err := strconv.ParseUint(value, 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			record[key] = float64(n)
		} else {
			record[key] = value
		}
	}
}
