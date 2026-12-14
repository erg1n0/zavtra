package app

import (
	"bytes"
	"context"
	"reflect"
	"strings"
	"testing"

	"energy-mk/internal/apperr"
	"energy-mk/internal/logging"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
	"energy-mk/internal/source/offenergy"
	"energy-mk/internal/telegram"
)

// assertOneMessage counts one fixed event message in the selected encoding.
func assertOneMessage(t *testing.T, text, format, message string, want int) {
	t.Helper()
	needle := `msg="` + message + `"`
	if format == "json" {
		needle = `"msg":"` + message + `"`
	}
	if got := strings.Count(text, needle); got != want {
		t.Fatalf("%s %q records = %d, want %d: %s", format, message, got, want, text)
	}
}

func assertContainsField(t *testing.T, text, format, key, value string) {
	t.Helper()
	needles := []string{key + "=" + value, `"` + key + `":"` + value + `"`}
	for _, needle := range needles {
		if strings.Contains(text, needle) {
			return
		}
	}
	t.Fatalf("%s missing %s=%s: %s", format, key, value, text)
}

// TestFallbackDecisionAndCommittedChangeStayDistinctInBothEncodings proves a
// DEBUG fallback consultation is recorded once, the committed content change
// stays INFO, and an INFO threshold or TRACE detail adds no second copy.
func TestFallbackDecisionAndCommittedChangeStayDistinctInBothEncodings(t *testing.T) {
	// The per-format runs prove each encoding's content; recordsByLevel keeps
	// their parsed records so the same event can also be compared across
	// encodings field by field.
	recordsByLevel := make(map[string]map[string][]map[string]any, 3)
	for _, format := range []string{"json", "text"} {
		for _, level := range []string{"info", "debug", "trace"} {
			t.Run(format+"/"+level, func(t *testing.T) {
				f := newReliabilityFixture(t)
				var out bytes.Buffer
				log, err := logging.New(&out, level, format)
				if err != nil {
					t.Fatalf("logger: %v", err)
				}
				f.poller.logger = log
				f.official.fetch = func(context.Context, source.FetchRequest) ([]source.OperatorFetch, error) {
					return []source.OperatorFetch{{Operator: offenergy.Operator, Err: apperr.ErrPayloadIncompatible}}, nil
				}
				if round := f.poller.PollScope(context.Background(), RefreshScope{Region: "mykolaiv"}); round.Err != nil {
					t.Fatalf("fallback round: %v", round.Err)
				}
				text := out.String()
				wantDecision := 1
				if level == "info" {
					wantDecision = 0
				}
				if got := strings.Count(text, "reason=fallback_consulted") + strings.Count(text, `"reason":"fallback_consulted"`); got != wantDecision {
					t.Fatalf("fallback decision records = %d, want %d: %s", got, wantDecision, text)
				}
				// The decision is routine DEBUG detail; the committed content
				// change is the separate INFO transition.
				assertOneMessage(t, text, format, logging.MsgContentChanged, 1)
				assertContainsField(t, text, format, "source", "miyinvertor")
				assertContainsField(t, text, format, "role", "fallback")
				assertOneMessage(t, text, format, logging.MsgSourceSwitchCommitted, 0)
				records := decodeLogRecords(t, text, format)
				if recordsByLevel[level] == nil {
					recordsByLevel[level] = make(map[string][]map[string]any, 2)
				}
				recordsByLevel[level][format] = records
				content := recordsWithMessage(records, logging.MsgContentChanged)
				if len(content) != 1 || content[0]["level"] != "INFO" || content[0]["source"] != "miyinvertor" || content[0]["role"] != "fallback" {
					t.Fatalf("%s/%s content change records = %v", format, level, content)
				}
				decision := recordsWithReason(records, "fallback_consulted")
				if len(decision) != wantDecision {
					t.Fatalf("%s/%s fallback decisions = %d, want %d: %v", format, level, len(decision), wantDecision, records)
				}
				for _, record := range decision {
					if record["level"] != "DEBUG" || record["msg"] != logging.MsgSourceDecision || record["role"] != "primary" || record["fallback_source"] != "miyinvertor" {
						t.Fatalf("%s/%s decision severity or scope changed: %v", format, level, record)
					}
				}
				// INFO keeps the committed change plus the primary's failed
				// health transition; DEBUG and TRACE add the bounded decision
				// and revision detail. No numeric or second severity appears.
				if level == "info" && len(records) != 2 {
					t.Fatalf("%s/%s records = %d, want 2: %v", format, level, len(records), records)
				}
				for _, record := range records {
					switch record["level"] {
					case "INFO", "DEBUG", "ERROR":
					default:
						t.Fatalf("%s/%s unexpected severity: %v", format, level, record)
					}
				}
				if level == "trace" {
					if strings.Contains(text, "level=TRACE") || strings.Contains(text, `"level":"TRACE"`) {
						t.Fatalf("TRACE duplicated a DEBUG evidence record: %s", text)
					}
				}
			})
		}
	}
	// JSON and text must carry the same parsed records for the same level. The
	// stamp and text's fixed-millisecond rendering of stored timestamps are
	// removed, and every other field keeps the value domain established by
	// decodeLogRecords and normalizeLogValue.
	for _, level := range []string{"info", "debug", "trace"} {
		t.Run("parity/"+level, func(t *testing.T) {
			byFormat, ok := recordsByLevel[level]
			if !ok {
				t.Fatalf("%s produced no parsed records to compare", level)
			}
			jsonRecords, textRecords := withoutTime(byFormat["json"]), withoutTime(byFormat["text"])
			if len(jsonRecords) != len(textRecords) {
				t.Fatalf("%s parsed record counts differ: json=%d text=%d", level, len(jsonRecords), len(textRecords))
			}
			for index := range jsonRecords {
				if !reflect.DeepEqual(jsonRecords[index], textRecords[index]) {
					t.Fatalf("%s parsed record %d differs: json=%v text=%v", level, index, jsonRecords[index], textRecords[index])
				}
			}
		})
	}
}

// TestNoOpRefreshKeepsRevisionAndEvidenceQuietInBothEncodings proves an
// unchanged second poll adds no revision, content-change, or evidence record.
func TestNoOpRefreshKeepsRevisionAndEvidenceQuietInBothEncodings(t *testing.T) {
	for _, format := range []string{"json", "text"} {
		t.Run(format, func(t *testing.T) {
			f := newReliabilityFixture(t)
			var out bytes.Buffer
			log, err := logging.New(&out, "trace", format)
			if err != nil {
				t.Fatalf("logger: %v", err)
			}
			f.poller.logger = log
			f.poller.diagnostics = newSourceDiagnostics(log, f.now)
			scope := RefreshScope{Region: "mykolaiv"}
			if round := f.poller.PollScope(context.Background(), scope); round.Err != nil {
				t.Fatal(round.Err)
			}
			out.Reset()
			if round := f.poller.PollScope(context.Background(), scope); round.Err != nil {
				t.Fatal(round.Err)
			}
			text := out.String()
			for _, message := range []string{logging.MsgScheduleRevision, logging.MsgContentChanged, "schedule emergency evidence changed"} {
				assertOneMessage(t, text, format, message, 0)
			}
			if strings.Contains(text, "reason=fallback_consulted") || strings.Contains(text, `"reason":"fallback_consulted"`) {
				t.Fatalf("usable primary consulted a fallback: %s", text)
			}
		})
	}
}

// TestCatalogueEvidenceIsOneDebugRecordInBothEncodings proves the real official
// poll emits one bounded evidence transition and suppresses the unchanged
// re-observation, without a TRACE copy.
func TestCatalogueEvidenceIsOneDebugRecordInBothEncodings(t *testing.T) {
	for _, format := range []string{"json", "text"} {
		t.Run(format, func(t *testing.T) {
			f := newReliabilityFixture(t)
			var out bytes.Buffer
			log, err := logging.New(&out, "trace", format)
			if err != nil {
				t.Fatalf("logger: %v", err)
			}
			f.poller.logger = log
			f.poller.diagnostics = newSourceDiagnostics(log, f.now)
			scope := RefreshScope{Region: "mykolaiv"}
			if round := f.poller.PollScope(context.Background(), scope); round.Err != nil {
				t.Fatal(round.Err)
			}
			text := out.String()
			assertOneMessage(t, text, format, "schedule emergency evidence changed", 1)
			assertContainsField(t, text, format, "source", "official")
			assertContainsField(t, text, format, "operator", string(offenergy.Operator))
			if strings.Contains(text, "level=TRACE") || strings.Contains(text, `"level":"TRACE"`) {
				t.Fatalf("TRACE duplicated the evidence record: %s", text)
			}
			out.Reset()
			if round := f.poller.PollScope(context.Background(), scope); round.Err != nil {
				t.Fatal(round.Err)
			}
			assertOneMessage(t, out.String(), format, "schedule emergency evidence changed", 0)
		})
	}
}

// TestDayRevisionKeepsCanonicalDigestInTextTrace proves the ingestion revision
// observable through /day remains the identical DEBUG record in text at TRACE.
func TestDayRevisionKeepsCanonicalDigestInTextTrace(t *testing.T) {
	var out bytes.Buffer
	log, err := logging.New(&out, "trace", "text")
	if err != nil {
		t.Fatalf("logger: %v", err)
	}
	f := newPipelineFixtureWithLogger(t, log)
	adapter := telegramStatus{pipeline: f.pipe}
	scope := telegram.Scope{Region: "mykolaiv", Operator: "mykolaivoblenergo", Queue: "1.1"}
	if _, err := adapter.Day(context.Background(), scope); err != nil {
		t.Fatal(err)
	}
	seedDayBoundaryHealthyHealth(t, f.db, f.now.Now())
	seedDayBoundarySnapshot(t, f.db, "revision-snapshot", "2026-11-23", string(model.StateScheduled), f.now.Now(), []dayBoundaryInterval{{id: "one", start: "10:00", end: "12:00"}})
	digests := []string{strings.Repeat("a", 64), strings.Repeat("b", 64)}
	out.Reset()
	for _, digest := range digests {
		if _, err := f.db.ExecContext(context.Background(), `UPDATE snapshots SET canonical_digest=? WHERE id='revision-snapshot'`, digest); err != nil {
			t.Fatal(err)
		}
		if _, err := adapter.Day(context.Background(), scope); err != nil {
			t.Fatal(err)
		}
	}
	text := out.String()
	assertOneMessage(t, text, "text", logging.MsgScheduleRevision, 2)
	for _, digest := range digests {
		if strings.Count(text, digest) != 1 {
			t.Fatalf("canonical digest %s not exactly once: %s", digest[:8], text)
		}
	}
	if !strings.Contains(text, "level=DEBUG") || strings.Contains(text, "level=TRACE") {
		t.Fatalf("revision severity changed under TRACE: %s", text)
	}
}
