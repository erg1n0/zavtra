package app

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/logging"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source/ranok"
)

// TestFreshnessDiagnosticsReasonAndCredibleFields drives the read-time
// diagnostic view for every stale reason. Each record must name the reason,
// carry the configured limits, and include a timestamp or age only when it is
// credible; an unknown input is omitted with its known flag false, never
// written as a zero instant.
func TestFreshnessDiagnosticsReasonAndCredibleFields(t *testing.T) {
	now := diagnosticTestNow
	recentSuccess := now.Add(-5 * time.Minute)
	oldSuccess := now.Add(-20 * time.Minute)
	publishedRecently := model.Provenance{
		FetchedAt:      now.Add(-time.Minute),
		HasPublishedAt: true,
		PublishedAt:    now.Add(-2 * time.Hour),
	}
	publishedLongAgo := model.Provenance{
		FetchedAt:      now.Add(-time.Minute),
		HasPublishedAt: true,
		PublishedAt:    now.Add(-48 * time.Hour),
	}

	tests := []struct {
		name              string
		snapshot          model.Snapshot
		verdict           ranok.Freshness
		incompatible      int
		wantReason        string
		wantLastSuccess   bool
		wantLastSuccessAt time.Time
		wantAge           bool
		wantAgeValue      time.Duration
	}{
		{
			name:              "fetch_recency",
			snapshot:          model.Snapshot{Provenance: publishedRecently},
			verdict:           ranok.Freshness{Now: now, LastSuccessAt: oldSuccess, HasLastSuccess: true},
			wantReason:        "fetch_recency",
			wantLastSuccess:   true,
			wantLastSuccessAt: oldSuccess,
			wantAge:           true,
			wantAgeValue:      2 * time.Hour,
		},
		{
			name:            "no_success",
			snapshot:        model.Snapshot{Provenance: publishedRecently},
			verdict:         ranok.Freshness{Now: now},
			wantReason:      "no_success",
			wantLastSuccess: false,
			wantAge:         true,
			wantAgeValue:    2 * time.Hour,
		},
		{
			// A rejected payload clears the credible success in
			// applyCurrentFreshness before the observation is built.
			name:            "incompatible",
			snapshot:        model.Snapshot{Provenance: publishedRecently},
			verdict:         ranok.Freshness{Now: now},
			incompatible:    1,
			wantReason:      "incompatible",
			wantLastSuccess: false,
			wantAge:         true,
			wantAgeValue:    2 * time.Hour,
		},
		{
			name:              "observation_age",
			snapshot:          model.Snapshot{Provenance: publishedLongAgo},
			verdict:           ranok.Freshness{Now: now, LastSuccessAt: recentSuccess, HasLastSuccess: true},
			wantReason:        "observation_age",
			wantLastSuccess:   true,
			wantLastSuccessAt: recentSuccess,
			wantAge:           true,
			wantAgeValue:      48 * time.Hour,
		},
		{
			name: "unavailable_timestamp",
			snapshot: model.Snapshot{Provenance: model.Provenance{
				FetchedAt: now.Add(-time.Minute),
			}},
			verdict:           ranok.Freshness{Now: now, LastSuccessAt: recentSuccess, HasLastSuccess: true},
			wantReason:        "unavailable_timestamp",
			wantLastSuccess:   true,
			wantLastSuccessAt: recentSuccess,
			wantAge:           false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			diagnostics, buf, clk := newDiagnosticTestLogger(t, "debug")
			pipe := &Pipeline{clock: clk, thresholds: batchGateThresholds(), diagnostics: diagnostics}
			snapshot := tc.snapshot
			snapshot.Source = "official"
			snapshot.Region = "mykolaiv"
			snapshot.Operator = "mykolaivoblenergo"
			snapshot.Queue = "1.1"
			snapshot.DateLabel = "2026-12-02"
			snapshot.Stale = true

			observation := pipe.freshnessObservation(snapshot, tc.verdict, tc.incompatible)
			if observation.Usable {
				t.Fatalf("%s: observation reported usable for a stale verdict", tc.name)
			}
			diagnostics.Freshness(observation)

			records := decodeDiagnosticRecords(t, buf)
			if len(records) != 1 {
				t.Fatalf("%s: emitted %d freshness records, want 1", tc.name, len(records))
			}
			record := records[0]
			if record["msg"] != "schedule freshness changed" {
				t.Fatalf("%s: message = %v", tc.name, record["msg"])
			}
			if record["reason"] != tc.wantReason {
				t.Fatalf("%s: reason = %v, want %s", tc.name, record["reason"], tc.wantReason)
			}
			if usable, _ := record["usable"].(bool); usable {
				t.Fatalf("%s: usable = %v, want false", tc.name, record["usable"])
			}
			if first, _ := record["first_observation"].(bool); !first {
				t.Fatalf("%s: first_observation = %v, want true", tc.name, record["first_observation"])
			}
			if got := recordMillis(t, record, "fetch_recency_ms"); got != batchGateThresholds().FetchRecency {
				t.Fatalf("%s: fetch_recency_ms = %v, want %v", tc.name, got, batchGateThresholds().FetchRecency)
			}
			if got := recordMillis(t, record, "max_age_ms"); got != batchGateThresholds().MaxPublicationAge {
				t.Fatalf("%s: max_age_ms = %v, want %v", tc.name, got, batchGateThresholds().MaxPublicationAge)
			}

			evaluatedAt, ok := record["evaluated_at"].(string)
			if !ok {
				t.Fatalf("%s: evaluated_at missing", tc.name)
			}
			if parsed, err := time.Parse(time.RFC3339Nano, evaluatedAt); err != nil || !parsed.Equal(now) {
				t.Fatalf("%s: evaluated_at = %q (%v), want %v", tc.name, evaluatedAt, err, now)
			}
			if _, ok := record["evaluated_at_known"]; ok {
				t.Fatalf("%s: known flag written for a credible evaluated_at", tc.name)
			}

			raw, present := record["last_success_at"].(string)
			if tc.wantLastSuccess {
				if !present {
					t.Fatalf("%s: last_success_at missing", tc.name)
				}
				parsed, err := time.Parse(time.RFC3339Nano, raw)
				if err != nil || !parsed.Equal(tc.wantLastSuccessAt) {
					t.Fatalf("%s: last_success_at = %q (%v), want %v", tc.name, raw, err, tc.wantLastSuccessAt)
				}
				if _, ok := record["last_success_at_known"]; ok {
					t.Fatalf("%s: known flag written for a credible last_success_at", tc.name)
				}
			} else {
				if present {
					t.Fatalf("%s: last_success_at = %q, want omitted", tc.name, raw)
				}
				if known, _ := record["last_success_at_known"].(bool); known {
					t.Fatalf("%s: last_success_at_known = true for an unknown success", tc.name)
				}
			}

			age, hasAge := record["age_ms"]
			if tc.wantAge {
				if !hasAge {
					t.Fatalf("%s: age_ms missing", tc.name)
				}
				if got := time.Duration(age.(float64)) * time.Millisecond; got != tc.wantAgeValue {
					t.Fatalf("%s: age_ms = %v, want %v", tc.name, got, tc.wantAgeValue)
				}
			} else if hasAge {
				t.Fatalf("%s: age_ms = %v, want omitted for an unavailable age basis", tc.name, age)
			}
			if raw := buf.String(); strings.Contains(raw, "0001-01-01") {
				t.Fatalf("%s: emitted a zero instant: %s", tc.name, raw)
			}
		})
	}
}

// TestFreshnessReadPathIgnoresHistoricalDateLabels proves loadSnapshots can
// return stored rows for arbitrary historical labels without ever emitting a
// freshness transition or retaining transition state for them.
func TestFreshnessReadPathIgnoresHistoricalDateLabels(t *testing.T) {
	db := seedBatchPrepareFixture(t, batchPrepareNow, nil, nil, "", 1, 1)
	for _, label := range []string{"2026-11-20", "2026-11-26", "2026-11-01"} {
		insertPrepareSnapshot(t, db, prepareSnapshot{
			id:        "snap-historical-" + label,
			date:      label,
			fetchedAt: batchPrepareNow.Add(-time.Hour),
		})
	}

	diagnostics, buf := newReadPathDiagnostics(t)
	pipe := &Pipeline{db: db, clock: clock.NewFakeClock(batchPrepareNow), thresholds: batchGateThresholds(), diagnostics: diagnostics}

	for read := range 3 {
		resetBuffer(buf)
		if _, err := pipe.loadSnapshots(context.Background(), "mykolaiv", "obl", "1.1"); err != nil {
			t.Fatalf("read %d: load snapshots: %v", read, err)
		}
		if records := diagnosticRecordsWithMessage(t, buf, "schedule freshness changed"); len(records) != 0 {
			t.Fatalf("read %d: historical labels emitted %d freshness records: %v", read, len(records), records)
		}
		diagnostics.mu.Lock()
		retained := len(diagnostics.freshness)
		diagnostics.mu.Unlock()
		if retained != 0 {
			t.Fatalf("read %d: retained %d freshness scopes for historical labels, want 0", read, retained)
		}
	}
}

// TestFreshnessReadPathStaysBoundedAcrossRepeatedReads proves repeated reads
// of in-window snapshots keep the transition cache at or below the hard cap
// and emit each scope's first observation only once.
func TestFreshnessReadPathStaysBoundedAcrossRepeatedReads(t *testing.T) {
	db := seedBatchPrepareFixture(t, batchPrepareNow, nil, nil, "", 1, 1)
	for _, label := range []string{"2026-11-23", "2026-11-24"} {
		insertPrepareSnapshot(t, db, prepareSnapshot{
			id:        "snap-current-" + label,
			date:      label,
			fetchedAt: batchPrepareNow.Add(-time.Hour),
		})
	}

	diagnostics, buf := newReadPathDiagnostics(t)
	pipe := &Pipeline{db: db, clock: clock.NewFakeClock(batchPrepareNow), thresholds: batchGateThresholds(), diagnostics: diagnostics}

	for read := range 20 {
		resetBuffer(buf)
		if _, err := pipe.loadSnapshots(context.Background(), "mykolaiv", "obl", "1.1"); err != nil {
			t.Fatalf("read %d: load snapshots: %v", read, err)
		}
		records := diagnosticRecordsWithMessage(t, buf, "schedule freshness changed")
		if read == 0 {
			if len(records) == 0 {
				t.Fatal("first in-window read emitted no freshness records")
			}
		} else if len(records) != 0 {
			t.Fatalf("read %d: repeated unchanged read emitted %d freshness records", read, len(records))
		}
		diagnostics.mu.Lock()
		size := len(diagnostics.freshness)
		diagnostics.mu.Unlock()
		if size > freshnessScopeMaxEntries {
			t.Fatalf("read %d: freshness cache size %d exceeds cap %d", read, size, freshnessScopeMaxEntries)
		}
	}
}

func newReadPathDiagnostics(t *testing.T) (*sourceDiagnostics, *bytes.Buffer) {
	t.Helper()
	var buf bytes.Buffer
	log, err := logging.New(&buf, "debug")
	if err != nil {
		t.Fatalf("build logger: %v", err)
	}
	return newSourceDiagnostics(log, clock.NewFakeClock(batchPrepareNow)), &buf
}

func recordMillis(t *testing.T, record map[string]any, key string) time.Duration {
	t.Helper()
	value, ok := record[key].(float64)
	if !ok {
		t.Fatalf("%s missing or not numeric: %v", key, record[key])
	}
	return time.Duration(value) * time.Millisecond
}
