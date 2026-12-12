package delivery_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/delivery"
	"energy-mk/internal/identity"
	"energy-mk/internal/store"
)

// captureLogs returns the whole captured delivery output with one terminal
// newline trimmed so whole-output assertions stay simple.
func captureLogs(f *fixture) string {
	return strings.TrimSpace(f.logs.String())
}

func TestRetryScheduledRecordCarriesOnlyOpaqueCorrelation(t *testing.T) {
	f := newFixture(t, fixtureOptions{
		users: []identity.UserID{7},
		behaviour: []func() (delivery.SendResult, error){
			func() (delivery.SendResult, error) {
				return delivery.SendResult{}, delivery.Unreachable(errors.New("SECRET-RAW-TRANSPORT"))
			},
		},
	})
	f.enqueue(t, "retry-log-1", 7, nil)
	deliveryID := deliveryIDForKey(t, f.db, "retry-log-1")
	mustProcess(t, f.outbox)

	logged := captureLogs(f)
	if count := strings.Count(logged, "delivery retry scheduled"); count != 1 {
		t.Fatalf("retry-scheduled entries = %d, want 1:\n%s", count, logged)
	}
	for _, required := range []string{
		"delivery_id=" + deliveryID, "attempt=1", "error_class=unreachable",
		"delivery_state=pending", "reason=retryable",
	} {
		if !strings.Contains(logged, required) {
			t.Fatalf("retry-scheduled record missing %q:\n%s", required, logged)
		}
	}
	for _, forbidden := range []string{"retry-log-1", "intent_key", "profile_id", "group=", "SECRET-RAW-TRANSPORT"} {
		if strings.Contains(logged, forbidden) {
			t.Fatalf("retry record contains forbidden value %q:\n%s", forbidden, logged)
		}
	}
}

func TestTerminalRecordCarriesOnlyOpaqueCorrelation(t *testing.T) {
	f := newFixture(t, fixtureOptions{
		users: []identity.UserID{7},
		behaviour: []func() (delivery.SendResult, error){
			func() (delivery.SendResult, error) {
				return delivery.SendResult{}, delivery.Ambiguous(errors.New("SECRET-RAW-AMBIGUOUS"))
			},
		},
	})
	f.enqueue(t, "terminal-log-1", 7, nil)
	deliveryID := deliveryIDForKey(t, f.db, "terminal-log-1")
	mustProcess(t, f.outbox)

	logged := captureLogs(f)
	if count := strings.Count(logged, "delivery terminal failure"); count != 1 {
		t.Fatalf("terminal entries = %d, want 1:\n%s", count, logged)
	}
	for _, required := range []string{
		"delivery_id=" + deliveryID, "attempt=1", "error_class=ambiguous", "delivery_state=uncertain",
	} {
		if !strings.Contains(logged, required) {
			t.Fatalf("terminal record missing %q:\n%s", required, logged)
		}
	}
	for _, forbidden := range []string{"terminal-log-1", "intent_key", "profile_id", "group=", "SECRET-RAW-AMBIGUOUS"} {
		if strings.Contains(logged, forbidden) {
			t.Fatalf("terminal record contains forbidden value %q:\n%s", forbidden, logged)
		}
	}
}

func TestRestartUncertainRecordIsEmittedOnceAfterCommit(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
	f.enqueue(t, "restart-log-1", 7, nil)
	deliveryID := deliveryIDForKey(t, f.db, "restart-log-1")
	stamp := time.Now().UTC().Format(time.RFC3339)
	if _, err := f.db.Exec(`UPDATE deliveries SET state='in_flight', claimed_by='crashed', claimed_until=? WHERE id=?`, stamp, deliveryID); err != nil {
		t.Fatalf("simulate crash: %v", err)
	}
	if _, err := f.db.Exec(`UPDATE intents SET state='processing'`); err != nil {
		t.Fatalf("simulate intent crash: %v", err)
	}
	if _, err := f.db.Exec(`INSERT INTO delivery_attempts(id,delivery_id,attempt,started_at,outcome) VALUES ('attempt-1',?,1,?,'in_flight')`, deliveryID, stamp); err != nil {
		t.Fatalf("simulate attempt: %v", err)
	}

	restarted := f.restart(t)
	if _, err := restarted.Recover(context.Background()); err != nil {
		t.Fatalf("recover: %v", err)
	}
	logged := captureLogs(f)
	if count := strings.Count(logged, "delivery attempt uncertain after restart"); count != 1 {
		t.Fatalf("restart-uncertainty entries = %d, want 1:\n%s", count, logged)
	}
	for _, required := range []string{
		"delivery_id=" + deliveryID, "attempt=1", "error_class=crash_in_flight",
		"delivery_state=uncertain", "reason=restart",
	} {
		if !strings.Contains(logged, required) {
			t.Fatalf("restart record missing %q:\n%s", required, logged)
		}
	}
	for _, forbidden := range []string{"restart-log-1", "intent_key", "profile_id", "group="} {
		if strings.Contains(logged, forbidden) {
			t.Fatalf("restart record contains forbidden value %q:\n%s", forbidden, logged)
		}
	}
}

func TestSuppressedIntentProducesNoAttemptOrFailureRecord(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
	f.clock.Set(kyivTime(t, "2026-11-17 12:00"))
	f.recipients.set(7, func(recipient *delivery.Recipient) { recipient.NotificationsEnabled = false })
	f.enqueue(t, "suppressed-log-1", 7, func(request *delivery.EnqueueRequest) {
		request.Quiet = delivery.QuietDefer
	})
	mustProcess(t, f.outbox)

	if got := attemptCount(t, f.db, "suppressed-log-1"); got != 0 {
		t.Fatalf("attempt rows = %d, want none for a pre-send suppression", got)
	}
	logged := captureLogs(f)
	for _, forbidden := range []string{
		"delivery terminal failure", "delivery retry scheduled", "outbound request failed",
	} {
		if strings.Contains(logged, forbidden) {
			t.Fatalf("pre-send suppression wrote %q:\n%s", forbidden, logged)
		}
	}
	if got := strings.Count(logged, "delivery terminal skip"); got != 1 {
		t.Fatalf("pre-send suppression records = %d, want one committed skip:\n%s", got, logged)
	}
	if !strings.Contains(logged, "reason=manual_pause") ||
		!strings.Contains(logged, "reason_code=manual_pause") ||
		!strings.Contains(logged, "description_version=1") {
		t.Fatalf("pre-send suppression record = %q, want one decision-bearing skip", logged)
	}
	if strings.Contains(logged, "notification decision committed") {
		t.Fatalf("pre-send suppression wrote a duplicate decision record:\n%s", logged)
	}
}

// decisionLogRecords decodes the whole delivery log surface and returns only
// records that carry committed decision facts. The approved contract emits one
// operational record per committed decision, so a terminal/skip/cancellation
// message carrying reason_code is that record; there is no second message.
func decisionLogRecords(t *testing.T, raw string) []map[string]any {
	t.Helper()
	var records []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(raw), "\n") {
		if line == "" {
			continue
		}
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("decode delivery log %q: %v", line, err)
		}
		if _, ok := record["reason_code"]; ok {
			records = append(records, record)
		}
	}
	return records
}

func TestCommittedTerminalDecisionCarriesStoredFacts(t *testing.T) {
	var logs bytes.Buffer
	f := newFixture(t, fixtureOptions{
		users: []identity.UserID{7},
		behaviour: []func() (delivery.SendResult, error){
			func() (delivery.SendResult, error) {
				return delivery.SendResult{}, delivery.Permanent(errors.New("SECRET-RAW-DESCRIPTION"))
			},
		},
		logger: slog.New(slog.NewJSONHandler(&logs, nil)),
	})
	now := f.clock.Now()
	facts := store.PlannedFacts{
		PlannedAt: now, TriggerAt: now, Trigger: "start", Basis: "interval_start",
		Source: "official-miyinvertor", Region: "mk", Operator: "obl", Queue: "1.1", Date: "2026-11-17",
	}
	f.enqueue(t, "decision-log-1", 7, func(request *delivery.EnqueueRequest) {
		request.PlannedFacts = &facts
	})
	if _, err := f.outbox.ProcessOnce(context.Background()); err != nil {
		t.Fatalf("process committed failure: %v", err)
	}

	var rawID, reason, version, decidedAt, source, region, operator, queue string
	if err := f.db.QueryRow(`SELECT d.id,d.terminal_reason_code,d.terminal_description_version,d.terminal_at,
 i.schedule_source,i.schedule_region,i.schedule_operator,i.schedule_queue
 FROM deliveries d JOIN intents i ON i.id=d.intent_id WHERE i.dedup_key='decision-log-1'`).
		Scan(&rawID, &reason, &version, &decidedAt, &source, &region, &operator, &queue); err != nil {
		t.Fatalf("read persisted decision: %v", err)
	}
	records := decisionLogRecords(t, logs.String())
	if len(records) != 1 {
		t.Fatalf("decision records = %d %v, want one committed terminal decision", len(records), records)
	}
	record := records[0]
	// The delivery package is not the final process boundary: it forwards the
	// private identity to the app's redacting handler, which projects it to the
	// opaque correlation (proven by the app forwarding tests). Here only the
	// lower-boundary shape and the absence of other private values are checked.
	if record["delivery_id"] != rawID {
		t.Fatalf("decision delivery_id = %v, want raw identity forwarded for redaction", record["delivery_id"])
	}
	if record["reason_code"] != reason || record["description_version"] != float64(1) || version != "1" {
		t.Fatalf("decision reason/version = %v/%v, stored %s/%s", record["reason_code"], record["description_version"], reason, version)
	}
	if record["decided_at"] != decidedAt {
		t.Fatalf("decision time = %v, stored %s", record["decided_at"], decidedAt)
	}
	for key, want := range map[string]string{"source": source, "region": region, "operator": operator, "queue": queue} {
		if record[key] != want {
			t.Fatalf("decision %s = %v, stored %s", key, record[key], want)
		}
	}
	for _, forbidden := range []string{"decision-log-1", "SECRET-RAW-DESCRIPTION", "intent_key", "profile_id"} {
		if strings.Contains(logs.String(), forbidden) {
			t.Fatalf("decision log leaks %q: %s", forbidden, logs.String())
		}
	}
}
