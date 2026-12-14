package app

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"energy-mk/internal/logging"
	"energy-mk/internal/store"
)

// TestDeliveryDiagnosticsDoNotOwnWorkerOrExchangeFaults pins the separation
// between the lifecycle forwarding sink and general diagnostics. The raw
// outbox worker pass and the Telegram exchange WARN belong to their own
// owners, so this sink drops them; the committed retry is the only record it
// forwards for the same attempt.
func TestDeliveryDiagnosticsDoNotOwnWorkerOrExchangeFaults(t *testing.T) {
	logger, buf := captureDeliveryForwarding(t)
	id := strings.Repeat("ab", 16)
	logger.ErrorContext(context.Background(), "delivery worker pass failed", "error_class", "delivery_worker")
	logger.WarnContext(context.Background(), logging.MsgOutboundRequestFailed,
		"component", "telegram", "method", "sendMessage", "error_class", "unreachable")
	logger.Info(logging.MsgDeliveryRetryScheduled,
		"delivery_id", id, "attempt", 1, "error_class", "unreachable",
		"delivery_state", "pending", "kind", "start", "reason", "retryable")

	records := decodeDiagnosticRecords(t, buf)
	if len(records) != 1 {
		t.Fatalf("forwarded records = %d %v, want only the committed retry", len(records), records)
	}
	if records[0]["msg"] != logging.MsgDeliveryRetryScheduled ||
		records[0]["delivery_id"] != store.NotificationDeliveryCorrelation(id) {
		t.Fatalf("retry record = %v", records[0])
	}
}

// TestDeliveryDiagnosticsForwardRestartUncertaintyOnce pins the terminal
// ERROR path emitted by recovery: the restart uncertainty reaches the
// surface exactly once with only its closed fields, and a forged class stays
// off the surface.
func TestDeliveryDiagnosticsForwardRestartUncertaintyOnce(t *testing.T) {
	logger, buf := captureDeliveryForwarding(t)
	id := strings.Repeat("cd", 16)
	logger.Error(logging.MsgDeliveryRestartUncertain,
		"delivery_id", id, "attempt", 2, "error_class", "crash_in_flight",
		"delivery_state", "uncertain", "kind", "digest", "reason", "restart")
	logger.Error(logging.MsgDeliveryRestartUncertain,
		"delivery_id", strings.Repeat("ef", 16), "attempt", 1, "error_class", "permanent",
		"delivery_state", "uncertain", "kind", "digest", "reason", "restart")

	records := decodeDiagnosticRecords(t, buf)
	if len(records) != 1 {
		t.Fatalf("forwarded records = %d %v, want one restart uncertainty", len(records), records)
	}
	record := records[0]
	if record["msg"] != logging.MsgDeliveryRestartUncertain || record["attempt"] != float64(2) ||
		record["error_class"] != "crash_in_flight" || record["delivery_state"] != "uncertain" ||
		record["delivery_id"] != store.NotificationDeliveryCorrelation(id) {
		t.Fatalf("restart record = %v", record)
	}
}

// TestDeliveryDiagnosticsForwardMoreThanOneHundredDecisions pins the outer
// activation fan-out: every committed decision above the chunk limit is
// forwarded exactly once with its own correlation and no duplicate.
func TestDeliveryDiagnosticsForwardMoreThanOneHundredDecisions(t *testing.T) {
	logger, buf := captureDeliveryForwarding(t)
	const decisions = 101
	ids := make([]string, decisions)
	for i := range decisions {
		ids[i] = fmt.Sprintf("%032x", i+1)
		logger.Info(logging.MsgNotificationDecisionCommitted,
			"delivery_id", ids[i],
			"reason_code", "superseded",
			"description_version", 1,
			"decided_at", "2026-12-14T12:00:00Z",
			"source", "official-miyinvertor",
			"region", "mykolaiv",
			"operator", "obl",
			"queue", "1.1")
	}
	records := decodeDiagnosticRecords(t, buf)
	if len(records) != decisions {
		t.Fatalf("forwarded records = %d, want %d", len(records), decisions)
	}
	seen := map[string]int{}
	for _, record := range records {
		id, _ := record["delivery_id"].(string)
		seen[id]++
	}
	for i, raw := range ids {
		if got := seen[store.NotificationDeliveryCorrelation(raw)]; got != 1 {
			t.Fatalf("decision %d forwarded %d times, want once", i+1, got)
		}
	}
	if len(seen) != decisions {
		t.Fatalf("distinct correlations = %d, want %d", len(seen), decisions)
	}
}

// TestDeliveryDiagnosticsIgnoreSilentLifecycleOutcomes pins outcomes that own
// no diagnostic record: a lost claim, a rolled-back decision, a duplicate
// no-op enqueue and an unknown internal message must not fabricate a
// lifecycle record or a correlation.
func TestDeliveryDiagnosticsIgnoreSilentLifecycleOutcomes(t *testing.T) {
	logger, buf := captureDeliveryForwarding(t)
	for _, message := range []string{
		"delivery claim lost",
		"delivery transaction rolled back",
		"duplicate intent no-op",
		"frozen successor settled",
	} {
		logger.Info(message, "delivery_id", strings.Repeat("ab", 16), "reason", "cancelled")
	}
	if records := decodeDiagnosticRecords(t, buf); len(records) != 0 {
		t.Fatalf("forwarded records = %v, want none for silent outcomes", records)
	}
}
