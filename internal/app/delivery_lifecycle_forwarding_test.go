package app

import (
	"strings"
	"testing"

	"energy-mk/internal/logging"
	"energy-mk/internal/store"
)

// TestDeliveryForwardingForwardsCleanupFailureSeparately pins the independent
// cleanup record: a committed blocked outcome and its failed recipient cleanup
// are each forwarded exactly once, rebuilt from validated values only.
func TestDeliveryForwardingForwardsCleanupFailureSeparately(t *testing.T) {
	log, buf := captureDeliveryForwarding(t)
	id := strings.Repeat("ab", 16)

	log.Error(logging.MsgDeliveryTerminal,
		"delivery_id", id,
		"attempt", 1,
		"error_class", "recipient_blocked",
		"delivery_state", "blocked",
		"kind", "start",
		"reason", "recipient_blocked")
	log.Error(logging.MsgCleanupFailed,
		"delivery_id", id,
		"error_class", "internal",
		"reason", "cleanup_failed",
		"stage", "persist")

	records := decodeDiagnosticRecords(t, buf)
	if len(records) != 2 {
		t.Fatalf("forwarded records = %d %v, want the blocked outcome and its cleanup", len(records), records)
	}
	byMessage := map[string]map[string]any{}
	for _, record := range records {
		message, _ := record["msg"].(string)
		if _, seen := byMessage[message]; seen {
			t.Fatalf("message %q forwarded twice: %v", message, records)
		}
		byMessage[message] = record
	}
	terminal := byMessage[logging.MsgDeliveryTerminal]
	if terminal == nil || terminal["delivery_state"] != "blocked" ||
		terminal["error_class"] != "recipient_blocked" || terminal["reason"] != "recipient_blocked" {
		t.Fatalf("blocked outcome record = %v", terminal)
	}
	cleanup := byMessage[logging.MsgCleanupFailed]
	if cleanup == nil {
		t.Fatalf("missing cleanup record: %v", records)
	}
	if cleanup["delivery_id"] != store.NotificationDeliveryCorrelation(id) || cleanup["error_class"] != "internal" ||
		cleanup["reason"] != "cleanup_failed" || cleanup["stage"] != "persist" {
		t.Fatalf("cleanup record = %v", cleanup)
	}
}

// TestDeliveryForwardingRejectsUnvalidatedCleanupRecords keeps the cleanup
// record inside the same closed allowlist as every other forwarded record.
func TestDeliveryForwardingRejectsUnvalidatedCleanupRecords(t *testing.T) {
	id := strings.Repeat("cd", 16)
	cases := []struct {
		name    string
		attrs   []any
		forward bool
	}{
		{name: "unknown class", attrs: []any{"delivery_id", id, "error_class", "bogus", "reason", "cleanup_failed", "stage", "persist"}},
		{name: "wrong reason", attrs: []any{"delivery_id", id, "error_class", "internal", "reason", "shutdown", "stage", "persist"}},
		{name: "non-opaque id", attrs: []any{"delivery_id", "not-a-delivery-id", "error_class", "internal", "reason", "cleanup_failed", "stage", "persist"}},
		{name: "unlisted stage", attrs: []any{"delivery_id", id, "error_class", "internal", "reason", "cleanup_failed", "stage", "send"}, forward: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			log, buf := captureDeliveryForwarding(t)
			log.Error(logging.MsgCleanupFailed, tc.attrs...)
			records := decodeDiagnosticRecords(t, buf)
			if !tc.forward {
				if len(records) != 0 {
					t.Fatalf("forwarded records = %v, want none", records)
				}
				return
			}
			if len(records) != 1 {
				t.Fatalf("forwarded records = %v, want the cleanup record", records)
			}
			if _, ok := records[0]["stage"]; ok {
				t.Fatalf("cleanup record kept an unlisted stage: %v", records[0])
			}
		})
	}
}

// TestDeliveryForwardingForwardsStaleSourceCancellationOnce pins the message
// that matches the state: a settled stale-source retry forwards one
// cancellation record and no terminal-skip copy for the same transition.
func TestDeliveryForwardingForwardsStaleSourceCancellationOnce(t *testing.T) {
	log, buf := captureDeliveryForwarding(t)
	id := strings.Repeat("ef", 16)
	attrs := []any{
		"delivery_id", id,
		"attempt", 1,
		"delivery_state", "cancelled",
		"kind", "start",
		"reason", "source_switch",
	}
	log.Info(logging.MsgDeliveryCancellation, attrs...)
	// A terminal-skip record that still reports the cancellation state is not
	// its own transition and must stay off the surface.
	log.Info(logging.MsgDeliveryTerminalSkip, attrs...)

	records := decodeDiagnosticRecords(t, buf)
	if len(records) != 1 {
		t.Fatalf("forwarded records = %d %v, want exactly the cancellation", len(records), records)
	}
	cancellation := records[0]
	if cancellation["msg"] != logging.MsgDeliveryCancellation ||
		cancellation["delivery_state"] != "cancelled" ||
		cancellation["reason"] != "source_switch" ||
		cancellation["delivery_id"] != store.NotificationDeliveryCorrelation(id) {
		t.Fatalf("cancellation record = %v", cancellation)
	}
}
