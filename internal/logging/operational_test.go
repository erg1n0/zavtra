package logging_test

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"

	"energy-mk/internal/logging"
)

func TestEmitWritesAllowlistedFields(t *testing.T) {
	var buf bytes.Buffer
	log, err := logging.New(&buf, "info")
	if err != nil {
		t.Fatal(err)
	}

	const deliveryID = "0123456789abcdef0123456789abcdef"
	logging.Emit(log, slog.LevelError, logging.MsgOutboundRequestFailed,
		logging.Component(logging.ComponentPoller),
		logging.Stage("transport"),
		logging.Operation("fetch"),
		logging.Reason("refresh_conflict"),
		logging.ErrorClass("timeout"),
		logging.Source("dnipro"),
		logging.Region("dnipro"),
		logging.Operator("dnipro_dnem"),
		logging.Role("primary"),
		logging.Method("getUpdates"),
		logging.Status(429),
		logging.DurationMS(1500),
		logging.ConnectionReused(true),
		logging.IOOperation("read"),
		logging.IOReason("reset"),
		logging.Attempt(2),
		logging.DeliveryID(deliveryID),
		logging.Action("refresh"),
		logging.Epoch(7),
		logging.PanicClass("runtime"),
		logging.Stack("runtime.gopanic (/usr/local/go/src/runtime/panic.go:770)"),
		logging.DeliveryState("failed"),
		logging.Kind("digest"),
	)

	entries := decode(t, &buf, 1)
	entry := entries[0]
	if entry["level"] != "ERROR" || entry["msg"] != logging.MsgOutboundRequestFailed {
		t.Fatalf("entry = %v", entry)
	}
	want := map[string]any{
		"component":         logging.ComponentPoller,
		"stage":             "transport",
		"operation":         "fetch",
		"reason":            "refresh_conflict",
		"error_class":       "timeout",
		"source":            "dnipro",
		"region":            "dnipro",
		"operator":          "dnipro_dnem",
		"role":              "primary",
		"method":            "getUpdates",
		"status":            float64(429),
		"duration_ms":       float64(1500),
		"connection_reused": true,
		"io_operation":      "read",
		"io_reason":         "reset",
		"attempt":           float64(2),
		"delivery_id":       deliveryID,
		"action":            "refresh",
		"epoch":             float64(7),
		"panic_class":       "runtime",
		"stack":             "runtime.gopanic (/usr/local/go/src/runtime/panic.go:770)",
		"delivery_state":    "failed",
		"kind":              "digest",
	}
	for key, value := range want {
		if entry[key] != value {
			t.Fatalf("%s = %v, want %v (entry %v)", key, entry[key], value, entry)
		}
	}
}

func TestEmitDropsIdentityValues(t *testing.T) {
	const (
		intentKey = "pw|9f2c4a1b7d3e5f60718293a4b5c6d7e8|dnipro|dnipro_dnem|6.1"
		profileID = "9f2c4a1b7d3e5f60718293a4b5c6d7e8"
		groupKey  = "frozen:6469676573742d67726f75707c31:0000000002:0000000001"
		chatID    = "-1001234567890"
		userID    = "987654321"
		member    = "tg:user:42"
		email     = "bob@example.com"
	)
	unsafe := []string{intentKey, profileID, groupKey, chatID, userID, member, email}

	var fields []logging.Field
	for _, value := range unsafe {
		fields = append(fields,
			logging.Component(value),
			logging.Stage(value),
			logging.Operation(value),
			logging.Reason(value),
			logging.ErrorClass(value),
			logging.Source(value),
			logging.Region(value),
			logging.Operator(value),
			logging.Role(value),
			logging.Method(value),
			logging.Action(value),
			logging.DeliveryState(value),
			logging.Kind(value),
			logging.PanicClass(value),
			logging.IOOperation(value),
			logging.IOReason(value),
			logging.Stack(value),
		)
	}

	var buf bytes.Buffer
	log, err := logging.New(&buf, "info")
	if err != nil {
		t.Fatal(err)
	}
	logging.Emit(log, slog.LevelWarn, logging.MsgOutboundRequestFailed, fields...)

	output := buf.String()
	for _, value := range unsafe {
		if strings.Contains(output, value) {
			t.Fatalf("identity value %q leaked: %s", value, output)
		}
	}
	entries := decode(t, &buf, 1)
	entry := entries[0]
	if entry["level"] != "WARN" || entry["msg"] != logging.MsgOutboundRequestFailed {
		t.Fatalf("entry = %v", entry)
	}
	for key := range entry {
		switch key {
		case "time", "level", "msg":
		default:
			t.Fatalf("unexpected attribute %q in %v", key, entry)
		}
	}
}

func TestEmitDropsInvalidValues(t *testing.T) {
	const validID = "0123456789abcdef0123456789abcdef"
	cases := []struct {
		name  string
		field logging.Field
		key   string
	}{
		{"status below range", logging.Status(99), "status"},
		{"status above range", logging.Status(600), "status"},
		{"negative duration", logging.DurationMS(-1), "duration_ms"},
		{"zero attempt", logging.Attempt(0), "attempt"},
		{"negative attempt", logging.Attempt(-2), "attempt"},
		{"negative epoch", logging.Epoch(-1), "epoch"},
		{"uppercase delivery id", logging.DeliveryID(strings.ToUpper(validID)), "delivery_id"},
		{"short delivery id", logging.DeliveryID("0123456789abcdef"), "delivery_id"},
		{"long delivery id", logging.DeliveryID(validID + "00"), "delivery_id"},
		{"non hex delivery id", logging.DeliveryID(strings.Repeat("g", 32)), "delivery_id"},
		{"unknown stage", logging.Stage("custom stage"), "stage"},
		{"unknown operation", logging.Operation("explode"), "operation"},
		{"unknown reason", logging.Reason("totally_unknown_reason"), "reason"},
		{"unknown error class", logging.ErrorClass("raw error text"), "error_class"},
		{"unknown component", logging.Component("unknown component"), "component"},
		{"unknown io operation", logging.IOOperation("delete"), "io_operation"},
		{"unknown io reason", logging.IOReason("timeout"), "io_reason"},
		{"unknown delivery state", logging.DeliveryState("lost"), "delivery_state"},
		{"unknown delivery kind", logging.Kind("profile"), "kind"},
		{"unknown panic class", logging.PanicClass("panic: boom"), "panic_class"},
		{"stack with panic text", logging.Stack("hunter2 secret value"), "stack"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			log, err := logging.New(&buf, "info")
			if err != nil {
				t.Fatal(err)
			}
			logging.Emit(log, slog.LevelInfo, logging.MsgPanicRecovered, tc.field)
			entries := decode(t, &buf, 1)
			if _, ok := entries[0][tc.key]; ok {
				t.Fatalf("%s survived validation: %v", tc.name, entries[0])
			}
		})
	}
}

func TestEmitRejectsUnknownMessageLevelAndNoOp(t *testing.T) {
	var buf bytes.Buffer
	log, err := logging.New(&buf, "debug")
	if err != nil {
		t.Fatal(err)
	}

	logging.Emit(log, slog.LevelInfo, "raw failure text", logging.Component(logging.ComponentPoller))
	logging.Emit(log, slog.LevelDebug, logging.MsgOutboundRequestFailed, logging.Component(logging.ComponentPoller))
	logging.EmitChange(log, logging.NoOp, slog.LevelInfo, logging.MsgContentChanged, logging.Component(logging.ComponentPoller))

	if buf.Len() != 0 {
		t.Fatalf("unexpected records: %q", buf.String())
	}

	logging.EmitChange(log, logging.Changed, slog.LevelInfo, logging.MsgContentChanged,
		logging.Component(logging.ComponentPoller))
	entries := decode(t, &buf, 1)
	if entries[0]["msg"] != logging.MsgContentChanged || entries[0]["level"] != "INFO" {
		t.Fatalf("change record = %v", entries[0])
	}
}

func TestEmitHTTPServerErrorIsDebugOnly(t *testing.T) {
	var buf bytes.Buffer
	log, err := logging.New(&buf, "debug")
	if err != nil {
		t.Fatal(err)
	}

	logging.Emit(log, slog.LevelDebug, logging.MsgHTTPServerError,
		logging.Component(logging.ComponentHTTP),
		logging.Stage("serve"),
	)
	entries := decode(t, &buf, 1)
	if entries[0]["level"] != "DEBUG" || entries[0]["msg"] != logging.MsgHTTPServerError {
		t.Fatalf("entry = %v", entries[0])
	}

	size := buf.Len()
	logging.Emit(log, slog.LevelInfo, logging.MsgHTTPServerError)
	logging.Emit(log, slog.LevelWarn, logging.MsgHTTPServerError)
	logging.Emit(log, slog.LevelError, logging.MsgHTTPServerError)
	if buf.Len() != size {
		t.Fatalf("non-debug http server error written: %q", buf.String()[size:])
	}
}

func TestEmitNoFieldsStillWritesMessage(t *testing.T) {
	var buf bytes.Buffer
	log, err := logging.New(&buf, "info")
	if err != nil {
		t.Fatal(err)
	}
	logging.Emit(log, slog.LevelWarn, logging.MsgCleanupFailed)
	entries := decode(t, &buf, 1)
	if entries[0]["msg"] != logging.MsgCleanupFailed || entries[0]["level"] != "WARN" {
		t.Fatalf("entry = %v", entries[0])
	}
}

func TestEmitDuplicateKeyKeepsFirstValue(t *testing.T) {
	var buf bytes.Buffer
	log, err := logging.New(&buf, "info")
	if err != nil {
		t.Fatal(err)
	}
	logging.Emit(log, slog.LevelInfo, logging.MsgHealthRecovered,
		logging.Component(logging.ComponentPoller),
		logging.Component("invalid component"),
	)
	entries := decode(t, &buf, 1)
	if entries[0]["component"] != logging.ComponentPoller {
		t.Fatalf("component = %v", entries[0]["component"])
	}
}
