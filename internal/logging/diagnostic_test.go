package logging_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"energy-mk/internal/logging"
)

// faultHandler is a diagnostic sink that can fail or panic at every handler
// boundary so the isolation contract is observable without a real transport.
type faultHandler struct {
	enabled bool

	panicEnabled   bool
	panicHandle    bool
	panicWithAttrs bool
	panicWithGroup bool
	handleErr      error
	derived        slog.Handler

	enabledCalls   int
	handleCalls    int
	withAttrsCalls int
	withGroupCalls int
}

func (h *faultHandler) Enabled(context.Context, slog.Level) bool {
	h.enabledCalls++
	if h.panicEnabled {
		panic("enabled failure")
	}
	return h.enabled
}

func (h *faultHandler) Handle(context.Context, slog.Record) error {
	h.handleCalls++
	if h.panicHandle {
		panic("handle failure")
	}
	return h.handleErr
}

func (h *faultHandler) WithAttrs([]slog.Attr) slog.Handler {
	h.withAttrsCalls++
	if h.panicWithAttrs {
		panic("derivation failure")
	}
	if h.derived != nil {
		return h.derived
	}
	return h
}

func (h *faultHandler) WithGroup(string) slog.Handler {
	h.withGroupCalls++
	if h.panicWithGroup {
		panic("group failure")
	}
	if h.derived != nil {
		return h.derived
	}
	return h
}

func TestIsolatedHandlerContainsEnabledPanic(t *testing.T) {
	handler := &faultHandler{enabled: true, panicEnabled: true}
	log := slog.New(logging.IsolateHandler(handler))

	if log.Enabled(t.Context(), slog.LevelInfo) {
		t.Fatal("a panicking Enabled reported enabled")
	}
	built := 0
	if detail, ok := logging.DiagnosticDetail(t.Context(), log, slog.LevelDebug, func() int { built++; return 1 }); ok || detail != 0 || built != 0 {
		t.Fatalf("disabled detail = %v/%v, builder calls = %d; want zero value and no build", detail, ok, built)
	}
	log.Info("observed work", "key", "value")
	if handler.handleCalls != 0 {
		t.Fatalf("Handle calls = %d, want 0 when Enabled panics", handler.handleCalls)
	}
}

func TestIsolatedHandlerContainsHandleFaultsOnce(t *testing.T) {
	record := slog.NewRecord(time.Now(), slog.LevelInfo, "direct", 0)
	for _, tc := range []struct {
		name        string
		panicHandle bool
		handleErr   error
	}{
		{name: "panicking", panicHandle: true},
		{name: "failing", handleErr: errors.New("sink failure")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler := &faultHandler{enabled: true, panicHandle: tc.panicHandle, handleErr: tc.handleErr}
			log := slog.New(logging.IsolateHandler(handler))

			if err := log.Handler().Handle(t.Context(), record); err != nil {
				t.Fatalf("isolated Handle returned %v, want nil", err)
			}
			log.Info("observed work", "key", "value")
			if handler.handleCalls != 2 {
				t.Fatalf("Handle calls = %d, want 2 (one per invocation, no recursion or retry)", handler.handleCalls)
			}
		})
	}
}

func TestIsolatedHandlerContainsDerivationFaults(t *testing.T) {
	handler := &faultHandler{enabled: true, panicWithAttrs: true, panicWithGroup: true}
	log := slog.New(logging.IsolateHandler(handler))

	child := log.With("key", "value")
	if child == nil {
		t.Fatal("derivation panic lost the logger")
	}
	group := child.WithGroup("group")
	if group == nil {
		t.Fatal("group panic lost the logger")
	}
	group.Info("observed work")

	if handler.withAttrsCalls != 1 || handler.withGroupCalls != 1 {
		t.Fatalf("derivation calls = %d/%d, want 1/1 with no recursion", handler.withAttrsCalls, handler.withGroupCalls)
	}
	if handler.handleCalls != 1 {
		t.Fatalf("Handle calls = %d, want 1 after a failed derivation", handler.handleCalls)
	}
}

func TestIsolatedHandlerWithNilInnerIsSilent(t *testing.T) {
	log := slog.New(logging.IsolateHandler(nil))
	if log.Enabled(t.Context(), slog.LevelInfo) {
		t.Fatal("nil diagnostic handler reported enabled")
	}
	log.Info("observed work", "key", "value")
}

func TestIsolatedHandlerKeepsDerivedHandlersIsolated(t *testing.T) {
	record := slog.NewRecord(time.Now(), slog.LevelInfo, "derived", 0)
	for _, tc := range []struct {
		name   string
		derive func(*slog.Logger) *slog.Logger
	}{
		{name: "attributes", derive: func(log *slog.Logger) *slog.Logger { return log.With("key", "value") }},
		{name: "group", derive: func(log *slog.Logger) *slog.Logger { return log.WithGroup("group") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			derived := &faultHandler{enabled: true, panicHandle: true}
			base := &faultHandler{enabled: true, derived: derived}
			child := tc.derive(slog.New(logging.IsolateHandler(base)))

			if err := child.Handler().Handle(t.Context(), record); err != nil {
				t.Fatalf("derived Handle returned %v, want nil", err)
			}
			if derived.handleCalls != 1 {
				t.Fatalf("derived Handle calls = %d, want 1", derived.handleCalls)
			}
		})
	}
}

type panicWriter struct{}

func (panicWriter) Write([]byte) (int, error) { panic("writer failure") }

func TestNewContainsSinkPanic(t *testing.T) {
	log, err := logging.New(panicWriter{}, "info")
	if err != nil {
		t.Fatal(err)
	}
	// A broken diagnostic sink is contained at its invocation boundary; the
	// observed operation continues.
	log.Info("legacy diagnostic", "key", "value")
}

func TestDiagnosticDetailBuildsOnlyWhenEnabled(t *testing.T) {
	log := slog.New(logging.IsolateHandler(slog.NewJSONHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelDebug})))
	built := 0

	detail, ok := logging.DiagnosticDetail(t.Context(), log, slog.LevelDebug, func() int { built++; return 7 })
	if !ok || detail != 7 || built != 1 {
		t.Fatalf("enabled detail = %v/%v, builder calls = %d; want 7/true/1", detail, ok, built)
	}
	if detail, ok := logging.DiagnosticDetail(t.Context(), log, logging.LevelTrace, func() int { built++; return 9 }); ok || detail != 0 || built != 1 {
		t.Fatalf("TRACE detail below DEBUG = %v/%v, builder calls = %d; want zero value and no build", detail, ok, built)
	}
	if detail, ok := logging.DiagnosticDetail(t.Context(), nil, slog.LevelError, func() int { built++; return 9 }); ok || detail != 0 || built != 1 {
		t.Fatalf("nil logger detail = %v/%v, builder calls = %d; want zero value and no build", detail, ok, built)
	}
}

func TestDiagnosticDetailDisabledDoesNotAllocate(t *testing.T) {
	log := slog.New(logging.IsolateHandler(slog.NewJSONHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelInfo})))
	ctx := context.Background()
	built := 0
	build := func() []byte {
		built++
		return make([]byte, 4096)
	}

	allocs := testing.AllocsPerRun(200, func() {
		logging.DiagnosticDetail(ctx, log, slog.LevelDebug, build)
	})
	if built != 0 {
		t.Fatalf("builder calls = %d, want 0 while disabled", built)
	}
	if allocs != 0 {
		t.Fatalf("disabled detail allocated %.2f objects per run, want 0", allocs)
	}
}
