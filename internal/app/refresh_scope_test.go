package app

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/logging"
)

// scopeProbeRound reports the scope the refresh root exposes to its round.
func scopeProbeRound(scopes chan<- logging.Scope) RefreshRound {
	return func(ctx context.Context, _ RefreshScope) error {
		scope, ok := logging.ScopeFromContext(ctx)
		if !ok {
			scope = logging.Scope{JobID: "missing"}
		}
		scopes <- scope
		logging.FromContext(ctx, slog.New(slog.DiscardHandler)).Info("refresh nested record")
		return nil
	}
}

func TestRefreshReusesSchedulerJobScope(t *testing.T) {
	scopes := make(chan logging.Scope, 1)
	service := newTestRefreshWithHandler(t, &scriptedLeases{}, time.Minute, scopeProbeRound(scopes), slog.DiscardHandler)
	parent := logging.Scope{JobID: "source_poll-abc123", TraceID: "trace-abc123"}
	ctx := logging.WithScope(context.Background(), parent)
	if err := service.Refresh(ctx, mkoScope); err != nil {
		t.Fatalf("refresh: %v", err)
	}
	scope := <-scopes
	if scope.JobID != parent.JobID || scope.TraceID != parent.TraceID {
		t.Fatalf("round scope = %+v, want the scheduler scope reused exactly once", scope)
	}
}

func TestRefreshRootGeneratesOneJobAndTraceScope(t *testing.T) {
	scopes := make(chan logging.Scope, 1)
	service := newTestRefreshWithHandler(t, &scriptedLeases{}, time.Minute, scopeProbeRound(scopes), slog.DiscardHandler)
	if err := service.Refresh(context.Background(), mkoScope); err != nil {
		t.Fatalf("refresh: %v", err)
	}
	scope := <-scopes
	if !strings.HasPrefix(scope.JobID, "refresh-") || scope.TraceID == "" {
		t.Fatalf("root scope = %+v, want one refresh job and trace identifier", scope)
	}
}

func TestDeliveryHandoffStartsFromACleanSink(t *testing.T) {
	var buf bytes.Buffer
	base, err := logging.New(&buf, "info")
	if err != nil {
		t.Fatal(err)
	}
	delivery := newDeliveryDiagnostics(base)
	ctx := logging.WithScope(context.Background(), logging.Scope{JobID: "source_poll-abc123", TraceID: "trace-abc123"})
	delivery.InfoContext(ctx, logging.MsgDeliveryRetryScheduled,
		"delivery_id", "0123456789abcdef0123456789abcdef",
		"attempt", 1,
		"error_class", "unreachable",
		"delivery_state", "pending",
		"kind", "start",
		"reason", "retryable",
	)
	out := buf.String()
	if out == "" {
		t.Fatal("delivery record was dropped")
	}
	for _, key := range []string{logging.AttrRequestID, logging.AttrJobID, logging.AttrTraceID} {
		if strings.Contains(out, key) {
			t.Fatalf("delivery record inherited %q from the parent scope: %s", key, out)
		}
	}
}
