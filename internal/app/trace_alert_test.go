package app

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
)

func TestEvaluationEmitsBoundedDebugSummary(t *testing.T) {
	var out bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: slog.LevelDebug}))
	f := newPipelineFixtureWithLogger(t, logger)
	if err := f.pipe.Evaluate(context.Background()); err != nil {
		t.Fatalf("evaluate: %v", err)
	}
	text := out.String()
	if !strings.Contains(text, `"msg":"alert evaluation summary"`) || !strings.Contains(text, `"count":`) || !strings.Contains(text, `"duration_ms":`) {
		t.Fatalf("missing summary: %s", text)
	}
}
