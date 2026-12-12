package app

import (
	"context"
	"errors"
	"log/slog"
	"testing"
)

type traceHandler struct {
	enabled bool
	records int
}

func (h *traceHandler) Enabled(_ context.Context, level slog.Level) bool {
	return h.enabled || level >= slog.LevelInfo
}
func (h *traceHandler) Handle(_ context.Context, _ slog.Record) error {
	h.records++
	return errors.New("private handler failure")
}
func (h *traceHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *traceHandler) WithGroup(string) slog.Handler      { return h }

func TestTraceLoggingFailureDoesNotAlterSourceOrEvaluation(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(map[bool]string{false: "debug disabled", true: "failing handler"}[enabled], func(t *testing.T) {
			h := &traceHandler{enabled: enabled}
			log := slog.New(h)
			f := newReliabilityFixture(t)
			f.poller.logger = log
			round := f.poller.PollScope(context.Background(), RefreshScope{Region: "mykolaiv"})
			if round.Err != nil || len(round.Results) == 0 {
				t.Fatalf("source outcome changed: %v", round.Err)
			}
			p := newPipelineFixtureWithLogger(t, log)
			if err := p.pipe.Evaluate(context.Background()); err != nil {
				t.Fatalf("evaluation outcome changed: %v", err)
			}
			if enabled && h.records == 0 {
				t.Fatal("debug handler was not exercised")
			}
		})
	}
}
