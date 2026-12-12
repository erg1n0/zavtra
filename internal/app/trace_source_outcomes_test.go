package app

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"energy-mk/internal/apperr"
	"energy-mk/internal/source"
	"energy-mk/internal/source/offenergy"
)

func TestTraceSourceOutcomes(t *testing.T) {
	for _, tc := range []struct {
		name         string
		setup        func(*reliabilityFixture)
		wantDecision bool
		wantErr      bool
	}{
		{name: "primary usable"},
		{name: "both fail", wantDecision: true, wantErr: true, setup: func(f *reliabilityFixture) {
			f.official.fetch = func(context.Context, source.FetchRequest) ([]source.OperatorFetch, error) {
				return []source.OperatorFetch{{Operator: offenergy.Operator, Err: apperr.ErrSourceUnavailable}}, nil
			}
			f.fallback.fetch = func(context.Context, source.FetchRequest) ([]source.OperatorFetch, error) {
				return nil, apperr.ErrSourceUnavailable
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newReliabilityFixture(t)
			var out bytes.Buffer
			f.poller.logger = slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: slog.LevelDebug}))
			if tc.setup != nil {
				tc.setup(f)
			}
			round := f.poller.PollScope(context.Background(), RefreshScope{Region: "mykolaiv"})
			if (round.Err != nil) != tc.wantErr {
				t.Fatalf("error = %v", round.Err)
			}
			if got := strings.Contains(out.String(), `"reason":"fallback_consulted"`); got != tc.wantDecision {
				t.Fatalf("fallback decision=%v output=%s", got, out.String())
			}
		})
	}
}

func TestTraceFailedCommitAndShutdown(t *testing.T) {
	t.Run("commit", func(t *testing.T) {
		f := newReliabilityFixture(t)
		var out bytes.Buffer
		f.poller.logger = slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: slog.LevelDebug}))
		failure := errors.New("private-commit-failure")
		f.poller.commit = failingRoundCommit{err: failure}
		round := f.poller.PollScope(context.Background(), RefreshScope{Region: "mykolaiv"})
		if !errors.Is(round.Err, failure) {
			t.Fatalf("lost error identity: %v", round.Err)
		}
		if strings.Contains(out.String(), `"msg":"schedule revision"`) || strings.Contains(out.String(), failure.Error()) {
			t.Fatalf("bad output: %s", out.String())
		}
	})
	t.Run("cancellation", func(t *testing.T) {
		f := newReliabilityFixture(t)
		var out bytes.Buffer
		f.poller.logger = slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: slog.LevelDebug}))
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		f.poller.PollScope(ctx, RefreshScope{Region: "mykolaiv"})
		if strings.Contains(out.String(), `"reason":"fallback_consulted"`) || strings.Contains(out.String(), `"level":"ERROR"`) {
			t.Fatalf("shutdown output: %s", out.String())
		}
	})
}
