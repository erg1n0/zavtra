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

func TestFallbackDecisionAndCommittedRevisions(t *testing.T) {
	f := newReliabilityFixture(t)
	var out bytes.Buffer
	f.poller.logger = slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: slog.LevelDebug}))
	f.official.fetch = func(context.Context, source.FetchRequest) ([]source.OperatorFetch, error) {
		return []source.OperatorFetch{{Operator: offenergy.Operator, Err: apperr.ErrSourceUnavailable}}, nil
	}
	round := f.poller.PollScope(context.Background(), RefreshScope{Region: "mykolaiv"})
	if round.Err != nil && !errors.Is(round.Err, apperr.ErrSourceUnavailable) {
		t.Fatalf("unexpected result: %v", round.Err)
	}
	text := out.String()
	if !strings.Contains(text, `"reason":"fallback_consulted"`) || !strings.Contains(text, `"msg":"schedule revision"`) || !strings.Contains(text, `"stage":"commit"`) {
		t.Fatalf("missing decision or committed revision: %s", text)
	}
}
