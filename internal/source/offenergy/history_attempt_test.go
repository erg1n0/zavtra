package offenergy

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"energy-mk/internal/source"
)

type attemptHistory struct {
	reserves int
	facts    []source.AttemptFacts
	fail     bool
}

func (h *attemptHistory) Reserve(_ context.Context, sourceID, region, endpoint string) (string, error) {
	h.reserves++
	if sourceID != string(SourceID) || region != string(Region) || endpoint != "gpv" {
		panic("unexpected resource identity")
	}
	if h.fail {
		return "", errors.New("storage unavailable")
	}
	return "attempt", nil
}
func (h *attemptHistory) Finish(_ context.Context, id string, facts source.AttemptFacts) error {
	h.facts = append(h.facts, facts)
	return nil
}

type historyTransport func(*http.Request) (*http.Response, error)

func (f historyTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func TestHistoryAttemptDoesNotGateRequests(t *testing.T) {
	calls := 0
	transport := historyTransport(func(*http.Request) (*http.Response, error) {
		calls++
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("{}")), Header: make(http.Header)}, nil
	})
	client, err := NewClient("https://example.test", WithHTTPClient(&http.Client{Transport: transport}))
	if err != nil {
		t.Fatal(err)
	}
	history := &attemptHistory{}
	ctx := source.WithAttemptRecorder(context.Background(), history)
	if _, _, err := client.attempt(ctx, PathGPVQueues); err != nil {
		t.Fatal(err)
	}
	if calls != 1 || history.reserves != 1 || len(history.facts) != 1 || history.facts[0].Status != 200 || !history.facts[0].Succeeded || history.facts[0].Bytes != 2 {
		t.Fatalf("calls=%d reserves=%d facts=%+v", calls, history.reserves, history.facts)
	}
	history.fail = true
	if _, _, err := client.attempt(ctx, PathGPVQueues); err != nil {
		t.Fatal(err)
	}
	if calls != 2 || history.reserves != 2 || len(history.facts) != 1 {
		t.Fatalf("storage failure changed request: calls=%d reserves=%d facts=%+v", calls, history.reserves, history.facts)
	}
}
