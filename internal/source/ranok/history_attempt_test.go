package ranok

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"energy-mk/internal/source"
)

type historyRecorder struct {
	reserves   int
	facts      []source.AttemptFacts
	fail       bool
	identities [][3]string
}

func (h *historyRecorder) Reserve(_ context.Context, s, r, e string) (string, error) {
	h.reserves++
	h.identities = append(h.identities, [3]string{s, r, e})
	if h.fail {
		return "", errors.New("unavailable")
	}
	return "id", nil
}
func (h *historyRecorder) Finish(_ context.Context, _ string, f source.AttemptFacts) error {
	h.facts = append(h.facts, f)
	return nil
}

type historyTransport func(*http.Request) (*http.Response, error)

func (f historyTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func TestHistoryAttemptsFollowRequests(t *testing.T) {
	calls := 0
	client, err := NewClient("https://example.test", WithRetryDelay(0), WithPayloadValidator(nil), WithHTTPClient(&http.Client{Transport: historyTransport(func(*http.Request) (*http.Response, error) {
		calls++
		status := http.StatusBadGateway
		if calls > 1 {
			status = http.StatusAccepted
		}
		return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader("abc")), Header: make(http.Header)}, nil
	})}))
	if err != nil {
		t.Fatal(err)
	}
	h := &historyRecorder{}
	ctx := source.WithAttemptRecorder(context.Background(), h)
	payload, err := client.Fetch(ctx, "mykolaiv")
	if err != nil || string(payload.Body) != "abc" {
		t.Fatalf("fetch: %v", err)
	}
	if calls != 2 || h.reserves != 2 || len(h.facts) != 2 {
		t.Fatalf("calls=%d reserves=%d facts=%+v", calls, h.reserves, h.facts)
	}
	if h.identities[0] != [3]string{"ranok", "mykolaiv", "page"} || h.facts[0].Status != 502 || h.facts[0].Class != "status" || h.facts[0].Bytes != 3 || h.facts[0].Succeeded || h.facts[1].Status != 202 || !h.facts[1].Succeeded || h.facts[1].Bytes != 3 {
		t.Fatalf("identities=%v facts=%+v", h.identities, h.facts)
	}
	h.fail = true
	if _, err := client.Fetch(ctx, "mykolaiv"); err != nil {
		t.Fatal(err)
	}
	if calls != 3 || h.reserves != 3 || len(h.facts) != 2 {
		t.Fatal("reservation failure stopped request")
	}
}
