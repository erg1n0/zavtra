package miyinvertor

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

type bodyHistoryRecorder struct {
	historyRecorder
	bodies map[string][]byte
}

func (h *bodyHistoryRecorder) CaptureBody(_ context.Context, id string, body []byte) {
	h.bodies[id] = append([]byte(nil), body...)
}

func TestHistoryCapturesOnlySuccessfulParserInput(t *testing.T) {
	calls := 0
	client, err := NewClient("https://example.test", WithRetryDelay(0), WithHTTPClient(&http.Client{Transport: historyTransport(func(*http.Request) (*http.Response, error) {
		calls++
		if calls == 1 {
			return &http.Response{StatusCode: http.StatusBadGateway, Body: io.NopCloser(strings.NewReader("error page")), Header: make(http.Header)}, nil
		}
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("  exact\nbody  ")), Header: make(http.Header)}, nil
	})}))
	if err != nil {
		t.Fatal(err)
	}
	h := &bodyHistoryRecorder{bodies: make(map[string][]byte)}
	payload, err := client.FetchPage(source.WithAttemptRecorder(context.Background(), h), PageMykolaiv)
	if err != nil || string(payload.Body) != "  exact\nbody  " {
		t.Fatalf("fetch body=%q err=%v", payload.Body, err)
	}
	if len(h.bodies) != 1 || string(h.bodies["id"]) != string(payload.Body) {
		t.Fatalf("captured bodies=%q", h.bodies)
	}
}

func TestHistoryDoesNotCaptureRedirectTarget(t *testing.T) {
	client, err := NewClient("https://example.test", WithHTTPClient(&http.Client{Transport: historyTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == "/grafik/mykolaiv" {
			return &http.Response{StatusCode: http.StatusFound, Header: http.Header{"Location": []string{"https://other.test/target"}}, Body: io.NopCloser(strings.NewReader("")), Request: r}, nil
		}
		return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader("target")), Request: r}, nil
	})}))
	if err != nil {
		t.Fatal(err)
	}
	h := &bodyHistoryRecorder{bodies: make(map[string][]byte)}
	payload, err := client.FetchPage(source.WithAttemptRecorder(context.Background(), h), PageMykolaiv)
	if err != nil || string(payload.Body) != "target" || len(h.bodies) != 0 {
		t.Fatalf("fetch body=%q err=%v captures=%d", payload.Body, err, len(h.bodies))
	}
}

func TestHistoryOversizedInputDoesNotChangeFetch(t *testing.T) {
	body := strings.Repeat("x", 4194305)
	client, err := NewClient("https://example.test", WithHTTPClient(&http.Client{Transport: historyTransport(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}, nil
	})}))
	if err != nil {
		t.Fatal(err)
	}
	h := &bodyHistoryRecorder{bodies: make(map[string][]byte)}
	payload, err := client.FetchPage(source.WithAttemptRecorder(context.Background(), h), PageMykolaiv)
	if err != nil || string(payload.Body) != body {
		t.Fatalf("oversized fetch length=%d err=%v", len(payload.Body), err)
	}
}

type historyTransport func(*http.Request) (*http.Response, error)

func (f historyTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestHistoryAttemptsFollowRequests(t *testing.T) {
	calls := 0
	client, err := NewClient("https://example.test", WithRetryDelay(0), WithHTTPClient(&http.Client{Transport: historyTransport(func(*http.Request) (*http.Response, error) {
		calls++
		status := http.StatusBadGateway
		if calls > 1 {
			status = http.StatusOK
		}
		return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader("abc")), Header: make(http.Header)}, nil
	})}))
	if err != nil {
		t.Fatal(err)
	}
	h := &historyRecorder{}
	ctx := source.WithAttemptRecorder(context.Background(), h)
	payload, err := client.FetchPage(ctx, PageMykolaiv)
	if err != nil || string(payload.Body) != "abc" {
		t.Fatalf("fetch: %v", err)
	}
	if calls != 2 || h.reserves != 2 || len(h.facts) != 2 {
		t.Fatalf("calls=%d reserves=%d facts=%+v", calls, h.reserves, h.facts)
	}
	if h.identities[0] != [3]string{"miyinvertor", "mykolaiv", "mykolaiv"} || h.facts[0].Status != 502 || h.facts[0].Class != "status" || h.facts[0].Bytes != 3 || h.facts[0].Succeeded || h.facts[1].Status != 200 || !h.facts[1].Succeeded || h.facts[1].Bytes != 3 {
		t.Fatalf("identities=%v facts=%+v", h.identities, h.facts)
	}
	h.fail = true
	if _, err := client.FetchPage(ctx, PageMykolaiv); err != nil {
		t.Fatal(err)
	}
	if calls != 3 || h.reserves != 3 || len(h.facts) != 2 {
		t.Fatalf("reservation failure stopped request")
	}
}

func TestHistoryRejectsNonOKStatus(t *testing.T) {
	calls := 0
	client, err := NewClient("https://example.test", WithRetryDelay(0), WithHTTPClient(&http.Client{Transport: historyTransport(func(*http.Request) (*http.Response, error) {
		calls++
		return &http.Response{StatusCode: http.StatusAccepted, Body: io.NopCloser(strings.NewReader("abc")), Header: make(http.Header)}, nil
	})}))
	if err != nil {
		t.Fatal(err)
	}
	h := &historyRecorder{}
	_, err = client.FetchPage(source.WithAttemptRecorder(context.Background(), h), PageDniproCEK)
	if err == nil || calls != 1 || len(h.facts) != 1 || h.facts[0].Succeeded || h.facts[0].Class != "status" || h.facts[0].Bytes != 3 || h.identities[0] != [3]string{"miyinvertor", "dnipro", "dnipro-cek"} {
		t.Fatalf("err=%v calls=%d facts=%+v identities=%v", err, calls, h.facts, h.identities)
	}
}

func TestHistoryRecordsResponseStatusOnRedirectError(t *testing.T) {
	redirectErr := errors.New("redirect rejected")
	calls := 0
	client := newTestClient(t, "https://example.test", WithRetryDelay(0), WithHTTPClient(&http.Client{
		Transport: historyTransport(func(*http.Request) (*http.Response, error) {
			calls++
			return &http.Response{StatusCode: http.StatusFound, Header: http.Header{"Location": []string{"/other"}}, Body: io.NopCloser(strings.NewReader(""))}, nil
		}),
		CheckRedirect: func(*http.Request, []*http.Request) error { return redirectErr },
	}))
	h := &historyRecorder{}
	_, err := client.FetchPage(source.WithAttemptRecorder(context.Background(), h), PageMykolaiv)
	if !errors.Is(err, redirectErr) || calls != 2 || len(h.facts) != 2 {
		t.Fatalf("err=%v calls=%d facts=%+v", err, calls, h.facts)
	}
	for _, fact := range h.facts {
		if fact.Status != http.StatusFound || fact.Class != "transport" || fact.Succeeded {
			t.Fatalf("unexpected history: %+v", fact)
		}
	}
}

func TestHistoryMiyinvertorResponseLimit(t *testing.T) {
	const limit = 8 * 1024 * 1024
	tests := []struct {
		name      string
		page      Page
		status    int
		size      int
		wantClass string
		wantCalls int
		wantOK    bool
	}{
		{"below", PageMykolaiv, http.StatusOK, limit - 1, "", 1, true},
		{"exact", PageDniproCEK, http.StatusOK, limit, "", 1, true},
		{"above", PageMykolaiv, http.StatusOK, limit + 1, "size", 1, false},
		{"client status", PageDniproCEK, http.StatusBadRequest, limit + 1, "status", 1, false},
		{"server status", PageMykolaiv, http.StatusBadGateway, limit + 4096, "status", 2, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			calls := 0
			body := strings.Repeat("x", tt.size)
			client := newTestClient(t, "https://example.test", WithRetryDelay(0), WithHTTPClient(&http.Client{Transport: historyTransport(func(*http.Request) (*http.Response, error) {
				calls++
				return &http.Response{StatusCode: tt.status, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}, nil
			})}))
			h := &bodyHistoryRecorder{bodies: make(map[string][]byte)}
			payload, err := client.FetchPage(source.WithAttemptRecorder(context.Background(), h), tt.page)
			if (err == nil) != tt.wantOK || calls != tt.wantCalls || len(h.facts) != tt.wantCalls {
				t.Fatalf("err=%v calls=%d facts=%+v", err, calls, h.facts)
			}
			if tt.wantOK {
				if len(payload.Body) != tt.size || payload.StatusCode != tt.status {
					t.Fatalf("payload size=%d status=%d", len(payload.Body), payload.StatusCode)
				}
			} else if len(payload.Body) != 0 {
				t.Fatalf("failed fetch returned %d body bytes", len(payload.Body))
			}
			if tt.wantOK {
				if len(h.bodies["id"]) != tt.size {
					t.Fatalf("captured size=%d", len(h.bodies["id"]))
				}
			} else if len(h.bodies) != 0 {
				t.Fatalf("unexpected body captures: %d", len(h.bodies))
			}
			wantBytes := tt.size
			if wantBytes > limit+1 {
				wantBytes = limit + 1
			}
			for _, fact := range h.facts {
				if fact.Status != tt.status || fact.Class != tt.wantClass || fact.Succeeded != tt.wantOK || fact.Bytes != int64(wantBytes) {
					t.Fatalf("unexpected history: %+v", fact)
				}
			}
		})
	}
}
