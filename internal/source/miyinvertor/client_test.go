package miyinvertor

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
)

// fixture reads one committed, observed operator page capture.
func fixture(t *testing.T, name string) []byte {
	t.Helper()
	body, err := os.ReadFile("testdata/" + name + ".html")
	if err != nil {
		t.Fatalf("read fixture %s: %v", name, err)
	}
	return body
}

func newTestClient(t *testing.T, baseURL string, options ...Option) *Client {
	t.Helper()
	client, err := NewClient(baseURL, options...)
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	return client
}

func TestClientFetchReadsOperatorPage(t *testing.T) {
	body := fixture(t, "mykolaiv")
	var requests int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		atomic.AddInt32(&requests, 1)
		if request.Method != http.MethodGet {
			t.Errorf("method = %s, want GET", request.Method)
		}
		if request.URL.Path != "/grafik/mykolaiv" {
			t.Errorf("path = %s, want /grafik/mykolaiv", request.URL.Path)
		}
		if got := request.Header.Get("User-Agent"); got != userAgent {
			t.Errorf("user agent = %q, want %q", got, userAgent)
		}
		if got := request.Header.Get("Accept"); got == "" {
			t.Error("accept header must be sent")
		}
		writer.Header().Set("Cache-Control", "public, max-age=0, s-maxage=600")
		_, _ = writer.Write(body)
	}))
	defer server.Close()

	fixed := time.Date(2026, 11, 23, 10, 0, 0, 0, time.UTC)
	client := newTestClient(t, server.URL, WithNow(func() time.Time { return fixed }))

	payload, err := client.FetchPage(context.Background(), PageMykolaiv)
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if string(payload.Body) != string(body) {
		t.Fatal("payload body does not match the source response")
	}
	if payload.Page != PageMykolaiv || payload.Region != "mykolaiv" || payload.Operator != "mykolaivoblenergo" {
		t.Fatalf("payload = %+v, want mykolaiv/mykolaivoblenergo", payload)
	}
	if payload.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", payload.StatusCode)
	}
	if !payload.FetchedAt.Equal(fixed) {
		t.Fatalf("fetched at = %s, want the injected clock", payload.FetchedAt)
	}
	if !payload.HasCacheMaxAge || payload.CacheMaxAge != 600*time.Second {
		t.Fatalf("cache max age = %s (set %v), want 600s", payload.CacheMaxAge, payload.HasCacheMaxAge)
	}
	if got := atomic.LoadInt32(&requests); got != 1 {
		t.Fatalf("requests = %d, want 1", got)
	}
}

func TestClientFetchesEachOperatorPage(t *testing.T) {
	cases := []struct {
		page     Page
		path     string
		region   model.RegionID
		operator model.OperatorID
		fixture  string
	}{
		{PageMykolaiv, "/grafik/mykolaiv", "mykolaiv", "mykolaivoblenergo", "mykolaiv"},
		{PageDniproCEK, "/grafik/dnipro-cek", "dnipro", "tsek", "dnipro-cek"},
		{PageDnipro, "/grafik/dnipro", "dnipro", "dnem", "mykolaiv"},
	}
	for _, testCase := range cases {
		t.Run(string(testCase.page), func(t *testing.T) {
			body := fixture(t, testCase.fixture)
			var requestedPath string
			server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
				requestedPath = request.URL.Path
				_, _ = writer.Write(body)
			}))
			defer server.Close()

			client := newTestClient(t, server.URL)
			payload, err := client.FetchPage(context.Background(), testCase.page)
			if err != nil {
				t.Fatalf("fetch: %v", err)
			}
			if requestedPath != testCase.path {
				t.Fatalf("requested %s, want %s", requestedPath, testCase.path)
			}
			if payload.Region != testCase.region || payload.Operator != testCase.operator {
				t.Fatalf("payload identity = %s/%s, want %s/%s",
					payload.Region, payload.Operator, testCase.region, testCase.operator)
			}
		})
	}
}

func TestClientDoesNotRetryClientErrors(t *testing.T) {
	for _, status := range []int{http.StatusNotFound, http.StatusForbidden, http.StatusTooManyRequests} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			var requests int32
			server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
				atomic.AddInt32(&requests, 1)
				writer.WriteHeader(status)
			}))
			defer server.Close()

			client := newTestClient(t, server.URL, WithRetryDelay(0))
			_, err := client.FetchPage(context.Background(), PageMykolaiv)
			if !errors.Is(err, apperr.ErrSourceUnavailable) {
				t.Fatalf("error = %v, want %v", err, apperr.ErrSourceUnavailable)
			}
			if got := atomic.LoadInt32(&requests); got != 1 {
				t.Fatalf("requests = %d, want exactly 1 (no retry on 4xx)", got)
			}
		})
	}
}

func TestClientRetriesServerErrorOnce(t *testing.T) {
	body := fixture(t, "mykolaiv")
	var requests int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		if atomic.AddInt32(&requests, 1) == 1 {
			writer.WriteHeader(http.StatusBadGateway)
			return
		}
		_, _ = writer.Write(body)
	}))
	defer server.Close()

	client := newTestClient(t, server.URL, WithRetryDelay(0))
	payload, err := client.FetchPage(context.Background(), PageMykolaiv)
	if err != nil {
		t.Fatalf("fetch after one transient server error: %v", err)
	}
	if len(payload.Body) == 0 {
		t.Fatal("expected the recovered payload body")
	}
	if got := atomic.LoadInt32(&requests); got != 2 {
		t.Fatalf("requests = %d, want 2", got)
	}
}

func TestClientRetryIsBoundedToOneRetry(t *testing.T) {
	var requests int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&requests, 1)
		writer.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()

	client := newTestClient(t, server.URL, WithRetryDelay(0))
	_, err := client.FetchPage(context.Background(), PageMykolaiv)
	if !errors.Is(err, apperr.ErrSourceUnavailable) {
		t.Fatalf("error = %v, want %v", err, apperr.ErrSourceUnavailable)
	}
	if got := atomic.LoadInt32(&requests); got != 2 {
		t.Fatalf("requests = %d, want exactly 2 (one bounded retry)", got)
	}
}

func TestClientRetriesTransportFailureOnce(t *testing.T) {
	body := fixture(t, "mykolaiv")
	var attempts int32
	transport := roundTripFunc(func(*http.Request) (*http.Response, error) {
		if atomic.AddInt32(&attempts, 1) == 1 {
			return nil, errors.New("temporary transport failure")
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     make(http.Header),
			Body:       io.NopCloser(strings.NewReader(string(body))),
		}, nil
	})
	client := newTestClient(t, "https://miyinvertor.example", WithHTTPClient(&http.Client{Transport: transport}), WithRetryDelay(0))

	payload, err := client.FetchPage(context.Background(), PageMykolaiv)
	if err != nil {
		t.Fatalf("fetch after transient transport failure: %v", err)
	}
	if len(payload.Body) == 0 {
		t.Fatal("expected the recovered payload body")
	}
	if got := atomic.LoadInt32(&attempts); got != 2 {
		t.Fatalf("attempts = %d, want 2", got)
	}
}

func TestClientDoesNotRetryCallerCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	var requests int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&requests, 1)
		cancel()
		writer.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()
	defer cancel()

	client := newTestClient(t, server.URL, WithRetryDelay(0))
	_, err := client.FetchPage(ctx, PageMykolaiv)
	if err == nil {
		t.Fatal("expected a cancellation error")
	}
	if !errors.Is(err, context.Canceled) && !errors.Is(err, apperr.ErrSourceUnavailable) {
		t.Fatalf("error = %v, want a cancellation or source-unavailable cause", err)
	}
	if got := atomic.LoadInt32(&requests); got != 1 {
		t.Fatalf("requests = %d, want exactly 1 (caller cancellation is not retried)", got)
	}
}

func TestClientAppliesBoundedPerRequestTimeout(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		time.Sleep(300 * time.Millisecond)
		_, _ = writer.Write([]byte("late"))
	}))
	defer server.Close()

	client := newTestClient(t, server.URL, WithTimeout(40*time.Millisecond), WithRetryDelay(0))
	started := time.Now()
	_, err := client.FetchPage(context.Background(), PageMykolaiv)
	if !errors.Is(err, apperr.ErrSourceUnavailable) {
		t.Fatalf("error = %v, want %v", err, apperr.ErrSourceUnavailable)
	}
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Fatalf("fetch took %s, want a bounded per-request timeout", elapsed)
	}
}

func TestFetchKeepsOperatorsIndependent(t *testing.T) {
	cek := fixture(t, "dnipro-cek")
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/grafik/dnipro-cek":
			_, _ = writer.Write(cek)
		case "/grafik/dnipro":
			writer.WriteHeader(http.StatusInternalServerError)
		default:
			writer.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	client := newTestClient(t, server.URL, WithRetryDelay(0))
	fetches, err := client.Fetch(context.Background(), source.FetchRequest{Region: "dnipro", Kind: source.CapabilitySchedules})
	if err != nil {
		t.Fatalf("fetch region: %v", err)
	}
	if len(fetches) != 2 {
		t.Fatalf("outcomes = %d, want one per operator", len(fetches))
	}
	byOperator := make(map[model.OperatorID]source.OperatorFetch, len(fetches))
	for _, fetch := range fetches {
		byOperator[fetch.Operator] = fetch
	}
	dnem, ok := byOperator["dnem"]
	if !ok || dnem.Err == nil || !errors.Is(dnem.Err, apperr.ErrSourceUnavailable) {
		t.Fatalf("dnem outcome = %+v, want an independent source-unavailable failure", dnem)
	}
	tsek, ok := byOperator["tsek"]
	if !ok || tsek.Err != nil {
		t.Fatalf("tsek outcome = %+v, want a successful payload", tsek)
	}
	if tsek.Payload.Source != SourceID || tsek.Payload.Region != "dnipro" || tsek.OperatorName == "" {
		t.Fatalf("tsek provenance = %s/%s/%s", tsek.Payload.Source, tsek.Payload.Region, tsek.OperatorName)
	}
}

func TestNewClientRejectsInvalidBaseURL(t *testing.T) {
	if _, err := NewClient("not-a-url"); !errors.Is(err, apperr.ErrSourceUnavailable) {
		t.Fatalf("error = %v, want %v", err, apperr.ErrSourceUnavailable)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}
