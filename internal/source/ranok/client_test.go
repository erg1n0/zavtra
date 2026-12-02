package ranok_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source/ranok"
)

func supportedFixture(t *testing.T) []byte {
	t.Helper()
	body, err := os.ReadFile("testdata/client/mykolaiv-supported.html")
	if err != nil {
		t.Fatalf("read supported fixture: %v", err)
	}
	return body
}

func TestFetchReadsSupportedPayloadAndObservedCacheDirective(t *testing.T) {
	fixture := supportedFixture(t)
	var requests int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		atomic.AddInt32(&requests, 1)
		if request.Method != http.MethodGet {
			t.Errorf("method = %s, want GET", request.Method)
		}
		if request.URL.Path != "/svitlo/mykolaiv" {
			t.Errorf("path = %s, want /svitlo/mykolaiv", request.URL.Path)
		}
		if got := request.Header.Get("User-Agent"); got != "energy-mk-ranok-source/1" {
			t.Errorf("user agent = %q, want the source identity", got)
		}
		if got := request.Header.Get("Accept"); got == "" {
			t.Error("accept header must be sent")
		}
		writer.Header().Set("Cache-Control", "public, max-age=0, s-maxage=300")
		_, _ = writer.Write(fixture)
	}))
	defer server.Close()

	fixed := time.Date(2026, 11, 17, 8, 0, 0, 0, time.UTC)
	client, err := ranok.NewClient(server.URL, ranok.WithNow(func() time.Time { return fixed }))
	if err != nil {
		t.Fatalf("new client: %v", err)
	}

	payload, err := client.Fetch(context.Background(), "mykolaiv")
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if string(payload.Body) != string(fixture) {
		t.Fatal("payload body does not match the source response")
	}
	if payload.Region != "mykolaiv" || payload.StatusCode != http.StatusOK {
		t.Fatalf("payload = %+v, want mykolaiv 200", payload)
	}
	if !payload.FetchedAt.Equal(fixed) {
		t.Fatalf("fetched at = %s, want the injected clock", payload.FetchedAt)
	}
	if !payload.HasCacheMaxAge || payload.CacheMaxAge != 300*time.Second {
		t.Fatalf("cache max age = %s (set %v), want 300s", payload.CacheMaxAge, payload.HasCacheMaxAge)
	}
	if got := atomic.LoadInt32(&requests); got != 1 {
		t.Fatalf("requests = %d, want 1", got)
	}
}

func TestFetchRetriesServerErrorOnce(t *testing.T) {
	fixture := supportedFixture(t)
	var requests int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		if atomic.AddInt32(&requests, 1) == 1 {
			writer.WriteHeader(http.StatusBadGateway)
			return
		}
		_, _ = writer.Write(fixture)
	}))
	defer server.Close()

	client := newClient(t, server.URL)
	if _, err := client.Fetch(context.Background(), "mykolaiv"); err != nil {
		t.Fatalf("fetch after transient server error: %v", err)
	}
	if got := atomic.LoadInt32(&requests); got != 2 {
		t.Fatalf("requests = %d, want exactly one retry", got)
	}
}

func TestFetchDoesNotRetryClientError(t *testing.T) {
	var requests int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&requests, 1)
		writer.WriteHeader(http.StatusForbidden)
	}))
	defer server.Close()

	client := newClient(t, server.URL)
	_, err := client.Fetch(context.Background(), "mykolaiv")
	if !errors.Is(err, apperr.ErrSourceUnavailable) {
		t.Fatalf("error = %v, want ErrSourceUnavailable", err)
	}
	if got := atomic.LoadInt32(&requests); got != 1 {
		t.Fatalf("requests = %d, want no retry for 4xx", got)
	}
}

func TestFetchDoesNotRetryIncompatiblePayload(t *testing.T) {
	var requests int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&requests, 1)
		_, _ = writer.Write([]byte("<!DOCTYPE html><html><body>Тимчасово недоступно</body></html>"))
	}))
	defer server.Close()

	client := newClient(t, server.URL)
	_, err := client.Fetch(context.Background(), "mykolaiv")
	if !errors.Is(err, apperr.ErrPayloadIncompatible) {
		t.Fatalf("error = %v, want ErrPayloadIncompatible", err)
	}
	if got := atomic.LoadInt32(&requests); got != 1 {
		t.Fatalf("requests = %d, want no retry for incompatible payload", got)
	}
}

func TestFetchDoesNotRetryEmptyBody(t *testing.T) {
	var requests int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&requests, 1)
		writer.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	client := newClient(t, server.URL)
	_, err := client.Fetch(context.Background(), "mykolaiv")
	if !errors.Is(err, apperr.ErrPayloadIncompatible) {
		t.Fatalf("error = %v, want ErrPayloadIncompatible", err)
	}
	if got := atomic.LoadInt32(&requests); got != 1 {
		t.Fatalf("requests = %d, want no retry for an empty payload", got)
	}
}

type failingTransport struct {
	calls int32
}

func (f *failingTransport) RoundTrip(*http.Request) (*http.Response, error) {
	atomic.AddInt32(&f.calls, 1)
	return nil, errors.New("dial tcp: connection refused")
}

func TestFetchRetriesTransportFailureOnceThenReportsUnavailable(t *testing.T) {
	transport := &failingTransport{}
	client, err := ranok.NewClient("https://ranok.invalid", ranok.WithHTTPClient(&http.Client{Transport: transport}), ranok.WithRetryDelay(0))
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	_, err = client.Fetch(context.Background(), "mykolaiv")
	if !errors.Is(err, apperr.ErrSourceUnavailable) {
		t.Fatalf("error = %v, want ErrSourceUnavailable", err)
	}
	if got := atomic.LoadInt32(&transport.calls); got != 2 {
		t.Fatalf("attempts = %d, want exactly one retry", got)
	}
}

func TestFetchTimeoutIsBoundedAndNotSilentlySuccessful(t *testing.T) {
	var requests int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		atomic.AddInt32(&requests, 1)
		select {
		case <-request.Context().Done():
		case <-time.After(2 * time.Second):
		}
	}))
	defer server.Close()

	client, err := ranok.NewClient(server.URL, ranok.WithTimeout(30*time.Millisecond), ranok.WithRetryDelay(0))
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	start := time.Now()
	_, err = client.Fetch(context.Background(), "mykolaiv")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error = %v, want context.DeadlineExceeded", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("fetch took %s; the per-request timeout must bound each attempt", elapsed)
	}
	if got := atomic.LoadInt32(&requests); got != 2 {
		t.Fatalf("requests = %d, want one retry of the timed-out request", got)
	}
}

func TestFetchHonoursCallerCancellationWithoutRetrying(t *testing.T) {
	var requests int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		atomic.AddInt32(&requests, 1)
		<-request.Context().Done()
	}))
	defer server.Close()

	client := newClient(t, server.URL)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := client.Fetch(ctx, "mykolaiv")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
	if got := atomic.LoadInt32(&requests); got != 0 {
		t.Fatalf("requests = %d, want none after cancellation", got)
	}
}

func TestCacheDirectiveAbsentIsReportedAsUnknown(t *testing.T) {
	fixture := supportedFixture(t)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		_, _ = writer.Write(fixture)
	}))
	defer server.Close()

	client := newClient(t, server.URL)
	payload, err := client.Fetch(context.Background(), "dnipro")
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if payload.HasCacheMaxAge || payload.CacheMaxAge != 0 {
		t.Fatalf("cache max age = %s (set %v), want absent", payload.CacheMaxAge, payload.HasCacheMaxAge)
	}
}

func TestFetchRejectsRelativeBaseURL(t *testing.T) {
	if _, err := ranok.NewClient("/relative"); !errors.Is(err, apperr.ErrSourceUnavailable) {
		t.Fatalf("error = %v, want ErrSourceUnavailable", err)
	}
}

func TestPayloadRegionIsRecorded(t *testing.T) {
	fixture := supportedFixture(t)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		_, _ = writer.Write(fixture)
	}))
	defer server.Close()
	client := newClient(t, server.URL)
	payload, err := client.Fetch(context.Background(), model.RegionID("dnipro"))
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if payload.Region != "dnipro" {
		t.Fatalf("region = %s, want dnipro", payload.Region)
	}
}

func newClient(t *testing.T, baseURL string) *ranok.Client {
	t.Helper()
	client, err := ranok.NewClient(baseURL, ranok.WithRetryDelay(0))
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	return client
}
