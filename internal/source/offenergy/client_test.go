package offenergy

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/source"
)

type recordingServer struct {
	mu    sync.Mutex
	paths map[string]int
}

func newFixtureServer(t *testing.T, fail map[string]int) (*httptest.Server, *recordingServer) {
	t.Helper()
	record := &recordingServer{paths: make(map[string]int)}
	fixtures := map[string]string{
		PathGPVQueues:  fixture(t, "queues-type3"),
		PathGAVQueues:  fixture(t, "gav-clear"),
		PathSGAVQueues: fixture(t, "sgav-clear"),
		PathTimeSeries: fixture(t, "time-series"),
		PathActiveDays: fixture(t, "active-nov30"),
	}
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		record.mu.Lock()
		record.paths[request.URL.Path]++
		record.mu.Unlock()
		if request.Method != http.MethodGet {
			t.Errorf("method = %s, want GET", request.Method)
		}
		if request.Header.Get("User-Agent") == "" || request.Header.Get("Accept") != "application/json" {
			t.Errorf("missing request headers for %s", request.URL.Path)
		}
		if status, ok := fail[request.URL.Path]; ok {
			writer.WriteHeader(status)
			return
		}
		body, ok := fixtures[request.URL.Path]
		if !ok {
			t.Errorf("unexpected path %s", request.URL.Path)
			writer.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = writer.Write([]byte(body))
	}))
	t.Cleanup(server.Close)
	return server, record
}

func TestFetchEndpointOverflowIsCapacityFailure(t *testing.T) {
	for _, path := range []string{PathGPVQueues, PathGAVQueues} {
		t.Run(path, func(t *testing.T) {
			var mu sync.Mutex
			hits := make(map[string]int)
			transport := historyTransport(func(r *http.Request) (*http.Response, error) {
				mu.Lock()
				hits[r.URL.Path]++
				mu.Unlock()
				body := `[]`
				if r.URL.Path == path {
					body = strings.Repeat("x", 33)
				}
				return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body)), Header: make(http.Header)}, nil
			})
			client, err := NewClient("https://example.test", WithMaxBodyBytes(32), WithHTTPClient(&http.Client{Transport: transport}))
			if err != nil {
				t.Fatal(err)
			}
			outcomes, err := client.Fetch(context.Background(), source.FetchRequest{Region: Region, Kind: source.CapabilitySchedules})
			if err != nil || len(outcomes) != 1 || !errors.Is(outcomes[0].Err, apperr.ErrSourceUnavailable) || errors.Is(outcomes[0].Err, apperr.ErrPayloadIncompatible) || len(outcomes[0].Payload.Body) != 0 {
				t.Fatalf("overflow outcome = %+v, error = %v", outcomes, err)
			}
			if hits[path] != 1 {
				t.Fatalf("overflow endpoint requests = %d", hits[path])
			}
		})
	}
}

func TestFetchReadsFiveEndpointsAndRoundTrips(t *testing.T) {
	server, record := newFixtureServer(t, nil)
	fixed := time.Date(2026, 11, 30, 21, 20, 42, 0, time.UTC)
	client, err := NewClient(server.URL, WithNow(func() time.Time { return fixed }))
	if err != nil {
		t.Fatalf("new client: %v", err)
	}

	fetches, err := client.Fetch(context.Background(), source.FetchRequest{Region: Region, Kind: source.CapabilitySchedules})
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if len(fetches) != 1 {
		t.Fatalf("outcomes = %d, want one operator outcome", len(fetches))
	}
	outcome := fetches[0]
	if outcome.Err != nil {
		t.Fatalf("operator error: %v", outcome.Err)
	}
	if outcome.Operator != Operator || outcome.OperatorName != OperatorName {
		t.Fatalf("operator = %s/%s", outcome.Operator, outcome.OperatorName)
	}
	payload := outcome.Payload
	if payload.Source != SourceID || payload.Region != Region || payload.StructureVersion != PayloadVersion {
		t.Fatalf("payload identity = %+v", payload)
	}
	if !payload.FetchedAt.Equal(fixed) {
		t.Fatalf("fetched at = %s, want injected clock", payload.FetchedAt)
	}

	bundle, err := ParseBundle(payload.Body, payload.FetchedAt)
	if err != nil {
		t.Fatalf("parse envelope: %v", err)
	}
	if len(bundle.Days) != 2 || len(bundle.GPV) != 12 || !bundle.GAV.Valid || !bundle.SGAV.Valid {
		t.Fatalf("bundle = %d days, %d queues, catalogues %v/%v", len(bundle.Days), len(bundle.GPV), bundle.GAV.Valid, bundle.SGAV.Valid)
	}

	record.mu.Lock()
	defer record.mu.Unlock()
	for _, path := range []string{PathGPVQueues, PathGAVQueues, PathSGAVQueues, PathTimeSeries, PathActiveDays} {
		if record.paths[path] != 1 {
			t.Errorf("path %s requested %d times, want 1", path, record.paths[path])
		}
	}
}

func TestFetchEnvelopePreservesEndpointInputWhitespace(t *testing.T) {
	bodies := map[string]string{
		PathGPVQueues:  " \n" + fixture(t, "queues-type3") + "\t",
		PathGAVQueues:  " \n" + fixture(t, "gav-clear") + "\t",
		PathSGAVQueues: " \n" + fixture(t, "sgav-clear") + "\t",
		PathTimeSeries: " \n" + fixture(t, "time-series") + "\t",
		PathActiveDays: " \n" + fixture(t, "active-nov30") + "\t",
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, bodies[r.URL.Path])
	}))
	t.Cleanup(server.Close)
	client, err := NewClient(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	fetches, err := client.Fetch(context.Background(), source.FetchRequest{Region: Region, Kind: source.CapabilitySchedules})
	if err != nil || len(fetches) != 1 || fetches[0].Err != nil {
		t.Fatalf("fetch = %#v, error = %v", fetches, err)
	}
	var envelope endpointBundle
	if err := json.Unmarshal(fetches[0].Payload.Body, &envelope); err != nil {
		t.Fatal(err)
	}
	for path, got := range map[string][]byte{
		PathGPVQueues: envelope.GPV, PathGAVQueues: envelope.GAV,
		PathSGAVQueues: envelope.SGAV, PathTimeSeries: envelope.TimeSeries,
		PathActiveDays: envelope.Active,
	} {
		if string(got) != bodies[path] {
			t.Errorf("%s input bytes changed", path)
		}
	}
	if _, err := ParseBundle(fetches[0].Payload.Body, fetches[0].Payload.FetchedAt); err != nil {
		t.Fatalf("parse bundle: %v", err)
	}
	if _, _, err := ParseEvidence(fetches[0].Payload.Body, fetches[0].Payload.FetchedAt); err != nil {
		t.Fatalf("parse evidence: %v", err)
	}
}

func TestFetchRejectsMalformedEndpointJSON(t *testing.T) {
	for _, malformedPath := range []string{PathGPVQueues, PathGAVQueues} {
		t.Run(malformedPath, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == malformedPath {
					_, _ = io.WriteString(w, `[{`)
					return
				}
				_, _ = io.WriteString(w, `[]`)
			}))
			t.Cleanup(server.Close)
			client, err := NewClient(server.URL)
			if err != nil {
				t.Fatal(err)
			}
			fetches, err := client.Fetch(context.Background(), source.FetchRequest{Region: Region, Kind: source.CapabilitySchedules})
			if err != nil || len(fetches) != 1 || !errors.Is(fetches[0].Err, apperr.ErrPayloadIncompatible) {
				t.Fatalf("fetch = %#v, error = %v; want incompatible operator outcome", fetches, err)
			}
		})
	}
}

func TestCatalogueFailureKeepsScheduleOutcome(t *testing.T) {
	server, _ := newFixtureServer(t, map[string]int{PathGAVQueues: http.StatusServiceUnavailable})
	client, err := NewClient(server.URL)
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	fetches, err := client.Fetch(context.Background(), source.FetchRequest{Region: Region, Kind: source.CapabilitySchedules})
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if fetches[0].Err != nil {
		t.Fatalf("catalogue failure rejected the schedule outcome: %v", fetches[0].Err)
	}
	bundle, err := ParseBundle(fetches[0].Payload.Body, fetches[0].Payload.FetchedAt)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if bundle.GAV.Valid || bundle.SGAV.Valid != true {
		t.Fatalf("catalogue validity = %v/%v, want invalid GAV and valid SGAV", bundle.GAV.Valid, bundle.SGAV.Valid)
	}
	if len(bundle.Days) != 2 {
		t.Fatalf("days = %d, want schedules kept", len(bundle.Days))
	}
}

func TestRequiredEndpointFailureIsOperatorError(t *testing.T) {
	server, _ := newFixtureServer(t, map[string]int{PathActiveDays: http.StatusInternalServerError})
	client, err := NewClient(server.URL)
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	fetches, err := client.Fetch(context.Background(), source.FetchRequest{Region: Region, Kind: source.CapabilitySchedules})
	if err != nil {
		t.Fatalf("fetch returned request error: %v", err)
	}
	if !errors.Is(fetches[0].Err, apperr.ErrSourceUnavailable) {
		t.Fatalf("operator error = %v, want ErrSourceUnavailable", fetches[0].Err)
	}
}

func TestFetchRejectsUnsupportedRegion(t *testing.T) {
	client, err := NewClient("https://off.example.invalid")
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	if _, err := client.Fetch(context.Background(), source.FetchRequest{Region: "dnipro", Kind: source.CapabilitySchedules}); !errors.Is(err, apperr.ErrRegionUnsupported) {
		t.Fatalf("error = %v, want ErrRegionUnsupported", err)
	}
}

// retryFixtureServer fails one endpoint for the first failRequests requests and
// serves valid fixtures afterwards, so a retry is observable per path.
func retryFixtureServer(t *testing.T, path string, status, failRequests int) (*httptest.Server, func() int) {
	t.Helper()
	fixtures := map[string]string{
		PathGPVQueues:  fixture(t, "queues-type3"),
		PathGAVQueues:  fixture(t, "gav-clear"),
		PathSGAVQueues: fixture(t, "sgav-clear"),
		PathTimeSeries: fixture(t, "time-series"),
		PathActiveDays: fixture(t, "active-nov30"),
	}
	var (
		mu   sync.Mutex
		hits int
	)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path == path {
			mu.Lock()
			hits++
			hit := hits
			mu.Unlock()
			if hit <= failRequests {
				writer.WriteHeader(status)
				return
			}
		}
		body, ok := fixtures[request.URL.Path]
		if !ok {
			writer.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = writer.Write([]byte(body))
	}))
	t.Cleanup(server.Close)
	return server, func() int {
		mu.Lock()
		defer mu.Unlock()
		return hits
	}
}

func TestRetriesTransientStatusOnceAndSucceeds(t *testing.T) {
	server, hits := retryFixtureServer(t, PathGPVQueues, http.StatusServiceUnavailable, 1)
	client, err := NewClient(server.URL, WithRetryDelay(0))
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	fetches, err := client.Fetch(context.Background(), source.FetchRequest{Region: Region, Kind: source.CapabilitySchedules})
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if fetches[0].Err != nil {
		t.Fatalf("operator error after one transient retry: %v", fetches[0].Err)
	}
	if got := hits(); got != 2 {
		t.Fatalf("failed endpoint requests = %d, want one retry (2)", got)
	}
}

func TestDoesNotRetryClientStatus(t *testing.T) {
	server, hits := retryFixtureServer(t, PathGPVQueues, http.StatusBadRequest, 1)
	client, err := NewClient(server.URL, WithRetryDelay(0))
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	fetches, err := client.Fetch(context.Background(), source.FetchRequest{Region: Region, Kind: source.CapabilitySchedules})
	if err != nil {
		t.Fatalf("fetch returned request error: %v", err)
	}
	if !errors.Is(fetches[0].Err, apperr.ErrSourceUnavailable) {
		t.Fatalf("operator error = %v, want ErrSourceUnavailable", fetches[0].Err)
	}
	if got := hits(); got != 1 {
		t.Fatalf("4xx requests = %d, want no retry (1)", got)
	}
}

type countingTransport struct {
	mu    sync.Mutex
	calls int
	err   error
	body  string
}

func (c *countingTransport) RoundTrip(*http.Request) (*http.Response, error) {
	c.mu.Lock()
	c.calls++
	call := c.calls
	err := c.err
	body := c.body
	c.mu.Unlock()
	if call == 1 && err != nil {
		return nil, err
	}
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": {"application/json"}},
		Body:       io.NopCloser(strings.NewReader(body)),
	}, nil
}

func TestRetriesTransportErrorOnce(t *testing.T) {
	transport := &countingTransport{err: errors.New("connection reset"), body: `{}`}
	client, err := NewClient("https://off.example.invalid",
		WithHTTPClient(&http.Client{Transport: transport}),
		WithRetryDelay(0),
	)
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	if _, err := client.get(context.Background(), PathGPVQueues); err != nil {
		t.Fatalf("get after one transport retry: %v", err)
	}
	if transport.calls != 2 {
		t.Fatalf("transport calls = %d, want one retry (2)", transport.calls)
	}
}

func TestDoesNotRetryCancelledFetch(t *testing.T) {
	server, hits := retryFixtureServer(t, PathGPVQueues, http.StatusServiceUnavailable, 1)
	client, err := NewClient(server.URL, WithRetryDelay(0))
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := client.get(ctx, PathGPVQueues); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled get error = %v, want context.Canceled", err)
	}
	if got := hits(); got > 1 {
		t.Fatalf("cancelled requests = %d, want no retry", got)
	}
}

func TestFetchEvidenceReturnsCataloguesWhenScheduleEndpointsFail(t *testing.T) {
	server, _ := newFixtureServer(t, map[string]int{PathGPVQueues: 503, PathActiveDays: 503, PathTimeSeries: 503})
	client := mustTestClient(t, server.URL)

	gav, sgav, err := client.FetchEvidence(context.Background())
	if err != nil {
		t.Fatalf("fetch independent evidence: %v", err)
	}
	if !gav.Valid || !sgav.Valid {
		t.Fatalf("evidence = GAV valid=%v problem=%q SGAV valid=%v problem=%q, want both valid", gav.Valid, gav.Problem, sgav.Valid, sgav.Problem)
	}
	if gav.Kind != CatalogueGAV || sgav.Kind != CatalogueSGAV {
		t.Fatalf("catalogue kinds = %s/%s, want GAV/SGAV", gav.Kind.Label(), sgav.Kind.Label())
	}
}

func TestFetchBundleCarriesCatalogueEvidenceOnRequiredFailure(t *testing.T) {
	server, _ := newFixtureServer(t, map[string]int{PathGPVQueues: 503})
	client := mustTestClient(t, server.URL)

	_, err := client.FetchBundle(context.Background())
	var partial *PartialBundleError
	if !errors.As(err, &partial) {
		t.Fatalf("error = %v, want PartialBundleError", err)
	}
	if !partial.GAV.Valid || !partial.SGAV.Valid {
		t.Fatalf("partial evidence = GAV valid=%v SGAV valid=%v, want both valid", partial.GAV.Valid, partial.SGAV.Valid)
	}
}
