package miyinvertor

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/source"
)

// The client contract: every fetch failure keeps apperr.ErrSourceUnavailable
// recognizable through errors.Is no matter how many context layers wrap it,
// and every normalization defect keeps its specific sentinel. Callers classify
// through sentinels and apperr.Class, never through error text.

var fixedFetch = time.Date(2026, 11, 23, 10, 0, 0, 0, time.UTC)

func TestFetchPageUnavailableMatchesSentinel(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		http.Error(writer, "maintenance", http.StatusServiceUnavailable)
	}))
	defer server.Close()
	client := newTestClient(t, server.URL, WithRetryDelay(0))

	_, err := client.FetchPage(context.Background(), PageMykolaiv)
	if err == nil {
		t.Fatal("fetch page succeeded on a 503 response")
	}
	if !errors.Is(err, apperr.ErrSourceUnavailable) {
		t.Fatalf("error = %v, want a wrapped apperr.ErrSourceUnavailable", err)
	}
	if text := err.Error(); strings.Contains(text, "turso") || strings.Contains(text, "go-sqlite") {
		t.Fatalf("error text %q leaks driver internals", text)
	}
}

func TestFetchKeepsSentinelPerOperatorOutcome(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		http.Error(writer, "down", http.StatusInternalServerError)
	}))
	defer server.Close()
	client := newTestClient(t, server.URL, WithRetryDelay(0))

	fetches, err := client.Fetch(context.Background(), source.FetchRequest{
		Region: "mykolaiv",
		Kind:   source.CapabilitySchedules,
	})
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if len(fetches) == 0 {
		t.Fatal("no operator outcomes returned")
	}
	for _, outcome := range fetches {
		if outcome.Payload.Body != nil {
			t.Fatalf("operator %s returned a payload for a failing page", outcome.Operator)
		}
		if !errors.Is(outcome.Err, apperr.ErrSourceUnavailable) {
			t.Fatalf("operator %s error = %v, want a wrapped apperr.ErrSourceUnavailable", outcome.Operator, outcome.Err)
		}
	}
}

func TestFetchRejectsUnsupportedKindAndRegionWithSentinels(t *testing.T) {
	client := newTestClient(t, "http://127.0.0.1:1")

	_, err := client.Fetch(context.Background(), source.FetchRequest{
		Region: "mykolaiv",
		Kind:   source.CapabilityKind("emergency"),
	})
	if !errors.Is(err, apperr.ErrRegionUnsupported) {
		t.Fatalf("unsupported kind error = %v, want apperr.ErrRegionUnsupported", err)
	}
	_, err = client.Fetch(context.Background(), source.FetchRequest{
		Region: "not-a-region",
		Kind:   source.CapabilitySchedules,
	})
	if !errors.Is(err, apperr.ErrRegionUnsupported) {
		t.Fatalf("uncovered region error = %v, want apperr.ErrRegionUnsupported", err)
	}
}

func TestNormalizeDefectsMatchApperrSentinels(t *testing.T) {
	registry := defaultRegistry(t)

	_, err := Normalize(source.RawPayload{Body: []byte("nonsense"), FetchedAt: fixedFetch, Region: "mykolaiv"}, registry)
	if !errors.Is(err, apperr.ErrPayloadIncompatible) {
		t.Fatalf("structural defect error = %v, want a wrapped apperr.ErrPayloadIncompatible", err)
	}
	_, err = Normalize(source.RawPayload{Body: []byte("<html></html>"), Region: "mykolaiv"}, registry)
	if !errors.Is(err, apperr.ErrSourceUnavailable) {
		t.Fatalf("missing fetch time error = %v, want a wrapped apperr.ErrSourceUnavailable", err)
	}
	_, err = Normalize(source.RawPayload{Body: []byte("<html></html>"), FetchedAt: fixedFetch, Region: "podilsk"}, registry)
	if !errors.Is(err, apperr.ErrRegionUnsupported) {
		t.Fatalf("disabled region error = %v, want a wrapped apperr.ErrRegionUnsupported", err)
	}
	_, err = Normalize(source.RawPayload{Body: []byte("<html></html>"), FetchedAt: fixedFetch, Region: "mykolaiv"}, nil)
	if !errors.Is(err, apperr.ErrRegionUnsupported) {
		t.Fatalf("nil registry error = %v, want a wrapped apperr.ErrRegionUnsupported", err)
	}
}

func TestNormalizeClassifiesDefectsThroughApperrClass(t *testing.T) {
	registry := defaultRegistry(t)

	_, structural := Normalize(source.RawPayload{Body: []byte("nonsense"), FetchedAt: fixedFetch, Region: "mykolaiv"}, registry)
	if class := apperr.Class(structural); class != "payload_incompatible" {
		t.Fatalf("structural class = %s, want payload_incompatible", class)
	}
	_, unavailable := Normalize(source.RawPayload{Body: []byte("<html></html>"), Region: "mykolaiv"}, registry)
	if class := apperr.Class(unavailable); class != "source_unavailable" {
		t.Fatalf("missing fetch time class = %s, want source_unavailable", class)
	}
	_, unsupported := Normalize(source.RawPayload{Body: []byte("<html></html>"), FetchedAt: fixedFetch, Region: "podilsk"}, registry)
	if class := apperr.Class(unsupported); class != "region_unsupported" {
		t.Fatalf("disabled region class = %s, want region_unsupported", class)
	}
}
