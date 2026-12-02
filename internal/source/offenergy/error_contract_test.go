package offenergy

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/source"
)

// Error-contract checks for the official source: fetch, endpoint, and
// normalization failures keep their apperr sentinel recognizable through
// errors.Is and classify through apperr.Class, never through error text.

func TestFetchBundleUnavailableMatchesSentinel(t *testing.T) {
	server, _ := newFixtureServer(t, map[string]int{PathGPVQueues: 503})
	client := mustTestClient(t, server.URL)

	_, err := client.FetchBundle(context.Background())
	if err == nil {
		t.Fatal("bundle fetch succeeded while the required endpoint returned 503")
	}
	if !errors.Is(err, apperr.ErrSourceUnavailable) {
		t.Fatalf("error = %v, want a wrapped apperr.ErrSourceUnavailable", err)
	}
	if class := apperr.Class(err); class != "source_unavailable" {
		t.Fatalf("class = %s, want source_unavailable", class)
	}
}

func TestNewClientRejectsInvalidBaseURLWithSentinel(t *testing.T) {
	_, err := NewClient("not-a-url")
	if !errors.Is(err, apperr.ErrSourceUnavailable) {
		t.Fatalf("error = %v, want a wrapped apperr.ErrSourceUnavailable", err)
	}
}

func TestNormalizeDefectsMatchApperrSentinels(t *testing.T) {
	fetchedAt := time.Date(2026, 11, 23, 8, 0, 0, 0, time.UTC)

	_, err := Normalize(source.RawPayload{Body: []byte("{}"), Region: Region}, testRegistry(), RolePrimary)
	if !errors.Is(err, apperr.ErrSourceUnavailable) {
		t.Fatalf("missing fetch time error = %v, want a wrapped apperr.ErrSourceUnavailable", err)
	}
	body, _ := normalEnvelope(t)
	_, err = Normalize(source.RawPayload{FetchedAt: fetchedAt, Region: Region, Body: body}, testRegistry(), Role("guest"))
	if !errors.Is(err, apperr.ErrConflict) {
		t.Fatalf("invalid role error = %v, want a wrapped apperr.ErrConflict", err)
	}
	_, err = Normalize(source.RawPayload{FetchedAt: fetchedAt, Source: "spoofed", Region: Region, Body: body}, testRegistry(), RolePrimary)
	if !errors.Is(err, apperr.ErrPayloadIncompatible) {
		t.Fatalf("payload mismatch error = %v, want a wrapped apperr.ErrPayloadIncompatible", err)
	}
	_, err = Normalize(source.RawPayload{FetchedAt: fetchedAt, Region: "dnipro"}, testRegistry(), RolePrimary)
	if !errors.Is(err, apperr.ErrRegionUnsupported) {
		t.Fatalf("uncovered region error = %v, want a wrapped apperr.ErrRegionUnsupported", err)
	}
}

func TestNormalizeClassifiesDefectsThroughApperrClass(t *testing.T) {
	fetchedAt := time.Date(2026, 11, 23, 8, 0, 0, 0, time.UTC)

	cases := []struct {
		name  string
		err   error
		class string
	}{
		{"missing fetch time", mustNormalizeErr(source.RawPayload{Body: []byte("{}"), Region: Region}), "source_unavailable"},
		{"payload mismatch", mustNormalizeErr(source.RawPayload{FetchedAt: fetchedAt, Source: "spoofed", Region: Region}), "payload_incompatible"},
		{"uncovered region", mustNormalizeErr(source.RawPayload{FetchedAt: fetchedAt, Region: "dnipro"}), "region_unsupported"},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			if class := apperr.Class(test.err); class != test.class {
				t.Fatalf("class = %s, want %s", class, test.class)
			}
		})
	}
}

func mustTestClient(t *testing.T, baseURL string) *Client {
	t.Helper()
	client, err := NewClient(baseURL, WithRetryDelay(0))
	if err != nil {
		t.Fatalf("build client: %v", err)
	}
	return client
}

func mustNormalizeErr(raw source.RawPayload) error {
	_, err := Normalize(raw, testRegistry(), RolePrimary)
	if err == nil {
		return fmt.Errorf("normalize accepted %+#v", raw)
	}
	return err
}

func testRegistry() *source.RegionRegistry {
	registry, _ := source.NewRegionRegistry(source.DefaultRegions())
	return registry
}
