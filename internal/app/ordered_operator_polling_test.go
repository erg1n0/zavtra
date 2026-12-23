package app

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/clock"
	"energy-mk/internal/config"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
	"energy-mk/internal/source/miyinvertor"
	"energy-mk/internal/source/offenergy"
	"energy-mk/internal/source/ranok"
	"energy-mk/internal/store"
)

// routeTransport serves both the official and MiyInvertor fixtures and records
// every host+path request in exact call order.
type routeTransport struct {
	mu       sync.Mutex
	requests []string
	respond  func(host, path string, request *http.Request) (*http.Response, error)
}

func (r *routeTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	key := request.URL.Host + request.URL.Path
	r.mu.Lock()
	r.requests = append(r.requests, key)
	r.mu.Unlock()
	return r.respond(request.URL.Host, request.URL.Path, request)
}

func (r *routeTransport) paths() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.requests...)
}

func officialSuccess(t *testing.T, request *http.Request) (*http.Response, error) {
	t.Helper()
	switch request.URL.Path {
	case offenergy.PathGPVQueues:
		return responseFor(request, readOfficialFixture(t, "queues-type3")), nil
	case offenergy.PathTimeSeries:
		return responseFor(request, readOfficialFixture(t, "time-series")), nil
	case offenergy.PathActiveDays:
		return responseFor(request, readOfficialFixture(t, "active-nov30")), nil
	case offenergy.PathGAVQueues:
		return responseFor(request, readOfficialFixture(t, "gav-clear")), nil
	case offenergy.PathSGAVQueues:
		return responseFor(request, readOfficialFixture(t, "sgav-clear")), nil
	}
	return nil, errors.New("unexpected official path " + request.URL.Path)
}

func responseFor(request *http.Request, body []byte) *http.Response {
	return &http.Response{
		StatusCode: http.StatusOK,
		Status:     "200 OK",
		Header:     http.Header{"Content-Type": {"text/html; charset=utf-8"}},
		Body:       io.NopCloser(strings.NewReader(string(body))),
		Request:    request,
	}
}

type oldObservationStore struct{}

func (oldObservationStore) Observation(_ context.Context, key observationKey, _ string) (observation, bool, error) {
	if key.Source != offenergy.SourceID {
		return observation{}, false, nil
	}
	return observation{Key: key, FirstObservedAt: time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)}, true, nil
}

func (oldObservationStore) SaveObservation(context.Context, observation) error { return nil }

func syntheticMykolaivPage(t *testing.T, todayState string) []byte {
	t.Helper()
	var builder strings.Builder
	builder.WriteString(`<html lang="uk"><head><title>Графік відключень світла Миколаївська область, Миколаїв — сьогодні і завтра · Мій інвертор</title></head><body><ul class="queues" id="queues">`)
	for group := 1; group <= 6; group++ {
		for half := 1; half <= 2; half++ {
			queue := fmt.Sprintf("%d.%d", group, half)
			builder.WriteString(`<li class="qc" data-q="` + queue + `">`)
			builder.WriteString(`<div class="day"><div class="day-h"><b>Сьогодні, 30 листопада</b></div>`)
			switch todayState {
			case "scheduled":
				builder.WriteString(`<p class="times">Без світла: <span>01:00–02:00</span></p>`)
			default:
				builder.WriteString(`<p class="wait">Графік ще не опублікований</p>`)
			}
			builder.WriteString(`</div><div class="day"><div class="day-h"><b>Завтра, 1 грудня</b></div><p class="wait">Графік ще не опублікований</p></div></li>`)
		}
	}
	builder.WriteString(`</ul></body></html>`)
	return []byte(builder.String())
}

func newOrderedPoller(t *testing.T, now *clock.FakeClock, transport *routeTransport, policy map[model.RegionID]store.RegionalPolicy, officialBody []byte) (*miyinvertorPoller, *fakeOperatorHealth, *fakeOperatorSink) {
	t.Helper()
	miyClient, err := miyinvertor.NewClient("https://miyinvertor.test",
		miyinvertor.WithHTTPClient(&http.Client{Transport: transport}),
		miyinvertor.WithNow(now.Now), miyinvertor.WithRetryDelay(0))
	if err != nil {
		t.Fatal(err)
	}
	officialClient, err := offenergy.NewClient("https://official.test",
		offenergy.WithHTTPClient(&http.Client{Transport: transport}),
		offenergy.WithNow(now.Now), offenergy.WithRetryDelay(0))
	if err != nil {
		t.Fatal(err)
	}
	registry, err := source.NewOperatorRegistryWithPolicy(operatorSourcePolicy(), miyClient, officialClient)
	if err != nil {
		t.Fatalf("registry: %v (official fixture %d)", err, len(officialBody))
	}
	regions := reliabilityRegistry(t)
	health := &fakeOperatorHealth{byOp: map[model.OperatorID]model.SourceHealth{}}
	sink := &fakeOperatorSink{byOp: map[model.OperatorID][]model.Snapshot{}}
	poller := &miyinvertorPoller{
		policy: regionalPolicyReaderFunc(func(_ context.Context, region model.RegionID) (store.RegionalPolicy, error) {
			if p, ok := policy[region]; ok {
				return p, nil
			}
			return store.RegionalPolicy{}, store.ErrUnsupportedRegionalPolicy
		}),
		registry:     registry,
		regions:      regions,
		clock:        now,
		health:       health,
		sink:         sink,
		observations: &fakeOperatorObservations{seen: map[string]observation{}},
		thresholds:   ranok.Thresholds{FetchRecency: time.Hour, MaxPublicationAge: 24 * time.Hour},
		source:       miyinvertor.SourceID,
	}
	return poller, health, sink
}

func TestOrderedRoutesUseExactOperatorOrderAndIsolateSiblings(t *testing.T) {
	now := clock.NewFakeClock(time.Date(2026, time.November, 30, 21, 20, 0, 0, time.UTC))
	transport := &routeTransport{respond: func(host, path string, request *http.Request) (*http.Response, error) {
		switch path {
		case "/grafik/dnipro":
			return responseFor(request, malformedOperatorPage("Дніпропетровська область")), nil
		case "/grafik/dnipro-cek":
			return responseFor(request, miyinvertorAnchorBody(readMiyinvertorFixture(t, "dnipro-cek.html"))), nil
		}
		return nil, errors.New("unexpected request " + host + path)
	}}
	policy := map[model.RegionID]store.RegionalPolicy{
		"dnipro": {RegionID: "dnipro", Enabled: true, Operators: []store.OperatorRegionalPolicy{
			{OperatorID: "dnem", Routes: []store.RegionalRoute{{SourceID: "miyinvertor", EndpointID: "dnipro"}}},
			{OperatorID: "tsek", Routes: []store.RegionalRoute{{SourceID: "miyinvertor", EndpointID: "dnipro-cek"}}},
		}},
	}
	poller, _, sink := newOrderedPoller(t, now, transport, policy, nil)
	round := poller.PollScope(context.Background(), RefreshScope{Region: "dnipro"})
	if _, ok := operatorFailureFor(round, "dnem"); !ok {
		t.Fatalf("missing dnem failure: %+v", round)
	}
	result, ok := operatorResultFor(round, "tsek")
	if !ok || len(result.Snapshots) != 24 {
		t.Fatalf("tsek result = %+v (present %v)", result, ok)
	}
	if len(sink.get("tsek")) != 24 || len(sink.get("dnem")) != 0 {
		t.Fatalf("sibling snapshots merged: dnem=%d tsek=%d", len(sink.get("dnem")), len(sink.get("tsek")))
	}
	want := []string{"miyinvertor.test/grafik/dnipro", "miyinvertor.test/grafik/dnipro-cek"}
	if got := transport.paths(); len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("request order = %v, want %v", got, want)
	}
}

func TestOrderedRoutesFallbackOnlyAfterOwnUnusableOutcome(t *testing.T) {
	now := clock.NewFakeClock(time.Date(2026, time.November, 30, 21, 20, 0, 0, time.UTC))
	cases := []struct {
		name     string
		official func(*http.Request) (*http.Response, error)
		observ   bool
	}{
		{
			name: "invalid official payload",
			official: func(request *http.Request) (*http.Response, error) {
				if request.URL.Path == offenergy.PathGAVQueues || request.URL.Path == offenergy.PathSGAVQueues {
					return responseFor(request, readOfficialFixture(t, "gav-clear")), nil
				}
				return responseFor(request, []byte(`{"gpv":[],"time_series":[],"active":[]}`)), nil
			},
		},
		{
			name: "provider timeout",
			official: func(*http.Request) (*http.Response, error) {
				return nil, fmt.Errorf("official timeout: %w", context.DeadlineExceeded)
			},
		},
		{
			name: "no usable today",
			official: func(request *http.Request) (*http.Response, error) {
				return responseFor(request, officialEmptyActiveEnvelope(t)), nil
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			transport := &routeTransport{respond: func(host, path string, request *http.Request) (*http.Response, error) {
				if host == "official.test" {
					return tc.official(request)
				}
				if path == "/grafik/mykolaiv" {
					return responseFor(request, miyinvertorAnchorBody(readMiyinvertorFixture(t, "mykolaiv.html"))), nil
				}
				return nil, errors.New("unexpected request " + host + path)
			}}
			policy := map[model.RegionID]store.RegionalPolicy{
				"mykolaiv": {RegionID: "mykolaiv", Enabled: true, Operators: []store.OperatorRegionalPolicy{{
					OperatorID: "mykolaivoblenergo",
					Routes: []store.RegionalRoute{
						{SourceID: "official", EndpointID: "gpv"},
						{SourceID: "miyinvertor", EndpointID: "mykolaiv"},
					},
				}}},
			}
			poller, _, _ := newOrderedPoller(t, now, transport, policy, nil)
			if tc.observ {
				poller.observations = oldObservationStore{}
			}
			round := poller.PollScope(context.Background(), RefreshScope{Region: "mykolaiv"})
			result, ok := operatorResultFor(round, "mykolaivoblenergo")
			if !ok || result.Source != miyinvertor.SourceID || result.Role != source.OperatorRoleFallback {
				t.Fatalf("result = %+v (present %v), want miyinvertor fallback", result, ok)
			}
			paths := transport.paths()
			if len(paths) < 3 {
				t.Fatalf("requests = %v, want official then miyinvertor", paths)
			}
			for _, path := range paths[:len(paths)-1] {
				if !strings.HasPrefix(path, "official.test/") {
					t.Fatalf("request order = %v, want all official endpoints before fallback", paths)
				}
			}
			if paths[len(paths)-1] != "miyinvertor.test/grafik/mykolaiv" {
				t.Fatalf("last request = %q, want miyinvertor page", paths[len(paths)-1])
			}
		})
	}
}

func TestOrderedRoutesStaleObservationAdvancesButUnpublishedTomorrowDoesNot(t *testing.T) {
	now := clock.NewFakeClock(time.Date(2026, time.November, 30, 21, 20, 0, 0, time.UTC))
	t.Run("stale fallback", func(t *testing.T) {
		transport := &routeTransport{respond: func(host, path string, request *http.Request) (*http.Response, error) {
			if host == "official.test" {
				return officialSuccess(t, request)
			}
			return responseFor(request, miyinvertorAnchorBody(readMiyinvertorFixture(t, "mykolaiv.html"))), nil
		}}
		policy := map[model.RegionID]store.RegionalPolicy{
			"mykolaiv": {RegionID: "mykolaiv", Enabled: true, Operators: []store.OperatorRegionalPolicy{{
				OperatorID: "mykolaivoblenergo",
				Routes: []store.RegionalRoute{
					{SourceID: "official", EndpointID: "gpv"},
					{SourceID: "miyinvertor", EndpointID: "mykolaiv"},
				},
			}}},
		}
		poller, _, _ := newOrderedPoller(t, now, transport, policy, nil)
		poller.observations = oldObservationStore{}
		round := poller.PollScope(context.Background(), RefreshScope{Region: "mykolaiv"})
		result, ok := operatorResultFor(round, "mykolaivoblenergo")
		if !ok || result.Source != miyinvertor.SourceID {
			t.Fatalf("stale primary did not advance: %+v", round)
		}
	})
	t.Run("unpublished tomorrow stays on primary", func(t *testing.T) {
		transport := &routeTransport{respond: func(host, path string, request *http.Request) (*http.Response, error) {
			if host == "miyinvertor.test" && path == "/grafik/mykolaiv" {
				return responseFor(request, syntheticMykolaivPage(t, "scheduled")), nil
			}
			if host == "official.test" && (path == offenergy.PathGAVQueues || path == offenergy.PathSGAVQueues) {
				return officialSuccess(t, request)
			}
			return nil, errors.New("unexpected request " + host + path)
		}}
		policy := map[model.RegionID]store.RegionalPolicy{
			"mykolaiv": {RegionID: "mykolaiv", Enabled: true, Operators: []store.OperatorRegionalPolicy{{
				OperatorID: "mykolaivoblenergo",
				Routes: []store.RegionalRoute{
					{SourceID: "miyinvertor", EndpointID: "mykolaiv"},
					{SourceID: "official", EndpointID: "gpv"},
				},
			}}},
		}
		poller, _, _ := newOrderedPoller(t, now, transport, policy, nil)
		round := poller.PollScope(context.Background(), RefreshScope{Region: "mykolaiv"})
		result, ok := operatorResultFor(round, "mykolaivoblenergo")
		if !ok || result.Source != miyinvertor.SourceID || result.Role != source.OperatorRolePrimary {
			t.Fatalf("result = %+v (present %v), want primary miyinvertor", result, ok)
		}
		got := transport.paths()
		want := []string{"miyinvertor.test/grafik/mykolaiv", "official.test" + offenergy.PathGAVQueues, "official.test" + offenergy.PathSGAVQueues}
		if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] || got[2] != want[2] {
			t.Fatalf("requests = %v, want usable primary then evidence-only catalogues %v", got, want)
		}
	})
}

func TestOrderedRoutesSuspensionForbidsBypassAndExhaustionIsUnavailable(t *testing.T) {
	now := clock.NewFakeClock(time.Date(2026, time.November, 30, 21, 20, 0, 0, time.UTC))
	t.Run("suspension", func(t *testing.T) {
		transport := &routeTransport{respond: func(host, path string, request *http.Request) (*http.Response, error) {
			if host == "miyinvertor.test" && path == "/grafik/mykolaiv" {
				return responseFor(request, readMiyinvertorFixture(t, "suspended.html")), nil
			}
			if host == "official.test" && (path == offenergy.PathGAVQueues || path == offenergy.PathSGAVQueues) {
				return officialSuccess(t, request)
			}
			return nil, errors.New("lower source must not be called: " + host + path)
		}}
		policy := map[model.RegionID]store.RegionalPolicy{
			"mykolaiv": {RegionID: "mykolaiv", Enabled: true, Operators: []store.OperatorRegionalPolicy{{
				OperatorID: "mykolaivoblenergo",
				Routes: []store.RegionalRoute{
					{SourceID: "miyinvertor", EndpointID: "mykolaiv"},
					{SourceID: "official", EndpointID: "gpv"},
				},
			}}},
		}
		poller, _, _ := newOrderedPoller(t, now, transport, policy, nil)
		round := poller.PollScope(context.Background(), RefreshScope{Region: "mykolaiv"})
		result, ok := operatorResultFor(round, "mykolaivoblenergo")
		if !ok || !result.Suspended {
			t.Fatalf("suspended result = %+v (present %v)", result, ok)
		}
		got := transport.paths()
		if len(got) != 3 || got[0] != "miyinvertor.test/grafik/mykolaiv" || got[1] != "official.test"+offenergy.PathGAVQueues || got[2] != "official.test"+offenergy.PathSGAVQueues {
			t.Fatalf("requests = %v, want suspended primary plus evidence-only catalogues and no schedule bypass", got)
		}
	})
	t.Run("exhaustion", func(t *testing.T) {
		transport := &routeTransport{respond: func(host, path string, request *http.Request) (*http.Response, error) {
			if host == "official.test" {
				return nil, fmt.Errorf("down: %w", apperr.ErrSourceUnavailable)
			}
			return responseFor(request, syntheticMykolaivPage(t, "unpublished")), nil
		}}
		policy := map[model.RegionID]store.RegionalPolicy{
			"mykolaiv": {RegionID: "mykolaiv", Enabled: true, Operators: []store.OperatorRegionalPolicy{{
				OperatorID: "mykolaivoblenergo",
				Routes: []store.RegionalRoute{
					{SourceID: "official", EndpointID: "gpv"},
					{SourceID: "miyinvertor", EndpointID: "mykolaiv"},
				},
			}}},
		}
		poller, _, _ := newOrderedPoller(t, now, transport, policy, nil)
		round := poller.PollScope(context.Background(), RefreshScope{Region: "mykolaiv"})
		if _, ok := operatorResultFor(round, "mykolaivoblenergo"); ok {
			t.Fatal("exhausted tomorrow-only payload must not become a usable result")
		}
		if round.Err == nil {
			t.Fatal("exhausted operator returned no error")
		}
	})
}

func TestOrderedRoutesCachedSharedEndpointAndCancelRecoveryCadence(t *testing.T) {
	now := clock.NewFakeClock(time.Date(2026, time.November, 30, 21, 20, 0, 0, time.UTC))
	t.Run("shared endpoint fetched once", func(t *testing.T) {
		var calls int
		shared := &countingEndpointSource{calls: &calls, outcomes: []source.OperatorFetch{
			{Operator: "dnem", OperatorName: "ДнЕМ (ДТЕК)", Payload: source.RawPayload{Source: "shared", Region: "dnipro", Kind: source.CapabilitySchedules, StructureVersion: "test", Body: []byte("x"), FetchedAt: now.Now().UTC()}},
			{Operator: "tsek", OperatorName: "ЦЕК", Payload: source.RawPayload{Source: "shared", Region: "dnipro", Kind: source.CapabilitySchedules, StructureVersion: "test", Body: []byte("x"), FetchedAt: now.Now().UTC()}},
		}}
		registry, err := source.NewOperatorRegistryWithPolicy(source.OperatorPolicy{
			Enabled: []source.CapabilityKey{{Region: "dnipro", Kind: source.CapabilitySchedules}},
			Routes:  []source.OperatorRoute{{Region: "dnipro", Kind: source.CapabilitySchedules, Primary: "shared"}},
		}, shared)
		if err != nil {
			t.Fatal(err)
		}
		policy := map[model.RegionID]store.RegionalPolicy{
			"dnipro": {RegionID: "dnipro", Enabled: true, Operators: []store.OperatorRegionalPolicy{
				{OperatorID: "dnem", Routes: []store.RegionalRoute{{SourceID: "shared", EndpointID: "same"}}},
				{OperatorID: "tsek", Routes: []store.RegionalRoute{{SourceID: "shared", EndpointID: "same"}}},
			}},
		}
		poller := &miyinvertorPoller{
			policy:   regionalPolicyReaderFunc(func(context.Context, model.RegionID) (store.RegionalPolicy, error) { return policy["dnipro"], nil }),
			registry: registry, regions: dniproRegistry(t), clock: now,
			health:     &fakeOperatorHealth{byOp: map[model.OperatorID]model.SourceHealth{}},
			sink:       &fakeOperatorSink{byOp: map[model.OperatorID][]model.Snapshot{}},
			thresholds: ranok.Thresholds{FetchRecency: time.Hour, MaxPublicationAge: 24 * time.Hour},
		}
		poller.PollScope(context.Background(), RefreshScope{Region: "dnipro"})
		if calls != 1 {
			t.Fatalf("shared endpoint calls = %d, want 1", calls)
		}
	})
	t.Run("cancel never consults another route", func(t *testing.T) {
		transport := &routeTransport{respond: func(host, path string, request *http.Request) (*http.Response, error) {
			return nil, request.Context().Err()
		}}
		policy := map[model.RegionID]store.RegionalPolicy{
			"mykolaiv": {RegionID: "mykolaiv", Enabled: true, Operators: []store.OperatorRegionalPolicy{{
				OperatorID: "mykolaivoblenergo",
				Routes: []store.RegionalRoute{
					{SourceID: "official", EndpointID: "gpv"},
					{SourceID: "miyinvertor", EndpointID: "mykolaiv"},
				},
			}}},
		}
		poller, _, _ := newOrderedPoller(t, now, transport, policy, nil)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		round := poller.PollScope(ctx, RefreshScope{Region: "mykolaiv"})
		if round.Err == nil {
			t.Fatal("cancelled round returned no error")
		}
		for _, path := range transport.paths() {
			if strings.HasPrefix(path, "miyinvertor.test/") {
				t.Fatalf("cancelled round requested fallback: %v", transport.paths())
			}
		}
	})
	t.Run("recovery re-evaluates priority each round", func(t *testing.T) {
		var failOfficial bool = true
		transport := &routeTransport{respond: func(host, path string, request *http.Request) (*http.Response, error) {
			if host == "official.test" {
				if failOfficial {
					return nil, fmt.Errorf("down: %w", apperr.ErrSourceUnavailable)
				}
				return officialSuccess(t, request)
			}
			return responseFor(request, miyinvertorAnchorBody(readMiyinvertorFixture(t, "mykolaiv.html"))), nil
		}}
		policy := map[model.RegionID]store.RegionalPolicy{
			"mykolaiv": {RegionID: "mykolaiv", Enabled: true, Operators: []store.OperatorRegionalPolicy{{
				OperatorID: "mykolaivoblenergo",
				Routes: []store.RegionalRoute{
					{SourceID: "official", EndpointID: "gpv"},
					{SourceID: "miyinvertor", EndpointID: "mykolaiv"},
				},
			}}},
		}
		poller, _, _ := newOrderedPoller(t, now, transport, policy, nil)
		first := poller.PollScope(context.Background(), RefreshScope{Region: "mykolaiv"})
		if _, ok := operatorResultFor(first, "mykolaivoblenergo"); !ok {
			t.Fatalf("first round failed: %+v", first)
		}
		before := len(transport.paths())
		second := poller.PollScope(context.Background(), RefreshScope{Region: "mykolaiv"})
		afterFallback := len(transport.paths())
		if afterFallback <= before {
			t.Fatal("second round did not re-poll")
		}
		if _, ok := operatorResultFor(second, "mykolaivoblenergo"); !ok {
			t.Fatalf("second unstable round failed: %+v", second)
		}
		failOfficial = false
		beforeRecovery := len(transport.paths())
		third := poller.PollScope(context.Background(), RefreshScope{Region: "mykolaiv"})
		if _, ok := operatorResultFor(third, "mykolaivoblenergo"); !ok {
			t.Fatalf("recovery round failed: %+v", third)
		}
		for _, path := range transport.paths()[beforeRecovery:] {
			if strings.HasPrefix(path, "miyinvertor.test/") {
				t.Fatalf("recovered round consulted fallback: %v", transport.paths()[beforeRecovery:])
			}
		}
	})
	t.Run("missing or offline route makes no request", func(t *testing.T) {
		transport := &routeTransport{respond: func(host, path string, request *http.Request) (*http.Response, error) {
			return nil, errors.New("no request expected: " + host + path)
		}}
		policy := map[model.RegionID]store.RegionalPolicy{
			"mykolaiv": {RegionID: "mykolaiv", Enabled: true, Operators: []store.OperatorRegionalPolicy{{
				OperatorID: "mykolaivoblenergo",
				Routes: []store.RegionalRoute{
					{SourceID: "ranok", EndpointID: "page"},
					{SourceID: "svitlo", EndpointID: "mykolaivska"},
				},
			}}},
		}
		poller, _, _ := newOrderedPoller(t, now, transport, policy, nil)
		round := poller.PollScope(context.Background(), RefreshScope{Region: "mykolaiv"})
		if round.Err == nil {
			t.Fatal("missing/offline-only routes returned no error")
		}
		if got := transport.paths(); len(got) != 0 {
			t.Fatalf("offline/missing route made requests: %v", got)
		}
	})
}

type countingEndpointSource struct {
	calls    *int
	outcomes []source.OperatorFetch
	requests []source.OperatorEndpointRequest
}

func (s *countingEndpointSource) ID() model.SourceID { return "shared" }
func (s *countingEndpointSource) Capabilities() []source.Capability {
	return []source.Capability{{Region: "dnipro", Kind: source.CapabilitySchedules, Operators: []model.OperatorID{"dnem", "tsek"}}}
}
func (s *countingEndpointSource) Fetch(context.Context, source.FetchRequest) ([]source.OperatorFetch, error) {
	panic("endpoint source must be called through FetchOperator")
}
func (s *countingEndpointSource) FetchOperator(_ context.Context, request source.OperatorEndpointRequest) ([]source.OperatorFetch, error) {
	s.requests = append(s.requests, request)
	*s.calls++
	return s.outcomes, nil
}

func TestOrderedRoutesSharedEndpointCacheFiltersCompleteResponse(t *testing.T) {
	siblingErr := errors.New("sibling endpoint failure")
	cases := []struct {
		name     string
		first    model.OperatorID
		second   model.OperatorID
		failTsek bool
	}{
		{name: "dnem then tsek", first: "dnem", second: "tsek"},
		{name: "tsek then dnem", first: "tsek", second: "dnem"},
		{name: "healthy then failing sibling", first: "dnem", second: "tsek", failTsek: true},
		{name: "failing sibling then healthy", first: "tsek", second: "dnem", failTsek: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var calls int
			outcomes := []source.OperatorFetch{
				{Operator: "dnem", OperatorName: "ДнЕМ (ДТЕК)", Payload: source.RawPayload{Body: []byte("dnem schedule")}},
				{Operator: "tsek", OperatorName: "ЦЕК", Payload: source.RawPayload{Body: []byte("tsek schedule")}},
			}
			if tc.failTsek {
				outcomes[1].Payload = source.RawPayload{}
				outcomes[1].Err = siblingErr
			}
			shared := &countingEndpointSource{calls: &calls, outcomes: outcomes}
			selection := source.OperatorSelection{
				Source:     shared,
				Capability: source.Capability{Region: "dnipro", Kind: source.CapabilitySchedules, Operators: []model.OperatorID{"dnem", "tsek"}},
				Role:       source.OperatorRolePrimary,
			}
			poller := &miyinvertorPoller{}
			region := source.Region{ID: "dnipro"}
			route := store.RegionalRoute{SourceID: "shared", EndpointID: "same"}
			cache := map[string]routeFetchResult{}
			ctx := context.Background()

			for _, operator := range []model.OperatorID{tc.first, tc.second} {
				fetches, err := poller.fetchRouteOperator(ctx, region, operator, route, selection, cache)
				if err != nil {
					t.Fatalf("fetch %s request error = %v", operator, err)
				}
				if len(fetches) != 1 || fetches[0].Operator != operator {
					t.Fatalf("fetch %s outcomes = %+v, want exactly that operator", operator, fetches)
				}
				outcome := fetches[0]
				if tc.failTsek && operator == "tsek" {
					if !errors.Is(outcome.Err, siblingErr) {
						t.Fatalf("failing sibling error = %v, want %v", outcome.Err, siblingErr)
					}
					if outcome.Payload.Source != "" || outcome.Payload.Region != "" || len(outcome.Payload.Body) != 0 {
						t.Fatalf("failing sibling payload = %+v, want no stamped provenance", outcome.Payload)
					}
					continue
				}
				if outcome.Err != nil {
					t.Fatalf("healthy operator %s error = %v", operator, outcome.Err)
				}
				wantBody := string(operator) + " schedule"
				if string(outcome.Payload.Body) != wantBody {
					t.Fatalf("operator %s body = %q, want %q", operator, outcome.Payload.Body, wantBody)
				}
				if outcome.Payload.Source != "shared" || outcome.Payload.Region != "dnipro" || outcome.Payload.Kind != source.CapabilitySchedules {
					t.Fatalf("operator %s provenance = %s/%s/%s", operator, outcome.Payload.Source, outcome.Payload.Region, outcome.Payload.Kind)
				}
			}
			if calls != 1 {
				t.Fatalf("shared endpoint calls = %d, want 1", calls)
			}
			if len(shared.requests) != 1 || shared.requests[0] != (source.OperatorEndpointRequest{
				Region: "dnipro", Kind: source.CapabilitySchedules, Operator: tc.first, Endpoint: "same",
			}) {
				t.Fatalf("endpoint requests = %+v, want one request for the first operator", shared.requests)
			}
		})
	}
}

func TestOrderedRoutesDirectPipelineLegacyPolicyUsesOfficialPrimary(t *testing.T) {
	now := time.Date(2026, time.November, 30, 21, 20, 0, 0, time.UTC)
	newPipeline := func(t *testing.T, transport *routeTransport) (*Pipeline, *clock.FakeClock) {
		t.Helper()
		cfg := pipelineConfig(t)
		cfg.ScheduleSource = config.ScheduleSourceMiyinvertor
		cfg.MiyinvertorBaseURL = "https://miyinvertor.test"
		cfg.OfficialBaseURL = "https://official.test"
		db := openTestDB(t, cfg)
		fakeClock := clock.NewFakeClock(now)
		pipe, err := NewPipeline(context.Background(), PipelineDeps{
			Config: cfg, DB: db, Clock: fakeClock,
			HTTPClient: &http.Client{Transport: transport},
		})
		if err != nil {
			t.Fatalf("build pipeline: %v", err)
		}
		seedPipelineReference(t, db)
		// The legacy config value on a fresh install has no prior legacy global
		// activation row, so startup resolves the first persisted route.
		if _, err := db.ExecContext(context.Background(), `DELETE FROM source_activation`); err != nil {
			t.Fatalf("clear legacy activation: %v", err)
		}
		return pipe, fakeClock
	}
	t.Run("healthy official suppresses miyinvertor", func(t *testing.T) {
		transport := &routeTransport{respond: func(host, path string, request *http.Request) (*http.Response, error) {
			if host == "official.test" {
				return officialSuccess(t, request)
			}
			return nil, errors.New("miyinvertor must not be consulted: " + host + path)
		}}
		pipe, fakeClock := newPipeline(t, transport)
		ctx := context.Background()
		if got := countRows(t, pipe.db, `SELECT COUNT(*) FROM source_activation WHERE region_id='mykolaiv'`); got != 0 {
			t.Fatalf("startup wrote %d regional activations, want none before a committed publication", got)
		}
		route, ok := pipe.poller.registry.Route("mykolaiv", source.CapabilitySchedules)
		if !ok || route.Primary.Source == nil || route.Primary.Source.ID() != offenergy.SourceID {
			t.Fatalf("mykolaiv primary route = %+v (present %v), want official", route, ok)
		}
		fakeClock.Set(now)
		round := pipe.poller.PollScope(ctx, RefreshScope{Region: "mykolaiv"})
		if round.Err != nil {
			t.Fatalf("poll error: %v", round.Err)
		}
		result, ok := operatorResultFor(round, "mykolaivoblenergo")
		if !ok || result.Source != offenergy.SourceID || result.Role != source.OperatorRolePrimary {
			t.Fatalf("result = %+v (present %v), want official primary", result, ok)
		}
		if len(result.Snapshots) == 0 {
			t.Fatal("official result stored no snapshots")
		}
		for _, snapshot := range result.Snapshots {
			if snapshot.Source != offenergy.SourceID || snapshot.Provenance.Source != string(offenergy.SourceID) || snapshot.Provenance.Role != string(source.OperatorRolePrimary) {
				t.Fatalf("snapshot provenance = %s/%s/%s, want official primary", snapshot.Source, snapshot.Provenance.Source, snapshot.Provenance.Role)
			}
		}
		for _, path := range transport.paths() {
			if !strings.HasPrefix(path, "official.test/") {
				t.Fatalf("healthy official consulted fallback: %v", transport.paths())
			}
		}
	})
	t.Run("failed official allows miyinvertor only as fallback", func(t *testing.T) {
		transport := &routeTransport{respond: func(host, path string, request *http.Request) (*http.Response, error) {
			switch host {
			case "official.test":
				return nil, fmt.Errorf("official unavailable: %w", apperr.ErrSourceUnavailable)
			case "miyinvertor.test":
				if path == "/grafik/mykolaiv" {
					return responseFor(request, miyinvertorAnchorBody(readMiyinvertorFixture(t, "mykolaiv.html"))), nil
				}
			}
			return nil, errors.New("unexpected request " + host + path)
		}}
		pipe, fakeClock := newPipeline(t, transport)
		ctx := context.Background()
		if got := countRows(t, pipe.db, `SELECT COUNT(*) FROM source_activation WHERE region_id='mykolaiv'`); got != 0 {
			t.Fatalf("startup wrote %d regional activations, want none before a committed publication", got)
		}
		route, ok := pipe.poller.registry.Route("mykolaiv", source.CapabilitySchedules)
		if !ok || route.Primary.Source == nil || route.Primary.Source.ID() != offenergy.SourceID || route.Fallback == nil || route.Fallback.Source.ID() != miyinvertor.SourceID {
			t.Fatalf("mykolaiv route = %+v (present %v), want official primary with miyinvertor fallback", route, ok)
		}
		fakeClock.Set(now)
		round := pipe.poller.PollScope(ctx, RefreshScope{Region: "mykolaiv"})
		result, ok := operatorResultFor(round, "mykolaivoblenergo")
		if !ok || result.Source != miyinvertor.SourceID || result.Role != source.OperatorRoleFallback {
			t.Fatalf("result = %+v (present %v), want miyinvertor fallback", result, ok)
		}
		if len(result.Snapshots) == 0 {
			t.Fatal("fallback result stored no snapshots")
		}
		for _, snapshot := range result.Snapshots {
			if snapshot.Source != miyinvertor.SourceID || snapshot.Provenance.Source != string(miyinvertor.SourceID) || snapshot.Provenance.Role != string(source.OperatorRoleFallback) {
				t.Fatalf("snapshot provenance = %s/%s/%s, want miyinvertor fallback", snapshot.Source, snapshot.Provenance.Source, snapshot.Provenance.Role)
			}
		}
		var primaryFailed bool
		for _, failure := range round.Failures {
			if failure.Region == "mykolaiv" && failure.Source == offenergy.SourceID && failure.Role == source.OperatorRolePrimary && failure.ErrorClass != "" {
				primaryFailed = true
			}
		}
		if !primaryFailed {
			t.Fatalf("official primary failure not recorded: %+v", round.Failures)
		}
		health, found, err := (&healthStore{db: pipe.db}).LoadSourceHealth(ctx, offenergy.SourceID, offenergy.Region, offenergy.Operator)
		if err != nil || !found || health.ConsecutiveFailures == 0 || health.ErrorClass == "" {
			t.Fatalf("official failure health = %+v (found %v, err %v), want recorded failure", health, found, err)
		}
		paths := transport.paths()
		if len(paths) == 0 || paths[len(paths)-1] != "miyinvertor.test/grafik/mykolaiv" {
			t.Fatalf("requests = %v, want miyinvertor last after official failure", paths)
		}
		for _, path := range paths[:len(paths)-1] {
			if !strings.HasPrefix(path, "official.test/") {
				t.Fatalf("request order = %v, want all official attempts before fallback", paths)
			}
		}
	})
}
