package app

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/clock"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source/svitlo"
	"energy-mk/internal/source/svitlo/live"
	"energy-mk/internal/store"
)

type svitloRecordingTransport struct {
	mu       sync.Mutex
	body     []byte
	requests []string
}

func (s *svitloRecordingTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	s.mu.Lock()
	s.requests = append(s.requests, request.URL.String())
	body := append([]byte(nil), s.body...)
	s.mu.Unlock()
	return &http.Response{
		StatusCode: http.StatusOK, Status: "200 OK",
		Header: http.Header{"Content-Type": {"text/html; charset=utf-8"}},
		Body:   io.NopCloser(bytes.NewReader(body)), Request: request,
	}, nil
}

func (s *svitloRecordingTransport) counts() (int, []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.requests), append([]string(nil), s.requests...)
}

type svitloTestCard struct {
	external string
	day      string
	cells    []struct{ class, title string }
}

func svitloTestRenderPage(regionLabel string, cards []svitloTestCard) []byte {
	var b strings.Builder
	b.WriteString("<!doctype html><html><body><h1>" + regionLabel + "</h1>")
	for _, card := range cards {
		b.WriteString(`<article class="card"><div class="sched-head"><h3 class="h">Черга ` + card.external + `</h3></div>`)
		b.WriteString(`<div class="day"><div class="day__lab"><b>` + card.day + `</b></div><div class="bar bar--plain">`)
		for _, cell := range card.cells {
			b.WriteString(`<i class="bar__cell--` + cell.class + `" title="` + cell.title + `"></i>`)
		}
		b.WriteString(`</div></div></article>`)
	}
	b.WriteString("</body></html>")
	return []byte(b.String())
}

func svitloTestFullCells() []struct{ class, title string } {
	return []struct{ class, title string }{
		{"on", "00:00–06:00"}, {"off", "06:00–12:00"},
		{"maybe", "12:00–18:00"}, {"unknown", "18:00–24:00"},
	}
}

func svitloTestPageForProfiles(profiles ...string) []byte {
	approved := svitlo.ApprovedProfiles()
	label := approved[profiles[0]].RegionLabel
	cards := make([]svitloTestCard, 0)
	for _, id := range profiles {
		for _, binding := range approved[id].Bindings {
			cards = append(cards, svitloTestCard{external: binding.ExternalID, day: "Сьогодні, 30.11.2026", cells: svitloTestFullCells()})
		}
	}
	return svitloTestRenderPage(label, cards)
}

type svitloPollFixture struct {
	now       *clock.FakeClock
	db        *sql.DB
	authority *SvitloAuthority
	history   *live.HistoryRecorder
	svitlo    *svitloRecordingTransport
}

func newSvitloPollFixture(t *testing.T, scopes ...string) *svitloPollFixture {
	t.Helper()
	ctx := context.Background()
	db := newSvitloAuthorityTestDB(t)
	now := clock.NewFakeClock(time.Date(2026, 11, 30, 9, 0, 0, 0, time.UTC))
	// The dynamic DnEM approved profile contains the 18-queue catalogue; the
	// disposable schema starts with the baseline queues, so seed the remaining
	// exact queue identities before reconciling a synthetic Dnipro grant.
	seedDniproDNEMQueues(t, db)
	snapshot := svitloSnapshotForScopes(t, now.Now(), scopes...)
	provider := &switchableSvitloProvider{}
	provider.set(snapshot, true, nil)
	authority, err := NewSvitloAuthority(db, provider, now.Now)
	if err != nil {
		t.Fatalf("authority: %v", err)
	}
	if err := authority.ReconcileStartup(ctx); err != nil {
		t.Fatalf("reconcile startup: %v", err)
	}
	history, err := live.NewHistoryRecorder(db, live.WithHistoryClock(now.Now))
	if err != nil {
		t.Fatalf("history recorder: %v", err)
	}
	return &svitloPollFixture{now: now, db: db, authority: authority, history: history, svitlo: &svitloRecordingTransport{}}
}

func seedDniproDNEMQueues(t *testing.T, db *sql.DB) {
	t.Helper()
	for group := 1; group <= 18; group++ {
		key := fmt.Sprintf("%d.1", group)
		if _, err := db.ExecContext(context.Background(), `INSERT OR IGNORE INTO queues(region_id,operator_id,queue_key,name) VALUES('dnipro','dnem',?,?)`, key, key); err != nil {
			t.Fatalf("seed dnipro dnem queue %s: %v", key, err)
		}
	}
}

func (f *svitloPollFixture) attach(t *testing.T, poller *miyinvertorPoller, authority *SvitloAuthority) {
	t.Helper()
	coord, err := live.NewCoordinator(f.db, live.WithCoordinatorClock(f.now.Now))
	if err != nil {
		t.Fatalf("coordinator: %v", err)
	}
	if authority == nil {
		authority = f.authority
	}
	poller.svitlo = &svitloPollDeps{
		authority: authority, coordinator: coord, history: f.history, db: f.db,
		clientOptions: []live.Option{live.WithRoundTripper(f.svitlo)},
	}
}

func failingRouteTransport(t *testing.T) *routeTransport {
	t.Helper()
	return &routeTransport{respond: func(host, path string, request *http.Request) (*http.Response, error) {
		return nil, fmt.Errorf("route down: %w", apperr.ErrSourceUnavailable)
	}}
}

func TestSvitloSharedDniproRequestCommitsIndependently(t *testing.T) {
	f := newSvitloPollFixture(t, "dnipro-dnem", "dnipro-cek")
	approved := svitlo.ApprovedProfiles()
	var cards []svitloTestCard
	dnem := approved["dnipro-dnem"]
	cards = append(cards, svitloTestCard{
		external: dnem.Bindings[0].ExternalID, day: "Сьогодні, 30.11.2026",
		cells: []struct{ class, title string }{{"off", "00:00–01:00"}, {"unknown", "06:00–24:00"}},
	})
	for _, binding := range dnem.Bindings[1:] {
		cards = append(cards, svitloTestCard{external: binding.ExternalID, day: "Сьогодні, 30.11.2026", cells: svitloTestFullCells()})
	}
	for _, binding := range approved["dnipro-cek"].Bindings {
		cards = append(cards, svitloTestCard{external: binding.ExternalID, day: "Сьогодні, 30.11.2026", cells: svitloTestFullCells()})
	}
	f.svitlo.body = svitloTestRenderPage("Дніпропетровська область", cards)

	policy := map[model.RegionID]store.RegionalPolicy{
		"dnipro": {RegionID: "dnipro", Enabled: true, Operators: []store.OperatorRegionalPolicy{
			{OperatorID: "dnem", Routes: []store.RegionalRoute{{SourceID: "miyinvertor", EndpointID: "dnipro"}}},
			{OperatorID: "tsek", Routes: []store.RegionalRoute{{SourceID: "miyinvertor", EndpointID: "dnipro-cek"}}},
		}},
	}
	poller, _, _ := newOrderedPoller(t, f.now, failingRouteTransport(t), policy, nil)
	f.attach(t, poller, nil)
	round := poller.PollScope(context.Background(), RefreshScope{Region: "dnipro"})
	if got, _ := f.svitlo.counts(); got != 1 {
		t.Fatalf("Dnipro Svitlo requests = %d, want 1 shared request", got)
	}
	tsekResult, ok := operatorResultFor(round, "tsek")
	if !ok || tsekResult.Source != "svitlo" {
		t.Fatalf("tsek result = %+v (present %v), want svitlo", tsekResult, ok)
	}
	if _, ok := operatorResultFor(round, "dnem"); ok {
		t.Fatal("malformed dnem section produced a result")
	}
	ctx := context.Background()
	var dnemObs, tsekObs int
	if err := f.db.QueryRowContext(ctx, `SELECT count(*) FROM svitlo_observations WHERE operator_id='dnem'`).Scan(&dnemObs); err != nil {
		t.Fatal(err)
	}
	if err := f.db.QueryRowContext(ctx, `SELECT count(*) FROM svitlo_observations WHERE operator_id='tsek'`).Scan(&tsekObs); err != nil {
		t.Fatal(err)
	}
	if dnemObs != 0 || tsekObs != 1 {
		t.Fatalf("observations dnem=%d tsek=%d, want 0/1", dnemObs, tsekObs)
	}
	var snapshots int
	if err := f.db.QueryRowContext(ctx, `SELECT count(*) FROM snapshots WHERE source_id='svitlo' AND operator_id='tsek'`).Scan(&snapshots); err != nil {
		t.Fatal(err)
	}
	if snapshots != 12 {
		t.Fatalf("tsek snapshots = %d, want 12", snapshots)
	}
	var histories int
	if err := f.db.QueryRowContext(ctx, `SELECT count(*) FROM svitlo_source_results`).Scan(&histories); err != nil {
		t.Fatal(err)
	}
	if histories != 2 {
		t.Fatalf("history results = %d, want one per eligible section (2)", histories)
	}
	// DnEM's malformed section records only its own bounded failure outcome,
	// never a LastSuccessAt or cross-operator data; CEK stays healthy.
	var dnemFailures, dnemSuccess, tsekSuccess int
	if err := f.db.QueryRowContext(ctx, `SELECT count(*),coalesce(sum(last_success_at IS NOT NULL),0) FROM svitlo_scope_health WHERE operator_id='dnem'`).Scan(&dnemFailures, &dnemSuccess); err != nil {
		t.Fatal(err)
	}
	if err := f.db.QueryRowContext(ctx, `SELECT count(*) FROM svitlo_scope_health WHERE operator_id='tsek' AND last_success_at IS NOT NULL AND consecutive_failures=0`).Scan(&tsekSuccess); err != nil {
		t.Fatal(err)
	}
	if dnemFailures != 1 || dnemSuccess != 0 || tsekSuccess != 1 {
		t.Fatalf("scope health dnem rows/success = %d/%d tsek success = %d, want 1/0 and 1", dnemFailures, dnemSuccess, tsekSuccess)
	}
}

func TestSvitloHealthySiblingDiscardedBeforeNormalization(t *testing.T) {
	f := newSvitloPollFixture(t, "dnipro-dnem", "dnipro-cek")
	f.svitlo.body = svitloTestPageForProfiles("dnipro-dnem", "dnipro-cek")
	transport := &routeTransport{respond: func(host, path string, request *http.Request) (*http.Response, error) {
		if strings.HasSuffix(path, "/grafik/dnipro") {
			return responseFor(request, miyinvertorAnchorBody(dnemBody(t))), nil
		}
		return nil, fmt.Errorf("tsek route down: %w", apperr.ErrSourceUnavailable)
	}}
	policy := map[model.RegionID]store.RegionalPolicy{
		"dnipro": {RegionID: "dnipro", Enabled: true, Operators: []store.OperatorRegionalPolicy{
			{OperatorID: "dnem", Routes: []store.RegionalRoute{{SourceID: "miyinvertor", EndpointID: "dnipro"}}},
			{OperatorID: "tsek", Routes: []store.RegionalRoute{{SourceID: "miyinvertor", EndpointID: "dnipro-cek"}}},
		}},
	}
	poller, _, _ := newOrderedPoller(t, f.now, transport, policy, nil)
	f.attach(t, poller, nil)
	round := poller.PollScope(context.Background(), RefreshScope{Region: "dnipro"})
	if got, _ := f.svitlo.counts(); got != 1 {
		t.Fatalf("Svitlo requests = %d, want 1 for eligible tsek", got)
	}
	if result, ok := operatorResultFor(round, "dnem"); !ok || result.Source != "miyinvertor" {
		t.Fatalf("dnem result = %+v (present %v), want healthy miyinvertor", result, ok)
	}
	if result, ok := operatorResultFor(round, "tsek"); !ok || result.Source != "svitlo" {
		t.Fatalf("tsek result = %+v (present %v), want svitlo", result, ok)
	}
	var dnemSnapshots, tsekSnapshots, dnemResults, tsekResults, dnemHealth int
	ctx := context.Background()
	if err := f.db.QueryRowContext(ctx, `SELECT count(*) FROM snapshots WHERE source_id='svitlo' AND operator_id='dnem'`).Scan(&dnemSnapshots); err != nil {
		t.Fatal(err)
	}
	if err := f.db.QueryRowContext(ctx, `SELECT count(*) FROM snapshots WHERE source_id='svitlo' AND operator_id='tsek'`).Scan(&tsekSnapshots); err != nil {
		t.Fatal(err)
	}
	if err := f.db.QueryRowContext(ctx, `SELECT count(*) FROM svitlo_source_results WHERE operator_id='dnem'`).Scan(&dnemResults); err != nil {
		t.Fatal(err)
	}
	if err := f.db.QueryRowContext(ctx, `SELECT count(*) FROM svitlo_source_results WHERE operator_id='tsek'`).Scan(&tsekResults); err != nil {
		t.Fatal(err)
	}
	if err := f.db.QueryRowContext(ctx, `SELECT count(*) FROM svitlo_scope_health WHERE operator_id='dnem'`).Scan(&dnemHealth); err != nil {
		t.Fatal(err)
	}
	if dnemSnapshots != 0 || dnemResults != 0 || dnemHealth != 0 || tsekSnapshots != 12 || tsekResults != 1 {
		t.Fatalf("sibling side effects dnem=(%d,%d,%d) tsek=(%d,%d), want dnem none and tsek 12/1",
			dnemSnapshots, dnemResults, dnemHealth, tsekSnapshots, tsekResults)
	}
}

func TestSvitloZeroTrafficWhenDisabledOrHigherUsable(t *testing.T) {
	t.Run("disabled", func(t *testing.T) {
		ctx := context.Background()
		db := newSvitloAuthorityTestDB(t)
		now := clock.NewFakeClock(time.Date(2026, 11, 30, 9, 0, 0, 0, time.UTC))
		provider := &switchableSvitloProvider{}
		authority, err := NewSvitloAuthority(db, provider, now.Now)
		if err != nil {
			t.Fatal(err)
		}
		if err := authority.ReconcileStartup(ctx); err != nil {
			t.Fatalf("reconcile absent manifest: %v", err)
		}
		history, err := live.NewHistoryRecorder(db, live.WithHistoryClock(now.Now))
		if err != nil {
			t.Fatal(err)
		}
		svitloTransport := &svitloRecordingTransport{body: svitloTestPageForProfiles("mykolaiv")}
		policy := map[model.RegionID]store.RegionalPolicy{
			"mykolaiv": {RegionID: "mykolaiv", Enabled: true, Operators: []store.OperatorRegionalPolicy{
				{OperatorID: "mykolaivoblenergo", Routes: []store.RegionalRoute{{SourceID: "miyinvertor", EndpointID: "mykolaiv"}}},
			}},
		}
		poller, _, _ := newOrderedPoller(t, now, failingRouteTransport(t), policy, nil)
		coord, _ := live.NewCoordinator(db, live.WithCoordinatorClock(now.Now))
		poller.svitlo = &svitloPollDeps{authority: authority, coordinator: coord, history: history, db: db,
			clientOptions: []live.Option{live.WithRoundTripper(svitloTransport)}}
		poller.PollScope(ctx, RefreshScope{Region: "mykolaiv"})
		if got, _ := svitloTransport.counts(); got != 0 {
			t.Fatalf("Svitlo requests with absent manifest = %d, want 0", got)
		}
		for _, query := range []string{
			`SELECT count(*) FROM svitlo_request_reservations`,
			`SELECT count(*) FROM svitlo_source_attempts`,
			`SELECT count(*) FROM svitlo_observations`,
		} {
			var count int
			if err := db.QueryRowContext(ctx, query).Scan(&count); err != nil {
				t.Fatal(err)
			}
			if count != 0 {
				t.Fatalf("%s = %d, want 0", query, count)
			}
		}
	})
	t.Run("higher usable", func(t *testing.T) {
		f := newSvitloPollFixture(t, "mykolaiv")
		f.svitlo.body = svitloTestPageForProfiles("mykolaiv")
		transport := &routeTransport{respond: func(host, path string, request *http.Request) (*http.Response, error) {
			if host == "official.test" {
				return officialSuccess(t, request)
			}
			return responseFor(request, syntheticMykolaivPage(t, "scheduled")), nil
		}}
		policy := map[model.RegionID]store.RegionalPolicy{
			"mykolaiv": {RegionID: "mykolaiv", Enabled: true, Operators: []store.OperatorRegionalPolicy{
				{OperatorID: "mykolaivoblenergo", Routes: []store.RegionalRoute{{SourceID: "miyinvertor", EndpointID: "mykolaiv"}}},
			}},
		}
		poller, _, _ := newOrderedPoller(t, f.now, transport, policy, nil)
		f.attach(t, poller, nil)
		round := poller.PollScope(context.Background(), RefreshScope{Region: "mykolaiv"})
		if result, ok := operatorResultFor(round, "mykolaivoblenergo"); !ok || result.Source != "miyinvertor" {
			t.Fatalf("result = %+v (present %v), want miyinvertor", result, ok)
		}
		if got, _ := f.svitlo.counts(); got != 0 {
			t.Fatalf("Svitlo requests while higher usable = %d, want 0", got)
		}
		var reservations, attempts, observations int
		ctx := context.Background()
		if err := f.db.QueryRowContext(ctx, `SELECT count(*) FROM svitlo_request_reservations`).Scan(&reservations); err != nil {
			t.Fatal(err)
		}
		if err := f.db.QueryRowContext(ctx, `SELECT count(*) FROM svitlo_source_attempts`).Scan(&attempts); err != nil {
			t.Fatal(err)
		}
		if err := f.db.QueryRowContext(ctx, `SELECT count(*) FROM svitlo_observations`).Scan(&observations); err != nil {
			t.Fatal(err)
		}
		if reservations != 0 || attempts != 0 || observations != 0 {
			t.Fatalf("Svitlo side effects reservations=%d attempts=%d observations=%d, want 0", reservations, attempts, observations)
		}
	})
}

func TestSvitloDrivenCadenceAndRecovery(t *testing.T) {
	f := newSvitloPollFixture(t, "mykolaiv")
	f.svitlo.body = svitloTestPageForProfiles("mykolaiv")
	var higherDown = true
	transport := &routeTransport{respond: func(host, path string, request *http.Request) (*http.Response, error) {
		if host == "official.test" {
			if higherDown {
				return nil, fmt.Errorf("official down: %w", apperr.ErrSourceUnavailable)
			}
			return officialSuccess(t, request)
		}
		if higherDown {
			return nil, fmt.Errorf("miyinvertor down: %w", apperr.ErrSourceUnavailable)
		}
		return responseFor(request, syntheticMykolaivPage(t, "scheduled")), nil
	}}
	policy := map[model.RegionID]store.RegionalPolicy{
		"mykolaiv": {RegionID: "mykolaiv", Enabled: true, Operators: []store.OperatorRegionalPolicy{
			{OperatorID: "mykolaivoblenergo", Routes: []store.RegionalRoute{{SourceID: "miyinvertor", EndpointID: "mykolaiv"}}},
		}},
	}
	poller, _, _ := newOrderedPoller(t, f.now, transport, policy, nil)
	f.attach(t, poller, nil)
	ctx := context.Background()
	poller.PollScope(ctx, RefreshScope{Region: "mykolaiv"})
	if got, _ := f.svitlo.counts(); got != 1 {
		t.Fatalf("initial eligible failure requests = %d, want immediate 1", got)
	}
	f.now.Advance(5 * time.Minute)
	poller.PollScope(ctx, RefreshScope{Region: "mykolaiv"})
	if got, _ := f.svitlo.counts(); got != 1 {
		t.Fatalf("requests at +5m = %d, want still 1", got)
	}
	f.now.Advance(25 * time.Minute)
	poller.PollScope(ctx, RefreshScope{Region: "mykolaiv"})
	if got, _ := f.svitlo.counts(); got != 2 {
		t.Fatalf("requests at +30m = %d, want 2", got)
	}
	// Higher-priority recovery stops fallback polling while Svitlo cadence
	// remains durable and progress continues on higher probes.
	higherDown = false
	f.now.Advance(5 * time.Minute)
	round := poller.PollScope(ctx, RefreshScope{Region: "mykolaiv"})
	if result, ok := operatorResultFor(round, "mykolaivoblenergo"); !ok || result.Source != "miyinvertor" {
		t.Fatalf("recovery result = %+v (present %v), want miyinvertor", result, ok)
	}
	if got, _ := f.svitlo.counts(); got != 2 {
		t.Fatalf("Svitlo requests after recovery = %d, want 2", got)
	}
	// Later failure requires a fresh eligible observation once due.
	f.now.Advance(25 * time.Minute)
	higherDown = true
	poller.PollScope(ctx, RefreshScope{Region: "mykolaiv"})
	if got, _ := f.svitlo.counts(); got != 3 {
		t.Fatalf("Svitlo requests after later failure = %d, want fresh 3", got)
	}
	var count, distinct int
	if err := f.db.QueryRowContext(ctx, `SELECT count(*),count(DISTINCT observed_at) FROM svitlo_observations`).Scan(&count, &distinct); err != nil {
		t.Fatal(err)
	}
	if count != 3 || distinct != 3 {
		t.Fatalf("observations = %d distinct observed_at = %d, want 3 fresh observations", count, distinct)
	}
	var swisltoSnapshots int
	if err := f.db.QueryRowContext(ctx, `SELECT count(*) FROM snapshots WHERE source_id='svitlo'`).Scan(&swisltoSnapshots); err != nil {
		t.Fatal(err)
	}
	if swisltoSnapshots == 0 {
		t.Fatal("expected committed Svitlo snapshots")
	}
}
