package live

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"energy-mk/internal/store"
	"energy-mk/internal/svitloauth"
)

type coordinatorClock struct {
	mu sync.Mutex
	at time.Time
}

func (c *coordinatorClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.at
}

func (c *coordinatorClock) Set(at time.Time) {
	c.mu.Lock()
	c.at = at
	c.mu.Unlock()
}

func (c *coordinatorClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.at = c.at.Add(d)
	c.mu.Unlock()
}

func coordinatorTestDB(t *testing.T) *sql.DB {
	t.Helper()
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "coordinator.db")
	if err := store.Initialize(ctx, path); err != nil {
		t.Fatalf("initialize store: %v", err)
	}
	db, err := store.Open(ctx, path)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	for _, stmt := range []string{
		`PRAGMA foreign_keys=ON`,
		`INSERT INTO regions(id,name,enabled) VALUES('mykolaiv','Mykolaiv',1),('dnipro','Dnipro',1),('odesa','Odesa',1)`,
		`INSERT INTO operators(id,region_id,name) VALUES('mykolaivoblenergo','mykolaiv','M'),('dnem','dnipro','D'),('tsek','dnipro','T'),('dtek-odesa','odesa','O')`,
		`INSERT INTO queues(region_id,operator_id,queue_key,name) VALUES('mykolaiv','mykolaivoblenergo','1.1','q'),('dnipro','dnem','1.1','q'),('dnipro','dnem','2.1','q'),('dnipro','tsek','1.1','q'),('odesa','dtek-odesa','1.1','q')`,
	} {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("seed store: %v", err)
		}
	}
	return db
}

func coordinatorGrant(limits svitloauth.Limits, genID string, now time.Time) store.SvitloGrant {
	return store.SvitloGrant{
		GrantID: genID, Issuer: "operator-a",
		ManifestDigest: strings.Repeat("a", 64), ProfileDigest: strings.Repeat("b", 64),
		EvidenceDigest: strings.Repeat("c", 64), TermsRef: "terms-v1",
		IssuedAt:                now.Add(-time.Hour),
		NotBefore:               now.Add(-time.Hour),
		ExpiresAt:               now.Add(24 * time.Hour),
		RegionalRequestsPerHour: limits.RegionalRequestsPerHour,
		GlobalRequestsPerHour:   limits.GlobalRequestsPerHour,
		MinIntervalSeconds:      limits.MinIntervalSeconds,
		RegionalConcurrency:     limits.RegionalConcurrency,
		GlobalConcurrency:       limits.GlobalConcurrency,
		MaxResponseHeaderBytes:  limits.MaxResponseHeaderBytes,
		MaxResponseHeaderFields: limits.MaxResponseHeaderFields,
		MetadataRetentionDays:   limits.MetadataRetentionDays,
		AttestAutomatedAccess:   true, AttestRetention: true, AttestUnattributedUse: true,
	}
}

func coordinatorScopes() ([]store.SvitloRouteScope, []store.SvitloRouteBinding) {
	digest := strings.Repeat("b", 64)
	scopes := []store.SvitloRouteScope{
		{RegionID: "mykolaiv", OperatorID: "mykolaivoblenergo", EndpointID: "mykolaiv", ProfileDigest: digest},
		{RegionID: "dnipro", OperatorID: "dnem", EndpointID: "dnipro", ProfileDigest: digest},
		{RegionID: "dnipro", OperatorID: "tsek", EndpointID: "dnipro-cek", ProfileDigest: digest},
		{RegionID: "odesa", OperatorID: "dtek-odesa", EndpointID: "odesa", ProfileDigest: digest},
	}
	bindings := []store.SvitloRouteBinding{
		{RegionID: "mykolaiv", OperatorID: "mykolaivoblenergo", EndpointID: "mykolaiv", ExternalID: "1.1", QueueKey: "1.1"},
		{RegionID: "dnipro", OperatorID: "dnem", EndpointID: "dnipro", ExternalID: "1.1", QueueKey: "1.1"},
		{RegionID: "dnipro", OperatorID: "dnem", EndpointID: "dnipro", ExternalID: "2.1", QueueKey: "2.1"},
		{RegionID: "dnipro", OperatorID: "tsek", EndpointID: "dnipro-cek", ExternalID: "1.1", QueueKey: "1.1"},
		{RegionID: "odesa", OperatorID: "dtek-odesa", EndpointID: "odesa", ExternalID: "1.1", QueueKey: "1.1"},
	}
	return scopes, bindings
}

func reconcileCoordinatorGrant(t *testing.T, db *sql.DB, limits svitloauth.Limits, grantID string, now time.Time) int64 {
	t.Helper()
	scopes, bindings := coordinatorScopes()
	g := coordinatorGrant(limits, grantID, now)
	auth, err := store.ReconcileSvitloAuthorization(context.Background(), db, store.SvitloReconcileInput{
		Grant: &g, Scopes: scopes, Bindings: bindings, At: now,
	})
	if err != nil {
		t.Fatalf("reconcile svitlo authorization: %v", err)
	}
	return auth.Generation
}

func coordinatorAuth(generation int64, limits svitloauth.Limits) Authorization {
	return Authorization{
		Generation: generation,
		Snapshot: svitloauth.Snapshot{
			Digest: strings.Repeat("d", 64),
			Grant:  svitloauth.Grant{GrantID: "grant", Limits: limits},
		},
	}
}

func newSequentialIDs() func() string {
	var next atomic.Int64
	return func() string { return "res-" + string(rune('a'+next.Add(1)-1)) }
}

func TestCoordinatorReservesBeforeRunningAndRecordsScheduledSuccess(t *testing.T) {
	ctx := context.Background()
	db := coordinatorTestDB(t)
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	limits := validLimits()
	gen := reconcileCoordinatorGrant(t, db, limits, "grant-1", now)
	clock := &coordinatorClock{at: now}
	coord, err := NewCoordinator(db, WithCoordinatorClock(clock.Now), WithCoordinatorID(newSequentialIDs()))
	if err != nil {
		t.Fatalf("NewCoordinator: %v", err)
	}
	auth := coordinatorAuth(gen, limits)
	var calls int
	var observed store.SvitloRequestReservation
	result, err := Do(ctx, coord, Request{Authorization: auth, Region: "mykolaiv", Window: "window-1", Mode: ModeScheduled}, func(ctx context.Context, lease Lease) (string, error) {
		calls++
		observed = lease.Reservation
		got, present, err := store.ReadSvitloRequestReservation(ctx, db, lease.Reservation.ID)
		if err != nil || !present {
			t.Fatalf("read reservation during callback: present=%v err=%v", present, err)
		}
		if got.State != "consumed" || got.GrantGeneration != gen || got.RegionID != "mykolaiv" {
			t.Fatalf("reservation during callback = %+v, want consumed bound to grant/region", got)
		}
		if !lease.StartedAt.Equal(now) {
			t.Fatalf("lease StartedAt = %v, want %v", lease.StartedAt, now)
		}
		return "ok", nil
	})
	if err != nil || result != "ok" {
		t.Fatalf("Do = %q, %v", result, err)
	}
	if calls != 1 || observed.ID == "" {
		t.Fatalf("calls=%d reservation=%+v", calls, observed)
	}
	cadence, present, err := store.ReadSvitloRegionCadence(ctx, db, "mykolaiv", gen)
	if err != nil || !present {
		t.Fatalf("read cadence: present=%v err=%v", present, err)
	}
	if !cadence.NextDueAt.Equal(now.Add(30 * time.Minute)) {
		t.Fatalf("NextDueAt = %v, want %v", cadence.NextDueAt, now.Add(30*time.Minute))
	}
	if cadence.LastAttemptAt == nil || !cadence.LastAttemptAt.Equal(now) {
		t.Fatalf("LastAttemptAt = %v, want %v", cadence.LastAttemptAt, now)
	}
	if cadence.LastSuccessAt == nil || !cadence.LastSuccessAt.Equal(now) {
		t.Fatalf("LastSuccessAt = %v, want %v", cadence.LastSuccessAt, now)
	}
}

func TestCoordinatorRejectsInvalidRequestAndLimitsBeforeStorage(t *testing.T) {
	ctx := context.Background()
	db := coordinatorTestDB(t)
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	limits := validLimits()
	gen := reconcileCoordinatorGrant(t, db, limits, "grant-1", now)
	clock := &coordinatorClock{at: now}
	coord, err := NewCoordinator(db, WithCoordinatorClock(clock.Now))
	if err != nil {
		t.Fatalf("NewCoordinator: %v", err)
	}
	loose := limits
	loose.RegionalRequestsPerHour = svitloauth.MaxRegionalRequestsPerHour + 1
	cases := []struct {
		name string
		req  Request
		want error
	}{
		{"missing generation", Request{Authorization: coordinatorAuth(0, limits), Region: "mykolaiv", Window: "w", Mode: ModeScheduled}, ErrRequestInvalid},
		{"unknown region", Request{Authorization: coordinatorAuth(gen, limits), Region: "kyiv", Window: "w", Mode: ModeScheduled}, ErrRequestInvalid},
		{"missing window", Request{Authorization: coordinatorAuth(gen, limits), Region: "mykolaiv", Window: "", Mode: ModeScheduled}, ErrRequestInvalid},
		{"unknown mode", Request{Authorization: coordinatorAuth(gen, limits), Region: "mykolaiv", Window: "w", Mode: 0}, ErrRequestInvalid},
		{"looser regional budget", Request{Authorization: coordinatorAuth(gen, loose), Region: "mykolaiv", Window: "w", Mode: ModeScheduled}, errInvalidLimits},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			called := false
			_, err := Do(ctx, coord, tc.req, func(context.Context, Lease) (string, error) {
				called = true
				return "", nil
			})
			if !errors.Is(err, tc.want) {
				t.Fatalf("Do error = %v, want %v", err, tc.want)
			}
			if called {
				t.Fatal("callback called for rejected request")
			}
		})
	}
	var count int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM svitlo_request_reservations`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("reservations written = %d, want 0", count)
	}
}

func coordinatorFixture(t *testing.T, limits svitloauth.Limits) (*sql.DB, *coordinatorClock, Authorization) {
	t.Helper()
	db := coordinatorTestDB(t)
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	gen := reconcileCoordinatorGrant(t, db, limits, "grant-1", now)
	return db, &coordinatorClock{at: now}, coordinatorAuth(gen, limits)
}

func readCoordinatorCadence(t *testing.T, db *sql.DB, region string, gen int64) (store.SvitloRegionCadence, bool) {
	t.Helper()
	cadence, present, err := store.ReadSvitloRegionCadence(context.Background(), db, region, gen)
	if err != nil {
		t.Fatalf("read cadence: %v", err)
	}
	return cadence, present
}

func countReservations(t *testing.T, db *sql.DB) int {
	t.Helper()
	var count int
	if err := db.QueryRowContext(context.Background(), `SELECT count(*) FROM svitlo_request_reservations`).Scan(&count); err != nil {
		t.Fatalf("count reservations: %v", err)
	}
	return count
}

func TestCoordinatorImmediateFailureIsBudgetedAndDoesNotAdvanceFreshness(t *testing.T) {
	ctx := context.Background()
	limits := validLimits()
	limits.RegionalRequestsPerHour = 1
	db, clock, auth := coordinatorFixture(t, limits)
	coord, err := NewCoordinator(db, WithCoordinatorClock(clock.Now))
	if err != nil {
		t.Fatal(err)
	}
	now := clock.Now()
	boom := errors.New("exchange interrupted")
	calls := 0
	_, err = Do(ctx, coord, Request{Authorization: auth, Region: "mykolaiv", Window: "w1", Mode: ModeScheduled}, func(context.Context, Lease) (string, error) {
		calls++
		return "", boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("Do error = %v, want callback error", err)
	}
	if calls != 1 {
		t.Fatalf("callback calls = %d, want 1", calls)
	}
	// The immediate attempt may start with no cadence row, but failure never
	// advances successful freshness and it still consumes the rolling budget.
	cadence, present := readCoordinatorCadence(t, db, "mykolaiv", auth.Generation)
	if !present || cadence.LastSuccessAt != nil || !cadence.NextDueAt.Equal(now.Add(30*time.Minute)) ||
		cadence.LastAttemptAt == nil || !cadence.LastAttemptAt.Equal(now) {
		t.Fatalf("cadence after immediate failure = %+v present=%v", cadence, present)
	}
	clock.Advance(90 * time.Second)
	called := false
	_, err = Do(ctx, coord, Request{Authorization: auth, Region: "mykolaiv", Window: "w2", Mode: ModeRefresh}, func(context.Context, Lease) (string, error) {
		called = true
		return "ok", nil
	})
	if !errors.Is(err, store.ErrSvitloBudget) || called {
		t.Fatalf("refresh after failed attempt error=%v called=%v, want bounded budget denial", err, called)
	}
	if countReservations(t, db) != 1 {
		t.Fatalf("reservations = %d, want 1", countReservations(t, db))
	}
	// The 30-minute scheduled cadence is also durable after the failure.
	_, err = Do(ctx, coord, Request{Authorization: auth, Region: "mykolaiv", Window: "w3", Mode: ModeScheduled}, func(context.Context, Lease) (string, error) {
		called = true
		return "ok", nil
	})
	if !errors.Is(err, ErrCadenceNotDue) || called {
		t.Fatalf("scheduled retry error=%v called=%v, want cadence denial", err, called)
	}
}

func TestCoordinatorMinimumIntervalAndRollingWindowDenial(t *testing.T) {
	ctx := context.Background()
	t.Run("minimum interval", func(t *testing.T) {
		limits := validLimits()
		limits.RegionalRequestsPerHour = 12
		db, clock, auth := coordinatorFixture(t, limits)
		coord, _ := NewCoordinator(db, WithCoordinatorClock(clock.Now))
		calls := 0
		run := func(context.Context, Lease) (string, error) { calls++; return "ok", nil }
		req := func(window string) Request {
			return Request{Authorization: auth, Region: "mykolaiv", Window: window, Mode: ModeRefresh}
		}
		if _, err := Do(ctx, coord, req("w1"), run); err != nil {
			t.Fatalf("first Do: %v", err)
		}
		clock.Advance(30 * time.Second)
		if _, err := Do(ctx, coord, req("w2"), run); !errors.Is(err, store.ErrSvitloBudget) {
			t.Fatalf("early Do error = %v, want budget denial", err)
		}
		if calls != 1 || countReservations(t, db) != 1 {
			t.Fatalf("calls=%d reservations=%d, want 1/1", calls, countReservations(t, db))
		}
		clock.Advance(30 * time.Second)
		if _, err := Do(ctx, coord, req("w3"), run); err != nil {
			t.Fatalf("Do at 60 seconds: %v", err)
		}
		if calls != 2 {
			t.Fatalf("calls = %d, want 2", calls)
		}
	})
	t.Run("rolling hour", func(t *testing.T) {
		limits := validLimits()
		limits.RegionalRequestsPerHour = 1
		db, clock, auth := coordinatorFixture(t, limits)
		coord, _ := NewCoordinator(db, WithCoordinatorClock(clock.Now))
		calls := 0
		run := func(context.Context, Lease) (string, error) { calls++; return "ok", nil }
		req := func(window string) Request {
			return Request{Authorization: auth, Region: "mykolaiv", Window: window, Mode: ModeRefresh}
		}
		if _, err := Do(ctx, coord, req("w1"), run); err != nil {
			t.Fatal(err)
		}
		clock.Advance(61 * time.Second)
		if _, err := Do(ctx, coord, req("w2"), run); !errors.Is(err, store.ErrSvitloBudget) {
			t.Fatalf("rolling-hour Do error = %v, want budget denial", err)
		}
		if calls != 1 || countReservations(t, db) != 1 {
			t.Fatalf("calls=%d reservations=%d, want 1/1", calls, countReservations(t, db))
		}
		clock.Advance(3600 * time.Second)
		if _, err := Do(ctx, coord, req("w3"), run); err != nil {
			t.Fatalf("after rolling hour: %v", err)
		}
	})
}

func TestCoordinatorRegionalAndGlobalBudgetBothBind(t *testing.T) {
	ctx := context.Background()
	t.Run("regional binds while global remains", func(t *testing.T) {
		limits := validLimits()
		limits.RegionalRequestsPerHour = 1
		limits.GlobalRequestsPerHour = 36
		db, clock, auth := coordinatorFixture(t, limits)
		coord, _ := NewCoordinator(db, WithCoordinatorClock(clock.Now))
		calls := map[string]int{}
		run := func(ctx context.Context, lease Lease) (string, error) {
			calls[lease.Reservation.RegionID]++
			return "ok", nil
		}
		if _, err := Do(ctx, coord, Request{Authorization: auth, Region: "mykolaiv", Window: "w1", Mode: ModeRefresh}, run); err != nil {
			t.Fatal(err)
		}
		clock.Advance(61 * time.Second)
		if _, err := Do(ctx, coord, Request{Authorization: auth, Region: "odesa", Window: "o1", Mode: ModeRefresh}, run); err != nil {
			t.Fatalf("other region should be allowed globally: %v", err)
		}
		if _, err := Do(ctx, coord, Request{Authorization: auth, Region: "mykolaiv", Window: "w2", Mode: ModeRefresh}, run); !errors.Is(err, store.ErrSvitloBudget) {
			t.Fatalf("second mykolaiv error = %v, want regional budget denial", err)
		}
		if calls["mykolaiv"] != 1 || calls["odesa"] != 1 {
			t.Fatalf("calls = %v", calls)
		}
	})
	t.Run("global binds while regional remains", func(t *testing.T) {
		limits := validLimits()
		limits.RegionalRequestsPerHour = 12
		limits.GlobalRequestsPerHour = 1
		db, clock, auth := coordinatorFixture(t, limits)
		coord, _ := NewCoordinator(db, WithCoordinatorClock(clock.Now))
		calls := map[string]int{}
		run := func(ctx context.Context, lease Lease) (string, error) {
			calls[lease.Reservation.RegionID]++
			return "ok", nil
		}
		if _, err := Do(ctx, coord, Request{Authorization: auth, Region: "mykolaiv", Window: "w1", Mode: ModeRefresh}, run); err != nil {
			t.Fatal(err)
		}
		clock.Advance(time.Second)
		if _, err := Do(ctx, coord, Request{Authorization: auth, Region: "odesa", Window: "o1", Mode: ModeRefresh}, run); !errors.Is(err, store.ErrSvitloBudget) {
			t.Fatalf("odesa error = %v, want global budget denial", err)
		}
		if calls["odesa"] != 0 || countReservations(t, db) != 1 {
			t.Fatalf("calls=%v reservations=%d, want global denial before transport", calls, countReservations(t, db))
		}
	})
}

func TestCoordinatorConcurrencyDenialBeforeTransport(t *testing.T) {
	ctx := context.Background()
	limits := validLimits()
	limits.RegionalConcurrency = 1
	limits.GlobalConcurrency = 1
	db, clock, auth := coordinatorFixture(t, limits)
	coord, _ := NewCoordinator(db, WithCoordinatorClock(clock.Now))
	started := make(chan struct{})
	release := make(chan struct{})
	firstErr := make(chan error, 1)
	go func() {
		_, err := Do(ctx, coord, Request{Authorization: auth, Region: "mykolaiv", Window: "w1", Mode: ModeRefresh}, func(ctx context.Context, lease Lease) (string, error) {
			close(started)
			<-release
			return "first", nil
		})
		firstErr <- err
	}()
	<-started
	clock.Advance(time.Second)
	denied := false
	_, err := Do(ctx, coord, Request{Authorization: auth, Region: "mykolaiv", Window: "w2", Mode: ModeRefresh}, func(context.Context, Lease) (string, error) {
		denied = true
		return "second", nil
	})
	if !errors.Is(err, store.ErrSvitloBudget) || denied {
		t.Fatalf("regional concurrency Do error=%v callback=%v, want denial before transport", err, denied)
	}
	_, err = Do(ctx, coord, Request{Authorization: auth, Region: "odesa", Window: "o1", Mode: ModeRefresh}, func(context.Context, Lease) (string, error) {
		denied = true
		return "odesa", nil
	})
	if !errors.Is(err, store.ErrSvitloBudget) || denied {
		t.Fatalf("global concurrency Do error=%v callback=%v, want denial before transport", err, denied)
	}
	close(release)
	if err := <-firstErr; err != nil {
		t.Fatalf("first request error: %v", err)
	}
	if countReservations(t, db) != 1 {
		t.Fatalf("reservations = %d, want 1", countReservations(t, db))
	}
}

func TestCoordinatorCoalescesSchedulerAndDeliveryRefresh(t *testing.T) {
	ctx := context.Background()
	limits := validLimits()
	db, clock, auth := coordinatorFixture(t, limits)
	coord, _ := NewCoordinator(db, WithCoordinatorClock(clock.Now))
	started := make(chan struct{})
	release := make(chan struct{})
	var callCount atomic.Int64
	type result struct {
		value string
		err   error
	}
	scheduled := make(chan result, 1)
	go func() {
		v, err := Do(ctx, coord, Request{Authorization: auth, Region: "mykolaiv", Window: "shared", Mode: ModeScheduled}, func(context.Context, Lease) (string, error) {
			callCount.Add(1)
			close(started)
			<-release
			return "shared-outcome", nil
		})
		scheduled <- result{v, err}
	}()
	<-started
	joined := make(chan struct{})
	coord.afterJoin = func() { close(joined) }
	refresh := make(chan result, 1)
	go func() {
		v, err := Do(ctx, coord, Request{Authorization: auth, Region: "mykolaiv", Window: "shared", Mode: ModeRefresh}, func(context.Context, Lease) (string, error) {
			callCount.Add(1)
			return "duplicate", nil
		})
		refresh <- result{v, err}
	}()
	select {
	case <-joined:
	case <-time.After(5 * time.Second):
		t.Fatal("refresh waiter did not join in time")
	}
	close(release)
	res1 := <-scheduled
	res2 := <-refresh
	if res1.err != nil || res2.err != nil || res1.value != "shared-outcome" || res2.value != "shared-outcome" {
		t.Fatalf("scheduled=%+v refresh=%+v", res1, res2)
	}
	if callCount.Load() != 1 || countReservations(t, db) != 1 {
		t.Fatalf("callback calls=%d reservations=%d, want 1/1", callCount.Load(), countReservations(t, db))
	}
}

func TestCoordinatorRestartPreservesCadenceAndBudget(t *testing.T) {
	ctx := context.Background()
	limits := validLimits()
	limits.RegionalRequestsPerHour = 1
	db, clock, auth := coordinatorFixture(t, limits)
	calls := 0
	run := func(context.Context, Lease) (string, error) { calls++; return "ok", nil }
	first, _ := NewCoordinator(db, WithCoordinatorClock(clock.Now))
	if _, err := Do(ctx, first, Request{Authorization: auth, Region: "mykolaiv", Window: "w1", Mode: ModeScheduled}, run); err != nil {
		t.Fatal(err)
	}
	clock.Advance(10 * time.Minute)
	restarted, _ := NewCoordinator(db, WithCoordinatorClock(clock.Now))
	_, err := Do(ctx, restarted, Request{Authorization: auth, Region: "mykolaiv", Window: "w2", Mode: ModeScheduled}, run)
	if !errors.Is(err, ErrCadenceNotDue) || calls != 1 {
		t.Fatalf("restart early scheduled error=%v calls=%d, want cadence denial", err, calls)
	}
	clock.Advance(20 * time.Minute)
	if _, err := Do(ctx, restarted, Request{Authorization: auth, Region: "mykolaiv", Window: "w3", Mode: ModeScheduled}, run); !errors.Is(err, store.ErrSvitloBudget) {
		t.Fatalf("restart due but rolling-budget error=%v, want budget denial", err)
	}
	clock.Advance(3600 * time.Second)
	restarted2, _ := NewCoordinator(db, WithCoordinatorClock(clock.Now))
	if _, err := Do(ctx, restarted2, Request{Authorization: auth, Region: "mykolaiv", Window: "w4", Mode: ModeScheduled}, run); err != nil {
		t.Fatalf("restart after rolling window: %v", err)
	}
	cadence, present := readCoordinatorCadence(t, db, "mykolaiv", auth.Generation)
	if !present || !cadence.NextDueAt.Equal(clock.Now().Add(30*time.Minute)) || calls != 2 {
		t.Fatalf("cadence after restart attempt = %+v present=%v calls=%d", cadence, present, calls)
	}
}

func TestCoordinatorRefreshDoesNotMoveScheduledDue(t *testing.T) {
	ctx := context.Background()
	limits := validLimits()
	db, clock, auth := coordinatorFixture(t, limits)
	coord, _ := NewCoordinator(db, WithCoordinatorClock(clock.Now))
	now := clock.Now()
	if _, err := Do(ctx, coord, Request{Authorization: auth, Region: "mykolaiv", Window: "scheduled", Mode: ModeScheduled}, func(context.Context, Lease) (string, error) {
		return "ok", nil
	}); err != nil {
		t.Fatal(err)
	}
	clock.Advance(5 * time.Minute)
	if _, err := Do(ctx, coord, Request{Authorization: auth, Region: "mykolaiv", Window: "refresh-ok", Mode: ModeRefresh}, func(context.Context, Lease) (string, error) {
		return "refreshed", nil
	}); err != nil {
		t.Fatalf("refresh success: %v", err)
	}
	cadence, _ := readCoordinatorCadence(t, db, "mykolaiv", auth.Generation)
	if !cadence.NextDueAt.Equal(now.Add(30*time.Minute)) || cadence.LastAttemptAt == nil || !cadence.LastAttemptAt.Equal(now) ||
		cadence.LastSuccessAt == nil || !cadence.LastSuccessAt.Equal(clock.Now()) {
		t.Fatalf("cadence after refresh success = %+v", cadence)
	}
	clock.Advance(2 * time.Minute)
	failed := errors.New("refresh exchange interrupted")
	if _, err := Do(ctx, coord, Request{Authorization: auth, Region: "mykolaiv", Window: "refresh-fail", Mode: ModeRefresh}, func(context.Context, Lease) (string, error) {
		return "", failed
	}); !errors.Is(err, failed) {
		t.Fatalf("refresh failure error = %v", err)
	}
	cadence2, _ := readCoordinatorCadence(t, db, "mykolaiv", auth.Generation)
	if !cadence2.NextDueAt.Equal(cadence.NextDueAt) || cadence2.LastAttemptAt == nil || !cadence2.LastAttemptAt.Equal(now) ||
		cadence2.LastSuccessAt == nil || cadence.LastSuccessAt == nil || !cadence2.LastSuccessAt.Equal(*cadence.LastSuccessAt) {
		t.Fatalf("failed refresh changed cadence: %+v", cadence2)
	}
}

func TestCoordinatorCancellationBeforeAndAfterStart(t *testing.T) {
	ctx := context.Background()
	t.Run("before start releases reservation", func(t *testing.T) {
		limits := validLimits()
		db, clock, auth := coordinatorFixture(t, limits)
		coord, _ := NewCoordinator(db, WithCoordinatorClock(clock.Now))
		reqCtx, cancel := context.WithCancel(ctx)
		var reservedID string
		coord.beforeConsume = func(context.Context, store.SvitloRequestReservation) error {
			reservedID = "hook"
			cancel()
			return nil
		}
		called := false
		_, err := Do(reqCtx, coord, Request{Authorization: auth, Region: "mykolaiv", Window: "w1", Mode: ModeScheduled}, func(context.Context, Lease) (string, error) {
			called = true
			return "ok", nil
		})
		if !errors.Is(err, context.Canceled) || called || reservedID == "" {
			t.Fatalf("cancel before start error=%v called=%v", err, called)
		}
		var state string
		var count int
		if err := db.QueryRowContext(ctx, `SELECT count(*) FROM svitlo_request_reservations WHERE state='released'`).Scan(&count); err != nil || count != 1 {
			t.Fatalf("released reservations=%d err=%v, want 1", count, err)
		}
		if err := db.QueryRowContext(ctx, `SELECT state FROM svitlo_request_reservations LIMIT 1`).Scan(&state); err != nil || state != "released" {
			t.Fatalf("reservation state=%q err=%v", state, err)
		}
		if _, present := readCoordinatorCadence(t, db, "mykolaiv", auth.Generation); present {
			t.Fatal("cadence advanced by canceled pre-start reservation")
		}
	})
	t.Run("after start counts and keeps cadence", func(t *testing.T) {
		limits := validLimits()
		db, clock, auth := coordinatorFixture(t, limits)
		coord, _ := NewCoordinator(db, WithCoordinatorClock(clock.Now))
		reqCtx, cancel := context.WithCancel(ctx)
		started := make(chan struct{})
		done := make(chan error, 1)
		go func() {
			_, err := Do(reqCtx, coord, Request{Authorization: auth, Region: "mykolaiv", Window: "w1", Mode: ModeScheduled}, func(cbCtx context.Context, lease Lease) (string, error) {
				close(started)
				<-cbCtx.Done()
				return "", cbCtx.Err()
			})
			done <- err
		}()
		<-started
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled started request error = %v", err)
		}
		var state string
		if err := db.QueryRowContext(ctx, `SELECT state FROM svitlo_request_reservations LIMIT 1`).Scan(&state); err != nil || state != "consumed" {
			t.Fatalf("reservation state=%q err=%v, want consumed", state, err)
		}
		cadence, present := readCoordinatorCadence(t, db, "mykolaiv", auth.Generation)
		if !present || cadence.LastSuccessAt != nil || !cadence.NextDueAt.Equal(clock.Now().Add(30*time.Minute)) {
			t.Fatalf("cadence after canceled start = %+v present=%v", cadence, present)
		}
		clock.Advance(30 * time.Second)
		called := false
		if _, err := Do(ctx, coord, Request{Authorization: auth, Region: "mykolaiv", Window: "w2", Mode: ModeRefresh}, func(context.Context, Lease) (string, error) {
			called = true
			return "ok", nil
		}); !errors.Is(err, store.ErrSvitloBudget) || called {
			t.Fatalf("refresh after canceled start error=%v called=%v, want cooldown denial", err, called)
		}
	})
}

func TestCoordinatorGrantChangeFencesOldGeneration(t *testing.T) {
	ctx := context.Background()
	limits := validLimits()
	db, clock, auth := coordinatorFixture(t, limits)
	coord, _ := NewCoordinator(db, WithCoordinatorClock(clock.Now))
	started := make(chan struct{})
	release := make(chan struct{})
	done := make(chan error, 1)
	calls := 0
	go func() {
		_, err := Do(ctx, coord, Request{Authorization: auth, Region: "mykolaiv", Window: "w1", Mode: ModeScheduled}, func(context.Context, Lease) (string, error) {
			calls++
			close(started)
			<-release
			return "old", nil
		})
		done <- err
	}()
	<-started
	newGen := reconcileCoordinatorGrant(t, db, limits, "grant-2", clock.Now())
	if newGen == auth.Generation {
		t.Fatal("changed grant did not advance generation")
	}
	close(release)
	if err := <-done; !errors.Is(err, store.ErrSvitloFence) {
		t.Fatalf("old generation result error = %v, want fence", err)
	}
	// A candidate for the revoked/expired generation is fenced before transport.
	if _, err := store.ReconcileSvitloAuthorization(ctx, db, store.SvitloReconcileInput{TombstoneState: store.SvitloStateRevoked, At: clock.Now().Add(time.Second)}); err != nil {
		t.Fatal(err)
	}
	clock.Advance(2 * time.Second)
	called := false
	_, err := Do(ctx, coord, Request{Authorization: auth, Region: "odesa", Window: "w2", Mode: ModeRefresh}, func(context.Context, Lease) (string, error) {
		called = true
		return "", nil
	})
	if !errors.Is(err, store.ErrSvitloFence) || called {
		t.Fatalf("revoked generation error=%v called=%v, want fence before transport", err, called)
	}
}

func TestCoordinatorCoalescesConcurrentDniproOperators(t *testing.T) {
	ctx := context.Background()
	limits := validLimits()
	db, clock, auth := coordinatorFixture(t, limits)
	coord, _ := NewCoordinator(db, WithCoordinatorClock(clock.Now))
	type sections struct {
		Dnem string
		Tsek string
	}
	started := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int64
	req := func() Request {
		return Request{Authorization: auth, Region: "dnipro", Window: "dnipro-window", Mode: ModeScheduled}
	}
	results := make(chan sections, 2)
	errs := make(chan error, 2)
	go func() {
		v, err := Do(ctx, coord, req(), func(context.Context, Lease) (sections, error) {
			calls.Add(1)
			close(started)
			<-release
			return sections{Dnem: "dnem-section", Tsek: "tsek-section"}, nil
		})
		results <- v
		errs <- err
	}()
	<-started
	joined := make(chan struct{})
	coord.afterJoin = func() { close(joined) }
	go func() {
		v, err := Do(ctx, coord, req(), func(context.Context, Lease) (sections, error) {
			calls.Add(1)
			return sections{Dnem: "duplicate", Tsek: "duplicate"}, nil
		})
		results <- v
		errs <- err
	}()
	select {
	case <-joined:
	case <-time.After(5 * time.Second):
		t.Fatal("Dnipro waiter did not join in-flight regional request")
	}
	close(release)
	for range 2 {
		if err := <-errs; err != nil {
			t.Fatalf("Dnipro claim error = %v", err)
		}
		if got := <-results; got.Dnem != "dnem-section" || got.Tsek != "tsek-section" {
			t.Fatalf("Dnipro shared outcome = %+v", got)
		}
	}
	if calls.Load() != 1 || countReservations(t, db) != 1 {
		t.Fatalf("Dnipro calls=%d reservations=%d, want shared regional request", calls.Load(), countReservations(t, db))
	}
}
