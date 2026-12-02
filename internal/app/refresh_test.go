package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/store"
)

// scriptedLeases is an in-memory fenced lease backend with scripted renewal
// and release failures, so refresh ownership is tested without DB timing.
type scriptedLeases struct {
	mu            sync.Mutex
	held          bool
	current       store.Lease
	generation    int64
	acquireCalls  int
	renewCalls    int
	releaseCalls  int
	renew         func(count int, lease store.Lease) (bool, error)
	release       func(lease store.Lease) error
	roundOneOwner bool
}

func (f *scriptedLeases) Acquire(_ context.Context, name, owner string, _ time.Duration) (store.Lease, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.acquireCalls++
	if f.held {
		return store.Lease{}, false, nil
	}
	f.generation++
	f.held = true
	f.current = store.Lease{Name: name, Owner: owner, Generation: f.generation}
	return f.current, true, nil
}

func (f *scriptedLeases) Renew(_ context.Context, lease store.Lease, _ time.Duration) (bool, error) {
	f.mu.Lock()
	f.renewCalls++
	count := f.renewCalls
	hook := f.renew
	f.mu.Unlock()
	if hook != nil {
		return hook(count, lease)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.held && f.current == lease, nil
}

func (f *scriptedLeases) Release(_ context.Context, lease store.Lease) (bool, error) {
	f.mu.Lock()
	f.releaseCalls++
	hook := f.release
	f.mu.Unlock()
	if hook != nil {
		if err := hook(lease); err != nil {
			return false, err
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.held || f.current != lease {
		return false, nil
	}
	f.held = false
	return true, nil
}

func newTestRefresh(t *testing.T, leases leaseBackend, ttl time.Duration, round RefreshRound) *RefreshService {
	t.Helper()
	service, err := NewRefreshService(RefreshServiceOptions{
		Logger:   slog.New(slog.DiscardHandler),
		LeaseTTL: ttl,
		Round:    round,
		leases:   leases,
	})
	if err != nil {
		t.Fatalf("new refresh service: %v", err)
	}
	return service
}

func newTestRefreshWithHandler(t *testing.T, leases leaseBackend, ttl time.Duration, round RefreshRound, handler slog.Handler) *RefreshService {
	t.Helper()
	service, err := NewRefreshService(RefreshServiceOptions{
		Logger:   slog.New(handler),
		LeaseTTL: ttl,
		Round:    round,
		leases:   leases,
	})
	if err != nil {
		t.Fatalf("new refresh service: %v", err)
	}
	return service
}

var mkoScope = RefreshScope{Region: "mykolaiv", Operator: "mykolaivoblenergo", Queue: "1.1"}

func TestRefreshServiceRunsOneFencedRoundAndReleases(t *testing.T) {
	leases := &scriptedLeases{}
	var (
		service  *RefreshService
		calls    int32
		sawFlags atomic.Bool
	)
	round := func(ctx context.Context, scope RefreshScope) error {
		atomic.AddInt32(&calls, 1)
		if scope != mkoScope {
			return fmt.Errorf("unexpected scope %s", scope)
		}
		sawFlags.Store(service.InProgress(mkoScope))
		return nil
	}
	service = newTestRefresh(t, leases, time.Minute, round)

	if err := service.Refresh(context.Background(), mkoScope); err != nil {
		t.Fatalf("refresh: %v", err)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("round calls = %d, want 1", got)
	}
	if !sawFlags.Load() {
		t.Fatal("progress was not visible after lease acquisition")
	}
	if service.InProgress(mkoScope) {
		t.Fatal("progress remained set after the round")
	}
	if leases.acquireCalls != 1 || leases.releaseCalls != 1 {
		t.Fatalf("acquire/release calls = %d/%d, want 1/1", leases.acquireCalls, leases.releaseCalls)
	}
}

func TestRefreshServiceCoalescesDuplicateScopeRequests(t *testing.T) {
	leases := &scriptedLeases{}
	entered := make(chan struct{})
	release := make(chan struct{})
	var calls int32
	round := func(context.Context, RefreshScope) error {
		if atomic.AddInt32(&calls, 1) == 1 {
			close(entered)
		}
		<-release
		return nil
	}
	service := newTestRefresh(t, leases, time.Minute, round)

	first := make(chan error, 1)
	go func() { first <- service.Refresh(context.Background(), mkoScope) }()
	<-entered

	second := make(chan error, 1)
	go func() { second <- service.Refresh(context.Background(), mkoScope) }()
	select {
	case err := <-second:
		t.Fatalf("duplicate request returned before the running round finished: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	close(release)
	if err := <-first; err != nil {
		t.Fatalf("first refresh: %v", err)
	}
	if err := <-second; err != nil {
		t.Fatalf("coalesced refresh: %v", err)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("round calls = %d, want 1", got)
	}
	if leases.acquireCalls != 1 {
		t.Fatalf("acquire calls = %d, want 1", leases.acquireCalls)
	}
}

func TestRefreshServiceReturnsConflictWhenLeaseHeldElsewhere(t *testing.T) {
	leases := &scriptedLeases{held: true, current: store.Lease{Name: refreshLeaseName, Owner: "other-process", Generation: 7}}
	var calls int32
	service := newTestRefresh(t, leases, time.Minute, func(context.Context, RefreshScope) error {
		atomic.AddInt32(&calls, 1)
		return nil
	})

	err := service.Refresh(context.Background(), mkoScope)
	if !errors.Is(err, apperr.ErrRefreshConflict) {
		t.Fatalf("refresh error = %v, want ErrRefreshConflict", err)
	}
	if calls != 0 {
		t.Fatalf("round calls = %d, want 0", calls)
	}
	if service.InProgress(mkoScope) {
		t.Fatal("progress set for a lease owned elsewhere")
	}
}

func TestRefreshServiceRenewsLongRoundUnderOneOwner(t *testing.T) {
	leases := &scriptedLeases{}
	var calls int32
	round := func(context.Context, RefreshScope) error {
		atomic.AddInt32(&calls, 1)
		time.Sleep(200 * time.Millisecond)
		return nil
	}
	service := newTestRefresh(t, leases, 90*time.Millisecond, round)

	if err := service.Refresh(context.Background(), mkoScope); err != nil {
		t.Fatalf("refresh: %v", err)
	}
	if calls != 1 || leases.acquireCalls != 1 || leases.releaseCalls != 1 {
		t.Fatalf("calls/acquire/release = %d/%d/%d, want 1/1/1", calls, leases.acquireCalls, leases.releaseCalls)
	}
	if leases.renewCalls < 2 {
		t.Fatalf("renew calls = %d, want at least 2", leases.renewCalls)
	}
}

func TestRefreshServiceLeaseLossCancelsRound(t *testing.T) {
	leases := &scriptedLeases{}
	leases.renew = func(count int, _ store.Lease) (bool, error) {
		if count >= 1 {
			return false, nil
		}
		return true, nil
	}
	round := func(ctx context.Context, _ RefreshScope) error {
		<-ctx.Done()
		return ctx.Err()
	}
	service := newTestRefresh(t, leases, 60*time.Millisecond, round)

	started := time.Now()
	err := service.Refresh(context.Background(), mkoScope)
	if !errors.Is(err, apperr.ErrLeaseLost) {
		t.Fatalf("refresh error = %v, want ErrLeaseLost", err)
	}
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Fatalf("lease loss took %s to cancel the round", elapsed)
	}
	if service.InProgress(mkoScope) {
		t.Fatal("progress remained set after lease loss")
	}
}

func TestRefreshServicePreservesPrimaryErrorWhenReleaseFails(t *testing.T) {
	primary := errors.New("primary fetch failure")
	cleanup := errors.New("cleanup release failure")
	leases := &scriptedLeases{release: func(store.Lease) error { return cleanup }}
	service := newTestRefresh(t, leases, time.Minute, func(context.Context, RefreshScope) error { return primary })

	err := service.Refresh(context.Background(), mkoScope)
	if !errors.Is(err, primary) {
		t.Fatalf("refresh error = %v, want primary failure", err)
	}
	if !errors.Is(err, cleanup) {
		t.Fatalf("refresh error = %v, want joined cleanup failure", err)
	}
}

func TestRefreshServiceTreatsShutdownCancellationAsExpected(t *testing.T) {
	leases := &scriptedLeases{}
	entered := make(chan struct{})
	round := func(ctx context.Context, _ RefreshScope) error {
		close(entered)
		<-ctx.Done()
		return ctx.Err()
	}
	service := newTestRefresh(t, leases, time.Minute, round)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- service.Refresh(ctx, mkoScope) }()
	<-entered
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("shutdown refresh error = %v, want nil", err)
		}
	case <-time.After(time.Second):
		t.Fatal("refresh did not stop after shutdown")
	}
	if leases.releaseCalls != 1 {
		t.Fatalf("release calls = %d, want 1", leases.releaseCalls)
	}
	if service.InProgress(mkoScope) {
		t.Fatal("progress remained set after shutdown")
	}
}

func TestRefreshServiceClearsProgressAndReleasesLeaseWhenRoundPanics(t *testing.T) {
	leases := &scriptedLeases{}
	service := newTestRefresh(t, leases, time.Minute, func(context.Context, RefreshScope) error {
		panic("boom")
	})
	defer func() {
		if recover() == nil {
			t.Fatal("panic was not propagated")
		}
		if service.InProgress(mkoScope) {
			t.Fatal("progress remained set after panic")
		}
		if leases.releaseCalls != 1 {
			t.Fatalf("release calls = %d, want 1 after a panic", leases.releaseCalls)
		}
		if leases.held {
			t.Fatal("lease remained held after a panic")
		}
	}()
	_ = service.Refresh(context.Background(), mkoScope)
}

type leaseLossLogHandler struct {
	mu      sync.Mutex
	records []map[string]any
}

func (h *leaseLossLogHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *leaseLossLogHandler) Handle(_ context.Context, record slog.Record) error {
	entry := map[string]any{"message": record.Message}
	record.Attrs(func(attr slog.Attr) bool {
		entry[attr.Key] = attr.Value.Any()
		return true
	})
	h.mu.Lock()
	defer h.mu.Unlock()
	h.records = append(h.records, entry)
	return nil
}

func (h *leaseLossLogHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *leaseLossLogHandler) WithGroup(string) slog.Handler      { return h }

func TestRefreshServiceLogsStaleOwnerLeaseLoss(t *testing.T) {
	leases := &scriptedLeases{}
	leases.renew = func(count int, _ store.Lease) (bool, error) {
		return count == 0, nil
	}
	handler := &leaseLossLogHandler{}
	service := newTestRefreshWithHandler(t, leases, 60*time.Millisecond, func(ctx context.Context, _ RefreshScope) error {
		<-ctx.Done()
		return ctx.Err()
	}, handler)

	err := service.Refresh(context.Background(), mkoScope)
	if !errors.Is(err, apperr.ErrLeaseLost) {
		t.Fatalf("refresh error = %v, want ErrLeaseLost", err)
	}
	handler.mu.Lock()
	defer handler.mu.Unlock()
	for _, entry := range handler.records {
		if entry["message"] != "refresh round lost its lease" {
			continue
		}
		if entry["component"] != "poller" || entry["job_id"] == "" || entry["lease_generation"] == nil || entry["error_class"] != "lease_lost" {
			t.Fatalf("lease loss log = %+v, want stable secret-free ownership fields", entry)
		}
		text := fmt.Sprint(entry)
		for _, forbidden := range []string{"password", "token", "chat_id", "user_id"} {
			if strings.Contains(text, forbidden) {
				t.Fatalf("lease loss log leaks %q: %s", forbidden, text)
			}
		}
		return
	}
	t.Fatalf("lease loss entries = %+v, want one stale-owner warning", handler.records)
}

func TestRefreshServiceAllRegionProgressCoversQueue(t *testing.T) {
	leases := &scriptedLeases{}
	started := make(chan struct{})
	release := make(chan struct{})
	service := newTestRefresh(t, leases, time.Minute, func(ctx context.Context, scope RefreshScope) error {
		close(started)
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	done := make(chan error, 1)
	go func() { done <- service.Refresh(context.Background(), RefreshScope{}) }()
	<-started
	if !service.InProgress(mkoScope) {
		t.Fatal("queue refresh progress was not visible during an all-region refresh")
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatalf("all-region refresh: %v", err)
	}
}
