package telegram

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// dispatchLockProbe stands in for the shared process-local deletion lock. It
// can report whether it is currently held without blocking.
type dispatchLockProbe struct {
	mu sync.Mutex
}

func (l *dispatchLockProbe) Lock() { l.mu.Lock() }

func (l *dispatchLockProbe) Unlock() { l.mu.Unlock() }

func (l *dispatchLockProbe) held() bool {
	if l.mu.TryLock() {
		l.mu.Unlock()
		return false
	}
	return true
}

// dispatchInbox lets a test observe the drain's calls and swap the reloaded
// payload, so deletion ordering can be exercised deterministically.
type dispatchInbox struct {
	recordingInbox
	onPending      func()
	reload         func(updateID int64) (InboxEntry, bool)
	reloads        atomic.Int32
	onReloadHeld   func()
	unlockObserved chan struct{}
}

func (i *dispatchInbox) Pending(ctx context.Context, limit int) ([]InboxEntry, error) {
	if i.onPending != nil {
		i.onPending()
	}
	return i.recordingInbox.Pending(ctx, limit)
}

func (i *dispatchInbox) PendingEntry(ctx context.Context, updateID int64) (InboxEntry, bool, error) {
	i.reloads.Add(1)
	if i.onReloadHeld != nil {
		i.onReloadHeld()
	}
	if i.reload != nil {
		entry, found := i.reload(updateID)
		return entry, found, nil
	}
	return i.recordingInbox.PendingEntry(ctx, updateID)
}

// TestPollerHoldsDispatchLockAcrossReloadAndDispatch proves the drain reloads
// the pending row and runs the handler while the shared deletion lock is held,
// and releases it before returning.
func TestPollerHoldsDispatchLockAcrossReloadAndDispatch(t *testing.T) {
	lock := &dispatchLockProbe{}
	var reloadHeld, handlerHeld bool
	inbox := &dispatchInbox{recordingInbox: recordingInbox{
		entries: []InboxEntry{{UpdateID: 7, Payload: updatePayload(t, 7)}},
	}}
	inbox.onReloadHeld = func() { reloadHeld = lock.held() }
	handler := HandlerFunc(func(context.Context, Update) error {
		handlerHeld = lock.held()
		return nil
	})
	poller, err := NewPoller(PollerOptions{
		API: &API{}, Inbox: inbox, Handler: handler, DispatchLock: lock,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := poller.ProcessPending(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !reloadHeld || !handlerHeld {
		t.Fatalf("reload held=%v handler held=%v, want both under the dispatch lock", reloadHeld, handlerHeld)
	}
	if lock.held() {
		t.Fatal("dispatch lock still held after the drain returned")
	}
	if len(inbox.processed) != 1 || inbox.processed[0] != 7 {
		t.Fatalf("processed = %v, want the update acknowledged", inbox.processed)
	}
}

// TestDeletionFirstReloadsRedactedPayloadWithoutDispatch proves the drain
// waits for a deletion that holds the lock first, then reloads the redacted
// row and acknowledges it without invoking the handler on stale content.
func TestDeletionFirstReloadsRedactedPayloadWithoutDispatch(t *testing.T) {
	lock := &dispatchLockProbe{}
	lock.Lock()

	pendingSeen := make(chan struct{})
	var pendingOnce sync.Once
	inbox := &dispatchInbox{recordingInbox: recordingInbox{
		// The pre-lock snapshot still holds the identifying payload.
		entries: []InboxEntry{{UpdateID: 7, Payload: updatePayload(t, 7)}},
	}}
	inbox.onPending = func() {
		pendingOnce.Do(func() { close(pendingSeen) })
	}
	inbox.reload = func(int64) (InboxEntry, bool) {
		// Deletion committed while the drain waited: only the update id
		// survives.
		return InboxEntry{UpdateID: 7, Payload: []byte(`{"update_id":7}`)}, true
	}
	inbox.onReloadHeld = func() {
		if !lock.held() {
			t.Error("reload ran without the dispatch lock")
		}
	}
	called := false
	poller, err := NewPoller(PollerOptions{
		API:   &API{},
		Inbox: inbox,
		Handler: HandlerFunc(func(context.Context, Update) error {
			called = true
			return nil
		}),
		DispatchLock: lock,
	})
	if err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() { done <- poller.ProcessPending(context.Background()) }()
	<-pendingSeen
	if got := inbox.reloads.Load(); got != 0 {
		t.Fatalf("reload ran %d times while deletion held the lock", got)
	}
	lock.Unlock()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if called {
		t.Fatal("handler dispatched content that was redacted before the reload")
	}
	if len(inbox.processed) != 1 || inbox.processed[0] != 7 {
		t.Fatalf("processed = %v, want the redacted update acknowledged", inbox.processed)
	}
}

// TestDeletionWaitsForInflightHandler proves a deletion that starts after a
// dispatch has taken the lock cannot proceed until the handler returns, so it
// can never commit during a dispatch that already reloaded the payload.
func TestDeletionWaitsForInflightHandler(t *testing.T) {
	lock := &dispatchLockProbe{}
	handlerStarted := make(chan struct{})
	handlerRelease := make(chan struct{})
	inbox := &dispatchInbox{recordingInbox: recordingInbox{
		entries: []InboxEntry{{UpdateID: 7, Payload: updatePayload(t, 7)}},
	}}
	poller, err := NewPoller(PollerOptions{
		API:   &API{},
		Inbox: inbox,
		Handler: HandlerFunc(func(context.Context, Update) error {
			close(handlerStarted)
			<-handlerRelease
			return nil
		}),
		DispatchLock: lock,
	})
	if err != nil {
		t.Fatal(err)
	}

	dispatchDone := make(chan error, 1)
	go func() { dispatchDone <- poller.ProcessPending(context.Background()) }()
	<-handlerStarted

	var attempted atomic.Bool
	acquired := make(chan struct{})
	go func() {
		attempted.Store(true)
		lock.Lock()
		close(acquired)
	}()
	deadline := time.After(2 * time.Second)
	for !attempted.Load() {
		select {
		case <-deadline:
			t.Fatal("deletion never attempted the lock")
		default:
		}
	}
	select {
	case <-acquired:
		t.Fatal("deletion acquired the lock while the handler was still running")
	default:
	}

	close(handlerRelease)
	if err := <-dispatchDone; err != nil {
		t.Fatal(err)
	}
	select {
	case <-acquired:
	case <-time.After(2 * time.Second):
		t.Fatal("deletion did not proceed after the handler returned")
	}
	lock.Unlock()
}

// Ensure the probe satisfies sync.Locker.
var _ sync.Locker = (*dispatchLockProbe)(nil)
