// Package clock provides the injectable time source used across the service.
package clock

import (
	"sync"
	"time"
)

// Clock reports the current instant. Production code depends on this
// interface so tests can control time deterministically.
type Clock interface {
	Now() time.Time
}

// SystemClock reports wall-clock time.
type SystemClock struct{}

// Now returns the current wall-clock instant.
func (SystemClock) Now() time.Time { return time.Now() }

// FakeClock is a deterministic clock for tests. Time moves only through Set
// and Advance; After returns a channel that fires when virtual time reaches
// its deadline.
type FakeClock struct {
	mu      sync.Mutex
	now     time.Time
	waiters []fakeWaiter
}

type fakeWaiter struct {
	deadline time.Time
	ch       chan time.Time
}

// NewFakeClock returns a FakeClock pinned to start.
func NewFakeClock(start time.Time) *FakeClock {
	return &FakeClock{now: start}
}

// Now reports the current virtual instant.
func (f *FakeClock) Now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.now
}

// Set moves virtual time to t, firing waiters whose deadline has passed.
func (f *FakeClock) Set(t time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.now = t
	f.fireDueLocked()
}

// Advance moves virtual time forward by d.
func (f *FakeClock) Advance(d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.now = f.now.Add(d)
	f.fireDueLocked()
}

// After returns a channel that receives the virtual time once it reaches
// Now()+d. A non-positive duration fires immediately.
func (f *FakeClock) After(d time.Duration) <-chan time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()

	ch := make(chan time.Time, 1)
	if d <= 0 {
		ch <- f.now
		return ch
	}
	f.waiters = append(f.waiters, fakeWaiter{deadline: f.now.Add(d), ch: ch})
	return ch
}

func (f *FakeClock) fireDueLocked() {
	remaining := f.waiters[:0]
	for _, w := range f.waiters {
		if !w.deadline.After(f.now) {
			w.ch <- f.now
			continue
		}
		remaining = append(remaining, w)
	}
	f.waiters = remaining
}
