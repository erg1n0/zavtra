package telegram

import (
	"context"
	"sync"
)

// memberOps serializes the state-changing operations of one member so no path
// commits while another same-member operation is between its final validation
// and commit. Members are independent: only one lock exists per user id, and
// it is removed once the last waiter releases it.
type memberOps struct {
	mu    sync.Mutex
	locks map[int64]*memberLock
}

type memberLock struct {
	held chan struct{}
	refs int
}

func newMemberOps() *memberOps {
	return &memberOps{locks: make(map[int64]*memberLock)}
}

// acquire blocks until the member's operation slot is free or ctx is done.
// The returned release function must be called exactly once.
func (o *memberOps) acquire(ctx context.Context, userID int64) (func(), error) {
	o.mu.Lock()
	lock := o.locks[userID]
	if lock == nil {
		lock = &memberLock{held: make(chan struct{}, 1)}
		o.locks[userID] = lock
	}
	lock.refs++
	o.mu.Unlock()

	drop := func() {
		o.mu.Lock()
		lock.refs--
		if lock.refs == 0 {
			delete(o.locks, userID)
		}
		o.mu.Unlock()
	}
	select {
	case lock.held <- struct{}{}:
		return func() {
			<-lock.held
			drop()
		}, nil
	case <-ctx.Done():
		drop()
		return nil, ctx.Err()
	}
}
