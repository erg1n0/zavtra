package telegram

import (
	"context"
	"errors"
	"testing"
	"time"
)

// TestMemberOpsSerializesOneMemberAndReleasesOnError proves one member's
// operations never overlap, the guard is released by the returned function and
// by a cancelled wait, and a later operation can acquire the slot afterwards.
func TestMemberOpsSerializesOneMemberAndReleasesOnError(t *testing.T) {
	ops := newMemberOps()
	ctx := context.Background()

	release, err := ops.acquire(ctx, 11)
	if err != nil {
		t.Fatalf("first acquire: %v", err)
	}

	// A second operation of the same member waits until the first releases.
	second := make(chan struct{})
	go func() {
		unlock, err := ops.acquire(ctx, 11)
		if err != nil {
			t.Errorf("second acquire: %v", err)
			return
		}
		close(second)
		unlock()
	}()
	select {
	case <-second:
		t.Fatal("second same-member operation ran while the first held the guard")
	case <-time.After(50 * time.Millisecond):
	}

	// A cancelled wait returns its error and leaves the slot acquirable.
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := ops.acquire(cancelled, 11); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled acquire = %v, want context.Canceled", err)
	}

	release()
	select {
	case <-second:
	case <-time.After(5 * time.Second):
		t.Fatal("guard was not released to the waiting operation")
	}

	// No lock entry remains once every waiter dropped its reference.
	ops.mu.Lock()
	remaining := len(ops.locks)
	ops.mu.Unlock()
	if remaining != 0 {
		t.Fatalf("retained lock entries = %d, want none", remaining)
	}
}

// TestMemberOpsKeepsDisjointMembersIndependent proves one member's held guard
// never blocks another member.
func TestMemberOpsKeepsDisjointMembersIndependent(t *testing.T) {
	ops := newMemberOps()
	ctx := context.Background()
	release, err := ops.acquire(ctx, 21)
	if err != nil {
		t.Fatalf("member 21 acquire: %v", err)
	}
	defer release()

	done := make(chan struct{})
	go func() {
		unlock, err := ops.acquire(ctx, 22)
		if err != nil {
			t.Errorf("member 22 acquire: %v", err)
			return
		}
		unlock()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("disjoint member operation blocked behind another member's guard")
	}
}
