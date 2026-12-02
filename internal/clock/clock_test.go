package clock_test

import (
	"testing"
	"time"

	"energy-mk/internal/clock"
)

var base = time.Date(2026, 11, 17, 13, 0, 0, 0, time.UTC)

func TestFakeClockReportsSetAndAdvancedTime(t *testing.T) {
	f := clock.NewFakeClock(base)

	if got := f.Now(); !got.Equal(base) {
		t.Fatalf("Now() = %v, want %v", got, base)
	}

	later := base.Add(90 * time.Minute)
	f.Set(later)
	if got := f.Now(); !got.Equal(later) {
		t.Fatalf("after Set, Now() = %v, want %v", got, later)
	}

	f.Advance(30 * time.Second)
	want := later.Add(30 * time.Second)
	if got := f.Now(); !got.Equal(want) {
		t.Fatalf("after Advance, Now() = %v, want %v", got, want)
	}
}

func TestFakeClockAfterWaitsForVirtualTime(t *testing.T) {
	f := clock.NewFakeClock(base)
	ch := f.After(5 * time.Minute)

	select {
	case <-ch:
		t.Fatal("After fired before virtual time advanced")
	default:
	}

	f.Advance(4 * time.Minute)
	select {
	case <-ch:
		t.Fatal("After fired before its deadline")
	default:
	}

	f.Advance(time.Minute)
	select {
	case <-ch:
	case <-time.After(time.Second):
		t.Fatal("After did not fire at its deadline")
	}
}

func TestFakeClockAfterNonPositiveIsImmediate(t *testing.T) {
	f := clock.NewFakeClock(base)
	select {
	case <-f.After(0):
	case <-time.After(time.Second):
		t.Fatal("After(0) did not fire immediately")
	}
}

func TestSystemClockReportsTime(t *testing.T) {
	before := time.Now()
	got := clock.SystemClock{}.Now()
	if got.Before(before.Add(-time.Second)) || got.After(time.Now().Add(time.Second)) {
		t.Fatalf("SystemClock.Now() = %v, outside expected window", got)
	}
}
