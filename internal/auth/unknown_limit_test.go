package auth

import (
	"fmt"
	"testing"
	"time"
)

func TestUnknownFailuresBoundedAndExpire(t *testing.T) {
	s := &Service{unknown: make(map[[32]byte]attemptState), lockoutThreshold: 3, lockoutDuration: 10 * time.Minute}
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := range 5000 {
		s.noteUnknownFailure(fmt.Sprintf("unknown-%d", i), now)
	}
	if len(s.unknown) > 1024 {
		t.Fatalf("unknown tracking exceeded 1024 entries: %d", len(s.unknown))
	}
	for range 2 {
		locked, _ := s.noteUnknownFailure("retry", now)
		if locked {
			t.Fatal("premature lockout")
		}
	}
	if locked, started := s.noteUnknownFailure("retry", now); !locked || !started {
		t.Fatal("missing threshold lockout")
	}
	if locked, _ := s.noteUnknownFailure("retry", now.Add(10*time.Minute)); locked {
		t.Fatal("lockout did not expire")
	}
	s.noteUnknownFailure("another", now.Add(21*time.Minute))
	if len(s.unknown) > 2 {
		t.Fatalf("expired tracking not pruned: %d", len(s.unknown))
	}
}
