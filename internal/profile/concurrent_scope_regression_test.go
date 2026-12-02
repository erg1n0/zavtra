package profile_test

import (
	"context"
	"errors"
	"testing"

	"energy-mk/internal/profile"
)

// TestNamedProfilesConcurrentCreateSameScopeRejectsLoser pins the unique-scope
// index after migration 011: two concurrent creates of different fixed slots
// onto the same member scope commit exactly one, and the loser is reported as
// the named conflict without leaving a row behind.
func TestNamedProfilesConcurrentCreateSameScopeRejectsLoser(t *testing.T) {
	ctx := context.Background()
	s, _ := newService(t, profile.Options{})
	home := configured(t, s, "1.1")

	target := profile.Scope{Region: "mykolaiv", Operator: "obl", Queue: "1.2"}
	type result struct {
		name profile.Name
		prof profile.Profile
		err  error
	}
	start := make(chan struct{})
	results := make(chan result, 2)
	for _, name := range []profile.Name{profile.Work, profile.Family} {
		go func(name profile.Name) {
			<-start
			created, err := s.CreateNamedProfile(ctx, 42, name, target)
			results <- result{name: name, prof: created, err: err}
		}(name)
	}
	close(start)
	first, second := <-results, <-results

	var winner result
	var loserErr error
	if first.err == nil {
		winner, loserErr = first, second.err
	} else {
		winner, loserErr = second, first.err
	}
	if winner.err != nil {
		t.Fatalf("no concurrent create committed: %v, %v", first.err, second.err)
	}
	var conflict *profile.ProfileScopeConflict
	if !errors.Is(loserErr, profile.ErrProfileScopeTaken) || !errors.As(loserErr, &conflict) || conflict.Name != winner.name {
		t.Fatalf("loser error = %v, want the named scope conflict for %s", loserErr, winner.name)
	}
	if winner.prof.Scope() != target {
		t.Fatalf("winner scope = %v, want %v", winner.prof.Scope(), target)
	}

	all, err := s.ActiveProfiles(ctx, 42)
	if err != nil {
		t.Fatalf("read committed profiles: %v", err)
	}
	if len(all) != 2 {
		t.Fatalf("active profiles = %d, want Home and one winner: %+v", len(all), all)
	}
	scopes := map[profile.Name]profile.Scope{}
	for _, p := range all {
		scopes[p.Name] = p.Scope()
	}
	if scopes[profile.Home] != home.Scope() || scopes[winner.name] != target {
		t.Fatalf("committed scopes = %v, want Home %v and %s %v", scopes, home.Scope(), winner.name, target)
	}
}
