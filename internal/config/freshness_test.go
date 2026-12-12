package config

import (
	"errors"
	"testing"
	"time"

	"energy-mk/internal/apperr"
)

func envLookup(env map[string]string) LookupFunc {
	return func(key string) (string, bool) {
		value, ok := env[key]
		return value, ok
	}
}

func TestLoadFreshnessDefaultsMatchTheBot(t *testing.T) {
	got, err := LoadFreshnessFrom(func(string) (string, bool) { return "", false })
	if err != nil {
		t.Fatalf("LoadFreshnessFrom: %v", err)
	}
	want := Freshness{FetchRecency: 15 * time.Minute, MaxPublicationAge: 24 * time.Hour}
	if got != want {
		t.Fatalf("Freshness = %+v, want the bot defaults %+v", got, want)
	}
}

func TestLoadFreshnessAppliesNonDefaultDeploymentOverrides(t *testing.T) {
	env := map[string]string{EnvFetchRecency: "7m30s", EnvMaxPublicationAge: "36h"}
	got, err := LoadFreshnessFrom(envLookup(env))
	if err != nil {
		t.Fatalf("LoadFreshnessFrom: %v", err)
	}
	want := Freshness{FetchRecency: 7*time.Minute + 30*time.Second, MaxPublicationAge: 36 * time.Hour}
	if got != want {
		t.Fatalf("Freshness = %+v, want the deployment overrides %+v", got, want)
	}
}

func TestLoadFreshnessRejectsMalformedValue(t *testing.T) {
	env := map[string]string{EnvFetchRecency: "soon"}
	got, err := LoadFreshnessFrom(envLookup(env))
	if err == nil {
		t.Fatal("malformed fetch recency accepted, want a validation error")
	}
	var invalid *apperr.ValidationError
	if !errors.As(err, &invalid) || invalid.Field != EnvFetchRecency {
		t.Fatalf("error = %v, want a ValidationError naming %s", err, EnvFetchRecency)
	}
	if got != (Freshness{}) {
		t.Fatalf("Freshness = %+v on error, want the zero value", got)
	}
}

func TestLoadFreshnessRejectsNonPositiveValue(t *testing.T) {
	env := map[string]string{EnvMaxPublicationAge: "0s"}
	if _, err := LoadFreshnessFrom(envLookup(env)); err == nil {
		t.Fatal("non-positive maximum publication age accepted, want a validation error")
	}
}
