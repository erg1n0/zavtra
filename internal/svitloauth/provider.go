package svitloauth

import (
	"strings"
	"time"
)

// Provider reads and validates the configured deployment manifest on demand.
// An empty path is a disabled provider; a configured but invalid manifest
// fails closed with a safe typed error.
type Provider struct {
	path string
	now  func() time.Time
}

// NewProvider creates a provider for the configured manifest path using the
// system clock.
func NewProvider(path string) *Provider {
	return NewProviderWithClock(path, time.Now)
}

// NewProviderWithClock creates a provider with an injected clock for tests
// and deterministic lifecycle checks.
func NewProviderWithClock(path string, now func() time.Time) *Provider {
	if now == nil {
		now = time.Now
	}
	return &Provider{path: strings.TrimSpace(path), now: now}
}

// Configured reports whether a manifest path was configured. Presence does
// not imply a valid or active approval.
func (p *Provider) Configured() bool {
	return p != nil && p.path != ""
}

// Current returns a freshly validated snapshot. It returns (zero, false, nil)
// when no path is configured and a safe error when the configured manifest is
// absent, invalid, expired or untrusted.
func (p *Provider) Current() (Snapshot, bool, error) {
	if p == nil || p.path == "" {
		return Snapshot{}, false, nil
	}
	snapshot, err := LoadAt(p.path, p.now())
	if err != nil {
		return Snapshot{}, false, err
	}
	return snapshot.Clone(), true, nil
}
