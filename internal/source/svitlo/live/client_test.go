package live

import (
	"testing"

	"energy-mk/internal/source/svitlo"
	"energy-mk/internal/svitloauth"
)

func validLimits() svitloauth.Limits {
	return svitloauth.Limits{
		RegionalRequestsPerHour: 12,
		GlobalRequestsPerHour:   36,
		MinIntervalSeconds:      60,
		RegionalConcurrency:     1,
		GlobalConcurrency:       3,
		MaxResponseHeaderBytes:  svitloauth.MaxResponseHeaderBytes,
		MaxResponseHeaderFields: svitloauth.MaxResponseHeaderFields,
		BodyCapBytes:            svitloauth.MaxBodyCapBytes,
		DialTimeoutMS:           svitloauth.MaxDialTimeoutMS,
		TLSTimeoutMS:            svitloauth.MaxTLSTimeoutMS,
		HeadersTimeoutMS:        svitloauth.MaxHeadersTimeoutMS,
		BodyTimeoutMS:           svitloauth.MaxBodyTimeoutMS,
		TotalTimeoutMS:          svitloauth.MaxTotalTimeoutMS,
		MetadataRetentionDays:   30,
	}
}

func approvedProfile(t *testing.T, id string) svitlo.Profile {
	t.Helper()
	profile, ok := svitlo.ApprovedProfiles()[id]
	if !ok {
		t.Fatalf("approved profile %q not found", id)
	}
	return profile
}

func TestNewClientAcceptsApprovedProfiles(t *testing.T) {
	for id := range svitlo.ApprovedProfiles() {
		profile := approvedProfile(t, id)
		client, err := NewClient(profile, validLimits())
		if err != nil {
			t.Fatalf("NewClient(%s) error = %v", id, err)
		}
		if client == nil {
			t.Fatalf("NewClient(%s) returned nil client", id)
		}
	}
}

func TestNewClientRejectsTamperedProfileEndpoint(t *testing.T) {
	base := approvedProfile(t, "mykolaiv")
	tests := []struct {
		name     string
		endpoint string
	}{
		{"alternate origin", "https://evil.example/oblast/mykolaivska"},
		{"alternate path", "https://svitlo.day/oblast/odeska"},
		{"alternate port", "https://svitlo.day:443/oblast/mykolaivska"},
		{"userinfo", "https://user:pass@svitlo.day/oblast/mykolaivska"},
		{"query", "https://svitlo.day/oblast/mykolaivska?region=odesa"},
		{"fragment", "https://svitlo.day/oblast/mykolaivska#fragment"},
		{"plain http", "http://svitlo.day/oblast/mykolaivska"},
		{"relative", "/oblast/mykolaivska"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			profile := base
			profile.Endpoint = tc.endpoint
			if client, err := NewClient(profile, validLimits()); err == nil || client != nil {
				t.Fatalf("NewClient accepted tampered endpoint %q: client=%v err=%v", tc.endpoint, client, err)
			}
		})
	}
}

func TestNewClientRejectsUnknownOrMismatchedProfileIdentity(t *testing.T) {
	base := approvedProfile(t, "mykolaiv")
	unknown := base
	unknown.ID = "unknown"
	if _, err := NewClient(unknown, validLimits()); err == nil {
		t.Fatal("NewClient accepted unknown profile")
	}
	changedVersion := base
	changedVersion.Version = "other-version"
	if _, err := NewClient(changedVersion, validLimits()); err == nil {
		t.Fatal("NewClient accepted altered profile version")
	}
	changedBindings := base
	changedBindings.Bindings = append([]svitlo.QueueBinding(nil), base.Bindings...)
	changedBindings.Bindings[0].QueueKey = "9.9"
	if _, err := NewClient(changedBindings, validLimits()); err == nil {
		t.Fatal("NewClient accepted altered profile bindings")
	}
}

func TestNewClientRejectsOutOfRangeLimits(t *testing.T) {
	profile := approvedProfile(t, "mykolaiv")
	tests := []struct {
		name   string
		mutate func(*svitloauth.Limits)
	}{
		{"header bytes negative", func(l *svitloauth.Limits) { l.MaxResponseHeaderBytes = -1 }},
		{"header bytes over ceiling", func(l *svitloauth.Limits) { l.MaxResponseHeaderBytes = svitloauth.MaxResponseHeaderBytes + 1 }},
		{"header fields negative", func(l *svitloauth.Limits) { l.MaxResponseHeaderFields = -1 }},
		{"header fields over ceiling", func(l *svitloauth.Limits) { l.MaxResponseHeaderFields = svitloauth.MaxResponseHeaderFields + 1 }},
		{"body cap negative", func(l *svitloauth.Limits) { l.BodyCapBytes = -1 }},
		{"body cap over ceiling", func(l *svitloauth.Limits) { l.BodyCapBytes = svitloauth.MaxBodyCapBytes + 1 }},
		{"dial zero", func(l *svitloauth.Limits) { l.DialTimeoutMS = 0 }},
		{"dial over ceiling", func(l *svitloauth.Limits) { l.DialTimeoutMS = svitloauth.MaxDialTimeoutMS + 1 }},
		{"tls over ceiling", func(l *svitloauth.Limits) { l.TLSTimeoutMS = svitloauth.MaxTLSTimeoutMS + 1 }},
		{"headers over ceiling", func(l *svitloauth.Limits) { l.HeadersTimeoutMS = svitloauth.MaxHeadersTimeoutMS + 1 }},
		{"body timeout over ceiling", func(l *svitloauth.Limits) { l.BodyTimeoutMS = svitloauth.MaxBodyTimeoutMS + 1 }},
		{"total over ceiling", func(l *svitloauth.Limits) { l.TotalTimeoutMS = svitloauth.MaxTotalTimeoutMS + 1 }},
		{"interval below ceiling", func(l *svitloauth.Limits) { l.MinIntervalSeconds = 59 }},
		{"retention zero", func(l *svitloauth.Limits) { l.MetadataRetentionDays = 0 }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			limits := validLimits()
			tc.mutate(&limits)
			if client, err := NewClient(profile, limits); err == nil || client != nil {
				t.Fatalf("NewClient accepted invalid limits: client=%v err=%v", client, err)
			}
		})
	}
}
