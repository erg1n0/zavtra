package svitloauth_test

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/source/svitlo"
	"energy-mk/internal/svitloauth"
	"energy-mk/internal/svitloauth/testutil"
)

var testNow = time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)

func writeManifest(t *testing.T, body []byte, mode os.FileMode) string {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "manifest.json")
	if err := os.WriteFile(path, body, mode); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
	return path
}

func manifestBytes(t *testing.T, grant svitloauth.Grant) []byte {
	t.Helper()
	body, err := testutil.DeploymentManifestBytes(grant)
	if err != nil {
		t.Fatal(err)
	}
	return body
}

func manifestMap(t *testing.T, body []byte) map[string]any {
	t.Helper()
	var out map[string]any
	if err := json.Unmarshal(body, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func mustJSON(t *testing.T, value any) []byte {
	t.Helper()
	body, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return body
}

func assertSafeError(t *testing.T, err error, forbidden ...string) {
	t.Helper()
	if err == nil {
		t.Fatal("expected an error")
	}
	var validation *apperr.ValidationError
	if !errors.As(err, &validation) {
		t.Fatalf("error %v is not a typed validation error", err)
	}
	message := err.Error()
	for _, secret := range forbidden {
		if secret != "" && strings.Contains(message, secret) {
			t.Fatalf("error message leaked %q: %s", secret, message)
		}
	}
}

func TestAbsentManifestKeepsFallbackOff(t *testing.T) {
	for _, path := range []string{"", "   "} {
		snapshot, err := svitloauth.LoadAt(path, testNow)
		if err != nil {
			t.Fatalf("LoadAt(%q) error = %v", path, err)
		}
		if snapshot.Digest != "" || len(snapshot.Grant.Scopes) != 0 || snapshot.Grant.Limits != (svitloauth.Limits{}) {
			t.Fatalf("LoadAt(%q) returned an active snapshot", path)
		}
		provider := svitloauth.NewProvider(path)
		if provider.Configured() {
			t.Fatalf("provider for %q is configured", path)
		}
		if _, active, err := provider.Current(); err != nil || active {
			t.Fatalf("provider Current() = active %v err %v, want off", active, err)
		}
	}
}

func TestLoadValidManifest(t *testing.T) {
	grant := testutil.ValidGrant(testNow)
	path := writeManifest(t, manifestBytes(t, grant), 0400)

	snapshot, err := svitloauth.LoadAt(path, testNow)
	if err != nil {
		t.Fatalf("LoadAt error = %v", err)
	}
	if len(snapshot.Digest) != 64 || strings.ToLower(snapshot.Digest) != snapshot.Digest {
		t.Fatalf("digest = %q, want 64 lowercase hex", snapshot.Digest)
	}
	if !snapshot.LoadedAt.Equal(testNow) || snapshot.LoadedAt.Location() != time.UTC {
		t.Fatalf("LoadedAt = %v, want UTC %v", snapshot.LoadedAt, testNow)
	}
	if snapshot.Grant.GrantID != grant.GrantID || snapshot.Grant.Issuer != grant.Issuer {
		t.Fatalf("grant identity = %+v", snapshot.Grant)
	}
	if snapshot.Grant.Limits != grant.Limits {
		t.Fatalf("limits = %+v, want %+v", snapshot.Grant.Limits, grant.Limits)
	}
	if len(snapshot.Grant.Scopes) != 4 {
		t.Fatalf("scopes = %d, want 4", len(snapshot.Grant.Scopes))
	}
	profiles := svitlo.ApprovedProfiles()
	for _, scope := range snapshot.Grant.Scopes {
		profile, ok := profiles[scope.ID]
		if !ok {
			t.Fatalf("unexpected scope %q", scope.ID)
		}
		if scope.ProfileID != scope.ID || scope.ProfileDigest != profile.Digest || scope.ProfileVersion != profile.Version {
			t.Fatalf("scope profile = %+v, want profile %+v", scope, profile)
		}
		if scope.Region != profile.Region || scope.Operator != profile.Operator || scope.Endpoint != profile.Endpoint || scope.RegionLabel != profile.RegionLabel {
			t.Fatalf("scope derived fields = %+v", scope)
		}
		if len(scope.QueueBindings) != len(profile.Bindings) {
			t.Fatalf("scope %s bindings = %d, want %d", scope.ID, len(scope.QueueBindings), len(profile.Bindings))
		}
	}
}

func TestLoadValidManifestTrailingWhitespaceAccepted(t *testing.T) {
	body := append(manifestBytes(t, testutil.ValidGrant(testNow)), '\n', ' ')
	path := writeManifest(t, body, 0400)
	if _, err := svitloauth.LoadAt(path, testNow); err != nil {
		t.Fatalf("LoadAt with trailing whitespace error = %v", err)
	}
}

func TestStrictMalformedJSONRejectedSafely(t *testing.T) {
	valid := manifestBytes(t, testutil.ValidGrant(testNow))
	secret := "SYNTHETIC_SECRET_VALUE_9f3a"
	unknown := manifestMap(t, valid)
	unknown["unknown_field"] = secret
	unknown["terms_ref_secret_url"] = "https://internal.invalid/secret"

	duplicateTop := strings.Replace(string(valid), `{"version":1,`, `{"version":1,"version":1,`, 1)
	duplicateLimit := strings.Replace(string(valid), `"regional_requests_per_hour":12`, `"regional_requests_per_hour":12,"regional_requests_per_hour":12`, 1)
	if duplicateTop == string(valid) || duplicateLimit == string(valid) {
		t.Fatalf("failed to construct duplicate key payload")
	}

	for _, tc := range []struct {
		name string
		body []byte
	}{
		{"malformed", []byte(`{"version":1,`)},
		{"unknown field", mustJSON(t, unknown)},
		{"duplicate top key", []byte(duplicateTop)},
		{"duplicate nested key", []byte(duplicateLimit)},
		{"trailing data", append(append([]byte{}, valid...), []byte(`{"version":1}`)...)},
		{"wrong type", []byte(strings.Replace(string(valid), `"version":1`, `"version":"1"`, 1))},
		{"fractional number", []byte(strings.Replace(string(valid), `"regional_requests_per_hour":12`, `"regional_requests_per_hour":1.5`, 1))},
		{"nonfinite overflow", []byte(strings.Replace(string(valid), `"global_requests_per_hour":36`, `"global_requests_per_hour":1e999`, 1))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := writeManifest(t, tc.body, 0400)
			_, err := svitloauth.LoadAt(path, testNow)
			assertSafeError(t, err, secret, "internal.invalid", "regional_requests_per_hour", "version")
			if !errors.Is(err, svitloauth.ErrInvalidManifest) {
				t.Fatalf("error = %v, want ErrInvalidManifest", err)
			}
		})
	}
}

func replaceOne(t *testing.T, body []byte, old, replacement string) []byte {
	t.Helper()
	updated := strings.Replace(string(body), old, replacement, 1)
	if updated == string(body) {
		t.Fatalf("fixture did not contain %q", old)
	}
	return []byte(updated)
}

func TestCaseVariantAndNestedDuplicateKeysRejected(t *testing.T) {
	valid := manifestBytes(t, testutil.ValidGrant(testNow))
	tests := []struct {
		name string
		body []byte
	}{
		{
			name: "attestation case-variant cannot override false",
			body: replaceOne(t, valid,
				`"unattributed_telegram_use":true`,
				`"unattributed_telegram_use":false,"UNATTRIBUTED_TELEGRAM_USE":true`),
		},
		{
			name: "attestation case variant alone",
			body: replaceOne(t, valid, `"verified_evidence":true`, `"VERIFIED_EVIDENCE":true`),
		},
		{
			name: "attestation exact duplicate",
			body: replaceOne(t, valid, `"verified_evidence":true`, `"verified_evidence":true,"verified_evidence":false`),
		},
		{
			name: "scope case variant",
			body: replaceOne(t, valid, `"profile_id":"mykolaiv"`, `"PROFILE_ID":"mykolaiv"`),
		},
		{
			name: "scope duplicate",
			body: replaceOne(t, valid, `"id":"mykolaiv"`, `"id":"mykolaiv","id":"mykolaiv"`),
		},
		{
			name: "binding case variant",
			body: replaceOne(t, valid, `"external_id":"1.1"`, `"EXTERNAL_ID":"1.1"`),
		},
		{
			name: "binding duplicate",
			body: replaceOne(t, valid, `"queue_key":"1.1"`, `"queue_key":"1.1","queue_key":"1.1"`),
		},
		{
			name: "limits case variant",
			body: replaceOne(t, valid, `"dial_timeout_ms":3000`, `"DIAL_TIMEOUT_MS":3000`),
		},
		{
			name: "limits duplicate",
			body: replaceOne(t, valid, `"max_response_header_bytes":32768`, `"max_response_header_bytes":32768,"max_response_header_bytes":32768`),
		},
		{
			name: "root case variant",
			body: replaceOne(t, valid, `"version":1`, `"VERSION":1`),
		},
		{
			name: "root exact duplicate",
			body: replaceOne(t, valid, `"version":1`, `"version":1,"version":1`),
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			path := writeManifest(t, tc.body, 0400)
			snapshot, err := svitloauth.LoadAt(path, testNow)
			assertSafeError(t, err)
			if !errors.Is(err, svitloauth.ErrInvalidManifest) {
				t.Fatalf("error = %v, want ErrInvalidManifest", err)
			}
			if snapshot.Digest != "" || len(snapshot.Grant.Scopes) != 0 {
				t.Fatalf("rejected manifest produced an active snapshot: %+v", snapshot)
			}
			provider := svitloauth.NewProviderWithClock(path, func() time.Time { return testNow })
			if current, active, err := provider.Current(); err == nil || active || current.Digest != "" {
				t.Fatalf("provider Current = active %v err %v snapshot %+v, want fail closed", active, err, current)
			}
		})
	}
}

func TestMissingRequiredFieldsRejected(t *testing.T) {
	valid := manifestBytes(t, testutil.ValidGrant(testNow))
	rootKeys := []string{
		"version", "grant_id", "issuer", "issued_at", "not_before", "expires_at",
		"scopes", "evidence_digests", "terms_ref", "limits", "attestations",
	}
	for _, key := range rootKeys {
		t.Run("root "+key, func(t *testing.T) {
			body := manifestMap(t, valid)
			delete(body, key)
			path := writeManifest(t, mustJSON(t, body), 0400)
			_, err := svitloauth.LoadAt(path, testNow)
			assertSafeError(t, err)
		})
	}
	limitKeys := []string{
		"regional_requests_per_hour", "global_requests_per_hour", "min_interval_seconds",
		"regional_concurrency", "global_concurrency", "max_response_header_bytes",
		"max_response_header_fields", "metadata_retention_days", "body_cap_bytes",
		"dial_timeout_ms", "tls_timeout_ms", "headers_timeout_ms", "body_timeout_ms", "total_timeout_ms",
	}
	for _, key := range limitKeys {
		t.Run("limit "+key, func(t *testing.T) {
			body := manifestMap(t, valid)
			delete(body["limits"].(map[string]any), key)
			path := writeManifest(t, mustJSON(t, body), 0400)
			_, err := svitloauth.LoadAt(path, testNow)
			assertSafeError(t, err)
			if !errors.Is(err, svitloauth.ErrManifestLimits) {
				t.Fatalf("error = %v, want ErrManifestLimits", err)
			}
		})
	}
	for _, key := range []string{"automated_access", "retention", "unattributed_telegram_use", "verified_evidence", "terms_acceptance"} {
		t.Run("attestation "+key, func(t *testing.T) {
			body := manifestMap(t, valid)
			delete(body["attestations"].(map[string]any), key)
			path := writeManifest(t, mustJSON(t, body), 0400)
			_, err := svitloauth.LoadAt(path, testNow)
			assertSafeError(t, err)
			if !errors.Is(err, svitloauth.ErrManifestAttestations) {
				t.Fatalf("error = %v, want ErrManifestAttestations", err)
			}
		})
	}
}

func TestManifestLifetimeAndClock(t *testing.T) {
	base := testutil.ValidGrant(testNow)
	t.Run("before not before", func(t *testing.T) {
		grant := testutil.ValidGrant(testNow)
		grant.IssuedAt = testNow.Add(time.Hour)
		grant.NotBefore = testNow.Add(time.Hour)
		grant.ExpiresAt = testNow.Add(49 * time.Hour)
		path := writeManifest(t, manifestBytes(t, grant), 0400)
		_, err := svitloauth.LoadAt(path, testNow)
		assertSafeError(t, err)
		if !errors.Is(err, svitloauth.ErrNotYetValidManifest) {
			t.Fatalf("error = %v, want ErrNotYetValidManifest", err)
		}
	})
	t.Run("expiry exact no grace", func(t *testing.T) {
		grant := testutil.ValidGrant(testNow)
		path := writeManifest(t, manifestBytes(t, grant), 0400)
		_, err := svitloauth.LoadAt(path, grant.ExpiresAt)
		assertSafeError(t, err)
		if !errors.Is(err, svitloauth.ErrExpiredManifest) {
			t.Fatalf("error = %v, want ErrExpiredManifest", err)
		}
		if _, err := svitloauth.LoadAt(path, grant.ExpiresAt.Add(-time.Nanosecond)); err != nil {
			t.Fatalf("just before expiry error = %v", err)
		}
	})
	t.Run("lifetime capped at ninety days", func(t *testing.T) {
		valid := testutil.ValidGrant(testNow)
		valid.IssuedAt = testNow.Add(-time.Hour)
		valid.NotBefore = valid.IssuedAt
		valid.ExpiresAt = valid.IssuedAt.Add(90 * 24 * time.Hour)
		path := writeManifest(t, manifestBytes(t, valid), 0400)
		if _, err := svitloauth.LoadAt(path, testNow); err != nil {
			t.Fatalf("exact 90 day grant error = %v", err)
		}
		valid.ExpiresAt = valid.IssuedAt.Add(90*24*time.Hour + time.Nanosecond)
		path = writeManifest(t, manifestBytes(t, valid), 0400)
		_, err := svitloauth.LoadAt(path, testNow)
		assertSafeError(t, err)
		if !errors.Is(err, svitloauth.ErrInvalidManifest) {
			t.Fatalf("error = %v, want ErrInvalidManifest", err)
		}
	})
	t.Run("inconsistent times", func(t *testing.T) {
		for _, mutate := range map[string]func(*svitloauth.Grant){
			"issued after not before": func(g *svitloauth.Grant) { g.NotBefore = g.IssuedAt.Add(-time.Second) },
			"expires before not before": func(g *svitloauth.Grant) {
				g.ExpiresAt = g.NotBefore.Add(-time.Second)
			},
			"zero issued":  func(g *svitloauth.Grant) { g.IssuedAt = time.Time{} },
			"zero expires": func(g *svitloauth.Grant) { g.ExpiresAt = time.Time{} },
		} {
			grant := base
			mutate(&grant)
			path := writeManifest(t, manifestBytes(t, grant), 0400)
			_, err := svitloauth.LoadAt(path, testNow)
			assertSafeError(t, err)
		}
	})
}

func TestLimitsNarrowingOnly(t *testing.T) {
	tests := []struct {
		name   string
		valid  bool
		mutate func(*svitloauth.Limits)
	}{
		{"regional zero", true, func(l *svitloauth.Limits) { l.RegionalRequestsPerHour = 0 }},
		{"regional negative", false, func(l *svitloauth.Limits) { l.RegionalRequestsPerHour = -1 }},
		{"regional over ceiling", false, func(l *svitloauth.Limits) { l.RegionalRequestsPerHour = 13 }},
		{"global zero", true, func(l *svitloauth.Limits) { l.GlobalRequestsPerHour = 0 }},
		{"global negative", false, func(l *svitloauth.Limits) { l.GlobalRequestsPerHour = -1 }},
		{"global over ceiling", false, func(l *svitloauth.Limits) { l.GlobalRequestsPerHour = 37 }},
		{"interval minimum", true, func(l *svitloauth.Limits) { l.MinIntervalSeconds = 60 }},
		{"interval maximum", true, func(l *svitloauth.Limits) { l.MinIntervalSeconds = 3600 }},
		{"interval too short", false, func(l *svitloauth.Limits) { l.MinIntervalSeconds = 59 }},
		{"interval too long", false, func(l *svitloauth.Limits) { l.MinIntervalSeconds = 3601 }},
		{"regional concurrency zero", true, func(l *svitloauth.Limits) { l.RegionalConcurrency = 0 }},
		{"regional concurrency negative", false, func(l *svitloauth.Limits) { l.RegionalConcurrency = -1 }},
		{"regional concurrency over", false, func(l *svitloauth.Limits) { l.RegionalConcurrency = 2 }},
		{"global concurrency zero", true, func(l *svitloauth.Limits) { l.GlobalConcurrency = 0 }},
		{"global concurrency negative", false, func(l *svitloauth.Limits) { l.GlobalConcurrency = -1 }},
		{"global concurrency over", false, func(l *svitloauth.Limits) { l.GlobalConcurrency = 4 }},
		{"header bytes zero", true, func(l *svitloauth.Limits) { l.MaxResponseHeaderBytes = 0 }},
		{"header bytes negative", false, func(l *svitloauth.Limits) { l.MaxResponseHeaderBytes = -1 }},
		{"header bytes over", false, func(l *svitloauth.Limits) { l.MaxResponseHeaderBytes = 32769 }},
		{"header fields zero", true, func(l *svitloauth.Limits) { l.MaxResponseHeaderFields = 0 }},
		{"header fields negative", false, func(l *svitloauth.Limits) { l.MaxResponseHeaderFields = -1 }},
		{"header fields over", false, func(l *svitloauth.Limits) { l.MaxResponseHeaderFields = 65 }},
		{"body cap zero", true, func(l *svitloauth.Limits) { l.BodyCapBytes = 0 }},
		{"body cap negative", false, func(l *svitloauth.Limits) { l.BodyCapBytes = -1 }},
		{"body cap over", false, func(l *svitloauth.Limits) { l.BodyCapBytes = 2*1024*1024 + 1 }},
		{"dial minimum", true, func(l *svitloauth.Limits) { l.DialTimeoutMS = 1 }},
		{"dial zero", false, func(l *svitloauth.Limits) { l.DialTimeoutMS = 0 }},
		{"dial negative", false, func(l *svitloauth.Limits) { l.DialTimeoutMS = -5 }},
		{"dial over", false, func(l *svitloauth.Limits) { l.DialTimeoutMS = 3001 }},
		{"tls minimum", true, func(l *svitloauth.Limits) { l.TLSTimeoutMS = 1 }},
		{"tls zero", false, func(l *svitloauth.Limits) { l.TLSTimeoutMS = 0 }},
		{"tls over", false, func(l *svitloauth.Limits) { l.TLSTimeoutMS = 3001 }},
		{"headers minimum", true, func(l *svitloauth.Limits) { l.HeadersTimeoutMS = 1 }},
		{"headers zero", false, func(l *svitloauth.Limits) { l.HeadersTimeoutMS = 0 }},
		{"headers over", false, func(l *svitloauth.Limits) { l.HeadersTimeoutMS = 4001 }},
		{"body timeout minimum", true, func(l *svitloauth.Limits) { l.BodyTimeoutMS = 1 }},
		{"body timeout zero", false, func(l *svitloauth.Limits) { l.BodyTimeoutMS = 0 }},
		{"body timeout over", false, func(l *svitloauth.Limits) { l.BodyTimeoutMS = 5001 }},
		{"total timeout minimum", true, func(l *svitloauth.Limits) { l.TotalTimeoutMS = 1 }},
		{"total timeout zero", false, func(l *svitloauth.Limits) { l.TotalTimeoutMS = 0 }},
		{"total timeout over", false, func(l *svitloauth.Limits) { l.TotalTimeoutMS = 10001 }},
		{"retention minimum", true, func(l *svitloauth.Limits) { l.MetadataRetentionDays = 1 }},
		{"retention zero", false, func(l *svitloauth.Limits) { l.MetadataRetentionDays = 0 }},
		{"retention over", false, func(l *svitloauth.Limits) { l.MetadataRetentionDays = 31 }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			grant := testutil.ValidGrant(testNow)
			tc.mutate(&grant.Limits)
			path := writeManifest(t, manifestBytes(t, grant), 0400)
			_, err := svitloauth.LoadAt(path, testNow)
			if tc.valid {
				if err != nil {
					t.Fatalf("LoadAt error = %v, want valid", err)
				}
				return
			}
			assertSafeError(t, err)
			if !errors.Is(err, svitloauth.ErrManifestLimits) {
				t.Fatalf("error = %v, want ErrManifestLimits", err)
			}
		})
	}
}

func TestAttestationsMustAllBeTrue(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*svitloauth.Attestations)
	}{
		{"automated access", func(a *svitloauth.Attestations) { a.AutomatedAccess = false }},
		{"retention", func(a *svitloauth.Attestations) { a.Retention = false }},
		{"unattributed use", func(a *svitloauth.Attestations) { a.UnattributedTelegramUse = false }},
		{"verified evidence", func(a *svitloauth.Attestations) { a.VerifiedEvidence = false }},
		{"terms acceptance", func(a *svitloauth.Attestations) { a.TermsAcceptance = false }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			grant := testutil.ValidGrant(testNow)
			tc.mutate(&grant.Attestations)
			path := writeManifest(t, manifestBytes(t, grant), 0400)
			_, err := svitloauth.LoadAt(path, testNow)
			assertSafeError(t, err)
			if !errors.Is(err, svitloauth.ErrManifestAttestations) {
				t.Fatalf("error = %v, want ErrManifestAttestations", err)
			}
		})
	}
}

func TestScopesAndProfilesExactAllowlist(t *testing.T) {
	t.Run("unapproved scope", func(t *testing.T) {
		body := manifestMap(t, manifestBytes(t, testutil.ValidGrant(testNow)))
		scopes := body["scopes"].([]any)
		scope := manifestMap(t, mustJSON(t, scopes[0]))
		scope["id"] = "kyiv"
		scope["profile_id"] = "kyiv"
		body["scopes"] = append(scopes, scope)
		path := writeManifest(t, mustJSON(t, body), 0400)
		_, err := svitloauth.LoadAt(path, testNow)
		assertSafeError(t, err)
		if !errors.Is(err, svitloauth.ErrManifestScope) {
			t.Fatalf("error = %v, want ErrManifestScope", err)
		}
	})
	t.Run("duplicate scope", func(t *testing.T) {
		grant := testutil.ValidGrant(testNow)
		grant.Scopes = append(grant.Scopes, grant.Scopes[0])
		path := writeManifest(t, manifestBytes(t, grant), 0400)
		_, err := svitloauth.LoadAt(path, testNow)
		assertSafeError(t, err)
		if !errors.Is(err, svitloauth.ErrManifestScope) {
			t.Fatalf("error = %v, want ErrManifestScope", err)
		}
	})
	t.Run("empty scopes", func(t *testing.T) {
		grant := testutil.ValidGrant(testNow)
		grant.Scopes = nil
		path := writeManifest(t, manifestBytes(t, grant), 0400)
		_, err := svitloauth.LoadAt(path, testNow)
		assertSafeError(t, err)
	})
	t.Run("wrong profile digest", func(t *testing.T) {
		grant := testutil.ValidGrant(testNow)
		grant.Scopes[0].ProfileDigest = strings.Repeat("0", 64)
		path := writeManifest(t, manifestBytes(t, grant), 0400)
		_, err := svitloauth.LoadAt(path, testNow)
		assertSafeError(t, err)
		if !errors.Is(err, svitloauth.ErrManifestProfile) {
			t.Fatalf("error = %v, want ErrManifestProfile", err)
		}
	})
	t.Run("profile id mismatch", func(t *testing.T) {
		grant := testutil.ValidGrant(testNow)
		grant.Scopes[0].ProfileID = "odesa"
		path := writeManifest(t, manifestBytes(t, grant), 0400)
		_, err := svitloauth.LoadAt(path, testNow)
		assertSafeError(t, err)
	})
	t.Run("queue bindings extra", func(t *testing.T) {
		grant := testutil.ValidGrant(testNow)
		grant.Scopes[0].QueueBindings = append(grant.Scopes[0].QueueBindings, svitloauth.QueueBinding{ExternalID: "99.1", QueueKey: "99.1"})
		path := writeManifest(t, manifestBytes(t, grant), 0400)
		_, err := svitloauth.LoadAt(path, testNow)
		assertSafeError(t, err)
		if !errors.Is(err, svitloauth.ErrManifestScope) {
			t.Fatalf("error = %v, want ErrManifestScope", err)
		}
	})
	t.Run("queue bindings missing", func(t *testing.T) {
		grant := testutil.ValidGrant(testNow)
		grant.Scopes[0].QueueBindings = grant.Scopes[0].QueueBindings[:len(grant.Scopes[0].QueueBindings)-1]
		path := writeManifest(t, manifestBytes(t, grant), 0400)
		_, err := svitloauth.LoadAt(path, testNow)
		assertSafeError(t, err)
	})
	t.Run("queue binding swapped", func(t *testing.T) {
		grant := testutil.ValidGrant(testNow)
		grant.Scopes[0].QueueBindings[0].QueueKey = "6.2"
		path := writeManifest(t, manifestBytes(t, grant), 0400)
		_, err := svitloauth.LoadAt(path, testNow)
		assertSafeError(t, err)
	})
	t.Run("rank field rejected", func(t *testing.T) {
		body := manifestMap(t, manifestBytes(t, testutil.ValidGrant(testNow)))
		scopes := body["scopes"].([]any)
		scope := manifestMap(t, mustJSON(t, scopes[0]))
		scope["rank"] = 1
		scopes[0] = scope
		path := writeManifest(t, mustJSON(t, body), 0400)
		_, err := svitloauth.LoadAt(path, testNow)
		assertSafeError(t, err)
		if !errors.Is(err, svitloauth.ErrInvalidManifest) {
			t.Fatalf("error = %v, want ErrInvalidManifest", err)
		}
	})
	t.Run("wrong derived operator in validate", func(t *testing.T) {
		grant := testutil.ValidGrant(testNow)
		grant.Scopes[0].Operator = "tsek"
		err := svitloauth.ValidateAt(&grant, testNow)
		assertSafeError(t, err)
	})
	t.Run("valid subset", func(t *testing.T) {
		grant := testutil.GrantForScopes(testNow, "dnipro-cek", "odesa")
		path := writeManifest(t, manifestBytes(t, grant), 0400)
		snapshot, err := svitloauth.LoadAt(path, testNow)
		if err != nil {
			t.Fatalf("LoadAt subset error = %v", err)
		}
		if len(snapshot.Grant.Scopes) != 2 {
			t.Fatalf("scopes = %d, want 2", len(snapshot.Grant.Scopes))
		}
	})
}

func TestEvidenceDigests(t *testing.T) {
	for _, tc := range []struct {
		name string
		body func() []byte
	}{
		{"empty", func() []byte {
			grant := testutil.ValidGrant(testNow)
			grant.EvidenceDigests = []string{}
			return manifestBytes(t, grant)
		}},
		{"short", func() []byte {
			grant := testutil.ValidGrant(testNow)
			grant.EvidenceDigests = []string{"abc"}
			return manifestBytes(t, grant)
		}},
		{"uppercase", func() []byte {
			grant := testutil.ValidGrant(testNow)
			grant.EvidenceDigests = []string{strings.ToUpper(strings.Repeat("a", 64))}
			return manifestBytes(t, grant)
		}},
		{"non hex", func() []byte {
			grant := testutil.ValidGrant(testNow)
			grant.EvidenceDigests = []string{strings.Repeat("g", 64)}
			return manifestBytes(t, grant)
		}},
		{"duplicate", func() []byte {
			grant := testutil.ValidGrant(testNow)
			grant.EvidenceDigests = []string{strings.Repeat("a", 64), strings.Repeat("a", 64)}
			return manifestBytes(t, grant)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := writeManifest(t, tc.body(), 0400)
			_, err := svitloauth.LoadAt(path, testNow)
			assertSafeError(t, err)
			if !errors.Is(err, svitloauth.ErrManifestEvidence) {
				t.Fatalf("error = %v, want ErrManifestEvidence", err)
			}
		})
	}
}

func TestManifestIdentifierBounds(t *testing.T) {
	for name, mutate := range map[string]func(*svitloauth.Grant){
		"blank grant id":   func(g *svitloauth.Grant) { g.GrantID = " " },
		"long grant id":    func(g *svitloauth.Grant) { g.GrantID = strings.Repeat("a", 129) },
		"control grant id": func(g *svitloauth.Grant) { g.GrantID = "bad\nid" },
		"blank issuer":     func(g *svitloauth.Grant) { g.Issuer = "" },
		"long issuer":      func(g *svitloauth.Grant) { g.Issuer = strings.Repeat("a", 257) },
		"blank terms ref":  func(g *svitloauth.Grant) { g.TermsRef = "" },
		"long terms ref":   func(g *svitloauth.Grant) { g.TermsRef = strings.Repeat("a", 257) },
		"wrong version":    func(g *svitloauth.Grant) { g.Version = 2 },
	} {
		t.Run(name, func(t *testing.T) {
			grant := testutil.ValidGrant(testNow)
			mutate(&grant)
			path := writeManifest(t, manifestBytes(t, grant), 0400)
			_, err := svitloauth.LoadAt(path, testNow)
			assertSafeError(t, err)
		})
	}
}

func TestManifestOversizedRejectedSafely(t *testing.T) {
	body := append(manifestBytes(t, testutil.ValidGrant(testNow)), []byte(strings.Repeat(" ", svitloauth.MaxManifestBytes))...)
	path := writeManifest(t, body, 0400)
	_, err := svitloauth.LoadAt(path, testNow)
	assertSafeError(t, err)
	if !errors.Is(err, svitloauth.ErrManifestTooLarge) {
		t.Fatalf("error = %v, want ErrManifestTooLarge", err)
	}
}

func TestFileTrustRejections(t *testing.T) {
	valid := manifestBytes(t, testutil.ValidGrant(testNow))
	dir := t.TempDir()
	target := filepath.Join(dir, "target.json")
	if err := os.WriteFile(target, valid, 0400); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(target, 0400); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "link.json")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	_, err := svitloauth.LoadAt(link, testNow)
	assertSafeError(t, err)
	if !errors.Is(err, svitloauth.ErrUnsafeManifestFile) {
		t.Fatalf("symlink error = %v, want ErrUnsafeManifestFile", err)
	}

	_, err = svitloauth.LoadAt(dir, testNow)
	assertSafeError(t, err)
	if !errors.Is(err, svitloauth.ErrUnsafeManifestFile) {
		t.Fatalf("directory error = %v, want ErrUnsafeManifestFile", err)
	}

	fifo := filepath.Join(dir, "fifo.json")
	if err := syscall.Mkfifo(fifo, 0600); err == nil {
		_, err = svitloauth.LoadAt(fifo, testNow)
		assertSafeError(t, err)
		if !errors.Is(err, svitloauth.ErrUnsafeManifestFile) {
			t.Fatalf("fifo error = %v, want ErrUnsafeManifestFile", err)
		}
	}

	_, err = svitloauth.LoadAt(filepath.Join(dir, "absent.json"), testNow)
	assertSafeError(t, err)
	if !errors.Is(err, svitloauth.ErrUnreadableManifest) {
		t.Fatalf("absent configured error = %v, want ErrUnreadableManifest", err)
	}
}

func TestFileTrustModes(t *testing.T) {
	valid := manifestBytes(t, testutil.ValidGrant(testNow))
	for _, tc := range []struct {
		name  string
		mode  os.FileMode
		valid bool
	}{
		{"owner read only", 0400, true},
		{"world read only", 0444, true},
		{"owner writable service identity", 0600, false},
		{"group writable", 0420, false},
		{"world writable", 0402, false},
		{"setuid bit", 0400 | os.ModeSetuid, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := writeManifest(t, valid, 0400)
			if err := os.Chmod(path, tc.mode); err != nil {
				t.Fatal(err)
			}
			_, err := svitloauth.LoadAt(path, testNow)
			if tc.valid {
				if err != nil {
					t.Fatalf("LoadAt error = %v, want valid", err)
				}
				return
			}
			assertSafeError(t, err)
			if !errors.Is(err, svitloauth.ErrUnsafeManifestFile) {
				t.Fatalf("error = %v, want ErrUnsafeManifestFile", err)
			}
		})
	}
}

func TestProviderLifecycleAndRestart(t *testing.T) {
	now := testNow
	grant := testutil.ValidGrant(now)
	path := writeManifest(t, manifestBytes(t, grant), 0400)
	provider := svitloauth.NewProviderWithClock(path, func() time.Time { return now })
	if !provider.Configured() {
		t.Fatal("provider is not configured")
	}
	first, active, err := provider.Current()
	if err != nil || !active {
		t.Fatalf("Current() = active %v err %v", active, err)
	}

	restarted := svitloauth.NewProviderWithClock(path, func() time.Time { return now })
	second, active, err := restarted.Current()
	if err != nil || !active {
		t.Fatalf("restarted Current() = active %v err %v", active, err)
	}
	if first.Digest != second.Digest {
		t.Fatalf("digest changed across unchanged restart: %s vs %s", first.Digest, second.Digest)
	}

	narrowed := testutil.DeploymentGrantForScopes(now, "mykolaiv")
	body, err := testutil.DeploymentManifestBytes(narrowed)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, body, 0400); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0400); err != nil {
		t.Fatal(err)
	}
	third, active, err := provider.Current()
	if err != nil || !active {
		t.Fatalf("narrowed Current() = active %v err %v", active, err)
	}
	if third.Digest == first.Digest || len(third.Grant.Scopes) != 1 {
		t.Fatalf("narrowed manifest not detected: digest %s scopes %d", third.Digest, len(third.Grant.Scopes))
	}

	if err := os.Chmod(path, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(`{"version":1}`), 0400); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0400); err != nil {
		t.Fatal(err)
	}
	if _, active, err := provider.Current(); err == nil || active {
		t.Fatalf("invalid manifest at runtime = active %v err %v, want fail closed", active, err)
	}

	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if _, active, err := provider.Current(); err == nil || active {
		t.Fatalf("removed manifest at runtime = active %v err %v, want fail closed", active, err)
	}
}

func TestProviderExpiresWithoutGrace(t *testing.T) {
	now := testNow
	grant := testutil.ValidGrant(now)
	path := writeManifest(t, manifestBytes(t, grant), 0400)
	provider := svitloauth.NewProviderWithClock(path, func() time.Time { return now })
	if _, active, err := provider.Current(); err != nil || !active {
		t.Fatalf("before expiry = active %v err %v", active, err)
	}
	now = grant.ExpiresAt
	if _, active, err := provider.Current(); err == nil || active {
		t.Fatalf("at expiry = active %v err %v, want expired", active, err)
	} else if !errors.Is(err, svitloauth.ErrExpiredManifest) {
		t.Fatalf("expiry error = %v, want ErrExpiredManifest", err)
	}
}

func TestRejectsSecretsInMalformedErrors(t *testing.T) {
	secret := "SUPER_SECRET_TOKEN_4b7c"
	path := writeManifest(t, []byte(`{"version":1,"grant_id":"`+secret+`","terms_ref":"https://example.invalid/secret","unknown":true}`), 0400)
	_, err := svitloauth.LoadAt(path, testNow)
	assertSafeError(t, err, secret, "example.invalid", path)
}
