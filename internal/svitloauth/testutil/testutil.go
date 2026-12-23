// Package testutil constructs otherwise synthetic grants for offline tests
// only. Production code must never import this package: these helpers are not
// an approval and cannot authorize live use.
package testutil

import (
	"encoding/json"
	"sort"
	"time"

	"energy-mk/internal/source/svitlo"
	"energy-mk/internal/svitloauth"
)

// Scope returns an approved-profile-derived scope for one eligible identifier.
func Scope(id string) (svitloauth.Scope, bool) {
	profiles := svitlo.ApprovedProfiles()
	profile, ok := profiles[id]
	if !ok {
		return svitloauth.Scope{}, false
	}
	bindings := make([]svitloauth.QueueBinding, len(profile.Bindings))
	for i, binding := range profile.Bindings {
		bindings[i] = svitloauth.QueueBinding{
			ExternalID: binding.ExternalID,
			QueueKey:   binding.QueueKey,
		}
	}
	sort.Slice(bindings, func(i, j int) bool {
		if bindings[i].ExternalID == bindings[j].ExternalID {
			return bindings[i].QueueKey < bindings[j].QueueKey
		}
		return bindings[i].ExternalID < bindings[j].ExternalID
	})
	return svitloauth.Scope{
		ID:             id,
		ProfileID:      id,
		ProfileDigest:  profile.Digest,
		ProfileVersion: profile.Version,
		Region:         profile.Region,
		Operator:       profile.Operator,
		RegionLabel:    profile.RegionLabel,
		Endpoint:       profile.Endpoint,
		QueueBindings:  bindings,
	}, true
}

// Limits returns the hard-ceiling values used by synthetic grants.
func Limits() svitloauth.Limits {
	return svitloauth.Limits{
		RegionalRequestsPerHour: 12,
		GlobalRequestsPerHour:   36,
		MinIntervalSeconds:      60,
		RegionalConcurrency:     1,
		GlobalConcurrency:       3,
		MaxResponseHeaderBytes:  32768,
		MaxResponseHeaderFields: 64,
		BodyCapBytes:            2 * 1024 * 1024,
		DialTimeoutMS:           3000,
		TLSTimeoutMS:            3000,
		HeadersTimeoutMS:        4000,
		BodyTimeoutMS:           5000,
		TotalTimeoutMS:          10000,
		MetadataRetentionDays:   30,
	}
}

// ValidGrant returns a synthetic grant covering every eligible scope.
func ValidGrant(now time.Time) svitloauth.Grant {
	return GrantForScopes(now, "mykolaiv", "dnipro-dnem", "dnipro-cek", "odesa")
}

// GrantForScopes returns a synthetic grant for the named eligible scopes.
func GrantForScopes(now time.Time, ids ...string) svitloauth.Grant {
	now = now.UTC()
	scopes := make([]svitloauth.Scope, 0, len(ids))
	for _, id := range ids {
		if scope, ok := Scope(id); ok {
			scopes = append(scopes, scope)
		}
	}
	return svitloauth.Grant{
		Version:         1,
		Synthetic:       true,
		GrantID:         "synthetic-test-grant",
		Issuer:          "synthetic-test-issuer",
		IssuedAt:        now.Add(-time.Minute),
		NotBefore:       now.Add(-time.Minute),
		ExpiresAt:       now.Add(24 * time.Hour),
		Scopes:          scopes,
		EvidenceDigests: []string{"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},
		TermsRef:        "synthetic-test-terms",
		Limits:          Limits(),
		Attestations: svitloauth.Attestations{
			AutomatedAccess:         true,
			Retention:               true,
			UnattributedTelegramUse: true,
			VerifiedEvidence:        true,
			TermsAcceptance:         true,
		},
	}
}

// ManifestBytes encodes a synthetic grant for offline injection tests.
// Production loaders reject the synthetic marker.
func ManifestBytes(grant svitloauth.Grant) ([]byte, error) {
	return json.Marshal(grant)
}

// DeploymentGrantForScopes returns a non-synthetic grant for tests that
// intentionally exercise a trusted deployment manifest file path.
func DeploymentGrantForScopes(now time.Time, ids ...string) svitloauth.Grant {
	grant := GrantForScopes(now, ids...)
	grant.Synthetic = false
	return grant
}

// DeploymentManifestBytes encodes a non-synthetic grant for tests that
// intentionally exercise a trusted deployment manifest file path.
func DeploymentManifestBytes(grant svitloauth.Grant) ([]byte, error) {
	grant.Synthetic = false
	return json.Marshal(grant)
}

// SyntheticSnapshot returns a validated synthetic snapshot for offline tests.
func SyntheticSnapshot(now time.Time) (svitloauth.Snapshot, error) {
	grant := ValidGrant(now)
	if err := svitloauth.ValidateAt(&grant, now); err != nil {
		return svitloauth.Snapshot{}, err
	}
	digest, err := svitloauth.GrantDigest(&grant)
	if err != nil {
		return svitloauth.Snapshot{}, err
	}
	return svitloauth.Snapshot{Grant: grant, Digest: digest, LoadedAt: now.UTC()}, nil
}
