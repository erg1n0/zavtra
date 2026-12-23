package svitloauth_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/svitloauth"
	"energy-mk/internal/svitloauth/testutil"
)

func TestSyntheticManifestRejectedByProductionLoaderAndProvider(t *testing.T) {
	grant := testutil.ValidGrant(testNow)
	if !grant.Synthetic {
		t.Fatal("testutil.ValidGrant did not mark the grant synthetic")
	}
	body, err := testutil.ManifestBytes(grant)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(body), `"synthetic":true`) {
		t.Fatalf("synthetic manifest bytes missing marker: %s", body)
	}
	path := writeManifest(t, body, 0400)

	snapshot, err := svitloauth.LoadAt(path, testNow)
	assertSafeError(t, err, grant.GrantID, "synthetic-test-issuer", path)
	if !errors.Is(err, svitloauth.ErrManifestSynthetic) {
		t.Fatalf("LoadAt error = %v, want ErrManifestSynthetic", err)
	}
	if snapshot.Digest != "" || len(snapshot.Grant.Scopes) != 0 {
		t.Fatalf("synthetic manifest produced an active snapshot: %+v", snapshot)
	}

	provider := svitloauth.NewProviderWithClock(path, func() time.Time { return testNow })
	current, active, err := provider.Current()
	assertSafeError(t, err, grant.GrantID, path)
	if !errors.Is(err, svitloauth.ErrManifestSynthetic) {
		t.Fatalf("provider Current error = %v, want ErrManifestSynthetic", err)
	}
	if active || current.Digest != "" || len(current.Grant.Scopes) != 0 {
		t.Fatalf("synthetic provider Current = active %v snapshot %+v, want fail closed", active, current)
	}

	t.Run("Load uses the same rejection", func(t *testing.T) {
		at := time.Now().UTC()
		fresh := testutil.GrantForScopes(at, "mykolaiv")
		freshBody, err := testutil.ManifestBytes(fresh)
		if err != nil {
			t.Fatal(err)
		}
		freshPath := writeManifest(t, freshBody, 0400)
		loaded, err := svitloauth.Load(freshPath)
		assertSafeError(t, err, fresh.GrantID, freshPath)
		if !errors.Is(err, svitloauth.ErrManifestSynthetic) {
			t.Fatalf("Load error = %v, want ErrManifestSynthetic", err)
		}
		if loaded.Digest != "" || len(loaded.Grant.Scopes) != 0 {
			t.Fatalf("Load synthetic manifest produced an active snapshot: %+v", loaded)
		}
	})
}

func TestSyntheticGrantRemainsUsableForOfflineInjection(t *testing.T) {
	for _, ids := range [][]string{
		{"mykolaiv"},
		{"mykolaiv", "dnipro-dnem", "dnipro-cek", "odesa"},
		{"mykolaiv", "dnipro-dnem", "dnipro-cek", "odesa"},
	} {
		grant := testutil.GrantForScopes(testNow, ids...)
		if !grant.Synthetic {
			t.Fatalf("GrantForScopes(%v) did not mark the grant synthetic", ids)
		}
		if err := svitloauth.ValidateAt(&grant, testNow); err != nil {
			t.Fatalf("ValidateAt(synthetic %v) error = %v, want nil", ids, err)
		}
	}
	snapshot, err := testutil.SyntheticSnapshot(testNow)
	if err != nil {
		t.Fatalf("SyntheticSnapshot error = %v", err)
	}
	if !snapshot.Grant.Synthetic || snapshot.Digest == "" {
		t.Fatalf("SyntheticSnapshot = synthetic %v digest %q", snapshot.Grant.Synthetic, snapshot.Digest)
	}
	if err := svitloauth.ValidateAt(&snapshot.Grant, testNow); err != nil {
		t.Fatalf("SyntheticSnapshot ValidateAt error = %v", err)
	}
}

func TestDeploymentFixtureHelpersProduceAcceptedNonSyntheticManifest(t *testing.T) {
	grant := testutil.DeploymentGrantForScopes(testNow, "mykolaiv")
	if grant.Synthetic {
		t.Fatal("DeploymentGrantForScopes marked the grant synthetic")
	}
	if err := svitloauth.ValidateAt(&grant, testNow); err != nil {
		t.Fatalf("ValidateAt(deployment grant) error = %v", err)
	}
	body, err := testutil.DeploymentManifestBytes(grant)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(body), `"synthetic":false`) {
		t.Fatalf("deployment manifest bytes missing non-synthetic marker: %s", body)
	}
	path := writeManifest(t, body, 0400)
	snapshot, err := svitloauth.LoadAt(path, testNow)
	if err != nil {
		t.Fatalf("LoadAt(deployment manifest) error = %v", err)
	}
	if snapshot.Grant.Synthetic || len(snapshot.Grant.Scopes) != 1 {
		t.Fatalf("deployment snapshot = synthetic %v scopes %d", snapshot.Grant.Synthetic, len(snapshot.Grant.Scopes))
	}

	synthetic := testutil.ValidGrant(testNow)
	cleared, err := testutil.DeploymentManifestBytes(synthetic)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(cleared), `"synthetic":true`) {
		t.Fatalf("DeploymentManifestBytes kept synthetic marker: %s", cleared)
	}
	if _, err := svitloauth.LoadAt(writeManifest(t, cleared, 0400), testNow); err != nil {
		t.Fatalf("LoadAt(cleared deployment manifest) error = %v", err)
	}
}

func TestSyntheticSchemaStrictRootOnly(t *testing.T) {
	valid, err := testutil.DeploymentManifestBytes(testutil.DeploymentGrantForScopes(testNow, "mykolaiv"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(valid), `"synthetic":false`) {
		t.Fatalf("fixture missing synthetic root key: %s", valid)
	}
	nestedScope := manifestMap(t, valid)
	scopes := nestedScope["scopes"].([]any)
	scope := manifestMap(t, mustJSON(t, scopes[0]))
	scope["synthetic"] = false
	scopes[0] = scope
	nestedScope["scopes"] = scopes

	nestedLimits := manifestMap(t, valid)
	limits := nestedLimits["limits"].(map[string]any)
	limits["synthetic"] = false
	nestedLimits["limits"] = limits

	for _, tc := range []struct {
		name string
		body []byte
	}{
		{"case variant", replaceOne(t, valid, `"synthetic":false`, `"SYNTHETIC":false`)},
		{"exact duplicate", replaceOne(t, valid, `"synthetic":false`, `"synthetic":false,"synthetic":false`)},
		{"nested scope", mustJSON(t, nestedScope)},
		{"nested limits", mustJSON(t, nestedLimits)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := writeManifest(t, tc.body, 0400)
			snapshot, err := svitloauth.LoadAt(path, testNow)
			assertSafeError(t, err, path)
			if !errors.Is(err, svitloauth.ErrInvalidManifest) {
				t.Fatalf("LoadAt error = %v, want ErrInvalidManifest", err)
			}
			if snapshot.Digest != "" || len(snapshot.Grant.Scopes) != 0 {
				t.Fatalf("rejected schema produced an active snapshot: %+v", snapshot)
			}
		})
	}
}
