package app

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/store"
	"energy-mk/internal/svitloauth"
	"energy-mk/internal/svitloauth/testutil"
)

type switchableSvitloProvider struct {
	mu       sync.Mutex
	snapshot svitloauth.Snapshot
	present  bool
	err      error
}

func (p *switchableSvitloProvider) Current() (svitloauth.Snapshot, bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.err != nil {
		return svitloauth.Snapshot{}, false, p.err
	}
	if !p.present {
		return svitloauth.Snapshot{}, false, nil
	}
	return p.snapshot.Clone(), true, nil
}

func (p *switchableSvitloProvider) set(snapshot svitloauth.Snapshot, present bool, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.snapshot, p.present, p.err = snapshot, present, err
}

func svitloSnapshotForScopes(t *testing.T, now time.Time, ids ...string) svitloauth.Snapshot {
	t.Helper()
	grant := testutil.GrantForScopes(now, ids...)
	if err := svitloauth.ValidateAt(&grant, now); err != nil {
		t.Fatalf("validate synthetic grant: %v", err)
	}
	digest, err := svitloauth.GrantDigest(&grant)
	if err != nil {
		t.Fatalf("digest synthetic grant: %v", err)
	}
	return svitloauth.Snapshot{Grant: grant, Digest: digest, LoadedAt: now.UTC()}
}

func newSvitloAuthorityTestDB(t *testing.T) *sql.DB {
	t.Helper()
	cfg := pipelineConfig(t)
	db := openTestDB(t, cfg)
	if err := store.ReconcileRegionalCatalogue(context.Background(), db, nil); err != nil {
		t.Fatalf("reconcile regional catalogue: %v", err)
	}
	return db
}

func livePolicyCounts(t *testing.T, db *sql.DB) (operators, routes, orders, mappings, svitloRoutes, svitloOrders, svitloMappings int) {
	t.Helper()
	err := db.QueryRowContext(context.Background(), `
SELECT (SELECT count(*) FROM operators),
       (SELECT count(*) FROM approved_regional_routes),
       (SELECT count(*) FROM operator_route_order),
       (SELECT count(*) FROM queue_mappings),
       (SELECT count(*) FROM approved_regional_routes WHERE source_id='svitlo'),
       (SELECT count(*) FROM operator_route_order WHERE source_id='svitlo'),
       (SELECT count(*) FROM queue_mappings WHERE source_id='svitlo')`).
		Scan(&operators, &routes, &orders, &mappings, &svitloRoutes, &svitloOrders, &svitloMappings)
	if err != nil {
		t.Fatalf("read live policy counts: %v", err)
	}
	return
}

func TestSvitloAuthorityReconcileStartupUnchangedAndNoLivePolicyLeak(t *testing.T) {
	ctx := context.Background()
	db := newSvitloAuthorityTestDB(t)
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	snapshot := svitloSnapshotForScopes(t, now, "mykolaiv", "odesa")
	provider := &switchableSvitloProvider{}
	provider.set(snapshot, true, nil)
	authority, err := NewSvitloAuthority(db, provider, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}

	beforeOps, beforeRoutes, beforeOrders, beforeMappings, _, _, _ := livePolicyCounts(t, db)
	if err := authority.ReconcileStartup(ctx); err != nil {
		t.Fatalf("startup reconcile: %v", err)
	}
	head, err := store.ReadSvitloAuthorization(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	if !head.Active || head.Current.Generation != 1 || head.Current.State != store.SvitloStateActive {
		t.Fatalf("startup authorization = %+v active=%v", head.Current, head.Active)
	}
	if len(head.Scopes) != 2 {
		t.Fatalf("startup scopes = %d, want 4", len(head.Scopes))
	}

	ops, routes, orders, mappings, svitloRoutes, svitloOrders, svitloMappings := livePolicyCounts(t, db)
	if ops != beforeOps || routes != beforeRoutes || orders != beforeOrders || mappings != beforeMappings {
		t.Fatalf("svitlo added live policy rows: ops %d->%d routes %d->%d orders %d->%d mappings %d->%d",
			beforeOps, ops, beforeRoutes, routes, beforeOrders, orders, beforeMappings, mappings)
	}
	if svitloRoutes != 0 || svitloOrders != 0 || svitloMappings != 0 {
		t.Fatalf("svitlo leaked into live policy tables: routes=%d orders=%d mappings=%d", svitloRoutes, svitloOrders, svitloMappings)
	}

	// An unchanged restart must not advance the authorization generation.
	if err := authority.ReconcileStartup(ctx); err != nil {
		t.Fatalf("unchanged restart: %v", err)
	}
	head, err = store.ReadSvitloAuthorization(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	if !head.Active || head.Current.Generation != 1 {
		t.Fatalf("unchanged restart advanced generation: %+v", head.Current)
	}

	scope, err := authority.Scope(ctx, "mykolaiv", "mykolaivoblenergo")
	if err != nil {
		t.Fatal(err)
	}
	if !scope.Authorized || !scope.Eligible || scope.Reason != "eligible" || scope.EndpointID != "mykolaiv" {
		t.Fatalf("scope authority = %+v", scope)
	}
	selection, err := authority.CurrentSelection(ctx, "mykolaiv", "mykolaivoblenergo")
	if err != nil {
		t.Fatal(err)
	}
	if selection.Selected {
		t.Fatalf("selection without observation = %+v", selection)
	}
}

func TestSvitloAuthorityScopeRemovalAndAbsenceAdvanceGeneration(t *testing.T) {
	ctx := context.Background()
	db := newSvitloAuthorityTestDB(t)
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	full := svitloSnapshotForScopes(t, now, "mykolaiv", "odesa")
	narrowGrant := testutil.GrantForScopes(now, "mykolaiv")
	narrow := svitloauth.Snapshot{Grant: narrowGrant, LoadedAt: now}
	narrowDigest, err := svitloauth.GrantDigest(&narrowGrant)
	if err != nil {
		t.Fatal(err)
	}
	narrow.Digest = narrowDigest
	provider := &switchableSvitloProvider{}
	provider.set(full, true, nil)
	authority, err := NewSvitloAuthority(db, provider, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	if err := authority.ReconcileStartup(ctx); err != nil {
		t.Fatal(err)
	}

	// Removing a scope advances the generation and fences the removed scope.
	provider.set(narrow, true, nil)
	if err := authority.ReconcileStartup(ctx); err != nil {
		t.Fatal(err)
	}
	head, err := store.ReadSvitloAuthorization(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	if !head.Active || head.Current.Generation != 2 || len(head.Scopes) != 1 {
		t.Fatalf("narrowed authorization = %+v scopes=%d", head.Current, len(head.Scopes))
	}
	removed, err := authority.Scope(ctx, "dnipro", "dnem")
	if err != nil {
		t.Fatal(err)
	}
	if removed.Authorized || removed.Reason != "scope_not_authorized" {
		t.Fatalf("removed scope = %+v", removed)
	}

	// An absent manifest at startup revokes an active grant with a tombstone.
	provider.set(svitloauth.Snapshot{}, false, nil)
	if err := authority.ReconcileStartup(ctx); err != nil {
		t.Fatal(err)
	}
	head, err = store.ReadSvitloAuthorization(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	if head.Active || head.Current.Generation != 3 || head.Current.State != store.SvitloStateRevoked {
		t.Fatalf("absence tombstone = %+v active=%v", head.Current, head.Active)
	}
	if len(head.Generations) != 3 || head.Generations[2].State != store.SvitloStateRevoked {
		t.Fatalf("generation history missed tombstone: %+v", head.Generations)
	}
	revoked, err := authority.Scope(ctx, "mykolaiv", "mykolaivoblenergo")
	if err != nil {
		t.Fatal(err)
	}
	if revoked.Authorized || revoked.Reason != store.SvitloStateRevoked {
		t.Fatalf("revoked scope = %+v", revoked)
	}
}

func TestSvitloAuthorityRuntimeExpiryAndInvalidManifestFence(t *testing.T) {
	ctx := context.Background()
	db := newSvitloAuthorityTestDB(t)
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	snapshot := svitloSnapshotForScopes(t, now, "mykolaiv", "odesa")
	provider := &switchableSvitloProvider{}
	provider.set(snapshot, true, nil)
	authority, err := NewSvitloAuthority(db, provider, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	if err := authority.ReconcileStartup(ctx); err != nil {
		t.Fatal(err)
	}

	// Runtime expiry fences the active grant without failing higher-priority work.
	provider.set(svitloauth.Snapshot{}, false, svitloauth.ErrExpiredManifest)
	state, err := authority.Enforce(ctx)
	if err != nil {
		t.Fatalf("runtime expiry enforce: %v", err)
	}
	if state.Active || state.Generation != 2 || state.State != store.SvitloStateExpired {
		t.Fatalf("expired state = %+v", state)
	}
	selection, err := authority.CurrentSelection(ctx, "mykolaiv", "mykolaivoblenergo")
	if err != nil {
		t.Fatal(err)
	}
	if selection.Selected || selection.Reason != store.SvitloStateExpired {
		t.Fatalf("expired selection = %+v", selection)
	}

	// Another valid grant is admitted, then a runtime invalid manifest revokes it.
	provider.set(snapshot, true, nil)
	if _, err := authority.Enforce(ctx); err != nil {
		t.Fatal(err)
	}
	head, err := store.ReadSvitloAuthorization(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	if !head.Active || head.Current.Generation != 3 {
		t.Fatalf("re-admitted authorization = %+v", head.Current)
	}
	provider.set(svitloauth.Snapshot{}, false, svitloauth.ErrInvalidManifest)
	if _, err := authority.Enforce(ctx); err != nil {
		t.Fatal(err)
	}
	head, err = store.ReadSvitloAuthorization(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	if head.Active || head.Current.Generation != 4 || head.Current.State != store.SvitloStateRevoked {
		t.Fatalf("runtime invalid revocation = %+v active=%v", head.Current, head.Active)
	}
}

func TestSvitloAuthorityStartupInvalidManifestFailsSafely(t *testing.T) {
	ctx := context.Background()
	db := newSvitloAuthorityTestDB(t)
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	provider := &switchableSvitloProvider{}
	snapshot := svitloSnapshotForScopes(t, now, "mykolaiv", "odesa")
	provider.set(snapshot, false, svitloauth.ErrUnsafeManifestFile)
	authority, err := NewSvitloAuthority(db, provider, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	err = authority.ReconcileStartup(ctx)
	if err == nil {
		t.Fatal("startup accepted an invalid manifest")
	}
	if !errors.Is(err, ErrSvitloAuthorityManifest) || !errors.Is(err, svitloauth.ErrUnsafeManifestFile) {
		t.Fatalf("startup error is not the safe typed manifest error: %v", err)
	}
	message := err.Error()
	if strings.Contains(message, "synthetic-test") || strings.Contains(message, snapshot.Digest) {
		t.Fatalf("startup error leaked grant or manifest content: %q", message)
	}
	head, readErr := store.ReadSvitloAuthorization(ctx, db)
	if readErr != nil {
		t.Fatal(readErr)
	}
	if head.Active || head.Current.Generation != 0 {
		t.Fatalf("failed startup wrote authorization state: %+v", head.Current)
	}
}

func writeRestrictedManifest(t *testing.T, content []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "grant.json")
	if err := os.WriteFile(path, content, 0o400); err != nil {
		t.Fatalf("write manifest: %v", err)
	}
	if err := os.Chmod(path, 0o400); err != nil {
		t.Fatalf("chmod manifest: %v", err)
	}
	return path
}

func TestSvitloAuthorityConfiguredManifestFilePath(t *testing.T) {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	t.Run("valid file is admitted", func(t *testing.T) {
		ctx := context.Background()
		db := newSvitloAuthorityTestDB(t)
		body, err := testutil.DeploymentManifestBytes(testutil.DeploymentGrantForScopes(now, "mykolaiv"))
		if err != nil {
			t.Fatal(err)
		}
		path := writeRestrictedManifest(t, body)
		authority, err := NewConfiguredSvitloAuthority(db, path, func() time.Time { return now })
		if err != nil {
			t.Fatal(err)
		}
		if err := authority.ReconcileStartup(ctx); err != nil {
			t.Fatalf("reconcile configured manifest: %v", err)
		}
		head, err := store.ReadSvitloAuthorization(ctx, db)
		if err != nil {
			t.Fatal(err)
		}
		if !head.Active || head.Current.Generation != 1 || len(head.Scopes) != 1 {
			t.Fatalf("configured manifest head = %+v scopes=%d", head.Current, len(head.Scopes))
		}
	})

	t.Run("malformed file fails safely", func(t *testing.T) {
		ctx := context.Background()
		db := newSvitloAuthorityTestDB(t)
		path := writeRestrictedManifest(t, []byte(`{"version":1,"grant_id":"private-canary-secret"`))
		authority, err := NewConfiguredSvitloAuthority(db, path, func() time.Time { return now })
		if err != nil {
			t.Fatal(err)
		}
		err = authority.ReconcileStartup(ctx)
		if err == nil {
			t.Fatal("startup accepted a malformed manifest file")
		}
		if !errors.Is(err, ErrSvitloAuthorityManifest) || !errors.Is(err, svitloauth.ErrInvalidManifest) {
			t.Fatalf("startup error = %v, want safe invalid manifest error", err)
		}
		if strings.Contains(err.Error(), "private-canary-secret") {
			t.Fatalf("error leaked manifest content: %v", err)
		}
		head, readErr := store.ReadSvitloAuthorization(ctx, db)
		if readErr != nil {
			t.Fatal(readErr)
		}
		if head.Active || head.Current.Generation != 0 {
			t.Fatalf("malformed file wrote authorization state: %+v", head.Current)
		}
	})

	t.Run("expired file fails startup", func(t *testing.T) {
		ctx := context.Background()
		db := newSvitloAuthorityTestDB(t)
		grant := testutil.DeploymentGrantForScopes(now, "mykolaiv")
		grant.ExpiresAt = now.Add(-time.Hour)
		grant.IssuedAt = now.Add(-2 * time.Hour)
		grant.NotBefore = now.Add(-2 * time.Hour)
		body, err := testutil.DeploymentManifestBytes(grant)
		if err != nil {
			t.Fatal(err)
		}
		path := writeRestrictedManifest(t, body)
		authority, err := NewConfiguredSvitloAuthority(db, path, func() time.Time { return now })
		if err != nil {
			t.Fatal(err)
		}
		err = authority.ReconcileStartup(ctx)
		if err == nil || !errors.Is(err, ErrSvitloAuthorityManifest) || !errors.Is(err, svitloauth.ErrExpiredManifest) {
			t.Fatalf("expired manifest startup error = %v", err)
		}
	})

	t.Run("synthetic file is rejected", func(t *testing.T) {
		ctx := context.Background()
		db := newSvitloAuthorityTestDB(t)
		body, err := testutil.ManifestBytes(testutil.GrantForScopes(now, "mykolaiv"))
		if err != nil {
			t.Fatal(err)
		}
		path := writeRestrictedManifest(t, body)
		authority, err := NewConfiguredSvitloAuthority(db, path, func() time.Time { return now })
		if err != nil {
			t.Fatal(err)
		}
		err = authority.ReconcileStartup(ctx)
		if err == nil || !errors.Is(err, ErrSvitloAuthorityManifest) || !errors.Is(err, svitloauth.ErrManifestSynthetic) {
			t.Fatalf("synthetic manifest startup error = %v", err)
		}
		head, readErr := store.ReadSvitloAuthorization(ctx, db)
		if readErr != nil {
			t.Fatal(readErr)
		}
		if head.Active || head.Current.Generation != 0 {
			t.Fatalf("synthetic manifest wrote authorization state: %+v", head.Current)
		}
	})
}

func TestSvitloAuthorityHigherSourceSelectionFencesFallback(t *testing.T) {
	ctx := context.Background()
	db := newSvitloAuthorityTestDB(t)
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	snapshot := svitloSnapshotForScopes(t, now, "mykolaiv", "odesa")
	provider := &switchableSvitloProvider{}
	provider.set(snapshot, true, nil)
	authority, err := NewSvitloAuthority(db, provider, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	if err := authority.ReconcileStartup(ctx); err != nil {
		t.Fatal(err)
	}

	// A live higher-priority source selection makes fallback ineligible while
	// its grant remains authorized.
	commitFixtureAuthority(t, db, now, "mykolaiv", "mykolaivoblenergo", "miyinvertor", "svitlo-higher-source")
	scope, err := authority.Scope(ctx, "mykolaiv", "mykolaivoblenergo")
	if err != nil {
		t.Fatal(err)
	}
	if !scope.Authorized || scope.Eligible || scope.Reason != "higher_source_selected" {
		t.Fatalf("higher-source scope = %+v", scope)
	}
	selection, err := authority.CurrentSelection(ctx, "mykolaiv", "mykolaivoblenergo")
	if err != nil {
		t.Fatal(err)
	}
	if selection.Kind != "live" || selection.SourceID != "miyinvertor" || selection.GrantGeneration != 0 {
		t.Fatalf("higher-source selection = %+v", selection)
	}
}

func assertNoSvitloAttributionOrRawContent(t *testing.T, selection SvitloSelection) {
	t.Helper()
	encoded, err := json.Marshal(selection)
	if err != nil {
		t.Fatalf("marshal selection: %v", err)
	}
	text := strings.ToLower(string(encoded))
	for _, forbidden := range []string{"attribution", "unattributed", "<html", "<article", "<div", "http://", "https://"} {
		if strings.Contains(text, forbidden) {
			t.Fatalf("selection leaks attribution or raw content %q: %s", forbidden, encoded)
		}
	}
}

func newReentryAuthority(t *testing.T, now time.Time) (*SvitloAuthority, *sql.DB, *switchableSvitloProvider, svitloauth.Snapshot) {
	t.Helper()
	db := newSvitloAuthorityTestDB(t)
	snapshot := svitloSnapshotForScopes(t, now, "mykolaiv")
	provider := &switchableSvitloProvider{}
	provider.set(snapshot, true, nil)
	authority, err := NewSvitloAuthority(db, provider, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	if err := authority.ReconcileStartup(context.Background()); err != nil {
		t.Fatal(err)
	}
	return authority, db, provider, snapshot
}

func assertSvitloSelectedObservation(t *testing.T, selection SvitloSelection, observationID string, generation int64) {
	t.Helper()
	if !selection.Selected || selection.Kind != "reserved_fallback" ||
		selection.ObservationID != observationID || selection.GrantGeneration != generation {
		t.Fatalf("selection = %+v, want reserved_fallback %s generation %d", selection, observationID, generation)
	}
}

func TestSvitloAuthorityExpiryThenFreshGrantReenters(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 20, 9, 0, 0, 0, time.UTC)
	authority, db, provider, snapshot := newReentryAuthority(t, now)
	seedSvitloObservationAt(t, db, now, "2026-12-20", "obs-expiry-gen1", "digest-expiry-gen1")
	selection, err := authority.CurrentSelection(ctx, "mykolaiv", "mykolaivoblenergo")
	if err != nil {
		t.Fatal(err)
	}
	assertSvitloSelectedObservation(t, selection, "obs-expiry-gen1", 1)

	provider.set(svitloauth.Snapshot{}, false, svitloauth.ErrExpiredManifest)
	state, err := authority.Enforce(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if state.Active || state.Generation != 2 || state.State != store.SvitloStateExpired {
		t.Fatalf("expired state = %+v", state)
	}

	provider.set(snapshot, true, nil)
	if err := authority.ReconcileStartup(ctx); err != nil {
		t.Fatalf("fresh grant startup: %v", err)
	}
	head, err := store.ReadSvitloAuthorization(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	if !head.Active || head.Current.Generation != 3 {
		t.Fatalf("fresh grant head = %+v active=%v", head.Current, head.Active)
	}
	var staleGrant int64
	if err := db.QueryRowContext(ctx, `SELECT grant_generation FROM svitlo_activation WHERE region_id='mykolaiv' AND operator_id='mykolaivoblenergo'`).Scan(&staleGrant); err != nil {
		t.Fatal(err)
	}
	if staleGrant != 1 {
		t.Fatalf("stale activation generation = %d, want 1", staleGrant)
	}
	scope, err := authority.Scope(ctx, "mykolaiv", "mykolaivoblenergo")
	if err != nil {
		t.Fatal(err)
	}
	if !scope.Authorized || !scope.Eligible || scope.Reason != "eligible" || scope.GrantGeneration != 3 {
		t.Fatalf("fresh grant scope = %+v, want eligible generation 3", scope)
	}
	stale, err := authority.CurrentSelection(ctx, "mykolaiv", "mykolaivoblenergo")
	if err != nil {
		t.Fatal(err)
	}
	if stale.Selected || stale.Reason != "no_selection" {
		t.Fatalf("stale activation still selected under fresh grant: %+v", stale)
	}

	seedSvitloObservationAt(t, db, now, "2026-12-21", "obs-expiry-gen3", "digest-expiry-gen3")
	var activationGrant int64
	var activationObservation string
	if err := db.QueryRowContext(ctx, `SELECT grant_generation,observation_id FROM svitlo_activation WHERE region_id='mykolaiv' AND operator_id='mykolaivoblenergo'`).Scan(&activationGrant, &activationObservation); err != nil {
		t.Fatal(err)
	}
	if activationGrant != 3 || activationObservation != "obs-expiry-gen3" {
		t.Fatalf("activation = %d/%s, want 3/obs-expiry-gen3", activationGrant, activationObservation)
	}
	selection, err = authority.CurrentSelection(ctx, "mykolaiv", "mykolaivoblenergo")
	if err != nil {
		t.Fatal(err)
	}
	assertSvitloSelectedObservation(t, selection, "obs-expiry-gen3", 3)
	for _, pub := range selection.Publications {
		if pub.Digest == "digest-expiry-gen1" {
			t.Fatalf("old activation publication leaked after re-entry: %+v", pub)
		}
	}
	assertNoSvitloAttributionOrRawContent(t, selection)
}

func TestSvitloAuthorityRevokedThenFreshGrantReenters(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 20, 9, 0, 0, 0, time.UTC)
	authority, db, provider, snapshot := newReentryAuthority(t, now)
	seedSvitloObservationAt(t, db, now, "2026-12-20", "obs-revoked-gen1", "digest-revoked-gen1")

	provider.set(svitloauth.Snapshot{}, false, nil)
	if err := authority.ReconcileStartup(ctx); err != nil {
		t.Fatalf("revoking startup: %v", err)
	}
	head, err := store.ReadSvitloAuthorization(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	if head.Active || head.Current.Generation != 2 || head.Current.State != store.SvitloStateRevoked {
		t.Fatalf("revoked head = %+v active=%v", head.Current, head.Active)
	}
	revokedScope, err := authority.Scope(ctx, "mykolaiv", "mykolaivoblenergo")
	if err != nil {
		t.Fatal(err)
	}
	if revokedScope.Authorized || revokedScope.Reason != store.SvitloStateRevoked {
		t.Fatalf("revoked scope = %+v", revokedScope)
	}
	revokedSelection, err := authority.CurrentSelection(ctx, "mykolaiv", "mykolaivoblenergo")
	if err != nil {
		t.Fatal(err)
	}
	if revokedSelection.Selected || revokedSelection.Reason != store.SvitloStateRevoked {
		t.Fatalf("revoked selection = %+v", revokedSelection)
	}

	provider.set(snapshot, true, nil)
	if err := authority.ReconcileStartup(ctx); err != nil {
		t.Fatalf("re-authorizing startup: %v", err)
	}
	scope, err := authority.Scope(ctx, "mykolaiv", "mykolaivoblenergo")
	if err != nil {
		t.Fatal(err)
	}
	if !scope.Authorized || !scope.Eligible || scope.Reason != "eligible" || scope.GrantGeneration != 3 {
		t.Fatalf("re-authorized scope = %+v, want eligible generation 3", scope)
	}
	stale, err := authority.CurrentSelection(ctx, "mykolaiv", "mykolaivoblenergo")
	if err != nil {
		t.Fatal(err)
	}
	if stale.Selected || stale.Reason != "no_selection" {
		t.Fatalf("stale activation still selected after revocation: %+v", stale)
	}

	seedSvitloObservationAt(t, db, now, "2026-12-21", "obs-revoked-gen3", "digest-revoked-gen3")
	selection, err := authority.CurrentSelection(ctx, "mykolaiv", "mykolaivoblenergo")
	if err != nil {
		t.Fatal(err)
	}
	assertSvitloSelectedObservation(t, selection, "obs-revoked-gen3", 3)
	for _, pub := range selection.Publications {
		if pub.Digest == "digest-revoked-gen1" {
			t.Fatalf("old activation publication leaked after revocation re-entry: %+v", pub)
		}
	}
	assertNoSvitloAttributionOrRawContent(t, selection)
}

func TestSvitloAuthorityStaleActivationUnderUnchangedGrantStaysSuppressed(t *testing.T) {
	cases := []struct {
		name   string
		mutate string
	}{
		{"policy_revision", `UPDATE regional_policy_revision SET revision=revision+1 WHERE region_id='mykolaiv'`},
		{"operator_generation", `UPDATE operator_policy SET generation=generation+1 WHERE region_id='mykolaiv' AND operator_id='mykolaivoblenergo'`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			now := time.Date(2026, 12, 20, 9, 0, 0, 0, time.UTC)
			authority, db, _, _ := newReentryAuthority(t, now)
			seedSvitloObservationAt(t, db, now, "2026-12-20", "obs-stale-gen1", "digest-stale-gen1")
			selection, err := authority.CurrentSelection(ctx, "mykolaiv", "mykolaivoblenergo")
			if err != nil {
				t.Fatal(err)
			}
			assertSvitloSelectedObservation(t, selection, "obs-stale-gen1", 1)

			if _, err := db.ExecContext(ctx, tc.mutate); err != nil {
				t.Fatalf("mutate %s: %v", tc.name, err)
			}
			head, err := store.ReadSvitloAuthorization(ctx, db)
			if err != nil {
				t.Fatal(err)
			}
			if !head.Active || head.Current.Generation != 1 {
				t.Fatalf("current grant changed unexpectedly: %+v active=%v", head.Current, head.Active)
			}
			scope, err := authority.Scope(ctx, "mykolaiv", "mykolaivoblenergo")
			if err != nil {
				t.Fatal(err)
			}
			if !scope.Authorized || !scope.Eligible || scope.Reason != "eligible" || scope.GrantGeneration != 1 {
				t.Fatalf("scope after %s change = %+v, want eligible", tc.name, scope)
			}
			stale, err := authority.CurrentSelection(ctx, "mykolaiv", "mykolaivoblenergo")
			if err != nil {
				t.Fatal(err)
			}
			if stale.Selected || stale.Reason != "no_selection" {
				t.Fatalf("stale activation selected after %s change: %+v", tc.name, stale)
			}
			if _, present, err := store.ReadCurrentSvitloObservation(ctx, db, "mykolaiv", "mykolaivoblenergo"); err != nil || present {
				t.Fatalf("stale activation visible in current view after %s change: present=%v err=%v", tc.name, present, err)
			}

			seedSvitloObservationAt(t, db, now, "2026-12-21", "obs-stale-fresh", "digest-stale-fresh")
			selection, err = authority.CurrentSelection(ctx, "mykolaiv", "mykolaivoblenergo")
			if err != nil {
				t.Fatal(err)
			}
			assertSvitloSelectedObservation(t, selection, "obs-stale-fresh", 1)
			if selection.PolicyRevision != scope.PolicyRevision || selection.OperatorGeneration != scope.OperatorGeneration {
				t.Fatalf("fresh selection policy/operator = %d/%d, want %d/%d",
					selection.PolicyRevision, selection.OperatorGeneration, scope.PolicyRevision, scope.OperatorGeneration)
			}
			for _, pub := range selection.Publications {
				if pub.Digest == "digest-stale-gen1" {
					t.Fatalf("stale activation publication leaked after %s change: %+v", tc.name, pub)
				}
			}
			assertNoSvitloAttributionOrRawContent(t, selection)
		})
	}
}

func TestSvitloAuthorityReentryStillFencesHigherSourceRecovery(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 20, 9, 0, 0, 0, time.UTC)
	authority, db, provider, snapshot := newReentryAuthority(t, now)
	seedSvitloObservationAt(t, db, now, "2026-12-20", "obs-higher-gen1", "digest-higher-gen1")

	provider.set(svitloauth.Snapshot{}, false, svitloauth.ErrExpiredManifest)
	if _, err := authority.Enforce(ctx); err != nil {
		t.Fatal(err)
	}
	provider.set(snapshot, true, nil)
	if err := authority.ReconcileStartup(ctx); err != nil {
		t.Fatal(err)
	}
	commitFixtureAuthority(t, db, now, "mykolaiv", "mykolaivoblenergo", "miyinvertor", "svitlo-recovery-live")

	scope, err := authority.Scope(ctx, "mykolaiv", "mykolaivoblenergo")
	if err != nil {
		t.Fatal(err)
	}
	if !scope.Authorized || scope.Eligible || scope.Reason != "higher_source_selected" {
		t.Fatalf("higher-source re-entry scope = %+v, want ineligible", scope)
	}
	selection, err := authority.CurrentSelection(ctx, "mykolaiv", "mykolaivoblenergo")
	if err != nil {
		t.Fatal(err)
	}
	if !selection.Selected || selection.Kind != "live" || selection.SourceID != "miyinvertor" {
		t.Fatalf("higher-source re-entry selection = %+v, want live", selection)
	}
}
