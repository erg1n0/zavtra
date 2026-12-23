package app

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"time"

	"energy-mk/internal/store"
	"energy-mk/internal/svitloauth"
)

var (
	// ErrSvitloAuthority identifies an unavailable reserved fallback authority read.
	ErrSvitloAuthority = errors.New("app: svitlo authority unavailable")
	// ErrSvitloAuthorityManifest identifies an invalid configured approval manifest.
	ErrSvitloAuthorityManifest = errors.New("app: svitlo approval manifest invalid")
)

// SvitloApprovalProvider presents the validated deployment manifest snapshot.
// svitloauth.Provider implements it for production configuration.
type SvitloApprovalProvider interface {
	Current() (svitloauth.Snapshot, bool, error)
}

// SvitloAuthority is the single app-level reader for reserved Svitlo fallback
// admission, selection and exact publication evidence. All later resolution,
// delivery, polling and readiness consumers share its decisions.
type SvitloAuthority struct {
	db       *sql.DB
	provider SvitloApprovalProvider
	now      func() time.Time
}

// SvitloAuthorityState is the effective durable authorization head.
type SvitloAuthorityState struct {
	Configured     bool
	Active         bool
	Generation     int64
	State          string
	GrantID        string
	ManifestDigest string
}

// SvitloPublication is one exact authorized fallback publication view.
type SvitloPublication struct {
	JournalSeq        int64
	Queue             string
	DateLabel         string
	State             string
	Stale             bool
	IntervalsJSON     string
	Digest            string
	FetchedAt         string
	PublishedAt       sql.NullString
	LastSeenAt        string
	CreatedAt         string
	UnavailableReason string
	Coverage          store.SvitloCoverage
}

// SvitloSelection is the unified current selection for one operator scope.
// A reserved fallback selection is only returned while its grant generation,
// identity, digest, policy revision and operator generation still agree with
// the active authorization and no higher source is selected.
type SvitloSelection struct {
	RegionID, OperatorID               string
	Selected                           bool
	Kind                               string
	SourceID, EndpointID               string
	PolicyRevision, OperatorGeneration int64
	GrantGeneration                    int64
	GrantID, ManifestDigest            string
	ObservationID                      string
	Publications                       []SvitloPublication
	Reason                             string
}

// SvitloScopeAuthority reports whether an operator scope may use or request
// reserved fallback. Authorized covers grant/scope/policy/expiry; Eligible
// additionally requires that no higher-priority source is currently selected.
type SvitloScopeAuthority struct {
	RegionID, OperatorID string
	Authorized           bool
	Eligible             bool
	Reason               string
	GrantGeneration      int64
	PolicyRevision       int64
	OperatorGeneration   int64
	EndpointID           string
	ProfileDigest        string
}

// NewSvitloAuthority builds the authority reader around an explicit approval
// provider. Tests inject a synthetic provider; production uses the configured
// deployment manifest through NewConfiguredSvitloAuthority.
func NewSvitloAuthority(db *sql.DB, provider SvitloApprovalProvider, now func() time.Time) (*SvitloAuthority, error) {
	if db == nil {
		return nil, fmt.Errorf("%w: database required", ErrSvitloAuthority)
	}
	if provider == nil {
		provider = svitloauth.NewProvider("")
	}
	if now == nil {
		now = time.Now
	}
	return &SvitloAuthority{db: db, provider: provider, now: now}, nil
}

// NewConfiguredSvitloAuthority builds the production authority reader from the
// configured deployment manifest path. An empty path means disabled.
func NewConfiguredSvitloAuthority(db *sql.DB, manifestPath string, now func() time.Time) (*SvitloAuthority, error) {
	if now == nil {
		now = time.Now
	}
	return NewSvitloAuthority(db, svitloauth.NewProviderWithClock(manifestPath, now), now)
}

// ReconcileStartup validates the configured manifest and commits the durable
// authorization generation before polling or fallback reads begin. An absent
// manifest revokes any previously active grant through a generation advance.
// A configured invalid manifest fails startup with a safe typed error.
func (a *SvitloAuthority) ReconcileStartup(ctx context.Context) error {
	at := a.now().UTC()
	snapshot, present, err := a.provider.Current()
	if err != nil {
		return fmt.Errorf("%w: %w", ErrSvitloAuthorityManifest, err)
	}
	if !present {
		return a.reconcileTombstone(ctx, store.SvitloStateRevoked, at)
	}
	input, err := svitloReconcileInput(snapshot, at)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrSvitloAuthorityManifest, err)
	}
	return a.reconcileWithUncertain(ctx, input)
}

func (a *SvitloAuthority) reconcileTombstone(ctx context.Context, state string, at time.Time) error {
	return a.reconcileWithUncertain(ctx, store.SvitloReconcileInput{
		TombstoneState: state,
		At:             at,
	})
}

func (a *SvitloAuthority) reconcileWithUncertain(ctx context.Context, input store.SvitloReconcileInput) error {
	_, err := store.ReconcileSvitloAuthorization(ctx, a.db, input)
	if !errors.Is(err, store.ErrUncertainCommit) {
		return err
	}
	// Resolve an uncertain commit by reopening and reading the durable head
	// before deciding whether a retry is safe.
	snapshot, readErr := store.ReadSvitloAuthorization(ctx, a.db)
	if readErr != nil {
		return err
	}
	if svitloHeadMatchesInput(snapshot, input) {
		return nil
	}
	if _, retryErr := store.ReconcileSvitloAuthorization(ctx, a.db, input); retryErr != nil {
		return retryErr
	}
	return nil
}

// Enforce applies the runtime manifest boundary: absence, invalidity, expiry
// or a changed manifest fences prior work by advancing the durable generation
// before any fallback read or request. It returns the effective head state.
func (a *SvitloAuthority) Enforce(ctx context.Context) (SvitloAuthorityState, error) {
	at := a.now().UTC()
	snapshot, present, err := a.provider.Current()
	if err != nil {
		state := store.SvitloStateRevoked
		if errors.Is(err, svitloauth.ErrExpiredManifest) {
			state = store.SvitloStateExpired
		}
		if syncErr := a.reconcileTombstoneIfActive(ctx, state, at); syncErr != nil {
			return SvitloAuthorityState{}, syncErr
		}
		return a.stateFromDurable(ctx, true)
	}
	if !present {
		if syncErr := a.reconcileTombstoneIfActive(ctx, store.SvitloStateRevoked, at); syncErr != nil {
			return SvitloAuthorityState{}, syncErr
		}
		return a.stateFromDurable(ctx, true)
	}
	input, err := svitloReconcileInput(snapshot, at)
	if err != nil {
		return SvitloAuthorityState{}, fmt.Errorf("%w: %w", ErrSvitloAuthorityManifest, err)
	}
	head, readErr := store.ReadSvitloAuthorization(ctx, a.db)
	if readErr != nil {
		return SvitloAuthorityState{}, fmt.Errorf("%w: %w", ErrSvitloAuthority, readErr)
	}
	if head.Active && svitloSnapshotMatchesInput(head, input) {
		return svitloStateFromHead(head, true), nil
	}
	if err := a.reconcileWithUncertain(ctx, input); err != nil {
		return SvitloAuthorityState{}, fmt.Errorf("%w: %w", ErrSvitloAuthority, err)
	}
	return a.stateFromDurable(ctx, true)
}

// Verify is the readiness check for the authority reader. It enforces the
// same boundary as every other consumer so readiness never reports a stale or
// revoked grant as usable, and reports only persistence failures.
func (a *SvitloAuthority) Verify(ctx context.Context) error {
	_, err := a.Enforce(ctx)
	return err
}

func (a *SvitloAuthority) reconcileTombstoneIfActive(ctx context.Context, state string, at time.Time) error {
	head, err := store.ReadSvitloAuthorization(ctx, a.db)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrSvitloAuthority, err)
	}
	if !head.Active {
		return nil
	}
	if err := a.reconcileTombstone(ctx, state, at); err != nil {
		return fmt.Errorf("%w: %w", ErrSvitloAuthority, err)
	}
	return nil
}

func (a *SvitloAuthority) stateFromDurable(ctx context.Context, configured bool) (SvitloAuthorityState, error) {
	head, err := store.ReadSvitloAuthorization(ctx, a.db)
	if err != nil {
		return SvitloAuthorityState{}, fmt.Errorf("%w: %w", ErrSvitloAuthority, err)
	}
	return svitloStateFromHead(head, configured), nil
}

func svitloStateFromHead(head store.SvitloAuthorizationSnapshot, configured bool) SvitloAuthorityState {
	state := SvitloAuthorityState{Configured: configured, Active: head.Active}
	if head.Current.Generation > 0 {
		state.Generation = head.Current.Generation
		state.State = head.Current.State
		state.GrantID = head.Current.GrantID
		state.ManifestDigest = head.Current.ManifestDigest
	} else if !configured {
		state.State = "off"
	}
	return state
}

// CurrentSelection reads the single unified current selection for one
// operator scope. Reserved fallback evidence is ineligible on any grant,
// digest, generation, policy, operator or higher-source mismatch, and the
// reader never substitutes evidence from another source.
func (a *SvitloAuthority) CurrentSelection(ctx context.Context, region, operator string) (SvitloSelection, error) {
	state, err := a.Enforce(ctx)
	if err != nil {
		return SvitloSelection{}, err
	}
	liveRevision, operatorGeneration, liveSelected, err := a.liveScopeState(ctx, region, operator)
	if err != nil {
		return SvitloSelection{}, err
	}
	rows, err := a.db.QueryContext(ctx, `
SELECT selection_kind,region_id,operator_id,source_id,endpoint_id,policy_revision,authority_generation,
 grant_generation,grant_id,observation_id,journal_seq,queue,date_label,state,stale,intervals_json,digest,
 fetched_at,published_at,last_seen_at,created_at,unavailable_reason,coverage_version,coverage_digest,coverage_atoms_json
FROM current_schedule_selection WHERE region_id=? AND operator_id=? ORDER BY selection_kind DESC,journal_seq`, region, operator)
	if err != nil {
		return SvitloSelection{}, fmt.Errorf("%w: %w", ErrSvitloAuthority, err)
	}
	defer rows.Close()
	var live *SvitloSelection
	var fallback *SvitloSelection
	for rows.Next() {
		var kind, source, endpoint, grantID, obsID, queue, dateLabel, pubState, intervals, digest, fetched, lastSeen, created, unavailable, coverageDigest, coverageAtoms string
		var stale int
		var policyRevision, authorityGeneration, grantGeneration, journalSeq int64
		var published sql.NullString
		var coverageVersion int
		if err := rows.Scan(&kind, &region, &operator, &source, &endpoint, &policyRevision, &authorityGeneration,
			&grantGeneration, &grantID, &obsID, &journalSeq, &queue, &dateLabel, &pubState, &stale, &intervals, &digest,
			&fetched, &published, &lastSeen, &created, &unavailable, &coverageVersion, &coverageDigest, &coverageAtoms); err != nil {
			return SvitloSelection{}, fmt.Errorf("%w: %w", ErrSvitloAuthority, err)
		}
		pub := SvitloPublication{
			JournalSeq: journalSeq, Queue: queue, DateLabel: dateLabel, State: pubState, Stale: stale == 1,
			IntervalsJSON: intervals, Digest: digest, FetchedAt: fetched, PublishedAt: published,
			LastSeenAt: lastSeen, CreatedAt: created, UnavailableReason: unavailable,
		}
		if kind == "reserved_fallback" {
			coverage, covErr := store.ParseSvitloCoverage(coverageVersion, coverageDigest, coverageAtoms)
			if covErr != nil {
				return SvitloSelection{}, fmt.Errorf("%w: %w", ErrSvitloAuthority, covErr)
			}
			pub.Coverage = coverage
			// Fence against the effective head read at this boundary.
			if !state.Active || grantGeneration != state.Generation || grantID != state.GrantID ||
				state.ManifestDigest == "" || policyRevision != liveRevision ||
				authorityGeneration != operatorGeneration || liveSelected {
				continue
			}
			if fallback == nil {
				fallback = &SvitloSelection{
					RegionID: region, OperatorID: operator, Selected: true, Kind: kind,
					SourceID: source, EndpointID: endpoint, PolicyRevision: policyRevision,
					OperatorGeneration: authorityGeneration, GrantGeneration: grantGeneration,
					GrantID: grantID, ManifestDigest: state.ManifestDigest, ObservationID: obsID,
				}
			}
			fallback.Publications = append(fallback.Publications, pub)
			continue
		}
		if live == nil {
			live = &SvitloSelection{
				RegionID: region, OperatorID: operator, Selected: true, Kind: kind,
				SourceID: source, EndpointID: endpoint, PolicyRevision: policyRevision,
				OperatorGeneration: authorityGeneration, ObservationID: obsID,
			}
		}
		live.Publications = append(live.Publications, pub)
	}
	if err := rows.Err(); err != nil {
		return SvitloSelection{}, fmt.Errorf("%w: %w", ErrSvitloAuthority, err)
	}
	// Live selection always wins; reserved fallback never fills live gaps or
	// survives a higher-source return.
	if live != nil {
		return *live, nil
	}
	if fallback != nil {
		return *fallback, nil
	}
	reason := "no_selection"
	if !state.Active {
		reason = state.State
		if reason == "" || reason == "active" {
			reason = "revoked"
		}
	}
	return SvitloSelection{RegionID: region, OperatorID: operator, Reason: reason}, nil
}

func (a *SvitloAuthority) liveScopeState(ctx context.Context, region, operator string) (revision, generation int64, liveSelected bool, err error) {
	err = a.db.QueryRowContext(ctx, `SELECT v.revision,coalesce(p.generation,0),
 EXISTS(SELECT 1 FROM current_schedule_selection s WHERE s.selection_kind='live' AND s.region_id=? AND s.operator_id=?)
FROM regional_policy_revision v LEFT JOIN operator_policy p ON p.region_id=v.region_id AND p.operator_id=?
WHERE v.region_id=?`, region, operator, operator, region).Scan(&revision, &generation, &liveSelected)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, 0, false, nil
	}
	if err != nil {
		return 0, 0, false, fmt.Errorf("%w: %w", ErrSvitloAuthority, err)
	}
	return revision, generation, liveSelected, nil
}

// Scope reports reserved fallback authorization and eligibility for one
// operator scope, including expiry, grant/scope/policy/operator generations and
// higher-source selection. Historical activation rows never gate eligibility;
// fenced selection views exclude them until a fresh observation replaces them.
func (a *SvitloAuthority) Scope(ctx context.Context, region, operator string) (SvitloScopeAuthority, error) {
	state, err := a.Enforce(ctx)
	if err != nil {
		return SvitloScopeAuthority{}, err
	}
	out := SvitloScopeAuthority{RegionID: region, OperatorID: operator, GrantGeneration: state.Generation}
	if !state.Active {
		out.Reason = state.State
		if out.Reason == "" || out.Reason == "active" {
			out.Reason = "off"
		}
		return out, nil
	}
	var enabled int
	var revision, generation int64
	err = a.db.QueryRowContext(ctx, `SELECT r.enabled,v.revision,coalesce(p.generation,0)
FROM regions r JOIN regional_policy_revision v ON v.region_id=r.id
LEFT JOIN operator_policy p ON p.region_id=r.id AND p.operator_id=? WHERE r.id=?`, operator, region).Scan(&enabled, &revision, &generation)
	if errors.Is(err, sql.ErrNoRows) {
		out.Reason = "scope_missing"
		return out, nil
	}
	if err != nil {
		return SvitloScopeAuthority{}, fmt.Errorf("%w: %w", ErrSvitloAuthority, err)
	}
	out.PolicyRevision, out.OperatorGeneration = revision, generation
	if enabled != 1 {
		out.Reason = "region_disabled"
		return out, nil
	}
	var profileDigest string
	err = a.db.QueryRowContext(ctx, `SELECT endpoint_id,profile_digest FROM svitlo_route_scopes
WHERE generation=? AND region_id=? AND operator_id=?`, state.Generation, region, operator).Scan(&out.EndpointID, &profileDigest)
	if errors.Is(err, sql.ErrNoRows) {
		out.Reason = "scope_not_authorized"
		return out, nil
	}
	if err != nil {
		return SvitloScopeAuthority{}, fmt.Errorf("%w: %w", ErrSvitloAuthority, err)
	}
	out.ProfileDigest = profileDigest
	// Expiry must be re-checked against the exact reader clock as well as the
	// provider, so a grant that expired between reads is ineligible immediately.
	head, readErr := store.ReadSvitloAuthorization(ctx, a.db)
	if readErr != nil {
		return SvitloScopeAuthority{}, fmt.Errorf("%w: %w", ErrSvitloAuthority, readErr)
	}
	if !head.Active || head.Current.Generation != state.Generation {
		out.Reason = "generation_mismatch"
		return out, nil
	}
	now := a.now().UTC()
	if now.Before(head.Current.NotBefore) || !now.Before(head.Current.ExpiresAt) {
		out.Reason = "expired"
		return out, nil
	}
	out.Authorized = true
	_, _, liveSelected, err := a.liveScopeState(ctx, region, operator)
	if err != nil {
		return SvitloScopeAuthority{}, err
	}
	if liveSelected {
		out.Reason = "higher_source_selected"
		return out, nil
	}
	out.Eligible = true
	out.Reason = "eligible"
	return out, nil
}

// svitloSnapshotMatchesInput reports whether the durable head already records
// the exact validated snapshot and scope set without advancing generation.
func svitloSnapshotMatchesInput(head store.SvitloAuthorizationSnapshot, input store.SvitloReconcileInput) bool {
	if !head.Active || input.Grant == nil || head.Current.SvitloGrant == (store.SvitloGrant{}) {
		return false
	}
	if !svitloGrantMatches(head.Current.SvitloGrant, *input.Grant) || head.Current.State != store.SvitloStateActive {
		return false
	}
	if !svitloScopesMatch(head.Scopes, input.Scopes) || !svitloBindingsMatch(head.Bindings, input.Bindings) {
		return false
	}
	return true
}

func svitloHeadMatchesInput(head store.SvitloAuthorizationSnapshot, input store.SvitloReconcileInput) bool {
	if input.Grant != nil {
		return svitloSnapshotMatchesInput(head, input)
	}
	state := input.TombstoneState
	if state == "" {
		state = store.SvitloStateRevoked
	}
	if head.Current.Generation == 0 {
		return true
	}
	return !head.Active && head.Current.State == state
}

func svitloGrantMatches(a, b store.SvitloGrant) bool {
	return a.GrantID == b.GrantID && a.Issuer == b.Issuer &&
		a.ManifestDigest == b.ManifestDigest && a.ProfileDigest == b.ProfileDigest &&
		a.EvidenceDigest == b.EvidenceDigest && a.TermsRef == b.TermsRef &&
		a.IssuedAt.Equal(b.IssuedAt) && a.NotBefore.Equal(b.NotBefore) && a.ExpiresAt.Equal(b.ExpiresAt) &&
		a.RegionalRequestsPerHour == b.RegionalRequestsPerHour && a.GlobalRequestsPerHour == b.GlobalRequestsPerHour &&
		a.MinIntervalSeconds == b.MinIntervalSeconds && a.RegionalConcurrency == b.RegionalConcurrency &&
		a.GlobalConcurrency == b.GlobalConcurrency && a.MaxResponseHeaderBytes == b.MaxResponseHeaderBytes &&
		a.MaxResponseHeaderFields == b.MaxResponseHeaderFields && a.MetadataRetentionDays == b.MetadataRetentionDays &&
		a.AttestAutomatedAccess == b.AttestAutomatedAccess && a.AttestRetention == b.AttestRetention &&
		a.AttestUnattributedUse == b.AttestUnattributedUse
}

func svitloScopesMatch(a, b []store.SvitloRouteScope) bool {
	if len(a) != len(b) {
		return false
	}
	ac := append([]store.SvitloRouteScope(nil), a...)
	bc := append([]store.SvitloRouteScope(nil), b...)
	sort.Slice(ac, func(i, j int) bool {
		return ac[i].RegionID+ac[i].OperatorID+ac[i].ProfileDigest < ac[j].RegionID+ac[j].OperatorID+ac[j].ProfileDigest
	})
	sort.Slice(bc, func(i, j int) bool {
		return bc[i].RegionID+bc[i].OperatorID+bc[i].ProfileDigest < bc[j].RegionID+bc[j].OperatorID+bc[j].ProfileDigest
	})
	for i := range ac {
		if ac[i].RegionID != bc[i].RegionID || ac[i].OperatorID != bc[i].OperatorID ||
			ac[i].EndpointID != bc[i].EndpointID || ac[i].ProfileDigest != bc[i].ProfileDigest {
			return false
		}
	}
	return true
}

func svitloBindingsMatch(a, b []store.SvitloRouteBinding) bool {
	if len(a) != len(b) {
		return false
	}
	ac := append([]store.SvitloRouteBinding(nil), a...)
	bc := append([]store.SvitloRouteBinding(nil), b...)
	less := func(s []store.SvitloRouteBinding, i, j int) bool {
		return s[i].RegionID+s[i].OperatorID+s[i].EndpointID+s[i].ExternalID+s[i].QueueKey <
			s[j].RegionID+s[j].OperatorID+s[j].EndpointID+s[j].ExternalID+s[j].QueueKey
	}
	sort.Slice(ac, func(i, j int) bool { return less(ac, i, j) })
	sort.Slice(bc, func(i, j int) bool { return less(bc, i, j) })
	for i := range ac {
		if ac[i].RegionID != bc[i].RegionID || ac[i].OperatorID != bc[i].OperatorID ||
			ac[i].EndpointID != bc[i].EndpointID || ac[i].ExternalID != bc[i].ExternalID ||
			ac[i].QueueKey != bc[i].QueueKey {
			return false
		}
	}
	return true
}

// svitloReconcileInput converts a validated manifest snapshot into the durable
// bounded authorization request. Derived digests never include manifest text.
func svitloReconcileInput(snapshot svitloauth.Snapshot, at time.Time) (store.SvitloReconcileInput, error) {
	if snapshot.Digest == "" || len(snapshot.Grant.Scopes) == 0 || len(snapshot.Grant.EvidenceDigests) == 0 {
		return store.SvitloReconcileInput{}, svitloauth.ErrInvalidManifest
	}
	grant := snapshot.Grant
	evidence := append([]string(nil), grant.EvidenceDigests...)
	sort.Strings(evidence)
	profiles := make([]string, 0, len(grant.Scopes))
	scopes := make([]store.SvitloRouteScope, 0, len(grant.Scopes))
	bindings := make([]store.SvitloRouteBinding, 0)
	for _, scope := range grant.Scopes {
		endpointID, ok := svitloEndpointID(scope.Region, scope.Operator)
		if !ok {
			return store.SvitloReconcileInput{}, svitloauth.ErrManifestScope
		}
		profiles = append(profiles, scope.ProfileDigest)
		scopes = append(scopes, store.SvitloRouteScope{
			RegionID: scope.Region, OperatorID: scope.Operator,
			EndpointID: endpointID, ProfileDigest: scope.ProfileDigest,
		})
		for _, binding := range scope.QueueBindings {
			bindings = append(bindings, store.SvitloRouteBinding{
				RegionID: scope.Region, OperatorID: scope.Operator,
				EndpointID: endpointID, ExternalID: binding.ExternalID, QueueKey: binding.QueueKey,
			})
		}
	}
	sort.Strings(profiles)
	profileDigest := svitloAggregateDigest("svitlo-profiles", profiles)
	out := store.SvitloReconcileInput{
		Grant: &store.SvitloGrant{
			GrantID: grant.GrantID, Issuer: grant.Issuer,
			ManifestDigest: snapshot.Digest, ProfileDigest: profileDigest,
			EvidenceDigest: evidence[0], TermsRef: grant.TermsRef,
			IssuedAt: grant.IssuedAt, NotBefore: grant.NotBefore, ExpiresAt: grant.ExpiresAt,
			RegionalRequestsPerHour: grant.Limits.RegionalRequestsPerHour,
			GlobalRequestsPerHour:   grant.Limits.GlobalRequestsPerHour,
			MinIntervalSeconds:      grant.Limits.MinIntervalSeconds,
			RegionalConcurrency:     grant.Limits.RegionalConcurrency,
			GlobalConcurrency:       grant.Limits.GlobalConcurrency,
			MaxResponseHeaderBytes:  grant.Limits.MaxResponseHeaderBytes,
			MaxResponseHeaderFields: grant.Limits.MaxResponseHeaderFields,
			MetadataRetentionDays:   grant.Limits.MetadataRetentionDays,
			AttestAutomatedAccess:   grant.Attestations.AutomatedAccess,
			AttestRetention:         grant.Attestations.Retention,
			AttestUnattributedUse:   grant.Attestations.UnattributedTelegramUse,
		},
		Scopes:   scopes,
		Bindings: bindings,
		At:       at,
	}
	return out, nil
}

// svitloEndpointID maps an approved region/operator scope to the store's fixed
// endpoint identifier; manifest scope.Endpoint is the approved page URL.
func svitloEndpointID(region, operator string) (string, bool) {
	switch region + "/" + operator {
	case "mykolaiv/mykolaivoblenergo":
		return "mykolaiv", true
	case "dnipro/dnem":
		return "dnipro", true
	case "dnipro/tsek":
		return "dnipro-cek", true
	case "odesa/dtek-odesa":
		return "odesa", true
	default:
		return "", false
	}
}

func svitloAggregateDigest(domain string, values []string) string {
	h := sha256.New()
	h.Write([]byte(domain))
	for _, value := range values {
		fmt.Fprintf(h, "\n%d:%s", len(value), value)
	}
	return hex.EncodeToString(h.Sum(nil))
}
