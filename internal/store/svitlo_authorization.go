package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
)

const (
	SvitloStateActive  = "active"
	SvitloStateRevoked = "revoked"
	SvitloStateExpired = "expired"
)

// SvitloGrant is the reviewed, bounded deployment manifest data persisted with
// one authorization generation. It contains no file content or free text.
type SvitloGrant struct {
	GrantID, Issuer                                               string
	ManifestDigest, ProfileDigest, EvidenceDigest, TermsRef       string
	IssuedAt, NotBefore, ExpiresAt                                time.Time
	RegionalRequestsPerHour, GlobalRequestsPerHour                int
	MinIntervalSeconds                                            int
	RegionalConcurrency, GlobalConcurrency                        int
	MaxResponseHeaderBytes, MaxResponseHeaderFields               int
	MetadataRetentionDays                                         int
	AttestAutomatedAccess, AttestRetention, AttestUnattributedUse bool
}

// SvitloRouteScope declares one eligible reserved operator route scope.
type SvitloRouteScope struct {
	Generation    int64
	RegionID      string
	OperatorID    string
	EndpointID    string
	ProfileDigest string
}

// SvitloRouteBinding maps one exact external page identity to a durable queue.
type SvitloRouteBinding struct {
	Generation int64
	RegionID   string
	OperatorID string
	EndpointID string
	ExternalID string
	QueueKey   string
}

// SvitloAuthorization is one append-only authorization generation or tombstone.
type SvitloAuthorization struct {
	Generation int64
	State      string
	SvitloGrant
	RecordedAt time.Time
}

// SvitloReconcileInput supplies either an active validated grant or an absence
// tombstone. A nil Grant with no existing head performs no write.
type SvitloReconcileInput struct {
	Grant          *SvitloGrant
	Scopes         []SvitloRouteScope
	Bindings       []SvitloRouteBinding
	TombstoneState string
	At             time.Time
}

// SvitloAuthorizationSnapshot is the durable current head plus its exact
// scopes, bindings, and all retained generations/tombstones.
type SvitloAuthorizationSnapshot struct {
	Current     SvitloAuthorization
	Active      bool
	Scopes      []SvitloRouteScope
	Bindings    []SvitloRouteBinding
	Generations []SvitloAuthorization
}

func svitloDigestValid(v string) bool {
	if len(v) != 64 {
		return false
	}
	for _, c := range v {
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func svitloTextBound(v string, max int) bool {
	return v != "" && v == strings.TrimSpace(v) && len([]byte(v)) <= max
}

func svitloScopeEndpoint(region, operator string) (string, bool) {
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

func validateSvitloGrant(g SvitloGrant, at time.Time) error {
	if !svitloTextBound(g.GrantID, 128) || !svitloTextBound(g.Issuer, 256) || !svitloTextBound(g.TermsRef, 256) {
		return ErrSvitloAuthorization
	}
	if !svitloDigestValid(g.ManifestDigest) || !svitloDigestValid(g.ProfileDigest) || !svitloDigestValid(g.EvidenceDigest) {
		return ErrSvitloAuthorization
	}
	if g.IssuedAt.IsZero() || g.NotBefore.IsZero() || g.ExpiresAt.IsZero() || at.IsZero() {
		return ErrSvitloAuthorization
	}
	g.IssuedAt, g.NotBefore, g.ExpiresAt, at = g.IssuedAt.UTC(), g.NotBefore.UTC(), g.ExpiresAt.UTC(), at.UTC()
	if !g.ExpiresAt.After(g.IssuedAt) || g.ExpiresAt.Sub(g.IssuedAt) > 90*24*time.Hour || !g.ExpiresAt.After(g.NotBefore) {
		return ErrSvitloAuthorization
	}
	if at.Before(g.NotBefore) || !at.Before(g.ExpiresAt) {
		return ErrSvitloAuthorization
	}
	if g.RegionalRequestsPerHour < 0 || g.RegionalRequestsPerHour > 12 ||
		g.GlobalRequestsPerHour < 0 || g.GlobalRequestsPerHour > 36 ||
		g.MinIntervalSeconds < 60 || g.MinIntervalSeconds > 3600 ||
		g.RegionalConcurrency < 0 || g.RegionalConcurrency > 1 ||
		g.GlobalConcurrency < 0 || g.GlobalConcurrency > 3 ||
		g.MaxResponseHeaderBytes < 0 || g.MaxResponseHeaderBytes > 32768 ||
		g.MaxResponseHeaderFields < 0 || g.MaxResponseHeaderFields > 64 ||
		g.MetadataRetentionDays < 1 || g.MetadataRetentionDays > 30 {
		return ErrSvitloAuthorization
	}
	return nil
}

func normalizeSvitloScopes(scopes []SvitloRouteScope) ([]SvitloRouteScope, error) {
	seen := make(map[[4]string]struct{}, len(scopes))
	out := make([]SvitloRouteScope, 0, len(scopes))
	for _, s := range scopes {
		expected, ok := svitloScopeEndpoint(s.RegionID, s.OperatorID)
		if !ok || s.EndpointID != expected || !svitloDigestValid(s.ProfileDigest) {
			return nil, ErrSvitloAuthorization
		}
		key := [4]string{s.RegionID, s.OperatorID, s.EndpointID, s.ProfileDigest}
		if _, exists := seen[key]; exists {
			return nil, ErrSvitloAuthorization
		}
		seen[key] = struct{}{}
		s.Generation = 0
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.RegionID != b.RegionID {
			return a.RegionID < b.RegionID
		}
		if a.OperatorID != b.OperatorID {
			return a.OperatorID < b.OperatorID
		}
		if a.EndpointID != b.EndpointID {
			return a.EndpointID < b.EndpointID
		}
		return a.ProfileDigest < b.ProfileDigest
	})
	return out, nil
}

func normalizeSvitloBindings(bindings []SvitloRouteBinding, scopes []SvitloRouteScope) ([]SvitloRouteBinding, error) {
	scopeSet := make(map[[3]string]struct{}, len(scopes))
	for _, s := range scopes {
		scopeSet[[3]string{s.RegionID, s.OperatorID, s.EndpointID}] = struct{}{}
	}
	seenExternal := make(map[[4]string]struct{}, len(bindings))
	seenQueue := make(map[[3]string]string, len(bindings))
	out := make([]SvitloRouteBinding, 0, len(bindings))
	for _, b := range bindings {
		if _, ok := scopeSet[[3]string{b.RegionID, b.OperatorID, b.EndpointID}]; !ok {
			return nil, ErrSvitloAuthorization
		}
		if !svitloTextBound(b.ExternalID, 64) || !svitloTextBound(b.QueueKey, 64) {
			return nil, ErrSvitloAuthorization
		}
		extKey := [4]string{b.RegionID, b.OperatorID, b.EndpointID, b.ExternalID}
		if _, exists := seenExternal[extKey]; exists {
			return nil, ErrSvitloAuthorization
		}
		seenExternal[extKey] = struct{}{}
		qKey := [3]string{b.RegionID, b.OperatorID, b.QueueKey}
		if prev, exists := seenQueue[qKey]; exists && prev != b.EndpointID {
			return nil, ErrSvitloAuthorization
		}
		seenQueue[qKey] = b.EndpointID
		b.Generation = 0
		out = append(out, b)
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.RegionID != b.RegionID {
			return a.RegionID < b.RegionID
		}
		if a.OperatorID != b.OperatorID {
			return a.OperatorID < b.OperatorID
		}
		if a.EndpointID != b.EndpointID {
			return a.EndpointID < b.EndpointID
		}
		if a.ExternalID != b.ExternalID {
			return a.ExternalID < b.ExternalID
		}
		return a.QueueKey < b.QueueKey
	})
	return out, nil
}

func svitloTimeText(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }
func parseSvitloTime(v string) (time.Time, error) {
	t, err := time.Parse(time.RFC3339Nano, v)
	if err != nil {
		return time.Time{}, err
	}
	return t.UTC(), nil
}

func svitloAuthEqual(a, b SvitloAuthorization) bool {
	return a.Generation == b.Generation && a.State == b.State &&
		a.GrantID == b.GrantID && a.Issuer == b.Issuer &&
		a.ManifestDigest == b.ManifestDigest && a.ProfileDigest == b.ProfileDigest &&
		a.EvidenceDigest == b.EvidenceDigest && a.TermsRef == b.TermsRef &&
		a.IssuedAt.Equal(b.IssuedAt) && a.NotBefore.Equal(b.NotBefore) && a.ExpiresAt.Equal(b.ExpiresAt) &&
		a.RegionalRequestsPerHour == b.RegionalRequestsPerHour && a.GlobalRequestsPerHour == b.GlobalRequestsPerHour &&
		a.MinIntervalSeconds == b.MinIntervalSeconds && a.RegionalConcurrency == b.RegionalConcurrency &&
		a.GlobalConcurrency == b.GlobalConcurrency && a.MaxResponseHeaderBytes == b.MaxResponseHeaderBytes &&
		a.MaxResponseHeaderFields == b.MaxResponseHeaderFields && a.MetadataRetentionDays == b.MetadataRetentionDays &&
		a.AttestAutomatedAccess == b.AttestAutomatedAccess && a.AttestRetention == b.AttestRetention &&
		a.AttestUnattributedUse == b.AttestUnattributedUse && a.RecordedAt.Equal(b.RecordedAt)
}

func svitloGrantEqual(a, b SvitloGrant) bool {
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

func svitloScopesEqual(a, b []SvitloRouteScope) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].RegionID != b[i].RegionID || a[i].OperatorID != b[i].OperatorID ||
			a[i].EndpointID != b[i].EndpointID || a[i].ProfileDigest != b[i].ProfileDigest {
			return false
		}
	}
	return true
}

func svitloBindingsEqual(a, b []SvitloRouteBinding) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].RegionID != b[i].RegionID || a[i].OperatorID != b[i].OperatorID ||
			a[i].EndpointID != b[i].EndpointID || a[i].ExternalID != b[i].ExternalID ||
			a[i].QueueKey != b[i].QueueKey {
			return false
		}
	}
	return true
}

// ReconcileSvitloAuthorization atomically installs a new active authorized
// generation/scopes/bindings or a revocation/expiry tombstone. An identical
// active reconcile is a no-op. On ErrUncertainCommit callers must reopen and
// read the head before retrying.
func ReconcileSvitloAuthorization(ctx context.Context, db *sql.DB, in SvitloReconcileInput) (out SvitloAuthorization, err error) {
	if in.At.IsZero() {
		return out, ErrSvitloAuthorization
	}
	at := in.At.UTC()
	var grant SvitloGrant
	var scopes []SvitloRouteScope
	var bindings []SvitloRouteBinding
	if in.Grant != nil {
		grant = *in.Grant
		grant.IssuedAt, grant.NotBefore, grant.ExpiresAt = grant.IssuedAt.UTC(), grant.NotBefore.UTC(), grant.ExpiresAt.UTC()
		if err := validateSvitloGrant(grant, at); err != nil {
			return out, err
		}
		scopes, err = normalizeSvitloScopes(in.Scopes)
		if err != nil {
			return out, err
		}
		bindings, err = normalizeSvitloBindings(in.Bindings, scopes)
		if err != nil {
			return out, err
		}
	} else {
		state := in.TombstoneState
		if state == "" {
			state = SvitloStateRevoked
		}
		if state != SvitloStateRevoked && state != SvitloStateExpired {
			return out, ErrSvitloAuthorization
		}
		in.TombstoneState = state
	}
	err = WithTx(ctx, db, func(tx *sql.Tx) error {
		// Serialize reconciles and other reserved writes.
		if _, err := tx.ExecContext(ctx, `UPDATE svitlo_authorization_head SET updated_at=updated_at WHERE id=1`); err != nil {
			return fmt.Errorf("lock svitlo authorization: %w", Translate(err))
		}
		head, present, err := readSvitloHeadTx(ctx, tx)
		if err != nil {
			return err
		}
		if in.Grant == nil {
			if !present {
				return nil
			}
			if head.State != SvitloStateActive {
				out = head
				return nil
			}
			next := head
			next.Generation = head.Generation + 1
			next.State = in.TombstoneState
			next.RecordedAt = at
			if err := insertSvitloGenerationTx(ctx, tx, next); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, `UPDATE svitlo_authorization_head SET generation=?,updated_at=? WHERE id=1`, next.Generation, svitloTimeText(at)); err != nil {
				return fmt.Errorf("advance svitlo authorization head: %w", Translate(err))
			}
			out = next
			return nil
		}
		if present && head.State == SvitloStateActive && svitloGrantEqual(head.SvitloGrant, grant) {
			existingScopes, existingBindings, err := readSvitloScopeSetTx(ctx, tx, head.Generation)
			if err != nil {
				return err
			}
			if svitloScopesEqual(existingScopes, scopes) && svitloBindingsEqual(existingBindings, bindings) {
				out = head
				return nil
			}
		}
		next := SvitloAuthorization{Generation: 1, State: SvitloStateActive, SvitloGrant: grant, RecordedAt: at}
		if present {
			next.Generation = head.Generation + 1
		}
		if err := insertSvitloGenerationTx(ctx, tx, next); err != nil {
			return err
		}
		for _, s := range scopes {
			if _, err := tx.ExecContext(ctx, `INSERT INTO svitlo_route_scopes(generation,region_id,operator_id,endpoint_id,profile_digest) VALUES(?,?,?,?,?)`,
				next.Generation, s.RegionID, s.OperatorID, s.EndpointID, s.ProfileDigest); err != nil {
				return fmt.Errorf("install svitlo route scope: %w", Translate(err))
			}
		}
		for _, b := range bindings {
			if _, err := tx.ExecContext(ctx, `INSERT INTO svitlo_route_bindings(generation,region_id,operator_id,endpoint_id,external_id,queue_key) VALUES(?,?,?,?,?,?)`,
				next.Generation, b.RegionID, b.OperatorID, b.EndpointID, b.ExternalID, b.QueueKey); err != nil {
				return fmt.Errorf("install svitlo route binding: %w", Translate(err))
			}
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO svitlo_authorization_head(id,generation,updated_at) VALUES(1,?,?) ON CONFLICT(id) DO UPDATE SET generation=excluded.generation,updated_at=excluded.updated_at`,
			next.Generation, svitloTimeText(at)); err != nil {
			return fmt.Errorf("advance svitlo authorization head: %w", Translate(err))
		}
		out = next
		return nil
	})
	if err != nil {
		return SvitloAuthorization{}, err
	}
	return out, nil
}

const svitloGenerationColumns = `generation,grant_id,issuer,state,manifest_digest,profile_digest,evidence_digest,terms_ref,issued_at,not_before,expires_at,regional_requests_per_hour,global_requests_per_hour,min_interval_seconds,regional_concurrency,global_concurrency,max_response_header_bytes,max_response_header_fields,metadata_retention_days,attest_automated_access,attest_retention,attest_unattributed_use,recorded_at`

func scanSvitloAuthorization(scan func(...any) error) (SvitloAuthorization, error) {
	var a SvitloAuthorization
	var issued, notBefore, expires, recorded string
	var attestedAuto, attestedRetention, attestedUse int
	if err := scan(&a.Generation, &a.GrantID, &a.Issuer, &a.State, &a.ManifestDigest, &a.ProfileDigest, &a.EvidenceDigest, &a.TermsRef,
		&issued, &notBefore, &expires, &a.RegionalRequestsPerHour, &a.GlobalRequestsPerHour, &a.MinIntervalSeconds,
		&a.RegionalConcurrency, &a.GlobalConcurrency, &a.MaxResponseHeaderBytes, &a.MaxResponseHeaderFields,
		&a.MetadataRetentionDays, &attestedAuto, &attestedRetention, &attestedUse, &recorded); err != nil {
		return SvitloAuthorization{}, err
	}
	var err error
	if a.IssuedAt, err = parseSvitloTime(issued); err != nil {
		return SvitloAuthorization{}, err
	}
	if a.NotBefore, err = parseSvitloTime(notBefore); err != nil {
		return SvitloAuthorization{}, err
	}
	if a.ExpiresAt, err = parseSvitloTime(expires); err != nil {
		return SvitloAuthorization{}, err
	}
	if a.RecordedAt, err = parseSvitloTime(recorded); err != nil {
		return SvitloAuthorization{}, err
	}
	a.AttestAutomatedAccess = attestedAuto == 1
	a.AttestRetention = attestedRetention == 1
	a.AttestUnattributedUse = attestedUse == 1
	return a, nil
}

func readSvitloHeadTx(ctx context.Context, tx *sql.Tx) (SvitloAuthorization, bool, error) {
	qualified := strings.ReplaceAll(svitloGenerationColumns, ",", ",g.")
	row := tx.QueryRowContext(ctx, `SELECT g.`+qualified+` FROM svitlo_authorization_head h JOIN svitlo_authorization_generations g ON g.generation=h.generation WHERE h.id=1`)
	a, err := scanSvitloAuthorization(row.Scan)
	if errors.Is(err, sql.ErrNoRows) {
		return SvitloAuthorization{}, false, nil
	}
	if err != nil {
		return SvitloAuthorization{}, false, fmt.Errorf("read svitlo authorization head: %w", Translate(err))
	}
	return a, true, nil
}

func insertSvitloGenerationTx(ctx context.Context, tx *sql.Tx, a SvitloAuthorization) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO svitlo_authorization_generations(`+svitloGenerationColumns+`) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		a.Generation, a.GrantID, a.Issuer, a.State, a.ManifestDigest, a.ProfileDigest, a.EvidenceDigest, a.TermsRef,
		svitloTimeText(a.IssuedAt), svitloTimeText(a.NotBefore), svitloTimeText(a.ExpiresAt),
		a.RegionalRequestsPerHour, a.GlobalRequestsPerHour, a.MinIntervalSeconds,
		a.RegionalConcurrency, a.GlobalConcurrency, a.MaxResponseHeaderBytes, a.MaxResponseHeaderFields,
		a.MetadataRetentionDays, boolInt(a.AttestAutomatedAccess), boolInt(a.AttestRetention), boolInt(a.AttestUnattributedUse),
		svitloTimeText(a.RecordedAt))
	if err != nil {
		return fmt.Errorf("record svitlo authorization generation: %w", Translate(err))
	}
	return nil
}

func readSvitloScopeSetTx(ctx context.Context, tx *sql.Tx, generation int64) (scopes []SvitloRouteScope, bindings []SvitloRouteBinding, err error) {
	rows, err := tx.QueryContext(ctx, `SELECT generation,region_id,operator_id,endpoint_id,profile_digest FROM svitlo_route_scopes WHERE generation=? ORDER BY region_id,operator_id,endpoint_id,profile_digest`, generation)
	if err != nil {
		return nil, nil, fmt.Errorf("read svitlo route scopes: %w", Translate(err))
	}
	for rows.Next() {
		var s SvitloRouteScope
		if err = rows.Scan(&s.Generation, &s.RegionID, &s.OperatorID, &s.EndpointID, &s.ProfileDigest); err != nil {
			_ = rows.Close()
			return nil, nil, err
		}
		scopes = append(scopes, s)
	}
	err = errors.Join(err, rows.Err(), rows.Close())
	if err != nil {
		return nil, nil, fmt.Errorf("read svitlo route scopes: %w", err)
	}
	rows, err = tx.QueryContext(ctx, `SELECT generation,region_id,operator_id,endpoint_id,external_id,queue_key FROM svitlo_route_bindings WHERE generation=? ORDER BY region_id,operator_id,endpoint_id,external_id,queue_key`, generation)
	if err != nil {
		return nil, nil, fmt.Errorf("read svitlo route bindings: %w", Translate(err))
	}
	for rows.Next() {
		var b SvitloRouteBinding
		if err = rows.Scan(&b.Generation, &b.RegionID, &b.OperatorID, &b.EndpointID, &b.ExternalID, &b.QueueKey); err != nil {
			_ = rows.Close()
			return nil, nil, err
		}
		bindings = append(bindings, b)
	}
	err = errors.Join(err, rows.Err(), rows.Close())
	if err != nil {
		return nil, nil, fmt.Errorf("read svitlo route bindings: %w", err)
	}
	return scopes, bindings, nil
}

// ReadSvitloAuthorization reads the current head, its exact scopes/bindings,
// and all retained generations including revoked/expired tombstones.
func ReadSvitloAuthorization(ctx context.Context, db *sql.DB) (out SvitloAuthorizationSnapshot, err error) {
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return out, fmt.Errorf("begin svitlo authorization read: %w", err)
	}
	defer func() {
		err = errors.Join(err, rollback(tx))
		if err != nil {
			out = SvitloAuthorizationSnapshot{}
		}
	}()
	head, present, err := readSvitloHeadTx(ctx, tx)
	if err != nil {
		return out, err
	}
	if present {
		out.Current = head
		out.Active = head.State == SvitloStateActive
		out.Scopes, out.Bindings, err = readSvitloScopeSetTx(ctx, tx, head.Generation)
		if err != nil {
			return out, err
		}
	}
	rows, err := tx.QueryContext(ctx, `SELECT `+svitloGenerationColumns+` FROM svitlo_authorization_generations ORDER BY generation`)
	if err != nil {
		return out, fmt.Errorf("read svitlo authorization generations: %w", Translate(err))
	}
	for rows.Next() {
		a, scanErr := scanSvitloAuthorization(rows.Scan)
		if scanErr != nil {
			_ = rows.Close()
			return out, fmt.Errorf("read svitlo authorization generation: %w", scanErr)
		}
		out.Generations = append(out.Generations, a)
	}
	if err = errors.Join(rows.Err(), rows.Close()); err != nil {
		return out, fmt.Errorf("read svitlo authorization generations: %w", err)
	}
	return out, nil
}

// checkSvitloFenceTx validates the exact active authorization, reserved scope,
// policy revision and operator generation for a fenced reserved write.
func checkSvitloFenceTx(ctx context.Context, tx *sql.Tx, grantGeneration, policyRevision, operatorGeneration int64, region, operator, endpoint string, at time.Time) error {
	if grantGeneration <= 0 || policyRevision <= 0 || operatorGeneration <= 0 || at.IsZero() {
		return ErrSvitloFence
	}
	var headGeneration int64
	var state, expires, notBefore string
	err := tx.QueryRowContext(ctx, `SELECT h.generation,g.state,g.expires_at,g.not_before
 FROM svitlo_authorization_head h JOIN svitlo_authorization_generations g ON g.generation=h.generation WHERE h.id=1`).Scan(&headGeneration, &state, &expires, &notBefore)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrSvitloFence
	}
	if err != nil {
		return fmt.Errorf("read svitlo fence head: %w", Translate(err))
	}
	if headGeneration != grantGeneration || state != SvitloStateActive {
		return ErrSvitloFence
	}
	notBeforeAt, err1 := parseSvitloTime(notBefore)
	expiresAt, err2 := parseSvitloTime(expires)
	if err1 != nil || err2 != nil || at.UTC().Before(notBeforeAt) || !at.UTC().Before(expiresAt) {
		return ErrSvitloFence
	}
	var enabled int
	err = tx.QueryRowContext(ctx, `SELECT 1 FROM regions r JOIN svitlo_route_scopes s ON s.region_id=r.id AND s.operator_id=? AND s.endpoint_id=? AND s.generation=? WHERE r.id=? AND r.enabled=1`, operator, endpoint, grantGeneration, region).Scan(&enabled)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrSvitloScope
	}
	if err != nil {
		return fmt.Errorf("read svitlo scope fence: %w", Translate(err))
	}
	var revision, generation int64
	err = tx.QueryRowContext(ctx, `SELECT v.revision,p.generation FROM regional_policy_revision v JOIN operator_policy p ON p.region_id=v.region_id WHERE v.region_id=? AND p.operator_id=?`, region, operator).Scan(&revision, &generation)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrSvitloFence
	}
	if err != nil {
		return fmt.Errorf("read svitlo policy fence: %w", Translate(err))
	}
	if revision != policyRevision || generation != operatorGeneration {
		return ErrSvitloFence
	}
	return nil
}
