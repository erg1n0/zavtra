// Package svitloauth loads and validates the deployment-local Svitlo fallback
// approval manifest. Production authority comes only from a trusted regular
// file; absence keeps the reserved fallback off.
package svitloauth

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"energy-mk/internal/apperr"
	"energy-mk/internal/source/svitlo"
)

const (
	// ManifestVersion is the only accepted manifest schema version.
	ManifestVersion = 1
	// MaxManifestBytes bounds the entire manifest file.
	MaxManifestBytes = 64 * 1024

	// Hard adapter ceilings. A manifest can only narrow these values.
	MaxRegionalRequestsPerHour = 12
	MaxGlobalRequestsPerHour   = 36
	MaxRegionalConcurrency     = 1
	MaxGlobalConcurrency       = 3
	MinIntervalSeconds         = 60
	MaxIntervalSeconds         = 3600
	MaxResponseHeaderBytes     = 32768
	MaxResponseHeaderFields    = 64
	MaxBodyCapBytes            = 2 * 1024 * 1024
	MaxDialTimeoutMS           = 3000
	MaxTLSTimeoutMS            = 3000
	MaxHeadersTimeoutMS        = 4000
	MaxBodyTimeoutMS           = 5000
	MaxTotalTimeoutMS          = 10000
	MaxMetadataRetentionDays   = 30
)

const (
	manifestField    = "ENERGYMK_SVITLO_FALLBACK_MANIFEST"
	maxGrantLifetime = 90 * 24 * time.Hour
	maxGrantIDBytes  = 128
	maxIssuerBytes   = 256
	maxTermsBytes    = 256
	maxEvidenceCount = 16
)

// Safe typed failures. None carries manifest content, paths, URLs or raw
// decoder errors.
var (
	ErrInvalidManifest      = errors.New("svitlo approval manifest is malformed")
	ErrUnreadableManifest   = errors.New("svitlo approval manifest is unreadable")
	ErrUnsafeManifestFile   = errors.New("svitlo approval manifest file is untrusted")
	ErrManifestTooLarge     = errors.New("svitlo approval manifest exceeds size limit")
	ErrManifestChanged      = errors.New("svitlo approval manifest changed during read")
	ErrExpiredManifest      = errors.New("svitlo approval manifest expired")
	ErrNotYetValidManifest  = errors.New("svitlo approval manifest not yet valid")
	ErrManifestScope        = errors.New("svitlo approval manifest scope is not approved")
	ErrManifestProfile      = errors.New("svitlo approval manifest profile mismatch")
	ErrManifestEvidence     = errors.New("svitlo approval manifest evidence digest is invalid")
	ErrManifestLimits       = errors.New("svitlo approval manifest limits are invalid")
	ErrManifestAttestations = errors.New("svitlo approval manifest attestations are incomplete")
	ErrManifestSynthetic    = errors.New("svitlo approval manifest is synthetic and cannot authorize production")
)

// QueueBinding maps one exact visible external queue identity to its durable
// queue key.
type QueueBinding struct {
	ExternalID string `json:"external_id"`
	QueueKey   string `json:"queue_key"`
}

// Scope is one validated, approved regional operator scope. Derived fields
// come from the compile-time approved profile and cannot be supplied by a
// manifest.
type Scope struct {
	ID             string         `json:"id"`
	ProfileID      string         `json:"profile_id"`
	ProfileDigest  string         `json:"profile_digest"`
	QueueBindings  []QueueBinding `json:"queue_bindings"`
	ProfileVersion string         `json:"-"`
	Region         string         `json:"-"`
	Operator       string         `json:"-"`
	RegionLabel    string         `json:"-"`
	Endpoint       string         `json:"-"`
}

// Limits are narrowing-only request, response, timeout and retention bounds.
type Limits struct {
	RegionalRequestsPerHour int `json:"regional_requests_per_hour"`
	GlobalRequestsPerHour   int `json:"global_requests_per_hour"`
	MinIntervalSeconds      int `json:"min_interval_seconds"`
	RegionalConcurrency     int `json:"regional_concurrency"`
	GlobalConcurrency       int `json:"global_concurrency"`
	MaxResponseHeaderBytes  int `json:"max_response_header_bytes"`
	MaxResponseHeaderFields int `json:"max_response_header_fields"`
	BodyCapBytes            int `json:"body_cap_bytes"`
	DialTimeoutMS           int `json:"dial_timeout_ms"`
	TLSTimeoutMS            int `json:"tls_timeout_ms"`
	HeadersTimeoutMS        int `json:"headers_timeout_ms"`
	BodyTimeoutMS           int `json:"body_timeout_ms"`
	TotalTimeoutMS          int `json:"total_timeout_ms"`
	MetadataRetentionDays   int `json:"metadata_retention_days"`
}

// Attestations are explicit operator statements required for live approval.
type Attestations struct {
	AutomatedAccess         bool `json:"automated_access"`
	Retention               bool `json:"retention"`
	UnattributedTelegramUse bool `json:"unattributed_telegram_use"`
	VerifiedEvidence        bool `json:"verified_evidence"`
	TermsAcceptance         bool `json:"terms_acceptance"`
}

// Grant is the validated, versioned approval manifest value.
type Grant struct {
	Version         int          `json:"version"`
	Synthetic       bool         `json:"synthetic"`
	GrantID         string       `json:"grant_id"`
	Issuer          string       `json:"issuer"`
	IssuedAt        time.Time    `json:"issued_at"`
	NotBefore       time.Time    `json:"not_before"`
	ExpiresAt       time.Time    `json:"expires_at"`
	Scopes          []Scope      `json:"scopes"`
	EvidenceDigests []string     `json:"evidence_digests"`
	TermsRef        string       `json:"terms_ref"`
	Limits          Limits       `json:"limits"`
	Attestations    Attestations `json:"attestations"`
}

// Snapshot is an immutable validated manifest view.
type Snapshot struct {
	Grant    Grant
	Digest   string
	LoadedAt time.Time
}

// Clone returns a deep copy of the snapshot.
func (s Snapshot) Clone() Snapshot {
	return Snapshot{Grant: cloneGrant(s.Grant), Digest: s.Digest, LoadedAt: s.LoadedAt}
}

type eligibleScope struct {
	region   string
	operator string
}

var approvedScopeOperators = map[string]eligibleScope{
	"mykolaiv":    {region: "mykolaiv", operator: "mykolaivoblenergo"},
	"dnipro-dnem": {region: "dnipro", operator: "dnem"},
	"dnipro-cek":  {region: "dnipro", operator: "tsek"},
	"odesa":       {region: "odesa", operator: "dtek-odesa"},
}

// Load reads the manifest at path using the current clock. An empty path is
// disabled and returns a zero snapshot with no error.
func Load(path string) (Snapshot, error) {
	return LoadAt(path, time.Now())
}

// LoadAt reads the manifest at path and validates it at now. An empty path is
// disabled and returns a zero snapshot with no error.
func LoadAt(path string, now time.Time) (Snapshot, error) {
	if strings.TrimSpace(path) == "" {
		return Snapshot{}, nil
	}
	data, err := readTrustedManifest(path)
	if err != nil {
		return Snapshot{}, failure(err)
	}
	grant, err := parseManifest(data)
	if err != nil {
		return Snapshot{}, failure(err)
	}
	fillDerivedScopeFields(&grant)
	if err := validateGrant(&grant, now); err != nil {
		return Snapshot{}, failure(err)
	}
	if grant.Synthetic {
		return Snapshot{}, failure(ErrManifestSynthetic)
	}
	normalizeGrant(&grant)
	digest, err := GrantDigest(&grant)
	if err != nil {
		return Snapshot{}, failure(err)
	}
	return Snapshot{Grant: cloneGrant(grant), Digest: digest, LoadedAt: now.UTC()}, nil
}

// Validate validates a grant at the current clock.
func Validate(grant *Grant) error {
	return ValidateAt(grant, time.Now())
}

// ValidateAt validates a grant at now without consulting the file system.
func ValidateAt(grant *Grant, now time.Time) error {
	if err := validateGrant(grant, now); err != nil {
		return failure(err)
	}
	return nil
}

// GrantDigest returns the canonical SHA-256 digest of a grant value.
func GrantDigest(grant *Grant) (string, error) {
	if grant == nil {
		return "", ErrInvalidManifest
	}
	canonical := cloneGrant(*grant)
	normalizeGrant(&canonical)
	encoded, err := json.Marshal(canonical)
	if err != nil {
		return "", ErrInvalidManifest
	}
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:]), nil
}

func failure(code error) error {
	return &apperr.ValidationError{Field: manifestField, Err: code}
}

func validateGrant(grant *Grant, now time.Time) error {
	if grant == nil {
		return ErrInvalidManifest
	}
	if grant.Version != ManifestVersion {
		return ErrInvalidManifest
	}
	if !validBoundedText(grant.GrantID, maxGrantIDBytes) || !validBoundedText(grant.Issuer, maxIssuerBytes) || !validBoundedText(grant.TermsRef, maxTermsBytes) {
		return ErrInvalidManifest
	}
	if grant.IssuedAt.IsZero() || grant.NotBefore.IsZero() || grant.ExpiresAt.IsZero() {
		return ErrInvalidManifest
	}
	if grant.NotBefore.Before(grant.IssuedAt) || !grant.ExpiresAt.After(grant.NotBefore) {
		return ErrInvalidManifest
	}
	lifetime := grant.ExpiresAt.Sub(grant.IssuedAt)
	if lifetime <= 0 || lifetime > maxGrantLifetime || grant.ExpiresAt.Sub(grant.NotBefore) > maxGrantLifetime {
		return ErrInvalidManifest
	}
	if now.Before(grant.NotBefore) {
		return ErrNotYetValidManifest
	}
	if !now.Before(grant.ExpiresAt) {
		return ErrExpiredManifest
	}
	if err := validateScopes(grant.Scopes); err != nil {
		return err
	}
	if err := validateEvidence(grant.EvidenceDigests); err != nil {
		return err
	}
	if err := validateLimits(grant.Limits); err != nil {
		return err
	}
	if !grant.Attestations.AutomatedAccess ||
		!grant.Attestations.Retention ||
		!grant.Attestations.UnattributedTelegramUse ||
		!grant.Attestations.VerifiedEvidence ||
		!grant.Attestations.TermsAcceptance {
		return ErrManifestAttestations
	}
	return nil
}

func validateScopes(scopes []Scope) error {
	if len(scopes) == 0 || len(scopes) > len(approvedScopeOperators) {
		return ErrManifestScope
	}
	profiles := svitlo.ApprovedProfiles()
	seen := make(map[string]struct{}, len(scopes))
	for _, scope := range scopes {
		if scope.ID == "" {
			return ErrManifestScope
		}
		if _, duplicate := seen[scope.ID]; duplicate {
			return ErrManifestScope
		}
		seen[scope.ID] = struct{}{}
		expected, ok := approvedScopeOperators[scope.ID]
		if !ok {
			return ErrManifestScope
		}
		profile, ok := profiles[scope.ID]
		if !ok {
			return ErrManifestProfile
		}
		if profile.ID != scope.ID || profile.Region != expected.region || profile.Operator != expected.operator {
			return ErrManifestProfile
		}
		if scope.ProfileID != scope.ID || scope.ProfileID != profile.ID {
			return ErrManifestProfile
		}
		if scope.ProfileVersion != profile.Version ||
			scope.Region != profile.Region ||
			scope.Operator != profile.Operator ||
			scope.RegionLabel != profile.RegionLabel ||
			scope.Endpoint != profile.Endpoint {
			return ErrManifestProfile
		}
		if !validHexDigest(scope.ProfileDigest) || scope.ProfileDigest != profile.Digest {
			return ErrManifestProfile
		}
		approvedBindings := make([]QueueBinding, len(profile.Bindings))
		for i, binding := range profile.Bindings {
			approvedBindings[i] = QueueBinding{ExternalID: binding.ExternalID, QueueKey: binding.QueueKey}
		}
		if !bindingsMatch(scope.QueueBindings, approvedBindings) {
			return ErrManifestScope
		}
	}
	return nil
}

func validateEvidence(digests []string) error {
	if len(digests) == 0 || len(digests) > maxEvidenceCount {
		return ErrManifestEvidence
	}
	seen := make(map[string]struct{}, len(digests))
	for _, digest := range digests {
		if !validHexDigest(digest) {
			return ErrManifestEvidence
		}
		if _, duplicate := seen[digest]; duplicate {
			return ErrManifestEvidence
		}
		seen[digest] = struct{}{}
	}
	return nil
}

func validateLimits(limits Limits) error {
	if limits.RegionalRequestsPerHour < 0 || limits.RegionalRequestsPerHour > MaxRegionalRequestsPerHour ||
		limits.GlobalRequestsPerHour < 0 || limits.GlobalRequestsPerHour > MaxGlobalRequestsPerHour ||
		limits.MinIntervalSeconds < MinIntervalSeconds || limits.MinIntervalSeconds > MaxIntervalSeconds ||
		limits.RegionalConcurrency < 0 || limits.RegionalConcurrency > MaxRegionalConcurrency ||
		limits.GlobalConcurrency < 0 || limits.GlobalConcurrency > MaxGlobalConcurrency ||
		limits.MaxResponseHeaderBytes < 0 || limits.MaxResponseHeaderBytes > MaxResponseHeaderBytes ||
		limits.MaxResponseHeaderFields < 0 || limits.MaxResponseHeaderFields > MaxResponseHeaderFields ||
		limits.BodyCapBytes < 0 || limits.BodyCapBytes > MaxBodyCapBytes ||
		limits.DialTimeoutMS < 1 || limits.DialTimeoutMS > MaxDialTimeoutMS ||
		limits.TLSTimeoutMS < 1 || limits.TLSTimeoutMS > MaxTLSTimeoutMS ||
		limits.HeadersTimeoutMS < 1 || limits.HeadersTimeoutMS > MaxHeadersTimeoutMS ||
		limits.BodyTimeoutMS < 1 || limits.BodyTimeoutMS > MaxBodyTimeoutMS ||
		limits.TotalTimeoutMS < 1 || limits.TotalTimeoutMS > MaxTotalTimeoutMS ||
		limits.MetadataRetentionDays < 1 || limits.MetadataRetentionDays > MaxMetadataRetentionDays {
		return ErrManifestLimits
	}
	return nil
}

func validBoundedText(value string, maxBytes int) bool {
	if value == "" || len(value) > maxBytes || strings.TrimSpace(value) != value || !utf8.ValidString(value) {
		return false
	}
	for _, r := range value {
		if r < 0x20 || r == 0x7f {
			return false
		}
	}
	return true
}

func validHexDigest(value string) bool {
	if len(value) != 64 {
		return false
	}
	for i := range len(value) {
		c := value[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func bindingsMatch(got []QueueBinding, want []QueueBinding) bool {
	if len(got) == 0 || len(got) != len(want) {
		return false
	}
	for _, binding := range got {
		if binding.ExternalID == "" || binding.QueueKey == "" {
			return false
		}
	}
	a := append([]QueueBinding(nil), got...)
	b := append([]QueueBinding(nil), want...)
	sortBindings(a)
	sortBindings(b)
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func sortBindings(bindings []QueueBinding) {
	sort.Slice(bindings, func(i, j int) bool {
		if bindings[i].ExternalID == bindings[j].ExternalID {
			return bindings[i].QueueKey < bindings[j].QueueKey
		}
		return bindings[i].ExternalID < bindings[j].ExternalID
	})
}

func fillDerivedScopeFields(grant *Grant) {
	profiles := svitlo.ApprovedProfiles()
	for i := range grant.Scopes {
		scope := &grant.Scopes[i]
		profile, ok := profiles[scope.ProfileID]
		if !ok {
			continue
		}
		scope.ProfileVersion = profile.Version
		scope.Region = profile.Region
		scope.Operator = profile.Operator
		scope.RegionLabel = profile.RegionLabel
		scope.Endpoint = profile.Endpoint
	}
}

func normalizeGrant(grant *Grant) {
	grant.IssuedAt = grant.IssuedAt.UTC()
	grant.NotBefore = grant.NotBefore.UTC()
	grant.ExpiresAt = grant.ExpiresAt.UTC()
	sort.Slice(grant.Scopes, func(i, j int) bool { return grant.Scopes[i].ID < grant.Scopes[j].ID })
	for i := range grant.Scopes {
		sortBindings(grant.Scopes[i].QueueBindings)
	}
	sort.Strings(grant.EvidenceDigests)
}

func cloneGrant(grant Grant) Grant {
	out := grant
	out.Scopes = make([]Scope, len(grant.Scopes))
	for i, scope := range grant.Scopes {
		out.Scopes[i] = scope
		out.Scopes[i].QueueBindings = append([]QueueBinding(nil), scope.QueueBindings...)
	}
	out.EvidenceDigests = append([]string(nil), grant.EvidenceDigests...)
	return out
}

// Wire decoding types use pointers for required fields so omitted values are
// rejected rather than silently taking zero values.

type manifestWire struct {
	Version         *int              `json:"version"`
	Synthetic       *bool             `json:"synthetic"`
	GrantID         *string           `json:"grant_id"`
	Issuer          *string           `json:"issuer"`
	IssuedAt        *string           `json:"issued_at"`
	NotBefore       *string           `json:"not_before"`
	ExpiresAt       *string           `json:"expires_at"`
	Scopes          []scopeWire       `json:"scopes"`
	EvidenceDigests []*string         `json:"evidence_digests"`
	TermsRef        *string           `json:"terms_ref"`
	Limits          *limitsWire       `json:"limits"`
	Attestations    *attestationsWire `json:"attestations"`
}

type scopeWire struct {
	ID            *string       `json:"id"`
	ProfileID     *string       `json:"profile_id"`
	ProfileDigest *string       `json:"profile_digest"`
	QueueBindings []bindingWire `json:"queue_bindings"`
}

type bindingWire struct {
	ExternalID *string `json:"external_id"`
	QueueKey   *string `json:"queue_key"`
}

type limitsWire struct {
	RegionalRequestsPerHour *int64 `json:"regional_requests_per_hour"`
	GlobalRequestsPerHour   *int64 `json:"global_requests_per_hour"`
	MinIntervalSeconds      *int64 `json:"min_interval_seconds"`
	RegionalConcurrency     *int64 `json:"regional_concurrency"`
	GlobalConcurrency       *int64 `json:"global_concurrency"`
	MaxResponseHeaderBytes  *int64 `json:"max_response_header_bytes"`
	MaxResponseHeaderFields *int64 `json:"max_response_header_fields"`
	BodyCapBytes            *int64 `json:"body_cap_bytes"`
	DialTimeoutMS           *int64 `json:"dial_timeout_ms"`
	TLSTimeoutMS            *int64 `json:"tls_timeout_ms"`
	HeadersTimeoutMS        *int64 `json:"headers_timeout_ms"`
	BodyTimeoutMS           *int64 `json:"body_timeout_ms"`
	TotalTimeoutMS          *int64 `json:"total_timeout_ms"`
	MetadataRetentionDays   *int64 `json:"metadata_retention_days"`
}

type attestationsWire struct {
	AutomatedAccess         *bool `json:"automated_access"`
	Retention               *bool `json:"retention"`
	UnattributedTelegramUse *bool `json:"unattributed_telegram_use"`
	VerifiedEvidence        *bool `json:"verified_evidence"`
	TermsAcceptance         *bool `json:"terms_acceptance"`
}

func parseManifest(data []byte) (Grant, error) {
	if err := validateJSONShape(data); err != nil {
		return Grant{}, err
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var wire manifestWire
	if err := decoder.Decode(&wire); err != nil {
		return Grant{}, ErrInvalidManifest
	}
	var extra json.RawMessage
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		return Grant{}, ErrInvalidManifest
	}
	return wire.toGrant()
}

type jsonKind uint8

const (
	jsonStringKind jsonKind = iota
	jsonNumberKind
	jsonBoolKind
	jsonObjectKind
	jsonArrayKind
)

type jsonSchema struct {
	kind    jsonKind
	fields  map[string]*jsonSchema
	element *jsonSchema
}

var (
	jsonStringSchema = &jsonSchema{kind: jsonStringKind}
	jsonNumberSchema = &jsonSchema{kind: jsonNumberKind}
	jsonBoolSchema   = &jsonSchema{kind: jsonBoolKind}

	bindingSchema = &jsonSchema{
		kind: jsonObjectKind,
		fields: map[string]*jsonSchema{
			"external_id": jsonStringSchema,
			"queue_key":   jsonStringSchema,
		},
	}
	scopeSchema = &jsonSchema{
		kind: jsonObjectKind,
		fields: map[string]*jsonSchema{
			"id":             jsonStringSchema,
			"profile_id":     jsonStringSchema,
			"profile_digest": jsonStringSchema,
			"queue_bindings": {kind: jsonArrayKind, element: bindingSchema},
		},
	}
	limitsSchema = &jsonSchema{
		kind: jsonObjectKind,
		fields: map[string]*jsonSchema{
			"regional_requests_per_hour": jsonNumberSchema,
			"global_requests_per_hour":   jsonNumberSchema,
			"min_interval_seconds":       jsonNumberSchema,
			"regional_concurrency":       jsonNumberSchema,
			"global_concurrency":         jsonNumberSchema,
			"max_response_header_bytes":  jsonNumberSchema,
			"max_response_header_fields": jsonNumberSchema,
			"body_cap_bytes":             jsonNumberSchema,
			"dial_timeout_ms":            jsonNumberSchema,
			"tls_timeout_ms":             jsonNumberSchema,
			"headers_timeout_ms":         jsonNumberSchema,
			"body_timeout_ms":            jsonNumberSchema,
			"total_timeout_ms":           jsonNumberSchema,
			"metadata_retention_days":    jsonNumberSchema,
		},
	}
	attestationsSchema = &jsonSchema{
		kind: jsonObjectKind,
		fields: map[string]*jsonSchema{
			"automated_access":          jsonBoolSchema,
			"retention":                 jsonBoolSchema,
			"unattributed_telegram_use": jsonBoolSchema,
			"verified_evidence":         jsonBoolSchema,
			"terms_acceptance":          jsonBoolSchema,
		},
	}
	manifestSchema = &jsonSchema{
		kind: jsonObjectKind,
		fields: map[string]*jsonSchema{
			"version":          jsonNumberSchema,
			"synthetic":        jsonBoolSchema,
			"grant_id":         jsonStringSchema,
			"issuer":           jsonStringSchema,
			"issued_at":        jsonStringSchema,
			"not_before":       jsonStringSchema,
			"expires_at":       jsonStringSchema,
			"scopes":           {kind: jsonArrayKind, element: scopeSchema},
			"evidence_digests": {kind: jsonArrayKind, element: jsonStringSchema},
			"terms_ref":        jsonStringSchema,
			"limits":           limitsSchema,
			"attestations":     attestationsSchema,
		},
	}
)

func validateJSONShape(data []byte) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if err := scanJSONValue(decoder, 0, manifestSchema); err != nil {
		return err
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return ErrInvalidManifest
	}
	return nil
}

func scanJSONValue(decoder *json.Decoder, depth int, schema *jsonSchema) error {
	if depth > 32 || schema == nil {
		return ErrInvalidManifest
	}
	token, err := decoder.Token()
	if err != nil {
		return ErrInvalidManifest
	}
	switch schema.kind {
	case jsonObjectKind:
		delim, ok := token.(json.Delim)
		if !ok || delim != '{' {
			return ErrInvalidManifest
		}
		seen := make(map[string]struct{})
		folded := make([]string, 0, len(schema.fields))
		for decoder.More() {
			keyToken, err := decoder.Token()
			if err != nil {
				return ErrInvalidManifest
			}
			key, ok := keyToken.(string)
			if !ok {
				return ErrInvalidManifest
			}
			child, known := schema.fields[key]
			if !known {
				return ErrInvalidManifest
			}
			if _, duplicate := seen[key]; duplicate {
				return ErrInvalidManifest
			}
			for _, prior := range folded {
				if strings.EqualFold(prior, key) {
					return ErrInvalidManifest
				}
			}
			seen[key] = struct{}{}
			folded = append(folded, key)
			if err := scanJSONValue(decoder, depth+1, child); err != nil {
				return err
			}
		}
		closeToken, err := decoder.Token()
		if err != nil || closeToken != json.Delim('}') {
			return ErrInvalidManifest
		}
	case jsonArrayKind:
		delim, ok := token.(json.Delim)
		if !ok || delim != '[' || schema.element == nil {
			return ErrInvalidManifest
		}
		for decoder.More() {
			if err := scanJSONValue(decoder, depth+1, schema.element); err != nil {
				return err
			}
		}
		closeToken, err := decoder.Token()
		if err != nil || closeToken != json.Delim(']') {
			return ErrInvalidManifest
		}
	case jsonStringKind:
		if _, ok := token.(string); !ok {
			return ErrInvalidManifest
		}
	case jsonNumberKind:
		if _, ok := token.(json.Number); !ok {
			return ErrInvalidManifest
		}
	case jsonBoolKind:
		if _, ok := token.(bool); !ok {
			return ErrInvalidManifest
		}
	default:
		return ErrInvalidManifest
	}
	return nil
}

func (wire *manifestWire) toGrant() (Grant, error) {
	if wire.Version == nil || *wire.Version != ManifestVersion {
		return Grant{}, ErrInvalidManifest
	}
	if wire.GrantID == nil || wire.Issuer == nil || wire.TermsRef == nil {
		return Grant{}, ErrInvalidManifest
	}
	issuedAt, err := parseTime(wire.IssuedAt)
	if err != nil {
		return Grant{}, err
	}
	notBefore, err := parseTime(wire.NotBefore)
	if err != nil {
		return Grant{}, err
	}
	expiresAt, err := parseTime(wire.ExpiresAt)
	if err != nil {
		return Grant{}, err
	}
	scopes := make([]Scope, 0, len(wire.Scopes))
	for _, scopeWire := range wire.Scopes {
		scope, err := scopeWire.toScope()
		if err != nil {
			return Grant{}, err
		}
		scopes = append(scopes, scope)
	}
	evidence := make([]string, len(wire.EvidenceDigests))
	for i, digest := range wire.EvidenceDigests {
		if digest == nil {
			return Grant{}, ErrManifestEvidence
		}
		evidence[i] = *digest
	}
	if wire.Limits == nil {
		return Grant{}, ErrManifestLimits
	}
	limits, err := wire.Limits.toLimits()
	if err != nil {
		return Grant{}, err
	}
	if wire.Attestations == nil {
		return Grant{}, ErrManifestAttestations
	}
	attestations := Attestations{
		AutomatedAccess:         boolValue(wire.Attestations.AutomatedAccess),
		Retention:               boolValue(wire.Attestations.Retention),
		UnattributedTelegramUse: boolValue(wire.Attestations.UnattributedTelegramUse),
		VerifiedEvidence:        boolValue(wire.Attestations.VerifiedEvidence),
		TermsAcceptance:         boolValue(wire.Attestations.TermsAcceptance),
	}
	return Grant{
		Version:         *wire.Version,
		Synthetic:       boolValue(wire.Synthetic),
		GrantID:         *wire.GrantID,
		Issuer:          *wire.Issuer,
		IssuedAt:        issuedAt,
		NotBefore:       notBefore,
		ExpiresAt:       expiresAt,
		Scopes:          scopes,
		EvidenceDigests: evidence,
		TermsRef:        *wire.TermsRef,
		Limits:          limits,
		Attestations:    attestations,
	}, nil
}

func parseTime(value *string) (time.Time, error) {
	if value == nil {
		return time.Time{}, ErrInvalidManifest
	}
	parsed, err := time.Parse(time.RFC3339, *value)
	if err != nil {
		return time.Time{}, ErrInvalidManifest
	}
	return parsed.UTC(), nil
}

func (wire *scopeWire) toScope() (Scope, error) {
	if wire.ID == nil || wire.ProfileID == nil || wire.ProfileDigest == nil {
		return Scope{}, ErrManifestScope
	}
	bindings := make([]QueueBinding, len(wire.QueueBindings))
	for i, binding := range wire.QueueBindings {
		if binding.ExternalID == nil || binding.QueueKey == nil {
			return Scope{}, ErrManifestScope
		}
		bindings[i] = QueueBinding{ExternalID: *binding.ExternalID, QueueKey: *binding.QueueKey}
	}
	return Scope{
		ID:            *wire.ID,
		ProfileID:     *wire.ProfileID,
		ProfileDigest: *wire.ProfileDigest,
		QueueBindings: bindings,
	}, nil
}

func (wire *limitsWire) toLimits() (Limits, error) {
	values := []*int64{
		wire.RegionalRequestsPerHour, wire.GlobalRequestsPerHour, wire.MinIntervalSeconds,
		wire.RegionalConcurrency, wire.GlobalConcurrency, wire.MaxResponseHeaderBytes,
		wire.MaxResponseHeaderFields, wire.BodyCapBytes, wire.DialTimeoutMS,
		wire.TLSTimeoutMS, wire.HeadersTimeoutMS, wire.BodyTimeoutMS, wire.TotalTimeoutMS,
		wire.MetadataRetentionDays,
	}
	for _, value := range values {
		if value == nil {
			return Limits{}, ErrManifestLimits
		}
	}
	converted := make([]int, len(values))
	for i, value := range values {
		if int64(int(*value)) != *value {
			return Limits{}, ErrManifestLimits
		}
		converted[i] = int(*value)
	}
	return Limits{
		RegionalRequestsPerHour: converted[0],
		GlobalRequestsPerHour:   converted[1],
		MinIntervalSeconds:      converted[2],
		RegionalConcurrency:     converted[3],
		GlobalConcurrency:       converted[4],
		MaxResponseHeaderBytes:  converted[5],
		MaxResponseHeaderFields: converted[6],
		BodyCapBytes:            converted[7],
		DialTimeoutMS:           converted[8],
		TLSTimeoutMS:            converted[9],
		HeadersTimeoutMS:        converted[10],
		BodyTimeoutMS:           converted[11],
		TotalTimeoutMS:          converted[12],
		MetadataRetentionDays:   converted[13],
	}, nil
}

func boolValue(value *bool) bool {
	return value != nil && *value
}
