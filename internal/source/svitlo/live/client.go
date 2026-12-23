// Package live implements the allowlisted Svitlo regional transport. It is
// default-off and only ever contacts an approved regional endpoint over HTTPS.
package live

import (
	"context"
	"crypto/x509"
	"errors"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"energy-mk/internal/source/svitlo"
	"energy-mk/internal/svitloauth"
)

const (
	approvedHost      = "svitlo.day"
	approvedPort      = "443"
	endpointOriginFmt = "https://" + approvedHost
)

var (
	errInvalidProfile = errors.New("svitlo live profile is not approved")
	errInvalidLimits  = errors.New("svitlo live limits are invalid")
)

// Resolver resolves the approved hostname once before an allowlisted dial.
type Resolver interface {
	LookupIPAddr(ctx context.Context, host string) ([]net.IPAddr, error)
}

// Dialer connects to an already-validated numeric address.
type Dialer interface {
	DialContext(ctx context.Context, network, address string) (net.Conn, error)
}

// Option configures a Client.
type Option func(*Client)

// Result is one bounded regional page response. It carries only body bytes
// plus bounded metadata and never headers, URLs, or raw transport errors.
type Result struct {
	Body       []byte
	FetchedAt  time.Time
	StatusCode int
	Bytes      int
}

type endpoint struct {
	host string
	port string
	path string
}

type effectiveLimits struct {
	headerBytes    int
	headerFields   int
	bodyCap        int
	dialTimeout    time.Duration
	tlsTimeout     time.Duration
	headersTimeout time.Duration
	bodyTimeout    time.Duration
	totalTimeout   time.Duration
}

// Client fetches one approved Svitlo regional endpoint with fixed origin,
// path, response bounds, and phase timeouts.
type Client struct {
	profile      svitlo.Profile
	endpoint     endpoint
	limits       effectiveLimits
	resolver     Resolver
	dialer       Dialer
	roundTripper http.RoundTripper
	roots        *x509.CertPool
}

// NewClient validates the approved profile and narrowing-only limits and
// returns a client for the exact regional endpoint.
func NewClient(profile svitlo.Profile, limits svitloauth.Limits, opts ...Option) (*Client, error) {
	ep, err := validateProfile(profile)
	if err != nil {
		return nil, err
	}
	lim, err := validateLimits(limits)
	if err != nil {
		return nil, err
	}
	client := &Client{
		profile:  profile,
		endpoint: ep,
		limits:   lim,
		resolver: net.DefaultResolver,
		dialer:   &net.Dialer{},
	}
	for _, opt := range opts {
		if opt != nil {
			opt(client)
		}
	}
	if client.resolver == nil {
		client.resolver = net.DefaultResolver
	}
	if client.dialer == nil {
		client.dialer = &net.Dialer{}
	}
	if client.roundTripper == nil {
		client.roundTripper = newSecureTransport(client)
	}
	return client, nil
}

// WithResolver injects the DNS resolver used once per request.
func WithResolver(resolver Resolver) Option {
	return func(c *Client) {
		if resolver != nil {
			c.resolver = resolver
		}
	}
}

// WithDialer injects the TCP dialer used for the validated numeric address.
func WithDialer(dialer Dialer) Option {
	return func(c *Client) {
		if dialer != nil {
			c.dialer = dialer
		}
	}
}

// WithRoundTripper injects the HTTP round tripper for isolated tests.
func WithRoundTripper(roundTripper http.RoundTripper) Option {
	return func(c *Client) {
		if roundTripper != nil {
			c.roundTripper = roundTripper
		}
	}
}

func validateProfile(profile svitlo.Profile) (endpoint, error) {
	approved, ok := svitlo.ApprovedProfiles()[profile.ID]
	if !ok || !profilesEqual(profile, approved) {
		return endpoint{}, errInvalidProfile
	}
	parsed, err := url.Parse(approved.Endpoint)
	if err != nil {
		return endpoint{}, errInvalidProfile
	}
	if parsed.Scheme != "https" || parsed.Opaque != "" ||
		parsed.Host != approvedHost || parsed.Hostname() != approvedHost || parsed.Port() != "" ||
		parsed.User != nil || parsed.RawQuery != "" || parsed.ForceQuery ||
		parsed.Fragment != "" || parsed.RawFragment != "" ||
		parsed.RawPath != "" || parsed.Path == "" || !strings.HasPrefix(parsed.Path, "/") {
		return endpoint{}, errInvalidProfile
	}
	return endpoint{host: approvedHost, port: approvedPort, path: parsed.Path}, nil
}

func profilesEqual(a, b svitlo.Profile) bool {
	if a.ID != b.ID || a.Version != b.Version || a.Digest != b.Digest ||
		a.Region != b.Region || a.Operator != b.Operator ||
		a.RegionLabel != b.RegionLabel || a.Endpoint != b.Endpoint ||
		len(a.Bindings) != len(b.Bindings) {
		return false
	}
	for i := range a.Bindings {
		if a.Bindings[i] != b.Bindings[i] {
			return false
		}
	}
	return true
}

func validateLimits(limits svitloauth.Limits) (effectiveLimits, error) {
	if limits.RegionalRequestsPerHour < 0 || limits.RegionalRequestsPerHour > svitloauth.MaxRegionalRequestsPerHour ||
		limits.GlobalRequestsPerHour < 0 || limits.GlobalRequestsPerHour > svitloauth.MaxGlobalRequestsPerHour ||
		limits.MinIntervalSeconds < svitloauth.MinIntervalSeconds || limits.MinIntervalSeconds > svitloauth.MaxIntervalSeconds ||
		limits.RegionalConcurrency < 0 || limits.RegionalConcurrency > svitloauth.MaxRegionalConcurrency ||
		limits.GlobalConcurrency < 0 || limits.GlobalConcurrency > svitloauth.MaxGlobalConcurrency ||
		limits.MaxResponseHeaderBytes < 0 || limits.MaxResponseHeaderBytes > svitloauth.MaxResponseHeaderBytes ||
		limits.MaxResponseHeaderFields < 0 || limits.MaxResponseHeaderFields > svitloauth.MaxResponseHeaderFields ||
		limits.BodyCapBytes < 0 || limits.BodyCapBytes > svitloauth.MaxBodyCapBytes ||
		limits.DialTimeoutMS < 1 || limits.DialTimeoutMS > svitloauth.MaxDialTimeoutMS ||
		limits.TLSTimeoutMS < 1 || limits.TLSTimeoutMS > svitloauth.MaxTLSTimeoutMS ||
		limits.HeadersTimeoutMS < 1 || limits.HeadersTimeoutMS > svitloauth.MaxHeadersTimeoutMS ||
		limits.BodyTimeoutMS < 1 || limits.BodyTimeoutMS > svitloauth.MaxBodyTimeoutMS ||
		limits.TotalTimeoutMS < 1 || limits.TotalTimeoutMS > svitloauth.MaxTotalTimeoutMS ||
		limits.MetadataRetentionDays < 1 || limits.MetadataRetentionDays > svitloauth.MaxMetadataRetentionDays {
		return effectiveLimits{}, errInvalidLimits
	}
	return effectiveLimits{
		headerBytes:    limits.MaxResponseHeaderBytes,
		headerFields:   limits.MaxResponseHeaderFields,
		bodyCap:        limits.BodyCapBytes,
		dialTimeout:    time.Duration(limits.DialTimeoutMS) * time.Millisecond,
		tlsTimeout:     time.Duration(limits.TLSTimeoutMS) * time.Millisecond,
		headersTimeout: time.Duration(limits.HeadersTimeoutMS) * time.Millisecond,
		bodyTimeout:    time.Duration(limits.BodyTimeoutMS) * time.Millisecond,
		totalTimeout:   time.Duration(limits.TotalTimeoutMS) * time.Millisecond,
	}, nil
}

// Fetch retrieves the approved regional page once. It never retries, follows
// redirects, uses environment proxies, or returns partial bodies on failure.
func (c *Client) Fetch(ctx context.Context) (Result, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	totalCtx, cancel := context.WithTimeout(ctx, c.limits.totalTimeout)
	defer cancel()

	requestURL := &url.URL{Scheme: "https", Host: c.endpoint.host, Path: c.endpoint.path}
	req, err := http.NewRequestWithContext(totalCtx, http.MethodGet, requestURL.String(), nil)
	if err != nil {
		return Result{}, errSourceUnavailable
	}
	req.Header.Set("Accept", "text/html")
	req.Header.Set("Accept-Encoding", "identity")
	req.Header.Set("User-Agent", "energy-mk-svitlo-fallback/1")

	resp, err := c.roundTripper.RoundTrip(req)
	if err != nil {
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		return Result{}, sanitizeFailure(err, errSourceUnavailable, ctx, totalCtx)
	}
	if resp == nil || resp.Body == nil {
		return Result{}, errSourceUnavailable
	}

	var closeOnce sync.Once
	var closeErr error
	closeBody := func() error {
		closeOnce.Do(func() { closeErr = resp.Body.Close() })
		return closeErr
	}

	if resp.StatusCode != http.StatusOK {
		_ = closeBody()
		return Result{}, errUnexpectedStatus
	}
	if err := validateResponseHeaders(resp.Header); err != nil {
		_ = closeBody()
		return Result{}, err
	}

	bodyCtx, bodyCancel := context.WithTimeout(totalCtx, c.limits.bodyTimeout)
	defer bodyCancel()
	stopBody := context.AfterFunc(bodyCtx, func() { _ = closeBody() })
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, int64(c.limits.bodyCap)+1))
	stopBody()
	if readErr != nil {
		_ = closeBody()
		return Result{}, sanitizeFailure(readErr, errSourceUnavailable, ctx, totalCtx, bodyCtx)
	}
	if len(body) > c.limits.bodyCap {
		_ = closeBody()
		return Result{}, errBodyTooLarge
	}
	if err := closeBody(); err != nil {
		return Result{}, sanitizeFailure(err, errCloseFailed, ctx, totalCtx, bodyCtx)
	}
	if !utf8.Valid(body) {
		return Result{}, errInvalidUTF8
	}
	return Result{
		Body:       body,
		FetchedAt:  time.Now().UTC(),
		StatusCode: resp.StatusCode,
		Bytes:      len(body),
	}, nil
}

func validateResponseHeaders(header http.Header) error {
	encodings := header.Values("Content-Encoding")
	if len(encodings) > 1 {
		return errEncoding
	}
	if len(encodings) == 1 && !strings.EqualFold(strings.TrimSpace(encodings[0]), "identity") {
		return errEncoding
	}

	contentTypes := header.Values("Content-Type")
	if len(contentTypes) != 1 {
		return errMediaType
	}
	mediaType, params, err := mime.ParseMediaType(contentTypes[0])
	if err != nil || mediaType != "text/html" {
		return errMediaType
	}
	if len(params) != 1 {
		if len(params) == 0 {
			return errCharset
		}
		return errMediaType
	}
	charset, ok := params["charset"]
	if !ok || !strings.EqualFold(strings.TrimSpace(charset), "utf-8") {
		return errCharset
	}
	return nil
}
