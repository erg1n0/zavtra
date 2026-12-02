// Package ranok fetches the raw Ranok regional schedule pages. It deliberately
// stops at the raw embedded Next.js Flight payload: structure detection and
// normalization belong to the source adapter. A payload that is not a Next.js
// Flight response is rejected as incompatible without retrying.
package ranok

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/schedule/model"
)

// SourceID is the stable identity recorded in provenance for this source.
const SourceID model.SourceID = "ranok"

const (
	defaultTimeout    = 30 * time.Second
	defaultRetryDelay = time.Second
	defaultMaxBody    = 8 << 20
	userAgent         = "energy-mk-ranok-source/1"
	flightMarker      = "self.__next_f.push("
)

// ValidateFunc checks that a response body matches a supported payload
// structure. It must wrap apperr.ErrPayloadIncompatible when the structure is
// unsupported.
type ValidateFunc func(body []byte) error

// Payload is one successful raw fetch.
type Payload struct {
	Region         model.RegionID
	URL            string
	StatusCode     int
	Body           []byte
	FetchedAt      time.Time
	CacheMaxAge    time.Duration
	HasCacheMaxAge bool
}

// Option configures a Client.
type Option func(*Client)

// WithHTTPClient injects an HTTP client, for tests and shared transports.
func WithHTTPClient(client *http.Client) Option {
	return func(c *Client) {
		if client != nil {
			c.httpClient = client
		}
	}
}

// WithTimeout sets the per-request timeout. The default is 30 seconds.
func WithTimeout(timeout time.Duration) Option {
	return func(c *Client) {
		if timeout > 0 {
			c.timeout = timeout
		}
	}
}

// WithRetryDelay sets the delay before the single transient retry.
func WithRetryDelay(delay time.Duration) Option {
	return func(c *Client) {
		if delay >= 0 {
			c.retryDelay = delay
		}
	}
}

// WithNow injects the clock used for fetch times.
func WithNow(now func() time.Time) Option {
	return func(c *Client) {
		if now != nil {
			c.now = now
		}
	}
}

// WithPayloadValidator replaces the default Next.js Flight structure check.
func WithPayloadValidator(validate ValidateFunc) Option {
	return func(c *Client) {
		c.validate = validate
	}
}

// Client fetches Ranok regional pages with a per-request timeout, at most one
// transient retry, no retry for 4xx or incompatible payloads, and observed
// cache-directive reporting.
type Client struct {
	baseURL    *url.URL
	httpClient *http.Client
	timeout    time.Duration
	retryDelay time.Duration
	maxBody    int64
	now        func() time.Time
	validate   ValidateFunc
}

// NewClient returns a client for the supplied base URL, for example
// "https://example.invalid" whose regional pages live under /svitlo/<region>.
func NewClient(baseURL string, options ...Option) (*Client, error) {
	parsed, err := url.Parse(strings.TrimSpace(baseURL))
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return nil, fmt.Errorf("%w: ranok base url must be an absolute http(s) url", apperr.ErrSourceUnavailable)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return nil, fmt.Errorf("%w: unsupported ranok base url scheme %s", apperr.ErrSourceUnavailable, parsed.Scheme)
	}
	client := &Client{
		baseURL:    parsed,
		httpClient: &http.Client{},
		timeout:    defaultTimeout,
		retryDelay: defaultRetryDelay,
		maxBody:    defaultMaxBody,
		now:        time.Now,
		validate:   validateFlightPayload,
	}
	for _, option := range options {
		option(client)
	}
	return client, nil
}

// Fetch retrieves one region's raw payload. Transport failures and 5xx
// responses are retried at most once; 4xx responses and incompatible payloads
// are returned immediately. Every attempt is bounded by the request timeout,
// and a caller deadline or cancellation is never retried.
func (c *Client) Fetch(ctx context.Context, region model.RegionID) (Payload, error) {
	if region == "" {
		return Payload{}, apperr.WrapSource(string(SourceID), "", "fetch", fmt.Errorf("%w: empty region", apperr.ErrRegionUnsupported))
	}
	if err := ctx.Err(); err != nil {
		return Payload{}, apperr.WrapSource(string(SourceID), string(region), "fetch", err)
	}

	endpoint := c.baseURL.JoinPath("svitlo", string(region)).String()
	var lastErr error
	attempts := 2
	for attempt := 1; attempt <= attempts; attempt++ {
		payload, err, retryable := c.attempt(ctx, endpoint, region)
		if err == nil {
			return payload, nil
		}
		lastErr = err
		if !retryable || attempt == attempts || ctx.Err() != nil {
			break
		}
		if err := sleep(ctx, c.retryDelay); err != nil {
			lastErr = err
			break
		}
	}
	return Payload{}, apperr.WrapSource(string(SourceID), string(region), "fetch", lastErr)
}

func (c *Client) attempt(ctx context.Context, endpoint string, region model.RegionID) (Payload, error, bool) {
	attemptCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	request, err := http.NewRequestWithContext(attemptCtx, http.MethodGet, endpoint, nil)
	if err != nil {
		return Payload{}, err, false
	}
	request.Header.Set("Accept", "text/html,application/xhtml+xml")
	request.Header.Set("Accept-Language", "uk")
	request.Header.Set("User-Agent", userAgent)
	// No cache-busting and no aggressive polling headers: the observed
	// Cache-Control s-maxage=300 matches the shared 5-minute cadence.

	response, err := c.httpClient.Do(request)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return Payload{}, ctxErr, false
		}
		if attemptCtx.Err() != nil {
			return Payload{}, fmt.Errorf("%w: %w", apperr.ErrSourceUnavailable, attemptCtx.Err()), true
		}
		return Payload{}, fmt.Errorf("%w: %v", apperr.ErrSourceUnavailable, err), true
	}
	defer response.Body.Close()

	if response.StatusCode >= 500 {
		_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, c.maxBody))
		return Payload{}, fmt.Errorf("%w: http status %d", apperr.ErrSourceUnavailable, response.StatusCode), true
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, c.maxBody))
		return Payload{}, fmt.Errorf("%w: http status %d", apperr.ErrSourceUnavailable, response.StatusCode), false
	}

	body, err := io.ReadAll(io.LimitReader(response.Body, c.maxBody+1))
	if err != nil {
		return Payload{}, err, true
	}
	if int64(len(body)) > c.maxBody {
		return Payload{}, fmt.Errorf("%w: payload exceeds maximum size", apperr.ErrPayloadIncompatible), false
	}
	if len(bytes.TrimSpace(body)) == 0 {
		return Payload{}, fmt.Errorf("%w: empty payload body", apperr.ErrPayloadIncompatible), false
	}
	if c.validate != nil {
		if err := c.validate(body); err != nil {
			if errors.Is(err, apperr.ErrPayloadIncompatible) {
				return Payload{}, err, false
			}
			return Payload{}, fmt.Errorf("%w: %v", apperr.ErrPayloadIncompatible, err), false
		}
	}

	cacheMaxAge, hasCacheMaxAge := parseCacheMaxAge(response.Header.Get("Cache-Control"))
	return Payload{
		Region:         region,
		URL:            endpoint,
		StatusCode:     response.StatusCode,
		Body:           body,
		FetchedAt:      c.now().UTC(),
		CacheMaxAge:    cacheMaxAge,
		HasCacheMaxAge: hasCacheMaxAge,
	}, nil, false
}

func validateFlightPayload(body []byte) error {
	if !bytes.Contains(body, []byte(flightMarker)) {
		return fmt.Errorf("%w: response is not a next.js flight payload", apperr.ErrPayloadIncompatible)
	}
	return nil
}

func sleep(ctx context.Context, delay time.Duration) error {
	if delay <= 0 {
		return nil
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func parseCacheMaxAge(header string) (time.Duration, bool) {
	for _, directive := range strings.Split(header, ",") {
		name, value, ok := strings.Cut(strings.TrimSpace(directive), "=")
		if !ok || !strings.EqualFold(strings.TrimSpace(name), "s-maxage") {
			continue
		}
		seconds, err := strconv.Atoi(strings.Trim(strings.TrimSpace(value), `"`))
		if err != nil || seconds < 0 {
			return 0, false
		}
		return time.Duration(seconds) * time.Second, true
	}
	return 0, false
}
