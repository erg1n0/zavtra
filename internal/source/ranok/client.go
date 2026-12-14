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
	"log/slog"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"strconv"
	"strings"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/logging"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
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

// WithLogger injects the operational logger. A nil logger is safe: records are
// discarded and request behavior is unchanged.
func WithLogger(log *slog.Logger) Option {
	return func(c *Client) {
		c.logger = log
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
	logger     *slog.Logger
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
		payload, err, retryable := c.attempt(ctx, endpoint, region, attempt == attempts)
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

// attempt performs one HTTP attempt. terminal marks the last attempt of a
// fetch round: a retryable failure is a degraded WARN while a retry remains,
// but the same failure on the final attempt is a confirmed ERROR because no
// retry will follow.
func (c *Client) attempt(ctx context.Context, endpoint string, region model.RegionID, terminal bool) (Payload, error, bool) {
	observation := source.NewAttemptObservation()
	attemptCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	request, err := http.NewRequestWithContext(
		httptrace.WithClientTrace(attemptCtx, observation.Trace()),
		http.MethodGet, endpoint, nil,
	)
	if err != nil {
		source.EmitOutboundFailure(c.logger, false, observation, http.MethodGet, "build", 0, err, c.attemptFields(region)...)
		return Payload{}, err, false
	}
	request.Header.Set("Accept", "text/html,application/xhtml+xml")
	request.Header.Set("Accept-Language", "uk")
	request.Header.Set("User-Agent", userAgent)
	// No cache-busting and no aggressive polling headers: the observed
	// Cache-Control s-maxage=300 matches the shared 5-minute cadence.
	recorder, attemptID := source.BeginHistoryAttempt(ctx, string(SourceID), string(region), "page")
	facts := source.AttemptFacts{}
	if recorder != nil {
		defer func() {
			facts.Elapsed = observation.Elapsed()
			facts.Reused = observation.Reused()
			_ = recorder.Finish(ctx, attemptID, facts)
		}()
	}

	response, err := c.httpClient.Do(request)
	if err != nil {
		facts.Class = "transport"
		if ctx.Err() != nil {
			facts.Class = "cancelled"
		}
		// Classify the transport cause before the %v wrap below discards it.
		cause := err
		retryable := true
		if ctxErr := ctx.Err(); ctxErr != nil {
			cause = ctxErr
			retryable = false
		}
		if !source.CallerCanceled(ctx) {
			source.EmitOutboundFailure(c.logger, retryable && !terminal, observation, http.MethodGet, "transport", 0, cause, c.attemptFields(region)...)
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return Payload{}, ctxErr, false
		}
		if attemptCtx.Err() != nil {
			return Payload{}, fmt.Errorf("%w: %w", apperr.ErrSourceUnavailable, attemptCtx.Err()), true
		}
		return Payload{}, fmt.Errorf("%w: %v", apperr.ErrSourceUnavailable, err), true
	}
	defer response.Body.Close()
	facts.Status = response.StatusCode

	if response.StatusCode >= 500 {
		facts.Class = "status"
		facts.Bytes, _ = io.Copy(io.Discard, io.LimitReader(response.Body, c.maxBody))
		statusErr := fmt.Errorf("%w: http status %d", apperr.ErrSourceUnavailable, response.StatusCode)
		source.EmitOutboundFailure(c.logger, !terminal, observation, http.MethodGet, "status", response.StatusCode, statusErr, c.attemptFields(region)...)
		return Payload{}, statusErr, true
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		facts.Class = "status"
		facts.Bytes, _ = io.Copy(io.Discard, io.LimitReader(response.Body, c.maxBody))
		statusErr := fmt.Errorf("%w: http status %d", apperr.ErrSourceUnavailable, response.StatusCode)
		source.EmitOutboundFailure(c.logger, false, observation, http.MethodGet, "status", response.StatusCode, statusErr, c.attemptFields(region)...)
		return Payload{}, statusErr, false
	}

	body, err := io.ReadAll(io.LimitReader(response.Body, c.maxBody+1))
	facts.Bytes = int64(len(body))
	if err != nil {
		facts.Class = "read"
		if ctx.Err() != nil {
			facts.Class = "cancelled"
		}
		if !source.CallerCanceled(ctx) {
			source.EmitOutboundFailure(c.logger, !terminal, observation, http.MethodGet, "read", response.StatusCode, err, c.attemptFields(region)...)
		}
		return Payload{}, err, true
	}
	if int64(len(body)) > c.maxBody {
		facts.Class = "unknown"
		oversized := fmt.Errorf("%w: payload exceeds maximum size", apperr.ErrPayloadIncompatible)
		source.EmitOutboundFailure(c.logger, false, observation, http.MethodGet, "body", response.StatusCode, oversized, c.attemptFields(region)...)
		return Payload{}, oversized, false
	}
	facts.Succeeded = true
	source.CaptureHistoryBody(ctx, recorder, attemptID, body, response.Request != nil && response.Request != request)
	if len(bytes.TrimSpace(body)) == 0 {
		empty := fmt.Errorf("%w: empty payload body", apperr.ErrPayloadIncompatible)
		source.EmitOutboundFailure(c.logger, false, observation, http.MethodGet, "decode", response.StatusCode, empty, c.attemptFields(region)...)
		return Payload{}, empty, false
	}
	if c.validate != nil {
		if err := c.validate(body); err != nil {
			validationErr := err
			if !errors.Is(err, apperr.ErrPayloadIncompatible) {
				validationErr = fmt.Errorf("%w: %v", apperr.ErrPayloadIncompatible, err)
			}
			source.EmitOutboundFailure(c.logger, false, observation, http.MethodGet, "decode", response.StatusCode, validationErr, c.attemptFields(region)...)
			return Payload{}, validationErr, false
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

// attemptFields returns the bounded source identity of one attempt. Values are
// rebuilt per call, so concurrent attempts never share attribute state.
func (c *Client) attemptFields(region model.RegionID) []logging.Field {
	return []logging.Field{
		logging.Source(string(SourceID)),
		logging.Region(string(region)),
	}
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
