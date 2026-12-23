package miyinvertor

import (
	"context"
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

const (
	defaultTimeout    = 30 * time.Second
	defaultRetryDelay = 500 * time.Millisecond
	maxBodyBytes      = 8 * 1024 * 1024
	userAgent         = "energy-mk-miyinvertor-source/1"
)

// ErrPageTooLarge identifies a response rejected before parsing while retaining
// the established payload-incompatibility error contract.
var ErrPageTooLarge = fmt.Errorf("%w: miyinvertor page too large", apperr.ErrPayloadIncompatible)

// PagePayload is one successfully fetched operator page.
type PagePayload struct {
	Page           Page
	Region         model.RegionID
	Operator       model.OperatorID
	OperatorName   string
	Body           []byte
	FetchedAt      time.Time
	StatusCode     int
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

// WithLogger injects the operational logger. A nil logger is safe: records are
// discarded and request behavior is unchanged.
func WithLogger(log *slog.Logger) Option {
	return func(c *Client) {
		c.logger = log
	}
}

// Client fetches public operator pages with a per-request timeout, at most one
// transient retry, no retry for 4xx responses, and observed cache-directive
// reporting.
type Client struct {
	baseURL    string
	httpClient *http.Client
	timeout    time.Duration
	retryDelay time.Duration
	now        func() time.Time
	logger     *slog.Logger
}

// NewClient returns a client for the supplied base URL, for example
// "https://miyinvertor.com.ua" whose pages live under /grafik/<page>.
func NewClient(baseURL string, options ...Option) (*Client, error) {
	parsed, err := url.Parse(strings.TrimSpace(baseURL))
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return nil, fmt.Errorf("%w: invalid miyinvertor base url %q", apperr.ErrSourceUnavailable, baseURL)
	}
	client := &Client{
		baseURL:    strings.TrimRight(parsed.String(), "/"),
		httpClient: &http.Client{},
		timeout:    defaultTimeout,
		retryDelay: defaultRetryDelay,
		now:        time.Now,
	}
	for _, option := range options {
		option(client)
	}
	httpClient := *client.httpClient
	previousCheck := httpClient.CheckRedirect
	origin := parsed.Scheme + "://" + parsed.Host
	httpClient.CheckRedirect = func(request *http.Request, via []*http.Request) error {
		if len(via) >= 10 {
			return fmt.Errorf("%w: too many redirects", apperr.ErrSourceUnavailable)
		}
		if request.URL.Scheme+"://"+request.URL.Host != origin {
			return fmt.Errorf("%w: redirect outside configured origin", apperr.ErrSourceUnavailable)
		}
		if previousCheck != nil {
			return previousCheck(request, via)
		}
		return nil
	}
	client.httpClient = &httpClient
	return client, nil
}

// FetchPage retrieves one operator page.
func (c *Client) FetchPage(ctx context.Context, page Page) (PagePayload, error) {
	scope, err := ScopeForPage(page)
	if err != nil {
		return PagePayload{}, err
	}
	region, err := RegionForPage(page)
	if err != nil {
		return PagePayload{}, err
	}
	payload, err := c.fetchPage(ctx, scope)
	if err != nil {
		return PagePayload{}, err
	}
	payload.Region = region
	return payload, nil
}

// ID returns the stable source identity.
func (c *Client) ID() model.SourceID { return SourceID }

// Capabilities returns the regions and operators this plugin covers.
func (c *Client) Capabilities() []source.Capability { return Capabilities() }

// Fetch retrieves every enabled operator page of the requested region and
// returns one independent outcome per operator. A failed page never cancels,
// overwrites, or rejects another operator's payload; request-level problems
// (an unsupported region or capability) are returned as the second result.
func (c *Client) Fetch(ctx context.Context, request source.FetchRequest) ([]source.OperatorFetch, error) {
	if request.Kind != source.CapabilitySchedules {
		return nil, fmt.Errorf("%w: miyinvertor does not provide %q", apperr.ErrRegionUnsupported, request.Kind)
	}
	scopes, err := Scopes(request.Region)
	if err != nil {
		return nil, err
	}
	fetches := make([]source.OperatorFetch, 0, len(scopes))
	for _, scope := range scopes {
		page, err := c.FetchPage(ctx, scope.Page)
		if err != nil {
			fetches = append(fetches, source.OperatorFetch{
				Operator:     scope.Operator,
				OperatorName: scope.OperatorName,
				Err:          fmt.Errorf("operator %s page %s: %w", scope.Operator, scope.Page, err),
			})
			continue
		}
		fetches = append(fetches, source.OperatorFetch{
			Operator:     scope.Operator,
			OperatorName: scope.OperatorName,
			Payload: source.RawPayload{
				Source:           SourceID,
				Region:           request.Region,
				Kind:             request.Kind,
				StructureVersion: PayloadStructureVersion,
				Body:             page.Body,
				FetchedAt:        page.FetchedAt,
				CacheMaxAge:      page.CacheMaxAge,
				HasCacheMaxAge:   page.HasCacheMaxAge,
			},
		})
	}
	return fetches, nil
}

// FetchOperator fetches exactly one approved operator page endpoint. A route
// that does not match the page's declared region and operator is rejected
// before any HTTP request, so a policy cannot redirect one operator's route to
// another page or origin.
func (c *Client) FetchOperator(ctx context.Context, request source.OperatorEndpointRequest) ([]source.OperatorFetch, error) {
	if request.Kind != source.CapabilitySchedules {
		return nil, fmt.Errorf("%w: miyinvertor does not provide %q", apperr.ErrRegionUnsupported, request.Kind)
	}
	scope, err := ScopeForPage(Page(request.Endpoint))
	if err != nil {
		return nil, err
	}
	if scope.Region != request.Region || scope.Operator != request.Operator {
		return nil, fmt.Errorf("%w: miyinvertor route %s does not belong to %s/%s", apperr.ErrRegionUnsupported, request.Endpoint, request.Region, request.Operator)
	}
	page, err := c.FetchPage(ctx, Page(request.Endpoint))
	if err != nil {
		return []source.OperatorFetch{{
			Operator:     scope.Operator,
			OperatorName: scope.OperatorName,
			Err:          fmt.Errorf("operator %s page %s: %w", scope.Operator, scope.Page, err),
		}}, nil
	}
	return []source.OperatorFetch{{
		Operator:     scope.Operator,
		OperatorName: scope.OperatorName,
		Payload: source.RawPayload{
			Source:           SourceID,
			Region:           request.Region,
			Kind:             request.Kind,
			StructureVersion: PayloadStructureVersion,
			Body:             page.Body,
			FetchedAt:        page.FetchedAt,
			CacheMaxAge:      page.CacheMaxAge,
			HasCacheMaxAge:   page.HasCacheMaxAge,
		},
	}}, nil
}

func (c *Client) fetchPage(ctx context.Context, scope OperatorScope) (PagePayload, error) {
	endpoint := c.baseURL + "/grafik/" + string(scope.Page)
	var lastErr error
	for attempt := 0; attempt < 2; attempt++ {
		if attempt > 0 && !sleep(ctx, c.retryDelay) {
			return PagePayload{}, fmt.Errorf("fetch miyinvertor page %s: %w", scope.Page, ctx.Err())
		}
		payload, err, retry := c.attempt(ctx, endpoint, scope)
		if err == nil {
			return payload, nil
		}
		lastErr = err
		if !retry || ctx.Err() != nil {
			return PagePayload{}, err
		}
	}
	return PagePayload{}, lastErr
}

func (c *Client) attempt(ctx context.Context, endpoint string, scope OperatorScope) (PagePayload, error, bool) {
	observation := source.NewAttemptObservation()
	requestCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	request, err := http.NewRequestWithContext(
		httptrace.WithClientTrace(requestCtx, observation.Trace()),
		http.MethodGet, endpoint, nil,
	)
	if err != nil {
		wrapped := fmt.Errorf("build miyinvertor request: %w", err)
		source.EmitOutboundFailure(c.logger, false, observation, http.MethodGet, "build", 0, wrapped, c.attemptFields(scope)...)
		return PagePayload{}, wrapped, false
	}
	request.Header.Set("User-Agent", userAgent)
	request.Header.Set("Accept", "text/html")
	region, _ := RegionForPage(scope.Page)
	recorder, attemptID := source.BeginHistoryAttempt(ctx, string(SourceID), string(region), string(scope.Page))
	facts := source.AttemptFacts{}
	if recorder != nil {
		defer func() {
			facts.Elapsed = observation.Elapsed()
			facts.Reused = observation.Reused()
			_ = recorder.Finish(ctx, attemptID, facts)
		}()
	}

	response, err := c.httpClient.Do(request)
	if response != nil {
		facts.Status = response.StatusCode
	}
	if err != nil {
		facts.Class = "transport"
		if ctx.Err() != nil {
			facts.Class = "cancelled"
		}
		retry := ctx.Err() == nil
		wrapped := fmt.Errorf("fetch miyinvertor page %s: %w: %w", scope.Page, apperr.ErrSourceUnavailable, err)
		if !source.CallerCanceled(ctx) {
			source.EmitOutboundFailure(c.logger, retry, observation, http.MethodGet, "transport", 0, err, c.attemptFields(scope)...)
		}
		return PagePayload{}, wrapped, retry
	}
	defer func() { _ = response.Body.Close() }()
	body, readErr := io.ReadAll(io.LimitReader(response.Body, maxBodyBytes+1))
	facts.Bytes = int64(len(body))
	if readErr != nil {
		facts.Class = "read"
		if ctx.Err() != nil {
			facts.Class = "cancelled"
		}
		retry := ctx.Err() == nil
		wrapped := fmt.Errorf("read miyinvertor page %s: %w: %w", scope.Page, apperr.ErrSourceUnavailable, readErr)
		if !source.CallerCanceled(ctx) {
			source.EmitOutboundFailure(c.logger, retry, observation, http.MethodGet, "read", response.StatusCode, readErr, c.attemptFields(scope)...)
		}
		return PagePayload{}, wrapped, retry
	}
	if response.StatusCode != http.StatusOK {
		facts.Class = "status"
		err := fmt.Errorf("%w: miyinvertor page %s returned status %d", apperr.ErrSourceUnavailable, scope.Page, response.StatusCode)
		retry := response.StatusCode >= 500
		source.EmitOutboundFailure(c.logger, retry, observation, http.MethodGet, "status", response.StatusCode, err, c.attemptFields(scope)...)
		return PagePayload{}, err, retry
	}
	if len(body) > maxBodyBytes {
		facts.Class = "size"
		err := fmt.Errorf("%w: page %s exceeds %d bytes", ErrPageTooLarge, scope.Page, maxBodyBytes)
		source.EmitOutboundFailure(c.logger, false, observation, http.MethodGet, "body", response.StatusCode, err, c.attemptFields(scope)...)
		return PagePayload{}, err, false
	}
	facts.Succeeded = true
	source.CaptureHistoryBody(ctx, recorder, attemptID, body, response.Request != nil && response.Request != request)

	payload := PagePayload{
		Page:         scope.Page,
		Operator:     scope.Operator,
		OperatorName: scope.OperatorName,
		Body:         body,
		FetchedAt:    c.now().UTC(),
		StatusCode:   response.StatusCode,
	}
	if maxAge, ok := parseCacheMaxAge(response.Header.Get("Cache-Control")); ok {
		payload.CacheMaxAge = maxAge
		payload.HasCacheMaxAge = true
	}
	return payload, nil, false
}

// attemptFields returns the bounded source identity of one attempt. Values are
// rebuilt per call, so concurrent attempts never share attribute state.
func (c *Client) attemptFields(scope OperatorScope) []logging.Field {
	fields := []logging.Field{
		logging.Source(string(SourceID)),
		logging.Operator(string(scope.Operator)),
	}
	if region, err := RegionForPage(scope.Page); err == nil {
		fields = append(fields, logging.Region(string(region)))
	}
	return fields
}

func parseCacheMaxAge(header string) (time.Duration, bool) {
	for _, directive := range strings.Split(header, ",") {
		directive = strings.TrimSpace(directive)
		value, found := strings.CutPrefix(directive, "s-maxage=")
		if !found {
			continue
		}
		seconds, err := strconv.Atoi(value)
		if err != nil || seconds < 0 {
			return 0, false
		}
		return time.Duration(seconds) * time.Second, true
	}
	return 0, false
}

func sleep(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// Source is the active-pipeline miyinvertor plugin. The client itself carries
// the plugin methods, so there is exactly one type and one Fetch contract; the
// alias keeps the plugin name used by construction and tests.
type Source = Client

// NewSource returns the miyinvertor source plugin. It implements
// source.OperatorSource and returns one independent outcome per operator page.
func NewSource(client *Client) (*Source, error) {
	if client == nil {
		return nil, fmt.Errorf("%w: miyinvertor source requires a client", apperr.ErrSourceUnavailable)
	}
	return client, nil
}
