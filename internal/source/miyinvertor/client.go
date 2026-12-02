package miyinvertor

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
)

const (
	defaultTimeout    = 30 * time.Second
	defaultRetryDelay = 500 * time.Millisecond
	userAgent         = "energy-mk-miyinvertor-source/1"
)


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

// Client fetches public operator pages with a per-request timeout, at most one
// transient retry, no retry for 4xx responses, and observed cache-directive
// reporting.
type Client struct {
	baseURL    string
	httpClient *http.Client
	timeout    time.Duration
	retryDelay time.Duration
	now        func() time.Time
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
	requestCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	request, err := http.NewRequestWithContext(requestCtx, http.MethodGet, endpoint, nil)
	if err != nil {
		return PagePayload{}, fmt.Errorf("build miyinvertor request: %w", err), false
	}
	request.Header.Set("User-Agent", userAgent)
	request.Header.Set("Accept", "text/html")

	response, err := c.httpClient.Do(request)
	if err != nil {
		retry := ctx.Err() == nil
		return PagePayload{}, fmt.Errorf("fetch miyinvertor page %s: %w: %w", scope.Page, apperr.ErrSourceUnavailable, err), retry
	}
	defer func() { _ = response.Body.Close() }()
	body, readErr := io.ReadAll(response.Body)
	if readErr != nil {
		return PagePayload{}, fmt.Errorf("read miyinvertor page %s: %w: %w", scope.Page, apperr.ErrSourceUnavailable, readErr), ctx.Err() == nil
	}
	if response.StatusCode != http.StatusOK {
		err := fmt.Errorf("%w: miyinvertor page %s returned status %d", apperr.ErrSourceUnavailable, scope.Page, response.StatusCode)
		retry := response.StatusCode >= 500
		return PagePayload{}, err, retry
	}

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
