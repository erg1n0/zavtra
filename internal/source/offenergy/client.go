package offenergy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"strings"
	"sync"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/logging"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
)

const (
	defaultTimeout      = 15 * time.Second
	defaultRetryDelay   = 500 * time.Millisecond
	defaultMaxBodyBytes = 4 << 20
	userAgent           = "energy-mk-official-source/1"
)

var errEndpointTooLarge = fmt.Errorf("%w: official endpoint response too large", apperr.ErrSourceUnavailable)

// capacityFailure marks a response rejected for exceeding the configured body
// bound before parsing. The type stays unexported; the poll boundary discovers
// it through the CapacityFailure method without a new exported error API.
type capacityFailure struct{ err error }

func (e *capacityFailure) Error() string { return e.err.Error() }
func (e *capacityFailure) Unwrap() error { return e.err }
func (e *capacityFailure) CapacityFailure() bool {
	return true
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

// WithTimeout sets the per-request timeout. The default is 15 seconds.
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

// WithMaxBodyBytes bounds one endpoint response. The default is 4 MiB.
func WithMaxBodyBytes(limit int64) Option {
	return func(c *Client) {
		if limit > 0 {
			c.maxBodyBytes = limit
		}
	}
}

// WithNow injects the clock used for the round fetch instant.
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

// Client is the narrow, operator-isolated reader of the five observed public
// endpoints. It implements source.OperatorSource and issues bounded, idempotent
// GETs: one retry for a transport error or 5xx, never for a 4xx, parse
// failure, oversized body, or cancellation, and it follows redirects only
// within its configured origin.
type Client struct {
	baseURL      string
	httpClient   *http.Client
	timeout      time.Duration
	retryDelay   time.Duration
	maxBodyBytes int64
	now          func() time.Time
	logger       *slog.Logger
}

// NewClient returns a client for the supplied base URL, for example
// "https://off.energy.mk.ua".
func NewClient(baseURL string, options ...Option) (*Client, error) {
	parsed, err := url.Parse(strings.TrimSpace(baseURL))
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return nil, fmt.Errorf("%w: invalid official base url %q", apperr.ErrSourceUnavailable, baseURL)
	}
	client := &Client{
		baseURL:      strings.TrimRight(parsed.String(), "/"),
		httpClient:   &http.Client{},
		timeout:      defaultTimeout,
		retryDelay:   defaultRetryDelay,
		maxBodyBytes: defaultMaxBodyBytes,
		now:          time.Now,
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

// ID returns the stable source identity.
func (c *Client) ID() model.SourceID { return SourceID }

// Capabilities returns the region and operator this source covers.
func (c *Client) Capabilities() []source.Capability {
	return []source.Capability{{
		Region:    Region,
		Kind:      source.CapabilitySchedules,
		Official:  true,
		Operators: []model.OperatorID{Operator},
	}}
}

// Fetch retrieves the five endpoints for one Mykolaiv round and returns a
// single operator outcome. GPV, time-series, or active-day failure is the
// operator's failure; a catalogue failure is retained in the payload so
// emergency evidence fails closed without discarding usable schedules.
func (c *Client) Fetch(ctx context.Context, request source.FetchRequest) ([]source.OperatorFetch, error) {
	if request.Kind != source.CapabilitySchedules {
		return nil, fmt.Errorf("%w: official source does not provide %q", apperr.ErrRegionUnsupported, request.Kind)
	}
	if request.Region != Region {
		return nil, fmt.Errorf("%w: official source does not cover region %s", apperr.ErrRegionUnsupported, request.Region)
	}
	body, fetchedAt, err := c.fetchRound(ctx)
	outcome := source.OperatorFetch{Operator: Operator, OperatorName: OperatorName}
	if err != nil {
		outcome.Err = err
		return []source.OperatorFetch{outcome}, nil
	}
	outcome.Payload = source.RawPayload{
		Source:           SourceID,
		Region:           request.Region,
		Kind:             request.Kind,
		StructureVersion: PayloadVersion,
		Body:             body,
		FetchedAt:        fetchedAt,
	}
	return []source.OperatorFetch{outcome}, nil
}

// FetchOperator fetches the single approved schedule route for the official
// operator. Any other endpoint, region, or operator is rejected before any
// request is issued.
func (c *Client) FetchOperator(ctx context.Context, request source.OperatorEndpointRequest) ([]source.OperatorFetch, error) {
	if request.Kind != source.CapabilitySchedules {
		return nil, fmt.Errorf("%w: official source does not provide %q", apperr.ErrRegionUnsupported, request.Kind)
	}
	if request.Region != Region || request.Operator != Operator || request.Endpoint != "gpv" {
		return nil, fmt.Errorf("%w: official route %s does not belong to %s/%s", apperr.ErrRegionUnsupported, request.Endpoint, request.Region, request.Operator)
	}
	return c.Fetch(ctx, source.FetchRequest{Region: request.Region, Kind: request.Kind})
}

// PartialBundleError carries independently fetched catalogue evidence even
// when a required schedule endpoint failed the same round.
type PartialBundleError struct {
	GAV  Catalogue
	SGAV Catalogue
	Err  error
}

func (e *PartialBundleError) Error() string { return e.Err.Error() }
func (e *PartialBundleError) Unwrap() error { return e.Err }

// FetchBundle fetches one round and returns the typed, validated bundle. The
// app slice can use it without re-decoding the envelope.
func (c *Client) FetchBundle(ctx context.Context) (Bundle, error) {
	body, fetchedAt, err := c.fetchRound(ctx)
	if err != nil {
		return Bundle{}, err
	}
	return ParseBundle(body, fetchedAt)
}

// FetchScheduleOnly fetches only the GPV schedule endpoints for a recovery
// validation. It never re-fetches GAV/SGAV catalogues that were already
// observed independently in the same round.
func (c *Client) FetchScheduleOnly(ctx context.Context) ([]source.OperatorFetch, error) {
	body, fetchedAt, err := c.fetchRoundEndpoints(ctx, scheduleEndpoints())
	outcome := source.OperatorFetch{Operator: Operator, OperatorName: OperatorName}
	if err != nil {
		outcome.Err = err
		return []source.OperatorFetch{outcome}, nil
	}
	outcome.Payload = source.RawPayload{
		Source:           SourceID,
		Region:           Region,
		Kind:             source.CapabilitySchedules,
		StructureVersion: PayloadVersion,
		Body:             body,
		FetchedAt:        fetchedAt,
	}
	return []source.OperatorFetch{outcome}, nil
}

// FetchEvidence fetches only the independent GAV/SGAV catalogue endpoints.
// It is used when schedule endpoints are unusable so a received emergency
// marker is never silently discarded by the round failure.
func (c *Client) FetchEvidence(ctx context.Context) (Catalogue, Catalogue, error) {
	fetchedAt := c.now().UTC()
	gavBody, gavCapture, gavErr := c.fetch(ctx, PathGAVQueues)
	sgavBody, sgavCapture, sgavErr := c.fetch(ctx, PathSGAVQueues)
	if ctx.Err() != nil {
		return Catalogue{}, Catalogue{}, fmt.Errorf("%w: official evidence fetch cancelled: %w", apperr.ErrSourceUnavailable, ctx.Err())
	}
	// An overflowed evidence round retains neither body: a sibling catalogue
	// must not survive as evidence for a round that failed acquisition.
	if !errors.Is(gavErr, errEndpointTooLarge) && !errors.Is(sgavErr, errEndpointTooLarge) {
		for _, capture := range []func(){gavCapture, sgavCapture} {
			if capture != nil {
				capture()
			}
		}
	}
	gav := parseCatalogue(gavBody, errText(gavErr), CatalogueGAV, fetchedAt)
	sgav := parseCatalogue(sgavBody, errText(sgavErr), CatalogueSGAV, fetchedAt)
	return gav, sgav, nil
}

func errText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

type endpoint struct {
	name     string
	path     string
	required bool
}

func roundEndpoints() []endpoint {
	return []endpoint{
		{name: pathGPMID, path: PathGPVQueues, required: true},
		{name: pathTimeSeriesID, path: PathTimeSeries, required: true},
		{name: pathActiveID, path: PathActiveDays, required: true},
		{name: pathGAVID, path: PathGAVQueues},
		{name: pathSGAVID, path: PathSGAVQueues},
	}
}

func scheduleEndpoints() []endpoint {
	return []endpoint{
		{name: pathGPMID, path: PathGPVQueues, required: true},
		{name: pathTimeSeriesID, path: PathTimeSeries, required: true},
		{name: pathActiveID, path: PathActiveDays, required: true},
	}
}

// ParseEvidence reads only the independent GAV/SGAV catalogues from a round
// envelope, without requiring the schedule endpoints to be present.
func ParseEvidence(body []byte, fetchedAt time.Time) (Catalogue, Catalogue, error) {
	if fetchedAt.IsZero() {
		return Catalogue{}, Catalogue{}, fmt.Errorf("%w: missing fetch time", apperr.ErrSourceUnavailable)
	}
	var envelope endpointBundle
	if err := json.Unmarshal(body, &envelope); err != nil {
		return Catalogue{}, Catalogue{}, incompatible("decode evidence envelope: %v", err)
	}
	return parseCatalogue(envelope.GAV, envelope.Errors[pathGAVID], CatalogueGAV, fetchedAt),
		parseCatalogue(envelope.SGAV, envelope.Errors[pathSGAVID], CatalogueSGAV, fetchedAt), nil
}

func (c *Client) fetchRound(ctx context.Context) ([]byte, time.Time, error) {
	return c.fetchRoundEndpoints(ctx, roundEndpoints())
}

func (c *Client) fetchRoundEndpoints(ctx context.Context, endpoints []endpoint) ([]byte, time.Time, error) {
	fetchedAt := c.now().UTC()
	bodies := make([]json.RawMessage, len(endpoints))
	captures := make([]func(), len(endpoints))
	failures := make([]error, len(endpoints))

	var wait sync.WaitGroup
	for index := range endpoints {
		wait.Add(1)
		go func(index int) {
			defer wait.Done()
			body, capture, err := c.fetch(ctx, endpoints[index].path)
			if err != nil {
				failures[index] = err
				return
			}
			bodies[index] = body
			captures[index] = capture
		}(index)
	}
	wait.Wait()

	if err := ctx.Err(); err != nil {
		return nil, time.Time{}, fmt.Errorf("fetch official endpoints: %w", err)
	}
	var requiredErr error
	for index, entry := range endpoints {
		if errors.Is(failures[index], errEndpointTooLarge) {
			// Capacity failure precedes parsing, so no response body from this
			// round, including a successful sibling endpoint, becomes evidence.
			return nil, time.Time{}, failures[index]
		}
		if entry.required && failures[index] != nil && requiredErr == nil {
			requiredErr = fmt.Errorf("%s: %w", entry.path, failures[index])
		}
	}
	for _, capture := range captures {
		if capture != nil {
			capture()
		}
	}

	envelope := endpointBundle{Errors: make(map[string]string)}
	for index, entry := range endpoints {
		if failures[index] != nil {
			envelope.Errors[entry.name] = failures[index].Error()
			continue
		}
		switch entry.name {
		case pathGPMID:
			envelope.GPV = bodies[index]
		case pathTimeSeriesID:
			envelope.TimeSeries = bodies[index]
		case pathActiveID:
			envelope.Active = bodies[index]
		case pathGAVID:
			envelope.GAV = bodies[index]
		case pathSGAVID:
			envelope.SGAV = bodies[index]
		}
	}
	body, err := envelope.marshalLossless()
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("%w: encode endpoint envelope: %v", apperr.ErrPayloadIncompatible, err)
	}
	if requiredErr != nil {
		gav, sgav, _ := ParseEvidence(body, fetchedAt)
		return body, fetchedAt, &PartialBundleError{GAV: gav, SGAV: sgav, Err: requiredErr}
	}
	return body, fetchedAt, nil
}

func (c *Client) get(ctx context.Context, path string) (json.RawMessage, error) {
	body, capture, err := c.fetch(ctx, path)
	if err != nil {
		return nil, err
	}
	capture()
	return body, nil
}

// fetch performs the bounded GET and returns an unresolved body capture. The
// caller decides whether the round may retain any endpoint input, so an
// overflow in one endpoint never turns a sibling's successful response into
// evidence for a rejected round.
func (c *Client) fetch(ctx context.Context, path string) (json.RawMessage, func(), error) {
	var lastErr error
	for attempt := range 2 {
		if attempt > 0 && !sleep(ctx, c.retryDelay) {
			return nil, nil, fmt.Errorf("%w: %s: %w", apperr.ErrSourceUnavailable, path, ctx.Err())
		}
		body, capture, retry, err := c.attemptFetch(ctx, path)
		if err == nil {
			return body, capture, nil
		}
		lastErr = err
		if !retry || ctx.Err() != nil {
			return nil, nil, err
		}
	}
	return nil, nil, lastErr
}

// attempt issues one idempotent GET. Only a transport error detected before a
// response arrives, or a 5xx status, is retryable; a 4xx, an oversized body, a
// read failure, or cancellation is final.
// attempt issues one idempotent GET and reports retry eligibility. It does not
// capture the body: only a caller that owns the whole round may decide whether
// any endpoint input becomes evidence.
func (c *Client) attempt(ctx context.Context, path string) (json.RawMessage, bool, error) {
	body, _, retry, err := c.attemptFetch(ctx, path)
	return body, retry, err
}

func (c *Client) attemptFetch(ctx context.Context, path string) (json.RawMessage, func(), bool, error) {
	observation := source.NewAttemptObservation()
	requestCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	request, err := http.NewRequestWithContext(
		httptrace.WithClientTrace(requestCtx, observation.Trace()),
		http.MethodGet, c.baseURL+path, nil,
	)
	if err != nil {
		buildErr := fmt.Errorf("%w: build request for %s: %v", apperr.ErrSourceUnavailable, path, err)
		source.EmitOutboundFailure(c.logger, false, observation, http.MethodGet, "build", 0, buildErr, c.attemptFields()...)
		return nil, nil, false, buildErr
	}
	request.Header.Set("User-Agent", userAgent)
	request.Header.Set("Accept", "application/json")
	var endpointID string
	switch path {
	case PathGPVQueues:
		endpointID = "gpv"
	case PathTimeSeries:
		endpointID = "time_series"
	case PathActiveDays:
		endpointID = "active"
	case PathGAVQueues:
		endpointID = "gav"
	case PathSGAVQueues:
		endpointID = "sgav"
	}
	recorder, attemptID := source.BeginHistoryAttempt(ctx, string(SourceID), string(Region), endpointID)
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
		retry := ctx.Err() == nil
		transportErr := fmt.Errorf("%w: %s: %w", apperr.ErrSourceUnavailable, path, err)
		if !source.CallerCanceled(ctx) {
			source.EmitOutboundFailure(c.logger, retry, observation, http.MethodGet, "transport", 0, err, c.attemptFields()...)
		}
		return nil, nil, retry, transportErr
	}
	defer func() { _ = response.Body.Close() }()
	facts.Status = response.StatusCode
	body, readErr := io.ReadAll(io.LimitReader(response.Body, c.maxBodyBytes+1))
	facts.Bytes = int64(len(body))
	if readErr != nil {
		facts.Class = "read"
		if ctx.Err() != nil {
			facts.Class = "cancelled"
		}
		readFailure := fmt.Errorf("%w: read %s: %w", apperr.ErrSourceUnavailable, path, readErr)
		if !source.CallerCanceled(ctx) {
			source.EmitOutboundFailure(c.logger, false, observation, http.MethodGet, "read", response.StatusCode, readErr, c.attemptFields()...)
		}
		return nil, nil, false, readFailure
	}
	if response.StatusCode != http.StatusOK {
		facts.Class = "status"
		statusErr := fmt.Errorf("%w: %s returned status %d", apperr.ErrSourceUnavailable, path, response.StatusCode)
		retry := response.StatusCode >= 500
		source.EmitOutboundFailure(c.logger, retry, observation, http.MethodGet, "status", response.StatusCode, statusErr, c.attemptFields()...)
		return nil, nil, retry, statusErr
	}
	if int64(len(body)) > c.maxBodyBytes {
		facts.Class = "size"
		oversized := &capacityFailure{err: fmt.Errorf("%w: %s exceeds %d bytes", errEndpointTooLarge, path, c.maxBodyBytes)}
		source.EmitOutboundFailure(c.logger, false, observation, http.MethodGet, "body", response.StatusCode, oversized, c.attemptFields()...)
		return nil, nil, false, oversized
	}
	facts.Succeeded = true
	redirected := response.Request != nil && response.Request != request
	capture := func() {
		source.CaptureHistoryBody(ctx, recorder, attemptID, body, redirected)
	}
	return json.RawMessage(body), capture, false, nil
}

// attemptFields returns the bounded source identity of one attempt. Values are
// rebuilt per call, so concurrent attempts never share attribute state.
func (c *Client) attemptFields() []logging.Field {
	return []logging.Field{
		logging.Source(string(SourceID)),
		logging.Region(string(Region)),
		logging.Operator(string(Operator)),
	}
}

func sleep(ctx context.Context, delay time.Duration) bool {
	if delay <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
