package telegram

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"
)

const (
	defaultPollTimeout = 30 * time.Second
	defaultPollLimit   = 100
	defaultMaxAttempts = 5
	defaultBaseBackoff = time.Second
	defaultMaxBackoff  = 30 * time.Second
	pendingBatch       = 100
	// maxLoggedUpdateIDs bounds diagnostic update ID lists to one Telegram
	// getUpdates result, so logs stay small even if the client is misconfigured.
	maxLoggedUpdateIDs = 100
)

// ackStage labels inbox acknowledgement failures at the poll loop boundary.
const ackStage = "ack"

// Handler processes one durable update. Returning an error leaves the update
// pending so a later poll retries it; the router itself catches every domain
// error and replies with a friendly message, so handler errors are transport
// failures.
type Handler interface {
	Handle(ctx context.Context, update Update) error
}

// HandlerFunc adapts a function to Handler.
type HandlerFunc func(ctx context.Context, update Update) error

// Handle calls f.
func (f HandlerFunc) Handle(ctx context.Context, update Update) error { return f(ctx, update) }

// PollerOptions configures the long-polling loop.
type PollerOptions struct {
	API     *API
	Inbox   Inbox
	Handler Handler
	Logger  *slog.Logger
	Limit   int
	Timeout time.Duration
	// MaxAttempts bounds retries for one update that keeps failing. After the
	// bound the update is acknowledged and the failure is logged, so one poison
	// update cannot block every later update forever.
	MaxAttempts int
	BaseBackoff time.Duration
	MaxBackoff  time.Duration
}

// failureMarker is the optional inbox capability for retaining a terminal
// failure. SQLInbox implements it; other inboxes fall back to MarkProcessed so
// acknowledgment semantics stay the same.
type failureMarker interface {
	MarkFailed(ctx context.Context, updateID int64, reason string) error
}

// Poller owns the update offset and the durable inbox drain.
type Poller struct {
	api         *API
	inbox       Inbox
	handler     Handler
	logger      *slog.Logger
	limit       int
	timeout     time.Duration
	maxAttempts int
	baseBackoff time.Duration
	maxBackoff  time.Duration
	attempts    map[int64]int
}

// NewPoller validates the dependencies and applies defaults.
func NewPoller(options PollerOptions) (*Poller, error) {
	if options.API == nil {
		return nil, fmt.Errorf("telegram poller: missing api client")
	}
	if options.Inbox == nil {
		return nil, fmt.Errorf("telegram poller: missing inbox")
	}
	if options.Handler == nil {
		return nil, fmt.Errorf("telegram poller: missing handler")
	}
	logger := options.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	poller := &Poller{
		api:         options.API,
		inbox:       options.Inbox,
		handler:     options.Handler,
		logger:      logger,
		limit:       options.Limit,
		timeout:     options.Timeout,
		maxAttempts: options.MaxAttempts,
		baseBackoff: options.BaseBackoff,
		maxBackoff:  options.MaxBackoff,
		attempts:    make(map[int64]int),
	}
	if poller.limit <= 0 {
		poller.limit = defaultPollLimit
	}
	if poller.timeout <= 0 {
		poller.timeout = defaultPollTimeout
	}
	if poller.maxAttempts <= 0 {
		poller.maxAttempts = defaultMaxAttempts
	}
	if poller.baseBackoff <= 0 {
		poller.baseBackoff = defaultBaseBackoff
	}
	if poller.maxBackoff <= 0 {
		poller.maxBackoff = defaultMaxBackoff
	}
	return poller, nil
}

// Run polls until ctx is canceled. Expected shutdown is not an error.
func (p *Poller) Run(ctx context.Context) error {
	failures := 0
	for {
		if err := ctx.Err(); err != nil {
			return nil
		}
		err := p.PollOnce(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if err == nil {
			failures = 0
			continue
		}
		failure := []any{"stage", errorStage(err), "result", "error"}
		if updateID, ok := errorUpdateID(err); ok {
			failure = append(failure, "update_id", updateID)
		}
		failure = append(failure, logErrorAttrs(err)...)
		p.logger.Error("telegram poll failed", failure...)
		failures++
		if !p.wait(ctx, p.backoff(failures, err)) {
			return nil
		}
	}
}

// PollOnce drains the durable inbox, fetches one batch, commits it with the
// next offset, and drains the inbox again.
func (p *Poller) PollOnce(ctx context.Context) error {
	if err := p.ProcessPending(ctx); err != nil {
		return err
	}
	if _, err := p.FetchAndCommit(ctx); err != nil {
		return err
	}
	return p.ProcessPending(ctx)
}

// FetchAndCommit stores one getUpdates batch and advances the offset in the
// same transaction. Nothing is processed until that commit succeeds.
func (p *Poller) FetchAndCommit(ctx context.Context) (int, error) {
	offset, err := p.inbox.Offset(ctx)
	if err != nil {
		return 0, withStage("offset", err)
	}
	updates, err := p.api.GetUpdates(ctx, offset, p.limit, p.timeout)
	if err != nil {
		return 0, withStage("poll", err)
	}
	updateIDs := loggedUpdateIDs(updates)
	// Log the successful poll before committing so a commit failure still leaves
	// evidence of which updates were fetched. An empty result is logged too:
	// otherwise a stalled poll cannot be distinguished from an idle bot.
	p.logger.Info("telegram poll result",
		"stage", "poll",
		"result", "ok",
		"count", len(updates),
		"update_ids", updateIDs)
	if len(updates) == 0 {
		return 0, nil
	}
	next := offset
	for _, update := range updates {
		if update.UpdateID+1 > next {
			next = update.UpdateID + 1
		}
	}
	if err := p.inbox.Commit(ctx, updates, next); err != nil {
		return 0, withStage("commit", err)
	}
	p.logger.Info("telegram updates committed",
		"stage", "commit",
		"result", "ok",
		"count", len(updates),
		"update_ids", updateIDs)
	return len(updates), nil
}

// loggedUpdateIDs returns at most maxLoggedUpdateIDs update IDs for diagnostics.
func loggedUpdateIDs(updates []Update) []int64 {
	capacity := len(updates)
	if capacity > maxLoggedUpdateIDs {
		capacity = maxLoggedUpdateIDs
	}
	ids := make([]int64, 0, capacity)
	for _, update := range updates {
		if len(ids) == maxLoggedUpdateIDs {
			break
		}
		ids = append(ids, update.UpdateID)
	}
	return ids
}

// ProcessPending handles every unprocessed inbox update in order. A failed
// handler stops the drain so ordering is preserved and the update is retried.
func (p *Poller) ProcessPending(ctx context.Context) error {
	entries, err := p.inbox.Pending(ctx, pendingBatch)
	if err != nil {
		return withStage("inbox", err)
	}
	for _, entry := range entries {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var update Update
		if err := json.Unmarshal(entry.Payload, &update); err != nil {
			// A corrupt payload can never succeed; acknowledge it and keep the
			// failure visible instead of blocking the whole inbox.
			p.logger.Error("telegram update unreadable",
				"stage", "drain",
				"result", "unreadable",
				"update_id", entry.UpdateID,
				"error_class", "invalid_payload")
			reason := "corrupt payload"
			if err := p.acknowledgeFailure(ctx, entry.UpdateID, reason); err != nil {
				return err
			}
			continue
		}
		p.logger.Info("telegram update draining",
			"stage", "drain",
			"result", "start",
			"update_id", entry.UpdateID)
		if err := p.handler.Handle(ctx, update); err != nil {
			p.attempts[entry.UpdateID]++
			attempt := p.attempts[entry.UpdateID]
			failure := []any{
				"stage", "drain",
				"result", "error",
				"update_id", entry.UpdateID,
				"attempt", attempt,
			}
			failure = append(failure, logErrorAttrs(err)...)
			p.logger.Error("telegram update handling failed", failure...)
			if attempt < p.maxAttempts {
				return withStage("drain", err)
			}
			dropped := []any{
				"stage", "drain",
				"result", "dropped",
				"update_id", entry.UpdateID,
				"attempts", attempt,
			}
			dropped = append(dropped, logErrorAttrs(err)...)
			p.logger.Error("telegram update dropped after repeated failures", dropped...)
			delete(p.attempts, entry.UpdateID)
			if err := p.acknowledgeFailure(ctx, entry.UpdateID, "handler failed: "+errorClass(err)); err != nil {
				return err
			}
			continue
		}
		delete(p.attempts, entry.UpdateID)
		if err := p.inbox.MarkProcessed(ctx, entry.UpdateID); err != nil {
			return withUpdateStage(ackStage, entry.UpdateID, err)
		}
		p.logger.Info("telegram update processed",
			"stage", "drain",
			"result", "ok",
			"update_id", entry.UpdateID)
	}
	return nil
}

// acknowledgeFailure acknowledges a permanently failed update. Inboxes that can
// retain the terminal reason do so; every other inbox acknowledges with
// MarkProcessed, so a failed update is never retried forever.
func (p *Poller) acknowledgeFailure(ctx context.Context, updateID int64, reason string) error {
	var err error
	if marker, ok := p.inbox.(failureMarker); ok {
		err = marker.MarkFailed(ctx, updateID, reason)
	} else {
		err = p.inbox.MarkProcessed(ctx, updateID)
	}
	if err != nil {
		return withUpdateStage(ackStage, updateID, err)
	}
	return nil
}

func (p *Poller) backoff(failures int, err error) time.Duration {
	var apiErr *APIError
	if errors.As(err, &apiErr) && apiErr.RetryAfter > 0 {
		return apiErr.RetryAfter
	}
	delay := p.baseBackoff
	for i := 1; i < failures && delay < p.maxBackoff; i++ {
		delay *= 2
	}
	if delay > p.maxBackoff {
		delay = p.maxBackoff
	}
	return delay
}

func (p *Poller) wait(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
