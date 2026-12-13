package telegram

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"energy-mk/internal/logging"
)

const (
	defaultPollTimeout = 30 * time.Second
	defaultPollLimit   = 100
	defaultMaxAttempts = 5
	defaultBaseBackoff = time.Second
	defaultMaxBackoff  = 30 * time.Second
	pendingBatch       = 100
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
	// DispatchLock serializes one update's reload, handler execution and
	// acknowledgement against a subject deletion completing in the same
	// process. The composition root injects the same locker into the privacy
	// service, so deletion either waits for an in-flight handler or the drain
	// reloads the redacted payload after deletion and never dispatches stale
	// content. A nil lock leaves dispatch unlocked; production composition
	// must wire it.
	DispatchLock sync.Locker
}

// failureMarker is the optional inbox capability for retaining a terminal
// failure. SQLInbox implements it; other inboxes fall back to MarkProcessed so
// acknowledgment semantics stay the same.
type failureMarker interface {
	MarkFailed(ctx context.Context, updateID int64, reason string) error
}

// Poller owns the update offset and the durable inbox drain.
type Poller struct {
	api          *API
	inbox        Inbox
	handler      Handler
	logger       *slog.Logger
	limit        int
	timeout      time.Duration
	maxAttempts  int
	baseBackoff  time.Duration
	maxBackoff   time.Duration
	attempts     map[int64]int
	dispatchLock sync.Locker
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
		api:          options.API,
		inbox:        options.Inbox,
		handler:      options.Handler,
		logger:       logger,
		limit:        options.Limit,
		timeout:      options.Timeout,
		maxAttempts:  options.MaxAttempts,
		baseBackoff:  options.BaseBackoff,
		maxBackoff:   options.MaxBackoff,
		attempts:     make(map[int64]int),
		dispatchLock: options.DispatchLock,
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
		failures++
		// A Bot API exchange failure already produced its attempt record at the
		// API boundary. The loop records only failures it owns itself: offset,
		// commit, inbox, acknowledgement, or a non-exchange handler failure.
		if !isExchangeFailure(err) {
			failure := []any{"stage", errorStage(err), "result", "error"}
			if updateID, ok := errorUpdateID(err); ok {
				failure = append(failure, "update_id", updateID)
			}
			failure = append(failure, logErrorAttrs(err)...)
			p.logger.Error("telegram poll failed", failure...)
		}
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
	if p.logger.Enabled(ctx, slog.LevelDebug) {
		logging.EmitContext(ctx, p.logger, slog.LevelDebug, logging.MsgTelegramPollCompleted,
			logging.Component("telegram"), logging.Stage("poll"), logging.Count(int64(len(updates))))
	}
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
	if p.logger.Enabled(ctx, slog.LevelDebug) {
		logging.EmitContext(ctx, p.logger, slog.LevelDebug, logging.MsgTelegramPollCompleted,
			logging.Component("telegram"), logging.Stage("commit"), logging.Count(int64(len(updates))))
	}
	return len(updates), nil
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
		if err := p.processEntry(ctx, entry); err != nil {
			return err
		}
	}
	return nil
}

// processEntry reloads one update under the dispatch lock and keeps the lock
// through the redacted acknowledgement or the handler call. A deletion
// completing in the same process therefore either waits for an in-flight
// handler or commits first, after which this reload sees the redacted payload
// and acknowledges it without dispatch.
func (p *Poller) processEntry(ctx context.Context, entry InboxEntry) error {
	p.lockDispatch()
	defer p.unlockDispatch()
	current, found, err := p.inbox.PendingEntry(ctx, entry.UpdateID)
	if err != nil {
		return withStage("inbox", err)
	}
	if !found {
		return nil
	}
	entry = current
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
		return nil
	}
	if update.Message == nil && update.CallbackQuery == nil {
		if err := p.inbox.MarkProcessed(ctx, entry.UpdateID); err != nil {
			return withUpdateStage(ackStage, entry.UpdateID, err)
		}
		delete(p.attempts, entry.UpdateID)
		return nil
	}
	if p.logger.Enabled(ctx, slog.LevelDebug) {
		p.logger.DebugContext(ctx, "telegram update draining", "stage", "drain", "result", "start")
	}
	if err := p.handler.Handle(ctx, update); err != nil {
		p.attempts[entry.UpdateID]++
		attempt := p.attempts[entry.UpdateID]
		// A handler failure is a Bot API exchange failure whose attempt was
		// already recorded. Only the terminal drop below is owned here.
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
		return nil
	}
	delete(p.attempts, entry.UpdateID)
	if err := p.inbox.MarkProcessed(ctx, entry.UpdateID); err != nil {
		return withUpdateStage(ackStage, entry.UpdateID, err)
	}
	if p.logger.Enabled(ctx, slog.LevelDebug) {
		p.logger.DebugContext(ctx, "telegram update processed", "stage", "drain", "result", "ok")
	}
	return nil
}

// lockDispatch takes the shared deletion lock when one is configured.
func (p *Poller) lockDispatch() {
	if p.dispatchLock != nil {
		p.dispatchLock.Lock()
	}
}

func (p *Poller) unlockDispatch() {
	if p.dispatchLock != nil {
		p.dispatchLock.Unlock()
	}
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
