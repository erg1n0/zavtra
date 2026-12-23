package delivery

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"

	"energy-mk/internal/apperr"
	"energy-mk/internal/store"
)

// refreshBoundary identifies the one bounded refresh allowance an attempt may
// consume before pacing and the one it may consume after pacing.
type refreshBoundary int

const (
	refreshBeforePacing refreshBoundary = iota
	refreshAfterPacing
)

// scheduleFailureError carries the actionable pre-send category alongside the
// underlying provider or database error. The wrapped error stays available for
// errors.Is/errors.As diagnostics and is never written into message text.
type scheduleFailureError struct {
	failure ScheduleFailure
	err     error
}

func (e *scheduleFailureError) Error() string {
	return fmt.Sprintf("%s: %v", e.failure, e.err)
}

func (e *scheduleFailureError) Unwrap() error { return e.err }

// failureOf extracts the pre-send category, including wrapped refresh sentinels.
func failureOf(err error) ScheduleFailure {
	if err == nil {
		return ScheduleFailureNone
	}
	var typed *scheduleFailureError
	if errors.As(err, &typed) {
		return typed.failure
	}
	switch {
	case errors.Is(err, ErrScheduleRefreshDenied), errors.Is(err, store.ErrSvitloBudget):
		return ScheduleFailureStaleFetch
	case errors.Is(err, ErrScheduleRefreshActivationChanged):
		return ScheduleFailure("activation_changed")
	case errors.Is(err, ErrScheduleRefreshAuthorityChanged), errors.Is(err, store.ErrSvitloFence), errors.Is(err, store.ErrSvitloScope), errors.Is(err, store.ErrSvitloAuthorization):
		return ScheduleFailureSourceEpochChanged
	case errors.Is(err, ErrScheduleRefreshConflict), errors.Is(err, apperr.ErrRefreshConflict):
		return ScheduleFailureRefreshConflict
	case errors.Is(err, apperr.ErrLeaseLost):
		return ScheduleFailureLeaseLost
	case errors.Is(err, ErrScheduleRefreshUnavailable):
		return ScheduleFailureRefreshUnavailable
	case errors.Is(err, context.Canceled):
		return ScheduleFailureCancelled
	default:
		return ScheduleFailureRefreshUnavailable
	}
}

type refreshKey struct {
	token    string
	boundary refreshBoundary
}

// refreshCall is one in-flight coalesced refresh. Participants wait on done;
// only the owner waits on the provider and closes it.
type refreshCall struct {
	done chan struct{}
	err  error
}

// scheduleRefreshCoordinator coalesces concurrent refresh work per source
// scope and bounds each attempt to one refresh per boundary. It holds no
// database state, so all network work necessarily happens outside a
// transaction.
type scheduleRefreshCoordinator struct {
	mu    sync.Mutex
	used  map[refreshKey]struct{}
	calls map[string]*refreshCall
}

func newScheduleRefreshCoordinator() *scheduleRefreshCoordinator {
	return &scheduleRefreshCoordinator{
		used:  make(map[refreshKey]struct{}),
		calls: make(map[string]*refreshCall),
	}
}

// join claims this attempt's boundary allowance and joins an existing refresh
// for the same scope or becomes its owner. ok is false when the attempt already
// consumed this boundary; the final send-start guard then decides.
func (c *scheduleRefreshCoordinator) join(token string, boundary refreshBoundary, scope string) (call *refreshCall, owner, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	key := refreshKey{token: token, boundary: boundary}
	if token != "" {
		if _, used := c.used[key]; used {
			return nil, false, false
		}
		c.used[key] = struct{}{}
	}
	if existing, found := c.calls[scope]; found {
		return existing, false, true
	}
	call = &refreshCall{done: make(chan struct{})}
	c.calls[scope] = call
	return call, true, true
}

// finish publishes the owner's outcome to every participant and lets a later
// boundary or attempt start fresh work.
func (c *scheduleRefreshCoordinator) finish(scope string, call *refreshCall, err error) {
	c.mu.Lock()
	call.err = err
	if c.calls[scope] == call {
		delete(c.calls, scope)
	}
	c.mu.Unlock()
	close(call.done)
}

// forget releases the per-attempt boundary markers after the attempt settles.
func (c *scheduleRefreshCoordinator) forget(token string) {
	if token == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.used, refreshKey{token: token, boundary: refreshBeforePacing})
	delete(c.used, refreshKey{token: token, boundary: refreshAfterPacing})
}

func refreshScope(profileID, sourceID string) string {
	return profileID + "\x00" + sourceID
}

// refreshScheduleIfStale validates the current evidence and, only when it is
// not strictly fresh, performs at most one coalesced bounded refresh for this
// boundary. It never holds a database transaction and never retries.
func (o *Outbox) refreshScheduleIfStale(ctx context.Context, item claimed, boundary refreshBoundary) error {
	if !item.Payload.RequiresFreshSchedule || o.strictSchedule == nil {
		return nil
	}
	now := o.now()
	validation, err := o.strictSchedule.ValidateSchedule(ctx, nil, item.ProfileID, item.SourceID, now)
	if err != nil {
		return &scheduleFailureError{failure: ScheduleFailureValidationError, err: err}
	}
	if validation.FreshFor(item.ProfileID, item.SourceID, now) {
		return nil
	}
	scope := refreshScope(item.ProfileID, item.SourceID)
	call, owner, ok := o.refreshes.join(item.ClaimToken, boundary, scope)
	if !ok {
		return nil
	}
	if owner {
		err := o.performRefresh(ctx, item)
		o.refreshes.finish(scope, call, err)
		return err
	}
	select {
	case <-call.done:
		return call.err
	case <-ctx.Done():
		return &scheduleFailureError{failure: ScheduleFailureCancelled, err: ctx.Err()}
	}
}

// performRefresh runs the provider refresh with the smaller of the send timeout
// and the claim's remaining lifetime, without extending or renewing the claim.
func (o *Outbox) performRefresh(ctx context.Context, item claimed) error {
	bounded, cancel, err := o.refreshBudget(ctx, item)
	if err != nil {
		return err
	}
	defer cancel()
	if err := o.strictSchedule.RefreshSchedule(bounded, item.ProfileID, item.SourceID); err != nil {
		return &scheduleFailureError{failure: failureOf(err), err: err}
	}
	// The production refresh service reports an expected shutdown or budget
	// cancellation as a nil return. A nil return after the bounded context
	// ended still means no refresh completed, so suppress with that cause;
	// the deferred cancel must not run before this check.
	if cause := bounded.Err(); cause != nil {
		return &scheduleFailureError{failure: failureOf(cause), err: cause}
	}
	return nil
}

// refreshBudget bounds refresh work by the claim already held. An expired or
// lost claim yields no refresh at all.
func (o *Outbox) refreshBudget(ctx context.Context, item claimed) (context.Context, context.CancelFunc, error) {
	var claimedUntil string
	err := o.db.QueryRowContext(ctx, `
SELECT claimed_until FROM deliveries
WHERE id=? AND state='in_flight' AND claimed_by=?`,
		item.DeliveryID, item.ClaimToken).Scan(&claimedUntil)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil, errClaimLost
	}
	if err != nil {
		return nil, nil, fmt.Errorf("read refresh claim budget: %w", store.Translate(err))
	}
	until := parseTime(claimedUntil)
	now := o.now()
	remaining := until.Sub(now)
	if remaining <= 0 {
		return nil, nil, errClaimLost
	}
	budget := o.cfg.SendTimeout
	if remaining < budget {
		budget = remaining
	}
	bounded, cancel := context.WithTimeout(ctx, budget)
	return bounded, cancel, nil
}
