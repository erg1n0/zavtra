package live

import (
	"context"
	"errors"
	"sync"
	"time"

	"energy-mk/internal/store"
)

type flightKey struct {
	generation int64
	digest     string
	region     string
	window     string
}

type boxedOutcome[T any] struct {
	value T
}

// flight is one in-process regional request shared by scheduler and delivery
// callers. Waiters never reserve or issue their own request.
type flight struct {
	done  chan struct{}
	value any
	err   error

	// scheduledRequested and started are guarded by Coordinator.mu.
	scheduledRequested bool
	started            bool
	startedAt          time.Time

	// cadenceCommitted is guarded by cadenceMu.
	cadenceMu        sync.Mutex
	cadenceCommitted bool
}

// Do reserves and runs one regional Svitlo request, or joins the in-flight
// request for the same authorization digest, region and window. The callback
// runs once, only after the durable reservation is consumed, and its outcome
// is delivered to every waiter. Cancellation before the request starts
// releases the reservation; a started request remains counted.
func Do[T any](ctx context.Context, c *Coordinator, req Request, run func(context.Context, Lease) (T, error)) (T, error) {
	var zero T
	if ctx == nil {
		ctx = context.Background()
	}
	if c == nil || run == nil {
		return zero, ErrRequestInvalid
	}
	if err := c.validateRequest(req); err != nil {
		return zero, err
	}
	key := flightKey{
		generation: req.Authorization.Generation,
		digest:     req.Authorization.Snapshot.Digest,
		region:     req.Region,
		window:     req.Window,
	}
	cadenceChecked := false
	for {
		c.mu.Lock()
		existing, ok := c.flights[key]
		if ok {
			if req.Mode == ModeScheduled && !existing.scheduledRequested && !cadenceChecked {
				c.mu.Unlock()
				if err := c.checkScheduledDue(ctx, req, c.now().UTC()); err != nil {
					return zero, err
				}
				cadenceChecked = true
				continue
			}
			if req.Mode == ModeScheduled {
				existing.scheduledRequested = true
			}
			started, startedAt := existing.started, existing.startedAt
			afterJoin := c.afterJoin
			c.mu.Unlock()
			if afterJoin != nil {
				afterJoin()
			}
			if req.Mode == ModeScheduled && started {
				if err := c.ensureScheduledStartCadence(ctx, existing, req, startedAt); err != nil {
					return zero, err
				}
			}
			select {
			case <-existing.done:
			case <-ctx.Done():
				return zero, ctx.Err()
			}
			if existing.err != nil {
				return zero, existing.err
			}
			box, ok := existing.value.(boxedOutcome[T])
			if !ok {
				return zero, errCoordinatorOutcomeMismatch
			}
			return box.value, nil
		}
		if req.Mode == ModeScheduled && !cadenceChecked {
			c.mu.Unlock()
			if err := c.checkScheduledDue(ctx, req, c.now().UTC()); err != nil {
				return zero, err
			}
			cadenceChecked = true
			continue
		}
		f := &flight{done: make(chan struct{})}
		if req.Mode == ModeScheduled {
			f.scheduledRequested = true
		}
		c.flights[key] = f
		c.mu.Unlock()

		now := c.now().UTC()
		wrapped := func(ctx context.Context, lease Lease) (any, error) {
			value, err := run(ctx, lease)
			if err != nil {
				return nil, err
			}
			return boxedOutcome[T]{value: value}, nil
		}
		value, err := c.lead(ctx, req, f, key, now, wrapped)
		if err != nil {
			return zero, err
		}
		box, ok := value.(boxedOutcome[T])
		if !ok {
			return zero, errCoordinatorOutcomeMismatch
		}
		return box.value, nil
	}
}

func (c *Coordinator) lead(ctx context.Context, req Request, f *flight, key flightKey, now time.Time, run func(context.Context, Lease) (any, error)) (any, error) {
	if err := ctx.Err(); err != nil {
		c.finish(key, f, nil, err)
		return nil, err
	}
	if err := c.acquireConcurrency(req); err != nil {
		c.finish(key, f, nil, err)
		return nil, err
	}
	defer c.releaseConcurrency(req.Region)
	limits := req.Authorization.Snapshot.Grant.Limits
	id := c.newID()
	if !validCoordinatorID(id) {
		err := ErrRequestInvalid
		c.finish(key, f, nil, err)
		return nil, err
	}
	reservation, err := store.ReserveSvitloRequest(ctx, c.db, store.SvitloReserveRequestInput{
		ID:              id,
		GrantGeneration: req.Authorization.Generation,
		RegionID:        req.Region,
		At:              now,
		ExpiresAt:       reservationExpiry(now, limits),
	})
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			c.releaseMaybeCommitted(ctx, id, now)
			err = errors.Join(ctxErr, err)
		}
		c.finish(key, f, nil, err)
		return nil, err
	}

	if hook := c.beforeConsume; hook != nil {
		if hookErr := hook(ctx, reservation); hookErr != nil {
			releaseErr := c.releaseReservation(ctx, id, now)
			err = hookErr
			if releaseErr != nil && !errors.Is(releaseErr, store.ErrSvitloReservationStarted) {
				err = errors.Join(err, releaseErr)
			}
			c.finish(key, f, nil, err)
			return nil, err
		}
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		releaseErr := c.releaseReservation(ctx, id, now)
		err = ctxErr
		if releaseErr != nil && !errors.Is(releaseErr, store.ErrSvitloReservationStarted) {
			err = errors.Join(err, releaseErr)
		}
		c.finish(key, f, nil, err)
		return nil, err
	}

	if err := c.consumeReservation(ctx, id, now); err != nil {
		releaseErr := c.releaseReservation(ctx, id, now)
		if releaseErr != nil && !errors.Is(releaseErr, store.ErrSvitloReservationStarted) && !errors.Is(releaseErr, store.ErrSvitloReservation) {
			err = errors.Join(err, releaseErr)
		}
		c.finish(key, f, nil, err)
		return nil, err
	}

	c.mu.Lock()
	f.started = true
	f.startedAt = now
	scheduled := req.Mode == ModeScheduled || f.scheduledRequested
	c.mu.Unlock()

	if scheduled {
		if err := c.ensureScheduledStartCadence(ctx, f, req, now); err != nil {
			c.finish(key, f, nil, err)
			return nil, err
		}
	}

	lease := Lease{Reservation: reservation, StartedAt: now}
	value, runErr := run(ctx, lease)
	completedAt := c.now().UTC()
	if runErr == nil {
		c.mu.Lock()
		scheduled = scheduled || f.scheduledRequested
		c.mu.Unlock()
		if scheduled {
			if err := c.ensureScheduledStartCadence(ctx, f, req, now); err != nil {
				c.finish(key, f, nil, err)
				return nil, err
			}
		}
		if err := c.recordSuccessCadence(ctx, req, completedAt); err != nil {
			c.finish(key, f, nil, err)
			return nil, err
		}
	}
	c.finish(key, f, value, runErr)
	return value, runErr
}

func (c *Coordinator) releaseMaybeCommitted(ctx context.Context, id string, at time.Time) {
	dctx, cancel := durableContext(ctx)
	defer cancel()
	if _, present, err := store.ReadSvitloRequestReservation(dctx, c.db, id); err != nil || !present {
		return
	}
	_ = store.ReleaseSvitloRequest(dctx, c.db, id, at)
}

func (c *Coordinator) finish(key flightKey, f *flight, value any, err error) {
	c.mu.Lock()
	f.value = value
	f.err = err
	if c.flights[key] == f {
		delete(c.flights, key)
	}
	c.mu.Unlock()
	close(f.done)
}
