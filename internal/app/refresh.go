package app

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/logging"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/store"
)

const (
	// refreshLeaseName is the scheduler lease that owns source polling.
	refreshLeaseName = "source_poll"
	// defaultRefreshLeaseTTL bounds one poll round when no interval is configured.
	defaultRefreshLeaseTTL = 5 * time.Minute
	// refreshReleaseTimeout bounds the background release after shutdown.
	refreshReleaseTimeout = 5 * time.Second
)

// RefreshScope identifies one refresh target. A region-only scope covers every
// queue of that region; operator and queue narrow coalescing and progress to a
// single queue.
type RefreshScope struct {
	Region   model.RegionID
	Operator model.OperatorID
	Queue    model.QueueKey
}

func (s RefreshScope) key() string {
	return string(s.Region) + "/" + string(s.Operator) + "/" + string(s.Queue)
}

// String renders the scope for logs without secrets.
func (s RefreshScope) String() string {
	if s.Region == "" {
		return "all-regions"
	}
	if s.Operator == "" && s.Queue == "" {
		return "region:" + string(s.Region)
	}
	return "region:" + string(s.Region) + "/operator:" + string(s.Operator) + "/queue:" + string(s.Queue)
}

// RefreshRound performs one ingestion round under a held, fenced lease. The
// context carries the lease, so every store transaction it commits is checked
// against the current owner and generation.
type RefreshRound func(ctx context.Context, scope RefreshScope) error

// leaseBackend is the narrow lease store the refresh service depends on. It is
// an interface so tests can script renewal and release failures.
type leaseBackend interface {
	Acquire(ctx context.Context, name, owner string, ttl time.Duration) (store.Lease, bool, error)
	Renew(ctx context.Context, lease store.Lease, ttl time.Duration) (bool, error)
	Release(ctx context.Context, lease store.Lease) (bool, error)
}

// storeLeaseBackend implements leaseBackend over the database.
type storeLeaseBackend struct{ db *sql.DB }

func (b storeLeaseBackend) Acquire(ctx context.Context, name, owner string, ttl time.Duration) (store.Lease, bool, error) {
	var (
		lease store.Lease
		ok    bool
	)
	err := store.WithTx(ctx, b.db, func(tx *sql.Tx) error {
		var err error
		lease, ok, err = store.AcquireLease(ctx, tx, name, owner, ttl)
		return err
	})
	if err != nil {
		return store.Lease{}, false, err
	}
	return lease, ok, nil
}

func (b storeLeaseBackend) Renew(ctx context.Context, lease store.Lease, ttl time.Duration) (bool, error) {
	var ok bool
	err := store.WithTx(ctx, b.db, func(tx *sql.Tx) error {
		var err error
		ok, err = store.RenewLease(ctx, tx, lease, ttl)
		return err
	})
	return ok, err
}

func (b storeLeaseBackend) Release(ctx context.Context, lease store.Lease) (bool, error) {
	var ok bool
	err := store.WithTx(ctx, b.db, func(tx *sql.Tx) error {
		var err error
		ok, err = store.ReleaseLease(ctx, tx, lease)
		return err
	})
	return ok, err
}

// RefreshServiceOptions configures the single refresh entry point.
type RefreshServiceOptions struct {
	DB       *sql.DB
	Logger   *slog.Logger
	Owner    string
	LeaseTTL time.Duration
	Round    RefreshRound
	// leases overrides the database lease store in tests.
	leases leaseBackend
}

// RefreshService is the only scheduled and administrator refresh entry point.
// It owns the source_poll lease, coalesces duplicate in-process requests for
// one scope, renews at a third of the TTL, cancels the round on lease loss, and
// exposes a truthful in-progress flag for /now.
type RefreshService struct {
	log     *slog.Logger
	owner   string
	ttl     time.Duration
	renew   time.Duration
	round   RefreshRound
	leases  leaseBackend
	release time.Duration

	mu     sync.Mutex
	calls  map[string]*refreshCall
	active map[RefreshScope]int
}

type refreshCall struct {
	done chan struct{}
	err  error
}

// NewRefreshService validates options and builds the refresh service.
func NewRefreshService(opts RefreshServiceOptions) (*RefreshService, error) {
	if opts.Round == nil {
		return nil, fmt.Errorf("app: refresh service requires a round")
	}
	leases := opts.leases
	if leases == nil {
		if opts.DB == nil {
			return nil, fmt.Errorf("app: refresh service requires a database")
		}
		leases = storeLeaseBackend{db: opts.DB}
	}
	owner := strings.TrimSpace(opts.Owner)
	if owner == "" {
		host, err := os.Hostname()
		if err != nil || host == "" {
			host = "unknown-host"
		}
		owner = fmt.Sprintf("%s-%d", host, os.Getpid())
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	ttl := opts.LeaseTTL
	if ttl <= 0 {
		ttl = defaultRefreshLeaseTTL
	}
	renew := ttl / 3
	if renew <= 0 {
		renew = time.Millisecond
	}
	return &RefreshService{
		log:     logger,
		owner:   owner,
		ttl:     ttl,
		renew:   renew,
		round:   opts.Round,
		leases:  leases,
		release: refreshReleaseTimeout,
		calls:   make(map[string]*refreshCall),
		active:  make(map[RefreshScope]int),
	}, nil
}

// Refresh runs one fenced refresh of scope unless a live lease conflicts. A
// duplicate request for a scope already refreshing in this process joins the
// same result instead of starting a second fetch.
func (s *RefreshService) Refresh(ctx context.Context, scope RefreshScope) error {
	key := scope.key()
	s.mu.Lock()
	if call, ok := s.calls[key]; ok {
		s.mu.Unlock()
		select {
		case <-call.done:
			return call.err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	call := &refreshCall{done: make(chan struct{})}
	s.calls[key] = call
	s.mu.Unlock()

	return s.run(ctx, key, call, scope)
}

// InProgress reports whether a refresh covering scope is genuinely running.
// Progress is set only after the lease is acquired and cleared before the call
// returns, so it never reports a previous or externally owned lease.
func (s *RefreshService) InProgress(scope RefreshScope) bool {
	if scope.Region == "" {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for active := range s.active {
		if active.Region != "" && active.Region != scope.Region {
			continue
		}
		if active.Operator != "" && active.Operator != scope.Operator {
			continue
		}
		if active.Queue != "" && active.Queue != scope.Queue {
			continue
		}
		return true
	}
	return false
}

func (s *RefreshService) run(ctx context.Context, key string, call *refreshCall, scope RefreshScope) (err error) {
	// A scheduled refresh reuses the scheduler cycle's job and trace ids. An
	// out-of-band refresh is its own complex root: it keeps an applicable
	// request scope from the triggering HTTP request and adds exactly one job
	// and trace id. Nested work rederives its logger from this trusted scope.
	logScope, scoped := logging.ScopeFromContext(ctx)
	base := s.log
	if scoped {
		if logScope.TraceID == "" {
			logScope.TraceID = logging.NewID()
			ctx = logging.WithScope(ctx, logScope)
		}
	} else {
		base = logging.FromContext(ctx, s.log)
		logScope = logging.Scope{JobID: "refresh-" + logging.NewID(), TraceID: logging.NewID()}
		ctx = logging.WithScope(ctx, logScope)
	}
	log := logScope.Logger(base)
	defer func() {
		if recovered := recover(); recovered != nil {
			panic(recovered)
		}
	}()

	owner := s.owner + "-" + logging.NewID()
	lease, acquired, err := s.leases.Acquire(ctx, refreshLeaseName, owner, s.ttl)
	if err != nil {
		return s.finish(key, call, scope, fmt.Errorf("refresh %s acquire lease: %w", scope.String(), err))
	}
	if !acquired {
		return s.finish(key, call, scope, fmt.Errorf("refresh %s already running: %w", scope.String(), apperr.ErrRefreshConflict))
	}

	// Progress starts only after ownership is established and before the first
	// fetch, so /now never announces a refresh that has not begun.
	s.beginProgress(scope)

	roundCtx, cancel := context.WithCancel(store.WithLease(ctx, lease))
	roundCtx = logging.WithLogger(roundCtx, log)
	var lost atomic.Bool
	renewDone := make(chan struct{})
	go func() {
		defer close(renewDone)
		s.renewLoop(roundCtx, lease, cancel, &lost)
	}()

	// Cleanup is deferred so a panicking round still stops renewal and
	// releases the lease under the same owner and generation. The primary
	// error is preserved; independent release failures are joined.
	var roundErr error
	defer func() {
		cancel()
		<-renewDone
		releaseErr := s.releaseLease(lease)
		switch {
		case lost.Load():
			log.Warn("refresh round lost its lease",
				logging.AttrComponent, logging.ComponentPoller,
				logging.AttrLease, lease.Name,
				"lease_generation", lease.Generation,
				"error_class", apperr.Class(apperr.ErrLeaseLost),
			)
			err = fmt.Errorf("refresh %s lease generation %d lost: %w", scope.String(), lease.Generation, apperr.ErrLeaseLost)
		case roundErr != nil && !expectedCancellation(ctx, roundErr):
			err = roundErr
		}
		if releaseErr != nil {
			if err == nil {
				err = fmt.Errorf("refresh %s release lease: %w", scope.String(), releaseErr)
			} else {
				err = errors.Join(err, fmt.Errorf("refresh %s release lease: %w", scope.String(), releaseErr))
			}
		}
		s.finish(key, call, scope, err)
	}()

	roundErr = s.round(roundCtx, scope)
	return err
}

func (s *RefreshService) finish(key string, call *refreshCall, scope RefreshScope, err error) error {
	s.mu.Lock()
	call.err = err
	delete(s.calls, key)
	s.clearProgressLocked(scope)
	s.mu.Unlock()
	close(call.done)
	return err
}

func (s *RefreshService) beginProgress(scope RefreshScope) {
	s.mu.Lock()
	s.active[scope]++
	s.mu.Unlock()
}

func (s *RefreshService) clearProgressLocked(scope RefreshScope) {
	if s.active[scope] <= 1 {
		delete(s.active, scope)
		return
	}
	s.active[scope]--
}

// renewLoop extends the lease at TTL/3. A failed renewal means the owner can no
// longer commit, so it cancels the round immediately.
func (s *RefreshService) renewLoop(ctx context.Context, lease store.Lease, cancel context.CancelFunc, lost *atomic.Bool) {
	ticker := time.NewTicker(s.renew)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			renewCtx, stop := context.WithTimeout(context.Background(), s.ttl)
			ok, err := s.leases.Renew(renewCtx, lease, s.ttl)
			stop()
			if err != nil || !ok {
				lost.Store(true)
				cancel()
				return
			}
		}
	}
}

// releaseLease releases under the same owner and generation match with a
// bounded background context, so shutdown cleanup cannot hang forever.
func (s *RefreshService) releaseLease(lease store.Lease) error {
	ctx, cancel := context.WithTimeout(context.Background(), s.release)
	defer cancel()
	ok, err := s.leases.Release(ctx, lease)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("lease %s generation %d no longer owned: %w", lease.Name, lease.Generation, apperr.ErrLeaseLost)
	}
	return nil
}

// expectedCancellation reports the cancellation caused by service shutdown.
// A lease-lost cancel is reported separately as ErrLeaseLost.
func expectedCancellation(ctx context.Context, err error) bool {
	if ctx.Err() == nil {
		return false
	}
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}
