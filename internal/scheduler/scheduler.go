// Package scheduler owns the in-process cadences of the service: a five-minute
// source polling round and a one-minute alert/summary evaluation. Each cycle is
// guarded by a database lease so a restart or an accidental second process
// cannot run overlapping work, and shutdown cancels in-flight rounds without
// treating the expected cancellation as an error.
package scheduler

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/clock"
	"energy-mk/internal/degradation"
	"energy-mk/internal/logging"
	"energy-mk/internal/store"
)

// Lease names identify one scheduled job in scheduler_leases.
const (
	LeaseSourcePoll = "source_poll"
	LeaseAlertEval  = "alert_eval"
)

const (
	defaultPollInterval = 5 * time.Minute
	defaultEvalInterval = time.Minute
	defaultGracePeriod  = 30 * time.Second
	releaseTimeout      = 5 * time.Second
)

// Job runs one scheduled cycle. Implementations must be idempotent, honour ctx
// cancellation, and return errors instead of logging them: the scheduler is the
// single logging boundary for its rounds.
type Job interface {
	Run(ctx context.Context, cycle Cycle) error
}

// TargetedJob optionally requests an extra evaluation at a known future event.
// The ordinary cadence remains unchanged.
type TargetedJob interface {
	NextWake() time.Time
}

// Cycle identifies one scheduled round for correlation in logs and storage.
type Cycle struct {
	JobID     string
	Lease     string
	StartedAt time.Time
}

// Timers supplies the cadence wait. clock.FakeClock satisfies it, which keeps
// scheduler tests deterministic.
type Timers interface {
	After(d time.Duration) <-chan time.Time
}

// Options configures the scheduler. Poller and Evaluator may be nil while the
// domain services are not wired yet; a missing job simply skips its cycles.
type Options struct {
	DB           *sql.DB
	Poller       Job
	Evaluator    Job
	PollInterval time.Duration
	EvalInterval time.Duration
	LeaseTTL     time.Duration
	Owner        string
	Logger       *slog.Logger
	Health       *logging.Health
	Clock        clock.Clock
	Timers       Timers
	GracePeriod  time.Duration
}

// Scheduler runs the polling and evaluation loops until its context is done.
type Scheduler struct {
	db     *sql.DB
	owner  string
	log    *slog.Logger
	health *logging.Health
	clk    clock.Clock
	timers Timers
	grace  time.Duration
	specs  []jobSpec
}

type jobSpec struct {
	component string
	lease     string
	interval  time.Duration
	ttl       time.Duration
	job       Job
}

// New validates options and returns a scheduler that has not started yet.
func New(opts Options) (*Scheduler, error) {
	if opts.DB == nil {
		return nil, fmt.Errorf("scheduler: database is required")
	}
	if opts.PollInterval < 0 || opts.EvalInterval < 0 {
		return nil, fmt.Errorf("scheduler: intervals must not be negative")
	}
	if opts.LeaseTTL < 0 || opts.GracePeriod < 0 {
		return nil, fmt.Errorf("scheduler: lease ttl and grace period must not be negative")
	}

	s := &Scheduler{
		db:     opts.DB,
		owner:  opts.Owner,
		log:    opts.Logger,
		health: opts.Health,
		clk:    opts.Clock,
		timers: opts.Timers,
		grace:  opts.GracePeriod,
	}
	if s.owner == "" {
		s.owner = defaultOwner()
	}
	if s.log == nil {
		s.log = slog.Default()
	}
	if s.health == nil {
		s.health = logging.NewHealth()
	}
	if s.clk == nil {
		s.clk = clock.SystemClock{}
	}
	if s.timers == nil {
		s.timers = realTimers{}
	}
	if s.grace == 0 {
		s.grace = defaultGracePeriod
	}

	pollInterval := opts.PollInterval
	if pollInterval == 0 {
		pollInterval = defaultPollInterval
	}
	evalInterval := opts.EvalInterval
	if evalInterval == 0 {
		evalInterval = defaultEvalInterval
	}
	ttl := func(interval time.Duration) time.Duration {
		if opts.LeaseTTL > 0 {
			return opts.LeaseTTL
		}
		return interval
	}
	s.specs = []jobSpec{
		{component: logging.ComponentPoller, lease: LeaseSourcePoll, interval: pollInterval, ttl: ttl(pollInterval), job: opts.Poller},
		{component: logging.ComponentEvaluator, lease: LeaseAlertEval, interval: evalInterval, ttl: ttl(evalInterval), job: opts.Evaluator},
	}
	return s, nil
}

// Run executes each configured job on its cadence until ctx is canceled. It
// waits up to the grace period for in-flight rounds, releases held leases, and
// returns nil on graceful shutdown.
func (s *Scheduler) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var wg sync.WaitGroup
	for _, spec := range s.specs {
		if spec.job == nil {
			s.log.Warn("scheduler job is not configured; its cycles will be skipped",
				logging.AttrComponent, spec.component, logging.AttrLease, spec.lease)
			continue
		}
		wg.Add(1)
		go func(spec jobSpec) {
			defer wg.Done()
			defer logging.Recover(s.log, s.health, spec.component)
			s.loop(ctx, spec)
		}(spec)
	}

	<-ctx.Done()

	finished := make(chan struct{})
	go func() {
		wg.Wait()
		close(finished)
	}()
	select {
	case <-finished:
	case <-time.After(s.grace):
		s.log.Warn("shutdown grace period elapsed with rounds still running",
			logging.AttrComponent, "scheduler", "grace", s.grace.String())
	}
	s.releaseAll()
	return nil
}

func (s *Scheduler) loop(ctx context.Context, spec jobSpec) {
	if targeted, ok := spec.job.(TargetedJob); ok {
		s.targetedLoop(ctx, spec, targeted)
		return
	}
	for {
		if ctx.Err() != nil {
			return
		}
		// Arm the next cadence before running so tests and operators observe a
		// fixed schedule measured from cycle start, not from cycle end.
		next := s.timers.After(spec.interval)
		s.runOnce(ctx, spec)
		select {
		case <-ctx.Done():
			return
		case <-next:
		}
	}
}

func (s *Scheduler) targetedLoop(ctx context.Context, spec jobSpec, targeted TargetedJob) {
	nextRegular := s.clk.Now().Add(spec.interval)
	for ctx.Err() == nil {
		s.runOnce(ctx, spec)
		now := s.clk.Now()
		if !now.Before(nextRegular) {
			nextRegular = now.Add(spec.interval)
		}
		next := nextRegular
		if wake := targeted.NextWake(); wake.After(now) && wake.Before(next) {
			next = wake
		}
		select {
		case <-ctx.Done():
			return
		case <-s.timers.After(next.Sub(now)):
		}
	}
}

// runOnce acquires the job lease, runs exactly one round, and releases the
// lease. A held lease by another instance skips the cycle without an error.
func (s *Scheduler) runOnce(ctx context.Context, spec jobSpec) {
	if ctx.Err() != nil {
		return
	}
	if owned, ok := spec.job.(LeaseOwner); ok && owned.OwnsLease() {
		// The job owns its lease; acquiring the same name here would conflict
		// with it and hide the refresh service's fencing generation.
		s.runJob(ctx, spec)
		return
	}
	acquired, err := s.acquire(ctx, spec.lease, spec.ttl)
	if err != nil {
		if ctx.Err() != nil {
			return
		}
		logging.EmitContext(ctx, s.log, slog.LevelError, logging.MsgSchedulerLeaseFailed,
			logging.Component("scheduler"),
			logging.Stage("lease"),
			logging.Operation("update"),
			logging.ErrorClass(apperr.Class(err)),
		)
		return
	}
	if !acquired {
		s.log.Debug("scheduler lease held by another instance; skipping cycle",
			logging.AttrComponent, spec.component, logging.AttrLease, spec.lease)
		return
	}
	defer func() { s.release(spec.lease) }()
	s.runJob(ctx, spec)
}

// LeaseOwner marks a Job that acquires and releases its own fenced scheduler
// lease. The scheduler then only runs the round and never acquires the same
// lease for it.
type LeaseOwner interface {
	OwnsLease() bool
}

// roundSignal maps one scheduled round to its bounded degradation signal.
func roundSignal(spec jobSpec) degradation.Signal {
	if spec.lease == LeaseAlertEval {
		return degradation.SignalEvaluation
	}
	return degradation.SignalIngestion
}

// runJob runs one round of spec and logs its outcome once.
func (s *Scheduler) runJob(ctx context.Context, spec jobSpec) {
	cycle := Cycle{
		JobID:     spec.lease + "-" + logging.NewID(),
		Lease:     spec.lease,
		StartedAt: s.clk.Now().UTC(),
	}
	// One trusted scope per scheduled round: the scheduler-generated job id is
	// reused by nested work, and one trace id covers the multi-step round
	// regardless of threshold. Recovery uses the same derived logger.
	scope := logging.Scope{JobID: cycle.JobID, TraceID: logging.NewID()}
	jobLog := scope.Logger(s.log)
	ctx = logging.WithLogger(logging.WithScope(ctx, scope), jobLog)
	defer logging.Recover(jobLog, s.health, spec.component)

	log := logging.WithJob(s.log, cycle.JobID)
	started := time.Now()
	observer := degradation.ObserverFrom(ctx)

	err := spec.job.Run(ctx, cycle)
	if observer != nil {
		observer.Observe(roundSignal(spec), time.Since(started), err)
	}
	if err != nil {
		if isExpectedShutdown(ctx, err) {
			log.Debug("scheduler round interrupted by shutdown", logging.AttrLease, spec.lease)
			return
		}
		if errors.Is(err, apperr.ErrRefreshConflict) {
			log.Debug("scheduler round skipped; refresh lease held elsewhere", logging.AttrLease, spec.lease)
			return
		}
		fields := []logging.Field{
			logging.Component("scheduler"),
			logging.Stage("job"),
			logging.ErrorClass(apperr.Class(err)),
			logging.DurationMS(time.Since(started).Milliseconds()),
		}
		if operation := apperr.Operation(err); operation != "" {
			fields = append(fields, logging.Operation(operation))
		}
		logging.EmitContext(ctx, log, slog.LevelError, logging.MsgSchedulerRoundFailed, fields...)
		return
	}
	if log.Enabled(ctx, slog.LevelDebug) {
		logging.EmitContext(ctx, log, slog.LevelDebug, logging.MsgJobRoundCompleted,
			logging.Component("scheduler"), logging.Stage("job"), logging.Duration(time.Since(started)))
	}
}

func (s *Scheduler) acquire(ctx context.Context, lease string, ttl time.Duration) (bool, error) {
	var acquired bool
	err := store.WithTx(ctx, s.db, func(tx *sql.Tx) error {
		ok, err := store.Acquire(ctx, tx, lease, s.owner, ttl)
		acquired = ok
		return err
	})
	return acquired, err
}

func (s *Scheduler) release(lease string) {
	ctx, cancel := context.WithTimeout(context.Background(), releaseTimeout)
	defer cancel()
	if err := store.WithTx(ctx, s.db, func(tx *sql.Tx) error {
		return store.Release(ctx, tx, lease, s.owner)
	}); err != nil {
		logging.Emit(s.log, slog.LevelWarn, logging.MsgSchedulerLeaseFailed,
			logging.Component("scheduler"),
			logging.Stage("lease"),
			logging.Operation("update"),
			logging.ErrorClass(apperr.Class(err)),
		)
	}
}

// releaseAll clears any lease this owner still holds after a frozen round, so
// a restart is not blocked by its own stale lease.
func (s *Scheduler) releaseAll() {
	for _, spec := range s.specs {
		if spec.job == nil {
			continue
		}
		if owned, ok := spec.job.(LeaseOwner); ok && owned.OwnsLease() {
			continue
		}
		s.release(spec.lease)
	}
}

// isExpectedShutdown reports whether err is the cancellation caused by service
// shutdown. Such cancellations are part of normal operation, not failures.
func isExpectedShutdown(ctx context.Context, err error) bool {
	if ctx.Err() == nil {
		return false
	}
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

func defaultOwner() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "unknown-host"
	}
	return fmt.Sprintf("%s-%d-%s", host, os.Getpid(), logging.NewID())
}

type realTimers struct{}

func (realTimers) After(d time.Duration) <-chan time.Time { return time.After(d) }
