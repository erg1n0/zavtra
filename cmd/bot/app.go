// Command bot runs the single-instance service: it loads configuration, opens
// and migrates the embedded database, starts the scheduler cadences, and serves
// liveness and readiness endpoints until it receives a shutdown signal.
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"sync"
	"time"

	"energy-mk/internal/app"
	"energy-mk/internal/apperr"
	"energy-mk/internal/config"
	"energy-mk/internal/degradation"
	"energy-mk/internal/logging"
	"energy-mk/internal/observe"
	"energy-mk/internal/scheduler"
	"energy-mk/internal/store"
	"energy-mk/internal/telegram"
)

const (
	startupTimeout  = 2 * time.Minute
	shutdownTimeout = 15 * time.Second
	probeTimeout    = 2 * time.Second
)

// Dependencies injects the domain services that are wired into the runtime.
// They are narrow hooks so the scheduler and HTTP server do not import domain
// packages; a nil hook leaves that capability inactive.
type Dependencies struct {
	// Pipeline is the composed serving application. When nil, Run builds it
	// from configuration; tests inject a fake to observe the wiring.
	Pipeline Runtime
	// Poller runs one source polling round per five-minute cycle. When nil the
	// runtime supplies the pipeline poller.
	Poller scheduler.Job
	// Evaluator runs one alert/summary evaluation per one-minute cycle. When
	// nil the runtime supplies the pipeline evaluator.
	Evaluator scheduler.Job
	// Admin serves the administration console at the root path when non-nil.
	Admin http.Handler
	// Listen overrides the network listener, mainly for tests.
	Listen func(network, addr string) (net.Listener, error)
	// ObserveSocketPath overrides the private Unix socket path, mainly for
	// tests. Production uses the fixed private path with no runtime override.
	ObserveSocketPath string
	// Bootstrap receives fixed-schema pre-logger startup events. When nil, Run
	// writes them to os.Stderr. main passes the shared emitter so it can avoid
	// a duplicate event for a failure Run already reported.
	Bootstrap *bootstrapEmitter
}

// Runtime is the serving application wired into the scheduler and HTTP server.
// It is the composition of the ingestion, alerting, delivery, Telegram, and
// administration surfaces.
type Runtime interface {
	PollRound(ctx context.Context) error
	Evaluate(ctx context.Context) error
	RunTelegram(ctx context.Context) error
	RunDelivery(ctx context.Context) error
	RunScheduledJobs(ctx context.Context) error
	Admin() http.Handler
	DB() *sql.DB
}

// application adapts the composed app.App to Runtime.
type application struct{ app *app.App }

func (a application) PollRound(ctx context.Context) error { return a.app.Pipeline.PollRound(ctx) }
func (a application) Evaluate(ctx context.Context) error  { return a.app.Pipeline.Evaluate(ctx) }
func (a application) NextScheduledEnd() time.Time         { return a.app.Pipeline.NextScheduledEnd() }
func (a application) RunTelegram(ctx context.Context) error {
	return a.app.Pipeline.RunTelegram(ctx)
}
func (a application) RunDelivery(ctx context.Context) error {
	return a.app.Pipeline.RunDelivery(ctx)
}
func (a application) RunScheduledJobs(ctx context.Context) error {
	return a.app.Pipeline.RunScheduledJobs(ctx)
}
func (a application) Admin() http.Handler { return a.app.Admin }
func (a application) DB() *sql.DB         { return a.app.DB() }
func (a application) RegionalSuccess(ctx context.Context) (int, time.Time, string, error) {
	provider, ok := any(a.app.Pipeline).(observe.RegionalReader)
	if !ok {
		return 0, time.Time{}, "", observe.ErrRegionalUnavailable
	}
	return provider.RegionalSuccess(ctx)
}

// jobFunc adapts a pipeline pass to a scheduler job.
type jobFunc func(context.Context) error

func (f jobFunc) Run(ctx context.Context, _ scheduler.Cycle) error { return f(ctx) }

// refreshJob runs the pipeline's fenced source-poll round. It owns the
// scheduler lease itself, so the scheduler must not acquire source_poll too.
type refreshJob struct{ runtime Runtime }

func (j refreshJob) Run(ctx context.Context, _ scheduler.Cycle) error {
	return j.runtime.PollRound(ctx)
}

func (j refreshJob) OwnsLease() bool { return true }

type evaluationJob struct{ runtime Runtime }

func (j evaluationJob) Run(ctx context.Context, _ scheduler.Cycle) error {
	return j.runtime.Evaluate(ctx)
}

func (j evaluationJob) NextWake() time.Time {
	if source, ok := j.runtime.(interface{ NextScheduledEnd() time.Time }); ok {
		return source.NextScheduledEnd()
	}
	return time.Time{}
}

// Run starts the service and blocks until ctx is canceled or a fatal runtime
// error occurs. Configuration and startup failures are returned, never served.
func Run(ctx context.Context, lookup config.LookupFunc, stdout io.Writer, deps Dependencies) error {
	boot := deps.Bootstrap
	if boot == nil {
		boot = newBootstrapEmitter(os.Stderr)
	}
	cfg, err := config.LoadFrom(lookup)
	if err != nil {
		boot.Emit(bootstrapStageConfig, bootstrapClassOf(err), bootstrapFieldOf(err))
		return err
	}
	log, err := logging.New(stdout, cfg.LogLevel, cfg.LogFormat)
	if err != nil {
		boot.Emit(bootstrapStageLogging, bootstrapClassOf(err), "")
		return err
	}
	ctx = logging.WithLogger(ctx, log)
	health := logging.NewHealth()

	var runtime Runtime = deps.Pipeline
	regional := observe.RegionalReaderFunc(func(ctx context.Context) (int, time.Time, string, error) {
		if runtime == nil {
			return 0, time.Time{}, "", observe.ErrRegionalUnavailable
		}
		reader, ok := runtime.(observe.RegionalReader)
		if !ok {
			return 0, time.Time{}, "", observe.ErrRegionalUnavailable
		}
		return reader.RegionalSuccess(ctx)
	})
	observation, observeErr := observe.NewProcess(observe.ProcessOptions{Regional: regional})
	if observeErr != nil {
		logObservationStartupFailure(log, observeErr)
		observation = nil
	}
	if runtime == nil {
		startupCtx, cancelStartup := context.WithTimeout(ctx, startupTimeout)
		var options []app.Option
		if observation != nil {
			options = append(options, app.WithPollSuccessObserver(observation))
		}
		service, openErr := app.New(startupCtx, cfg, log, options...)
		cancelStartup()
		if openErr != nil {
			return fmt.Errorf("start service: %w", openErr)
		}
		defer func() {
			if err := service.Close(); err != nil {
				logApplicationCloseFailure(log, err)
			}
		}()
		runtime = application{app: service}
	}

	db := runtime.DB()
	if db == nil {
		return fmt.Errorf("start service: runtime has no database")
	}

	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	monitor, observer := constructDegradationMonitor(runCtx, db, cfg.Performance, log)
	if observer != nil {
		runCtx = degradation.WithObserver(runCtx, observer)
	}

	svitloAuthority, err := app.NewConfiguredSvitloAuthority(db, cfg.SvitloFallbackManifest, time.Now)
	if err != nil {
		return fmt.Errorf("start service: %w", err)
	}
	if err := svitloAuthority.ReconcileStartup(ctx); err != nil {
		return fmt.Errorf("start service: %w", err)
	}

	readiness, err := newReadiness(ctx, db, health, log)
	if err != nil {
		return fmt.Errorf("start service: %w", err)
	}
	readiness.svitlo = svitloAuthority

	poller, evaluator := deps.Poller, deps.Evaluator
	if poller == nil {
		poller = refreshJob{runtime: runtime}
	}
	if evaluator == nil {
		evaluator = evaluationJob{runtime: runtime}
	}

	sched, err := scheduler.New(scheduler.Options{
		DB:           db,
		Poller:       poller,
		Evaluator:    evaluator,
		PollInterval: cfg.PollInterval,
		EvalInterval: cfg.EvalInterval,
		Logger:       log,
		Health:       health,
	})
	if err != nil {
		return fmt.Errorf("start service: %w", err)
	}

	admin := deps.Admin
	if admin == nil {
		admin = runtime.Admin()
	}

	mux := http.NewServeMux()
	mux.Handle("/healthz", livenessHandler())
	mux.Handle("/readyz", readiness)
	if admin != nil {
		mux.Handle("/", admin)
	}
	handler := logging.Middleware(log, health, logging.ComponentHTTP, mux)

	listen := deps.Listen
	if listen == nil {
		listen = net.Listen
	}
	listener, err := listen("tcp", cfg.HTTPAddr)
	if err != nil {
		return fmt.Errorf("start service: listen: %w", err)
	}
	server := &http.Server{
		Handler:           handler,
		ErrorLog:          logging.HTTPServerErrorLog(log),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	var monitorDone chan struct{}
	if monitor != nil {
		monitorDone = make(chan struct{})
		go func() {
			defer close(monitorDone)
			defer func() {
				if recover() != nil {
					logging.EmitContext(runCtx, log, slog.LevelError,
						logging.MsgDegradationMonitorError,
						logging.Component("degradation"),
					)
				}
			}()
			monitor.Run(runCtx)
		}()
	}

	schedDone := make(chan error, 1)
	go func() { schedDone <- sched.Run(runCtx) }()

	type pipelineStop struct {
		component string
		err       error
	}
	var (
		stopMu  sync.Mutex
		stops   []pipelineStop
		pipeWG  sync.WaitGroup
		stopSig = make(chan struct{}, 3)
	)
	startComponent := func(component string, run func(context.Context) error) {
		pipeWG.Add(1)
		go func() {
			defer pipeWG.Done()
			err := run(runCtx)
			stopMu.Lock()
			stops = append(stops, pipelineStop{component: component, err: err})
			stopMu.Unlock()
			select {
			case stopSig <- struct{}{}:
			default:
			}
		}()
	}
	startComponent("telegram", runtime.RunTelegram)
	startComponent("delivery", runtime.RunDelivery)
	startComponent("scheduled_jobs", runtime.RunScheduledJobs)

	serveDone := make(chan error, 1)
	go func() {
		err := server.Serve(listener)
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			serveDone <- err
			return
		}
		serveDone <- nil
	}()

	var observeServer *observe.Server
	if observation != nil {
		socketPath := deps.ObserveSocketPath
		if socketPath == "" {
			socketPath = observe.DefaultSocketPath
		}
		server, startErr := observe.Start(observation, observe.ServerOptions{SocketPath: socketPath})
		if startErr != nil {
			logObservationStartupFailure(log, startErr)
		} else {
			observeServer = server
			go func() {
				if err := server.Wait(); err != nil {
					logObservationServeFailure(log, err)
				}
			}()
		}
	}

	logging.EmitContext(ctx, log, slog.LevelInfo, logging.MsgServiceStarted,
		logging.Component("app"),
		logging.LogLevel(cfg.LogLevel),
		logging.PollIntervalMS(cfg.PollInterval.Milliseconds()),
		logging.EvalIntervalMS(cfg.EvalInterval.Milliseconds()),
		logging.SourcePolicy("official_primary"),
	)

	var runErr error
	select {
	case <-ctx.Done():
	case err := <-serveDone:
		if err != nil {
			runErr = fmt.Errorf("serve http: %w", err)
			logHTTPServeFailure(log, err)
		}
	case <-stopSig:
		stopMu.Lock()
		last := stops[len(stops)-1]
		stopMu.Unlock()
		if ctx.Err() == nil {
			if last.err != nil {
				runErr = fmt.Errorf("%s pipeline stopped: %w", last.component, last.err)
			} else {
				runErr = fmt.Errorf("%s pipeline stopped unexpectedly", last.component)
			}
			logPipelineStop(log, slog.LevelError, last.component, last.err)
		}
	}

	cancelRun()
	if err := <-schedDone; err != nil && runErr == nil {
		runErr = fmt.Errorf("stop scheduler: %w", err)
	}

	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), shutdownTimeout)
	if err := server.Shutdown(shutdownCtx); err != nil {
		logHTTPShutdownFailure(log, err)
		if runErr == nil {
			runErr = fmt.Errorf("shutdown http server: %w", err)
		}
	}
	if observeServer != nil {
		if err := observeServer.Close(shutdownCtx); err != nil {
			logObservationCloseFailure(log, err)
		}
	}
	cancelShutdown()

	pipelinesDone := make(chan struct{})
	go func() {
		pipeWG.Wait()
		close(pipelinesDone)
	}()

	shutdownTimer := time.NewTimer(shutdownTimeout)
	defer shutdownTimer.Stop()
	waitingPipelines := true
	waitingMonitor := monitorDone != nil
	monitorStuck := false
	for waitingPipelines || waitingMonitor {
		select {
		case <-pipelinesDone:
			waitingPipelines = false
			pipelinesDone = nil
		case <-monitorDone:
			waitingMonitor = false
			monitorDone = nil
		case <-shutdownTimer.C:
			monitorStuck = waitingMonitor
			if waitingPipelines {
				if !monitorStuck {
					logPipelineShutdownTimeout(log)
				}
				if runErr == nil {
					runErr = fmt.Errorf("shutdown pipelines: timed out")
				}
			}
			waitingPipelines = false
			waitingMonitor = false
		}
	}

	stopMu.Lock()
	for _, stop := range stops {
		if stop.err == nil {
			continue
		}
		if ctx.Err() != nil && errors.Is(stop.err, context.Canceled) {
			continue
		}
		if runErr == nil {
			runErr = fmt.Errorf("%s pipeline: %w", stop.component, stop.err)
			continue
		}
		if !monitorStuck {
			logPipelineStop(log, slog.LevelWarn, stop.component, stop.err)
		}
	}
	stopMu.Unlock()

	if runErr == nil && !monitorStuck {
		logging.Emit(log, slog.LevelInfo, logging.MsgServiceStopped, logging.Component("app"))
	}
	return runErr
}

// Runtime failure records use the closed operational contract. They carry a
// bounded component, stage, operation, and error class only; the raw error
// text, addresses, tokens, and identity values are never written.

func logApplicationCloseFailure(log *slog.Logger, err error) {
	logging.Emit(log, slog.LevelWarn, logging.MsgCleanupFailed,
		logging.Component("app"),
		logging.Stage("cleanup"),
		logging.Operation("close"),
		logging.ErrorClass(runtimeErrorClass(err)),
	)
}

// logHTTPServeFailure records a failed HTTP accept loop. The process still
// shuts down and returns the same wrapped error.
func logHTTPServeFailure(log *slog.Logger, err error) {
	logging.Emit(log, slog.LevelError, logging.MsgServiceFailed,
		logging.Component(logging.ComponentHTTP),
		logging.Stage("serve"),
		logging.Operation("unknown"),
		logging.ErrorClass(runtimeErrorClass(err)),
	)
}

// logPipelineStop records a pipeline component that stopped outside shutdown.
// The component name is mapped into the closed component set.
func logPipelineStop(log *slog.Logger, level slog.Level, component string, err error) {
	logging.Emit(log, level, logging.MsgServiceFailed,
		logging.Component(pipelineComponent(component)),
		logging.Stage("shutdown"),
		logging.Operation("shutdown"),
		logging.ErrorClass(runtimeErrorClass(err)),
	)
}

// logPipelineShutdownTimeout records pipeline workers that did not stop within
// the shutdown window. The process did not stop cleanly, so the run fails.
func logPipelineShutdownTimeout(log *slog.Logger) {
	logging.Emit(log, slog.LevelError, logging.MsgServiceFailed,
		logging.Component("app"),
		logging.Stage("shutdown"),
		logging.Operation("shutdown"),
		logging.ErrorClass("internal"),
	)
}

// logObservationStartupFailure records a non-fatal private observer startup
// failure. It never changes readiness, scheduling, or delivery.
func logObservationStartupFailure(log *slog.Logger, err error) {
	logging.Emit(log, slog.LevelWarn, logging.MsgServiceFailed,
		logging.Component("bot"),
		logging.Stage("startup"),
		logging.Operation("open"),
		logging.ErrorClass(runtimeErrorClass(err)),
	)
}

// logObservationServeFailure records an unexpected private observer serve
// failure without stopping the bot.
func logObservationServeFailure(log *slog.Logger, err error) {
	logging.Emit(log, slog.LevelWarn, logging.MsgServiceFailed,
		logging.Component("bot"),
		logging.Stage("serve"),
		logging.Operation("unknown"),
		logging.ErrorClass(runtimeErrorClass(err)),
	)
}

// logObservationCloseFailure records a private observer cleanup failure.
func logObservationCloseFailure(log *slog.Logger, err error) {
	logging.Emit(log, slog.LevelWarn, logging.MsgCleanupFailed,
		logging.Component("bot"),
		logging.Stage("cleanup"),
		logging.Operation("close"),
		logging.ErrorClass(runtimeErrorClass(err)),
	)
}

func logHTTPShutdownFailure(log *slog.Logger, err error) {
	logging.Emit(log, slog.LevelWarn, logging.MsgCleanupFailed,
		logging.Component(logging.ComponentHTTP),
		logging.Stage("shutdown"),
		logging.Operation("shutdown"),
		logging.ErrorClass(runtimeErrorClass(err)),
	)
}

// pipelineComponent maps the runtime component names onto the closed
// component set; the scheduled-jobs worker is reported as a job boundary.
func pipelineComponent(component string) string {
	switch component {
	case "telegram", "delivery":
		return component
	default:
		return "job"
	}
}

// runtimeErrorClass prefers the Telegram transport or API class when the
// failure carries one, and falls back to the application error class. It never
// returns raw error text.
func runtimeErrorClass(err error) string {
	if class := telegram.ErrorClass(err); class != "internal" {
		return class
	}
	return apperr.Class(err)
}

func livenessHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
}

// readiness reports whether the process can serve: the database is reachable,
// the migration ledger and regional policy are intact, and no component is
// degraded by a recovered panic or worker failure.
type readiness struct {
	db     *sql.DB
	health *logging.Health
	log    *slog.Logger
	svitlo *app.SvitloAuthority
}

func newReadiness(ctx context.Context, db *sql.DB, health *logging.Health, log *slog.Logger) (*readiness, error) {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	if health == nil {
		health = logging.NewHealth()
	}
	probeCtx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	if err := store.Verify(probeCtx, db); err != nil {
		return nil, fmt.Errorf("verify database: %w", err)
	}
	if err := store.VerifyRegionalPolicy(probeCtx, db); err != nil {
		return nil, fmt.Errorf("verify regional policy: %w", err)
	}
	return &readiness{db: db, health: health, log: log}, nil
}

func (r *readiness) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodGet && req.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	ctx, cancel := context.WithTimeout(req.Context(), probeTimeout)
	defer cancel()

	checks := map[string]string{"database": "ok", "migrations": "ok", "policy": "ok", "components": "ok"}
	if err := r.db.PingContext(ctx); err != nil {
		checks["database"] = "unavailable"
		checks["migrations"] = "unknown"
		checks["policy"] = "unknown"
	} else {
		if err := store.Verify(ctx, r.db); err != nil {
			checks["migrations"] = "incomplete"
			checks["policy"] = "unknown"
		} else if err := store.VerifyRegionalPolicy(ctx, r.db); err != nil {
			checks["policy"] = "incomplete"
		} else if r.svitlo != nil {
			if err := r.svitlo.Verify(ctx); err != nil {
				checks["policy"] = "incomplete"
			}
		}
	}
	if !r.health.Healthy() {
		checks["components"] = "degraded"
	}

	status := "ready"
	code := http.StatusOK
	for _, state := range checks {
		if state != "ok" {
			status = "not_ready"
			code = http.StatusServiceUnavailable
			break
		}
	}
	if code != http.StatusOK {
		r.log.Warn("readiness check failed",
			"database", checks["database"],
			"migrations", checks["migrations"],
			"policy", checks["policy"],
			"components", checks["components"],
		)
	}
	writeJSON(w, code, map[string]any{"status": status, "checks": checks})
}

func writeJSON(w http.ResponseWriter, code int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(payload)
}
