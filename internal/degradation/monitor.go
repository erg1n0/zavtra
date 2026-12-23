package degradation

import (
	"context"
	"database/sql"
	"log/slog"
	"sync/atomic"
	"time"

	"energy-mk/internal/config"
	"energy-mk/internal/logging"
)

const (
	windowDuration      = 10 * time.Second
	cpuOpenWindows      = 6
	cpuRecoveryWalls    = 60 * time.Second
	opOpenWindows       = 2
	opRecoveryWindows   = 2
	poolOpenWindows     = 2
	poolRecoveryWindows = 2
)

type windowClass int8

const (
	classNone windowClass = iota
	classUnder
	classOver
)

type signalState struct {
	streakClass    windowClass
	streakCount    int
	incident       bool
	episodeElapsed time.Duration
	episodePeak    time.Duration
	summaryElapsed time.Duration
	pendingOver    int64
	pendingPeak    time.Duration
}

func (s *signalState) resetStreak() {
	s.streakClass = classNone
	s.streakCount = 0
}

func (s *signalState) resetIncident() {
	s.incident = false
	s.episodeElapsed = 0
	s.episodePeak = 0
	s.summaryElapsed = 0
	s.pendingOver = 0
	s.pendingPeak = 0
}

type cpuState struct {
	signalState
	haveBaseline  bool
	lastCPU       time.Duration
	lastWall      time.Time
	streakElapsed time.Duration
}

type poolState struct {
	signalState
	haveBaseline bool
	lastWait     time.Duration
}

type opState struct {
	signalState
	signal    Signal
	threshold time.Duration
	slot      *atomic.Int64
}

type monitor struct {
	serviceCtx    context.Context
	log           *slog.Logger
	stats         func() sql.DBStats
	reader        CPUReader
	clock         Clock
	tickerFactory TickerFactory
	cfg           config.PerformanceConfig

	command    atomic.Int64
	txHold     atomic.Int64
	evaluation atomic.Int64
	ingestion  atomic.Int64

	ops      [4]opState
	cpu      cpuState
	pool     poolState
	haveTick bool
	prevTick time.Time
}

// New builds a monitor that samples database pool statistics through db.
func New(
	serviceCtx context.Context,
	db *sql.DB,
	cfg config.PerformanceConfig,
	reader CPUReader,
	clock Clock,
	tickerFactory TickerFactory,
) Monitor {
	var stats func() sql.DBStats
	if db != nil {
		stats = db.Stats
	}
	return NewWithStats(serviceCtx, stats, cfg, reader, clock, tickerFactory)
}

// NewWithStats builds a monitor with an injected database stats reader.
func NewWithStats(
	serviceCtx context.Context,
	stats func() sql.DBStats,
	cfg config.PerformanceConfig,
	reader CPUReader,
	clock Clock,
	tickerFactory TickerFactory,
) Monitor {
	if serviceCtx == nil {
		serviceCtx = context.Background()
	}
	if clock == nil {
		clock = systemClock{}
	}
	if reader == nil {
		reader = NewCPUReader()
	}
	if tickerFactory == nil {
		tickerFactory = NewTicker
	}
	rawLog := logging.FromContext(serviceCtx, nil)
	log := slog.New(logging.IsolateHandler(rawLog.Handler()))

	m := &monitor{
		serviceCtx:    serviceCtx,
		log:           log,
		stats:         stats,
		reader:        reader,
		clock:         clock,
		tickerFactory: tickerFactory,
		cfg:           cfg,
	}
	m.ops = [4]opState{
		{signal: SignalCommand, threshold: cfg.Command, slot: &m.command},
		{signal: SignalTxHold, threshold: cfg.TxHold, slot: &m.txHold},
		{signal: SignalEvaluation, threshold: cfg.Evaluation, slot: &m.evaluation},
		{signal: SignalIngestion, threshold: cfg.Ingestion, slot: &m.ingestion},
	}
	return m
}

func (m *monitor) Observer() Observer { return m }

// Observe records one completed operation sample into its atomic window
// maximum. Expected shutdown cancellations contribute neither a sample nor a
// streak change.
func (m *monitor) Observe(signal Signal, elapsed time.Duration, err error) {
	slot := m.signalSlot(signal)
	if slot == nil || elapsed < 0 {
		return
	}
	if IsShutdownCancellation(err, m.serviceCtx) {
		return
	}
	updateMax(slot, int64(elapsed))
}

func (m *monitor) signalSlot(signal Signal) *atomic.Int64 {
	switch signal {
	case SignalCommand:
		return &m.command
	case SignalTxHold:
		return &m.txHold
	case SignalEvaluation:
		return &m.evaluation
	case SignalIngestion:
		return &m.ingestion
	default:
		return nil
	}
}

func updateMax(slot *atomic.Int64, value int64) {
	for {
		current := slot.Load()
		if value <= current {
			return
		}
		if slot.CompareAndSwap(current, value) {
			return
		}
	}
}

// Run owns the single sampler goroutine and its ticker until ctx is done. It
// recovers a monitor panic with one bounded error and never touches health or
// readiness.
func (m *monitor) Run(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}
	defer func() {
		if recover() != nil {
			logging.EmitContext(m.serviceCtx, m.log, slog.LevelError,
				logging.MsgDegradationMonitorError,
				logging.Component("degradation"),
			)
		}
	}()
	ticker := m.tickerFactory(windowDuration)
	if ticker == nil {
		<-ctx.Done()
		return
	}
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case _, ok := <-ticker.C():
			if !ok {
				return
			}
			m.step()
		}
	}
}

// step performs one coherent window transition. All signal swaps and samples
// happen on the single sampler goroutine.
func (m *monitor) step() {
	now := m.clock.Now()
	var wall time.Duration
	if m.haveTick {
		wall = now.Sub(m.prevTick)
	}
	m.haveTick = true
	m.prevTick = now

	for i := range m.ops {
		st := &m.ops[i]
		maxNS := st.slot.Swap(0)
		m.processOp(st, time.Duration(maxNS), wall)
	}
	m.sampleCPU(now, wall)
	m.samplePool(wall)
}

func (m *monitor) processOp(st *opState, max time.Duration, wall time.Duration) {
	wasIncident := st.incident
	if wasIncident {
		add := positiveWall(wall)
		st.episodeElapsed += add
		st.summaryElapsed += add
	}

	var class windowClass
	if max > 0 {
		if max > st.threshold {
			class = classOver
		} else {
			class = classUnder
		}
	}

	opened, recovered := classifyStreak(&st.signalState, class, opOpenWindows, opRecoveryWindows)
	if opened {
		m.openIncident(&st.signalState, max, true)
		m.emitOnset(st.signal, st.streakCount, max, max, true)
		return
	}
	if recovered {
		m.emitRecovery(st.signal, st.episodePeak, st.episodeElapsed, true)
		st.resetIncident()
		st.resetStreak()
		return
	}
	if st.incident && class == classOver {
		st.pendingOver++
		if max > st.pendingPeak {
			st.pendingPeak = max
		}
		if max > st.episodePeak {
			st.episodePeak = max
		}
	}
	if st.incident {
		m.maybeSummary(&st.signalState, st.signal, true)
	}
}

func classifyStreak(st *signalState, class windowClass, openWindows, recoveryWindows int) (opened, recovered bool) {
	if class == classNone {
		return false, false
	}
	if st.streakClass == class {
		st.streakCount++
	} else {
		st.streakClass = class
		st.streakCount = 1
	}
	if !st.incident {
		if class == classOver && st.streakCount >= openWindows {
			return true, false
		}
		return false, false
	}
	if class == classUnder && st.streakCount >= recoveryWindows {
		return false, true
	}
	return false, false
}

func (m *monitor) openIncident(st *signalState, peak time.Duration, includePeak bool) {
	st.incident = true
	st.episodeElapsed = 0
	st.summaryElapsed = 0
	st.pendingOver = 0
	st.pendingPeak = 0
	if includePeak {
		st.episodePeak = peak
	} else {
		st.episodePeak = 0
	}
}

func (m *monitor) sampleCPU(now time.Time, tickWall time.Duration) {
	st := &m.cpu
	wasIncident := st.incident
	if wasIncident {
		add := positiveWall(tickWall)
		st.episodeElapsed += add
		st.summaryElapsed += add
	}

	value, err := m.reader.Read()
	if err != nil || value < 0 {
		st.resetStreak()
		st.streakElapsed = 0
		st.haveBaseline = false
		if st.incident {
			m.maybeSummary(&st.signalState, SignalCPU, false)
		}
		return
	}
	if !st.haveBaseline {
		st.haveBaseline = true
		st.lastCPU = value
		st.lastWall = now
		st.resetStreak()
		st.streakElapsed = 0
		if st.incident {
			m.maybeSummary(&st.signalState, SignalCPU, false)
		}
		return
	}

	cpuDelta := value - st.lastCPU
	wallDelta := now.Sub(st.lastWall)
	st.lastCPU = value
	st.lastWall = now
	if cpuDelta < 0 || wallDelta <= 0 {
		st.resetStreak()
		st.streakElapsed = 0
		if st.incident {
			m.maybeSummary(&st.signalState, SignalCPU, false)
		}
		return
	}

	over := cpuDelta*100 > wallDelta*time.Duration(m.cfg.CPUPercent)
	class := classUnder
	if over {
		class = classOver
	}
	if st.streakClass == class {
		st.streakCount++
		st.streakElapsed += wallDelta
	} else {
		st.streakClass = class
		st.streakCount = 1
		st.streakElapsed = wallDelta
	}

	if !st.incident {
		if over && st.streakCount >= cpuOpenWindows && st.streakElapsed >= cpuRecoveryWalls {
			st.incident = true
			st.episodeElapsed = 0
			st.summaryElapsed = 0
			st.pendingOver = 0
			st.pendingPeak = 0
			st.episodePeak = 0
			m.emitOnset(SignalCPU, st.streakCount, 0, 0, false)
		}
		return
	}

	if over {
		st.pendingOver++
	} else if st.streakCount >= cpuOpenWindows && st.streakElapsed >= cpuRecoveryWalls {
		m.emitRecovery(SignalCPU, 0, st.episodeElapsed, false)
		st.resetIncident()
		st.resetStreak()
		st.streakElapsed = 0
		return
	}
	m.maybeSummary(&st.signalState, SignalCPU, false)
}

func (m *monitor) samplePool(tickWall time.Duration) {
	st := &m.pool
	wasIncident := st.incident
	if wasIncident {
		add := positiveWall(tickWall)
		st.episodeElapsed += add
		st.summaryElapsed += add
	}
	if m.stats == nil {
		if st.incident {
			m.maybeSummary(&st.signalState, SignalPoolWait, true)
		}
		return
	}
	current := m.stats().WaitDuration
	if !st.haveBaseline {
		st.haveBaseline = true
		st.lastWait = current
		if st.incident {
			m.maybeSummary(&st.signalState, SignalPoolWait, true)
		}
		return
	}
	delta := current - st.lastWait
	st.lastWait = current

	var class windowClass
	if delta > 0 {
		if delta > m.cfg.PoolWait {
			class = classOver
		} else {
			class = classUnder
		}
	}
	opened, recovered := classifyStreak(&st.signalState, class, poolOpenWindows, poolRecoveryWindows)
	if opened {
		m.openIncident(&st.signalState, delta, true)
		m.emitOnset(SignalPoolWait, st.streakCount, delta, delta, true)
		return
	}
	if recovered {
		m.emitRecovery(SignalPoolWait, st.episodePeak, st.episodeElapsed, true)
		st.resetIncident()
		st.resetStreak()
		return
	}
	if st.incident && class == classOver {
		st.pendingOver++
		if delta > st.pendingPeak {
			st.pendingPeak = delta
		}
		if delta > st.episodePeak {
			st.episodePeak = delta
		}
	}
	if st.incident {
		m.maybeSummary(&st.signalState, SignalPoolWait, true)
	}
}

func (m *monitor) maybeSummary(st *signalState, signal Signal, includePeak bool) {
	if !st.incident || m.cfg.SummaryInterval <= 0 || st.summaryElapsed < m.cfg.SummaryInterval {
		return
	}
	if st.pendingOver > 0 {
		m.emitSummary(signal, st.pendingOver, st.pendingPeak, st.episodeElapsed, includePeak)
	}
	st.summaryElapsed = 0
	st.pendingOver = 0
	st.pendingPeak = 0
}

func (m *monitor) emitOnset(signal Signal, windows int, observed, peak time.Duration, includeDurations bool) {
	fields := []logging.Field{
		logging.Component("degradation"),
		logging.Signal(string(signal)),
		logging.WindowCount(int64(windows)),
	}
	if includeDurations {
		fields = append(fields,
			logging.ObservedMS(observed.Milliseconds()),
			logging.PeakMS(peak.Milliseconds()),
		)
	}
	logging.EmitContext(m.serviceCtx, m.log, slog.LevelWarn, logging.MsgDegradationOnset, fields...)
}

func (m *monitor) emitSummary(signal Signal, windows int64, peak, episode time.Duration, includePeak bool) {
	fields := []logging.Field{
		logging.Component("degradation"),
		logging.Signal(string(signal)),
		logging.WindowCount(windows),
	}
	if includePeak {
		fields = append(fields, logging.PeakMS(peak.Milliseconds()))
	}
	fields = append(fields, logging.EpisodeMS(episode.Milliseconds()))
	logging.EmitContext(m.serviceCtx, m.log, slog.LevelWarn, logging.MsgDegradationSummary, fields...)
}

func (m *monitor) emitRecovery(signal Signal, peak, episode time.Duration, includePeak bool) {
	fields := []logging.Field{
		logging.Component("degradation"),
		logging.Signal(string(signal)),
	}
	if includePeak {
		fields = append(fields, logging.PeakMS(peak.Milliseconds()))
	}
	fields = append(fields, logging.EpisodeMS(episode.Milliseconds()))
	logging.EmitContext(m.serviceCtx, m.log, slog.LevelInfo, logging.MsgDegradationRecovery, fields...)
}

func positiveWall(wall time.Duration) time.Duration {
	if wall <= 0 {
		return 0
	}
	return wall
}
