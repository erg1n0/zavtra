package live

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"strings"
	"sync"
	"time"

	"energy-mk/internal/store"
	"energy-mk/internal/svitloauth"
)

const (
	// ScheduledCadenceInterval is the minimum spacing between started regional
	// scheduled fallback attempts. A delivery refresh never moves it.
	ScheduledCadenceInterval = 30 * time.Minute
	// reservationLeaseMargin bounds how long an unconsumed reservation blocks
	// regional or global concurrency after a crash before it expires.
	reservationLeaseMargin = 5 * time.Second
	maxCoordinatorWindow   = 128
)

var (
	// ErrRequestInvalid identifies a malformed coordinator request.
	ErrRequestInvalid = errors.New("svitlo request invalid")
	// ErrCadenceNotDue identifies a scheduled request rejected by durable cadence.
	ErrCadenceNotDue              = errors.New("svitlo regional cadence not due")
	errCoordinatorOutcomeMismatch = errors.New("svitlo coordinator outcome type mismatch")
)

// RequestMode selects how a regional request interacts with durable cadence.
type RequestMode uint8

const (
	// ModeScheduled is an eligible-failure or scheduled poll attempt. It honors
	// and advances the durable per-region 30-minute due time.
	ModeScheduled RequestMode = iota + 1
	// ModeRefresh is a send-time delivery refresh. It shares budgets, cooldown
	// and coalescing but never moves the scheduled due time.
	ModeRefresh
)

// Authorization is the validated manifest snapshot and durable generation that
// fence one regional request.
type Authorization struct {
	Generation int64
	Snapshot   svitloauth.Snapshot
}

// Request describes one regional Svitlo request. Window is the caller's
// logical coalescing window; concurrent requests with the same authorization,
// region and window share one in-process request and outcome.
type Request struct {
	Authorization Authorization
	Region        string
	Window        string
	Mode          RequestMode
}

// Lease is the durable reservation handed to the leader's request function.
// The reservation is already marked started/consumed before the callback runs.
type Lease struct {
	Reservation store.SvitloRequestReservation
	StartedAt   time.Time
}

// CoordinatorOption configures a Coordinator.
type CoordinatorOption func(*Coordinator)

// WithCoordinatorClock injects a deterministic clock.
func WithCoordinatorClock(now func() time.Time) CoordinatorOption {
	if now == nil {
		return func(*Coordinator) {}
	}
	return func(c *Coordinator) { c.now = now }
}

// WithCoordinatorID injects a reservation ID generator. It must be safe for
// concurrent use and return unique, trimmed non-empty IDs of at most 128 bytes.
func WithCoordinatorID(next func() string) CoordinatorOption {
	if next == nil {
		return func(*Coordinator) {}
	}
	return func(c *Coordinator) { c.newID = next }
}

// Coordinator is the durable regional request budget, cadence and coalescing
// boundary shared by fallback polling and send-time delivery refresh.
type Coordinator struct {
	db    *sql.DB
	now   func() time.Time
	newID func() string

	mu           sync.Mutex
	flights      map[flightKey]*flight
	activeGlobal int
	activeRegion map[string]int

	// beforeConsume is a test seam used to cancel or fail at the last point
	// after a durable reservation commits and before the request starts.
	beforeConsume func(context.Context, store.SvitloRequestReservation) error
	// afterJoin is a test seam notified after a waiter joins an in-flight request.
	afterJoin func()
}

// NewCoordinator constructs a coordinator over the authoritative store.
func NewCoordinator(db *sql.DB, opts ...CoordinatorOption) (*Coordinator, error) {
	if db == nil {
		return nil, ErrRequestInvalid
	}
	c := &Coordinator{
		db:           db,
		now:          time.Now,
		newID:        randomReservationID,
		flights:      make(map[flightKey]*flight),
		activeRegion: make(map[string]int),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	if c.now == nil {
		c.now = time.Now
	}
	if c.newID == nil {
		c.newID = randomReservationID
	}
	return c, nil
}

func randomReservationID() string {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		// crypto/rand failure is exceptional; fall back to a fixed-prefix
		// counter-like value that still satisfies the store's bounds.
		return "svitlo-request-fallback"
	}
	return "svitlo-" + hex.EncodeToString(raw[:])
}

func validCoordinatorID(id string) bool {
	return id != "" && len(id) <= 128 && strings.TrimSpace(id) == id
}

func coordinatedRegion(region string) bool {
	switch region {
	case "mykolaiv", "dnipro", "odesa":
		return true
	default:
		return false
	}
}

func (c *Coordinator) validateRequest(req Request) error {
	if req.Authorization.Generation <= 0 || !coordinatedRegion(req.Region) {
		return ErrRequestInvalid
	}
	if req.Window == "" || len(req.Window) > maxCoordinatorWindow || strings.TrimSpace(req.Window) != req.Window {
		return ErrRequestInvalid
	}
	if req.Mode != ModeScheduled && req.Mode != ModeRefresh {
		return ErrRequestInvalid
	}
	if _, err := validateLimits(req.Authorization.Snapshot.Grant.Limits); err != nil {
		return err
	}
	windowValid := true
	for _, r := range req.Window {
		if r < 0x20 || r == 0x7f {
			windowValid = false
			break
		}
	}
	if !windowValid {
		return ErrRequestInvalid
	}
	return nil
}

func durableContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
}

func reservationExpiry(at time.Time, limits svitloauth.Limits) time.Time {
	lease := time.Duration(limits.TotalTimeoutMS)*time.Millisecond + reservationLeaseMargin
	if lease <= 0 {
		lease = reservationLeaseMargin
	}
	if lease > time.Hour {
		lease = time.Hour
	}
	return at.Add(lease)
}

func (c *Coordinator) checkScheduledDue(ctx context.Context, req Request, now time.Time) error {
	cadence, present, err := store.ReadSvitloRegionCadence(ctx, c.db, req.Region, req.Authorization.Generation)
	if err != nil {
		return err
	}
	if present && now.Before(cadence.NextDueAt) {
		return ErrCadenceNotDue
	}
	return nil
}

// ensureScheduledStartCadence durably advances the regional due time for a
// started scheduled attempt. It never moves the due time earlier and preserves
// the last successful fetch time.
func (c *Coordinator) ensureScheduledStartCadence(ctx context.Context, f *flight, req Request, startedAt time.Time) error {
	f.cadenceMu.Lock()
	defer f.cadenceMu.Unlock()
	if f.cadenceCommitted {
		return nil
	}
	dctx, cancel := durableContext(ctx)
	defer cancel()
	existing, present, err := store.ReadSvitloRegionCadence(dctx, c.db, req.Region, req.Authorization.Generation)
	if err != nil {
		return err
	}
	nextDue := startedAt.Add(ScheduledCadenceInterval)
	cadence := store.SvitloRegionCadence{
		RegionID:        req.Region,
		GrantGeneration: req.Authorization.Generation,
		NextDueAt:       nextDue,
		LastAttemptAt:   timePtr(startedAt),
		UpdatedAt:       startedAt,
	}
	if present {
		if existing.NextDueAt.After(cadence.NextDueAt) {
			cadence.NextDueAt = existing.NextDueAt
		}
		cadence.LastSuccessAt = existing.LastSuccessAt
	}
	if err := store.CommitSvitloRegionCadence(dctx, c.db, cadence); err != nil {
		return err
	}
	f.cadenceCommitted = true
	return nil
}

// recordSuccessCadence advances only the durable success time, preserving the
// scheduled due time and last attempt time. Refresh-only success is recorded
// when a cadence row exists; it never creates or moves a due time.
func (c *Coordinator) recordSuccessCadence(ctx context.Context, req Request, completedAt time.Time) error {
	dctx, cancel := durableContext(ctx)
	defer cancel()
	existing, present, err := store.ReadSvitloRegionCadence(dctx, c.db, req.Region, req.Authorization.Generation)
	if err != nil {
		return err
	}
	if !present {
		return nil
	}
	existing.LastSuccessAt = timePtr(completedAt)
	existing.UpdatedAt = completedAt
	return store.CommitSvitloRegionCadence(dctx, c.db, existing)
}

func (c *Coordinator) acquireConcurrency(req Request) error {
	limits := req.Authorization.Snapshot.Grant.Limits
	c.mu.Lock()
	defer c.mu.Unlock()
	if limits.RegionalConcurrency <= 0 || limits.GlobalConcurrency <= 0 ||
		c.activeGlobal >= limits.GlobalConcurrency ||
		c.activeRegion[req.Region] >= limits.RegionalConcurrency {
		return store.ErrSvitloBudget
	}
	c.activeGlobal++
	c.activeRegion[req.Region]++
	return nil
}

func (c *Coordinator) releaseConcurrency(region string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.activeGlobal > 0 {
		c.activeGlobal--
	}
	if n := c.activeRegion[region]; n > 1 {
		c.activeRegion[region] = n - 1
	} else {
		delete(c.activeRegion, region)
	}
}

func timePtr(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	u := t.UTC()
	return &u
}

func (c *Coordinator) consumeReservation(ctx context.Context, id string, at time.Time) error {
	dctx, cancel := durableContext(ctx)
	defer cancel()
	return store.ConsumeSvitloRequest(dctx, c.db, id, at)
}

func (c *Coordinator) releaseReservation(ctx context.Context, id string, at time.Time) error {
	dctx, cancel := durableContext(ctx)
	defer cancel()
	return store.ReleaseSvitloRequest(dctx, c.db, id, at)
}
