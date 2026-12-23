package app

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/delivery"
	"energy-mk/internal/logging"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source/svitlo"
	"energy-mk/internal/source/svitlo/live"
	"energy-mk/internal/store"
	"energy-mk/internal/svitloauth"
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

type refreshLeaseContextKey struct{}

func refreshLeaseFromContext(ctx context.Context) (store.Lease, bool) {
	lease, ok := ctx.Value(refreshLeaseContextKey{}).(store.Lease)
	return lease, ok && lease.Name != "" && lease.Owner != "" && lease.Generation > 0
}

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
	roundCtx = context.WithValue(roundCtx, refreshLeaseContextKey{}, lease)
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

// refreshSvitloForDelivery performs at most one coalesced Svitlo regional
// refresh through the durable request coordinator. It runs outside any
// delivery transaction, never advances freshness on denial or failure, and
// never changes the scheduled 30-minute due time.
func (p *Pipeline) refreshSvitloForDelivery(ctx context.Context, profileID, region, operator, queue string) error {
	if p.svitlo == nil || p.svitloCoordinator == nil {
		return delivery.ErrScheduleRefreshDenied
	}
	now := p.clock.Now().UTC()
	state, err := p.svitlo.Enforce(ctx)
	if err != nil {
		return fmt.Errorf("%w: %w", delivery.ErrScheduleStorage, err)
	}
	if !state.Active || state.ManifestDigest == "" {
		return delivery.ErrScheduleRefreshAuthorityChanged
	}
	snapshot, present, err := p.svitlo.provider.Current()
	if err != nil || !present || snapshot.Digest != state.ManifestDigest {
		return delivery.ErrScheduleRefreshAuthorityChanged
	}
	if now.Before(snapshot.Grant.NotBefore) || !now.Before(snapshot.Grant.ExpiresAt) {
		return delivery.ErrScheduleRefreshAuthorityChanged
	}
	selection, err := p.svitlo.CurrentSelection(ctx, region, operator)
	if err != nil {
		return fmt.Errorf("%w: %w", delivery.ErrScheduleStorage, err)
	}
	if !selection.Selected {
		switch selection.Reason {
		case "expired", "revoked", "off", "generation_mismatch":
			return delivery.ErrScheduleRefreshAuthorityChanged
		default:
			return delivery.ErrScheduleRefreshDenied
		}
	}
	if selection.SourceID != "svitlo" || selection.Kind != "reserved_fallback" {
		return delivery.ErrScheduleRefreshActivationChanged
	}
	if selection.GrantGeneration != state.Generation || selection.ManifestDigest != state.ManifestDigest {
		return delivery.ErrScheduleRefreshAuthorityChanged
	}
	label := svitloValidationTodayLabel(now)
	var target *SvitloPublication
	for i := range selection.Publications {
		pub := &selection.Publications[i]
		if pub.Queue != queue || pub.DateLabel != label {
			continue
		}
		if target == nil || pub.JournalSeq > target.JournalSeq {
			target = pub
		}
	}
	if target == nil {
		return delivery.ErrScheduleRefreshDenied
	}
	fetchedAt := parseTime(target.FetchedAt)
	if fetchedAt.IsZero() || fetchedAt.After(now) {
		return delivery.ErrScheduleRefreshDenied
	}
	age := now.Sub(fetchedAt)
	if age < 5*time.Minute || age >= 30*time.Minute {
		return delivery.ErrScheduleRefreshDenied
	}
	firstObserved := parseTime(target.CreatedAt)
	if firstObserved.IsZero() {
		firstObserved = fetchedAt
	}
	ceiling := fetchedAt.Add(30 * time.Minute)
	if snapshot.Grant.ExpiresAt.Before(ceiling) {
		ceiling = snapshot.Grant.ExpiresAt
	}
	if maxAge := p.thresholds.MaxPublicationAge; maxAge > 0 {
		byPublication := firstObserved.Add(maxAge)
		if byPublication.Before(ceiling) {
			ceiling = byPublication
		}
	}
	if !now.Before(ceiling) {
		return delivery.ErrScheduleRefreshDenied
	}
	profile, ok := svitloApprovedProfile(region, operator)
	if !ok {
		return delivery.ErrScheduleRefreshDenied
	}
	limits := snapshot.Grant.Limits
	request := live.Request{
		Authorization: live.Authorization{Generation: state.Generation, Snapshot: snapshot},
		Region:        region,
		Window:        "region-refresh",
		Mode:          live.ModeRefresh,
	}
	_, err = live.Do[struct{}](ctx, p.svitloCoordinator, request, func(runCtx context.Context, lease live.Lease) (struct{}, error) {
		return struct{}{}, p.runSvitloRefresh(runCtx, lease, profile, limits, selection, region, operator)
	})
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return err
	case errors.Is(err, delivery.ErrScheduleStorage), errors.Is(err, delivery.ErrScheduleRefreshDenied),
		errors.Is(err, delivery.ErrScheduleRefreshAuthorityChanged), errors.Is(err, delivery.ErrScheduleRefreshActivationChanged):
		return err
	case errors.Is(err, store.ErrSvitloBudget):
		return delivery.ErrScheduleRefreshDenied
	case errors.Is(err, store.ErrSvitloFence), errors.Is(err, store.ErrSvitloScope), errors.Is(err, store.ErrSvitloAuthorization):
		return delivery.ErrScheduleRefreshAuthorityChanged
	default:
		return err
	}
}

func svitloApprovedProfile(region, operator string) (svitlo.Profile, bool) {
	for _, profile := range svitlo.ApprovedProfiles() {
		if profile.Region == region && profile.Operator == operator {
			return profile, true
		}
	}
	return svitlo.Profile{}, false
}

func (p *Pipeline) runSvitloRefresh(ctx context.Context, lease live.Lease, profile svitlo.Profile, limits svitloauth.Limits,
	selection SvitloSelection, region, operator string) error {
	var history *live.HistoryRecorder
	if p.poller != nil && p.poller.svitlo != nil {
		history = p.poller.svitlo.history
	}
	started := lease.StartedAt.UTC()
	if started.IsZero() {
		started = p.clock.Now().UTC()
	}
	var attempt live.AttemptHandle
	if history != nil {
		attempt, _ = history.StartAttempt(ctx, live.AttemptSpec{
			GrantGeneration: selection.GrantGeneration, Region: region, Endpoint: selection.EndpointID,
			PolicyRevision: selection.PolicyRevision, Ordinal: 1, StartedAt: started,
		})
	}
	completeAttempt := func(c live.AttemptCompletion) {
		if history != nil && attempt.Persisted {
			_ = history.CompleteAttempt(ctx, attempt, c)
		}
	}
	var result live.ResultHandle
	beginResult := func() {
		if history == nil || !attempt.Persisted {
			return
		}
		result, _ = history.BeginResult(ctx, attempt, live.ResultSpec{
			Operator: operator, Endpoint: selection.EndpointID,
			ParserVersion: svitlo.PageContractVersion, StartedAt: started,
		})
		if result.Persisted {
			_ = history.SealGroup(ctx, attempt, 1)
		}
	}
	finalize := func(c live.ResultCompletion) {
		if history != nil && result.Persisted {
			_ = history.FinalizeResult(ctx, result, c)
		}
	}
	options := make([]live.Option, 0, 1)
	if p.svitloTransport != nil {
		options = append(options, live.WithRoundTripper(p.svitloTransport))
	}
	client, err := live.NewClient(profile, limits, options...)
	if err != nil {
		return err
	}
	fetchStart := p.clock.Now().UTC()
	fetched, err := client.Fetch(ctx)
	elapsed := p.clock.Now().UTC().Sub(fetchStart).Milliseconds()
	if err != nil {
		completeAttempt(live.AttemptCompletion{TransportClass: svitloTransportClass(err), HTTPSucceeded: false, ElapsedMS: elapsed})
		beginResult()
		finalize(live.ResultCompletion{CompletedAt: p.clock.Now().UTC(), ParseOutcome: "failed",
			CommitOutcome: "unattempted", FailureStage: "fetch", FailureClass: svitloFailureClass(err)})
		p.recordSvitloRefreshFailure(ctx, selection, region, operator, p.clock.Now().UTC(), err)
		return err
	}
	completeAttempt(live.AttemptCompletion{TransportClass: "ok", HTTPSucceeded: true,
		HTTPStatus: fetched.StatusCode, ElapsedMS: elapsed, ReceivedBytes: int64(fetched.Bytes)})
	observedAt := p.clock.Now().UTC()
	if observedAt.Before(started) {
		observedAt = started
	}
	beginResult()
	interval := svitlo.ObservationInterval{Start: started, End: observedAt}
	parsed, err := svitlo.ParsePage(fetched.Body, svitlo.PageOptions{Profile: profile, Observation: interval})
	if err != nil {
		finalize(live.ResultCompletion{CompletedAt: observedAt, ParseOutcome: "rejected",
			CommitOutcome: "unattempted", FailureStage: "parse", FailureClass: "validation"})
		p.recordSvitloRefreshFailure(ctx, selection, region, operator, observedAt, err)
		return err
	}
	var operatorSchedule *svitlo.OperatorSchedule
	for i := range parsed.Operators {
		candidate := &parsed.Operators[i]
		if candidate.Region == profile.Region && candidate.Operator == profile.Operator {
			operatorSchedule = candidate
			break
		}
	}
	if operatorSchedule == nil || len(operatorSchedule.Queues) == 0 {
		cause := fmt.Errorf("app: svitlo refresh returned no operator schedule")
		finalize(live.ResultCompletion{CompletedAt: observedAt, ParseOutcome: "rejected",
			CommitOutcome: "unattempted", FailureStage: "parse", FailureClass: "validation"})
		p.recordSvitloRefreshFailure(ctx, selection, region, operator, observedAt, cause)
		return cause
	}
	observationID := fmt.Sprintf("svitlo-obs-%d", observedAt.UnixNano())
	var revisions []store.PublicationRevision
	err = store.WithTx(ctx, p.db, func(tx *sql.Tx) error {
		revisions = make([]store.PublicationRevision, 0)
		for _, queue := range operatorSchedule.Queues {
			for _, day := range queue.Days {
				input, buildErr := p.buildSvitloSnapshotInput(ctx, tx, profile, region, operator, selection.EndpointID, queue, day, observedAt)
				if buildErr != nil {
					return buildErr
				}
				revision, writeErr := store.WriteSvitloSnapshotTx(ctx, tx, input)
				if writeErr != nil {
					if errors.Is(writeErr, store.ErrSvitloFence) || errors.Is(writeErr, store.ErrSvitloScope) || errors.Is(writeErr, store.ErrSvitloAuthorization) {
						return writeErr
					}
					return fmt.Errorf("%w: app: write svitlo snapshot: %w", delivery.ErrScheduleStorage, writeErr)
				}
				revisions = append(revisions, revision)
			}
		}
		if len(revisions) == 0 {
			return fmt.Errorf("%w: app: svitlo refresh produced no publications", delivery.ErrScheduleStorage)
		}
		_, commitErr := store.CommitSvitloObservationTx(ctx, tx, store.SvitloCommitObservationInput{
			ID: observationID, GrantGeneration: selection.GrantGeneration,
			RegionID: region, OperatorID: operator, EndpointID: selection.EndpointID,
			PolicyRevision: selection.PolicyRevision, OperatorGeneration: selection.OperatorGeneration,
			ObservedAt: observedAt, Publications: revisions,
		})
		if commitErr != nil {
			if errors.Is(commitErr, store.ErrSvitloFence) || errors.Is(commitErr, store.ErrSvitloScope) || errors.Is(commitErr, store.ErrSvitloAuthorization) {
				return commitErr
			}
			return fmt.Errorf("%w: app: commit svitlo observation: %w", delivery.ErrScheduleStorage, commitErr)
		}
		return nil
	})
	if errors.Is(err, store.ErrUncertainCommit) {
		selectionAfter, readErr := p.svitlo.CurrentSelection(ctx, region, operator)
		if readErr != nil {
			finalize(live.ResultCompletion{CompletedAt: p.clock.Now().UTC(), ParseOutcome: "accepted",
				CommitOutcome: "unknown", FailureStage: "commit", FailureClass: "storage"})
			return fmt.Errorf("%w: %w", delivery.ErrScheduleStorage, readErr)
		}
		if selectionAfter.Selected && selectionAfter.Kind == "reserved_fallback" && selectionAfter.ObservationID == observationID {
			err = nil
		} else {
			finalize(live.ResultCompletion{CompletedAt: p.clock.Now().UTC(), ParseOutcome: "accepted",
				CommitOutcome: "unknown", FailureStage: "commit", FailureClass: "storage"})
			p.recordSvitloRefreshFailure(ctx, selection, region, operator, observedAt, err)
			return fmt.Errorf("%w: %w", delivery.ErrScheduleStorage, err)
		}
	}
	if err != nil {
		commitOutcome, class := "failed", svitloFailureClass(err)
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			commitOutcome, class = "unattempted", "cancelled"
		}
		finalize(live.ResultCompletion{CompletedAt: p.clock.Now().UTC(), ParseOutcome: "accepted",
			CommitOutcome: commitOutcome, FailureStage: "commit", FailureClass: class})
		p.recordSvitloRefreshFailure(ctx, selection, region, operator, observedAt, err)
		return err
	}
	changed := false
	for _, rev := range revisions {
		changed = changed || rev.Appended
	}
	if history != nil && result.Persisted {
		_ = history.FinalizeResult(ctx, result, live.ResultCompletion{
			CompletedAt: p.clock.Now().UTC(), ParseOutcome: "accepted",
			CommitOutcome: "confirmed", Changed: &changed,
		})
		if changed {
			for _, rev := range revisions {
				if rev.Appended {
					_ = history.LinkPublication(ctx, result, rev.Seq)
				}
			}
		}
	}
	mappingGaps := operatorSchedule.MissingQueues
	if mappingGaps == nil {
		mappingGaps = []string{}
	}
	gapsJSON, _ := json.Marshal(mappingGaps)
	payloadVersion := profile.Version
	if payloadVersion == "" {
		payloadVersion = svitlo.PageContractVersion
	}
	health := store.SvitloScopeHealth{
		GrantGeneration: selection.GrantGeneration, RegionID: region, OperatorID: operator,
		EndpointID: selection.EndpointID, PolicyRevision: selection.PolicyRevision,
		OperatorGeneration: selection.OperatorGeneration, LastSuccessAt: &observedAt,
		ConsecutiveFailures: 0, PayloadVersion: payloadVersion, Stale: false,
		MappingGaps: string(gapsJSON), UpdatedAt: observedAt,
	}
	if err := store.CommitSvitloScopeHealth(ctx, p.db, health); err != nil {
		return err
	}
	return nil
}

// recordSvitloRefreshFailure updates the exact reserved scope health for a
// failed refresh without advancing success freshness or changing cadence.
func (p *Pipeline) recordSvitloRefreshFailure(ctx context.Context, selection SvitloSelection, region, operator string, now time.Time, cause error) {
	prev, present, err := store.ReadSvitloScopeHealth(ctx, p.db, selection.GrantGeneration, region, operator, selection.EndpointID)
	if err != nil {
		return
	}
	health := store.SvitloScopeHealth{
		GrantGeneration: selection.GrantGeneration, RegionID: region, OperatorID: operator,
		EndpointID: selection.EndpointID, PolicyRevision: selection.PolicyRevision,
		OperatorGeneration: selection.OperatorGeneration, Stale: true,
	}
	if present && prev.GrantGeneration == health.GrantGeneration && prev.RegionID == region &&
		prev.OperatorID == operator && prev.EndpointID == selection.EndpointID {
		health = prev
	}
	health.PolicyRevision = selection.PolicyRevision
	health.OperatorGeneration = selection.OperatorGeneration
	health.ConsecutiveFailures++
	class := apperr.Class(cause)
	if len(class) > 64 {
		class = class[:64]
	}
	health.ErrorClass = class
	health.UpdatedAt = now
	if errors.Is(cause, apperr.ErrPayloadIncompatible) {
		health.Incompatible = true
		health.IncompatibleCount++
		health.Stale = true
	}
	if health.LastSuccessAt == nil || now.Before(*health.LastSuccessAt) || now.Sub(*health.LastSuccessAt) >= svitloCacheMaxAge {
		health.Stale = true
	}
	_ = store.CommitSvitloScopeHealth(ctx, p.db, health)
}

func (p *Pipeline) buildSvitloSnapshotInput(ctx context.Context, tx *sql.Tx, profile svitlo.Profile, region, operator, endpointID string, queue svitlo.Queue, day svitlo.Day, observedAt time.Time) (store.SvitloSnapshotInput, error) {
	var input store.SvitloSnapshotInput
	location, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		location = time.UTC
	}
	if _, err := time.ParseInLocation("2006-01-02", day.DateLabel, location); err != nil {
		return input, fmt.Errorf("%w: app: svitlo day label", delivery.ErrScheduleStorage)
	}
	state, digest := svitloSnapshotStateAndDigest(model.RegionID(region), model.OperatorID(operator), profile.Endpoint, queue, day)
	firstObserved := observedAt
	if earliest, present, err := store.ReadSvitloFirstObservedTx(ctx, tx, store.SvitloFirstObservationKey{
		RegionID: region, OperatorID: operator, EndpointID: endpointID,
		QueueKey: queue.Queue, DateLabel: day.DateLabel, Digest: digest,
	}); err != nil {
		return input, fmt.Errorf("%w: app: read svitlo observation: %w", delivery.ErrScheduleStorage, err)
	} else if present && !earliest.IsZero() {
		firstObserved = earliest
	}
	snapshotID := svitloSnapshotID(model.RegionID(region), model.OperatorID(operator), queue.Queue, day.DateLabel)
	_, intervals, err := svitloIntervals(location, queue.Queue, day, state)
	if err != nil {
		return input, fmt.Errorf("%w: app: svitlo intervals: %v", delivery.ErrScheduleStorage, err)
	}
	cells := day.Coverage
	if len(cells) == 0 {
		cells = day.Cells
	}
	coverage := make([]store.SvitloCoverageAtom, 0, len(cells))
	for _, cell := range cells {
		coverage = append(coverage, store.SvitloCoverageAtom{
			Kind: svitloStoreCoverageKind(cell.Kind), StartMinute: cell.StartMinute, EndMinute: cell.EndMinute,
		})
	}
	input = store.SvitloSnapshotInput{
		ID: snapshotID, RegionID: region, OperatorID: operator, EndpointID: endpointID, QueueKey: queue.Queue,
		DateLabel: day.DateLabel, PublicationState: string(state),
		FetchedAt: observedAt, FirstObservedAt: firstObserved,
		PayloadVersion: profile.Version, CanonicalDigest: digest,
		Stale: false, SourceRole: "fallback",
		Intervals: intervals, Coverage: coverage,
	}
	return input, nil
}

func svitloDayMinute(base time.Time, minute int, location *time.Location) time.Time {
	if minute >= 1440 {
		return time.Date(base.Year(), base.Month(), base.Day()+1, 0, 0, 0, 0, location).UTC()
	}
	return time.Date(base.Year(), base.Month(), base.Day(), minute/60, minute%60, 0, 0, location).UTC()
}

func svitloStoreCoverageKind(kind svitlo.CellKind) string {
	switch kind {
	case svitlo.KindDefinite:
		return store.SvitloKindDefinite
	case svitlo.KindPossible:
		return store.SvitloKindPossible
	case svitlo.KindOn:
		return store.SvitloKindClearance
	default:
		return store.SvitloKindUnknown
	}
}
