package app

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/apperr"
	"energy-mk/internal/clock"
	"energy-mk/internal/config"
	"energy-mk/internal/delivery"
	"energy-mk/internal/identity"
	"energy-mk/internal/logging"
	"energy-mk/internal/privacy"
	"energy-mk/internal/profile"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/schedule/presentation"
	"energy-mk/internal/schedule/status"
	"energy-mk/internal/source"
	"energy-mk/internal/source/miyinvertor"
	"energy-mk/internal/source/offenergy"
	"energy-mk/internal/source/ranok"
	"energy-mk/internal/source/svitlo/live"
	"energy-mk/internal/store"
	"energy-mk/internal/telegram"
)

// miyinvertorBaseURLEnv optionally overrides the miyinvertor host. The
// repository supplies no credentials; tests point the host at a local fixture
// server.
const (
	miyinvertorBaseURLEnv = "ENERGYMK_MIYINVERTOR_BASE_URL"
	defaultMiyinvertorURL = "https://miyinvertor.com.ua"
	alertEvaluationKey    = "alert_last_evaluation"
	deliveryTick          = time.Second
)

// PipelineDeps are the composition inputs for the ingestion, alerting,
// delivery, and Telegram surfaces.
type PipelineDeps struct {
	DispatchLock sync.Locker
	Config       config.Config
	DB           *sql.DB
	// CommandReader is the verified read-only connection used by Telegram
	// command reads. Nil keeps the writable handle for existing test
	// constructors only; production composition always supplies it.
	CommandReader       *sql.Conn
	Clock               clock.Clock
	HTTPClient          *http.Client
	Logger              *slog.Logger
	PollSuccessObserver telegram.PollSuccessObserver
	// SvitloAuthority optionally injects the composed reserved-fallback
	// authority reader. Nil builds the configured default from config.
	SvitloAuthority *SvitloAuthority
	// SvitloTransport optionally injects the isolated Svitlo HTTP round
	// tripper for offline local-transport tests. Nil keeps the safe transport.
	SvitloTransport http.RoundTripper
}

// Pipeline owns the wired dependencies for one running bot process.
type Pipeline struct {
	cfg                 config.Config
	db                  *sql.DB
	commandReader       *sql.Conn
	clock               clock.Clock
	observationBoundary time.Time
	http                *http.Client
	logger              *slog.Logger
	scheduledTicks      func(time.Duration) (<-chan time.Time, func())
	retentionBacklog    bool
	// diagnostics owns the bounded transition memory for debug-only source
	// diagnostics. It never changes ingestion, selection, or delivery outcomes.
	diagnostics *sourceDiagnostics

	thresholds        ranok.Thresholds
	regions           *source.RegionRegistry
	source            model.SourceID
	poller            *miyinvertorPoller
	refresh           *RefreshService
	svitlo            *SvitloAuthority
	svitloCoordinator *live.Coordinator
	svitloTransport   http.RoundTripper
	eval              *alert.Evaluator
	outbox            *delivery.Outbox
	fanout            *delivery.Fanout
	telegram          *telegram.API
	inbox             *telegram.SQLInbox
	router            *telegram.Router
	updates           *telegram.Poller

	deliverMu sync.Mutex
	recovered bool
}

// intentStateHeld is the persisted non-dispatchable state of a cross-source
// duplicate waiting for a started previous-source send to resolve. Dispatch
// claims only pending intents, so a held row is never sent by itself.
const intentStateHeld = alert.State("held")

// NewPipeline builds and validates the serving pipeline.
func NewPipeline(ctx context.Context, d PipelineDeps) (*Pipeline, error) {
	if d.DB == nil {
		return nil, fmt.Errorf("app: pipeline requires a database")
	}
	now := d.Clock
	if now == nil {
		now = clock.SystemClock{}
	}
	httpClient := d.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 30 * time.Second}
	}
	logger := d.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	// Delivery logs stay discarded except the fixed, allowlisted lifecycle
	// records. The narrow handler rebuilds each one from an identifier-free
	// attribute set and forwards it through the process logger; the raw
	// outbox and fan-out surfaces remain off.
	deliveryLogger := newDeliveryDiagnostics(logger)
	fanoutLogger := slog.New(slog.DiscardHandler)

	diagnostics := newSourceDiagnostics(logger, now)
	svitloAuthority := d.SvitloAuthority
	if svitloAuthority == nil {
		configured, buildErr := NewConfiguredSvitloAuthority(d.DB, d.Config.SvitloFallbackManifest, now.Now)
		if buildErr != nil {
			return nil, fmt.Errorf("app: build svitlo authority: %w", buildErr)
		}
		svitloAuthority = configured
	}
	svitloCoordinator, coordErr := live.NewCoordinator(d.DB, live.WithCoordinatorClock(now.Now))
	if coordErr != nil {
		return nil, fmt.Errorf("app: build svitlo request coordinator: %w", coordErr)
	}
	p := &Pipeline{cfg: d.Config, db: d.DB, commandReader: d.CommandReader, clock: now, http: httpClient, logger: logger,
		diagnostics: diagnostics, svitlo: svitloAuthority,
		svitloCoordinator: svitloCoordinator, svitloTransport: d.SvitloTransport}

	catalogue, err := source.EmbeddedCatalogue()
	if err != nil {
		return nil, fmt.Errorf("app: load region catalogue: %w", err)
	}
	regions, err := source.NewRegionRegistry(catalogue.Regions)
	if err != nil {
		return nil, fmt.Errorf("app: build region registry: %w", err)
	}
	policy := strings.TrimSpace(d.Config.ScheduleSource)
	if policy == "" {
		return nil, fmt.Errorf("app: pipeline requires a schedule source")
	}
	// p.source stays the persisted miyinvertor identity used by the legacy
	// single-source policy, catalogue seeding, and the global fallback row. The
	// composite config value is a policy, never a source identity; its regions
	// are activated explicitly below.
	p.source = miyinvertor.SourceID

	if policy == config.ScheduleSourceMiyinvertor || policy == config.ScheduleSourceOfficialMiyinvertor {
		// Both accepted constructor values use the persisted per-operator
		// policy. Reconcile below seeds fresh defaults exactly once; later boots
		// must never overwrite administrator route order or current selection.
		p.regions = regions
	}

	if err := store.ReconcileRegionalCatalogue(ctx, d.DB, catalogue, store.WithLogger(logger)); err != nil {
		return nil, fmt.Errorf("app: reconcile regional catalogue: %w", err)
	}

	baseURL := miyinvertorBaseURL()
	if value := strings.TrimSpace(d.Config.MiyinvertorBaseURL); value != "" {
		baseURL = value
	}
	client, err := miyinvertor.NewClient(baseURL,
		miyinvertor.WithHTTPClient(httpClient), miyinvertor.WithNow(now.Now), miyinvertor.WithLogger(logger))
	if err != nil {
		return nil, fmt.Errorf("app: build miyinvertor client: %w", err)
	}
	plugin, err := miyinvertor.NewSource(client)
	if err != nil {
		return nil, fmt.Errorf("app: build miyinvertor source: %w", err)
	}
	var operators *source.OperatorRegistry
	switch policy {
	case config.ScheduleSourceMiyinvertor, config.ScheduleSourceOfficialMiyinvertor:
		// The legacy persisted identity is a supported direct-construction
		// compatibility value; environment selection still rejects it. Both
		// constructor values build the same complete policy registry so the
		// persisted official-first Mykolaiv route is never bypassed.
		official, buildErr := offenergy.NewClient(officialBaseURL(d.Config),
			offenergy.WithHTTPClient(httpClient), offenergy.WithNow(now.Now), offenergy.WithLogger(logger))
		if buildErr != nil {
			return nil, fmt.Errorf("app: build official source: %w", buildErr)
		}
		operators, err = source.NewOperatorRegistryWithPolicy(operatorSourcePolicy(), plugin, official)
	default:
		return nil, fmt.Errorf("app: unsupported schedule source %q", policy)
	}
	if err != nil {
		return nil, fmt.Errorf("app: build operator registry: %w", err)
	}

	operators = operators.WithLogger(logger)

	thresholds := ranok.Thresholds{FetchRecency: d.Config.FetchRecency, MaxPublicationAge: d.Config.MaxPublicationAge}
	if thresholds.FetchRecency <= 0 {
		thresholds.FetchRecency = ranok.DefaultFetchRecency
	}
	if thresholds.MaxPublicationAge <= 0 {
		thresholds.MaxPublicationAge = ranok.DefaultMaxPublicationAge
	}
	p.thresholds = thresholds
	svitloHistory, historyErr := live.NewHistoryRecorder(d.DB,
		live.WithHistoryClock(now.Now), live.WithHistoryLogger(logger))
	if historyErr != nil {
		return nil, fmt.Errorf("app: build svitlo history recorder: %w", historyErr)
	}
	svitloClientOptions := make([]live.Option, 0, 1)
	if d.SvitloTransport != nil {
		svitloClientOptions = append(svitloClientOptions, live.WithRoundTripper(d.SvitloTransport))
	}
	p.poller = &miyinvertorPoller{
		policy:       dbRegionalPolicyReader{db: d.DB},
		registry:     operators,
		regions:      regions,
		clock:        now,
		health:       &healthStore{db: d.DB},
		sink:         &snapshotSink{db: d.DB},
		commit:       &roundCommitStore{db: d.DB},
		observations: &observationStore{db: d.DB},
		catalogues:   &catalogueObservationRowStore{db: d.DB},
		emergency:    &emergencyEvidenceRecorder{db: d.DB},
		thresholds:   thresholds,
		source:       p.source,
		logger:       logger,
		historyDB:    d.DB,
		diagnostics:  diagnostics,
		svitlo: &svitloPollDeps{
			authority: svitloAuthority, coordinator: svitloCoordinator,
			history: svitloHistory, db: d.DB, clientOptions: svitloClientOptions,
		},
	}

	refresh, err := NewRefreshService(RefreshServiceOptions{
		DB:       d.DB,
		Logger:   logger,
		LeaseTTL: d.Config.PollInterval,
		Round:    p.runPollRound,
	})
	if err != nil {
		return nil, fmt.Errorf("app: build refresh service: %w", err)
	}
	p.refresh = refresh

	profiles, err := newProfileServiceWithLogger(d.DB, now, p.source, deliveryLogger)
	if err != nil {
		return nil, fmt.Errorf("app: build profile service: %w", err)
	}

	evaluator, err := alert.New(
		now,
		alert.Config{
			Resolution:        d.Config.EvalInterval,
			RestorationWindow: d.Config.RestorationWindow,
			Source:            p.source,
			RegionSource:      p.selectedSource,
		},
		&alertProfiles{db: d.DB, pipeline: p},
		&alertSchedules{pipeline: p},
		&alertIntents{db: d.DB, clock: now, log: deliveryLogger, pipeline: p},
		&alertState{db: d.DB, clock: now},
	)
	if err != nil {
		return nil, fmt.Errorf("app: build alert evaluator: %w", err)
	}
	p.eval = evaluator

	batchEngine, err := alert.NewBatchEngine(
		now,
		alert.Config{
			Resolution:        d.Config.EvalInterval,
			RestorationWindow: d.Config.RestorationWindow,
		},
		&batchSource{db: d.DB},
		&batchStore{db: d.DB, clock: now, log: logger},
		&batchPolicy{db: d.DB},
	)
	if err != nil {
		return nil, fmt.Errorf("app: build batch engine: %w", err)
	}
	evaluator.SetBatchEngine(batchEngine)
	emergency := newEmergencyEvidenceSource(d.DB, now, thresholds.FetchRecency)
	evaluator.SetEmergencySource(emergency)
	batchEngine.SetEmergencySource(emergency)

	api, err := telegram.NewAPI("", d.Config.TelegramBotToken, httpClient, telegram.WithLogger(logger))
	if err != nil {
		return nil, fmt.Errorf("app: build telegram api: %w", err)
	}
	p.telegram = api

	inbox, err := telegram.NewSQLInbox(d.DB, now)
	if err != nil {
		return nil, fmt.Errorf("app: build telegram inbox: %w", err)
	}
	p.inbox = inbox

	// The deletion lifecycle owns deletion_requests; the Telegram surface
	// records requests through it so administrators can list and complete them.
	// This instance is not used for completion and needs no confirmation sender.
	deletions, err := privacy.New(d.DB, privacy.Options{Clock: now, Logger: deliveryLogger, DispatchLock: d.DispatchLock,
		EmitDecision: func(ctx context.Context, db *sql.DB, changes []store.TerminalChange, kind string) {
			emitDeliveryDecisions(ctx, logger, db, changes, kind)
		},
	})
	if err != nil {
		return nil, fmt.Errorf("app: build privacy service: %w", err)
	}

	var readOnlyProfiles *profile.Service
	if d.CommandReader != nil {
		readOnlyProfiles, err = profile.New(d.CommandReader, profile.Options{
			Clock:  now,
			Source: p.source,
		})
		if err != nil {
			return nil, fmt.Errorf("app: build read-only profile service: %w", err)
		}
	}
	telegramProfileAdapter := &telegramProfiles{service: profiles, readOnlyService: readOnlyProfiles, privacy: deletions, db: d.DB}
	router, err := telegram.NewRouter(telegram.RouterOptions{
		Sender:   api,
		Profiles: telegramProfileAdapter,
		Status:   &telegramStatus{pipeline: p},
		Menus:    telegram.NewMenuRepository(d.DB),
		Clock:    now,
		Logger:   logger,
	})
	if err != nil {
		return nil, fmt.Errorf("app: build telegram router: %w", err)
	}
	p.router = router

	recipients := &deliveryRecipients{db: d.DB, clock: now}
	schedule := &scheduleValidity{pipeline: p, profiles: profiles}
	deliveryConfig := delivery.DefaultConfig()
	if d.Config.GlobalSendPerSec > 0 {
		deliveryConfig.GlobalPerSecond = float64(d.Config.GlobalSendPerSec)
	}
	if d.Config.ChatSendPerSec > 0 {
		deliveryConfig.ChatPerSecond = float64(d.Config.ChatSendPerSec)
	}
	if d.Config.DeliveryRetention > 0 {
		deliveryConfig.Retention = d.Config.DeliveryRetention
	}
	if d.Config.AggregateRetention > 0 {
		deliveryConfig.AggregateRetention = d.Config.AggregateRetention
	}
	pacer := delivery.NewPacer(delivery.PacerOptions{
		GlobalPerSecond: deliveryConfig.GlobalPerSecond,
		ChatPerSecond:   deliveryConfig.ChatPerSecond,
		Now:             now.Now,
	})
	evaluator.SetBoundaryMaterializer(postQuietBoundaryMaterializer{inner: &quietBoundaryMaterializer{pipeline: p, pacer: pacer}})

	outbox, err := delivery.NewOutbox(d.DB, delivery.Options{
		Clock:          now,
		Sender:         &telegramSender{api: api},
		Recipients:     recipients,
		Schedule:       schedule,
		StrictSchedule: schedule,
		AttemptStatus:  deliveryAttemptStatus,
		Timelines:      &timelineHook{pipeline: p, schedules: schedule},
		Boundary:       &quietBoundaryGuard{pipeline: p},
		Digests:        digestFreshness{},
		Publications:   publicationFreshness{thresholds: thresholds, now: now.Now},
		Batch: &batchHook{
			db:          d.DB,
			clock:       now,
			config:      alert.Config{Resolution: d.Config.EvalInterval, RestorationWindow: d.Config.RestorationWindow},
			emergency:   emergency,
			thresholds:  thresholds,
			log:         logger,
			diagnostics: diagnostics,
			pipeline:    p,
		},
		Logger:      deliveryLogger,
		Diagnostics: logger,
		Config:      deliveryConfig,
		Pacer:       pacer,
		Owner:       "energy-mk",
	})
	if err != nil {
		return nil, fmt.Errorf("app: build delivery outbox: %w", err)
	}
	// The serving pipeline owns this outbox for its lifetime: no second worker
	// or overlapping direct pass may claim on it.
	outbox.EnableExclusive()
	p.outbox = outbox
	telegramProfileAdapter.reengage = outbox.ReengageRecipient

	fanout, err := delivery.NewFanout(d.DB, delivery.FanoutOptions{
		Clock:      now,
		Recipients: recipients,
		Logger:     fanoutLogger,
	})
	if err != nil {
		return nil, fmt.Errorf("app: build announcement fanout: %w", err)
	}
	p.fanout = fanout

	updates, err := telegram.NewPoller(telegram.PollerOptions{
		DispatchLock:        d.DispatchLock,
		API:                 api,
		Inbox:               inbox,
		Handler:             router,
		Logger:              logger,
		Clock:               now,
		PollSuccessObserver: d.PollSuccessObserver,
	})
	if err != nil {
		return nil, fmt.Errorf("app: build telegram poller: %w", err)
	}
	p.updates = updates

	// The process-bound observation boundary is recorded once every serving
	// component is wired so only post-start committed ingestion can qualify.
	p.observationBoundary = now.Now().UTC()
	return p, nil
}

// newProfileService builds the serving profile service with production intent
// invalidation, so interactive scope and lead changes cancel pending alerts in
// the same transaction as the profile write.
func newProfileService(db *sql.DB, now clock.Clock, sourceID model.SourceID) (*profile.Service, error) {
	return newProfileServiceWithLogger(db, now, sourceID, nil)
}

func newProfileServiceWithLogger(db *sql.DB, now clock.Clock, sourceID model.SourceID, logger *slog.Logger) (*profile.Service, error) {
	intents := newProfileIntents(db, now)
	intents.log = logger
	return profile.New(db, profile.Options{
		Clock:   now,
		Source:  sourceID,
		Intents: intents,
	})
}

// PollRound runs one scheduled source-poll round through the refresh service,
// which owns the source_poll lease and all fencing.
func (p *Pipeline) PollRound(ctx context.Context) error {
	return p.refresh.Refresh(ctx, RefreshScope{})
}

// Refresh runs one out-of-band refresh of scope through the same lease and
// source-selection rules as a scheduled round. It never touches the scheduler
// cadence, which stays anchored to this process's startup time.
func (p *Pipeline) Refresh(ctx context.Context, scope RefreshScope) error {
	return p.refresh.Refresh(ctx, scope)
}

// RefreshInProgress reports whether a refresh covering scope is genuinely
// running in this process. It never derives progress from cadence or leases
// owned elsewhere.
func (p *Pipeline) RefreshInProgress(scope RefreshScope) bool {
	return p.refresh.InProgress(scope)
}

// runPollRound is the ingestion round the refresh service fences.
func (p *Pipeline) runPollRound(ctx context.Context, scope RefreshScope) error {
	round := p.poller.PollScope(ctx, scope)
	duration := p.clock.Now().UTC().Sub(round.StartedAt)
	p.diagnostics.PollRound(round, duration)
	for _, result := range round.Results {
		p.diagnostics.OperatorOutcome(result)
	}
	for _, failure := range round.Failures {
		p.diagnostics.OperatorFailure(failure)
	}
	if err := p.adoptPollSelections(ctx, round); err != nil {
		if ctx.Err() != nil && errors.Is(ctx.Err(), context.Canceled) {
			return nil
		}
		return err
	}
	if round.Err == nil {
		return nil
	}
	if ctx.Err() != nil && errors.Is(round.Err, context.Canceled) {
		return nil
	}
	return round.Err
}

// adoptPollSelections commits each accepted operator's exact staged
// publication identities through the fenced per-operator authority API.
func (p *Pipeline) adoptPollSelections(ctx context.Context, round OperatorPollRound) error {
	if len(round.Results) == 0 {
		return nil
	}
	lease, ok := refreshLeaseFromContext(ctx)
	if !ok {
		return fmt.Errorf("app: commit operator observations: %w", apperr.ErrLeaseLost)
	}
	return p.adoptOperatorObservations(ctx, lease, round)
}

// adoptOperatorObservations commits each accepted operator's exact staged
// publication identities through the fenced per-operator authority API.
func (p *Pipeline) adoptOperatorObservations(ctx context.Context, lease store.Lease, round OperatorPollRound) error {
	if len(round.Results) == 0 {
		return nil
	}
	var joined error
	for _, result := range round.Results {
		if result.Region == "" || result.Operator == "" || result.Source == "" || len(result.Revisions) == 0 {
			continue
		}
		// A suspended or served-but-unusable result is selected with only
		// unavailable snapshots. Commit that unavailable observation as current
		// authority so the predecessor's schedule stops being usable; do not
		// wait for a usable publication that the source deliberately withheld.
		if !result.Suspended && !result.SelectedUnavailable && !operatorResultsUsable([]OperatorResult{result}) {
			continue
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		transition, reconciled, err := p.commitOperatorObservation(ctx, lease, result)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			p.diagnostics.SelectionUnavailable(err)
			joined = errors.Join(joined, fmt.Errorf("app: commit operator observation %s/%s: %w", result.Region, result.Operator, err))
			continue
		}
		if !reconciled && transition.Changed && !result.Suspended {
			p.emitObservationSelection(result, transition, round.Failures)
		}
	}
	return joined
}

func (p *Pipeline) commitOperatorObservation(ctx context.Context, lease store.Lease, result OperatorResult) (store.OperatorTransition, bool, error) {
	in := store.CommitOperatorObservationInput{
		RegionID: string(result.Region), OperatorID: string(result.Operator),
		Generation: result.Generation, Lease: lease,
		SourceID: string(result.Source), EndpointID: string(result.EndpointID),
		Role: string(result.Role), ObservationID: rand.Text(),
		ObservedAt: result.FetchedAt, Publications: result.Revisions,
	}
	if in.ObservedAt.IsZero() {
		in.ObservedAt = p.clock.Now().UTC()
	}
	// A clear is admissible only with a selected, non-suspended, fresh Kyiv
	// today schedule. Historical or staged intent alone never reaches the
	// authority transaction, including on the publication restage path.
	clearAllowed := !result.Suspended && operatorResultQualifiesToday(result, p.clock.Now().UTC())
	if !clearAllowed {
		if result.deferred != nil {
			result.deferred.clear = nil
		}
		result.restageEvidence = nil
	}
	fenced := store.WithLease(ctx, lease)
	transition, fresh, uncertain, err := p.commitDeferredObservation(fenced, in, result.deferred)
	// The transaction's filtered revisions are the exact identities that may
	// have reached the authority. Keep them for reconciliation; a callback or
	// fence failure supplies no revisions and is never reconciled as a commit.
	if fresh != nil {
		in.Publications = fresh
	}
	if errors.Is(err, store.ErrPublicationVersion) {
		_, revisions, restageErr := (&roundCommitStore{db: p.db}).SaveOperatorRoundWithEvidence(fenced, result.Snapshots, result.restageEvidence, result.restagePublications...)
		if restageErr != nil {
			return store.OperatorTransition{}, false, fmt.Errorf("restage operator publications: %w", restageErr)
		}
		in.ObservationID = rand.Text()
		in.Publications = revisions
		transition, fresh, uncertain, err = p.commitDeferredObservation(fenced, in, result.deferred)
		if fresh != nil {
			in.Publications = fresh
		}
	}
	if uncertain || errors.Is(err, store.ErrUncertainCommit) {
		authority, rereadErr := store.ReadOperatorAuthority(ctx, p.db, in.RegionID, in.OperatorID)
		if rereadErr != nil {
			return store.OperatorTransition{}, false, errors.Join(err, fmt.Errorf("reconcile uncertain observation commit: %w", rereadErr))
		}
		// The observation row is written by the same uncertain transaction.
		// Its identity is the only trusted source of the committed generation
		// and epoch; the reread must prove all of it, not just the ID.
		committed, identityErr := readCommittedObservationIdentity(ctx, p.db, in.ObservationID)
		if identityErr != nil {
			return store.OperatorTransition{}, false, errors.Join(err, fmt.Errorf("reconcile uncertain observation identity: %w", identityErr))
		}
		if confirmedObservationCommit(authority, in, committed) {
			versions, versionErr := observationPublicationVersions(ctx, p.db, in.ObservationID)
			if versionErr != nil {
				return store.OperatorTransition{}, false, errors.Join(err, fmt.Errorf("reconcile uncertain publication versions: %w", versionErr))
			}
			if publicationVersionsMatch(versions, in.Publications) {
				p.emitDeferredHealthTransition(ctx, result)
				return store.OperatorTransition{}, true, nil
			}
		}
		return store.OperatorTransition{}, false, err
	}
	if err != nil {
		return store.OperatorTransition{}, false, err
	}
	if transition.Selected.ObservationID != "" {
		p.emitDeferredHealthTransition(ctx, result)
	}
	return transition, false, nil
}

// emitDeferredHealthTransition reports the selected health change only after
// the authority transaction that stored it confirmed success. An all-filtered
// or rolled-back round leaves the transition unreported.
func (p *Pipeline) emitDeferredHealthTransition(ctx context.Context, result OperatorResult) {
	if p.poller == nil || result.deferred == nil || result.deferred.health == nil {
		return
	}
	p.poller.emitHealthTransition(ctx, result.deferred.previous, *result.deferred.health, result.deferred.selection)
}

// commitDeferredObservation applies the selected health and an accepted clear
// transition in the same transaction as the exact operator authority commit.
// The authority write is last, immediately after its own final lease check;
// nothing is written afterwards. Reconciliation of a lost commit response is
// owned by the caller and never replays these effects.
func (p *Pipeline) commitDeferredObservation(ctx context.Context, in store.CommitOperatorObservationInput, effects *deferredObservationEffects) (store.OperatorTransition, []store.PublicationRevision, bool, error) {
	var transition store.OperatorTransition
	var episode store.EmergencyEpisode
	var fresh []store.PublicationRevision
	err := store.WithTx(ctx, p.db, func(tx *sql.Tx) error {
		// Filter exact persisted identities inside the authority transaction,
		// so a stale or changed publication cannot leak into authority, health
		// or clear effects through a snapshot/index mismatch. Non-stale
		// unavailable and unknown publications remain valid current evidence.
		var filterErr error
		fresh, filterErr = store.FreshPublicationRevisionsTx(ctx, tx, in.Publications)
		if filterErr != nil {
			return filterErr
		}
		if len(fresh) == 0 {
			return nil
		}
		if effects != nil && effects.clear != nil {
			var err error
			episode, err = store.RecordCatalogueEvidenceTx(ctx, tx, effects.clear.observations, effects.clear.evidence)
			if err != nil {
				return err
			}
		}
		if effects != nil && effects.health != nil {
			health := *effects.health
			if effects.clear != nil {
				// The episode returned by the evidence transaction is the only
				// authority for emergency state; staged clear intent cannot
				// report clear when the retained episode stays active/unknown.
				health.EmergencyState = string(episode.State)
				if observed := effects.clear.health; observed != nil {
					health.GAVState = observed.GAVState
					health.SGAVState = observed.SGAVState
					health.GAVFetchedAt = observed.GAVFetchedAt
					health.GAVFirstObservedAt = observed.GAVFirstObservedAt
					health.SGAVFetchedAt = observed.SGAVFetchedAt
					health.SGAVFirstObservedAt = observed.SGAVFirstObservedAt
				}
			}
			if err := (&healthStore{}).saveSourceHealthTx(ctx, tx, health); err != nil {
				return err
			}
		}
		var err error
		commitIn := in
		commitIn.Publications = fresh
		transition, err = store.CommitOperatorObservationTx(ctx, tx, commitIn)
		return err
	})
	if err != nil {
		// Only an actual COMMIT failure has an unknown outcome. Callback and
		// fence failures are confirmed and return no reconciliation data.
		if uncertain := errors.Is(err, store.ErrUncertainCommit); uncertain {
			return store.OperatorTransition{}, fresh, true, err
		}
		return store.OperatorTransition{}, nil, false, err
	}
	if len(fresh) > 0 && effects != nil && effects.clear != nil && p.poller != nil {
		p.poller.publishCatalogueEvidence(effects.clear, &episode)
	}
	return transition, fresh, false, nil
}

// observationPublicationVersions reads the current mutation version of every
// publication linked to one observation. It is used only to reconcile a lost
// commit response; a mismatch leaves the result uncertain.
func observationPublicationVersions(ctx context.Context, db *sql.DB, observationID string) (map[int64]int64, error) {
	rows, err := db.QueryContext(ctx, `SELECT j.seq, j.mutation_version FROM publication_journal j
JOIN operator_observation_publications op ON op.journal_seq = j.seq WHERE op.observation_id = ?`, observationID)
	if err != nil {
		return nil, fmt.Errorf("app: read observation publication versions: %w", store.Translate(err))
	}
	defer rows.Close()
	versions := make(map[int64]int64)
	for rows.Next() {
		var seq, version int64
		if err := rows.Scan(&seq, &version); err != nil {
			return nil, fmt.Errorf("app: scan observation publication version: %w", err)
		}
		versions[seq] = version
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("app: read observation publication versions: %w", store.Translate(err))
	}
	return versions, nil
}

func publicationVersionsMatch(versions map[int64]int64, publications []store.PublicationRevision) bool {
	if len(versions) != len(publications) {
		return false
	}
	for _, publication := range publications {
		if versions[publication.Seq] != publication.Version {
			return false
		}
	}
	return true
}

// committedObservationIdentity is the identity written by an uncertain
// authority transaction, read back only for reconciliation.
type committedObservationIdentity struct {
	RegionID, OperatorID, SourceID, EndpointID string
	Generation, Epoch                          int64
	ObservedAt                                 string
}

func readCommittedObservationIdentity(ctx context.Context, db *sql.DB, observationID string) (committedObservationIdentity, error) {
	var out committedObservationIdentity
	err := db.QueryRowContext(ctx, `SELECT region_id,operator_id,source_id,endpoint_id,generation,epoch,observed_at FROM operator_observations WHERE id=?`, observationID).
		Scan(&out.RegionID, &out.OperatorID, &out.SourceID, &out.EndpointID, &out.Generation, &out.Epoch, &out.ObservedAt)
	if err != nil {
		return out, fmt.Errorf("app: read committed observation identity: %w", store.Translate(err))
	}
	return out, nil
}

// confirmedObservationCommit accepts an uncertain commit only when a fresh
// authority read proves the exact observation, scope, generation and publication set.
func confirmedObservationCommit(authority store.OperatorAuthority, in store.CommitOperatorObservationInput, committed committedObservationIdentity) bool {
	if authority.RegionID != in.RegionID || authority.OperatorID != in.OperatorID ||
		committed.RegionID != in.RegionID || committed.OperatorID != in.OperatorID ||
		committed.SourceID != in.SourceID || committed.EndpointID != in.EndpointID ||
		committed.Generation != in.Generation ||
		committed.ObservedAt != in.ObservedAt.UTC().Format(time.RFC3339Nano) ||
		authority.Activation == nil || !authority.Activation.Eligible ||
		authority.Activation.ObservationID != in.ObservationID ||
		authority.Activation.Generation != in.Generation ||
		authority.Activation.Epoch <= 0 || authority.Activation.Epoch != committed.Epoch ||
		authority.Activation.SourceID != in.SourceID ||
		authority.Activation.EndpointID != in.EndpointID ||
		authority.Observation == nil || authority.Observation.ID != in.ObservationID {
		return false
	}
	if len(authority.Observation.PublicationSeqs) != len(in.Publications) {
		return false
	}
	expected := make(map[int64]bool, len(in.Publications))
	for _, publication := range in.Publications {
		if publication.Seq <= 0 || expected[publication.Seq] {
			return false
		}
		expected[publication.Seq] = true
	}
	for _, seq := range authority.Observation.PublicationSeqs {
		if !expected[seq] {
			return false
		}
	}
	return true
}

func (p *Pipeline) emitObservationSelection(result OperatorResult, transition store.OperatorTransition, failures []OperatorFailure) {
	region := result.Region
	selected := model.SourceID(transition.Selected.SourceID)
	previous := ""
	if transition.Previous != nil {
		previous = transition.Previous.SourceID
	}
	role := source.OperatorRoleFallback
	reason := "fallback_after_primary_unusable"
	errorClass := ""
	if result.Role == source.OperatorRolePrimary {
		role = source.OperatorRolePrimary
		reason = "primary_selected"
	} else {
		for _, failure := range failures {
			if failure.Region == region && failure.Operator == result.Operator && failure.Role == source.OperatorRolePrimary && failure.ErrorClass != "" {
				reason = "fallback_after_primary_failure"
				errorClass = failure.ErrorClass
				break
			}
		}
	}
	p.diagnostics.Selection(region, model.SourceID(previous), selected, role, transition.Selected.Epoch, reason, errorClass)
	fields := []logging.Field{
		logging.Component("pipeline"),
		logging.Stage("select"),
		logging.Region(string(region)),
		logging.Source(string(selected)),
		logging.Role(string(role)),
		logging.Reason(reason),
		logging.Epoch(transition.Selected.Epoch),
	}
	if previous != "" {
		fields = append(fields, logging.PreviousSource(previous))
	}
	if errorClass != "" {
		fields = append(fields, logging.ErrorClass(errorClass))
	}
	logging.Emit(p.logger, slog.LevelInfo, logging.MsgSourceSwitchCommitted, fields...)
}

// emitPollSelections attributes each committed regional transition. The role
// and bounded reason come from the configured route and the same round's
// classified primary failure; an unclassified or missing primary failure uses
// the unusable reason without a fabricated class.
func (p *Pipeline) emitPollSelections(round OperatorPollRound, changes []delivery.RegionChange) {
	for _, change := range changes {
		if !change.Changed {
			continue
		}
		region := model.RegionID(change.Region)
		selected := model.SourceID(change.Source)
		role := source.OperatorRoleFallback
		reason := "fallback_after_primary_unusable"
		errorClass := ""
		if route, ok := p.poller.registry.Route(region, source.CapabilitySchedules); ok && route.Primary.Source != nil {
			primary := route.Primary.Source.ID()
			if selected == primary {
				role = source.OperatorRolePrimary
				reason = "primary_selected"
			} else {
				for _, failure := range round.Failures {
					if failure.Region == region && failure.Source == primary && failure.ErrorClass != "" {
						reason = "fallback_after_primary_failure"
						errorClass = failure.ErrorClass
						break
					}
				}
			}
		}
		p.diagnostics.Selection(region, model.SourceID(change.Previous), selected, role, change.Epoch, reason, errorClass)
		recorded := reason
		if recorded == "fallback_after_primary_unusable" {
			recorded = "fallback_after_primary_failure"
		}
		fields := []logging.Field{
			logging.Component("pipeline"),
			logging.Stage("select"),
			logging.Region(change.Region),
			logging.PreviousSource(change.Previous),
			logging.Source(change.Source),
			logging.Role(string(role)),
			logging.Reason(recorded),
			logging.Epoch(change.Epoch),
		}
		if errorClass != "" {
			fields = append(fields, logging.ErrorClass(errorClass))
		}
		logging.Emit(p.logger, slog.LevelInfo, logging.MsgSourceSwitchCommitted, fields...)
	}
}

// Evaluate runs one alert evaluation pass.
func (p *Pipeline) Evaluate(ctx context.Context) error {
	ctx = p.gateSvitloRead(ctx, p.db)
	debug := p.logger != nil && p.logger.Enabled(ctx, slog.LevelDebug)
	var started time.Time
	if debug {
		started = time.Now()
	}
	report, err := p.eval.Run(ctx)
	if err == nil && debug {
		logging.EmitContext(ctx, p.logger, slog.LevelDebug, logging.MsgAlertEvaluationSummary,
			logging.Component("app"), logging.Stage("job"), logging.Count(int64(report.Profiles)), logging.Duration(time.Since(started)))
	}
	if err != nil && ctx.Err() != nil && errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}

// NextScheduledEnd exposes the next in-process observed end to the scheduler.
func (p *Pipeline) NextScheduledEnd() time.Time { return p.eval.NextScheduledEnd() }

// Deliver performs one outbox pass, classifying interrupted attempts once
// before the first dispatch. The source cutover runs first: dispatching ahead
// of it could send a previous-source or unreadable-provenance message that
// activation cancels, and activation's own legacy recovery must never overlap
// a live send. Once legacy recovery has returned, its latch can no longer run,
// so no recovery races a later send in this process.
func (p *Pipeline) Deliver(ctx context.Context) error {
	p.deliverMu.Lock()
	defer p.deliverMu.Unlock()

	if !p.recovered {
		if _, err := p.outbox.Recover(ctx); err != nil {
			return fmt.Errorf("app: recover interrupted deliveries: %w", err)
		}
		p.recovered = true
	}
	// Startup recovery is a distinct one-time path. Periodic abandoned-claim
	// recovery runs only here, under deliverMu, before this serialized pass.
	if _, err := p.outbox.RecoverExpiredClaims(ctx); err != nil {
		return fmt.Errorf("app: sweep expired claims: %w", err)
	}
	if _, err := p.outbox.ProcessOnce(ctx); err != nil {
		if ctx.Err() != nil && errors.Is(err, context.Canceled) {
			return nil
		}
		return fmt.Errorf("app: delivery pass: %w", err)
	}
	return nil
}

// RunDelivery dispatches due deliveries until the context ends. Once the loop
// stops no delivery send is in flight, so it cancels unclaimed ordered frozen
// continuations in a bounded cleanup even when shutdown arrives while the loop
// is idle between ticks. A cleanup failure is returned even for a cancelled
// shutdown, while a deadline stays matchable through errors.Is.
func (p *Pipeline) RunDelivery(ctx context.Context) error {
	ticker := time.NewTicker(deliveryTick)
	defer ticker.Stop()
	var runErr error
	var scopedErrs []error
loop:
	for {
		if runErr = p.Deliver(ctx); runErr != nil {
			if delivery.IsItemScopedFailure(runErr) {
				// A single item failure is reported but never ends the worker.
				scopedErrs = append(scopedErrs, runErr)
				runErr = nil
				select {
				case <-ctx.Done():
					break loop
				default:
					continue loop
				}
			}
			if ctx.Err() != nil && errors.Is(runErr, context.Canceled) {
				runErr = nil
			}
			break loop
		}
		select {
		case <-ctx.Done():
			break loop
		case <-ticker.C:
		}
	}
	// Deliver holds deliverMu only for its own pass. Releasing it means every
	// send this loop owns has stopped; take the lock again so a concurrent
	// explicit Deliver cannot be cancelled mid-send by this cleanup.
	p.deliverMu.Lock()
	cleanupErr := p.outbox.CancelShutdownContinuations(ctx)
	p.deliverMu.Unlock()
	scopedErr := errors.Join(scopedErrs...)
	if err := ctx.Err(); err != nil && !errors.Is(err, context.Canceled) {
		return errors.Join(runErr, scopedErr, err, cleanupErr)
	}
	return errors.Join(runErr, scopedErr, cleanupErr)
}

// RunTelegram registers the command menu and long-polls updates until the
// context ends.
func (p *Pipeline) RunTelegram(ctx context.Context) error {
	if err := p.telegram.SetMyCommands(ctx, telegram.Menu()); err != nil {
		if ctx.Err() != nil && errors.Is(err, context.Canceled) {
			return nil
		}
		setupErr := telegram.NewMenuSetupError(err)
		return setupErr
	}
	return p.updates.Run(ctx)
}

// HandleUpdate routes exactly one Telegram update.
func (p *Pipeline) HandleUpdate(ctx context.Context, u telegram.Update) error {
	return p.router.Handle(ctx, u)
}

// Close releases pipeline resources. The database is owned by the caller.
func (p *Pipeline) Close() error { return nil }

func miyinvertorBaseURL() string {
	if value := strings.TrimSpace(os.Getenv(miyinvertorBaseURLEnv)); value != "" {
		return value
	}
	return defaultMiyinvertorURL
}

// officialBaseURL prefers the validated config value over the verified default.
func officialBaseURL(cfg config.Config) string {
	if value := strings.TrimSpace(cfg.OfficialBaseURL); value != "" {
		return value
	}
	return "https://off.energy.mk.ua"
}

// operatorSourcePolicy derives the default startup routes from the trusted
// catalogue. Ranok and other offline providers are never routes.
func operatorSourcePolicy() source.OperatorPolicy {
	policy, err := source.DefaultOperatorPolicy()
	if err != nil {
		panic("energy-mk: invalid embedded catalogue policy: " + err.Error())
	}
	return policy
}

// --- SQL ingestion stores ----------------------------------------------------

type snapshotSink struct{ db *sql.DB }

func (s *snapshotSink) SaveSnapshots(ctx context.Context, snapshots []model.Snapshot) error {
	return store.WithTx(ctx, s.db, func(tx *sql.Tx) error {
		_, err := s.saveSnapshotsTx(ctx, tx, snapshots, nil)
		return err
	})
}

// saveSnapshotsTx journals exactly one publication revision per snapshot, in
// the same order as snapshots. Callers rely on this index correspondence to
// identify which staged revision belongs to which snapshot.
func (s *snapshotSink) saveSnapshotsTx(ctx context.Context, tx *sql.Tx, snapshots []model.Snapshot, revisions *[]store.PublicationRevision) (bool, error) {
	changed := false
	for _, snapshot := range snapshots {
		if err := snapshot.Validate(); err != nil {
			return false, fmt.Errorf("app: invalid snapshot %s: %w", snapshot.ID, err)
		}
		// The parent row carries the business identity, so read its scope and
		// digest in the caller's transaction instead of deleting it. A refresh
		// updates only mutable evidence and preserves the row and its first
		// observation.
		var (
			priorSource, priorRegion, priorOperator, priorQueue, priorLabel string
			priorDigest, priorFirstObserved                                 string
		)
		err := tx.QueryRowContext(ctx, `
SELECT source_id, region_id, operator_id, queue_key, date_label, canonical_digest, first_observed_at
FROM snapshots WHERE id = ?`, snapshot.ID).Scan(
			&priorSource, &priorRegion, &priorOperator, &priorQueue, &priorLabel, &priorDigest, &priorFirstObserved)
		publishedAt := any(nil)
		if snapshot.Provenance.HasPublishedAt {
			publishedAt = formatTime(snapshot.Provenance.PublishedAt)
		}
		switch {
		case err == nil:
			if priorSource != string(snapshot.Source) || priorRegion != string(snapshot.Region) ||
				priorOperator != string(snapshot.Operator) || priorQueue != string(snapshot.Queue) ||
				priorLabel != snapshot.DateLabel {
				return false, fmt.Errorf("app: snapshot %s conflicts with stored scope %s/%s/%s/%s/%s: %w",
					snapshot.ID, priorSource, priorRegion, priorOperator, priorQueue, priorLabel, apperr.ErrConflict)
			}
			// First observation is digest-specific: a changed digest carries the
			// durable observation maintained for that digest by ingestion, while
			// unchanged content keeps the stored timestamp.
			firstObservedAt := priorFirstObserved
			if priorDigest != snapshot.Provenance.Digest {
				changed = true
				firstObservedAt = formatTime(snapshot.Provenance.FirstObservedAt)
			}
			if _, err := tx.ExecContext(ctx, `
UPDATE snapshots SET publication_state = ?, fetched_at = ?, published_at = ?, has_published_at = ?,
 first_observed_at = ?, payload_version = ?, canonical_digest = ?, offset_mismatch = ?, stale = ?,
 unavailable_reason = ?, source_role = ?
WHERE id = ?`,
				string(snapshot.State), formatTime(snapshot.Provenance.FetchedAt), publishedAt,
				boolInt(snapshot.Provenance.HasPublishedAt), firstObservedAt, snapshot.Provenance.PayloadVersion,
				snapshot.Provenance.Digest, boolInt(snapshot.Provenance.OffsetMismatch), boolInt(snapshot.Stale),
				snapshot.UnavailableReason, snapshot.Provenance.Role, snapshot.ID,
			); err != nil {
				return false, fmt.Errorf("app: refresh snapshot %s: %w", snapshot.ID, store.Translate(err))
			}
		case errors.Is(err, sql.ErrNoRows):
			// The tuple, not the digest, identifies the scope. A different ID
			// claiming an owned scope is a conflict even though the ID is new.
			var otherID string
			if err := tx.QueryRowContext(ctx, `
SELECT id FROM snapshots WHERE source_id = ? AND region_id = ? AND operator_id = ? AND queue_key = ? AND date_label = ?`,
				string(snapshot.Source), string(snapshot.Region), string(snapshot.Operator),
				string(snapshot.Queue), snapshot.DateLabel).Scan(&otherID); err == nil {
				return false, fmt.Errorf("app: snapshot %s collides with stored snapshot %s for scope %s/%s/%s/%s/%s: %w",
					snapshot.ID, otherID, snapshot.Source, snapshot.Region, snapshot.Operator, snapshot.Queue,
					snapshot.DateLabel, apperr.ErrConflict)
			} else if !errors.Is(err, sql.ErrNoRows) {
				return false, fmt.Errorf("app: read snapshot scope %s: %w", snapshot.ID, store.Translate(err))
			}
			changed = true
			if _, err := tx.ExecContext(ctx, `
INSERT INTO snapshots (id, source_id, region_id, operator_id, queue_key, date_label,
 publication_state, fetched_at, published_at, has_published_at, first_observed_at,
 payload_version, canonical_digest, offset_mismatch, stale, unavailable_reason, source_role)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
				snapshot.ID, string(snapshot.Source), string(snapshot.Region), string(snapshot.Operator),
				string(snapshot.Queue), snapshot.DateLabel, string(snapshot.State),
				formatTime(snapshot.Provenance.FetchedAt), publishedAt, boolInt(snapshot.Provenance.HasPublishedAt),
				formatTime(snapshot.Provenance.FirstObservedAt), snapshot.Provenance.PayloadVersion,
				snapshot.Provenance.Digest, boolInt(snapshot.Provenance.OffsetMismatch), boolInt(snapshot.Stale),
				snapshot.UnavailableReason, snapshot.Provenance.Role,
			); err != nil {
				return false, fmt.Errorf("app: store snapshot %s: %w", snapshot.ID, store.Translate(err))
			}
		default:
			return false, fmt.Errorf("app: read snapshot %s: %w", snapshot.ID, store.Translate(err))
		}
		// Reconcile the complete owned interval set under the preserved parent.
		// An empty replacement removes every obsolete child in the same
		// transaction; readers never observe a mixture of old and new windows.
		if _, err := tx.ExecContext(ctx, `DELETE FROM intervals WHERE snapshot_id = ?`, snapshot.ID); err != nil {
			return false, fmt.Errorf("app: reconcile intervals for snapshot %s: %w", snapshot.ID, store.Translate(err))
		}
		for _, interval := range snapshot.Intervals {
			if _, err := tx.ExecContext(ctx, `
INSERT INTO intervals (snapshot_id, interval_id, queue_key, date_label, start_utc, end_utc, certainty)
VALUES (?, ?, ?, ?, ?, ?, ?)`,
				snapshot.ID, interval.ID, string(interval.Queue), interval.DateLabel,
				formatTime(interval.Start), formatTime(interval.End), string(interval.Certainty),
			); err != nil {
				return false, fmt.Errorf("app: store interval %s: %w", interval.ID, store.Translate(err))
			}
		}
		revision, err := store.RecordPublicationRevision(ctx, tx, snapshot.ID)
		if err != nil {
			return false, fmt.Errorf("app: journal snapshot %s: %w", snapshot.ID, err)
		}
		if revisions != nil {
			*revisions = append(*revisions, revision)
		}
	}
	return changed, nil
}

type healthStore struct{ db *sql.DB }

func (s *healthStore) LoadSourceHealth(ctx context.Context, sourceID model.SourceID, region model.RegionID, operator model.OperatorID) (model.SourceHealth, bool, error) {
	return loadSourceHealthReader(ctx, s.db, sourceID, region, operator)
}

// loadSourceHealthReader keeps final validation on the caller's transaction,
// including health changes not yet committed by that transaction.
func loadSourceHealthReader(ctx context.Context, reader store.EmergencyEpisodeReader, sourceID model.SourceID, region model.RegionID, operator model.OperatorID) (model.SourceHealth, bool, error) {
	var (
		health                 model.SourceHealth
		lastSuccess            sql.NullString
		mappingGaps            string
		declared, enabled      int
		stale, incompatible    int
		gavFetched, gavFirst   sql.NullString
		sgavFetched, sgavFirst sql.NullString
	)
	err := reader.QueryRowContext(ctx, `
SELECT last_success_at, consecutive_failures, error_class, payload_version, declared, enabled,
 mapping_gaps, stale, incompatible, incompatible_count, unavailable_reason,
 COALESCE(source_role,''), COALESCE(fallback_reason,''),
 COALESCE(emergency_state,''), COALESCE(gav_state,''), COALESCE(sgav_state,''),
 gav_fetched_at, gav_first_observed_at, sgav_fetched_at, sgav_first_observed_at
FROM source_health WHERE source_id = ? AND region_id = ? AND operator_id = ?`,
		string(sourceID), string(region), string(operator)).Scan(
		&lastSuccess, &health.ConsecutiveFailures, &health.ErrorClass, &health.PayloadVersion,
		&declared, &enabled, &mappingGaps, &stale, &incompatible, &health.IncompatibleCount,
		&health.UnavailableReason, &health.Role, &health.FallbackReason,
		&health.EmergencyState, &health.GAVState, &health.SGAVState,
		&gavFetched, &gavFirst, &sgavFetched, &sgavFirst)
	if errors.Is(err, sql.ErrNoRows) {
		return model.SourceHealth{}, false, nil
	}
	if err != nil {
		return model.SourceHealth{}, false, fmt.Errorf("app: load source health %s/%s/%s: %w", sourceID, region, operator, store.Translate(err))
	}
	health.Source = sourceID
	health.Region = region
	health.Operator = operator
	if lastSuccess.Valid {
		health.LastSuccessAt = parseTime(lastSuccess.String)
	}
	health.Declared = declared == 1
	health.Enabled = enabled == 1
	health.Stale = stale == 1
	health.Incompatible = incompatible == 1
	health.GAVFetchedAt = optionalTime(gavFetched)
	health.GAVFirstObservedAt = optionalTime(gavFirst)
	health.SGAVFetchedAt = optionalTime(sgavFetched)
	health.SGAVFirstObservedAt = optionalTime(sgavFirst)
	if mappingGaps != "" {
		if err := json.Unmarshal([]byte(mappingGaps), &health.MappingGaps); err != nil {
			return model.SourceHealth{}, false, fmt.Errorf("app: decode mapping gaps: %w", err)
		}
	}
	return health, true, nil
}

func (s *healthStore) SaveSourceHealth(ctx context.Context, health model.SourceHealth) error {
	return store.WithTx(ctx, s.db, func(tx *sql.Tx) error {
		return s.saveSourceHealthTx(ctx, tx, health)
	})
}

func (s *healthStore) saveSourceHealthTx(ctx context.Context, tx *sql.Tx, health model.SourceHealth) error {
	gaps, err := json.Marshal(health.MappingGaps)
	if err != nil {
		return fmt.Errorf("app: encode mapping gaps: %w", err)
	}
	var lastSuccess any
	if !health.LastSuccessAt.IsZero() {
		lastSuccess = formatTime(health.LastSuccessAt)
	}
	gavFetched := optionalTimeValue(health.GAVFetchedAt)
	gavFirst := optionalTimeValue(health.GAVFirstObservedAt)
	sgavFetched := optionalTimeValue(health.SGAVFetchedAt)
	sgavFirst := optionalTimeValue(health.SGAVFirstObservedAt)
	_, err = tx.ExecContext(ctx, `
INSERT INTO source_health (source_id, region_id, operator_id, last_success_at, consecutive_failures, error_class,
 payload_version, declared, enabled, mapping_gaps, stale, incompatible, incompatible_count, unavailable_reason,
 source_role, fallback_reason, emergency_state, gav_state, sgav_state,
 gav_fetched_at, gav_first_observed_at, sgav_fetched_at, sgav_first_observed_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(source_id, region_id, operator_id) DO UPDATE SET
 last_success_at = excluded.last_success_at,
 consecutive_failures = excluded.consecutive_failures,
 error_class = excluded.error_class,
 payload_version = excluded.payload_version,
 declared = excluded.declared,
 enabled = excluded.enabled,
 mapping_gaps = excluded.mapping_gaps,
 stale = excluded.stale,
 incompatible = excluded.incompatible,
 incompatible_count = excluded.incompatible_count,
 unavailable_reason = excluded.unavailable_reason,
 source_role = excluded.source_role,
 fallback_reason = excluded.fallback_reason,
 emergency_state = excluded.emergency_state,
 gav_state = excluded.gav_state,
 sgav_state = excluded.sgav_state,
 gav_fetched_at = excluded.gav_fetched_at,
 gav_first_observed_at = excluded.gav_first_observed_at,
 sgav_fetched_at = excluded.sgav_fetched_at,
 sgav_first_observed_at = excluded.sgav_first_observed_at`,
		string(health.Source), string(health.Region), string(health.Operator), lastSuccess, health.ConsecutiveFailures,
		health.ErrorClass, health.PayloadVersion, boolInt(health.Declared), boolInt(health.Enabled),
		string(gaps), boolInt(health.Stale), boolInt(health.Incompatible), health.IncompatibleCount,
		health.UnavailableReason, health.Role, health.FallbackReason,
		health.EmergencyState, health.GAVState, health.SGAVState,
		gavFetched, gavFirst, sgavFetched, sgavFirst)
	if err != nil {
		return fmt.Errorf("app: save source health %s/%s/%s: %w", health.Source, health.Region, health.Operator, store.Translate(err))
	}
	return nil
}

// roundCommitStore persists one accepted operator round atomically. The
// store.WithTx context fence rechecks the refresh lease before commit, so a
// stale generation cannot publish either snapshots or health. The reported
// change flag is only meaningful after a successful commit.
type roundCommitStore struct{ db *sql.DB }

func (s *roundCommitStore) SaveOperatorRound(ctx context.Context, snapshots []model.Snapshot, health model.SourceHealth, publications ...store.DNEMPublication) (bool, error) {
	changed, _, err := s.SaveOperatorRoundWithRevisions(ctx, snapshots, health, publications...)
	return changed, err
}

// SaveOperatorRoundWithRevisions exposes semantic identities only after a
// confirmed commit; digest-based changed remains an independent signal.
func (s *roundCommitStore) SaveOperatorRoundWithRevisions(ctx context.Context, snapshots []model.Snapshot, health model.SourceHealth, publications ...store.DNEMPublication) (bool, []store.PublicationRevision, error) {
	changed, revisions, _, err := s.saveOperatorRound(ctx, snapshots, health, nil, publications...)
	return changed, revisions, err
}

// SaveOperatorRoundWithEvidence commits the accepted operator round and any
// staged catalogue evidence in one fenced transaction. A failed commit or
// stale lease leaves the prior episode, snapshots, and health together.
func (s *roundCommitStore) SaveOperatorRoundWithEvidence(ctx context.Context, snapshots []model.Snapshot, evidence *stagedCatalogueEvidence, publications ...store.DNEMPublication) (bool, []store.PublicationRevision, error) {
	return s.saveOperatorRoundStaged(ctx, snapshots, evidence, publications...)
}

// saveOperatorRoundStaged journals schedule history and clear-catalogue
// identities only. Success health and the emergency transition are deferred to
// the exact authority transaction so an authority rejection cannot publish a
// current schedule or a clear.
func (s *roundCommitStore) saveOperatorRoundStaged(ctx context.Context, snapshots []model.Snapshot, evidence *stagedCatalogueEvidence, publications ...store.DNEMPublication) (bool, []store.PublicationRevision, error) {
	changed := false
	var revisions []store.PublicationRevision
	err := store.WithTx(ctx, s.db, func(tx *sql.Tx) error {
		for _, publication := range publications {
			if err := store.ReplaceDNEMPublication(ctx, tx, publication); err != nil {
				return err
			}
		}
		var err error
		changed, err = (&snapshotSink{}).saveSnapshotsTx(ctx, tx, snapshots, &revisions)
		if err != nil {
			return err
		}
		if evidence != nil {
			return store.RecordCatalogueObservationsTx(ctx, tx, evidence.observations)
		}
		return nil
	})
	if err != nil {
		return false, nil, err
	}
	return changed, revisions, nil
}

func (s *roundCommitStore) saveOperatorRound(ctx context.Context, snapshots []model.Snapshot, health model.SourceHealth, evidence *stagedCatalogueEvidence, publications ...store.DNEMPublication) (bool, []store.PublicationRevision, store.EmergencyEpisode, error) {
	changed := false
	var revisions []store.PublicationRevision
	var episode store.EmergencyEpisode
	err := store.WithTx(ctx, s.db, func(tx *sql.Tx) error {
		for _, publication := range publications {
			if err := store.ReplaceDNEMPublication(ctx, tx, publication); err != nil {
				return err
			}
		}
		var err error
		changed, err = (&snapshotSink{}).saveSnapshotsTx(ctx, tx, snapshots, &revisions)
		if err != nil {
			return err
		}
		if evidence != nil {
			episode, err = store.RecordCatalogueEvidenceTx(ctx, tx, evidence.observations, evidence.evidence)
			if err != nil {
				return err
			}
			health.EmergencyState = string(episode.State)
		}
		return (&healthStore{}).saveSourceHealthTx(ctx, tx, health)
	})
	if err != nil {
		return false, nil, store.EmergencyEpisode{}, err
	}
	return changed, revisions, episode, nil
}

// optionalTime reads a nullable stored instant.
func optionalTime(value sql.NullString) time.Time {
	if value.Valid {
		return parseTime(value.String)
	}
	return time.Time{}
}

// optionalTimeValue renders a zero instant as SQL NULL so an unknown catalogue
// age is stored explicitly.
func optionalTimeValue(value time.Time) any {
	if value.IsZero() {
		return nil
	}
	return formatTime(value)
}

// observationKey is the operator-scoped identity of one first observation.
type observationKey struct {
	Source    model.SourceID
	Region    model.RegionID
	Operator  model.OperatorID
	Queue     model.QueueKey
	DateLabel string
}

type observation struct {
	Key             observationKey
	Digest          string
	FirstObservedAt time.Time
}

type observationStore struct{ db *sql.DB }

func (s *observationStore) Observation(ctx context.Context, key observationKey, digest string) (observation, bool, error) {
	var first string
	err := s.db.QueryRowContext(ctx, `
SELECT first_observed_at FROM snapshot_observations
WHERE source_id = ? AND region_id = ? AND operator_id = ? AND queue_key = ? AND date_label = ? AND digest = ?`,
		string(key.Source), string(key.Region), string(key.Operator), string(key.Queue), key.DateLabel, digest).Scan(&first)
	if errors.Is(err, sql.ErrNoRows) {
		return observation{}, false, nil
	}
	if err != nil {
		return observation{}, false, fmt.Errorf("app: load observation: %w", store.Translate(err))
	}
	return observation{Key: key, Digest: digest, FirstObservedAt: parseTime(first)}, true, nil
}

func (s *observationStore) SaveObservation(ctx context.Context, observation observation) error {
	return store.WithTx(ctx, s.db, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `
INSERT INTO snapshot_observations (source_id, region_id, operator_id, queue_key, date_label, digest, first_observed_at)
VALUES (?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(source_id, region_id, operator_id, queue_key, date_label, digest) DO NOTHING`,
			string(observation.Key.Source), string(observation.Key.Region), string(observation.Key.Operator),
			string(observation.Key.Queue), observation.Key.DateLabel, observation.Digest,
			formatTime(observation.FirstObservedAt)); err != nil {
			return fmt.Errorf("app: save observation: %w", store.Translate(err))
		}
		return nil
	})
}

// catalogueObservationRowStore reuses the source-scoped observation table for
// catalogue digests. The queue key carries the catalogue kind and the day label
// carries the selected role, so a catalogue row can never collide with a
// queue/day publication or another role's observation.
type catalogueObservationRowStore struct{ db *sql.DB }

func (s *catalogueObservationRowStore) CatalogueObservation(ctx context.Context, key catalogueObservationKey, digest string) (time.Time, bool, error) {
	var first string
	err := s.db.QueryRowContext(ctx, `
SELECT first_observed_at FROM snapshot_observations
WHERE source_id = ? AND region_id = ? AND operator_id = ? AND queue_key = ? AND date_label = ? AND digest = ?`,
		string(key.Source), string(key.Region), string(key.Operator), key.Kind, key.Role, digest).Scan(&first)
	if errors.Is(err, sql.ErrNoRows) {
		return time.Time{}, false, nil
	}
	if err != nil {
		return time.Time{}, false, fmt.Errorf("app: load catalogue observation: %w", store.Translate(err))
	}
	return parseTime(first), true, nil
}

func (s *catalogueObservationRowStore) SaveCatalogueObservation(ctx context.Context, key catalogueObservationKey, digest string, firstObservedAt time.Time) error {
	return store.WithTx(ctx, s.db, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `
INSERT INTO snapshot_observations (source_id, region_id, operator_id, queue_key, date_label, digest, first_observed_at)
VALUES (?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(source_id, region_id, operator_id, queue_key, date_label, digest) DO NOTHING`,
			string(key.Source), string(key.Region), string(key.Operator), key.Kind, key.Role, digest,
			formatTime(firstObservedAt)); err != nil {
			return fmt.Errorf("app: save catalogue observation: %w", store.Translate(err))
		}
		return nil
	})
}

// emergencyEvidenceRecorder adapts the store's transactional evidence
// transition to the poller's narrow interface.
type emergencyEvidenceRecorder struct{ db *sql.DB }

func (s *emergencyEvidenceRecorder) RecordCatalogueEvidence(ctx context.Context, observations []store.CatalogueObservation, evidence store.EmergencyEvidence) (store.EmergencyEpisode, error) {
	return store.RecordCatalogueEvidence(ctx, s.db, observations, evidence)
}

func (s *emergencyEvidenceRecorder) LoadEmergencyEpisode(ctx context.Context, source model.SourceID, region model.RegionID, operator model.OperatorID) (store.EmergencyEpisode, bool, error) {
	return store.LoadEmergencyEpisode(ctx, s.db, source, region, operator)
}

// --- snapshot reads ----------------------------------------------------------

// appSQLReader keeps related reads on the caller's connection or transaction.
type appSQLReader interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func (p *Pipeline) loadSnapshots(ctx context.Context, region model.RegionID, operator model.OperatorID, queue model.QueueKey) ([]model.Snapshot, error) {
	return p.loadSnapshotsScoped(ctx, p.db, nil, region, operator, queue)
}

// commandSQLReader returns the verified read-only command connection when
// configured, falling back to the writable handle only for existing tests
// that construct a pipeline without one.
func (p *Pipeline) commandSQLReader() appSQLReader {
	if p.commandReader != nil {
		return p.commandReader
	}
	return p.db
}

// loadSnapshotsCommand runs a schedule command read on a transaction started
// before the Svitlo gate, so the gate verifies authorization read-only inside
// the transaction and never writes a fence on the writable connection.
func (p *Pipeline) loadSnapshotsCommand(ctx context.Context, region model.RegionID, operator model.OperatorID, queue model.QueueKey) ([]model.Snapshot, error) {
	tx, owned, err := beginSnapshotRead(ctx, p.commandSQLReader())
	if err != nil {
		return nil, err
	}
	if !owned {
		return nil, fmt.Errorf("app: command snapshot read requires an owned transaction")
	}
	ctx = p.gateSvitloRead(ctx, tx)
	snapshots, err := p.loadSnapshotsTx(ctx, tx, nil, region, operator, queue)
	if err != nil {
		if rollbackErr := tx.Rollback(); rollbackErr != nil {
			return nil, errors.Join(err, fmt.Errorf("app: rollback command snapshot read: %w", store.Translate(rollbackErr)))
		}
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("app: commit command snapshot read: %w", store.Translate(err))
	}
	return snapshots, nil
}

func (p *Pipeline) loadSnapshotsReader(ctx context.Context, reader appSQLReader, region model.RegionID, operator model.OperatorID, queue model.QueueKey) ([]model.Snapshot, error) {
	return p.loadSnapshotsScoped(ctx, reader, nil, region, operator, queue)
}

// loadSnapshotsScoped runs the whole activation/parent/interval/freshness read
// on one receiver. A caller transaction is reused untouched; a *sql.DB or
// *sql.Conn owns one transaction for the read, so a concurrent commit cannot
// split the parent and interval views. barrier, when non-nil, runs after the
// parent rows are consumed and before intervals load; it exists for
// deterministic concurrency tests.
func (p *Pipeline) loadSnapshotsScoped(ctx context.Context, reader appSQLReader, barrier func(), region model.RegionID, operator model.OperatorID, queue model.QueueKey) ([]model.Snapshot, error) {
	ctx = p.gateSvitloRead(ctx, reader)
	tx, owned, err := beginSnapshotRead(ctx, reader)
	if err != nil {
		return nil, err
	}
	snapshots, err := p.loadSnapshotsTx(ctx, tx, barrier, region, operator, queue)
	if err != nil {
		if owned {
			if rollbackErr := tx.Rollback(); rollbackErr != nil {
				return nil, errors.Join(err, fmt.Errorf("app: rollback snapshot read: %w", store.Translate(rollbackErr)))
			}
		}
		return nil, err
	}
	if owned {
		if err := tx.Commit(); err != nil {
			return nil, fmt.Errorf("app: commit snapshot read: %w", store.Translate(err))
		}
	}
	return snapshots, nil
}

// beginSnapshotRead reuses a caller transaction or begins one on the receiver.
func beginSnapshotRead(ctx context.Context, reader appSQLReader) (*sql.Tx, bool, error) {
	if tx, ok := reader.(*sql.Tx); ok {
		return tx, false, nil
	}
	beginner, ok := reader.(interface {
		BeginTx(context.Context, *sql.TxOptions) (*sql.Tx, error)
	})
	if !ok {
		return nil, false, fmt.Errorf("app: snapshot reader %T cannot begin a transaction", reader)
	}
	tx, err := beginner.BeginTx(ctx, nil)
	if err != nil {
		return nil, false, fmt.Errorf("app: begin snapshot read: %w", store.Translate(err))
	}
	return tx, true, nil
}

func (p *Pipeline) loadSnapshotsTx(ctx context.Context, reader appSQLReader, barrier func(), region model.RegionID, operator model.OperatorID, queue model.QueueKey) ([]model.Snapshot, error) {
	snapshots, err := p.loadAuthoritySnapshots(ctx, reader, region, operator, queue)
	if err != nil {
		return nil, err
	}
	if barrier != nil {
		barrier()
	}
	snapshots, err = p.appendPreviousDaySnapshots(ctx, reader, snapshots)
	if err != nil {
		return nil, err
	}
	if err := p.applyCurrentFreshnessAuthority(ctx, reader, snapshots); err != nil {
		return nil, err
	}
	return snapshots, nil
}

// appendPreviousDaySnapshots adds each current scope's stored previous-day
// publication for the resolver's coverage/crossing gate. A daily observation
// carries today and tomorrow, never yesterday, so the durable previous-day
// row is read from the exact scope's own source through the same fail-closed
// previous-day contract the digest uses.
func (p *Pipeline) appendPreviousDaySnapshots(ctx context.Context, reader appSQLReader, snapshots []model.Snapshot) ([]model.Snapshot, error) {
	if len(snapshots) == 0 {
		return snapshots, nil
	}
	today := p.clock.Now().In(kyivLocation()).Format("2006-01-02")
	type scopeKey struct {
		source   model.SourceID
		region   model.RegionID
		operator model.OperatorID
		queue    model.QueueKey
	}
	type snapshotKey struct {
		scopeKey
		label string
	}
	existing := make(map[snapshotKey]bool, len(snapshots))
	for _, snapshot := range snapshots {
		existing[snapshotKey{scopeKey{snapshot.Source, snapshot.Region, snapshot.Operator, snapshot.Queue}, snapshot.DateLabel}] = true
	}
	seen := make(map[scopeKey]bool)
	for _, snapshot := range snapshots {
		if snapshot.DateLabel != today {
			continue
		}
		scope := scopeKey{snapshot.Source, snapshot.Region, snapshot.Operator, snapshot.Queue}
		if seen[scope] {
			continue
		}
		seen[scope] = true
		var previous *model.Snapshot
		var err error
		if snapshot.Source == "svitlo" {
			previous, err = p.loadSelectedSvitloPreviousDay(ctx, reader, snapshot)
		} else {
			previous, err = PreviousDayDigestSnapshot(ctx, reader, store.BatchScope{
				Source: snapshot.Source, Region: snapshot.Region,
				Operator: snapshot.Operator, Queue: snapshot.Queue, DateLabel: snapshot.DateLabel,
			}, snapshot)
		}
		if err != nil {
			return nil, err
		}
		if previous == nil {
			continue
		}
		key := snapshotKey{scope, previous.DateLabel}
		if existing[key] {
			continue
		}
		existing[key] = true
		snapshots = append(snapshots, *previous)
	}
	return snapshots, nil
}

func (p *Pipeline) loadIntervals(ctx context.Context, snapshotID string) ([]model.Interval, error) {
	return p.loadIntervalsReader(ctx, p.db, snapshotID)
}

func (p *Pipeline) loadIntervalsReader(ctx context.Context, reader appSQLReader, snapshotID string) ([]model.Interval, error) {
	rows, err := reader.QueryContext(ctx, `
SELECT interval_id, queue_key, date_label, start_utc, end_utc, certainty
FROM intervals WHERE snapshot_id = ? ORDER BY start_utc`, snapshotID)
	if err != nil {
		return nil, fmt.Errorf("app: list intervals: %w", store.Translate(err))
	}
	defer rows.Close()

	var intervals []model.Interval
	for rows.Next() {
		var (
			interval     model.Interval
			queue, label string
			start, end   string
			certainty    string
		)
		if err := rows.Scan(&interval.ID, &queue, &label, &start, &end, &certainty); err != nil {
			return nil, fmt.Errorf("app: scan interval: %w", err)
		}
		interval.Queue = model.QueueKey(queue)
		interval.DateLabel = label
		interval.Start = parseTime(start)
		interval.End = parseTime(end)
		interval.Certainty = model.Certainty(certainty)
		intervals = append(intervals, interval)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("app: read intervals: %w", err)
	}
	return intervals, nil
}

// snapshotScope identifies one operator's ingestion-health scope.
type snapshotScope struct {
	region   model.RegionID
	operator model.OperatorID
}

// freshnessObservation builds the diagnostic view of one recomputed verdict.
// The staleness decision itself is already made by ranok.Freshness; this only
// names the first exceeded reason and carries limits, ages, and timestamps that
// are known to be credible.
func (p *Pipeline) freshnessObservation(snapshot model.Snapshot, verdict ranok.Freshness, incompatible int) freshnessObservation {
	limits := p.thresholds
	if limits.FetchRecency <= 0 {
		limits.FetchRecency = ranok.DefaultFetchRecency
	}
	if limits.MaxPublicationAge <= 0 {
		limits.MaxPublicationAge = ranok.DefaultMaxPublicationAge
	}
	observation := freshnessObservation{
		Source:         snapshot.Source,
		Region:         snapshot.Region,
		Operator:       snapshot.Operator,
		Queue:          snapshot.Queue,
		DateLabel:      snapshot.DateLabel,
		Usable:         !snapshot.Stale,
		EvaluatedAt:    verdict.Now,
		LastSuccessAt:  verdict.LastSuccessAt,
		HasLastSuccess: verdict.HasLastSuccess && !verdict.LastSuccessAt.IsZero(),
		FetchRecency:   limits.FetchRecency,
		MaxAge:         limits.MaxPublicationAge,
	}
	if observation.Usable {
		return observation
	}
	observation.Reason = freshnessStaleReason(verdict, snapshot, incompatible, limits)
	age, basis := verdict.PublicationAge(snapshot)
	if basis != ranok.AgeBasisUnavailable {
		observation.Age = age
		observation.HasAge = true
	}
	return observation
}

// freshnessStaleReason names the first failed freshness input. An incompatible
// payload is reported ahead of the missing last success it produces, and a
// non-credible local timestamp is unavailable rather than merely old.
func freshnessStaleReason(verdict ranok.Freshness, snapshot model.Snapshot, incompatible int, limits ranok.Thresholds) string {
	if incompatible > 0 {
		return "incompatible"
	}
	if !verdict.HasLastSuccess || verdict.LastSuccessAt.IsZero() {
		return "no_success"
	}
	if verdict.Now.Before(verdict.LastSuccessAt) || verdict.Now.Sub(verdict.LastSuccessAt) > limits.FetchRecency {
		return "fetch_recency"
	}
	if _, basis := verdict.PublicationAge(snapshot); basis == ranok.AgeBasisUnavailable {
		return "unavailable_timestamp"
	}
	return "observation_age"
}

// --- alert sources -----------------------------------------------------------
type alertProfiles struct {
	db       *sql.DB
	pipeline *Pipeline
}

type profileAuthorityRef struct {
	source     model.SourceID
	epoch      int64
	generation int64
}

func (a *alertProfiles) ActiveProfiles(ctx context.Context) ([]alert.Profile, error) {
	if a.pipeline != nil {
		ctx = a.pipeline.gateSvitloRead(ctx, a.db)
	} else {
		ctx = withSvitloReadGate(ctx, false, 0)
	}
	authoritySources := make(map[[2]string]profileAuthorityRef)
	scopeRows, scopeErr := a.db.QueryContext(ctx, `SELECT DISTINCT region_id, operator_id FROM operator_policy ORDER BY region_id, operator_id`)
	if scopeErr != nil {
		return nil, fmt.Errorf("app: list authority profile scopes: %w", store.Translate(scopeErr))
	}
	type authorityScope struct{ region, operator string }
	var scopes []authorityScope
	for scopeRows.Next() {
		var scope authorityScope
		if scopeErr = scopeRows.Scan(&scope.region, &scope.operator); scopeErr != nil {
			scopeRows.Close()
			return nil, fmt.Errorf("app: scan authority profile scope: %w", scopeErr)
		}
		scopes = append(scopes, scope)
	}
	if scopeErr = scopeRows.Err(); scopeErr != nil {
		scopeRows.Close()
		return nil, fmt.Errorf("app: list authority profile scopes: %w", scopeErr)
	}
	if scopeErr = scopeRows.Close(); scopeErr != nil {
		return nil, scopeErr
	}
	for _, scope := range scopes {
		authority, authorityErr := readOperatorAuthorityAny(ctx, a.db, scope.region, scope.operator)
		if authorityErr != nil {
			return nil, authorityErr
		}
		if authority.Activation != nil && authority.Activation.Eligible {
			authoritySources[[2]string{scope.region, scope.operator}] = profileAuthorityRef{
				source:     model.SourceID(authority.Activation.SourceID),
				epoch:      authority.Activation.Epoch,
				generation: authority.Activation.Generation,
			}
		}
	}
	rows, err := a.db.QueryContext(ctx, `
SELECT p.id, p.user_id, u.chat_id, p.region_id, p.operator_id, p.queue_key,
 p.notifications_enabled, p.deletion_requested, p.lead_minutes,
 p.alert_prewarning, p.alert_start, p.alert_change, p.alert_cancel,
 p.alert_restoration, p.alert_tomorrow_publication, p.alert_tomorrow_revision,
 p.dnd_start, p.dnd_end, COALESCE(r.name, ''), p.profile_name
FROM profiles p JOIN users u ON u.id = p.user_id
LEFT JOIN regions r ON r.id = p.region_id
WHERE p.active = 1
ORDER BY p.id`)
	if err != nil {
		return nil, fmt.Errorf("app: list active profiles: %w", store.Translate(err))
	}
	defer rows.Close()

	var profiles []alert.Profile
	for rows.Next() {
		var (
			p                                                  alert.Profile
			id, region, regionLabel, operator, queue           string
			profileName                                        string
			userID, chatID                                     int64
			notificationsEnabled, deletionRequested            int
			lead                                               int
			prewarning, start, change, cancel                  int
			restoration, tomorrowPublication, tomorrowRevision int
			dndStart, dndEnd                                   sql.NullString
		)
		if err := rows.Scan(&id, &userID, &chatID, &region, &operator, &queue,
			&notificationsEnabled, &deletionRequested, &lead,
			&prewarning, &start, &change, &cancel,
			&restoration, &tomorrowPublication, &tomorrowRevision,
			&dndStart, &dndEnd, &regionLabel, &profileName); err != nil {
			return nil, fmt.Errorf("app: scan active profile: %w", err)
		}
		p = alert.Profile{
			ID:                   id,
			UserID:               identity.UserID(userID),
			ChatID:               identity.ChatID(chatID),
			Region:               model.RegionID(region),
			RegionLabel:          regionLabel,
			ProfileLabel:         profile.Name(profileName).DisplayLabel(),
			Operator:             model.OperatorID(operator),
			Queue:                model.QueueKey(queue),
			NotificationsEnabled: notificationsEnabled == 1,
			DeletionRequested:    deletionRequested == 1,
			Settings: alert.Settings{
				Lead:                time.Duration(lead) * time.Minute,
				PreWarning:          prewarning == 1,
				Start:               start == 1,
				Change:              change == 1,
				Cancellation:        cancel == 1,
				Restoration:         restoration == 1,
				TomorrowPublication: tomorrowPublication == 1,
				TomorrowRevision:    tomorrowRevision == 1,
			},
		}
		if ref, ok := authoritySources[[2]string{string(p.Region), string(p.Operator)}]; ok {
			p.Source = ref.source
			p.Epoch = ref.epoch
			p.Generation = ref.generation
		}
		if dndStart.Valid && dndEnd.Valid {
			window, err := profile.ParseQuietHours(dndStart.String, dndEnd.String)
			if err != nil {
				return nil, fmt.Errorf("app: stored quiet hours for profile %s: %w", id, err)
			}
			p.Settings.Quiet = &alert.QuietWindow{StartMinute: window.StartMinute, EndMinute: window.EndMinute}
		}
		if notificationsEnabled == 0 {
			p.Pause.Active = true
		}
		profiles = append(profiles, p)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("app: read active profiles: %w", err)
	}
	return profiles, nil
}

type alertSchedules struct{ pipeline *Pipeline }

func (a *alertSchedules) Snapshots(ctx context.Context, queue model.QueueKey) ([]model.Snapshot, error) {
	return a.pipeline.loadSnapshots(ctx, "", "", queue)
}

// ScopeHistory reads the durable journal stream and per-scope baseline for one
// profile scope. Snapshot replacement deletes older snapshot rows, so the
// journal is the stable previous-revision source the evaluator needs.
func (a *alertSchedules) ScopeHistory(ctx context.Context, profile alert.Profile, label string) (alert.ScopeHistory, bool, error) {
	var history alert.ScopeHistory
	var baselineCreated sql.NullString
	scope := store.BatchScope{
		ProfileID:  profile.ID,
		Source:     profile.Source,
		Region:     profile.Region,
		Operator:   profile.Operator,
		Queue:      profile.Queue,
		DateLabel:  label,
		Epoch:      profile.Epoch,
		Generation: profile.Generation,
	}
	err := a.pipeline.db.QueryRowContext(ctx, `
SELECT w.baseline_seq, w.baseline_at
FROM scope_watermarks w
WHERE w.profile_id=? AND w.source=? AND w.region=? AND w.operator=? AND w.queue=? AND w.date_label=?
 AND w.authority_epoch=? AND w.authority_generation=?`,
		profile.ID, string(profile.Source), string(profile.Region), string(profile.Operator), string(profile.Queue), label,
		profile.Epoch, profile.Generation).
		Scan(&history.BaselineSeq, &baselineCreated)
	if errors.Is(err, sql.ErrNoRows) {
		seq, _, created, ok, baseErr := store.ImplicitJournalBaseline(ctx, a.pipeline.db, scope)
		if baseErr != nil {
			return alert.ScopeHistory{}, false, fmt.Errorf("app: read implicit scope baseline: %w", store.Translate(baseErr))
		}
		if !ok {
			return alert.ScopeHistory{}, false, nil
		}
		history.BaselineSeq = seq
		history.BaselineAt = parseTime(created)
	} else if err != nil {
		return alert.ScopeHistory{}, false, fmt.Errorf("app: read scope watermark: %w", store.Translate(err))
	} else if baselineCreated.Valid {
		history.BaselineAt = parseTime(baselineCreated.String)
	}

	rows, err := a.pipeline.db.QueryContext(ctx, `
SELECT seq, state, (stale=1 OR unavailable_reason NOT IN ('','schedule_may_not_apply')), intervals_json, digest, created_at, published_at
FROM publication_journal
WHERE source=? AND region=? AND operator=? AND queue=? AND date_label=? AND seq>=?
ORDER BY seq`,
		string(profile.Source), string(profile.Region), string(profile.Operator), string(profile.Queue), label, history.BaselineSeq)
	if err != nil {
		return alert.ScopeHistory{}, false, fmt.Errorf("app: read scope journal: %w", store.Translate(err))
	}
	defer rows.Close()
	for rows.Next() {
		var revision alert.Revision
		var state, raw, observedAt string
		var publishedAt sql.NullString
		var stale int
		if err := rows.Scan(&revision.Seq, &state, &stale, &raw, &revision.Digest, &observedAt, &publishedAt); err != nil {
			return alert.ScopeHistory{}, false, fmt.Errorf("app: scan scope revision: %w", store.Translate(err))
		}
		revision.State = model.PublicationState(state)
		revision.Stale = stale != 0
		revision.ObservedAt = parseTime(observedAt)
		if publishedAt.Valid {
			revision.PublishedAt = parseTime(publishedAt.String)
			revision.HasPublishedAt = true
		}
		if revision.Intervals, err = store.DecodeJournalWindows(raw, scope); err != nil {
			return alert.ScopeHistory{}, false, err
		}
		history.Revisions = append(history.Revisions, revision)
	}
	if err := rows.Err(); err != nil {
		return alert.ScopeHistory{}, false, fmt.Errorf("app: read scope revisions: %w", store.Translate(err))
	}
	return history, true, nil
}

type bridgedPayload struct {
	alert.Payload
	RequiresFreshSchedule bool                        `json:"requires_fresh_schedule"`
	Quiet                 string                      `json:"quiet"`
	Presentation          *alert.PresentationEvidence `json:"presentation,omitempty"`
}

type alertIntents struct {
	db       *sql.DB
	clock    clock.Clock
	log      *slog.Logger
	pipeline *Pipeline
}

func (a *alertIntents) Pending(ctx context.Context, user identity.UserID) ([]alert.Intent, error) {
	rows, err := a.db.QueryContext(ctx, `
SELECT id, dedup_key, user_id, COALESCE(profile_id,''), kind, payload, payload_hash,
 state, not_before, expires_at, created_at, updated_at,
 COALESCE(source_id,''), source_epoch, COALESCE(semantic_subject,'')
FROM intents WHERE user_id = ? AND state = 'pending' ORDER BY created_at, id`, int64(user))
	if err != nil {
		return nil, fmt.Errorf("app: list pending intents: %w", store.Translate(err))
	}
	defer rows.Close()

	var intents []alert.Intent
	for rows.Next() {
		intent, err := scanAlertIntent(rows)
		if err != nil {
			return nil, err
		}
		intents = append(intents, intent)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("app: read pending intents: %w", err)
	}
	return intents, nil
}

// nonDeliveringIntentStates lists the terminal outcomes that prove the intent
// was never accepted by the transport. Such a row carries no delivery promise,
// so a later eligible intent may reuse its deduplication key. A key already
// rejected by the transport (failed/blocked) is reused only by a content
// revision; see storeAlertIntent.
const nonDeliveringIntentStates = "('cancelled','expired','failed','skipped','blocked')"

// reservingIntentStates lists the states that hold, or may hold, a delivery
// promise for a deduplication key. A key in one of these states is never
// reused, so an accepted or unresolved send can never be duplicated.
const reservingIntentStates = "('pending','processing','sending','held','sent','uncertain')"

func (a *alertIntents) Exists(ctx context.Context, dedupKey string) (bool, error) {
	var exists int
	err := a.db.QueryRowContext(ctx, `
SELECT COUNT(*) FROM intents WHERE dedup_key = ? AND state IN `+reservingIntentStates, dedupKey).Scan(&exists)
	if err != nil {
		return false, fmt.Errorf("app: check intent %s: %w", dedupKey, store.Translate(err))
	}
	return exists > 0, nil
}

// Reserved reports whether a committed accepted (sent) or uncertain decision
// already exists for one source-neutral semantic event, independent of its
// deduplication key. The evaluator uses it so a revision that re-keys a warning
// cannot replay an event whose earlier key was already accepted.
func (a *alertIntents) Reserved(ctx context.Context, profileID string, kind alert.Kind, subject string) (bool, error) {
	reservation, err := store.SemanticEventReservation(ctx, a.db, store.SemanticEventKey{
		ProfileID: profileID,
		Kind:      string(kind),
		Subject:   subject,
	})
	if err != nil {
		return false, fmt.Errorf("app: check semantic reservation: %w", err)
	}
	return reservation.Reserved, nil
}

// RekeyPrewarning rewrites one pending prewarning in place when a schedule
// revision changed its trigger provenance or rendered facts. The identity is
// unchanged, so the delivery row and attempt ledger are preserved. It never
// writes after a durable send start, never revives a terminal row, and when the
// revised semantic event already has an accepted or uncertain decision it
// cancels the stale pending row instead of letting the event be replayed.
func (a *alertIntents) RekeyPrewarning(ctx context.Context, previous, revised alert.Intent) (alert.RekeyOutcome, error) {
	if previous.DedupKey == "" || previous.DedupKey != revised.DedupKey || revised.Kind != alert.KindPrewarning {
		return alert.RekeyUnchanged, fmt.Errorf("app: rekey prewarning: mismatched identity")
	}
	if err := revised.Validate(); err != nil {
		return alert.RekeyUnchanged, fmt.Errorf("app: invalid revised prewarning %s: %w", revised.DedupKey, err)
	}
	var decoded alert.Payload
	if err := json.Unmarshal(revised.Payload, &decoded); err != nil {
		return alert.RekeyUnchanged, fmt.Errorf("app: decode revised prewarning payload: %w", err)
	}
	payload, err := json.Marshal(bridgedPayload{
		Payload:               decoded,
		RequiresFreshSchedule: revised.Kind.ScheduleDerived(),
		Quiet:                 string(delivery.QuietSuppress),
	})
	if err != nil {
		return alert.RekeyUnchanged, fmt.Errorf("app: encode revised prewarning payload: %w", err)
	}

	outcome := alert.RekeyUnchanged
	var changes []store.TerminalChange
	err = store.WithTx(ctx, a.db, func(tx *sql.Tx) error {
		var state string
		var started sql.NullString
		err := tx.QueryRowContext(ctx, `SELECT state, send_started_at FROM intents WHERE dedup_key = ?`, revised.DedupKey).
			Scan(&state, &started)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("app: read prewarning %s: %w", revised.DedupKey, store.Translate(err))
		}
		if state != string(alert.StatePending) || started.Valid {
			// The row is terminal or a send has durably started; nothing may
			// be rewritten here.
			return nil
		}
		var claims int
		if err := tx.QueryRowContext(ctx, `
SELECT COUNT(*) FROM deliveries d JOIN intents i ON i.id = d.intent_id
WHERE i.dedup_key = ? AND d.state = 'pending' AND i.state = 'pending' AND i.send_started_at IS NULL`,
			revised.DedupKey).Scan(&claims); err != nil {
			return fmt.Errorf("app: check prewarning delivery %s: %w", revised.DedupKey, store.Translate(err))
		}
		if claims != 1 {
			return nil
		}
		if revised.SemanticSubject != "" {
			reservation, err := store.SemanticEventReservationTx(ctx, tx, store.SemanticEventKey{
				ProfileID: revised.ProfileID,
				Kind:      string(revised.Kind),
				Subject:   revised.SemanticSubject,
			})
			if err != nil {
				return fmt.Errorf("app: check revised prewarning reservation: %w", err)
			}
			if reservation.Reserved {
				decided := a.clock.Now().UTC().Truncate(time.Second)
				now := formatTime(decided)
				change := store.TerminalChange{State: "cancelled", Reason: "superseded", DescriptionVersion: 1, At: decided}
				if err := tx.QueryRowContext(ctx, `
UPDATE deliveries SET state='cancelled', diagnostic_version=1, terminal_at=?,
 terminal_reason_code='superseded', terminal_description_version=1,
 retry_disposition='not_retryable_before_send', claimed_by=NULL, claimed_until=NULL, updated_at=?
WHERE state='pending' AND intent_id = (SELECT id FROM intents WHERE dedup_key = ?)
RETURNING id,intent_id`, now, now, revised.DedupKey).Scan(&change.DeliveryID, &change.IntentID); err != nil {
					return fmt.Errorf("app: cancel superseded prewarning delivery: %w", store.Translate(err))
				}
				changes = append(changes, change)
				if _, err := tx.ExecContext(ctx, `
UPDATE intents SET state = 'cancelled', updated_at = ? WHERE state = 'pending'
 AND send_started_at IS NULL AND dedup_key = ?`, now, revised.DedupKey); err != nil {
					return fmt.Errorf("app: cancel superseded prewarning: %w", store.Translate(err))
				}
				outcome = alert.RekeySuperseded
				return nil
			}
		}
		result, err := tx.ExecContext(ctx, `
UPDATE intents SET payload = ?, payload_hash = ?, not_before = ?, expires_at = ?,
 updated_at = ?, semantic_subject = ?
WHERE dedup_key = ? AND state = 'pending' AND send_started_at IS NULL`,
			string(payload), revised.PayloadHash, formatTime(revised.NotBefore),
			formatTime(revised.ExpiresAt), formatTime(revised.UpdatedAt),
			nullString(revised.SemanticSubject), revised.DedupKey)
		if err != nil {
			return fmt.Errorf("app: rekey prewarning %s: %w", revised.DedupKey, store.Translate(err))
		}
		affected, err := result.RowsAffected()
		if err != nil {
			return fmt.Errorf("app: count rekeyed prewarning %s: %w", revised.DedupKey, err)
		}
		if affected == 1 {
			outcome = alert.RekeyRefreshed
		}
		return nil
	})
	if err != nil {
		return alert.RekeyUnchanged, err
	}
	delivery.EmitCommittedDecisions(ctx, a.log, a.db, changes, "", 0, "", "")
	return outcome, nil
}

// Insert persists the alert intent and its delivery row in one transaction.
// The stored payload keeps the alert fields and adds the delivery flags the
// outbox decodes, so both consumers read the same row.
//
// The row records the insertion-time activation epoch and the source-neutral
// semantic subject. When another source already delivered the same subject
// (sent or uncertain) the duplicate is suppressed; when that other source's
// send has started but has no outcome yet, the candidate is persisted held and
// non-dispatchable until the blocking outcome resolves. The check, the intent,
// and its delivery row share the transaction, so no send can interleave.
//
// A key whose persisted row proves an undelivered terminal outcome is revived
// with the new content. A cancelled, expired, or skipped delivery never reached
// the transport, so a later eligible intent reuses the key. A failed or blocked
// delivery did reach the transport and was rejected; it is reused only by a
// content revision, so an identical event is never re-attempted. Unknown legacy
// provenance (empty hash) reserves the key. Revival keeps the attempt ledger so
// re-presenting a key can never restart the retry budget.
func (a *alertIntents) Insert(ctx context.Context, intent alert.Intent) (bool, error) {
	if a.pipeline != nil {
		ctx = a.pipeline.gateSvitloRead(ctx, a.db)
	} else {
		ctx = withSvitloReadGate(ctx, false, 0)
	}
	if err := intent.Validate(); err != nil {
		return false, fmt.Errorf("app: invalid intent %s: %w", intent.DedupKey, err)
	}
	var decoded alert.Payload
	if err := json.Unmarshal(intent.Payload, &decoded); err != nil {
		return false, fmt.Errorf("app: decode intent payload: %w", err)
	}
	evidence, err := presentationEvidence(ctx, a.db, intent)
	if err != nil {
		return false, err
	}
	payload, err := json.Marshal(bridgedPayload{
		Payload:               decoded,
		RequiresFreshSchedule: intent.Kind.ScheduleDerived(),
		Quiet:                 string(delivery.QuietSuppress),
		Presentation:          presentationPointer(evidence),
	})
	if err != nil {
		return false, fmt.Errorf("app: encode intent payload: %w", err)
	}

	facts, hasFacts, err := plannedIntentFacts(intent.PlannedFacts)
	if err != nil {
		return false, fmt.Errorf("app: intent %s: %w", intent.DedupKey, err)
	}
	var planned *store.PlannedFacts
	if hasFacts {
		planned = &facts
	}

	created := false
	err = store.WithTx(ctx, a.db, func(tx *sql.Tx) error {
		epoch, err := profileAuthorityEpoch(ctx, tx, intent.ProfileID, string(intent.Source))
		if err != nil {
			return err
		}
		state := intent.State
		blockingIntentID := ""
		if intent.SemanticSubject != "" && intent.Source != "" {
			crossBlocker, crossState, err := blockingCrossKindIntent(ctx, tx, intent)
			if err != nil {
				return err
			}
			switch crossState {
			case "sent", "uncertain", "pending", "processing", "held":
				// A combined warning and an independent start describe one
				// semantic interval and must not both be delivered. A pending,
				// held, processing, or committed counterpart suppresses this
				// candidate; a later evaluation recreates it if the blocker
				// proves unsent.
				return nil
			}
			blocker, blockerState, err := blockingSubjectIntent(ctx, tx, intent)
			if err != nil {
				return err
			}
			switch blockerState {
			case "sent", "uncertain":
				// Another source already delivered, or may have delivered,
				// this subject. The accepted record stays authoritative and
				// the duplicate is never sent.
				return nil
			case "sending":
				// The previous-source send is durably started but its outcome
				// is unresolved, so this candidate waits in a held state that
				// dispatch never claims.
				state = intentStateHeld
				blockingIntentID = blocker
			case "":
				if crossState == "sending" {
					// The counterpart's send is durably started; hold this
					// candidate until that outcome settles through outbox
					// recovery.
					state = intentStateHeld
					blockingIntentID = crossBlocker
				}
			}
		}
		created, err = storeAlertIntent(ctx, tx, a.clock.Now().UTC(), intent, payload, state, blockingIntentID, epoch, planned)
		return err
	})
	if err != nil {
		return false, err
	}
	return created, nil
}

// FreezeGroup freezes one ordered multipart tomorrow-publication group
// atomically (alert.GroupIntentStore). Every part is marshalled through the
// same bridgedPayload the single-part path uses — publication is
// schedule-derived, so RequiresFreshSchedule is true — and carries the
// publication's source-neutral SemanticSubject derived with
// alert.EventSubject, so the freeze decision is exactly the single-part
// cross-source decision. The store runs the legacy-key duplicate check, the
// decide hook, and the guard inside the one insertion transaction:
// a sent|uncertain subject promise from another source suppresses the whole
// set, a sending promise inserts every part held behind that blocker, and a
// complete committed group or a reserved legacy tompub| key is a duplicate.
// Nothing is ever partially inserted.
func (a *alertIntents) FreezeGroup(ctx context.Context, group string, parts []alert.Intent) (alert.FreezeOutcome, error) {
	if a.pipeline != nil {
		ctx = a.pipeline.gateSvitloRead(ctx, a.db)
	} else {
		ctx = withSvitloReadGate(ctx, false, 0)
	}
	if group == "" || len(parts) == 0 {
		return 0, fmt.Errorf("app: freeze publication group: empty group or set")
	}
	decoded := make([]alert.Payload, 0, len(parts))
	for _, part := range parts {
		if part.Kind != alert.KindTomorrowPublication {
			return 0, fmt.Errorf("app: publication group %s carries kind %s", group, part.Kind)
		}
		var payload alert.Payload
		if err := json.Unmarshal(part.Payload, &payload); err != nil {
			return 0, fmt.Errorf("app: decode publication part %s: %w", part.DedupKey, err)
		}
		if payload.SnapshotDigest == "" {
			// The freeze guard rejects a part without a digest: an unfrozen
			// provenance can never be revalidated at dispatch time.
			return 0, fmt.Errorf("app: publication part %s carries no snapshot digest", part.DedupKey)
		}
		decoded = append(decoded, payload)
	}
	subject, err := alert.EventSubject(alert.KindTomorrowPublication, decoded[0])
	if err != nil {
		return 0, fmt.Errorf("app: derive publication subject for %s: %w", group, err)
	}
	for index, payload := range decoded[1:] {
		other, err := alert.EventSubject(alert.KindTomorrowPublication, payload)
		if err != nil || other != subject {
			return 0, fmt.Errorf("app: publication group %s part %d does not match the group subject", group, index+1)
		}
	}
	profileID := decoded[0].ProfileID
	source := string(decoded[0].Source)
	var chatID, epoch int64
	if err := func() error {
		readTx, err := a.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
		if err != nil {
			return fmt.Errorf("app: begin publication authority read: %w", store.Translate(err))
		}
		defer func() { _ = readTx.Rollback() }()
		if err := readTx.QueryRowContext(ctx, `
SELECT u.chat_id FROM users u JOIN profiles p ON p.user_id=u.id WHERE p.id=? AND p.active=1`,
			profileID).Scan(&chatID); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return fmt.Errorf("app: freeze publication group: profile %s unavailable", profileID)
			}
			return fmt.Errorf("app: read publication profile %s: %w", profileID, store.Translate(err))
		}
		epoch, err = profileAuthorityEpoch(ctx, readTx, profileID, source)
		return err
	}(); err != nil {
		return 0, err
	}
	rows := make([]store.FrozenIntent, 0, len(parts))
	for index, part := range parts {
		if part.ProfileID != profileID || string(part.Source) != source {
			return 0, fmt.Errorf("app: publication group %s part %d does not match the group identity", group, index)
		}
		encoded, err := json.Marshal(bridgedPayload{
			Payload:               decoded[index],
			RequiresFreshSchedule: true,
			Quiet:                 string(delivery.QuietSuppress),
		})
		if err != nil {
			return 0, fmt.Errorf("app: encode publication part %s: %w", part.DedupKey, err)
		}
		hash := sha256.Sum256(encoded)
		planned, hasFacts, err := plannedIntentFacts(part.PlannedFacts)
		if err != nil {
			return 0, fmt.Errorf("app: publication part %s: %w", part.DedupKey, err)
		}
		row := store.FrozenIntent{
			IntentID:         rand.Text(),
			DeliveryID:       rand.Text(),
			UserID:           int64(part.UserID),
			ChatID:           chatID,
			SourceID:         source,
			SourceEpoch:      epoch,
			ProfileID:        part.ProfileID,
			Kind:             string(alert.KindTomorrowPublication),
			Payload:          string(encoded),
			PayloadHash:      hex.EncodeToString(hash[:]),
			NotBefore:        formatTime(part.NotBefore),
			ExpiresAt:        formatTime(part.ExpiresAt),
			CreatedAt:        formatTime(part.CreatedAt),
			SemanticSubject:  subject,
			ProvenanceOrigin: "payload",
		}
		if hasFacts {
			row.PlannedFacts = &planned
		}
		rows = append(rows, row)
	}
	frozenState := alert.State("pending")
	decide := func(ctx context.Context, tx *sql.Tx) (store.FrozenSetState, error) {
		blocker, blockerState, err := blockingSubjectIntent(ctx, tx, alert.Intent{
			DedupKey:        group,
			ProfileID:       profileID,
			Kind:            alert.KindTomorrowPublication,
			SemanticSubject: subject,
			Source:          decoded[0].Source,
		})
		if err != nil {
			return store.FrozenSetState{}, err
		}
		switch blockerState {
		case "sent", "uncertain":
			// Another source already delivered, or may have delivered, this
			// subject. Nothing is inserted and the run stays silent.
			return store.FrozenSetState{Suppress: true}, nil
		case "sending":
			// The previous-source send is durably started but unresolved: the
			// whole group waits in the non-dispatchable held state.
			frozenState = intentStateHeld
			return store.FrozenSetState{State: string(intentStateHeld), BlockingIntentID: blocker}, nil
		}
		return store.FrozenSetState{State: "pending"}, nil
	}
	guard := func(ctx context.Context, tx *sql.Tx) error {
		var count int
		err := tx.QueryRowContext(ctx, `
SELECT COUNT(*) FROM profiles p JOIN users u ON u.id=p.user_id
WHERE p.id=? AND p.user_id=? AND p.active=1 AND p.notifications_enabled=1
 AND p.deletion_requested=0 AND u.deletion_requested=0 AND u.blocked=0 AND u.chat_id=?
 AND p.region_id=? AND p.operator_id=? AND p.queue_key=?`,
			profileID, int64(parts[0].UserID), chatID,
			string(decoded[0].Region), string(decoded[0].Operator), string(decoded[0].Queue)).Scan(&count)
		if err == nil && count == 1 {
			currentEpoch, epochErr := profileAuthorityEpoch(ctx, tx, profileID, source)
			if epochErr != nil || currentEpoch != epoch {
				count = 0
			}
		}
		if err != nil {
			return fmt.Errorf("app: guard publication group %s: %w", group, store.Translate(err))
		}
		if count != 1 {
			return fmt.Errorf("app: publication profile %s no longer matches the frozen group", profileID)
		}
		return nil
	}
	var outcome alert.FreezeOutcome
	err = retryBoundaryTransaction(ctx, func() error {
		result, err := store.InsertFrozenIntentsDecided(ctx, a.db, group, rows, decide, guard)
		if err != nil {
			return err
		}
		switch {
		case result.Duplicate:
			outcome = alert.FreezeDuplicate
		case result.Suppressed:
			outcome = alert.FreezeSuppressed
		case frozenState == intentStateHeld:
			outcome = alert.FreezeHeld
		default:
			outcome = alert.FreezeInserted
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return outcome, nil
}

// plannedIntentFacts converts the evaluator's immutable plan view into the
// store's closed fact representation. A fully zero view means the producer
// supplied no facts (a legacy or non-diagnostic writer) and the row stays at
// diagnostic_version 0. A partial view, or a trigger/basis outside the closed
// sets, is a producer defect and fails closed rather than being inferred.
func plannedIntentFacts(f alert.PlannedFacts) (store.PlannedFacts, bool, error) {
	if f.PlannedAt.IsZero() && f.Trigger == "" && f.Basis == "" && f.TriggerAt.IsZero() &&
		f.EventStartAt.IsZero() && f.EventEndAt.IsZero() && f.Source == "" && f.Region == "" &&
		f.Operator == "" && f.Queue == "" && f.Date == "" && f.RevisionID == "" &&
		f.PartIndex == 0 && f.PartCount == 0 {
		return store.PlannedFacts{}, false, nil
	}
	facts := store.PlannedFacts{
		PlannedAt:    f.PlannedAt,
		Source:       f.Source,
		Region:       f.Region,
		Operator:     f.Operator,
		Queue:        f.Queue,
		Date:         f.Date,
		Trigger:      store.TriggerCode(f.Trigger),
		Basis:        store.TriggerBasis(f.Basis),
		TriggerAt:    f.TriggerAt,
		EventStartAt: f.EventStartAt,
		EventEndAt:   f.EventEndAt,
		RevisionID:   f.RevisionID,
		PartIndex:    f.PartIndex,
		PartCount:    f.PartCount,
	}
	if err := facts.Validate(); err != nil {
		return store.PlannedFacts{}, true, fmt.Errorf("app: planned intent facts: %w", err)
	}
	return facts, true, nil
}

// storeAlertIntent persists one alert intent and its pending delivery row in the
// caller's transaction. Planned facts, when supplied, are written in the same
// INSERT because migration 018 forbids updating version-one fact columns; a
// duplicate row is never overwritten, so a revived key keeps the facts of its
// first committed plan. It reports false when the key is still reserved by a
// state that holds or may hold a delivery promise.
func storeAlertIntent(ctx context.Context, tx *sql.Tx, now time.Time, intent alert.Intent, payload []byte, state alert.State, blockingIntentID string, epoch int64, facts *store.PlannedFacts) (bool, error) {
	version := 0
	var plannedAt, scheduleSource, scheduleRegion, scheduleOperator, scheduleQueue, scheduleDate any
	var triggerCode, triggerBasis, triggerAt, eventStartAt, eventEndAt, revisionID, partIndex, partCount any
	if facts != nil {
		version = 1
		plannedAt = formatTime(facts.PlannedAt)
		scheduleSource = nullString(facts.Source)
		scheduleRegion = nullString(facts.Region)
		scheduleOperator = nullString(facts.Operator)
		scheduleQueue = nullString(facts.Queue)
		scheduleDate = nullString(facts.Date)
		triggerCode = string(facts.Trigger)
		triggerBasis = string(facts.Basis)
		triggerAt = formatTime(facts.TriggerAt)
		eventStartAt = optionalTimeValue(facts.EventStartAt)
		eventEndAt = optionalTimeValue(facts.EventEndAt)
		revisionID = nullString(facts.RevisionID)
		if facts.PartIndex != 0 {
			partIndex = facts.PartIndex
		}
		if facts.PartCount != 0 {
			partCount = facts.PartCount
		}
	}
	result, err := tx.ExecContext(ctx, `
INSERT INTO intents (id, dedup_key, user_id, profile_id, kind, payload, payload_hash, state,
 not_before, expires_at, created_at, updated_at,
 source_id, source_epoch, semantic_subject, blocking_intent_id,
 diagnostic_version, planned_at, schedule_source, schedule_region, schedule_operator,
 schedule_queue, schedule_date, trigger_code, trigger_basis, trigger_at,
 event_start_at, event_end_at, revision_id, part_index, part_count)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(dedup_key) DO NOTHING`,
		intent.ID, intent.DedupKey, int64(intent.UserID), nullString(intent.ProfileID),
		string(intent.Kind), string(payload), intent.PayloadHash, string(state),
		formatTime(intent.NotBefore), formatTime(intent.ExpiresAt),
		formatTime(intent.CreatedAt), formatTime(intent.UpdatedAt),
		string(intent.Source), epoch, nullString(intent.SemanticSubject), nullString(blockingIntentID),
		version, plannedAt, scheduleSource, scheduleRegion, scheduleOperator,
		scheduleQueue, scheduleDate, triggerCode, triggerBasis, triggerAt,
		eventStartAt, eventEndAt, revisionID, partIndex, partCount)
	if err != nil {
		return false, fmt.Errorf("app: store intent %s: %w", intent.DedupKey, store.Translate(err))
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("app: count stored intent: %w", err)
	}
	if affected == 0 {
		// The key already exists. Revive it only when the persisted delivery
		// also proves the key holds no live or accepted send. Activation can
		// cancel a processing intent while its delivery is still claimed by a
		// running worker; resetting that delivery now would let the worker's
		// terminal write overwrite the revived claim and lose the new work.
		// The key stays reserved until the old attempt settles, and a later
		// candidate revives it then.
		//
		// A delivery that reached the transport and was rejected (failed or
		// blocked) stays reserved unless the candidate is a new content
		// revision. Re-presenting the same event after a permanent rejection
		// or a spent retry budget must not restart delivery, and an empty
		// legacy hash cannot prove a revision, so it reserves the key.
		revived, err := tx.ExecContext(ctx, `
UPDATE intents SET payload = ?, payload_hash = ?, state = ?, not_before = ?, expires_at = ?,
 created_at = ?, updated_at = ?, source_id = ?, source_epoch = ?, semantic_subject = ?,
 blocking_intent_id = ?, send_started_at = NULL
WHERE dedup_key = ? AND state IN `+nonDeliveringIntentStates+`
 AND EXISTS (SELECT 1 FROM deliveries d WHERE d.intent_id = intents.id
  AND (d.state IN ('pending','cancelled','skipped')
   OR (d.state IN ('failed','blocked')
    AND intents.payload_hash <> ''
    AND intents.payload_hash <> ?)))`,
			string(payload), intent.PayloadHash, string(state),
			formatTime(intent.NotBefore), formatTime(intent.ExpiresAt),
			formatTime(intent.CreatedAt), formatTime(intent.UpdatedAt),
			string(intent.Source), epoch, nullString(intent.SemanticSubject),
			nullString(blockingIntentID), intent.DedupKey, intent.PayloadHash)
		if err != nil {
			return false, fmt.Errorf("app: revive intent %s: %w", intent.DedupKey, store.Translate(err))
		}
		revivedRows, err := revived.RowsAffected()
		if err != nil {
			return false, fmt.Errorf("app: count revived intent %s: %w", intent.DedupKey, err)
		}
		if revivedRows == 0 {
			return false, nil
		}
		var chatID int64
		if err := tx.QueryRowContext(ctx, `SELECT chat_id FROM users WHERE id = ?`, int64(intent.UserID)).Scan(&chatID); err != nil {
			return false, fmt.Errorf("app: resolve chat for user %d: %w", intent.UserID, store.Translate(err))
		}
		reset, err := tx.ExecContext(ctx, `
UPDATE deliveries SET state='pending', user_id=?, chat_id=?, claimed_by=NULL, claimed_until=NULL,
 next_attempt_at=NULL, telegram_message_id=NULL, sent_at=NULL,
 terminal_at=NULL, terminal_reason_code=NULL, terminal_description_version=NULL,
 terminal_attempt=NULL, retry_disposition=NULL, created_at=?, updated_at=?
WHERE intent_id = (SELECT id FROM intents WHERE dedup_key = ?)
 AND state IN ('pending','cancelled','skipped','failed','blocked')`,
			int64(intent.UserID), chatID, formatTime(now), formatTime(now), intent.DedupKey)
		if err != nil {
			return false, fmt.Errorf("app: reset delivery for intent %s: %w", intent.DedupKey, store.Translate(err))
		}
		resetRows, err := reset.RowsAffected()
		if err != nil {
			return false, fmt.Errorf("app: count reset delivery for intent %s: %w", intent.DedupKey, err)
		}
		if resetRows != 1 {
			return false, fmt.Errorf("app: reset delivery for intent %s: matched %d rows", intent.DedupKey, resetRows)
		}
		// The revived delivery reuses the row identity and keeps its attempt
		// ledger. Attempt numbering continues from the persisted maximum, so
		// re-presenting a key can never restart the retry budget.
		return true, nil
	}
	var chatID int64
	if err := tx.QueryRowContext(ctx, `SELECT chat_id FROM users WHERE id = ?`, int64(intent.UserID)).Scan(&chatID); err != nil {
		return false, fmt.Errorf("app: resolve chat for user %d: %w", intent.UserID, store.Translate(err))
	}
	if _, err := tx.ExecContext(ctx, `
INSERT INTO deliveries (id, intent_id, user_id, chat_id, state, created_at, updated_at)
SELECT ?, i.id, ?, ?, 'pending', ?, ? FROM intents i WHERE i.dedup_key = ?`,
		rand.Text(), int64(intent.UserID), chatID, formatTime(now), formatTime(now), intent.DedupKey); err != nil {
		return false, fmt.Errorf("app: store delivery for intent %s: %w", intent.DedupKey, store.Translate(err))
	}
	return true, nil
}

// activationEpoch is retained as the narrow epoch seam for callers inside a
// transaction; it reads only the profile's exact confirmed authority.
func activationEpoch(ctx context.Context, reader appSQLReader, profileID, sourceID string) (int64, error) {
	return profileAuthorityEpoch(ctx, reader, profileID, sourceID)
}

// blockingSubjectIntent returns the authoritative intent of the same semantic
// subject and kind produced by a different source, if any.
func blockingSubjectIntent(ctx context.Context, tx *sql.Tx, intent alert.Intent) (id, state string, err error) {
	err = tx.QueryRowContext(ctx, `
SELECT id, state FROM intents
WHERE profile_id = ? AND kind = ? AND semantic_subject = ?
 AND state IN ('sent','uncertain','sending') AND source_id <> ?
ORDER BY CASE state WHEN 'sent' THEN 0 WHEN 'uncertain' THEN 1 ELSE 2 END,
 updated_at DESC, id DESC
LIMIT 1`,
		intent.ProfileID, string(intent.Kind), intent.SemanticSubject, string(intent.Source)).
		Scan(&id, &state)
	if errors.Is(err, sql.ErrNoRows) {
		return "", "", nil
	}
	if err != nil {
		return "", "", fmt.Errorf("app: check semantic subject for intent %s: %w", intent.DedupKey, store.Translate(err))
	}
	return id, state, nil
}

// blockingCrossKindIntent returns the authoritative counterpart for the two
// semantic interval events that must not both be delivered: a combined late
// warning and an independent start. It is scoped by profile, counterpart kind,
// and semantic subject across all sources, with accepted and in-progress
// promises taking precedence over a started send.
func blockingCrossKindIntent(ctx context.Context, tx *sql.Tx, intent alert.Intent) (id, state string, err error) {
	var counterpart alert.Kind
	switch intent.Kind {
	case alert.KindStart:
		counterpart = alert.KindLateWarning
	case alert.KindLateWarning:
		counterpart = alert.KindStart
	default:
		return "", "", nil
	}
	err = tx.QueryRowContext(ctx, `
SELECT id, state FROM intents
WHERE profile_id = ? AND kind = ? AND semantic_subject = ?
 AND state IN ('sent','uncertain','sending','processing','pending','held')
ORDER BY CASE state
 WHEN 'sent' THEN 0 WHEN 'uncertain' THEN 1 WHEN 'sending' THEN 2
 WHEN 'processing' THEN 3 WHEN 'pending' THEN 4 ELSE 5 END,
 updated_at DESC, id DESC
LIMIT 1`,
		intent.ProfileID, string(counterpart), intent.SemanticSubject).
		Scan(&id, &state)
	if errors.Is(err, sql.ErrNoRows) {
		return "", "", nil
	}
	if err != nil {
		return "", "", fmt.Errorf("app: check cross-kind semantic subject for intent %s: %w", intent.DedupKey, store.Translate(err))
	}
	return id, state, nil
}

func (a *alertIntents) Cancel(ctx context.Context, dedupKeys []string) error {
	if len(dedupKeys) == 0 {
		return nil
	}
	for start := 0; start < len(dedupKeys); start += 100 {
		end := min(start+100, len(dedupKeys))
		if err := a.cancelChunk(ctx, dedupKeys[start:end]); err != nil {
			return err
		}
	}
	return nil
}

func (a *alertIntents) cancelChunk(ctx context.Context, dedupKeys []string) error {
	placeholders := strings.TrimSuffix(strings.Repeat("?,", len(dedupKeys)), ",")
	args := make([]any, 0, len(dedupKeys)+1)
	args = append(args, formatTime(a.clock.Now().UTC()))
	for _, key := range dedupKeys {
		args = append(args, key)
	}
	var changes []store.TerminalChange
	err := store.WithTx(ctx, a.db, func(tx *sql.Tx) error {
		deliveryArgs := make([]any, 0, len(dedupKeys)+2)
		deliveryArgs = append(deliveryArgs, args[0], args[0])
		deliveryArgs = append(deliveryArgs, args[1:]...)
		rows, err := tx.QueryContext(ctx, `
UPDATE deliveries SET state='cancelled', diagnostic_version=1, terminal_at=?,
 terminal_reason_code='superseded', terminal_description_version=1,
 retry_disposition='not_retryable_before_send', claimed_by=NULL, claimed_until=NULL, updated_at=?
WHERE state='pending' AND intent_id IN (
 SELECT id FROM intents WHERE state='pending' AND send_started_at IS NULL AND dedup_key IN (`+placeholders+`))
RETURNING id,intent_id`, deliveryArgs...)
		if err != nil {
			return fmt.Errorf("app: cancel deliveries: %w", store.Translate(err))
		}
		for rows.Next() {
			change := store.TerminalChange{State: "cancelled", Reason: "superseded", DescriptionVersion: 1, At: a.clock.Now().UTC().Truncate(time.Second)}
			if err := rows.Scan(&change.DeliveryID, &change.IntentID); err != nil {
				rows.Close()
				return err
			}
			changes = append(changes, change)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return err
		}
		if err := rows.Close(); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
UPDATE intents SET state = 'cancelled', updated_at = ? WHERE state = 'pending'
 AND send_started_at IS NULL AND dedup_key IN (`+placeholders+`)`, args...); err != nil {
			return fmt.Errorf("app: cancel intents: %w", store.Translate(err))
		}
		return nil
	})
	if err != nil {
		return err
	}
	delivery.EmitCommittedDecisions(ctx, a.log, a.db, changes, "", 0, "", "")
	return nil
}

func scanAlertIntent(rows *sql.Rows) (alert.Intent, error) {
	var (
		intent                          alert.Intent
		userID, sourceEpoch             int64
		profileID, kind, payload, state string
		notBefore, expiresAt            string
		createdAt, updatedAt            string
		source, semanticSubject         string
	)
	if err := rows.Scan(&intent.ID, &intent.DedupKey, &userID, &profileID, &kind, &payload,
		&intent.PayloadHash, &state, &notBefore, &expiresAt, &createdAt, &updatedAt,
		&source, &sourceEpoch, &semanticSubject); err != nil {
		return alert.Intent{}, fmt.Errorf("app: scan intent: %w", err)
	}
	intent.UserID = identity.UserID(userID)
	intent.ProfileID = profileID
	intent.Kind = alert.Kind(kind)
	intent.Payload = []byte(payload)
	intent.State = alert.State(state)
	intent.NotBefore = parseTime(notBefore)
	intent.ExpiresAt = parseTime(expiresAt)
	intent.CreatedAt = parseTime(createdAt)
	intent.UpdatedAt = parseTime(updatedAt)
	intent.Source = model.SourceID(source)
	intent.SourceEpoch = sourceEpoch
	intent.SemanticSubject = semanticSubject
	if err := validateStoredPresentation([]byte(payload)); err != nil {
		return alert.Intent{}, fmt.Errorf("app: stored intent %s: %w", intent.DedupKey, err)
	}
	return intent, nil
}

type alertState struct {
	db    *sql.DB
	clock clock.Clock
}

func (a *alertState) LastEvaluation(ctx context.Context) (time.Time, bool, error) {
	var value string
	err := a.db.QueryRowContext(ctx, `SELECT value FROM settings WHERE key = ?`, alertEvaluationKey).Scan(&value)
	if errors.Is(err, sql.ErrNoRows) {
		return time.Time{}, false, nil
	}
	if err != nil {
		return time.Time{}, false, fmt.Errorf("app: load last evaluation: %w", store.Translate(err))
	}
	return parseTime(value), true, nil
}

func (a *alertState) RecordEvaluation(ctx context.Context, at time.Time) error {
	_, err := a.db.ExecContext(ctx, `
INSERT INTO settings (key, value, updated_at) VALUES (?, ?, ?)
ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at`,
		alertEvaluationKey, formatTime(at), formatTime(a.clock.Now().UTC()))
	if err != nil {
		return fmt.Errorf("app: record evaluation: %w", store.Translate(err))
	}
	return nil
}

// --- delivery adapters -------------------------------------------------------

type telegramSender struct{ api *telegram.API }

func (s *telegramSender) Send(ctx context.Context, req delivery.SendRequest) (delivery.SendResult, error) {
	text := req.Text
	if req.Kind != "" {
		text = alert.StripLegacyAttribution(alert.Kind(req.Kind), text)
	}
	if err := s.api.SendMessage(ctx, req.ChatID, text); err != nil {
		if errors.Is(err, telegram.ErrMessageTooLong) {
			return delivery.SendResult{}, delivery.Permanent(err)
		}
		var apiErr *telegram.APIError
		if errors.As(err, &apiErr) {
			return delivery.SendResult{}, delivery.FromStatus(apiErr.Code, apiErr.Description, apiErr.RetryAfter, err)
		}
		return delivery.SendResult{}, delivery.ClassifyTransport(err)
	}
	return delivery.SendResult{}, nil
}

type deliveryRecipients struct {
	db    *sql.DB
	clock clock.Clock
}

// Recipient resolves delivery-time state for one intent. A profile-scoped
// intent is gated only by its owning profile, so a sibling profile's silence,
// quiet window, bypass, or deletion can never decide it. Member-level
// announcements pass an empty profileID and aggregate every active profile.
func (r *deliveryRecipients) Recipient(ctx context.Context, userID identity.UserID, profileID string) (delivery.Recipient, error) {
	return r.recipientReader(ctx, r.db, userID, profileID)
}

// RecipientTx reads the same delivery-time state through the caller's
// send-start transaction, so the final guard sees its own uncommitted pause,
// deletion, and profile changes.
func (r *deliveryRecipients) RecipientTx(ctx context.Context, tx *sql.Tx, userID identity.UserID, profileID string) (delivery.Recipient, error) {
	if tx == nil {
		return delivery.Recipient{}, fmt.Errorf("app: recipient transaction missing")
	}
	return r.recipientReader(ctx, tx, userID, profileID)
}

func (r *deliveryRecipients) recipientReader(ctx context.Context, reader appSQLReader, userID identity.UserID, profileID string) (delivery.Recipient, error) {
	var (
		chatID            int64
		blocked, deletion int
	)
	err := reader.QueryRowContext(ctx, `SELECT chat_id, blocked, deletion_requested FROM users WHERE id = ?`, int64(userID)).
		Scan(&chatID, &blocked, &deletion)
	if errors.Is(err, sql.ErrNoRows) {
		return delivery.Recipient{UserID: userID, Found: false}, nil
	}
	if err != nil {
		return delivery.Recipient{}, fmt.Errorf("app: read recipient %d: %w", userID, store.Translate(err))
	}
	recipient := delivery.Recipient{
		UserID:               userID,
		ChatID:               identity.ChatID(chatID),
		Found:                true,
		Blocked:              blocked == 1,
		DeletionRequested:    deletion == 1,
		NotificationsEnabled: true,
	}
	if profileID != "" {
		return r.profileRecipientReader(ctx, reader, recipient, profileID)
	}
	return r.announcementRecipientReader(ctx, reader, recipient)
}

// profileRecipient reads the gate state of the profile that owns the intent.
// An inactive, deleted, or foreign profile is reported as not found so the
// intent is cancelled instead of being gated by another profile's state.
func (r *deliveryRecipients) profileRecipientReader(ctx context.Context, reader appSQLReader, recipient delivery.Recipient, profileID string) (delivery.Recipient, error) {
	var (
		notifications, profileDeletion, emergency int
		dndStart, dndEnd                          sql.NullString
	)
	err := reader.QueryRowContext(ctx, `
SELECT notifications_enabled, deletion_requested, dnd_start, dnd_end, emergency_bypass
FROM profiles WHERE id = ? AND user_id = ? AND active = 1`, profileID, int64(recipient.UserID)).
		Scan(&notifications, &profileDeletion, &dndStart, &dndEnd, &emergency)
	if errors.Is(err, sql.ErrNoRows) {
		recipient.Found = false
		return recipient, nil
	}
	if err != nil {
		return delivery.Recipient{}, fmt.Errorf("app: read recipient profile %s: %w", profileID, store.Translate(err))
	}
	recipient.NotificationsEnabled = notifications == 1
	recipient.DeletionRequested = recipient.DeletionRequested || profileDeletion == 1
	recipient.EmergencyBypass = emergency == 1
	if err := setQuietHours(&recipient, dndStart, dndEnd); err != nil {
		return delivery.Recipient{}, fmt.Errorf("app: stored quiet hours for profile %s: %w", profileID, err)
	}
	return recipient, nil
}

// announcementRecipient aggregates the member for one member-level
// announcement: silence suppresses only when every active profile is
// silenced, deletion comes from the user and any active profile, and the
// shared quiet window and emergency bypass are read from an active profile in
// the fixed Home, Work, Family order. A member without active profiles keeps
// the historical default of an enabled normal announcement and no bypass.
func (r *deliveryRecipients) announcementRecipientReader(ctx context.Context, reader appSQLReader, recipient delivery.Recipient) (delivery.Recipient, error) {
	rows, err := reader.QueryContext(ctx, `
SELECT notifications_enabled, deletion_requested, dnd_start, dnd_end, emergency_bypass
FROM profiles WHERE user_id = ? AND active = 1
ORDER BY CASE profile_name WHEN 'home' THEN 1 WHEN 'work' THEN 2 ELSE 3 END`, int64(recipient.UserID))
	if err != nil {
		return delivery.Recipient{}, fmt.Errorf("app: read recipient profiles %d: %w", recipient.UserID, store.Translate(err))
	}
	defer rows.Close()

	anyProfile, anyUnsilenced := false, false
	for rows.Next() {
		var (
			notifications, profileDeletion, emergency int
			dndStart, dndEnd                          sql.NullString
		)
		if err := rows.Scan(&notifications, &profileDeletion, &dndStart, &dndEnd, &emergency); err != nil {
			return delivery.Recipient{}, fmt.Errorf("app: scan recipient profile %d: %w", recipient.UserID, store.Translate(err))
		}
		if !anyProfile {
			recipient.EmergencyBypass = emergency == 1
			if err := setQuietHours(&recipient, dndStart, dndEnd); err != nil {
				return delivery.Recipient{}, fmt.Errorf("app: stored quiet hours for user %d: %w", recipient.UserID, err)
			}
		}
		anyProfile = true
		if notifications == 1 {
			anyUnsilenced = true
		}
		recipient.DeletionRequested = recipient.DeletionRequested || profileDeletion == 1
	}
	if err := rows.Err(); err != nil {
		return delivery.Recipient{}, fmt.Errorf("app: read recipient profiles %d: %w", recipient.UserID, store.Translate(err))
	}
	recipient.NotificationsEnabled = !anyProfile || anyUnsilenced
	return recipient, nil
}

// setQuietHours copies a stored window onto the recipient snapshot.
func setQuietHours(recipient *delivery.Recipient, dndStart, dndEnd sql.NullString) error {
	if !dndStart.Valid || !dndEnd.Valid {
		return nil
	}
	window, err := profile.ParseQuietHours(dndStart.String, dndEnd.String)
	if err != nil {
		return err
	}
	recipient.QuietHours = &delivery.QuietWindow{StartMinute: window.StartMinute, EndMinute: window.EndMinute}
	return nil
}

func (r *deliveryRecipients) MarkBlocked(ctx context.Context, userID identity.UserID) error {
	_, err := r.db.ExecContext(ctx, `UPDATE users SET blocked = 1, updated_at = ? WHERE id = ?`,
		formatTime(r.clock.Now().UTC()), int64(userID))
	if err != nil {
		return fmt.Errorf("app: mark user %d blocked: %w", userID, store.Translate(err))
	}
	return nil
}

type scheduleValidity struct {
	pipeline *Pipeline
	profiles *profile.Service
}

// scheduleAlertApplicable reports whether a snapshot's published schedule may
// back an automatic schedule-derived alert. A recognized operator
// applicability warning suppresses every normal alert, while command replies
// keep rendering the same schedule as a qualified warning.
func scheduleAlertApplicable(snapshot model.Snapshot) bool {
	return snapshot.UnavailableReason != "schedule_may_not_apply"
}

// deliverySnapshotApplicable fails closed when the current publication carries
// the operator's recognized schedule applicability warning.
func deliverySnapshotApplicable(snapshots []model.Snapshot, currentID string) bool {
	if currentID == "" {
		return false
	}
	for _, snapshot := range snapshots {
		if snapshot.ID == currentID {
			return scheduleAlertApplicable(snapshot)
		}
	}
	return false
}

func (s *scheduleValidity) ScheduleUsable(ctx context.Context, profileID string) (bool, error) {
	validation, err := s.ValidateSchedule(ctx, nil, profileID, "", s.pipeline.clock.Now())
	if err != nil {
		return false, err
	}
	decision, err := validation.Decision()
	if err != nil {
		return false, err
	}
	// This legacy interface has no intent identity, so only a trusted
	// decision can authorize it; qualified decisions need the intent allowlist.
	return validation.Usable && decision.Mode == status.ModeTrusted, nil
}

// ValidateSchedule reads all exact profile, activation, emergency, and
// publication evidence through the caller's transaction. The outbox calls it
// inside the send-start transaction, so it must not perform network work.
func (s *scheduleValidity) ValidateSchedule(ctx context.Context, tx *sql.Tx, profileID, sourceID string, now time.Time) (delivery.ScheduleValidation, error) {
	return s.ValidateScheduleDate(ctx, tx, profileID, sourceID, "", now)
}

// ValidateScheduleDate applies the shared status policy decision to one exact
// intent date through the caller's transaction. An empty dateLabel selects
// today. It returns the structured business decision as values; evaluation
// failures remain errors and are never translated into unavailable or
// qualified output.
func (s *scheduleValidity) ValidateScheduleDate(ctx context.Context, tx *sql.Tx, profileID, sourceID, dateLabel string, now time.Time) (delivery.ScheduleValidation, error) {
	validation := delivery.ScheduleValidation{ProfileID: profileID, SourceID: sourceID}
	reader := appSQLReader(s.pipeline.db)
	if tx != nil {
		reader = tx
	}
	ctx = s.pipeline.gateSvitloRead(ctx, reader)
	var region, operator, queue string
	err := reader.QueryRowContext(ctx, `
SELECT region_id, operator_id, queue_key FROM profiles WHERE id = ? AND active = 1`, profileID).
		Scan(&region, &operator, &queue)
	if errors.Is(err, sql.ErrNoRows) {
		validation.Reason = "unusable_schedule"
		return validation, nil
	}
	if err != nil {
		return validation, fmt.Errorf("app: load profile scope %s: %w", profileID, store.Translate(err))
	}
	validation.RegionID, validation.OperatorID, validation.QueueKey = region, operator, queue
	if sourceID == "svitlo" {
		return s.validateSvitloScheduleDate(ctx, reader, validation, region, operator, queue, dateLabel, now)
	}
	authority, err := readProfileAuthority(ctx, reader, profileID)
	if err != nil {
		validation.Reason = "incompatible_source"
		return validation, nil
	}
	if sourceID == "" {
		sourceID = string(authority.Source)
		validation.SourceID = sourceID
	}
	if authority.Source != model.SourceID(sourceID) || authority.Region != model.RegionID(region) ||
		authority.Operator != model.OperatorID(operator) {
		validation.Reason = "incompatible_source"
		return validation, nil
	}
	emergency := status.EmergencyNotApplicable
	if region == string(alert.MykolaivRegion) {
		evidence, err := newEmergencyEvidenceSource(s.pipeline.db, s.pipeline.clock, s.pipeline.thresholds.FetchRecency).
			forScopeReader(ctx, reader, model.RegionID(region))
		if err != nil {
			return validation, err
		}
		emergency = emergencyTrustState(model.RegionID(region), evidence)
	}
	snapshots, err := s.pipeline.loadSnapshotsReader(ctx, reader, model.RegionID(region), model.OperatorID(operator), model.QueueKey(queue))
	if err != nil {
		return validation, err
	}
	resolver, err := status.New(s.pipeline.clock)
	if err != nil {
		return validation, fmt.Errorf("app: build status resolver: %w", err)
	}
	if dateLabel == "" {
		dateLabel = resolver.TodayLabel()
	}
	day := resolver.Day(snapshots, model.QueueKey(queue), dateLabel)
	decision := status.DayDecision(day, emergency)
	validation.PolicyMode, validation.PolicyReason = decision.Mode, decision.Reason
	if validation.PolicyReason == "" {
		validation.PolicyReason = status.QualificationNone
	}
	if decision.Mode == status.ModeQualified {
		validation.QualificationFrame = presentation.QualificationFrameID
	}
	view := resolver.Now(snapshots, model.QueueKey(queue))
	validation.FetchedAt = view.Snapshot.Provenance.FetchedAt
	validation.StatusIcon = deliveryScheduleStatusIconForDecision(view, decision)
	switch decision.Mode {
	case status.ModeEmergency:
		validation.Reason = delivery.ScheduleFailureEmergency
		return validation, nil
	case status.ModeUnavailable, status.ModeHistorical:
		validation.Reason = "unusable_schedule"
		if day.UnavailableReason == "schedule_may_not_apply" {
			validation.Reason = "unknown_applicability"
		}
		return validation, nil
	}
	if day.Stale || (day.State != model.StateScheduled && day.State != model.StateNoScheduledOutages) {
		validation.Reason = "unusable_schedule"
		return validation, nil
	}
	if validation.FetchedAt.IsZero() {
		validation.Reason = "missing_fetch"
		return validation, nil
	}
	if validation.FetchedAt.After(now) {
		validation.Reason = "future_fetch"
		return validation, nil
	}
	if now.Sub(validation.FetchedAt) >= 5*time.Minute {
		validation.Reason = "stale_fetch"
		return validation, nil
	}
	validation.Usable = true
	return validation, nil
}

// ValidateApproaching proves inside the caller's send-start transaction that
// the approaching warning still names the authoritative fresh definite
// interval in the same profile/source/date/scope and bounds.
func (s *scheduleValidity) ValidateApproaching(ctx context.Context, tx *sql.Tx, profileID, sourceID string, payload delivery.ApproachingScheduleRequest, now time.Time) (bool, error) {
	validation, err := s.ValidateScheduleDate(ctx, tx, profileID, sourceID, payload.DateLabel, now)
	if err != nil {
		return false, err
	}
	if failure := validation.FailureFor(profileID, sourceID, now); failure != delivery.ScheduleFailureNone {
		return false, nil
	}
	if payload.Region == "" || payload.Region != validation.RegionID ||
		payload.Operator == "" || payload.Operator != validation.OperatorID ||
		payload.Queue == "" || payload.Queue != validation.QueueKey ||
		payload.DateLabel == "" || payload.Primary == nil ||
		payload.Primary.Start.IsZero() || payload.Primary.End.IsZero() ||
		payload.Primary.Certainty != model.CertaintyDefinite {
		return false, nil
	}
	reader := appSQLReader(s.pipeline.db)
	if tx != nil {
		reader = tx
	}
	snapshots, err := s.pipeline.loadSnapshotsReader(ctx, reader,
		model.RegionID(validation.RegionID), model.OperatorID(validation.OperatorID), model.QueueKey(validation.QueueKey))
	if err != nil {
		return false, err
	}
	resolver, err := status.New(s.pipeline.clock)
	if err != nil {
		return false, fmt.Errorf("app: build status resolver: %w", err)
	}
	day := resolver.Day(snapshots, model.QueueKey(validation.QueueKey), payload.DateLabel)
	if day.Stale || day.State != model.StateScheduled {
		return false, nil
	}
	var selected model.Snapshot
	found := false
	for _, candidate := range snapshots {
		if candidate.Ref() == day.Snapshot {
			selected = candidate
			found = true
			break
		}
	}
	if !found || (selected.UnavailableReason != "" &&
		!(validation.PolicyMode == status.ModeQualified && selected.UnavailableReason == "schedule_may_not_apply")) {
		return false, nil
	}
	fetched := selected.Provenance.FetchedAt
	if fetched.IsZero() || fetched.After(now) || now.Sub(fetched) >= 5*time.Minute {
		return false, nil
	}
	for _, iv := range selected.Intervals {
		if iv.DateLabel == payload.DateLabel && iv.Start.Equal(payload.Primary.Start) &&
			iv.End.Equal(payload.Primary.End) && iv.Certainty == model.CertaintyDefinite {
			return true, nil
		}
	}
	return false, nil
}

// RefreshSchedule refreshes only the exact source that is currently selected
// for the profile's region. The refresh service owns the lease and fencing.
func (s *scheduleValidity) RefreshSchedule(ctx context.Context, profileID, sourceID string) error {
	var region, operator, queue string
	err := s.pipeline.db.QueryRowContext(ctx, `
SELECT region_id, operator_id, queue_key FROM profiles WHERE id = ? AND active = 1`, profileID).
		Scan(&region, &operator, &queue)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("app: refresh schedule profile %s: profile unavailable", profileID)
	}
	if err != nil {
		return fmt.Errorf("app: load profile scope %s: %w", profileID, store.Translate(err))
	}
	if sourceID == "svitlo" {
		return s.pipeline.refreshSvitloForDelivery(ctx, profileID, region, operator, queue)
	}
	ctx = s.pipeline.gateSvitloRead(ctx, s.pipeline.db)
	authority, err := readProfileAuthority(ctx, s.pipeline.db, profileID)
	if err != nil {
		return fmt.Errorf("app: refresh schedule profile %s: no confirmed authority", profileID)
	}
	if authority.Source != model.SourceID(sourceID) {
		return fmt.Errorf("app: refresh schedule profile %s: source %s is no longer selected", profileID, sourceID)
	}
	return s.pipeline.Refresh(ctx, RefreshScope{
		Region:   model.RegionID(region),
		Operator: model.OperatorID(operator),
		Queue:    model.QueueKey(queue),
	})
}

// validateSvitloScheduleDate revalidates reserved fallback authority, grant
// generation, exact scope, higher-source recovery, explicit coverage and
// strict send-time freshness through the caller's transaction.
func (s *scheduleValidity) validateSvitloScheduleDate(ctx context.Context, reader appSQLReader, validation delivery.ScheduleValidation, region, operator, queue, dateLabel string, now time.Time) (delivery.ScheduleValidation, error) {
	if s.pipeline.svitlo == nil {
		validation.Reason = delivery.ScheduleFailureSourceEpochChanged
		return validation, nil
	}
	if _, isTx := reader.(*sql.Tx); !isTx {
		state, err := s.pipeline.svitlo.Enforce(ctx)
		if err != nil {
			return validation, err
		}
		if !state.Active {
			validation.Reason = delivery.ScheduleFailureSourceEpochChanged
			return validation, nil
		}
	}
	snapshot, present, providerErr := s.pipeline.svitlo.provider.Current()
	if providerErr != nil || !present {
		validation.Reason = delivery.ScheduleFailureSourceEpochChanged
		return validation, nil
	}
	var generation int64
	var grantState, manifestDigest, grantID, notBeforeText, expiresText string
	err := reader.QueryRowContext(ctx, `SELECT h.generation,g.state,g.manifest_digest,g.grant_id,g.not_before,g.expires_at
FROM svitlo_authorization_head h JOIN svitlo_authorization_generations g ON g.generation=h.generation WHERE h.id=1`).
		Scan(&generation, &grantState, &manifestDigest, &grantID, &notBeforeText, &expiresText)
	if errors.Is(err, sql.ErrNoRows) {
		validation.Reason = delivery.ScheduleFailureSourceEpochChanged
		return validation, nil
	}
	if err != nil {
		return validation, fmt.Errorf("%w: app: read svitlo authorization: %v", delivery.ErrScheduleStorage, store.Translate(err))
	}
	notBefore, nbErr := parseSvitloValidationTime(notBeforeText)
	expiresAt, expErr := parseSvitloValidationTime(expiresText)
	if nbErr != nil || expErr != nil {
		return validation, fmt.Errorf("%w: app: svitlo authorization timestamps", delivery.ErrScheduleStorage)
	}
	if grantState != store.SvitloStateActive || manifestDigest != snapshot.Digest ||
		now.Before(notBefore) || !now.Before(expiresAt) {
		validation.Reason = delivery.ScheduleFailureSourceEpochChanged
		return validation, nil
	}
	var liveSelected int
	if err := reader.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM current_operator_observation WHERE region_id=? AND operator_id=?)`, region, operator).Scan(&liveSelected); err != nil {
		return validation, fmt.Errorf("%w: app: read svitlo live selection: %v", delivery.ErrScheduleStorage, store.Translate(err))
	}
	if liveSelected == 1 {
		validation.Reason = "activation_changed"
		return validation, nil
	}
	var actGrant, actPolicy, actOperator, actEpoch, policyRev, operatorGeneration int64
	var actEndpoint, actObservation, scopeEndpoint, profileDigest string
	err = reader.QueryRowContext(ctx, `SELECT a.grant_generation,a.policy_revision,a.operator_generation,a.epoch,
 a.endpoint_id,a.observation_id,COALESCE(v.revision,0),COALESCE(p.generation,0),
 COALESCE(sc.endpoint_id,''),COALESCE(sc.profile_digest,'')
FROM svitlo_activation a
LEFT JOIN regional_policy_revision v ON v.region_id=a.region_id
LEFT JOIN operator_policy p ON p.region_id=a.region_id AND p.operator_id=a.operator_id
LEFT JOIN svitlo_route_scopes sc ON sc.generation=a.grant_generation AND sc.region_id=a.region_id AND sc.operator_id=a.operator_id AND sc.endpoint_id=a.endpoint_id
WHERE a.region_id=? AND a.operator_id=?`, region, operator).
		Scan(&actGrant, &actPolicy, &actOperator, &actEpoch, &actEndpoint, &actObservation, &policyRev, &operatorGeneration, &scopeEndpoint, &profileDigest)
	if errors.Is(err, sql.ErrNoRows) {
		validation.Reason = delivery.ScheduleFailureSourceEpochChanged
		return validation, nil
	}
	if err != nil {
		return validation, fmt.Errorf("%w: app: read svitlo activation: %v", delivery.ErrScheduleStorage, store.Translate(err))
	}
	if actGrant != generation || actPolicy != policyRev || actOperator != operatorGeneration ||
		actEndpoint != scopeEndpoint || profileDigest == "" || actEpoch <= 0 {
		validation.Reason = delivery.ScheduleFailureSourceEpochChanged
		return validation, nil
	}
	var bound int
	err = reader.QueryRowContext(ctx, `SELECT 1 FROM svitlo_route_bindings WHERE generation=? AND region_id=? AND operator_id=? AND endpoint_id=? AND queue_key=?`,
		generation, region, operator, actEndpoint, queue).Scan(&bound)
	if errors.Is(err, sql.ErrNoRows) {
		validation.Reason = delivery.ScheduleFailureScopeMismatch
		return validation, nil
	}
	if err != nil {
		return validation, fmt.Errorf("%w: app: read svitlo route binding: %v", delivery.ErrScheduleStorage, store.Translate(err))
	}
	label := dateLabel
	if label == "" {
		label = svitloValidationTodayLabel(now)
	}
	rows, err := reader.QueryContext(ctx, `SELECT journal_seq,source,region,operator,queue,date_label,state,stale,intervals_json,digest,fetched_at,published_at,last_seen_at,created_at,unavailable_reason,coverage_version,coverage_digest,coverage_atoms_json
FROM svitlo_observation_publication_snapshots WHERE observation_id=? ORDER BY journal_seq`, actObservation)
	if err != nil {
		return validation, fmt.Errorf("%w: app: read svitlo observation publications: %v", delivery.ErrScheduleStorage, store.Translate(err))
	}
	var snapshots []model.Snapshot
	var selected *model.Snapshot
	var selectedCoverage store.SvitloCoverage
	previousLabel, hasPrevious := previousKyivDateLabel(label)
	for rows.Next() {
		var pub SvitloPublication
		var coverageVersion int
		var coverageDigest, coverageAtoms string
		var stale int
		var publishedAt sql.NullString
		if err := rows.Scan(&pub.JournalSeq, &pubQueueDummy, &pubRegionDummy, &pubOperatorDummy, &pub.Queue, &pub.DateLabel, &pub.State, &stale,
			&pub.IntervalsJSON, &pub.Digest, &pub.FetchedAt, &publishedAt, &pub.LastSeenAt, &pub.CreatedAt,
			&pub.UnavailableReason, &coverageVersion, &coverageDigest, &coverageAtoms); err != nil {
			rows.Close()
			return validation, fmt.Errorf("%w: app: scan svitlo publication: %v", delivery.ErrScheduleStorage, err)
		}
		pub.PublishedAt = publishedAt
		pub.Stale = stale == 1
		if pub.Queue != queue || (pub.DateLabel != label && (!hasPrevious || pub.DateLabel != previousLabel)) {
			continue
		}
		coverage, covErr := store.ParseSvitloCoverage(coverageVersion, coverageDigest, coverageAtoms)
		if covErr != nil {
			rows.Close()
			return validation, fmt.Errorf("%w: app: read svitlo coverage: %v", delivery.ErrScheduleStorage, covErr)
		}
		scope := store.BatchScope{Source: "svitlo", Region: model.RegionID(region), Operator: model.OperatorID(operator), Queue: model.QueueKey(queue), DateLabel: pub.DateLabel}
		intervals, decErr := store.DecodeJournalWindows(pub.IntervalsJSON, scope)
		if decErr != nil {
			rows.Close()
			return validation, fmt.Errorf("%w: app: decode svitlo intervals: %v", delivery.ErrScheduleStorage, decErr)
		}
		if model.PublicationState(pub.State) != model.StateScheduled {
			intervals = nil
		}
		snap := model.Snapshot{
			ID: fmt.Sprintf("journal-%d", pub.JournalSeq), Source: "svitlo",
			Region: model.RegionID(region), Operator: model.OperatorID(operator), Queue: model.QueueKey(pub.Queue),
			DateLabel: pub.DateLabel, State: model.PublicationState(pub.State), Intervals: intervals,
			Stale: pub.Stale, UnavailableReason: pub.UnavailableReason, Coverage: storeCoverageModel(coverage),
			Provenance: model.Provenance{
				Source: "svitlo", PayloadVersion: "journal", Digest: pub.Digest,
				FetchedAt: parseTime(pub.FetchedAt), FirstObservedAt: parseTime(pub.CreatedAt),
				HasPublishedAt: pub.PublishedAt.Valid,
			},
		}
		if pub.PublishedAt.Valid {
			snap.Provenance.PublishedAt = parseTime(pub.PublishedAt.String)
		}
		snapshots = append(snapshots, snap)
		if pub.DateLabel == label {
			copy := snap
			selected = &copy
			selectedCoverage = coverage
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return validation, fmt.Errorf("%w: app: iterate svitlo publications: %v", delivery.ErrScheduleStorage, err)
	}
	rows.Close()
	if selected == nil {
		validation.Reason = delivery.ScheduleFailureScopeMismatch
		return validation, nil
	}
	if hasPrevious {
		presentPrev := false
		for i := range snapshots {
			if snapshots[i].DateLabel == previousLabel {
				presentPrev = true
				break
			}
		}
		if !presentPrev {
			previous, ok, prevErr := s.pipeline.loadSvitloStoredSnapshot(ctx, reader, region, operator, queue, previousLabel,
				actGrant, actPolicy, actOperator, actEndpoint)
			if prevErr != nil {
				return validation, prevErr
			}
			if ok {
				snapshots = append(snapshots, previous)
			}
		}
	}
	emergency := status.EmergencyNotApplicable
	if region == string(alert.MykolaivRegion) {
		evidence, evidenceErr := newEmergencyEvidenceSource(s.pipeline.db, s.pipeline.clock, s.pipeline.thresholds.FetchRecency).
			forScopeReader(ctx, reader, model.RegionID(region))
		if evidenceErr != nil {
			return validation, evidenceErr
		}
		emergency = emergencyTrustState(model.RegionID(region), evidence)
	}
	resolver, err := status.New(s.pipeline.clock)
	if err != nil {
		return validation, fmt.Errorf("app: build status resolver: %w", err)
	}
	day := resolver.Day(snapshots, model.QueueKey(queue), label)
	decision := status.DayDecision(day, emergency)
	validation.PolicyMode, validation.PolicyReason = decision.Mode, decision.Reason
	if validation.PolicyReason == "" {
		validation.PolicyReason = status.QualificationNone
	}
	if decision.Mode == status.ModeQualified {
		validation.QualificationFrame = presentation.QualificationFrameID
	}
	view := resolver.Now(snapshots, model.QueueKey(queue))
	validation.FetchedAt = selected.Provenance.FetchedAt
	validation.StatusIcon = deliveryScheduleStatusIconForDecision(view, decision)
	validation.Coverage = selectedCoverage
	validation.DateLabel = label
	switch decision.Mode {
	case status.ModeEmergency:
		validation.Reason = delivery.ScheduleFailureEmergency
		return validation, nil
	case status.ModeUnavailable, status.ModeHistorical:
		validation.Reason = "unusable_schedule"
		if day.UnavailableReason == "schedule_may_not_apply" {
			validation.Reason = "unknown_applicability"
		}
		if selected.Coverage != nil && selected.Coverage.HasUnknownOrClearance() {
			validation.Reason = delivery.ScheduleFailureQualification
		}
		return validation, nil
	}
	if day.Stale || (day.State != model.StateScheduled && day.State != model.StateNoScheduledOutages) {
		validation.Reason = "unusable_schedule"
		if selected.Coverage != nil && selected.Coverage.HasUnknownOrClearance() {
			validation.Reason = delivery.ScheduleFailureQualification
		}
		return validation, nil
	}
	if validation.FetchedAt.IsZero() {
		validation.Reason = "missing_fetch"
		return validation, nil
	}
	if validation.FetchedAt.After(now) {
		validation.Reason = "future_fetch"
		return validation, nil
	}
	firstObserved := selected.Provenance.FirstObservedAt
	if firstObserved.IsZero() {
		firstObserved = validation.FetchedAt
	}
	ceiling := validation.FetchedAt.Add(30 * time.Minute)
	if expiresAt.Before(ceiling) {
		ceiling = expiresAt
	}
	if maxAge := s.pipeline.thresholds.MaxPublicationAge; maxAge > 0 {
		publicationCeiling := firstObserved.Add(maxAge)
		if publicationCeiling.Before(ceiling) {
			ceiling = publicationCeiling
		}
	}
	if !now.Before(ceiling) || now.Sub(validation.FetchedAt) >= 5*time.Minute {
		validation.Reason = "stale_fetch"
		return validation, nil
	}
	validation.Usable = true
	return validation, nil
}

var (
	pubQueueDummy    string
	pubRegionDummy   string
	pubOperatorDummy string
)

func parseSvitloValidationTime(value string) (time.Time, error) {
	for _, layout := range []string{time.RFC3339Nano, time.RFC3339} {
		if parsed, err := time.Parse(layout, value); err == nil {
			return parsed.UTC(), nil
		}
	}
	return time.Time{}, fmt.Errorf("invalid svitlo timestamp")
}

func svitloValidationTodayLabel(now time.Time) string {
	location, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		location = time.UTC
	}
	return now.In(location).Format("2006-01-02")
}

func (p *Pipeline) loadSvitloStoredSnapshot(ctx context.Context, reader appSQLReader, region, operator, queue, dateLabel string,
	grantGeneration, policyRevision, operatorGeneration int64, endpointID string) (model.Snapshot, bool, error) {
	previous, err := p.svitloPreviousDayFromObservation(ctx, reader, region, operator, queue, dateLabel,
		grantGeneration, policyRevision, operatorGeneration, endpointID)
	if err != nil {
		return model.Snapshot{}, false, fmt.Errorf("%w: app: load previous svitlo snapshot: %v", delivery.ErrScheduleStorage, err)
	}
	if previous == nil {
		return model.Snapshot{}, false, nil
	}
	return *previous, true, nil
}

// deliveryAttemptStatus adapts the delivery renderer contract to the alert
// package's attempt-local status replacement.
func deliveryAttemptStatus(kind, text, circle string) (string, bool) {
	return alert.RenderAttemptStatus(alert.Kind(kind), text, circle)
}

var _ delivery.AttemptStatusRenderer = deliveryAttemptStatus

// deliveryScheduleStatusIcon reports the current state circle used by the
// attempt-local prewarning and restoration rendering. Only trusted evidence can
// make a current claim: a definite or possible current interval keeps its
// colour, while clear requires trustworthy previous-day coverage. Untrusted,
// uncovered and state-only views have no icon at all.
func deliveryScheduleStatusIconForDecision(view status.NowView, decision status.Decision) string {
	switch decision.Mode {
	case status.ModeTrusted:
		return deliveryScheduleStatusIcon(view, status.TrustTrusted)
	case status.ModeQualified:
		return deliveryScheduleStatusIcon(view, status.TrustTrusted)
	default:
		return ""
	}
}

func deliveryScheduleStatusIcon(view status.NowView, trust status.Trust) string {
	if trust != status.TrustTrusted {
		return ""
	}
	switch {
	case view.Current != nil:
		return "🔴"
	case view.PossibleCurrent != nil:
		return "🟡"
	case view.PreviousDayCovered && (view.State == model.StateScheduled || view.State == model.StateNoScheduledOutages):
		return "🟢"
	default:
		return ""
	}
}

// --- Telegram adapters -------------------------------------------------------

type telegramProfiles struct {
	service         *profile.Service
	readOnlyService *profile.Service
	privacy         *privacy.Service
	db              *sql.DB
	tx              *sql.Tx
	reengage        func(context.Context, identity.UserID) error
}

// readService returns the read-only profile service, defaulting to the
// writable service only for existing test literals and transaction-bound menu
// copies.
func (t *telegramProfiles) readService() *profile.Service {
	if t.readOnlyService != nil {
		return t.readOnlyService
	}
	return t.service
}

func (t *telegramProfiles) Start(ctx context.Context, contact telegram.Contact) (telegram.ProfileView, error) {
	view, err := t.service.Start(ctx, profile.Contact{
		UserID:       contact.UserID,
		ChatID:       contact.ChatID,
		Username:     contact.Username,
		DisplayName:  contact.DisplayName,
		LanguageCode: contact.LanguageCode,
	})
	if err != nil {
		return telegram.ProfileView{}, err
	}
	if t.reengage != nil {
		if err := t.reengage(ctx, contact.UserID); err != nil {
			return telegram.ProfileView{}, err
		}
	}
	return profileView(view), nil
}

func (t *telegramProfiles) View(ctx context.Context, userID identity.UserID) (telegram.ProfileView, error) {
	view, writeRequired, err := t.readService().ReadOnlyView(ctx, userID)
	if err != nil {
		return telegram.ProfileView{}, err
	}
	if writeRequired {
		view, err = t.service.View(ctx, userID)
		if err != nil {
			return telegram.ProfileView{}, err
		}
	}
	return profileView(view), nil
}

// ActiveProfiles maps the profile service's fixed-order ActiveProfiles read
// onto the schedule-profile contract: canonical slot name, the profile's own
// scope, and its silence state. There is no single-profile fallback; a member
// with no configured profiles gets an empty list.
func (t *telegramProfiles) ActiveProfiles(ctx context.Context, userID identity.UserID) ([]telegram.ScheduleProfile, error) {
	svc := t.readService()
	profiles, err := svc.ActiveProfiles(ctx, userID)
	if err != nil {
		return nil, err
	}
	list := make([]telegram.ScheduleProfile, 0, len(profiles))
	for _, p := range profiles {
		available, err := svc.ScopeAvailable(ctx, p.Region, p.Operator, p.Queue)
		if err != nil {
			return nil, err
		}
		list = append(list, telegram.ScheduleProfile{
			Name: string(p.Name),
			Scope: telegram.Scope{
				Region:   p.Region,
				Operator: p.Operator,
				Queue:    p.Queue,
			},
			Silent:      p.Pause.Active,
			Unavailable: !available,
		})
	}
	return list, nil
}

func (t *telegramProfiles) SelectRegion(ctx context.Context, userID identity.UserID, region model.RegionID) (telegram.ProfileView, error) {
	view, err := t.service.SelectRegion(ctx, userID, region)
	if err != nil {
		return telegram.ProfileView{}, err
	}
	return profileView(view), nil
}

func (t *telegramProfiles) SelectOperator(ctx context.Context, userID identity.UserID, operator model.OperatorID) (telegram.ProfileView, error) {
	view, err := t.service.SelectOperator(ctx, userID, operator)
	if err != nil {
		return telegram.ProfileView{}, err
	}
	return profileView(view), nil
}

func (t *telegramProfiles) SelectQueue(ctx context.Context, userID identity.UserID, queue model.QueueKey) (telegram.ProfileView, error) {
	if _, err := t.service.SelectQueue(ctx, userID, queue); err != nil {
		return telegram.ProfileView{}, err
	}
	return t.View(ctx, userID)
}

func (t *telegramProfiles) SetAlerts(ctx context.Context, userID identity.UserID, alerts telegram.AlertToggles) (telegram.ProfileView, error) {
	if _, err := t.service.UpdateAlerts(ctx, userID, profile.Alerts{
		PreWarning:          alerts.PreWarning,
		Start:               alerts.Start,
		Change:              alerts.Change,
		Cancellation:        alerts.Cancellation,
		Restoration:         alerts.Restoration,
		TomorrowPublication: alerts.TomorrowPublication,
		TomorrowRevision:    alerts.TomorrowRevision,
	}); err != nil {
		return telegram.ProfileView{}, err
	}
	return t.View(ctx, userID)
}

func (t *telegramProfiles) SetLeadMinutes(ctx context.Context, userID identity.UserID, minutes int) (telegram.ProfileView, error) {
	if _, err := t.service.SetLeadMinutes(ctx, userID, minutes); err != nil {
		return telegram.ProfileView{}, err
	}
	return t.View(ctx, userID)
}

func (t *telegramProfiles) SetQuietHours(ctx context.Context, userID identity.UserID, window *telegram.QuietWindow) (telegram.ProfileView, error) {
	var quiet *profile.QuietHours
	if window != nil {
		quiet = &profile.QuietHours{StartMinute: window.StartMinute, EndMinute: window.EndMinute}
	}
	if _, err := t.service.SetQuietHours(ctx, userID, quiet); err != nil {
		return telegram.ProfileView{}, err
	}
	return t.View(ctx, userID)
}

func (t *telegramProfiles) SetEmergencyBypass(ctx context.Context, userID identity.UserID, enabled bool) (telegram.ProfileView, error) {
	if _, err := t.service.SetEmergencyBypass(ctx, userID, enabled); err != nil {
		return telegram.ProfileView{}, err
	}
	return t.View(ctx, userID)
}

// RequestDeletion records the member-wide deletion lifecycle and the profile
// flags in one transaction. The recorded request is what the privacy service
// lists for administrators and completes. The profile invalidation runs first
// so it still sees the member's pending intents and can close their pending
// delivery and announcement-recipient rows; the privacy service then cancels
// any intents that remain pending or processing.
func (t *telegramProfiles) RequestDeletion(ctx context.Context, userID identity.UserID) (telegram.DeletionStatus, error) {
	var active profile.Profile
	var bound *profile.Service
	apply := func(tx *sql.Tx) error {
		var err error
		bound = t.service.WithTx(tx)
		active, err = bound.RequestDeletion(ctx, userID)
		if err != nil {
			return err
		}
		_, err = t.privacy.WithTx(tx).RequestDeletion(ctx, userID)
		return err
	}
	var err error
	if t.tx != nil {
		err = apply(t.tx)
	} else {
		err = store.WithTx(ctx, t.db, apply)
	}
	if err != nil {
		return telegram.DeletionStatus{}, err
	}
	if t.tx == nil {
		bound.EmitCommitted(ctx)
	}
	return telegram.DeletionStatus{Requested: active.DeletionRequested}, nil
}

func profileView(view profile.OnboardingView) telegram.ProfileView {
	out := telegram.ProfileView{
		Step:            string(view.Step),
		Configured:      view.Profile != nil,
		Regions:         regionOptions(view.Regions),
		Operators:       operatorOptions(view.Operators),
		Queues:          queueOptions(view.Queues),
		LocalityOptions: localityOptions(view.Localities),
	}
	if view.Profile == nil {
		return out
	}
	active := view.Profile
	out.Region = active.Region
	out.Operator = active.Operator
	out.Queue = active.Queue
	out.Localities = active.Localities
	out.LeadMinutes = active.LeadMinutes
	out.Alerts = telegram.AlertToggles{
		PreWarning:          active.Alerts.PreWarning,
		Start:               active.Alerts.Start,
		Change:              active.Alerts.Change,
		Cancellation:        active.Alerts.Cancellation,
		Restoration:         active.Alerts.Restoration,
		TomorrowPublication: active.Alerts.TomorrowPublication,
		TomorrowRevision:    active.Alerts.TomorrowRevision,
	}
	if active.QuietHours != nil {
		out.QuietHours = &telegram.QuietWindow{StartMinute: active.QuietHours.StartMinute, EndMinute: active.QuietHours.EndMinute}
	}
	out.Paused = active.Pause.Active
	out.EmergencyBypass = active.EmergencyBypass
	out.DeletionRequested = active.DeletionRequested
	return out
}

func regionOptions(options []profile.RegionOption) []telegram.Option {
	out := make([]telegram.Option, 0, len(options))
	for _, option := range options {
		out = append(out, telegram.Option{ID: string(option.ID), Name: option.Name})
	}
	return out
}

func operatorOptions(options []profile.OperatorOption) []telegram.Option {
	out := make([]telegram.Option, 0, len(options))
	for _, option := range options {
		out = append(out, telegram.Option{ID: string(option.ID), Name: option.Name})
	}
	return out
}

func queueOptions(options []profile.QueueOption) []telegram.Option {
	out := make([]telegram.Option, 0, len(options))
	for _, option := range options {
		out = append(out, telegram.Option{ID: string(option.Key), Name: option.Name})
	}
	return out
}

func localityOptions(options []profile.LocalityOption) []telegram.Option {
	out := make([]telegram.Option, 0, len(options))
	for _, option := range options {
		out = append(out, telegram.Option{ID: option.ID, Name: option.Name})
	}
	return out
}

type telegramStatus struct{ pipeline *Pipeline }

func (t *telegramStatus) Now(ctx context.Context, scope telegram.Scope) (telegram.NowView, error) {
	data, err := t.nowData(ctx, scope)
	if err != nil {
		return telegram.NowView{}, err
	}
	return BuildNowView(data)
}

// nowData loads the Now view inputs in the adapter's established read order:
// the scope's snapshots, the emergency evidence, then the region label.
func (t *telegramStatus) nowData(ctx context.Context, scope telegram.Scope) (PreviewData, error) {
	snapshots, _, err := t.resolve(ctx, scope)
	if err != nil {
		return PreviewData{}, err
	}
	emergency, err := t.emergency(ctx, scope.Region)
	if err != nil {
		return PreviewData{}, err
	}
	regionName, err := t.regionName(ctx, scope.Region)
	if err != nil {
		return PreviewData{}, err
	}
	return PreviewData{
		Snapshots:  snapshots,
		Scope:      scope,
		Emergency:  emergency,
		RegionName: regionName,
		Now:        t.pipeline.clock.Now(),
	}, nil
}

// RefreshInProgress reports whether the user's queue is covered by a refresh
// that is genuinely running in this process.
func (t *telegramStatus) RefreshInProgress(scope telegram.Scope) bool {
	return t.pipeline.RefreshInProgress(RefreshScope{
		Region:   scope.Region,
		Operator: scope.Operator,
		Queue:    scope.Queue,
	})
}

func (t *telegramStatus) Day(ctx context.Context, scope telegram.Scope) (telegram.DayView, error) {
	data, err := t.dayData(ctx, scope)
	if err != nil {
		return telegram.DayView{}, err
	}
	view, err := BuildDayView(data, false)
	if err == nil && t.pipeline.logger != nil && t.pipeline.logger.Enabled(ctx, slog.LevelDebug) {
		snapshot := selectedRevisionSnapshot(data.Snapshots, view)
		if snapshot == nil {
			logging.EmitContext(ctx, t.pipeline.logger, slog.LevelDebug, logging.MsgScheduleRevision,
				logging.Component("app"), logging.Stage("select"), logging.Reason("no_snapshot"))
		} else {
			logging.EmitContext(ctx, t.pipeline.logger, slog.LevelDebug, logging.MsgScheduleRevision,
				logging.Component("app"), logging.Stage("select"), logging.CanonicalRevision(snapshot.Provenance.Digest),
				logging.Source(string(snapshot.Source)), logging.Region(string(snapshot.Region)),
				logging.Operator(string(snapshot.Operator)), logging.Queue(string(snapshot.Queue)), logging.DateLabel(snapshot.DateLabel))
		}
	}
	return view, err
}

// selectedRevisionSnapshot matches only already-loaded provenance, never resolving again.
func selectedRevisionSnapshot(snapshots []model.Snapshot, view telegram.DayView) *model.Snapshot {
	var match *model.Snapshot
	for i := range snapshots {
		s := &snapshots[i]
		if s.Region != view.Region || s.Operator != view.Operator || s.Queue != view.Queue || s.Source != view.Source || s.DateLabel != view.Label {
			continue
		}
		if match != nil {
			return nil
		}
		match = s
	}
	if match == nil || match.Provenance.Digest == "" {
		return nil
	}
	return match
}

func (t *telegramStatus) Tomorrow(ctx context.Context, scope telegram.Scope) (telegram.DayView, error) {
	data, err := t.dayData(ctx, scope)
	if err != nil {
		return telegram.DayView{}, err
	}
	return BuildDayView(data, true)
}

// dayData loads the day view inputs in the adapter's established read order:
// the scope's snapshots, then the emergency evidence. A day view carries no
// region label, so the adapter adds no region read.
func (t *telegramStatus) dayData(ctx context.Context, scope telegram.Scope) (PreviewData, error) {
	snapshots, _, err := t.resolve(ctx, scope)
	if err != nil {
		return PreviewData{}, err
	}
	emergency, err := t.emergency(ctx, scope.Region)
	if err != nil {
		return PreviewData{}, err
	}
	return PreviewData{
		Snapshots: snapshots,
		Scope:     scope,
		Emergency: emergency,
		Now:       t.pipeline.clock.Now(),
	}, nil
}

func (t *telegramStatus) Region(ctx context.Context, region model.RegionID) (telegram.RegionSummary, error) {
	rows, err := t.pipeline.commandSQLReader().QueryContext(ctx, `
SELECT operator_id, queue_key FROM queues WHERE region_id = ? ORDER BY operator_id, queue_key`, string(region))
	if err != nil {
		return telegram.RegionSummary{}, fmt.Errorf("app: list region queues: %w", store.Translate(err))
	}
	defer rows.Close()

	var refs []status.QueueRef
	for rows.Next() {
		var operator, queue string
		if err := rows.Scan(&operator, &queue); err != nil {
			return telegram.RegionSummary{}, fmt.Errorf("app: scan region queue: %w", err)
		}
		refs = append(refs, status.QueueRef{Operator: model.OperatorID(operator), Queue: model.QueueKey(queue)})
	}
	if err := rows.Err(); err != nil {
		return telegram.RegionSummary{}, fmt.Errorf("app: read region queues: %w", err)
	}

	snapshots, err := t.pipeline.loadSnapshotsCommand(ctx, region, "", "")
	if err != nil {
		return telegram.RegionSummary{}, err
	}
	emergency, err := t.emergency(ctx, region)
	if err != nil {
		return telegram.RegionSummary{}, err
	}
	resolver, err := status.New(t.pipeline.clock)
	if err != nil {
		return telegram.RegionSummary{}, fmt.Errorf("app: build status resolver: %w", err)
	}
	regionName, err := t.regionName(ctx, region)
	if err != nil {
		return telegram.RegionSummary{}, err
	}
	operatorNames, err := t.operatorNames(ctx, region)
	if err != nil {
		return telegram.RegionSummary{}, err
	}
	summary := resolver.RegionSummary(snapshots, region, refs)
	out := telegram.RegionSummary{Region: summary.Region, RegionName: regionName, Label: summary.Label,
		Emergency: status.RegionalEmergency(emergency)}
	haveSource := false
	haveFetch := false
	for _, group := range summary.Groups {
		converted := telegram.OperatorGroup{Operator: group.Operator, OperatorName: operatorNames[group.Operator]}
		for _, view := range group.Queues {
			queueView := nowView(view)
			queueView.Trust = telegramTrust(status.RegionTrust(view, emergency))
			queueFetched := fetchedAtFor(snapshots, view.Region, view.Operator, view.Queue, summary.Label)
			// The region update line belongs to the first queue's own operator.
			// Resolve it from that queue alone so a sibling operator publishing
			// the same queue key can never lend its retrieval time.
			if !haveFetch {
				out.FetchedAt = queueFetched
				haveFetch = true
			}
			if !haveSource && view.Source != "" {
				out.Source = view.Source
				haveSource = true
			}
			converted.Queues = append(converted.Queues, queueView)
		}
		out.Groups = append(out.Groups, converted)
	}
	return out, nil
}

// emergency resolves the trust-relevant emergency evidence for a region.
// Regions without an official feed are not applicable, so Dnipro keeps its
// source-local colors and alerts untouched.
func (t *telegramStatus) emergency(ctx context.Context, region model.RegionID) (status.EmergencyState, error) {
	if region != alert.MykolaivRegion {
		return status.EmergencyNotApplicable, nil
	}
	reader := t.pipeline.commandSQLReader()
	evidence, err := newEmergencyEvidenceSource(reader, t.pipeline.clock, t.pipeline.thresholds.FetchRecency).
		forScopeReader(ctx, reader, region)
	if err != nil {
		return status.EmergencyUnresolved, err
	}
	return emergencyTrustState(region, evidence), nil
}

func telegramTrust(trust status.Trust) telegram.StatusTrust {
	switch trust {
	case status.TrustEmergency:
		return telegram.TrustEmergency
	case status.TrustHistorical:
		return telegram.TrustHistorical
	case status.TrustUnavailable:
		return telegram.TrustSuppressed
	case status.TrustApplicabilityUnknown:
		return telegram.TrustApplicabilityUnknown
	default:
		return telegram.TrustTrusted
	}
}

// telegramTrustFromDecision maps the shared schedule decision onto the
// Telegram renderer's trust contract. Qualified planned schedules use the
// existing applicability-unknown presentation; genuine history stays history.
func telegramTrustFromDecision(decision status.Decision) telegram.StatusTrust {
	switch decision.Mode {
	case status.ModeQualified:
		return telegram.TrustApplicabilityUnknown
	case status.ModeHistorical:
		return telegram.TrustHistorical
	case status.ModeEmergency:
		return telegram.TrustEmergency
	case status.ModeUnavailable:
		return telegram.TrustSuppressed
	default:
		return telegram.TrustTrusted
	}
}

// regionName reads the publishable region label from the seeded catalog. A
// missing row or empty name is reported as an empty label so the renderer can
// use its neutral fallback instead of the internal identifier.
func (t *telegramStatus) regionName(ctx context.Context, region model.RegionID) (string, error) {
	var name string
	err := t.pipeline.commandSQLReader().QueryRowContext(ctx, `SELECT name FROM regions WHERE id = ?`, string(region)).Scan(&name)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return "", nil
	case err != nil:
		return "", fmt.Errorf("app: read region name: %w", store.Translate(err))
	}
	return name, nil
}

// operatorNames reads the publishable operator labels of one region from the
// seeded catalog. Operators without a row or name are simply absent.
func (t *telegramStatus) operatorNames(ctx context.Context, region model.RegionID) (map[model.OperatorID]string, error) {
	rows, err := t.pipeline.commandSQLReader().QueryContext(ctx, `SELECT id, name FROM operators WHERE region_id = ?`, string(region))
	if err != nil {
		return nil, fmt.Errorf("app: list operator names: %w", store.Translate(err))
	}
	defer rows.Close()

	names := make(map[model.OperatorID]string)
	for rows.Next() {
		var id, name string
		if err := rows.Scan(&id, &name); err != nil {
			return nil, fmt.Errorf("app: scan operator name: %w", err)
		}
		names[model.OperatorID(id)] = name
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("app: read operator names: %w", err)
	}
	return names, nil
}

// fetchedAtFor returns the newest retrieval instant recorded for one queue and
// literal label within one region and operator, so a sibling operator that
// publishes the same queue key can never supply another queue's fetch time.
func fetchedAtFor(snapshots []model.Snapshot, region model.RegionID, operator model.OperatorID, queue model.QueueKey, label string) time.Time {
	var newest time.Time
	for _, snapshot := range snapshots {
		if snapshot.Region != region || snapshot.Operator != operator || snapshot.Queue != queue || snapshot.DateLabel != label {
			continue
		}
		if snapshot.Provenance.FetchedAt.After(newest) {
			newest = snapshot.Provenance.FetchedAt
		}
	}
	return newest
}

func (t *telegramStatus) resolve(ctx context.Context, scope telegram.Scope) ([]model.Snapshot, *status.Resolver, error) {
	if !scope.Complete() {
		return nil, nil, fmt.Errorf("app: incomplete schedule scope: %w", errors.New("missing region or queue"))
	}
	snapshots, err := t.pipeline.loadSnapshotsCommand(ctx, scope.Region, scope.Operator, scope.Queue)
	if err != nil {
		return nil, nil, err
	}
	resolver, err := status.New(t.pipeline.clock)
	if err != nil {
		return nil, nil, fmt.Errorf("app: build status resolver: %w", err)
	}
	return snapshots, resolver, nil
}

func nowView(view status.NowView) telegram.NowView {
	out := telegram.NowView{
		Region:             view.Region,
		Operator:           view.Operator,
		Queue:              view.Queue,
		Source:             view.Source,
		Label:              view.Label,
		State:              view.State,
		Stale:              view.Stale,
		PreviousDayCovered: view.PreviousDayCovered,
		ClearCovered:       view.ClearCovered,
		Snapshot:           view.Snapshot,
	}
	if view.Current != nil {
		converted := intervalView(*view.Current)
		out.Current = &converted
	}
	if view.PossibleCurrent != nil {
		converted := intervalView(*view.PossibleCurrent)
		out.PossibleCurrent = &converted
	}
	if view.Next != nil {
		converted := intervalView(*view.Next)
		out.Next = &converted
	}
	if view.NextPossible != nil {
		converted := intervalView(*view.NextPossible)
		out.NextPossible = &converted
	}
	return out
}

func dayView(view status.DayView) telegram.DayView {
	out := telegram.DayView{
		Region:   view.Region,
		Operator: view.Operator,
		Queue:    view.Queue,
		Source:   view.Source,
		Label:    view.Label,
		State:    view.State,
		Stale:    view.Stale,
	}
	for _, segment := range view.Segments {
		out.Segments = append(out.Segments, daySegment(segment))
	}
	return out
}

func daySegment(segment status.DaySegment) telegram.DaySegment {
	return telegram.DaySegment{
		Kind:       telegram.DaySegmentKind(segment.Kind),
		StartLocal: segment.StartLocal,
		EndLocal:   segment.EndLocal,
		Certainty:  segment.Certainty,
		Position:   telegram.IntervalPosition(segment.Position),
	}
}

func intervalView(view status.IntervalView) telegram.IntervalView {
	return telegram.IntervalView{
		StartAt:    view.Start,
		StartLocal: view.StartLocal,
		EndLocal:   view.EndLocal,
		Certainty:  view.Certainty,
		Position:   telegram.IntervalPosition(view.Position),
		Snapshot:   view.Snapshot,
	}
}

// --- helpers -----------------------------------------------------------------

const timeLayout = time.RFC3339Nano

func formatTime(value time.Time) string { return value.UTC().Format(timeLayout) }

func parseTime(value string) time.Time {
	parsed, err := time.Parse(timeLayout, value)
	if err != nil {
		return time.Time{}
	}
	return parsed.UTC()
}

func boolInt(value bool) int {
	if value {
		return 1
	}
	return 0
}

func nullString(value string) any {
	if value == "" {
		return nil
	}
	return value
}
