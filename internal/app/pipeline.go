package app

import (
	"context"
	"crypto/rand"
	"database/sql"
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
	"energy-mk/internal/clock"
	"energy-mk/internal/config"
	"energy-mk/internal/delivery"
	"energy-mk/internal/identity"
	"energy-mk/internal/privacy"
	"energy-mk/internal/profile"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/schedule/status"
	"energy-mk/internal/source"
	"energy-mk/internal/source/miyinvertor"
	"energy-mk/internal/source/offenergy"
	"energy-mk/internal/source/ranok"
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
	Config     config.Config
	DB         *sql.DB
	Clock      clock.Clock
	HTTPClient *http.Client
	Logger     *slog.Logger
}

// Pipeline owns the wired dependencies for one running bot process.
type Pipeline struct {
	cfg    config.Config
	db     *sql.DB
	clock  clock.Clock
	http   *http.Client
	logger *slog.Logger

	thresholds ranok.Thresholds
	regions    *source.RegionRegistry
	source     model.SourceID
	activation []delivery.RegionActivation
	poller     *miyinvertorPoller
	refresh    *RefreshService
	eval       *alert.Evaluator
	outbox     *delivery.Outbox
	fanout     *delivery.Fanout
	telegram   *telegram.API
	inbox      *telegram.SQLInbox
	router     *telegram.Router
	updates    *telegram.Poller

	deliverMu    sync.Mutex
	recovered    bool
	activationMu sync.Mutex
	activated    bool
	regionsMu    sync.Mutex
	regionsCache *regionActivation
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
	// Delivery and announcement logs stay discarded: their identifiers are
	// unrelated to reply diagnostics, and enabling them here would widen the
	// process's existing log surface.
	deliveryLogger := slog.New(slog.DiscardHandler)

	p := &Pipeline{cfg: d.Config, db: d.DB, clock: now, http: httpClient, logger: logger}

	regions, err := source.NewRegionRegistry(source.DefaultRegions())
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

	if policy == config.ScheduleSourceOfficialMiyinvertor {
		// The trial policy selects official Mykolaiv while Dnipro keeps the
		// persisted miyinvertor identity. Regions without an explicit row keep
		// inheriting the retained legacy global row.
		p.activation = []delivery.RegionActivation{
			{Region: "mykolaiv", Source: string(offenergy.SourceID)},
			{Region: "dnipro", Source: string(miyinvertor.SourceID)},
		}
	}

	if err := seedCatalog(ctx, d.DB, p.source, regions.Regions()); err != nil {
		return nil, fmt.Errorf("app: seed declared catalogue: %w", err)
	}

	baseURL := miyinvertorBaseURL()
	if value := strings.TrimSpace(d.Config.MiyinvertorBaseURL); value != "" {
		baseURL = value
	}
	client, err := miyinvertor.NewClient(baseURL,
		miyinvertor.WithHTTPClient(httpClient), miyinvertor.WithNow(now.Now))
	if err != nil {
		return nil, fmt.Errorf("app: build miyinvertor client: %w", err)
	}
	plugin, err := miyinvertor.NewSource(client)
	if err != nil {
		return nil, fmt.Errorf("app: build miyinvertor source: %w", err)
	}
	var operators *source.OperatorRegistry
	switch policy {
	case config.ScheduleSourceMiyinvertor:
		// Legacy single-source construction retained for direct callers.
		operators, err = source.NewOperatorRegistry(plugin)
	case config.ScheduleSourceOfficialMiyinvertor:
		official, buildErr := offenergy.NewClient(officialBaseURL(d.Config),
			offenergy.WithHTTPClient(httpClient), offenergy.WithNow(now.Now))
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

	thresholds := ranok.Thresholds{FetchRecency: d.Config.FetchRecency, MaxPublicationAge: d.Config.MaxPublicationAge}
	if thresholds.FetchRecency <= 0 {
		thresholds.FetchRecency = ranok.DefaultFetchRecency
	}
	if thresholds.MaxPublicationAge <= 0 {
		thresholds.MaxPublicationAge = ranok.DefaultMaxPublicationAge
	}
	p.thresholds = thresholds
	p.poller = &miyinvertorPoller{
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

	profiles, err := newProfileService(d.DB, now, p.source)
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
		&alertIntents{db: d.DB, clock: now},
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
		&batchStore{db: d.DB, clock: now},
		&batchPolicy{db: d.DB},
	)
	if err != nil {
		return nil, fmt.Errorf("app: build batch engine: %w", err)
	}
	evaluator.SetBatchEngine(batchEngine)
	emergency := newEmergencyEvidenceSource(d.DB, now, thresholds.FetchRecency, thresholds.MaxPublicationAge)
	evaluator.SetEmergencySource(emergency)
	batchEngine.SetEmergencySource(emergency)

	api, err := telegram.NewAPI("", d.Config.TelegramBotToken, httpClient)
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
	deletions, err := privacy.New(d.DB, privacy.Options{Clock: now})
	if err != nil {
		return nil, fmt.Errorf("app: build privacy service: %w", err)
	}

	router, err := telegram.NewRouter(telegram.RouterOptions{
		Sender:   api,
		Profiles: &telegramProfiles{service: profiles, privacy: deletions, db: d.DB},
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
	evaluator.SetBoundaryMaterializer(&quietBoundaryMaterializer{pipeline: p, pacer: pacer})

	outbox, err := delivery.NewOutbox(d.DB, delivery.Options{
		Clock:      now,
		Sender:     &telegramSender{api: api},
		Recipients: recipients,
		Schedule:   &scheduleValidity{pipeline: p, profiles: profiles},
		Boundary:   &quietBoundaryGuard{pipeline: p},
		Batch: &batchHook{
			db:         d.DB,
			clock:      now,
			config:     alert.Config{Resolution: d.Config.EvalInterval, RestorationWindow: d.Config.RestorationWindow},
			emergency:  emergency,
			thresholds: thresholds,
			log:        logger,
		},
		Logger: deliveryLogger,
		Config: deliveryConfig,
		Pacer:  pacer,
		Owner:  "energy-mk",
	})
	if err != nil {
		return nil, fmt.Errorf("app: build delivery outbox: %w", err)
	}
	p.outbox = outbox

	fanout, err := delivery.NewFanout(d.DB, delivery.FanoutOptions{
		Clock:      now,
		Recipients: recipients,
		Logger:     deliveryLogger,
	})
	if err != nil {
		return nil, fmt.Errorf("app: build announcement fanout: %w", err)
	}
	p.fanout = fanout

	updates, err := telegram.NewPoller(telegram.PollerOptions{
		API:     api,
		Inbox:   inbox,
		Handler: router,
		Logger:  logger,
	})
	if err != nil {
		return nil, fmt.Errorf("app: build telegram poller: %w", err)
	}
	p.updates = updates

	return p, nil
}

// newProfileService builds the serving profile service with production intent
// invalidation, so interactive scope and lead changes cancel pending alerts in
// the same transaction as the profile write.
func newProfileService(db *sql.DB, now clock.Clock, sourceID model.SourceID) (*profile.Service, error) {
	return profile.New(db, profile.Options{
		Clock:   now,
		Source:  sourceID,
		Intents: newProfileIntents(db, now),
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
	if err := p.ensureActivation(ctx); err != nil {
		if ctx.Err() != nil && errors.Is(ctx.Err(), context.Canceled) {
			return nil
		}
		return err
	}
	round := p.poller.PollScope(ctx, scope)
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

// adoptPollSelections activates the source that produced an accepted snapshot
// for a region. This makes a successful fallback the selected source for the
// current view, and it restores the primary when the primary becomes usable.
// Region-scoped activation closes the previous-source batch and records
// source-local watermarks through the existing cutover path.
func (p *Pipeline) adoptPollSelections(ctx context.Context, round OperatorPollRound) error {
	if len(p.activation) == 0 || len(round.Results) == 0 {
		return nil
	}
	selected := make(map[model.RegionID]model.SourceID)
	for _, result := range round.Results {
		if result.Region == "" || result.Source == "" || !operatorResultsUsable([]OperatorResult{result}) {
			continue
		}
		selected[result.Region] = result.Source
	}
	activations := make([]delivery.RegionActivation, 0, len(selected))
	for region, source := range selected {
		if p.selectedSource(region) == source {
			continue
		}
		activations = append(activations, delivery.RegionActivation{Region: string(region), Source: string(source)})
	}
	if len(activations) == 0 {
		return nil
	}
	if _, err := p.outbox.ActivateRegions(ctx, string(p.source), activations); err != nil {
		return fmt.Errorf("app: adopt accepted poll source: %w", err)
	}
	p.invalidateRegionActivation()
	return nil
}

// ensureActivation commits the source cutover once per process before either
// scheduler job acts. Both callers run under a scheduler lease, and the
// cutover transaction plus its idempotent rerun make the write safe if two
// processes start at once. A failure leaves the switch pending so the next
// cycle retries it.
func (p *Pipeline) ensureActivation(ctx context.Context) error {
	p.activationMu.Lock()
	defer p.activationMu.Unlock()
	if p.activated {
		return nil
	}
	var result delivery.ActivationResult
	var err error
	if len(p.activation) > 0 {
		result, err = p.outbox.ActivateRegions(ctx, string(p.source), p.activation)
	} else {
		result, err = p.outbox.ActivateSource(ctx, string(p.source))
	}
	if err != nil {
		return fmt.Errorf("app: activate schedule source %s: %w", p.source, err)
	}
	p.activated = true
	if result.Changed {
		p.logger.Info("schedule source activated",
			"source", result.Source, "previous_source", result.Previous, "epoch", result.Epoch,
			"recovered", result.Recovered, "cancelled", result.Cancelled, "closed_batches", result.ClosedBatches)
	}
	return nil
}

// Evaluate runs one alert evaluation pass.
func (p *Pipeline) Evaluate(ctx context.Context) error {
	if err := p.ensureActivation(ctx); err != nil {
		if ctx.Err() != nil && errors.Is(ctx.Err(), context.Canceled) {
			return nil
		}
		return err
	}
	_, err := p.eval.Run(ctx)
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
// a live send. Once ensureActivation has returned, its recovery latch can no
// longer run, so no recovery races a later send in this process.
func (p *Pipeline) Deliver(ctx context.Context) error {
	if err := p.ensureActivation(ctx); err != nil {
		if ctx.Err() != nil && errors.Is(ctx.Err(), context.Canceled) {
			return nil
		}
		return err
	}

	p.deliverMu.Lock()
	defer p.deliverMu.Unlock()

	if !p.recovered {
		if _, err := p.outbox.Recover(ctx); err != nil {
			return fmt.Errorf("app: recover interrupted deliveries: %w", err)
		}
		p.recovered = true
	}
	if _, err := p.outbox.ProcessOnce(ctx); err != nil {
		if ctx.Err() != nil && errors.Is(err, context.Canceled) {
			return nil
		}
		return fmt.Errorf("app: delivery pass: %w", err)
	}
	return nil
}

// RunDelivery dispatches due deliveries until the context ends.
func (p *Pipeline) RunDelivery(ctx context.Context) error {
	ticker := time.NewTicker(deliveryTick)
	defer ticker.Stop()
	for {
		if err := p.Deliver(ctx); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			if errors.Is(ctx.Err(), context.Canceled) {
				return nil
			}
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// RunTelegram registers the command menu and long-polls updates until the
// context ends.
func (p *Pipeline) RunTelegram(ctx context.Context) error {
	if err := p.telegram.SetMyCommands(ctx, telegram.Menu()); err != nil {
		if ctx.Err() != nil && errors.Is(err, context.Canceled) {
			return nil
		}
		setupErr := telegram.NewMenuSetupError(err)
		attrs := append([]any{"stage", "set_my_commands", "result", "error"}, setupErr.Attrs()...)
		p.logger.Error("telegram menu setup failed", attrs...)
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

// operatorSourcePolicy is the trial source policy: official Mykolaiv primary
// with the persisted Miyinvertor identity as its only fallback, and Miyinvertor
// alone for Dnipro. Ranok is never a route.
func operatorSourcePolicy() source.OperatorPolicy {
	return source.OperatorPolicy{
		Enabled: []source.CapabilityKey{
			{Region: "mykolaiv", Kind: source.CapabilitySchedules},
			{Region: "dnipro", Kind: source.CapabilitySchedules},
		},
		Routes: []source.OperatorRoute{
			{Region: "mykolaiv", Kind: source.CapabilitySchedules, Primary: offenergy.SourceID, Fallback: miyinvertor.SourceID},
			{Region: "dnipro", Kind: source.CapabilitySchedules, Primary: miyinvertor.SourceID},
		},
	}
}

// --- SQL ingestion stores ----------------------------------------------------

type snapshotSink struct{ db *sql.DB }

func (s *snapshotSink) SaveSnapshots(ctx context.Context, snapshots []model.Snapshot) error {
	return store.WithTx(ctx, s.db, func(tx *sql.Tx) error {
		return s.saveSnapshotsTx(ctx, tx, snapshots)
	})
}

func (s *snapshotSink) saveSnapshotsTx(ctx context.Context, tx *sql.Tx, snapshots []model.Snapshot) error {
	for _, snapshot := range snapshots {
		if err := snapshot.Validate(); err != nil {
			return fmt.Errorf("app: invalid snapshot %s: %w", snapshot.ID, err)
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM snapshots WHERE id = ?`, snapshot.ID); err != nil {
			return fmt.Errorf("app: replace snapshot %s: %w", snapshot.ID, store.Translate(err))
		}
		publishedAt := any(nil)
		if snapshot.Provenance.HasPublishedAt {
			publishedAt = formatTime(snapshot.Provenance.PublishedAt)
		}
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
			return fmt.Errorf("app: store snapshot %s: %w", snapshot.ID, store.Translate(err))
		}
		for _, interval := range snapshot.Intervals {
			if _, err := tx.ExecContext(ctx, `
INSERT INTO intervals (snapshot_id, interval_id, queue_key, date_label, start_utc, end_utc, certainty)
VALUES (?, ?, ?, ?, ?, ?, ?)`,
				snapshot.ID, interval.ID, string(interval.Queue), interval.DateLabel,
				formatTime(interval.Start), formatTime(interval.End), string(interval.Certainty),
			); err != nil {
				return fmt.Errorf("app: store interval %s: %w", interval.ID, store.Translate(err))
			}
		}
		if err := store.RecordPublication(ctx, tx, snapshot.ID); err != nil {
			return fmt.Errorf("app: journal snapshot %s: %w", snapshot.ID, err)
		}
	}
	return nil
}

type healthStore struct{ db *sql.DB }

func (s *healthStore) LoadSourceHealth(ctx context.Context, sourceID model.SourceID, region model.RegionID, operator model.OperatorID) (model.SourceHealth, bool, error) {
	var (
		health                 model.SourceHealth
		lastSuccess            sql.NullString
		mappingGaps            string
		declared, enabled      int
		stale, incompatible    int
		gavFetched, gavFirst   sql.NullString
		sgavFetched, sgavFirst sql.NullString
	)
	err := s.db.QueryRowContext(ctx, `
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
// stale generation cannot publish either snapshots or health.
type roundCommitStore struct{ db *sql.DB }

func (s *roundCommitStore) SaveOperatorRound(ctx context.Context, snapshots []model.Snapshot, health model.SourceHealth) error {
	return store.WithTx(ctx, s.db, func(tx *sql.Tx) error {
		if err := (&snapshotSink{}).saveSnapshotsTx(ctx, tx, snapshots); err != nil {
			return err
		}
		return (&healthStore{}).saveSourceHealthTx(ctx, tx, health)
	})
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

func (s *emergencyEvidenceRecorder) RecordEmergencyEvidence(ctx context.Context, evidence store.EmergencyEvidence) (store.EmergencyEpisode, error) {
	return store.RecordEmergencyEvidence(ctx, s.db, evidence)
}

// --- snapshot reads ----------------------------------------------------------

func (p *Pipeline) loadSnapshots(ctx context.Context, region model.RegionID, operator model.OperatorID, queue model.QueueKey) ([]model.Snapshot, error) {
	activation, err := p.regionActivation(ctx)
	if err != nil {
		return nil, err
	}
	sourceExpr, sourceArgs := activation.sourceCaseExpr("region_id")
	query := `SELECT id, source_id, region_id, operator_id, queue_key, date_label, publication_state,
 fetched_at, published_at, has_published_at, first_observed_at, payload_version,
 canonical_digest, offset_mismatch, stale, unavailable_reason FROM snapshots WHERE source_id = ` + sourceExpr
	args := append([]any{}, sourceArgs...)
	if region != "" {
		query += " AND region_id = ?"
		args = append(args, string(region))
	}
	if operator != "" {
		query += " AND operator_id = ?"
		args = append(args, string(operator))
	}
	if queue != "" {
		query += " AND queue_key = ?"
		args = append(args, string(queue))
	}
	query += " ORDER BY date_label, operator_id, queue_key"

	rows, err := p.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("app: list snapshots: %w", store.Translate(err))
	}
	defer rows.Close()

	var snapshots []model.Snapshot
	for rows.Next() {
		var (
			snapshot                                      model.Snapshot
			source, regionID, operatorID, queueKey, label string
			state                                         string
			fetchedAt                                     string
			publishedAt                                   sql.NullString
			firstObservedAt                               string
			payloadVersion, digest                        string
			hasPublishedAt, offsetMismatch, stale         int
			unavailableReason                             string
		)
		if err := rows.Scan(&snapshot.ID, &source, &regionID, &operatorID, &queueKey, &label,
			&state, &fetchedAt, &publishedAt, &hasPublishedAt, &firstObservedAt,
			&payloadVersion, &digest, &offsetMismatch, &stale, &unavailableReason); err != nil {
			return nil, fmt.Errorf("app: scan snapshot: %w", err)
		}
		snapshot.Source = model.SourceID(source)
		snapshot.Region = model.RegionID(regionID)
		snapshot.Operator = model.OperatorID(operatorID)
		snapshot.Queue = model.QueueKey(queueKey)
		snapshot.DateLabel = label
		snapshot.State = model.PublicationState(state)
		snapshot.Stale = stale == 1
		snapshot.Provenance = model.Provenance{
			Source:          source,
			PayloadVersion:  payloadVersion,
			Digest:          digest,
			FetchedAt:       parseTime(fetchedAt),
			FirstObservedAt: parseTime(firstObservedAt),
			OffsetMismatch:  offsetMismatch == 1,
			HasPublishedAt:  hasPublishedAt == 1,
		}
		if publishedAt.Valid {
			snapshot.Provenance.PublishedAt = parseTime(publishedAt.String)
		}
		snapshot.UnavailableReason = unavailableReason
		snapshots = append(snapshots, snapshot)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("app: read snapshots: %w", err)
	}

	for index := range snapshots {
		intervals, err := p.loadIntervals(ctx, snapshots[index].ID)
		if err != nil {
			return nil, err
		}
		snapshots[index].Intervals = intervals
	}
	if err := p.applyCurrentFreshness(ctx, snapshots); err != nil {
		return nil, err
	}
	return snapshots, nil
}

func (p *Pipeline) loadIntervals(ctx context.Context, snapshotID string) ([]model.Interval, error) {
	rows, err := p.db.QueryContext(ctx, `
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

// applyCurrentFreshness recomputes every snapshot's staleness against the
// current clock instead of trusting the value stored at ingestion. Fetch
// recency comes from the operator's recorded last success, so a stopped or
// failing source becomes stale at its configured limit even when no later poll
// rewrites the row. Publication age still comes from the snapshot's own
// provenance.
func (p *Pipeline) applyCurrentFreshness(ctx context.Context, snapshots []model.Snapshot) error {
	if len(snapshots) == 0 {
		return nil
	}
	activation, err := p.regionActivation(ctx)
	if err != nil {
		return err
	}
	sourceExpr, sourceArgs := activation.sourceCaseExpr("region_id")
	rows, err := p.db.QueryContext(ctx, `
SELECT region_id, operator_id, last_success_at, incompatible FROM source_health WHERE source_id = `+sourceExpr, sourceArgs...)
	if err != nil {
		return fmt.Errorf("app: read source health for freshness: %w", store.Translate(err))
	}
	defer rows.Close()

	now := p.clock.Now().UTC()
	freshness := make(map[snapshotScope]ranok.Freshness)
	for rows.Next() {
		var (
			region, operator string
			lastSuccess      sql.NullString
			incompatible     int
		)
		if err := rows.Scan(&region, &operator, &lastSuccess, &incompatible); err != nil {
			return fmt.Errorf("app: scan source health for freshness: %w", err)
		}
		// A rejected payload leaves the previous successful rows in place but
		// makes them unusable: without a new compatible payload the operator's
		// snapshots must read stale however recent their last success was.
		verdict := ranok.Freshness{Now: now, Thresholds: p.thresholds}
		if incompatible == 0 && lastSuccess.Valid {
			verdict.LastSuccessAt = parseTime(lastSuccess.String)
			verdict.HasLastSuccess = !verdict.LastSuccessAt.IsZero()
		}
		freshness[snapshotScope{region: model.RegionID(region), operator: model.OperatorID(operator)}] = verdict
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("app: read source health for freshness: %w", err)
	}

	for index := range snapshots {
		verdict := freshness[snapshotScope{region: snapshots[index].Region, operator: snapshots[index].Operator}]
		verdict.Now = now
		verdict.Thresholds = p.thresholds
		snapshots[index].Stale = verdict.Stale(snapshots[index])
	}
	return nil
}

// --- alert sources -----------------------------------------------------------
type alertProfiles struct {
	db       *sql.DB
	pipeline *Pipeline
}

func (a *alertProfiles) ActiveProfiles(ctx context.Context) ([]alert.Profile, error) {
	activation, err := loadRegionActivation(ctx, a.db)
	if err != nil {
		return nil, err
	}
	rows, err := a.db.QueryContext(ctx, `
SELECT p.id, p.user_id, u.chat_id, p.region_id, p.operator_id, p.queue_key,
 p.notifications_enabled, p.deletion_requested, p.lead_minutes,
 p.alert_prewarning, p.alert_start, p.alert_change, p.alert_cancel,
 p.alert_restoration, p.alert_tomorrow_publication, p.alert_tomorrow_revision,
 p.dnd_start, p.dnd_end, COALESCE(r.name, '')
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
			&dndStart, &dndEnd, &regionLabel); err != nil {
			return nil, fmt.Errorf("app: scan active profile: %w", err)
		}
		p = alert.Profile{
			ID:                   id,
			UserID:               identity.UserID(userID),
			ChatID:               identity.ChatID(chatID),
			Region:               model.RegionID(region),
			RegionLabel:          regionLabel,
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
		p.Source = activation.selected(p.Region)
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
	err := a.pipeline.db.QueryRowContext(ctx, `
SELECT w.baseline_seq, w.baseline_at
FROM scope_watermarks w
WHERE w.profile_id=? AND w.source=? AND w.region=? AND w.operator=? AND w.queue=? AND w.date_label=?`,
		profile.ID, string(profile.Source), string(profile.Region), string(profile.Operator), string(profile.Queue), label).
		Scan(&history.BaselineSeq, &baselineCreated)
	if errors.Is(err, sql.ErrNoRows) {
		return alert.ScopeHistory{}, false, nil
	}
	if err != nil {
		return alert.ScopeHistory{}, false, fmt.Errorf("app: read scope watermark: %w", store.Translate(err))
	}
	if baselineCreated.Valid {
		history.BaselineAt = parseTime(baselineCreated.String)
	}

	scope := store.BatchScope{
		ProfileID: profile.ID,
		Source:    profile.Source,
		Region:    profile.Region,
		Operator:  profile.Operator,
		Queue:     profile.Queue,
		DateLabel: label,
	}
	rows, err := a.pipeline.db.QueryContext(ctx, `
SELECT seq, state, (stale=1 OR unavailable_reason<>''), intervals_json, digest, created_at, published_at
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
	RequiresFreshSchedule bool   `json:"requires_fresh_schedule"`
	Quiet                 string `json:"quiet"`
}

type alertIntents struct {
	db    *sql.DB
	clock clock.Clock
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
	if err := intent.Validate(); err != nil {
		return false, fmt.Errorf("app: invalid intent %s: %w", intent.DedupKey, err)
	}
	var decoded alert.Payload
	if err := json.Unmarshal(intent.Payload, &decoded); err != nil {
		return false, fmt.Errorf("app: decode intent payload: %w", err)
	}
	payload, err := json.Marshal(bridgedPayload{
		Payload:               decoded,
		RequiresFreshSchedule: intent.Kind.ScheduleDerived(),
		Quiet:                 string(delivery.QuietSuppress),
	})
	if err != nil {
		return false, fmt.Errorf("app: encode intent payload: %w", err)
	}

	created := false
	err = store.WithTx(ctx, a.db, func(tx *sql.Tx) error {
		epoch, err := activationEpoch(ctx, tx, intent.ProfileID)
		if err != nil {
			return err
		}
		state := intent.State
		blockingIntentID := ""
		if intent.SemanticSubject != "" && intent.Source != "" {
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
			}
		}
		created, err = storeAlertIntent(ctx, tx, a.clock.Now().UTC(), intent, payload, state, blockingIntentID, epoch)
		return err
	})
	if err != nil {
		return false, err
	}
	return created, nil
}

// storeAlertIntent persists one alert intent and its pending delivery row in the
// caller's transaction. The delivery row is inserted or reset in place, so a
// revived key keeps a single intent identity. It reports false when the key is
// still reserved by a state that holds or may hold a delivery promise.
func storeAlertIntent(ctx context.Context, tx *sql.Tx, now time.Time, intent alert.Intent, payload []byte, state alert.State, blockingIntentID string, epoch int64) (bool, error) {
	result, err := tx.ExecContext(ctx, `
INSERT INTO intents (id, dedup_key, user_id, profile_id, kind, payload, payload_hash, state,
 not_before, expires_at, created_at, updated_at,
 source_id, source_epoch, semantic_subject, blocking_intent_id)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(dedup_key) DO NOTHING`,
		intent.ID, intent.DedupKey, int64(intent.UserID), nullString(intent.ProfileID),
		string(intent.Kind), string(payload), intent.PayloadHash, string(state),
		formatTime(intent.NotBefore), formatTime(intent.ExpiresAt),
		formatTime(intent.CreatedAt), formatTime(intent.UpdatedAt),
		string(intent.Source), epoch, nullString(intent.SemanticSubject), nullString(blockingIntentID))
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
 next_attempt_at=NULL, telegram_message_id=NULL, sent_at=NULL, created_at=?, updated_at=?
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

// activationEpoch reads the durable cutover epoch of the intent's profile
// region inside the caller's transaction, falling back to the legacy global
// activation row for regions without their own activation row. Zero means no
// activation has been committed yet.
func activationEpoch(ctx context.Context, tx *sql.Tx, profileID string) (int64, error) {
	var epoch int64
	err := tx.QueryRowContext(ctx, `
SELECT COALESCE(
 (SELECT a.epoch FROM source_activation a JOIN profiles p ON p.id=? AND p.region_id=a.region_id),
 (SELECT epoch FROM source_activation WHERE region_id=''), 0)`, profileID).Scan(&epoch)
	if err != nil {
		return 0, fmt.Errorf("app: read activation epoch: %w", store.Translate(err))
	}
	return epoch, nil
}

// blockingSubjectIntent returns the authoritative intent of the same semantic
// subject produced by a different source, if any. The alert kind is part of
// the subject, so an accepted warning never suppresses a later start.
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

func (a *alertIntents) Cancel(ctx context.Context, dedupKeys []string) error {
	if len(dedupKeys) == 0 {
		return nil
	}
	placeholders := strings.TrimSuffix(strings.Repeat("?,", len(dedupKeys)), ",")
	args := make([]any, 0, len(dedupKeys)+1)
	args = append(args, formatTime(a.clock.Now().UTC()))
	for _, key := range dedupKeys {
		args = append(args, key)
	}
	return store.WithTx(ctx, a.db, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `
UPDATE intents SET state = 'cancelled', updated_at = ? WHERE state = 'pending'
 AND dedup_key IN (`+placeholders+`)`, args...); err != nil {
			return fmt.Errorf("app: cancel intents: %w", store.Translate(err))
		}
		deliveryArgs := make([]any, 0, len(dedupKeys)+1)
		deliveryArgs = append(deliveryArgs, args[0])
		deliveryArgs = append(deliveryArgs, args[1:]...)
		if _, err := tx.ExecContext(ctx, `
UPDATE deliveries SET state = 'cancelled', updated_at = ? WHERE state = 'pending'
 AND intent_id IN (SELECT id FROM intents WHERE dedup_key IN (`+placeholders+`))`,
			deliveryArgs...); err != nil {
			return fmt.Errorf("app: cancel deliveries: %w", store.Translate(err))
		}
		return nil
	})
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
	var (
		chatID            int64
		blocked, deletion int
	)
	err := r.db.QueryRowContext(ctx, `SELECT chat_id, blocked, deletion_requested FROM users WHERE id = ?`, int64(userID)).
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
		return r.profileRecipient(ctx, recipient, profileID)
	}
	return r.announcementRecipient(ctx, recipient)
}

// profileRecipient reads the gate state of the profile that owns the intent.
// An inactive, deleted, or foreign profile is reported as not found so the
// intent is cancelled instead of being gated by another profile's state.
func (r *deliveryRecipients) profileRecipient(ctx context.Context, recipient delivery.Recipient, profileID string) (delivery.Recipient, error) {
	var (
		notifications, profileDeletion, emergency int
		dndStart, dndEnd                          sql.NullString
	)
	err := r.db.QueryRowContext(ctx, `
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
func (r *deliveryRecipients) announcementRecipient(ctx context.Context, recipient delivery.Recipient) (delivery.Recipient, error) {
	rows, err := r.db.QueryContext(ctx, `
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

func (s *scheduleValidity) ScheduleUsable(ctx context.Context, profileID string) (bool, error) {
	var region, operator, queue string
	err := s.pipeline.db.QueryRowContext(ctx, `
SELECT region_id, operator_id, queue_key FROM profiles WHERE id = ? AND active = 1`, profileID).
		Scan(&region, &operator, &queue)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("app: load profile scope %s: %w", profileID, store.Translate(err))
	}
	if region == string(alert.MykolaivRegion) {
		// Active or unresolved regional evidence makes every Mykolaiv queue
		// unusable at dispatch, so persisted schedule intents are cancelled
		// instead of retried as a current-state claim. Dnipro is unchanged.
		evidence, err := newEmergencyEvidenceSource(s.pipeline.db, s.pipeline.clock, s.pipeline.thresholds.FetchRecency, s.pipeline.thresholds.MaxPublicationAge).
			forScope(ctx, model.RegionID(region))
		if err != nil {
			return false, err
		}
		if evidence.State != alert.EmergencyClear {
			return false, nil
		}
	}
	snapshots, err := s.pipeline.loadSnapshots(ctx, model.RegionID(region), model.OperatorID(operator), model.QueueKey(queue))
	if err != nil {
		return false, err
	}
	resolver, err := status.New(s.pipeline.clock)
	if err != nil {
		return false, fmt.Errorf("app: build status resolver: %w", err)
	}
	view := resolver.Now(snapshots, model.QueueKey(queue))
	if view.Stale {
		return false, nil
	}
	return view.State == model.StateScheduled || view.State == model.StateNoScheduledOutages, nil
}

// --- Telegram adapters -------------------------------------------------------

type telegramProfiles struct {
	service *profile.Service
	privacy *privacy.Service
	db      *sql.DB
	tx      *sql.Tx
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
	return profileView(view), nil
}

func (t *telegramProfiles) View(ctx context.Context, userID identity.UserID) (telegram.ProfileView, error) {
	view, err := t.service.View(ctx, userID)
	if err != nil {
		return telegram.ProfileView{}, err
	}
	return profileView(view), nil
}

// ActiveProfiles maps the profile service's fixed-order ActiveProfiles read
// onto the schedule-profile contract: canonical slot name, the profile's own
// scope, and its silence state. There is no single-profile fallback; a member
// with no configured profiles gets an empty list.
func (t *telegramProfiles) ActiveProfiles(ctx context.Context, userID identity.UserID) ([]telegram.ScheduleProfile, error) {
	profiles, err := t.service.ActiveProfiles(ctx, userID)
	if err != nil {
		return nil, err
	}
	list := make([]telegram.ScheduleProfile, 0, len(profiles))
	for _, p := range profiles {
		list = append(list, telegram.ScheduleProfile{
			Name: string(p.Name),
			Scope: telegram.Scope{
				Region:   p.Region,
				Operator: p.Operator,
				Queue:    p.Queue,
			},
			Silent: p.Pause.Active,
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
	apply := func(tx *sql.Tx) error {
		var err error
		active, err = t.service.WithTx(tx).RequestDeletion(ctx, userID)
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
	snapshots, resolver, err := t.resolve(ctx, scope)
	if err != nil {
		return telegram.NowView{}, err
	}
	emergency, err := t.emergency(ctx, scope.Region)
	if err != nil {
		return telegram.NowView{}, err
	}
	view := resolver.Now(snapshots, scope.Queue)
	out := nowView(view)
	out.Trust = telegramTrust(status.NowTrust(view, emergency))
	out.RegionName, err = t.regionName(ctx, scope.Region)
	if err != nil {
		return telegram.NowView{}, err
	}
	return out, nil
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
	snapshots, resolver, err := t.resolve(ctx, scope)
	if err != nil {
		return telegram.DayView{}, err
	}
	emergency, err := t.emergency(ctx, scope.Region)
	if err != nil {
		return telegram.DayView{}, err
	}
	view := resolver.Today(snapshots, scope.Queue)
	out := dayView(view)
	out.Trust = telegramTrust(status.DayTrust(view, emergency))
	out.FetchedAt = fetchedAtFor(snapshots, scope.Region, scope.Operator, view.Queue, view.Label)
	return out, nil
}

func (t *telegramStatus) Tomorrow(ctx context.Context, scope telegram.Scope) (telegram.DayView, error) {
	snapshots, resolver, err := t.resolve(ctx, scope)
	if err != nil {
		return telegram.DayView{}, err
	}
	emergency, err := t.emergency(ctx, scope.Region)
	if err != nil {
		return telegram.DayView{}, err
	}
	view := resolver.Tomorrow(snapshots, scope.Queue)
	out := dayView(view)
	out.Trust = telegramTrust(status.DayTrust(view, emergency))
	out.FetchedAt = fetchedAtFor(snapshots, scope.Region, scope.Operator, view.Queue, view.Label)
	return out, nil
}

func (t *telegramStatus) Region(ctx context.Context, region model.RegionID) (telegram.RegionSummary, error) {
	rows, err := t.pipeline.db.QueryContext(ctx, `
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

	snapshots, err := t.pipeline.loadSnapshots(ctx, region, "", "")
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
	for _, group := range summary.Groups {
		converted := telegram.OperatorGroup{Operator: group.Operator, OperatorName: operatorNames[group.Operator]}
		for _, view := range group.Queues {
			queueView := nowView(view)
			queueView.Trust = telegramTrust(status.RegionTrust(view, emergency))
			queueFetched := fetchedAtFor(snapshots, view.Region, view.Operator, view.Queue, summary.Label)
			if !haveSource && view.Source != "" {
				out.Source = view.Source
				out.FetchedAt = queueFetched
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
	evidence, err := newEmergencyEvidenceSource(t.pipeline.db, t.pipeline.clock, t.pipeline.thresholds.FetchRecency, t.pipeline.thresholds.MaxPublicationAge).
		forScope(ctx, region)
	if err != nil {
		return status.EmergencyUnresolved, err
	}
	switch evidence.State {
	case alert.EmergencyActive:
		return status.EmergencyActive, nil
	case alert.EmergencyClear:
		return status.EmergencyClear, nil
	default:
		return status.EmergencyUnresolved, nil
	}
}

func telegramTrust(trust status.Trust) telegram.StatusTrust {
	switch trust {
	case status.TrustEmergency:
		return telegram.TrustEmergency
	case status.TrustHistorical:
		return telegram.TrustHistorical
	case status.TrustUnavailable:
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
	err := t.pipeline.db.QueryRowContext(ctx, `SELECT name FROM regions WHERE id = ?`, string(region)).Scan(&name)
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
	rows, err := t.pipeline.db.QueryContext(ctx, `SELECT id, name FROM operators WHERE region_id = ?`, string(region))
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
	snapshots, err := t.pipeline.loadSnapshots(ctx, scope.Region, scope.Operator, scope.Queue)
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
