package alert

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/identity"
	"energy-mk/internal/schedule/model"
	sharedpresentation "energy-mk/internal/schedule/presentation"
	"energy-mk/internal/schedule/status"
)

// Default evaluation and window parameters. They match the recorded product
// defaults: a 15-minute warning lead, a 15-minute restoration relevance window,
// and quiet hours unset until the user configures them.
const (
	DefaultResolution        = time.Minute
	DefaultLead              = 15 * time.Minute
	DefaultRestorationWindow = 15 * time.Minute
	// DefaultPreWindowOffset is the retired pre-window lead, retained only to
	// validate persisted legacy pre-window payloads.
	DefaultPreWindowOffset = 5 * time.Minute
	DefaultPostWindowGrace = 15 * time.Minute
)

// Config tunes the evaluator. Zero values select the documented defaults.
type Config struct {
	// Resolution is the evaluation cadence. It bounds how long a restoration
	// end may have gone unobserved.
	Resolution time.Duration
	// Lead is the default pre-warning lead when a profile has none.
	Lead time.Duration
	// RestorationWindow is the relevance window after an interval end.
	RestorationWindow time.Duration
	// PostWindowGrace is how long after quiet hours the summary may still be
	// delivered.
	PostWindowGrace time.Duration
	// Source is the active publication source for every region. When both
	// Source and RegionSource are empty the newest snapshot's source is used;
	// snapshots are never mixed across sources.
	Source model.SourceID
	// RegionSource resolves the active publication source per region for a
	// policy that selects different sources in different regions. It takes
	// precedence over Source when region selection is in effect.
	RegionSource func(model.RegionID) model.SourceID
	// BaselineAt is the activation instant after which source data became
	// authoritative. Intervals that started before it never produce a
	// retroactive start or late warning.
	BaselineAt time.Time
}

func (c Config) withDefaults() Config {
	if c.Resolution <= 0 {
		c.Resolution = DefaultResolution
	}
	if c.Lead <= 0 {
		c.Lead = DefaultLead
	}
	if c.RestorationWindow <= 0 {
		c.RestorationWindow = DefaultRestorationWindow
	}
	if c.PostWindowGrace <= 0 {
		c.PostWindowGrace = DefaultPostWindowGrace
	}
	return c
}

// Settings are the profile alert settings consumed by the evaluator.
type Settings struct {
	Lead                time.Duration
	PreWarning          bool
	Start               bool
	Change              bool
	Cancellation        bool
	Restoration         bool
	TomorrowPublication bool
	TomorrowRevision    bool
	// Quiet is nil when the user has configured no quiet-hours window.
	Quiet *QuietWindow
}

// QuietWindow is a recurring daily window in Europe/Kyiv expressed as minutes
// after local midnight. A start greater than the end crosses midnight.
type QuietWindow struct {
	StartMinute int
	EndMinute   int
}

// Pause is the profile's indefinite silence state. Silence has no end instant,
// so no resume time exists and no resume summary is scheduled.
type Pause struct {
	// Active is the stored silence flag.
	Active bool
}

// Profile is the alert evaluator's narrow view of an active profile.
type Profile struct {
	ID     string
	UserID identity.UserID
	ChatID identity.ChatID
	Region model.RegionID
	// RegionLabel is the publishable catalog name for Region. Empty falls back
	// to the neutral RegionFallback; the internal id is never rendered.
	RegionLabel string
	// ProfileLabel is the member-facing fixed-slot command label (Home, Work,
	// Family) resolved from the owning profile row.
	ProfileLabel string
	Operator     model.OperatorID
	Queue        model.QueueKey
	// Source is the active publication source for this profile.
	Source model.SourceID
	// Epoch and Generation are the exact confirmed operator authority the
	// evaluator and batch engine act under.
	Epoch      int64
	Generation int64

	NotificationsEnabled bool
	DeletionRequested    bool

	Settings Settings
	Pause    Pause
}

// ProfileSource supplies the active profiles to evaluate.
type ProfileSource interface {
	ActiveProfiles(ctx context.Context) ([]Profile, error)
}

// ScheduleSource supplies the retained snapshots for one queue. The evaluator
// selects the latest publication per literal date label and never merges
// sources.
type ScheduleSource interface {
	Snapshots(ctx context.Context, queue model.QueueKey) ([]model.Snapshot, error)
}

// Revision is one durable semantic publication revision taken from the
// publication journal. It outlives snapshot replacement, so diffs never lose
// the previous revision when the store keeps only the current one.
type Revision struct {
	Seq            int64
	Digest         string
	State          model.PublicationState
	Stale          bool
	Intervals      []model.Interval
	ObservedAt     time.Time
	PublishedAt    time.Time
	HasPublishedAt bool
}

// usable reports whether a revision may be differenced.
func (r Revision) usable() bool {
	if r.Stale {
		return false
	}
	return r.State == model.StateScheduled || r.State == model.StateNoScheduledOutages
}

// ScopeHistory is one profile scope's durable journal history and activation
// baseline. BaselineAt is the first observation of the baseline revision: the
// instant the active source became authoritative for the scope.
type ScopeHistory struct {
	BaselineSeq int64
	BaselineAt  time.Time
	Revisions   []Revision
}

// RevisionSource supplies durable revision history and per-scope baselines. It
// is optional; without it the evaluator keeps the snapshot-only behavior.
type RevisionSource interface {
	ScopeHistory(ctx context.Context, profile Profile, label string) (ScopeHistory, bool, error)
}

// IntentStore is the evaluator's persistent outbox. Exists reports only the
// states that hold or may hold a delivery promise: a key whose previous attempt
// ended cancelled, expired, failed, blocked, or skipped carries no promise and
// may be reused by a later eligible intent, while an accepted or unresolved
// send keeps its key reserved.
type IntentStore interface {
	Pending(ctx context.Context, user identity.UserID) ([]Intent, error)
	Exists(ctx context.Context, dedupKey string) (bool, error)
	Insert(ctx context.Context, intent Intent) (bool, error)
	Cancel(ctx context.Context, dedupKeys []string) error
}

// EventReserver is an optional IntentStore extension. It reports whether a
// committed accepted (sent) or uncertain decision already exists for the same
// source-neutral semantic subject, independent of the deduplication key. A
// revision that re-keys a warning to a new key therefore never replays an
// event whose earlier key was already accepted or may have been accepted.
// Without it the evaluator keeps deduplication-key-only replay protection.
type EventReserver interface {
	Reserved(ctx context.Context, profileID string, kind Kind, subject string) (bool, error)
}

// RekeyOutcome reports what a PrewarningRekey store did with a revised pending
// prewarning.
type RekeyOutcome int

const (
	// RekeyUnchanged means nothing was written: the row was already current,
	// or it is no longer a pending, unstarted prewarning.
	RekeyUnchanged RekeyOutcome = iota
	// RekeyRefreshed means the pending row was rewritten in place with the
	// revised trigger provenance and payload.
	RekeyRefreshed
	// RekeySuperseded means a committed accepted or uncertain decision already
	// exists for the revised semantic event, so the stale pending row was
	// cancelled instead of re-sending the event.
	RekeySuperseded
)

// PrewarningRekey is an optional IntentStore extension that atomically
// refreshes or cancels a pending prewarning whose trigger provenance changed
// after a schedule revision. It must never revive a terminal row, write after
// a durable send start, or create a second row for the revised event.
type PrewarningRekey interface {
	RekeyPrewarning(ctx context.Context, previous, revised Intent) (RekeyOutcome, error)
}

// StateStore records when the evaluator last ran so restoration alerts can be
// restricted to ends the running service actually observed.
type StateStore interface {
	LastEvaluation(ctx context.Context) (time.Time, bool, error)
	RecordEvaluation(ctx context.Context, at time.Time) error
}

// Report summarises one evaluation run.
type Report struct {
	Profiles  int
	Created   int
	Cancelled int
}

// BoundaryView identifies one dated command-equivalent quiet-hours view.
type BoundaryView struct {
	Profile    Profile
	Start, End time.Time
	DateLabel  string
	Tomorrow   bool
	Pre        bool
}

// BoundaryMaterializer paces, resolves and atomically freezes one view.
type BoundaryMaterializer interface {
	Materialize(context.Context, BoundaryView) error
}

type endCoverage struct {
	at          time.Time
	generation  uint64
	restoration bool
	observed    map[string]observedInterval
}

// Evaluator turns current schedule data into intents.
type Evaluator struct {
	clock    clock.Clock
	kyiv     *time.Location
	resolver *status.Resolver
	cfg      Config
	// observedFrom is the instant this evaluator began observing. A scope
	// whose durable baseline instant is unknown (a migrated, already-advanced
	// watermark) is never replayed before it: the true activation instant is
	// unrecoverable, and journal acceptance or later writes are not substitutes.
	observedFrom       time.Time
	coverage           map[string]endCoverage
	coverageGeneration uint64
	profiles           ProfileSource
	schedules          ScheduleSource
	intents            IntentStore
	reserver           EventReserver
	rekey              PrewarningRekey
	state              StateStore
	batch              *BatchEngine
	boundaries         BoundaryMaterializer
	emergency          EmergencySource
	policyActive       bool
	policySnapshots    []model.Snapshot
	policyEmergency    status.EmergencyState
}

// New builds an evaluator. All collaborators are required.
func New(c clock.Clock, cfg Config, profiles ProfileSource, schedules ScheduleSource, intents IntentStore, state StateStore) (*Evaluator, error) {
	if c == nil {
		return nil, fmt.Errorf("alert: missing clock")
	}
	if profiles == nil {
		return nil, fmt.Errorf("alert: missing profile source")
	}
	if schedules == nil {
		return nil, fmt.Errorf("alert: missing schedule source")
	}
	if intents == nil {
		return nil, fmt.Errorf("alert: missing intent store")
	}
	if state == nil {
		return nil, fmt.Errorf("alert: missing state store")
	}
	kyiv, err := time.LoadLocation(status.KyivZone)
	if err != nil {
		return nil, fmt.Errorf("alert: load %s: %w", status.KyivZone, err)
	}
	resolver, err := status.New(c)
	if err != nil {
		return nil, fmt.Errorf("alert: build status resolver: %w", err)
	}
	evaluator := &Evaluator{
		clock:        c,
		kyiv:         kyiv,
		resolver:     resolver,
		cfg:          cfg.withDefaults(),
		observedFrom: c.Now(),
		coverage:     make(map[string]endCoverage),
		profiles:     profiles,
		schedules:    schedules,
		intents:      intents,
		state:        state,
	}
	// The re-key safety seams are optional: stores without them keep the
	// deduplication-key-only behavior and existing fakes stay valid.
	evaluator.reserver, _ = intents.(EventReserver)
	evaluator.rekey, _ = intents.(PrewarningRekey)
	return evaluator, nil
}

// SetBoundaryMaterializer configures the durable boundary-view producer.
func (e *Evaluator) SetBoundaryMaterializer(materializer BoundaryMaterializer) {
	e.boundaries = materializer
}

// SetBatchEngine attaches the fixed-window digest engine. Without it the
// evaluator keeps the pre-batching behavior.
func (e *Evaluator) SetBatchEngine(batch *BatchEngine) { e.batch = batch }

// NextScheduledEnd returns the earliest future definite end observed during
// this process for a profile that currently permits scheduled-end alerts.
func (e *Evaluator) NextScheduledEnd() time.Time {
	now := e.clock.Now()
	var next time.Time
	for _, coverage := range e.coverage {
		if !coverage.restoration {
			continue
		}
		for _, observation := range coverage.observed {
			iv := observation.interval
			if iv.Certainty == model.CertaintyDefinite && iv.End.After(now) && (next.IsZero() || iv.End.Before(next)) {
				next = iv.End
			}
		}
	}
	return next
}

// Run evaluates every active profile once and records the run instant. A
// failure for one profile does not prevent the others from being evaluated.

// stageFailure labels the evaluation stage that failed. Its Error renders only
// the fixed stage name, never the wrapped cause, which may carry source scope,
// schedule payloads, names, ids, or credentials. Unwrap keeps errors.Is and
// errors.As usable inside the process.
type stageFailure struct {
	stage string
	err   error
}

func (e *stageFailure) Error() string { return e.stage }

func (e *stageFailure) Unwrap() error { return e.err }

// failStage annotates err with a bounded stage label. It returns nil for nil.
func failStage(stage string, err error) error {
	if err == nil {
		return nil
	}
	return &stageFailure{stage: stage, err: err}
}

// labelStage annotates err with a bounded stage label only when the chain
// carries no more specific stage yet. The inner label wins so a per-profile
// failure keeps the exact failing step instead of collapsing to its caller.
func labelStage(stage string, err error) error {
	if err == nil || failureStage(err) != "" {
		return err
	}
	return failStage(stage, err)
}

// failureStage returns the outermost bounded stage label in err's chain, if
// any. The label is a fixed string chosen by this package.
func failureStage(err error) string {
	var stage *stageFailure
	if errors.As(err, &stage) {
		return stage.stage
	}
	return ""
}

// profileFailure is a per-profile evaluation failure rendered with bounded
// context only: the fixed kind, the profile identifier, and an optional fixed
// stage. It deliberately never formats the wrapped cause so a terminating log
// cannot print source scope, message text, names, chat ids, or credentials.
// Unwrap preserves classification for in-process callers.
type profileFailure struct {
	kind      string
	profileID string
	err       error
}

func (e *profileFailure) Error() string {
	if stage := failureStage(e.err); stage != "" {
		return fmt.Sprintf("alert: %s %s: %s", e.kind, e.profileID, stage)
	}
	return fmt.Sprintf("alert: %s %s", e.kind, e.profileID)
}

func (e *profileFailure) Unwrap() error { return e.err }

func (e *Evaluator) Run(ctx context.Context) (Report, error) {
	now := e.clock.Now()
	report := Report{}

	last, lastKnown, err := e.state.LastEvaluation(ctx)
	if err != nil {
		return report, fmt.Errorf("alert: read last evaluation: %w", err)
	}
	profiles, err := e.profiles.ActiveProfiles(ctx)
	if err != nil {
		return report, fmt.Errorf("alert: load profiles: %w", err)
	}
	report.Profiles = len(profiles)
	e.coverageGeneration++

	var errs []error
	if e.batch != nil {
		if err := e.batch.Run(ctx, profiles, now); err != nil {
			errs = append(errs, fmt.Errorf("alert: batch digests: %w", err))
		}
	}

	for _, profile := range profiles {
		if err := e.evaluateProfile(ctx, profile, now, last, lastKnown, &report); err != nil {
			errs = append(errs, &profileFailure{kind: "profile", profileID: profile.ID, err: err})
		}
	}
	for profileID, coverage := range e.coverage {
		if coverage.generation != e.coverageGeneration {
			delete(e.coverage, profileID)
		}
	}
	if err := e.state.RecordEvaluation(ctx, now); err != nil {
		errs = append(errs, fmt.Errorf("alert: record evaluation: %w", err))
	}
	return report, errors.Join(errs...)
}

func (e *Evaluator) evaluateProfile(ctx context.Context, profile Profile, now, lastEval time.Time, lastKnown bool, report *Report) error {
	previousCoverage := e.coverage[profile.ID]
	delete(e.coverage, profile.ID)
	pending, err := e.intents.Pending(ctx, profile.UserID)
	if err != nil {
		return failStage("load pending intents", err)
	}
	mine := ownIntents(profile, pending)

	if profile.DeletionRequested {
		return e.cancelAll(ctx, mine, report)
	}

	emergency, err := e.emergencyEvidence(ctx, profile)
	if err != nil {
		return err
	}
	if !profile.NotificationsEnabled || profile.Pause.Active {
		// Silence suppresses schedule alerts and summaries, but the regional
		// warning is still produced so delivery can apply the profile's
		// emergency-bypass gate for opted-in users.
		if err := e.cancelAll(ctx, mine, report); err != nil {
			return err
		}
		return e.emergencyWarning(ctx, profile, emergency, now, report)
	}
	if err := e.emergencyWarning(ctx, profile, emergency, now, report); err != nil {
		return err
	}
	if e.emergencyBlocks(profile, emergency) {
		// Active regional emergency evidence suppresses every normal Mykolaiv
		// schedule intent, including ones persisted by an earlier poll. Unresolved
		// evidence instead qualifies only the permitted alert family below.
		return e.cancelScheduleIntents(ctx, mine, report)
	}

	snapshots, err := e.schedules.Snapshots(ctx, profile.Queue)
	if err != nil {
		return failStage("load snapshots", err)
	}
	source := e.cfg.Source
	if profile.Source == "" && e.cfg.RegionSource != nil {
		source = e.cfg.RegionSource(profile.Region)
	}
	if source == "" {
		source = snapshotSource(snapshots)
	}
	snapshots = filterSnapshots(snapshots, source, profile.Region, profile.Operator)
	index := newSnapshotIndex(snapshots)
	profile.Source = source
	today := dateLabel(now, e.kyiv)
	tomorrow := shiftLabel(today, 1, e.kyiv)
	histories, err := e.scopeHistories(ctx, profile, today)
	if err != nil {
		return err
	}
	baselines := e.baselines(histories)

	e.policyActive = true
	e.policySnapshots = snapshots
	e.policyEmergency = emergencyDecisionState(profile, e.emergency != nil, emergency)
	defer func() {
		e.policyActive = false
		e.policySnapshots = nil
		e.policyEmergency = ""
	}()
	observed := index.observed(e.kyiv, today)
	e.coverage[profile.ID] = endCoverage{at: now, observed: observed, restoration: profile.Settings.Restoration, generation: e.coverageGeneration}
	if err := e.cancelObsolete(ctx, profile, index, observed, mine, now, report); err != nil {
		return err
	}

	quietInside := false
	var postwindow *quietOccurrence
	if profile.Settings.Quiet != nil {
		quietInside, postwindow = quietMilestones(*profile.Settings.Quiet, now, e.kyiv, e.cfg.PostWindowGrace)
	}

	if quietInside {
		// Quiet hours suppress individual notifications; summaries cover the
		// window boundaries outside it.
		return e.cancelIndividual(ctx, mine, report)
	}

	if e.boundaries != nil && postwindow != nil {
		view := BoundaryView{Profile: profile, Start: postwindow.start, End: postwindow.end, DateLabel: today}
		if err := e.boundaries.Materialize(ctx, view); err != nil {
			return failStage("materialize quiet view", err)
		}
	}

	view := e.resolver.Now(snapshots, profile.Queue)
	if err := e.individualIntents(ctx, profile, index, observed, view, baselines, histories, mine, previousCoverage, now, report); err != nil {
		for id, prior := range previousCoverage.observed {
			current, ok := observed[id]
			if !ok || current.snapshot.Source != prior.snapshot.Source ||
				current.interval.Certainty != prior.interval.Certainty || !current.interval.End.Equal(prior.interval.End) {
				delete(previousCoverage.observed, id)
			}
		}
		previousCoverage.generation = e.coverageGeneration
		e.coverage[profile.ID] = previousCoverage
		return err
	}
	if err := e.tomorrowIntents(ctx, profile, snapshots, index, tomorrow, histories, mine, now, report); err != nil {
		return err
	}

	return nil
}

// ownIntents filters all pending intents down to this profile's schedule
// intents. Announcement or other slices' intents are never touched.
func ownIntents(profile Profile, pending []Intent) []Intent {
	out := make([]Intent, 0, len(pending))
	for _, intent := range pending {
		if intent.ProfileID != profile.ID {
			continue
		}
		if !intent.Kind.Valid() {
			continue
		}
		out = append(out, intent)
	}
	return out
}

func (e *Evaluator) cancelAll(ctx context.Context, pending []Intent, report *Report) error {
	keys := make([]string, 0, len(pending))
	for _, intent := range pending {
		if intent.State == StatePending {
			keys = append(keys, intent.DedupKey)
		}
	}
	return e.cancelKeys(ctx, keys, report)
}

func (e *Evaluator) cancelIndividual(ctx context.Context, pending []Intent, report *Report) error {
	keys := make([]string, 0, len(pending))
	for _, intent := range pending {
		if intent.State == StatePending && intent.Kind.Individual() {
			keys = append(keys, intent.DedupKey)
		}
	}
	return e.cancelKeys(ctx, keys, report)
}

// cancelScheduleIntents cancels pending schedule-derived intents only. The
// regional emergency warning is not schedule-derived and is never cancelled
// here.
func (e *Evaluator) cancelScheduleIntents(ctx context.Context, pending []Intent, report *Report) error {
	keys := make([]string, 0, len(pending))
	for _, intent := range pending {
		if intent.State == StatePending && intent.Kind.ScheduleDerived() {
			keys = append(keys, intent.DedupKey)
		}
	}
	return e.cancelKeys(ctx, keys, report)
}

func (e *Evaluator) cancelKeys(ctx context.Context, keys []string, report *Report) error {
	if len(keys) == 0 {
		return nil
	}
	if err := e.intents.Cancel(ctx, keys); err != nil {
		return failStage("cancel intents", err)
	}
	report.Cancelled += len(keys)
	return nil
}

// cancelObsolete cancels pending intents that expired, lost their interval, or
// whose governing data is no longer fresh and published.
func (e *Evaluator) cancelObsolete(ctx context.Context, profile Profile, index *snapshotIndex, observed map[string]observedInterval, pending []Intent, now time.Time, report *Report) error {
	var keys []string
	for _, intent := range pending {
		if intent.State != StatePending {
			continue
		}
		if intent.Expired(now) {
			keys = append(keys, intent.DedupKey)
			continue
		}
		payload, err := intent.Decode()
		if err != nil {
			keys = append(keys, intent.DedupKey)
			continue
		}
		if !intent.Kind.ScheduleDerived() {
			continue
		}
		label := payload.DateLabel
		if label == "" {
			label = dateLabel(now, e.kyiv)
		}
		state, fresh := index.stateForLabel(label)
		if err := intent.Revalidate(now, state, fresh); err != nil {
			keys = append(keys, intent.DedupKey)
			continue
		}
		switch intent.Kind {
		case KindPrewarning, KindLateWarning, KindStart:
			if payload.Primary == nil {
				continue
			}
			current, ok := observed[payload.Primary.ID]
			if !ok || current.interval.Certainty != model.CertaintyDefinite {
				keys = append(keys, intent.DedupKey)
			}
			if intent.Kind == KindPrewarning && ok && current.interval.Certainty == model.CertaintyDefinite {
				lead := profile.Settings.Lead
				if lead <= 0 {
					lead = e.cfg.Lead
				}
				trigger, _ := prewarningTrigger(current, observed, lead)
				if !trigger.Before(current.interval.Start) ||
					(intent.SemanticSubject != "" && quietCatchup(profile.Settings.Quiet, trigger, now, e.kyiv)) {
					keys = append(keys, intent.DedupKey)
				}
			}
		case KindChange:
			if payload.Primary == nil {
				continue
			}
			if _, ok := observed[payload.Primary.ID]; !ok {
				keys = append(keys, intent.DedupKey)
			}
		}
	}
	return e.cancelKeys(ctx, keys, report)
}

// --- individual alerts ------------------------------------------------------

func (e *Evaluator) individualIntents(ctx context.Context, profile Profile, index *snapshotIndex, observed map[string]observedInterval, view status.NowView, baselines map[string]time.Time, histories map[string]ScopeHistory, pending []Intent, coverage endCoverage, now time.Time, report *Report) error {
	lead := profile.Settings.Lead
	if lead <= 0 {
		lead = e.cfg.Lead
	}
	if err := e.outageIntents(ctx, profile, observed, lead, baselines, histories, pending, now, report); err != nil {
		return err
	}
	// When the journal-backed batch engine is attached it is the single owner
	// of change and cancellation edits: every revision is routed there either
	// as one immediate individual alert or into a digest. Re-diffing snapshots
	// here would create a second, differently keyed intent for the same edit.
	if e.batch == nil {
		if err := e.changeIntents(ctx, profile, index, observed, view, histories, pending, now, report); err != nil {
			return err
		}
	}
	return e.restorationIntents(ctx, profile, index, observed, baselines, coverage, now, report)
}

func (e *Evaluator) outageIntents(ctx context.Context, profile Profile, observed map[string]observedInterval, lead time.Duration, baselines map[string]time.Time, histories map[string]ScopeHistory, pending []Intent, now time.Time, report *Report) error {
	ids := sortedIntervalIDs(observed)
	for _, id := range ids {
		observation := observed[id]
		iv := observation.interval
		if iv.Certainty != model.CertaintyDefinite {
			continue
		}
		item := e.itemOf(iv)
		base := Payload{
			DateLabel:      iv.DateLabel,
			SnapshotDigest: observation.snapshot.Provenance.Digest,
			Source:         observation.snapshot.Source,
		}
		trigger, basis := prewarningTrigger(observation, observed, lead)

		warningKey := prewarningKey(profile, iv.ID)
		combinedKey := lateWarningKey(profile, iv.ID)
		if previous, ok := pendingIntent(pending, warningKey); ok {
			// A schedule revision may move or remove the yellow that defines
			// this warning's trigger. Rewrite the stored trigger provenance in
			// place instead of letting Exists drop the revision.
			if trigger.Before(iv.Start) && now.Before(iv.Start) && now.Before(iv.End) &&
				!quietCatchup(profile.Settings.Quiet, trigger, now, e.kyiv) {
				payload := base
				payload.TriggerBasis = basis
				payload.Primary = &item
				payload.Text = e.renderPrewarning(profile, item, observation)
				revised, allowed, err := e.prepareIntent(profile, KindPrewarning, warningKey, payload, trigger, iv.End, now)
				if err != nil {
					return failStage("build revised prewarning", err)
				}
				if allowed {
					if err := e.revisePrewarning(ctx, previous, revised, now, report); err != nil {
						return err
					}
				}
			}
		}
		// A reservation from an earlier evaluation (or before a restart)
		// keeps its original classification. Neither an ordinary nor a
		// combined warning is replaced by the other kind.
		warned, err := e.exists(ctx, warningKey)
		if err != nil {
			return err
		}
		combinedReserved, err := e.exists(ctx, combinedKey)
		if err != nil {
			return err
		}
		if !warned && !combinedReserved && profile.Settings.PreWarning &&
			trigger.Before(iv.Start) && now.Before(iv.Start) && !now.Before(trigger) && now.Before(iv.End) &&
			!quietCatchup(profile.Settings.Quiet, trigger, now, e.kyiv) {
			publishedAt, publicationKnown := originatingPublication(observation, histories)
			switch classifyWarning(now, trigger, iv.Start, publishedAt, publicationKnown, e.cfg.Resolution) {
			case warningOrdinary:
				payload := base
				payload.TriggerBasis = basis
				payload.Primary = &item
				payload.Text = e.renderPrewarning(profile, item, observation)
				if err := e.enqueue(ctx, profile, KindPrewarning, warningKey, payload, trigger, iv.End, now, report); err != nil {
					return err
				}
			case warningCombined:
				payload := base
				payload.TriggerAt = now
				payload.Primary = &item
				subject, err := intervalSubject(profile, payload)
				if err != nil {
					return failStage("build warning subject", err)
				}
				held, err := e.startHoldsCombined(ctx, profile, subject, pending)
				if err != nil {
					return err
				}
				if held {
					continue
				}
				payload.Text = e.renderLateWarning(profile, item, observation)
				if err := e.enqueue(ctx, profile, KindLateWarning, combinedKey, payload, now, iv.End, now, report); err != nil {
					return err
				}
			}
		}
		if quietCatchup(profile.Settings.Quiet, iv.Start, now, e.kyiv) {
			continue
		}

		baseline := baselines[iv.DateLabel]
		if baseline.IsZero() {
			baseline = e.cfg.BaselineAt
		}
		if !baseline.IsZero() && iv.Start.Before(baseline) {
			continue
		}
		if now.Before(iv.Start) || !now.Before(iv.End) {
			continue
		}
		started, err := e.exists(ctx, startKey(profile, iv.ID))
		if err != nil {
			return err
		}
		if started {
			continue
		}
		scope := base
		scope.Primary = &item
		subject, err := intervalSubject(profile, scope)
		if err != nil {
			return failStage("build interval subject", err)
		}
		hold, err := e.combinedHoldsStart(ctx, profile, combinedKey, subject, pending)
		if err != nil {
			return err
		}
		if hold || !profile.Settings.Start {
			continue
		}
		payload := base
		payload.Primary = &item
		payload.Text = e.renderStart(profile, item, observation)
		if err := e.enqueue(ctx, profile, KindStart, startKey(profile, iv.ID), payload, iv.Start, iv.End, now, report); err != nil {
			return err
		}
	}
	return nil
}

// warningClassification is the evaluation-time decision for one warning
// opportunity. It is derived from timing and provenance, never from queue
// delay or rendered text.
type warningClassification int

const (
	warningNone warningClassification = iota
	warningOrdinary
	warningCombined
)

// classifyWarning selects an ordinary warning inside the configured cadence
// and a combined warning once that cadence or the originating publication was
// missed. The cadence window is inclusive of trigger plus resolution. A known
// publication strictly after the trigger is missed even inside that window;
// an unknown publication leaves cadence as the only signal. No approaching
// warning is selected after the definite start.
func classifyWarning(now, trigger, start, publishedAt time.Time, publicationKnown bool, resolution time.Duration) warningClassification {
	if !trigger.Before(start) || now.Before(trigger) || !now.Before(start) {
		return warningNone
	}
	if now.After(trigger.Add(resolution)) || (publicationKnown && publishedAt.After(trigger)) {
		return warningCombined
	}
	return warningOrdinary
}

// originatingPublication returns the publication instant of the journal
// revision that supplied the interval, when that instant is known. A snapshot
// fetch or evaluation time is never a publication instant; without journal
// evidence the publication is unknown and cadence alone decides.
func originatingPublication(observation observedInterval, histories map[string]ScopeHistory) (time.Time, bool) {
	history, ok := histories[observation.interval.DateLabel]
	if !ok {
		return time.Time{}, false
	}
	revision, ok := currentRevision(history, observation.snapshot.Provenance.Digest)
	if !ok || !revision.HasPublishedAt || revision.PublishedAt.IsZero() {
		return time.Time{}, false
	}
	return revision.PublishedAt, true
}

// intervalSubject returns the source-neutral subject shared by an interval's
// warning and start events.
func intervalSubject(profile Profile, payload Payload) (string, error) {
	if payload.Region == "" {
		payload.Region = profile.Region
	}
	if payload.Operator == "" {
		payload.Operator = profile.Operator
	}
	if payload.Queue == "" {
		payload.Queue = profile.Queue
	}
	return EventSubject(KindLateWarning, payload)
}

// startHoldsCombined reports whether a start for the same semantic interval
// already holds a delivery promise, so a later combined warning is not sent as
// a duplicate. Held and sending states beyond the evaluator's pending/committed
// views are coordinated atomically by the app's cross-source insert guard.
func (e *Evaluator) startHoldsCombined(ctx context.Context, profile Profile, subject string, pending []Intent) (bool, error) {
	reserved, err := e.reservedBy(ctx, profile.ID, KindStart, subject)
	if err != nil {
		return false, err
	}
	if reserved {
		return true, nil
	}
	for _, intent := range pending {
		if intent.Kind == KindStart && intent.SemanticSubject == subject {
			return true, nil
		}
	}
	return false, nil
}

// combinedHoldsStart reports whether a combined warning for the same semantic
// interval still holds a delivery promise. A committed accepted or uncertain
// decision is source-neutral; a pending attempt or a same-source attempt in a
// sending state still reserves its key. A proven non-acceptance releases the
// start.
func (e *Evaluator) combinedHoldsStart(ctx context.Context, profile Profile, key, subject string, pending []Intent) (bool, error) {
	reserved, err := e.reservedBy(ctx, profile.ID, KindLateWarning, subject)
	if err != nil {
		return false, err
	}
	if reserved {
		return true, nil
	}
	for _, intent := range pending {
		if intent.Kind == KindLateWarning && intent.SemanticSubject == subject {
			return true, nil
		}
	}
	return e.exists(ctx, key)
}

// revisePrewarning refreshes a pending prewarning whose trigger provenance or
// rendered facts changed after a revision. It never moves the due instant
// backward into the past (a newly appearing trigger is not backdated) and never
// replays an event with a committed accepted or uncertain decision.
func (e *Evaluator) revisePrewarning(ctx context.Context, previous, revised Intent, now time.Time, report *Report) error {
	if previous.SemanticSubject == "" {
		// Work persisted without a semantic subject predates reliable quiet
		// provenance. The approved cutover exception keeps its existing
		// delivery rules, so a revision never rewrites its bounds.
		return nil
	}
	if previous.NotBefore.Equal(revised.NotBefore) && previous.PayloadHash == revised.PayloadHash &&
		previous.SemanticSubject == revised.SemanticSubject {
		return nil
	}
	if revised.NotBefore.Before(previous.NotBefore) {
		// A revision never backdates an already planned warning. An earlier
		// newly appearing trigger keeps the original planned due instant; only
		// the rendered facts and provenance are refreshed.
		revised.NotBefore = previous.NotBefore
	}
	if e.rekey != nil {
		outcome, err := e.rekey.RekeyPrewarning(ctx, previous, revised)
		if err != nil {
			return failStage("rekey prewarning", err)
		}
		if outcome == RekeySuperseded {
			report.Cancelled++
		}
		return nil
	}
	// Without the atomic seam, cancel and re-create so the stored facts never
	// keep a stale trigger; Insert revives the cancelled key.
	if err := e.cancelKeys(ctx, []string{previous.DedupKey}, report); err != nil {
		return err
	}
	inserted, err := e.intents.Insert(ctx, revised)
	if err != nil {
		return failStage("reinsert prewarning", err)
	}
	if inserted {
		report.Created++
	}
	return nil
}

// pendingIntent returns the pending intent with key, if any.
func pendingIntent(pending []Intent, key string) (Intent, bool) {
	for _, intent := range pending {
		if intent.DedupKey == key && intent.State == StatePending {
			return intent, true
		}
	}
	return Intent{}, false
}

// prewarningTrigger uses only a unique, same-scope immediately preceding
// possible interval; otherwise the configured lead remains authoritative.
func prewarningTrigger(observation observedInterval, observed map[string]observedInterval, lead time.Duration) (time.Time, string) {
	iv := observation.interval
	trigger, basis := iv.Start.Add(-lead), "configured_lead"
	var yellow *model.Interval
	for _, candidate := range observed {
		prev, snapshot := candidate.interval, candidate.snapshot
		if prev.Certainty != model.CertaintyPossible || !prev.End.Equal(iv.Start) ||
			prev.Queue != iv.Queue || snapshot.Queue != observation.snapshot.Queue ||
			snapshot.Source != observation.snapshot.Source || snapshot.Region != observation.snapshot.Region ||
			snapshot.Operator != observation.snapshot.Operator {
			continue
		}
		if yellow != nil {
			return trigger, basis
		}
		yellow = &prev
	}
	if yellow != nil {
		return yellow.Start.Add(5 * time.Minute), "yellow_plus_five"
	}
	return trigger, basis
}

func (e *Evaluator) changeIntents(ctx context.Context, profile Profile, index *snapshotIndex, observed map[string]observedInterval, view status.NowView, histories map[string]ScopeHistory, pending []Intent, now time.Time, report *Report) error {
	horizon := e.relevanceHorizon(view, now)
	todayLabel := dateLabel(now, e.kyiv)
	labels := []string{shiftLabel(todayLabel, -1, e.kyiv), todayLabel}
	if !profile.Settings.Change && !profile.Settings.Cancellation {
		return nil
	}
	for _, label := range labels {
		current, ok := index.latest(label)
		if !ok {
			continue
		}
		var previous model.Snapshot
		var hasPrevious bool
		if history, ok := histories[label]; ok {
			previous, hasPrevious = e.previousRevision(profile, label, current, history)
		} else {
			previous, hasPrevious = index.previous(label)
		}
		observedAt := current.Provenance.FirstObservedAt
		revisionID := ""
		if history, ok := histories[label]; ok {
			if revision, found := currentRevision(history, current.Provenance.Digest); found {
				observedAt = revision.ObservedAt
				if revision.Seq > 0 {
					revisionID = strconv.FormatInt(revision.Seq, 10)
				}
			}
		}
		suppressCatchup := quietCatchup(profile.Settings.Quiet, observedAt, now, e.kyiv)
		if !hasPrevious {
			continue
		}
		changes := status.Diff(previous, current)
		if len(changes) == 0 {
			continue
		}
		for _, change := range changes {
			if !changeRelevant(change, now, horizon) {
				continue
			}
			if change.Kind == status.ChangeRemoved {
				if !profile.Settings.Cancellation || change.Previous == nil {
					continue
				}
				removed := *change.Previous
				if removed.Certainty != model.CertaintyDefinite || !removed.End.After(now) {
					continue
				}
				item := e.itemOf(removed)
				payload := Payload{
					Primary:        &item,
					DateLabel:      removed.DateLabel,
					SnapshotDigest: current.Provenance.Digest,
					Source:         current.Source,
					RevisionID:     revisionID,
					TriggerAt:      observedAt,
					Change:         string(change.Kind),
				}
				payload.Text = e.renderCancellation(profile, item, current)
				if !suppressCatchup {
					if err := e.enqueue(ctx, profile, KindCancellation, cancellationKey(profile, removed.ID), payload, now, removed.End, now, report); err != nil {
						return err
					}
				}
				continue
			}

			if !profile.Settings.Change || change.Interval == nil {
				continue
			}
			next := *change.Interval
			if !changeAlertable(change, next) {
				continue
			}
			item := e.itemOf(next)
			payload := Payload{
				Primary:        &item,
				DateLabel:      next.DateLabel,
				SnapshotDigest: current.Provenance.Digest,
				Source:         current.Source,
				RevisionID:     revisionID,
				TriggerAt:      observedAt,
				Change:         string(change.Kind),
				CertaintyFrom:  certaintyOf(change.Previous),
				CertaintyTo:    next.Certainty,
			}
			if change.Previous != nil {
				prevItem := e.itemOf(*change.Previous)
				payload.Previous = &prevItem
			}
			payload.Text = e.renderChange(profile, payload, current)
			expiry := next.End
			if change.Previous != nil && change.Previous.End.After(expiry) {
				expiry = change.Previous.End
			}
			if !suppressCatchup {
				if err := e.enqueue(ctx, profile, KindChange, changeKey(profile, change.ID), payload, now, expiry, now, report); err != nil {
					return err
				}
			}
			if next.Certainty == model.CertaintyPossible {
				// A now-possible interval must not keep a pending warning or
				// start alert.
				if err := e.cancelKeys(ctx, []string{
					prewarningKey(profile, next.ID),
					lateWarningKey(profile, next.ID),
					startKey(profile, next.ID),
				}, report); err != nil {
					return err
				}
			}
			if err := e.cancelSupersededChanges(ctx, pending, next.ID, change.ID, report); err != nil {
				return err
			}
		}
	}
	return nil
}

func (e *Evaluator) cancelSupersededChanges(ctx context.Context, pending []Intent, intervalID, keepChangeID string, report *Report) error {
	var keys []string
	for _, intent := range pending {
		if intent.State != StatePending || intent.Kind != KindChange {
			continue
		}
		payload, err := intent.Decode()
		if err != nil || payload.Primary == nil {
			continue
		}
		keepKey := changeKey(Profile{ID: intent.ProfileID, Source: payload.Source, Operator: payload.Operator}, keepChangeID)
		if payload.Primary.ID == intervalID && intent.DedupKey != keepKey {
			keys = append(keys, intent.DedupKey)
		}
	}
	return e.cancelKeys(ctx, keys, report)
}

func (e *Evaluator) restorationIntents(ctx context.Context, profile Profile, index *snapshotIndex, observed map[string]observedInterval, baselines map[string]time.Time, coverage endCoverage, now time.Time, report *Report) error {
	if !profile.Settings.Restoration {
		return nil
	}
	last, known, err := e.state.LastEvaluation(ctx)
	if err != nil {
		return failStage("read last evaluation", err)
	}
	if !known {
		return nil
	}
	tolerance := e.cfg.Resolution + e.cfg.Resolution/2
	for _, id := range sortedIntervalIDs(observed) {
		observation := observed[id]
		iv := observation.interval
		if iv.Certainty != model.CertaintyDefinite {
			continue
		}
		if now.Before(iv.End) || !now.Before(iv.End.Add(e.cfg.RestorationWindow)) {
			continue
		}
		if iv.End.Before(e.observedFrom) {
			continue
		}
		if quietCatchup(profile.Settings.Quiet, iv.End, now, e.kyiv) {
			continue
		}
		prior, covered := coverage.observed[id]
		if !covered || coverage.at.After(iv.End) || coverage.at.Before(iv.End.Add(-tolerance)) ||
			prior.snapshot.Source != observation.snapshot.Source || !prior.interval.End.Equal(iv.End) ||
			prior.interval.Certainty != model.CertaintyDefinite {
			continue
		}
		// The service must have been running just before the end; otherwise
		// the end happened during downtime and must not be replayed.
		if last.Before(iv.End.Add(-tolerance)) {
			continue
		}
		// An explicit suspension resets the scope watermark, so the recovery
		// baseline is the instant the source became usable again. An interval
		// whose end is at or before recovery lacks continuous coverage and
		// must not be replayed as a restoration after recovery.
		baseline := baselines[iv.DateLabel]
		if baseline.IsZero() {
			baseline = e.cfg.BaselineAt
		}
		if !baseline.IsZero() && !iv.End.After(baseline) {
			continue
		}
		item := e.itemOf(iv)
		payload := Payload{
			Primary:        &item,
			DateLabel:      iv.DateLabel,
			SnapshotDigest: observation.snapshot.Provenance.Digest,
			Source:         observation.snapshot.Source,
		}
		payload.Text = e.renderRestoration(profile, item, observation.snapshot)
		if err := e.enqueue(ctx, profile, KindRestoration, restorationKey(profile, iv.ID), payload, now, iv.End.Add(e.cfg.RestorationWindow), now, report); err != nil {
			return err
		}
	}
	return nil
}

// --- tomorrow ---------------------------------------------------------------

func (e *Evaluator) tomorrowIntents(ctx context.Context, profile Profile, snapshots []model.Snapshot, index *snapshotIndex, label string, histories map[string]ScopeHistory, pending []Intent, now time.Time, report *Report) error {
	current, ok := index.latest(label)
	if !ok || !freshData(current) {
		return e.cancelTomorrow(ctx, pending, label, report)
	}
	expiry, err := time.ParseInLocation("2006-01-02", label, e.kyiv)
	if err != nil {
		return failStage("parse tomorrow label", err)
	}
	if history, ok := histories[label]; ok {
		return e.journalTomorrowIntents(ctx, profile, snapshots, index, label, history, pending, now, expiry, report)
	}

	previous, hasPrevious := index.previous(label)
	previousPublished := hasPrevious && isPublished(previous)
	observedAt := current.Provenance.FirstObservedAt
	revisionID := ""
	if !previousPublished && profile.Settings.TomorrowPublication {
		// The publication alert is the full /tomorrow coloured timeline,
		// rendered from the shared presentation for tomorrow's resolved day.
		day := e.resolver.Day(snapshots, profile.Queue, label)
		payload := Payload{
			DateLabel:      label,
			SnapshotDigest: current.Provenance.Digest,
			Source:         current.Source,
			TriggerAt:      observedAt,
			RevisionID:     revisionID,
			State:          current.State,
		}
		payload.Intervals = e.itemsOf(current.Intervals)
		parts, err := RenderTomorrowPublication(profile, day, e.kyiv)
		if err != nil {
			return failStage("render tomorrow publication", err)
		}
		if len(parts) == 1 {
			payload.Text = parts[0]
			if err := e.enqueue(ctx, profile, KindTomorrowPublication, tomorrowPublicationKey(profile, label), payload, now, expiry, now, report); err != nil {
				return err
			}
			return nil
		}
		return e.freezePublication(ctx, profile, label, payload, parts, now, expiry, now, report)
	}

	if previousPublished && previous.Provenance.Digest != current.Provenance.Digest && profile.Settings.TomorrowRevision {
		changes := status.Diff(previous, current)
		payload := Payload{
			DateLabel:      label,
			SnapshotDigest: current.Provenance.Digest,
			Source:         current.Source,
			TriggerAt:      observedAt,
			RevisionID:     revisionID,
			State:          current.State,
		}
		payload.Intervals = e.itemsOf(current.Intervals)
		payload.Changes = e.changeNotes(changes)
		payload.Text = e.renderTomorrowRevision(profile, label, current, changes)
		if err := e.cancelOlderTomorrowRevisions(ctx, pending, label, current.Provenance.Digest, report); err != nil {
			return err
		}
		if err := e.enqueue(ctx, profile, KindTomorrowRevision, tomorrowRevisionKey(profile, label, current.Provenance.Digest), payload, now, expiry, now, report); err != nil {
			return err
		}
	}
	return nil
}

// journalTomorrowIntents walks one profile scope's durable publication journal
// in seq order. The first trusted published revision supplies the one
// publication opportunity, and every later distinct semantic revision supplies
// one revision opportunity. Existing intent keys are the per-profile cursor, so
// an unchanged refetch or a restart never replays an earlier occurrence; work
// already accepted or still pending keeps its key and older pending revisions
// are superseded when a newer one is processed.
func (e *Evaluator) journalTomorrowIntents(ctx context.Context, profile Profile, snapshots []model.Snapshot, index *snapshotIndex, label string, history ScopeHistory, pending []Intent, now, expiry time.Time, report *Report) error {
	current, ok := index.latest(label)
	if !ok {
		return nil
	}
	currentRev, found := currentRevision(history, current.Provenance.Digest)
	if !found {
		return nil
	}

	// A committed or still-pending revision key is this scope's own cursor.
	// Never advance another scope's cursor as evidence for this one. Cancelled
	// rows are not promises, so a later eligible revision may reuse their key.
	var publishedAtBaseline bool
	var baselineRevision Revision
	var earlierObservation bool
	for _, revision := range history.Revisions {
		if revision.Seq < history.BaselineSeq {
			earlierObservation = true
			break
		}
	}
	cursor := history.BaselineSeq
	// The baseline revision is the activation boundary, not a new
	// opportunity: when it is already published it is the predecessor of
	// later revisions, but it never emits a publication of its own.
	for _, revision := range history.Revisions {
		if revision.Seq != history.BaselineSeq || !revision.usable() {
			continue
		}
		if isPublishedSnapshotState(revision.State) && !earlierObservation && revision.Seq < currentRev.Seq {
			// The activation observation itself was already published and a
			// later revision followed: it is the predecessor, not a new
			// publication opportunity.
			publishedAtBaseline = true
			baselineRevision = revision
		} else if isPublishedSnapshotState(revision.State) {
			cursor = 0
		}
		break
	}
	for _, revision := range history.Revisions {
		if revision.Seq > currentRev.Seq {
			break
		}
		if revision.Seq < history.BaselineSeq || !revision.usable() {
			continue
		}
		exists, err := e.exists(ctx, tomorrowRevisionKey(profile, label, revision.Digest))
		if err != nil {
			return err
		}
		if exists && revision.Seq > cursor {
			cursor = revision.Seq
		}
	}
	publicationReserved, err := e.exists(ctx, tomorrowPublicationKey(profile, label))
	if err != nil {
		return err
	}
	var previous model.Snapshot
	var previousRevisionKey string
	var previousRevisionNew bool
	published := publicationReserved || publishedAtBaseline
	if publishedAtBaseline {
		previous = e.revisionSnapshot(profile, label, baselineRevision)
	}
	if publicationReserved && !publishedAtBaseline {
		// The one publication occurrence is committed. Skip the revision
		// that produced it and leave later revisions open.
		found := false
		for _, revision := range history.Revisions {
			if revision.Seq <= history.BaselineSeq || !isPublishedSnapshotState(revision.State) {
				continue
			}
			cursor = revision.Seq
			previous = e.revisionSnapshot(profile, label, revision)
			published, found = true, true
			break
		}
		if !found {
			// The baseline revision itself was the publication; nothing in
			// this journal is a later revision yet.
			cursor = currentRev.Seq
			previous = e.revisionSnapshot(profile, label, currentRev)
			published = true
		}
	}
	for _, revision := range history.Revisions {
		if revision.Seq < history.BaselineSeq || revision.Seq > currentRev.Seq || !revision.usable() || revision.Seq <= cursor {
			continue
		}
		revisionSnapshot := e.revisionSnapshot(profile, label, revision)
		if !published {
			day := e.resolver.Day(snapshots, profile.Queue, label)
			payload := Payload{
				DateLabel:      label,
				SnapshotDigest: revision.Digest,
				Source:         profile.Source,
				TriggerAt:      revision.ObservedAt,
				RevisionID:     strconv.FormatInt(revision.Seq, 10),
				State:          revision.State,
			}
			payload.Intervals = e.itemsOf(revision.Intervals)
			parts, err := RenderTomorrowPublication(profile, day, e.kyiv)
			if err != nil {
				return failStage("render tomorrow publication", err)
			}
			if len(parts) == 1 {
				payload.Text = parts[0]
				if err := e.enqueue(ctx, profile, KindTomorrowPublication, tomorrowPublicationKey(profile, label), payload, now, expiry, now, report); err != nil {
					return err
				}
			} else if err := e.freezePublication(ctx, profile, label, payload, parts, now, expiry, now, report); err != nil {
				return err
			}
			published = true
			previous = revisionSnapshot
			continue
		}
		if previous.Provenance.Digest == revision.Digest || !profile.Settings.TomorrowRevision {
			previous = revisionSnapshot
			continue
		}
		changes := status.Diff(previous, revisionSnapshot)
		payload := Payload{
			DateLabel:      label,
			SnapshotDigest: revision.Digest,
			Source:         profile.Source,
			TriggerAt:      revision.ObservedAt,
			RevisionID:     strconv.FormatInt(revision.Seq, 10),
			State:          revision.State,
		}
		payload.Intervals = e.itemsOf(revision.Intervals)
		payload.Changes = e.changeNotes(changes)
		payload.Text = e.renderTomorrowRevision(profile, label, revisionSnapshot, changes)
		if err := e.cancelOlderTomorrowRevisions(ctx, pending, label, revision.Digest, report); err != nil {
			return err
		}
		// An earlier revision inserted in this same pass is not in the
		// snapshot of pending work taken before evaluation. It is still
		// pending work and must be superseded when its successor is processed.
		if previousRevisionKey != "" && (previousRevisionNew || pendingHasKey(pending, previousRevisionKey)) {
			if err := e.cancelKeys(ctx, []string{previousRevisionKey}, report); err != nil {
				return err
			}
		}
		nextKey := tomorrowRevisionKey(profile, label, revision.Digest)
		beforeCreated := report.Created
		if err := e.enqueue(ctx, profile, KindTomorrowRevision, nextKey, payload, now, expiry, now, report); err != nil {
			return err
		}
		previousRevisionKey, previousRevisionNew = nextKey, report.Created > beforeCreated
		previous = revisionSnapshot
	}
	return nil
}

func isPublishedSnapshotState(state model.PublicationState) bool {
	return state == model.StateScheduled || state == model.StateNoScheduledOutages
}

func pendingHasKey(pending []Intent, key string) bool {
	for _, intent := range pending {
		if intent.DedupKey == key && intent.State == StatePending {
			return true
		}
	}
	return false
}

func (e *Evaluator) cancelTomorrow(ctx context.Context, pending []Intent, label string, report *Report) error {
	var keys []string
	for _, intent := range pending {
		if intent.State != StatePending {
			continue
		}
		if intent.Kind != KindTomorrowPublication && intent.Kind != KindTomorrowRevision {
			continue
		}
		payload, err := intent.Decode()
		if err != nil || payload.DateLabel != label {
			continue
		}
		keys = append(keys, intent.DedupKey)
	}
	return e.cancelKeys(ctx, keys, report)
}

func (e *Evaluator) cancelOlderTomorrowRevisions(ctx context.Context, pending []Intent, label, digest string, report *Report) error {
	var keys []string
	for _, intent := range pending {
		if intent.State != StatePending || intent.Kind != KindTomorrowRevision {
			continue
		}
		payload, err := intent.Decode()
		if err != nil || payload.DateLabel != label || payload.SnapshotDigest == digest {
			continue
		}
		keys = append(keys, intent.DedupKey)
	}
	return e.cancelKeys(ctx, keys, report)
}

// --- durable revision history ----------------------------------------------

func (e *Evaluator) scopeHistories(ctx context.Context, profile Profile, today string) (map[string]ScopeHistory, error) {
	source, ok := e.schedules.(RevisionSource)
	if !ok {
		return nil, nil
	}
	out := make(map[string]ScopeHistory, 3)
	labels := []string{shiftLabel(today, -1, e.kyiv), today, shiftLabel(today, 1, e.kyiv)}
	for _, label := range labels {
		history, found, err := source.ScopeHistory(ctx, profile, label)
		if err != nil {
			return nil, failStage("load scope history", err)
		}
		if found {
			out[label] = history
		}
	}
	return out, nil
}

func (e *Evaluator) baselines(histories map[string]ScopeHistory) map[string]time.Time {
	out := make(map[string]time.Time, len(histories))
	for label, history := range histories {
		switch {
		case !history.BaselineAt.IsZero():
			out[label] = history.BaselineAt
		case e.cfg.BaselineAt.IsZero():
			// Migration 009 leaves baseline_at empty when an already-advanced
			// watermark's original observation instant is unrecoverable. Do
			// not fabricate one from journal acceptance or later writes:
			// anchor suppression at this process's observation boundary so an
			// interval already under way is never replayed as a start, late
			// warning, or restoration.
			out[label] = e.observedFrom
		}
	}
	return out
}

func (e *Evaluator) previousRevision(profile Profile, label string, current model.Snapshot, history ScopeHistory) (model.Snapshot, bool) {
	revision, found := currentRevision(history, current.Provenance.Digest)
	if !found {
		return model.Snapshot{}, false
	}
	return e.previousRevisionIn(profile, label, revision, history)
}

// currentRevision returns the journal revision matching the current snapshot.
// A newer journal entry than the snapshot means the evaluator would otherwise
// diff against stale history, so it reports no match.
func currentRevision(history ScopeHistory, digest string) (Revision, bool) {
	if len(history.Revisions) == 0 {
		return Revision{}, false
	}
	latest := history.Revisions[len(history.Revisions)-1]
	if latest.Digest != digest {
		return Revision{}, false
	}
	return latest, true
}

// previousRevisionIn returns the newest usable revision before current that is
// at or after the scope's activation baseline. The baseline revision itself is
// a valid predecessor; revisions before it belong to a different source era
// and never produce a change, cancellation, or revision alert.
func (e *Evaluator) previousRevisionIn(profile Profile, label string, current Revision, history ScopeHistory) (model.Snapshot, bool) {
	var previous Revision
	found := false
	for _, revision := range history.Revisions {
		if revision.Seq >= current.Seq {
			break
		}
		if history.BaselineSeq > 0 && revision.Seq < history.BaselineSeq {
			continue
		}
		if !revision.usable() {
			continue
		}
		previous = revision
		found = true
	}
	if !found {
		return model.Snapshot{}, false
	}
	return e.revisionSnapshot(profile, label, previous), true
}

func (e *Evaluator) revisionSnapshot(profile Profile, label string, revision Revision) model.Snapshot {
	return model.Snapshot{
		Source:    profile.Source,
		Region:    profile.Region,
		Operator:  profile.Operator,
		Queue:     profile.Queue,
		DateLabel: label,
		State:     revision.State,
		Stale:     revision.Stale,
		Intervals: e.revisionIntervals(profile.Queue, label, revision.Intervals),
		Provenance: model.Provenance{
			Source:          string(profile.Source),
			Digest:          revision.Digest,
			FetchedAt:       revision.ObservedAt,
			FirstObservedAt: revision.ObservedAt,
			PublishedAt:     revision.PublishedAt,
			HasPublishedAt:  revision.HasPublishedAt,
		},
	}
}

// revisionIntervals restores scope fields and the deterministic interval
// identity the journal deliberately does not persist.
func (e *Evaluator) revisionIntervals(queue model.QueueKey, label string, windows []model.Interval) []model.Interval {
	out := make([]model.Interval, 0, len(windows))
	for _, window := range windows {
		iv := window
		iv.Queue = queue
		iv.DateLabel = label
		if iv.ID == "" {
			iv.ID = e.intervalIdentity(queue, label, iv.Start, iv.End)
		}
		out = append(out, iv)
	}
	return out
}

func (e *Evaluator) intervalIdentity(queue model.QueueKey, label string, start, end time.Time) string {
	date, err := time.Parse("2006-01-02", label)
	if err != nil {
		return ""
	}
	midnight := time.Date(date.Year(), date.Month(), date.Day(), 0, 0, 0, 0, e.kyiv)
	return fmt.Sprintf("%s/%s/%d-%d", queue, label, int(start.Sub(midnight)/time.Minute), int(end.Sub(midnight)/time.Minute))
}

// --- helpers ----------------------------------------------------------------

func (e *Evaluator) enqueue(ctx context.Context, profile Profile, kind Kind, key string, payload Payload, notBefore, expiresAt, now time.Time, report *Report) error {
	exists, err := e.exists(ctx, key)
	if err != nil {
		return err
	}
	if exists {
		return nil
	}
	intent, allowed, err := e.prepareIntent(profile, kind, key, payload, notBefore, expiresAt, now)
	if err != nil {
		return failStage("build intent", err)
	}
	if !allowed {
		return nil
	}
	// Tomorrow revisions are individually keyed by publication digest. A
	// reservation for an earlier revision of the same date must not suppress a
	// later publication; the deduplication key still suppresses this revision.
	reserved := false
	if kind != KindTomorrowRevision {
		reserved, err = e.eventReserved(ctx, intent)
		if err != nil {
			return err
		}
	}
	if reserved {
		// A committed accepted or uncertain decision already exists for this
		// semantic event under another deduplication key; the revision must
		// not replay it.
		return nil
	}
	inserted, err := e.intents.Insert(ctx, intent)
	if err != nil {
		return failStage("insert intent", err)
	}
	if inserted {
		report.Created++
	}
	return nil
}

// eventReserved asks the optional semantic reservation seam whether an
// accepted or uncertain decision already exists for the intent's event. Stores
// without the seam keep the deduplication-key-only contract.
func (e *Evaluator) eventReserved(ctx context.Context, intent Intent) (bool, error) {
	return e.reservedBy(ctx, intent.ProfileID, intent.Kind, intent.SemanticSubject)
}

// reservedBy queries the optional semantic reservation seam for one kind and
// subject. Stores without the seam keep deduplication-key-only protection.
func (e *Evaluator) reservedBy(ctx context.Context, profileID string, kind Kind, subject string) (bool, error) {
	if e.reserver == nil || subject == "" {
		return false, nil
	}
	reserved, err := e.reserver.Reserved(ctx, profileID, kind, subject)
	if err != nil {
		return false, failStage("check semantic reservation", err)
	}
	return reserved, nil
}

func (e *Evaluator) exists(ctx context.Context, key string) (bool, error) {
	exists, err := e.intents.Exists(ctx, key)
	if err != nil {
		return false, failStage("check intent", err)
	}
	return exists, nil
}

// prepareIntent builds an intent and applies the shared qualification policy
// before it can be enqueued. Qualified decisions permit only the allowlisted
// alert family and freeze the canonical frame into the compact body; every
// other qualified class is suppressed without creating an intent.
func (e *Evaluator) prepareIntent(profile Profile, kind Kind, key string, payload Payload, notBefore, expiresAt, now time.Time) (Intent, bool, error) {
	decision := e.policyDecisionFor(profile, payload)
	intent, err := newIntent(profile, kind, key, payload, notBefore, expiresAt, now)
	if err != nil {
		return Intent{}, false, err
	}
	if decision.Mode != status.ModeQualified {
		return intent, true, nil
	}
	if !QualifiedIntentAllowed(intent, payload, now) {
		return Intent{}, false, nil
	}
	text, err := qualifyAlertText(payload.Text)
	if err != nil {
		return Intent{}, false, nil
	}
	payload.Text = text
	intent, err = newIntent(profile, kind, key, payload, notBefore, expiresAt, now)
	if err != nil {
		return Intent{}, false, err
	}
	intent.Presentation = PresentationEvidence{
		PolicyMode:         decision.Mode,
		PolicyReason:       decision.Reason,
		QualificationFrame: sharedpresentation.QualificationFrameID,
	}
	return intent, true, nil
}

func (e *Evaluator) policyDecisionFor(profile Profile, payload Payload) status.Decision {
	if !e.policyActive {
		return status.Decision{Mode: status.ModeTrusted, Reason: status.QualificationNone}
	}
	label := payload.DateLabel
	if label == "" {
		label = dateLabel(e.clock.Now(), e.kyiv)
	}
	day := e.resolver.Day(e.policySnapshots, profile.Queue, label)
	return status.DayDecision(day, e.policyEmergency)
}

func (e *Evaluator) itemOf(iv model.Interval) Item {
	return Item{
		ID:         iv.ID,
		Start:      iv.Start.UTC(),
		End:        iv.End.UTC(),
		StartLocal: iv.Start.In(e.kyiv).Format("15:04"),
		EndLocal:   iv.End.In(e.kyiv).Format("15:04"),
		Certainty:  iv.Certainty,
	}
}

func (e *Evaluator) itemsOf(intervals []model.Interval) []Item {
	items := make([]Item, 0, len(intervals))
	sorted := append([]model.Interval(nil), intervals...)
	sort.Slice(sorted, func(i, j int) bool {
		if !sorted[i].Start.Equal(sorted[j].Start) {
			return sorted[i].Start.Before(sorted[j].Start)
		}
		return sorted[i].End.Before(sorted[j].End)
	})
	for _, iv := range sorted {
		items = append(items, e.itemOf(iv))
	}
	return items
}

func (e *Evaluator) itemFromView(view *status.IntervalView) *Item {
	if view == nil {
		return nil
	}
	item := e.itemOf(view.Interval)
	return &item
}

func (e *Evaluator) changeNotes(changes []status.Change) []ChangeNote {
	notes := make([]ChangeNote, 0, len(changes))
	for _, change := range changes {
		note := ChangeNote{Kind: string(change.Kind)}
		iv := change.Interval
		if iv == nil {
			iv = change.Previous
		}
		if iv == nil {
			continue
		}
		note.DateLabel = iv.DateLabel
		note.Start = iv.Start.UTC()
		note.End = iv.End.UTC()
		note.StartLocal = iv.Start.In(e.kyiv).Format("15:04")
		note.EndLocal = iv.End.In(e.kyiv).Format("15:04")
		note.Certainty = iv.Certainty
		notes = append(notes, note)
	}
	return notes
}

func (e *Evaluator) relevanceHorizon(view status.NowView, now time.Time) time.Time {
	horizon := now
	consider := func(item *status.IntervalView) {
		if item != nil && item.End.After(horizon) {
			horizon = item.End
		}
	}
	consider(view.Current)
	consider(view.PossibleCurrent)
	consider(view.Next)
	consider(view.NextPossible)
	if horizon.Equal(now) {
		horizon = now.Add(e.cfg.Lead)
	}
	return horizon
}

func changeRelevant(change status.Change, now, horizon time.Time) bool {
	start, end := changeSpan(change)
	if start.IsZero() || end.IsZero() {
		return false
	}
	return start.Before(horizon) && end.After(now)
}

func changeSpan(change status.Change) (time.Time, time.Time) {
	var start, end time.Time
	for _, iv := range []*model.Interval{change.Previous, change.Interval} {
		if iv == nil {
			continue
		}
		if start.IsZero() || iv.Start.Before(start) {
			start = iv.Start
		}
		if end.IsZero() || iv.End.After(end) {
			end = iv.End
		}
	}
	return start, end
}

func changeAlertable(change status.Change, next model.Interval) bool {
	switch change.Kind {
	case status.ChangeAdded:
		return next.Certainty == model.CertaintyDefinite
	case status.ChangeCertainty:
		return true
	case status.ChangeRescheduled:
		if next.Certainty == model.CertaintyDefinite {
			return true
		}
		return change.Previous != nil && change.Previous.Certainty == model.CertaintyDefinite
	default:
		return false
	}
}

func certaintyOf(iv *model.Interval) model.Certainty {
	if iv == nil {
		return ""
	}
	return iv.Certainty
}
