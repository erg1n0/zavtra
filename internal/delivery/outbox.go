// Package delivery provides the single durable outbox for asynchronous bot
// messages, plus announcement fan-out, pacing, and delivery-record retention.
//
// Every asynchronous message is persisted as an intent with a unique
// deduplication key before any send. The outbox is restart-safe, orders
// deliveries per user and chat, records every attempt, and treats any outcome
// Telegram may already have accepted as terminal `uncertain`. Because the Bot
// API has no idempotency key, the guarantee is at most one accepted message
// per deduplication key, never exactly once.
package delivery

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"syscall"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/clock"
	"energy-mk/internal/identity"
	"energy-mk/internal/logging"
	"energy-mk/internal/store"
	"energy-mk/internal/telegram"
)

// DB is the subset of database/sql used by this package. *sql.DB satisfies it.
type DB interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	BeginTx(ctx context.Context, opts *sql.TxOptions) (*sql.Tx, error)
}

// SendRequest is one outgoing Telegram message. Text is never logged.
type SendRequest struct {
	ChatID identity.ChatID
	// Kind is the persisted intent kind. The Telegram adapter uses it only to
	// normalize historical alert copy; empty means no normalization.
	Kind                string
	Text                string
	DisableNotification bool
}

// SendResult reports an accepted message.
type SendResult struct {
	MessageID int64
}

// Sender delivers one message. It must return a *SendError that classifies the
// outcome; any other error is treated as ambiguous. The Telegram adapter maps
// Bot API responses and transport failures onto the classification helpers.
type Sender interface {
	Send(ctx context.Context, req SendRequest) (SendResult, error)
}

// EnqueueRequest is one persisted delivery intent. Key is the deterministic
// deduplication key that bounds accepted messages.
type EnqueueRequest struct {
	Key         string
	UserID      identity.UserID
	ChatID      identity.ChatID
	ProfileID   string
	Kind        string
	Text        string
	PayloadHash string
	NotBefore   time.Time
	ExpiresAt   time.Time
	// PlannedFacts contains the producer's immutable evaluation snapshot.
	// Nil retains the legacy version-0 path until that producer is migrated.
	PlannedFacts *store.PlannedFacts

	// RequiresFreshSchedule revalidates schedule-derived intents at dispatch.
	RequiresFreshSchedule bool
	// Quiet selects suppression (alerts) or deferral (announcements).
	Quiet QuietAction
	// Emergency allows bypassing quiet hours and pause for opted-in users.
	Emergency bool
	// AnnouncementID links the intent to a fan-out ledger row.
	AnnouncementID      string
	DisableNotification bool
}

// EnqueueResult reports persistence and duplicate suppression.
type EnqueueResult struct {
	IntentID  string
	Duplicate bool
}

// Config controls the outbox runtime. Zero values are replaced by defaults.
type Config struct {
	Workers            int
	BatchSize          int
	PollInterval       time.Duration
	SendTimeout        time.Duration
	ClaimTTL           time.Duration
	MaxAttempts        int
	RetryBase          time.Duration
	RetryMax           time.Duration
	GlobalPerSecond    float64
	ChatPerSecond      float64
	Location           *time.Location
	Retention          time.Duration
	AggregateRetention time.Duration
}

// DefaultConfig returns the approved delivery defaults.
func DefaultConfig() Config {
	return Config{
		Workers:            2,
		BatchSize:          50,
		PollInterval:       500 * time.Millisecond,
		SendTimeout:        20 * time.Second,
		ClaimTTL:           2 * time.Minute,
		MaxAttempts:        5,
		RetryBase:          2 * time.Second,
		RetryMax:           time.Minute,
		GlobalPerSecond:    25,
		ChatPerSecond:      1,
		Location:           kyivLocation(),
		Retention:          180 * 24 * time.Hour,
		AggregateRetention: 730 * 24 * time.Hour,
	}
}

func kyivLocation() *time.Location {
	location, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		return time.UTC
	}
	return location
}

func (c Config) normalized() Config {
	defaults := DefaultConfig()
	if c.Workers <= 0 {
		c.Workers = defaults.Workers
	}
	if c.BatchSize <= 0 {
		c.BatchSize = defaults.BatchSize
	}
	if c.PollInterval <= 0 {
		c.PollInterval = defaults.PollInterval
	}
	if c.SendTimeout <= 0 {
		c.SendTimeout = defaults.SendTimeout
	}
	if c.ClaimTTL <= 0 {
		c.ClaimTTL = defaults.ClaimTTL
	}
	if c.MaxAttempts <= 0 {
		c.MaxAttempts = defaults.MaxAttempts
	}
	if c.RetryBase <= 0 {
		c.RetryBase = defaults.RetryBase
	}
	if c.RetryMax <= 0 {
		c.RetryMax = defaults.RetryMax
	}
	if c.RetryMax < c.RetryBase {
		c.RetryMax = c.RetryBase
	}
	if c.Location == nil {
		c.Location = defaults.Location
	}
	if c.Retention <= 0 {
		c.Retention = defaults.Retention
	}
	if c.AggregateRetention <= 0 {
		c.AggregateRetention = defaults.AggregateRetention
	}
	return c
}

// BoundaryVerdict is the send-start revalidation outcome for a frozen quiet
// view. Eligible means the frozen view still holds. Superseded means newer
// schedule evidence replaced the revisions the attempt was frozen against, so
// the attempt is obsolete and terminates as cancelled instead of being
// suppressed as ineligible.
type BoundaryVerdict struct {
	Eligible   bool
	Superseded bool
}

// BoundaryGuard revalidates a frozen quiet view in the send-start transaction.
type BoundaryGuard interface {
	CheckBoundary(context.Context, *sql.Tx, BoundaryRequest) (BoundaryVerdict, error)
}

type BoundaryRequest struct {
	UserID                       identity.UserID
	ChatID                       identity.ChatID
	ProfileID, SourceID, Payload string
	Now                          time.Time
}

// Options configures an Outbox.
type Options struct {
	Clock          clock.Clock
	Sender         Sender
	Recipients     RecipientState
	Schedule       ScheduleValidity
	StrictSchedule StrictScheduleValidity
	AttemptStatus  AttemptStatusRenderer
	Batch          BatchHook
	Boundary       BoundaryGuard
	Digests        DigestFreshness
	Publications   PublicationFreshness
	Timelines      TimelineHook
	Logger         *slog.Logger
	// Diagnostics carries worker-loop faults that are not delivery lifecycle
	// records. Delivery lifecycle logs may be routed through a filtering sink,
	// so a pass failure logged there could disappear. Nil inherits Logger.
	Diagnostics *slog.Logger
	Config      Config
	Pacer       Pacer
	Owner       string
	Jitter      func() float64
}

// Outbox is the durable delivery path.
type Outbox struct {
	db             DB
	clock          clock.Clock
	sender         Sender
	recipients     RecipientState
	schedule       ScheduleValidity
	strictSchedule StrictScheduleValidity
	attemptStatus  AttemptStatusRenderer
	batch          BatchHook
	boundary       BoundaryGuard
	digests        DigestFreshness
	publications   PublicationFreshness
	timelines      TimelineHook
	log            *slog.Logger
	diag           *slog.Logger
	cfg            Config
	pacer          Pacer
	owner          string
	jitter         func() float64
	refreshes      *scheduleRefreshCoordinator
	owners         *ownerGuard
	ownerOnce      sync.Once
}

// NewOutbox validates collaborators and returns an outbox.
func NewOutbox(db DB, opts Options) (*Outbox, error) {
	if db == nil {
		return nil, fmt.Errorf("delivery: nil database")
	}
	if opts.Sender == nil {
		return nil, fmt.Errorf("delivery: nil sender")
	}
	if opts.Recipients == nil {
		return nil, fmt.Errorf("delivery: nil recipient state")
	}
	now := opts.Clock
	if now == nil {
		now = clock.SystemClock{}
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	cfg := opts.Config.normalized()
	diagnostics := opts.Diagnostics
	if diagnostics == nil {
		diagnostics = logger
	}
	owner := opts.Owner
	if owner == "" {
		owner = "delivery-worker"
	}
	pacer := opts.Pacer
	if pacer == nil {
		pacer = NewPacer(PacerOptions{
			GlobalPerSecond: cfg.GlobalPerSecond,
			ChatPerSecond:   cfg.ChatPerSecond,
			Now:             now.Now,
		})
	}
	jitter := opts.Jitter
	if jitter == nil {
		jitter = randFloat
	}
	return &Outbox{
		db:             db,
		clock:          now,
		sender:         opts.Sender,
		recipients:     opts.Recipients,
		schedule:       opts.Schedule,
		strictSchedule: opts.StrictSchedule,
		attemptStatus:  opts.AttemptStatus,
		batch:          opts.Batch,
		boundary:       opts.Boundary,
		digests:        opts.Digests,
		publications:   opts.Publications,
		timelines:      opts.Timelines,
		log:            logger,
		diag:           diagnostics,
		cfg:            cfg,
		pacer:          pacer,
		owner:          owner,
		jitter:         jitter,
		refreshes:      newScheduleRefreshCoordinator(),
		owners:         newOwnerGuard(),
	}, nil
}

// intentPayload is the persisted JSON body of an intent. Message text lives
// only here and is never logged.
type intentPayload struct {
	Text                  string      `json:"text"`
	RequiresFreshSchedule bool        `json:"requires_fresh_schedule,omitempty"`
	Quiet                 QuietAction `json:"quiet,omitempty"`
	Emergency             bool        `json:"emergency,omitempty"`
	AnnouncementID        string      `json:"announcement_id,omitempty"`
	DisableNotification   bool        `json:"disable_notification,omitempty"`
	// BatchID binds a fixed-window digest intent to its generation.
	BatchID int64 `json:"batch_id,omitempty"`
	// FrozenRoot is the root intent id (for example the accepted batch:<id>
	// digest root) a frozen continuation part belongs to. Send-start
	// freshness checks compare against its creation.
	FrozenRoot string `json:"frozen_root,omitempty"`
	// Primary and Presentation carry the semantic interval and the versioned
	// variant evidence needed for the final approaching-vs-current decision.
	// They mirror the alert payload and are never rewritten by delivery.
	Primary      *alert.Item                `json:"primary,omitempty"`
	Presentation alert.PresentationEvidence `json:"presentation,omitempty"`
	// Frozen identity fields, persisted by the app bridge on frozen
	// continuation parts and decoded here for send-start freshness checks.
	// They are diagnostic and identity inputs only; delivery never writes
	// them back.
	Region         string `json:"region,omitempty"`
	Operator       string `json:"operator,omitempty"`
	Queue          string `json:"queue,omitempty"`
	DateLabel      string `json:"date_label,omitempty"`
	SnapshotDigest string `json:"snapshot_digest,omitempty"`
	Source         string `json:"source,omitempty"`
}

func (p intentPayload) encode() (string, error) {
	encoded, err := json.Marshal(p)
	if err != nil {
		return "", fmt.Errorf("encode intent payload: %w", err)
	}
	return string(encoded), nil
}

func decodePayload(raw string) (intentPayload, error) {
	var payload intentPayload
	if raw == "" {
		return payload, fmt.Errorf("empty intent payload")
	}
	if err := json.Unmarshal([]byte(raw), &payload); err != nil {
		return intentPayload{}, fmt.Errorf("decode intent payload: %w", err)
	}
	return payload, nil
}

func validateEnqueue(request EnqueueRequest) (EnqueueRequest, error) {
	if strings.TrimSpace(request.Key) == "" {
		return request, fmt.Errorf("delivery: empty deduplication key")
	}
	if strings.TrimSpace(request.Kind) == "" {
		return request, fmt.Errorf("delivery: empty intent kind")
	}
	if strings.TrimSpace(request.Text) == "" {
		return request, fmt.Errorf("delivery: empty message text")
	}
	if !request.UserID.Valid() {
		return request, fmt.Errorf("delivery: invalid user id")
	}
	if !request.ChatID.Valid() {
		return request, fmt.Errorf("delivery: invalid chat id")
	}
	if request.Quiet == "" {
		request.Quiet = QuietSuppress
	}
	if !request.Quiet.Valid() {
		return request, fmt.Errorf("delivery: unknown quiet action %q", request.Quiet)
	}
	if request.ExpiresAt.IsZero() {
		return request, fmt.Errorf("delivery: missing intent expiry")
	}
	if request.ExpiresAt.Before(request.NotBefore) {
		return request, fmt.Errorf("delivery: intent expiry precedes not-before")
	}
	return request, nil
}

// Enqueue persists an intent and its delivery row in one transaction. Duplicate
// keys leave the existing intent and its diagnostic facts untouched.
func (o *Outbox) Enqueue(ctx context.Context, request EnqueueRequest) (EnqueueResult, error) {
	request, err := validateEnqueue(request)
	if err != nil {
		return EnqueueResult{}, err
	}
	now := o.now()
	if request.NotBefore.IsZero() {
		request.NotBefore = now
	}
	payload, err := intentPayload{
		Text:                  request.Text,
		RequiresFreshSchedule: request.RequiresFreshSchedule,
		Quiet:                 request.Quiet,
		Emergency:             request.Emergency,
		AnnouncementID:        request.AnnouncementID,
		DisableNotification:   request.DisableNotification,
	}.encode()
	if err != nil {
		return EnqueueResult{}, err
	}
	intentID, err := newID()
	if err != nil {
		return EnqueueResult{}, err
	}
	deliveryID, err := newID()
	if err != nil {
		return EnqueueResult{}, err
	}
	result := EnqueueResult{IntentID: intentID}
	transactionErr := store.WithTx(ctx, o.sqlDB(), func(tx *sql.Tx) error {
		if request.PlannedFacts != nil {
			duplicate, err := store.InsertPlannedIntentTx(ctx, tx, request.Key, store.FrozenIntent{
				IntentID: intentID, DeliveryID: deliveryID,
				UserID: int64(request.UserID), ChatID: int64(request.ChatID),
				ProfileID: request.ProfileID, Kind: request.Kind, Payload: payload,
				PayloadHash: request.PayloadHash, NotBefore: request.NotBefore.UTC().Format(time.RFC3339Nano),
				ExpiresAt: formatTime(request.ExpiresAt), CreatedAt: formatTime(now),
			}, *request.PlannedFacts)
			if err != nil {
				return err
			}
			result.Duplicate = duplicate
			if duplicate {
				if err := tx.QueryRowContext(ctx, `SELECT id FROM intents WHERE dedup_key = ?`, request.Key).Scan(&result.IntentID); err != nil {
					return fmt.Errorf("read duplicate intent: %w", store.Translate(err))
				}
			}
			return nil
		}
		inserted, err := tx.ExecContext(ctx, `
INSERT INTO intents(id,dedup_key,user_id,profile_id,kind,payload,payload_hash,state,not_before,expires_at,created_at,updated_at)
VALUES (?,?,?,?,?,?,?,'pending',?,?,?,?)
ON CONFLICT(dedup_key) DO NOTHING`,
			intentID, request.Key, int64(request.UserID), nullableString(request.ProfileID), request.Kind,
			payload, request.PayloadHash, request.NotBefore.UTC().Format(time.RFC3339Nano), formatTime(request.ExpiresAt),
			formatTime(now), formatTime(now))
		if err != nil {
			return fmt.Errorf("insert intent: %w", store.Translate(err))
		}
		affected, err := inserted.RowsAffected()
		if err != nil {
			return fmt.Errorf("count inserted intents: %w", err)
		}
		if affected == 0 {
			result.Duplicate = true
			if err := tx.QueryRowContext(ctx, `SELECT id FROM intents WHERE dedup_key = ?`, request.Key).Scan(&result.IntentID); err != nil {
				return fmt.Errorf("read duplicate intent: %w", store.Translate(err))
			}
			return nil
		}
		if _, err := tx.ExecContext(ctx, `
INSERT INTO deliveries(id,intent_id,user_id,chat_id,state,created_at,updated_at)
VALUES (?,?,?,?,'pending',?,?)`,
			deliveryID, intentID, int64(request.UserID), int64(request.ChatID), formatTime(now), formatTime(now)); err != nil {
			return fmt.Errorf("insert delivery: %w", store.Translate(err))
		}
		return nil
	})
	if transactionErr != nil {
		return EnqueueResult{}, transactionErr
	}
	return result, nil
}

// Cancel suppresses a pending intent by key. An in-flight send cannot be
// recalled and is left to finish.
func (o *Outbox) Cancel(ctx context.Context, key string) (bool, error) {
	return o.cancelWhere(ctx, `dedup_key = ?`, key)
}

// CancelUser cancels every pending intent for one user.
func (o *Outbox) CancelUser(ctx context.Context, userID identity.UserID) (int, error) {
	return o.cancelPending(ctx, `user_id = ?`, int64(userID))
}

func (o *Outbox) cancelWhere(ctx context.Context, where string, args ...any) (bool, error) {
	count, err := o.cancelPending(ctx, where, args...)
	return count > 0, err
}

// cancelPending cancels the pending intents matching the intent predicate and
// their unsent deliveries. An in-flight send is left to complete. Each intent
// is cancelled in its own transaction that also closes its digest generation,
// so a claim that wins the pending→cancelled transition leaves both the
// delivery and its generation untouched.
func (o *Outbox) cancelPending(ctx context.Context, where string, args ...any) (int, error) {
	rows, err := o.db.QueryContext(ctx, `SELECT id, dedup_key, kind FROM intents WHERE state='pending' AND `+where, args...)
	if err != nil {
		return 0, fmt.Errorf("find cancellable intents: %w", store.Translate(err))
	}
	type candidate struct {
		id   string
		key  string
		kind string
	}
	var candidates []candidate
	for rows.Next() {
		var entry candidate
		if err := rows.Scan(&entry.id, &entry.key, &entry.kind); err != nil {
			rows.Close()
			return 0, fmt.Errorf("scan cancellable intent: %w", err)
		}
		candidates = append(candidates, entry)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, fmt.Errorf("iterate cancellable intents: %w", err)
	}
	rows.Close()
	count := 0
	for _, entry := range candidates {
		cancelled, err := o.cancelCandidate(ctx, entry.id, entry.key, entry.kind, "cancelled_at_dispatch")
		if err != nil {
			return count, err
		}
		if cancelled {
			count++
		}
	}
	return count, nil
}

// cancelCandidate cancels one still-pending intent, its unsent delivery, and
// its ledger row, and closes its digest generation in the same transaction. A
// claim that changed the intent state after the candidate scan makes the
// guarded transition match no row, so nothing, including the generation, is
// touched.
func (o *Outbox) cancelCandidate(ctx context.Context, intentID, key, kind string, reason store.ReasonCode) (bool, error) {
	nowText := formatTime(o.now())
	cancelled := false
	var deliveryID string
	var successors frozenCancellation
	err := o.withTx(ctx, func(tx *sql.Tx) error {
		update, err := tx.ExecContext(ctx, `UPDATE intents SET state='cancelled', updated_at=? WHERE id=? AND state='pending' AND send_started_at IS NULL AND EXISTS (SELECT 1 FROM deliveries WHERE intent_id=intents.id AND state='pending')`, nowText, intentID)
		if err != nil {
			return fmt.Errorf("cancel intent: %w", store.Translate(err))
		}
		affected, err := update.RowsAffected()
		if err != nil {
			return fmt.Errorf("count cancelled intent: %w", err)
		}
		if affected == 0 {
			return nil
		}
		err = tx.QueryRowContext(ctx, `UPDATE deliveries SET state='cancelled', diagnostic_version=1, terminal_at=?, terminal_reason_code=?, terminal_description_version=1, retry_disposition='not_retryable_before_send', claimed_by=NULL, claimed_until=NULL, next_attempt_at=NULL, updated_at=? WHERE intent_id=? AND state='pending' RETURNING id`, nowText, string(reason), nowText, intentID).Scan(&deliveryID)
		if err != nil {
			return fmt.Errorf("cancel delivery: %w", store.Translate(err))
		}
		if _, err := tx.ExecContext(ctx, `UPDATE announcement_recipients SET state='cancelled', updated_at=? WHERE intent_id=? AND state='pending'`, nowText, intentID); err != nil {
			return fmt.Errorf("cancel announcement ledger row: %w", store.Translate(err))
		}
		if err := o.closeBatchKey(ctx, tx, key, "cancelled"); err != nil {
			return err
		}
		// A cancel is provably unsent, so a held duplicate waiting on this
		// intent is released to normal gating instead of staying stuck.
		if _, err := o.resolveHeldIntents(ctx, tx, intentID, "cancelled"); err != nil {
			return err
		}
		// An explicit cancellation of a frozen part is a predecessor
		// terminal outcome: later parts of the same ordered group are
		// cancelled in this same transaction.
		successors, err = o.cancelFrozenSuccessors(ctx, tx, claimed{Key: key, Kind: kind}, "cancelled")
		if err != nil {
			return err
		}
		cancelled = true
		return nil
	})
	if err != nil {
		return false, err
	}
	if cancelled {
		o.emitTerminalSkip(ctx, claimed{DeliveryID: deliveryID, Kind: kind}, 0, "cancelled", string(reason))
	}
	_ = o.drainFrozenSuccessors(ctx, successors)
	return cancelled, nil
}

func (o *Outbox) sqlDB() *sql.DB {
	if db, ok := o.db.(*sql.DB); ok {
		return db
	}
	return nil
}

// withTx runs a transaction when the concrete DB supports database/sql
// transactions; otherwise the callback receives nil and must use Exec/Query
// directly.
func (o *Outbox) withTx(ctx context.Context, fn func(*sql.Tx) error) error {
	ctx, buffer := withClosureBuffer(ctx)
	var err error
	if db := o.sqlDB(); db != nil {
		err = store.WithTx(ctx, db, fn)
	} else {
		err = fn(nil)
	}
	if err != nil {
		return err
	}
	o.flushClosures(ctx, buffer)
	return nil
}

// Counts is the administrative delivery-state summary.
type Counts struct {
	Pending   int
	InFlight  int
	Sent      int
	Failed    int
	Uncertain int
	Cancelled int
	Skipped   int
	Blocked   int
}

// Stats returns delivery counts by state.
func (o *Outbox) Stats(ctx context.Context) (Counts, error) {
	rows, err := o.db.QueryContext(ctx, `SELECT state, COUNT(*) FROM deliveries GROUP BY state`)
	if err != nil {
		return Counts{}, fmt.Errorf("count deliveries: %w", err)
	}
	defer rows.Close()
	var counts Counts
	for rows.Next() {
		var state string
		var count int
		if err := rows.Scan(&state, &count); err != nil {
			return Counts{}, fmt.Errorf("scan delivery count: %w", err)
		}
		switch state {
		case "pending":
			counts.Pending = count
		case "in_flight":
			counts.InFlight = count
		case "sent":
			counts.Sent = count
		case "failed":
			counts.Failed = count
		case "uncertain":
			counts.Uncertain = count
		case "cancelled":
			counts.Cancelled = count
		case "skipped":
			counts.Skipped = count
		case "blocked":
			counts.Blocked = count
		}
	}
	if err := rows.Err(); err != nil {
		return Counts{}, fmt.Errorf("iterate delivery counts: %w", err)
	}
	return counts, nil
}

// claimed is one delivery selected for an attempt.
type claimed struct {
	DeliveryID string
	IntentID   string
	Key        string
	SourceID   string
	// SourceEpoch is the activation epoch recorded when the intent was
	// created. Send-start may commit only while it matches the durable
	// activation epoch.
	SourceEpoch int64
	UserID      identity.UserID
	ChatID      identity.ChatID
	ProfileID   string
	Kind        string
	// ClaimToken is the unique identity of this claim, stored in
	// deliveries.claimed_by. It guards every write that must only settle the
	// claim this worker took, so a same-worker reclaim cannot be mistaken for
	// the earlier claim.
	ClaimToken string
	RawPayload string
	Payload    intentPayload
	NotBefore  time.Time
	ExpiresAt  time.Time
	sendErr    error
}

// Result describes one processed delivery.
type Result struct {
	IntentKey     string
	State         string
	Attempts      int
	Class         Class
	Reason        string
	Failure       ScheduleFailure
	Retried       bool
	DeferredUntil time.Time
}

// Batch summarises one ProcessOnce pass.
type Batch struct {
	Processed  int
	Sent       int
	Retried    int
	Uncertain  int
	Failed     int
	Suppressed int
	Deferred   int
}

// ProcessOnce dispatches up to BatchSize due deliveries in deterministic
// order. It is the seam used by tests and by serialized callers of the outbox.
//
// When called directly and the context is already cancelled before a claim,
// ProcessOnce cancels unclaimed continuation parts of ordered frozen groups
// before returning. Run's workers use processOnce without that cleanup so it
// cannot race a send from another worker; Run performs it after every worker
// has stopped.
func (o *Outbox) ProcessOnce(ctx context.Context) (Batch, error) {
	return o.processOnce(ctx, true)
}

// processOnce is ProcessOnce with the shutdown cleanup made optional. Run's
// workers pass false: a worker that observes cancellation mid-pass must not
// cancel continuations while another worker may still be sending. Run performs
// that cleanup once every worker has stopped.
func (o *Outbox) processOnce(ctx context.Context, cleanOnShutdown bool) (Batch, error) {
	ctx, _ = withClosureBuffer(ctx)
	if err := o.ownerGuard().beginPass(); err != nil {
		return Batch{}, err
	}
	defer o.ownerGuard().endPass()
	var batch Batch
	// A failed candidate is excluded for this pass only. Its durable settlement
	// or claim loss settles the long-term outcome; the exclusion stops a poison
	// item from being claimed again in the same pass.
	excluded := make(map[string]struct{})
	var scopedErrs []error
	for range o.cfg.BatchSize {
		if err := ctx.Err(); err != nil {
			if !cleanOnShutdown {
				return batch, err
			}
			// A shutdown between claims leaves no in-flight attempt to
			// release, so the unclaimed continuation parts of an ordered
			// frozen group are cancelled here instead of resuming after
			// restart.
			return batch, errors.Join(err, o.CancelShutdownContinuations(ctx))
		}
		// Resume interrupted bounded cleanups before claiming new work so a
		// failed later chunk is retried by the ordinary delivery loop.
		if _, err := o.reconcileActivation(ctx); err != nil {
			return batch, err
		}
		if err := o.reconcilePrewindowRetirement(ctx); err != nil {
			return batch, err
		}
		if err := o.reconcileHeldIntents(ctx); err != nil {
			return batch, err
		}
		if err := o.reconcileBlockedRecipients(ctx); err != nil {
			return batch, err
		}
		if err := o.reconcileFrozenSuccessors(ctx); err != nil {
			return batch, err
		}
		item, ok, err := o.claim(ctx, excluded)
		if err != nil {
			o.ownerGuard().release(item.ClaimToken)
			var failure *itemFailure
			if !errors.As(err, &failure) {
				return batch, errors.Join(append(scopedErrs, err)...)
			}
			excluded[failure.item.DeliveryID] = struct{}{}
			scopedErrs = append(scopedErrs, err)
			batch.Processed++
			batch.Failed++
			continue
		}
		if !ok {
			break
		}
		result, err := o.dispatch(ctx, item)
		o.ownerGuard().release(item.ClaimToken)
		if err != nil {
			var failure *itemFailure
			if !errors.As(err, &failure) {
				return batch, errors.Join(append(scopedErrs, err)...)
			}
			// The token-conditional settlement is the only write this failure
			// may make. An unscoped storage, invariant, or lease failure was
			// already rejected by newItemFailure and returns above.
			if settleErr := o.settleItemFailure(ctx, failure); settleErr != nil &&
				!errors.Is(settleErr, errClaimLost) {
				return batch, errors.Join(append(scopedErrs, err, settleErr)...)
			}
			excluded[item.DeliveryID] = struct{}{}
			scopedErrs = append(scopedErrs, err)
			batch.Processed++
			batch.Failed++
			continue
		}
		batch.Processed++
		switch {
		case result.Retried:
			batch.Retried++
		case result.State == "sent":
			batch.Sent++
		case result.State == "uncertain":
			batch.Uncertain++
		case result.State == "failed":
			batch.Failed++
		case result.State == "deferred":
			batch.Deferred++
		default:
			batch.Suppressed++
		}
	}
	return batch, errors.Join(scopedErrs...)
}

// Run recovers interrupted attempts, then dispatches until ctx ends. A clean
// shutdown returns nil. Once every worker has stopped, and therefore no send
// is in flight, Run cancels unclaimed continuation parts of ordered frozen
// groups so an idle or between-pass shutdown cannot resume them after restart.
// A cleanup failure is returned even when the shutdown context ended with
// context.Canceled, while a deadline remains matchable through errors.Is.
func (o *Outbox) Run(ctx context.Context) error {
	if err := o.ownerGuard().enterWorker(); err != nil {
		return err
	}
	defer o.ownerGuard().exitWorker()
	if _, err := o.Recover(ctx); err != nil {
		if ctx.Err() == nil {
			return err
		}
		return errors.Join(err, o.CancelShutdownContinuations(ctx))
	}
	var wait sync.WaitGroup
	for range o.cfg.Workers {
		wait.Add(1)
		go func() {
			defer wait.Done()
			o.worker(ctx)
		}()
	}
	wait.Wait()
	cleanupErr := o.CancelShutdownContinuations(ctx)
	if err := ctx.Err(); err != nil && !errors.Is(err, context.Canceled) {
		return errors.Join(err, cleanupErr)
	}
	return cleanupErr
}

func (o *Outbox) worker(ctx context.Context) {
	for {
		if err := ctx.Err(); err != nil {
			return
		}
		if _, err := o.processOnce(ctx, false); err != nil {
			if errors.Is(err, context.Canceled) {
				return
			}
			logging.EmitContext(ctx, o.diag, slog.LevelError, logging.MsgServiceFailed,
				logging.Component(logging.ComponentDelivery),
				logging.Stage("dispatch"),
				logging.Operation("dispatch"),
				logging.ErrorClass("internal"))
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(o.cfg.PollInterval):
		}
	}
}

// claim selects and leases the oldest due delivery that has no in-flight
// delivery for the same user or chat. Claiming is atomic, so two workers never
// send to one chat at once.
func (o *Outbox) claim(ctx context.Context, excluded ...map[string]struct{}) (claimed, bool, error) {
	dueNow := o.clock.Now().UTC()
	now := dueNow.Truncate(time.Second)
	var item claimed
	token, err := o.newClaimToken()
	if err != nil {
		return claimed{}, false, err
	}
	item.ClaimToken = token
	// Registration precedes the claim's durable visibility, so an expiry
	// sweep cannot mistake a live attempt for abandonment. The token is
	// released by the owning pass after settlement and cleanup.
	o.ownerGuard().register(token)
	o.ownerGuard().markClaim()
	var payloadRaw, notBefore, expiresAt string
	err = o.withTx(ctx, func(tx *sql.Tx) error {
		if tx == nil {
			return fmt.Errorf("delivery: database does not support transactions")
		}
		// Persisted not_before values are UTC RFC3339 with optional fractional
		// seconds. Normalize their fractional part to nine digits before the
		// text comparison; RFC3339Nano's variable precision is not lexically
		// ordered against a whole-second timestamp.
		query := `
SELECT d.id, d.intent_id, i.dedup_key, d.user_id, d.chat_id, COALESCE(i.profile_id,''), i.kind, i.payload, i.not_before, i.expires_at, COALESCE(i.source_id,''), i.source_epoch
FROM deliveries d
JOIN intents i ON i.id = d.intent_id
WHERE d.state = 'pending' AND i.state = 'pending'
  AND (d.next_attempt_at IS NULL OR d.next_attempt_at <= ?)
  AND NOT EXISTS (SELECT 1 FROM users blocked_user WHERE blocked_user.id=d.user_id AND blocked_user.blocked=1)
  AND (substr(i.not_before, 1, 19) || '.' ||
       substr(replace(substr(i.not_before, 21), 'Z', '') || '000000000', 1, 9)) <= ?
  AND (
	i.dedup_key NOT LIKE 'frozen:%'
	OR NOT EXISTS (
		SELECT 1 FROM intents earlier
		WHERE earlier.dedup_key >= substr(i.dedup_key, 1, length(i.dedup_key) - 10)
		  AND earlier.dedup_key < i.dedup_key
		  AND earlier.state IN ('pending','processing','sending','held')
	))
  AND (i.dedup_key NOT LIKE 'frozen:6469676573742d67726f75707c%'
       AND i.dedup_key NOT LIKE 'frozen:746f6d7075622d67726f75707c%'
       AND i.dedup_key NOT LIKE 'frozen:6368616e67652d74696d656c696e652d67726f75707c%'
       AND i.dedup_key NOT LIKE 'frozen:746f6d7265762d74696d656c696e652d67726f75707c%'
       OR NOT EXISTS (
		SELECT 1 FROM intents earlier
		WHERE earlier.dedup_key >= substr(i.dedup_key, 1, length(i.dedup_key) - 10)
		  AND earlier.dedup_key < i.dedup_key
		  AND earlier.state IN ('cancelled','failed','blocked','skipped','expired','uncertain')
	))
  AND NOT EXISTS (
	SELECT 1 FROM deliveries other WHERE other.state = 'in_flight'
	AND (other.user_id = d.user_id OR other.chat_id = d.chat_id))
ORDER BY i.created_at ASC, i.id ASC
LIMIT 1`
		args := []any{formatTime(now), dueNow.Format("2006-01-02T15:04:05.000000000")}
		if len(excluded) > 0 && len(excluded[0]) > 0 {
			ids := make([]string, 0, len(excluded[0]))
			for id := range excluded[0] {
				ids = append(ids, id)
			}
			placeholders := strings.TrimSuffix(strings.Repeat("?,", len(ids)), ",")
			query = strings.Replace(query, "\nORDER BY i.created_at",
				"\n AND d.id NOT IN ("+placeholders+")\nORDER BY i.created_at", 1)
			for _, id := range ids {
				args = append(args, id)
			}
		}
		row := tx.QueryRowContext(ctx, query, args...)
		if err := row.Scan(&item.DeliveryID, &item.IntentID, &item.Key, &item.UserID, &item.ChatID,
			&item.ProfileID, &item.Kind, &payloadRaw, &notBefore, &expiresAt, &item.SourceID, &item.SourceEpoch); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return errNoClaim
			}
			return fmt.Errorf("select due delivery: %w", store.Translate(err))
		}
		update, err := tx.ExecContext(ctx, `
UPDATE deliveries SET state='in_flight', claimed_by=?, claimed_until=?, updated_at=?
WHERE id=? AND state='pending'`, token, formatTime(now.Add(o.cfg.ClaimTTL)), formatTime(now), item.DeliveryID)
		if err != nil {
			return fmt.Errorf("claim delivery: %w", store.Translate(err))
		}
		affected, err := update.RowsAffected()
		if err != nil {
			return fmt.Errorf("count claimed delivery: %w", err)
		}
		if affected != 1 {
			return errNoClaim
		}
		if _, err := tx.ExecContext(ctx, `UPDATE intents SET state='processing', updated_at=? WHERE id=? AND state='pending'`, formatTime(now), item.IntentID); err != nil {
			return fmt.Errorf("mark intent processing: %w", store.Translate(err))
		}
		return nil
	})
	if errors.Is(err, errNoClaim) {
		return claimed{}, false, nil
	}
	if err != nil {
		if item.DeliveryID != "" {
			return item, false, newItemFailure(item, "validation_error", err, true)
		}
		return claimed{}, false, err
	}
	payload, err := decodePayload(payloadRaw)
	if err != nil {
		// A corrupt payload can never be sent; fail the delivery terminally.
		// The committed terminal transition owns the single diagnostic record.
		if err := o.finishPreflight(ctx, item, "failed", 0, "malformed_payload"); err != nil {
			return claimed{}, false, err
		}
		return claimed{}, false, nil
	}
	item.Payload = payload
	item.RawPayload = payloadRaw
	item.NotBefore = parseTime(notBefore)
	item.ExpiresAt = parseTime(expiresAt)
	return item, true, nil
}

var errNoClaim = errors.New("no delivery claim")

// errClaimLost reports that a terminal write found the delivery settled by a
// different owner (for example recovery classifying an interrupted attempt as
// uncertain). The recorded outcome stands and must not be overwritten.
var errClaimLost = errors.New("delivery claim lost")

// DiagnosticStorageError reports a failure to persist pre-transport delivery
// evidence. The transport must not be called when this error is returned.
type DiagnosticStorageError struct{ Err error }

func (e *DiagnosticStorageError) Error() string {
	return "delivery diagnostic storage: " + e.Err.Error()
}
func (e *DiagnosticStorageError) Unwrap() error           { return e.Err }
func (*DiagnosticStorageError) DiagnosticStorageFailure() {}

// SettlementError reports failure to persist an observed transport outcome.
// The transport must not be repeated in response to this error.
type SettlementError struct{ Err error }

func (e *SettlementError) Error() string    { return "delivery settlement: " + e.Err.Error() }
func (e *SettlementError) Unwrap() error    { return e.Err }
func (*SettlementError) SettlementFailure() {}

func settlementError(err error) error {
	if err == nil {
		return nil
	}
	return &SettlementError{Err: err}
}

// dispatch gates and performs one claimed attempt.
func (o *Outbox) dispatch(ctx context.Context, item claimed) (Result, error) {
	now := o.now()
	result := Result{IntentKey: item.Key}
	defer o.refreshes.forget(item.ClaimToken)

	recipient, err := o.recipients.Recipient(ctx, item.UserID, item.ProfileID)
	if err != nil {
		return result, newItemFailure(item, itemFailureReason(err),
			fmt.Errorf("read recipient %d: %w", item.UserID, err), false)
	}
	rules := DispatchRules{ExpiresAt: item.ExpiresAt, Quiet: item.Payload.Quiet, Emergency: item.Payload.Emergency}
	verdict := Decide(now, rules, recipient, o.cfg.Location)

	if verdict.Action == ActionSend && item.Payload.RequiresFreshSchedule {
		switch {
		case o.strictSchedule != nil:
			if err := o.refreshScheduleIfStale(ctx, item, refreshBeforePacing); err != nil {
				if errors.Is(err, errClaimLost) {
					return o.lostClaimResult(ctx, item)
				}
				if errors.Is(err, ErrScheduleStorage) {
					return result, err
				}
				return o.settleRefreshFailure(ctx, item, 0, err)
			}
		case o.schedule != nil:
			usable, err := o.schedule.ScheduleUsable(ctx, item.ProfileID)
			if err != nil {
				return result, fmt.Errorf("revalidate schedule for intent %s: %w", item.Key, err)
			}
			if !usable {
				verdict = Verdict{Action: ActionCancel, Reason: "stale_schedule"}
			}
		}
	}

	switch verdict.Action {
	case ActionSend:
		return o.send(ctx, item)
	case ActionDefer:
		if err := o.deferTo(ctx, item, verdict.Until); err != nil {
			if errors.Is(err, errClaimLost) {
				return o.lostClaimResult(ctx, item)
			}
			return result, err
		}
		result.State = "deferred"
		result.DeferredUntil = verdict.Until
		return result, nil
	case ActionExpire:
		result.State = "expired"
		return result, o.finishPreflight(ctx, item, "expired", 0, verdict.Reason)
	case ActionBlock:
		if err := o.finishBlocked(ctx, item, 0, "recipient_blocked"); err != nil {
			if errors.Is(err, errClaimLost) {
				return o.lostClaimResult(ctx, item)
			}
			return result, err
		}
		result.State = "blocked"
		return result, nil
	case ActionCancel:
		result.State = "cancelled"
		return result, o.finishPreflight(ctx, item, "cancelled", 0, verdict.Reason)
	default:
		result.State = "skipped"
		return result, o.finishPreflight(ctx, item, "skipped", 0, verdict.Reason)
	}
}

// settleRefreshFailure classifies a pre-send refresh failure. Storage failures
// never reach it. Authority/scope fences cancel this attempt and its frozen
// successors; other refusals skip without transport.
func (o *Outbox) settleRefreshFailure(ctx context.Context, item claimed, attempt int, err error) (Result, error) {
	result := Result{IntentKey: item.Key}
	failure := failureOf(err)
	if isAuthorityFenceFailure(failure) {
		result.State = "cancelled"
		result.Failure = failure
		return result, o.finishPreflight(ctx, item, "cancelled", attempt, string(failure))
	}
	skipped, skipErr := o.skipClaim(ctx, item, attempt, string(failure))
	skipped.Failure = failure
	return skipped, skipErr
}

// isAuthorityFenceFailure reports whether a deterministic authority/scope
// fence must cancel unsent work (and its frozen successors).
func isAuthorityFenceFailure(failure ScheduleFailure) bool {
	switch failure {
	case ScheduleFailureSourceEpochChanged, ScheduleFailureScopeMismatch,
		ScheduleFailure("activation_changed"), ScheduleFailure("scope_changed"):
		return true
	default:
		return false
	}
}

// send performs the Telegram call and persists its outcome. A send is only
// retried when the classification proves Telegram did not accept it.
func (o *Outbox) send(ctx context.Context, item claimed) (Result, error) {
	now := o.now()
	result := Result{IntentKey: item.Key}
	// The attempt budget belongs to the delivery, not to an intent revision.
	// A revived intent keeps its ledger, so a delivery whose budget is already
	// spent must fail without reaching the transport again. Only attempts that
	// reached the transport consume the budget; attempts cancelled before the
	// call never did. Numbering continues from the full ledger so attempt
	// numbers stay unique.
	next, used, err := o.attemptLedger(ctx, item.DeliveryID)
	if err != nil {
		return result, err
	}
	if used >= o.cfg.MaxAttempts {
		result.State = "failed"
		result.Class = ClassPermanent
		return result, o.finishTerminal(ctx, item, "failed", 0, ClassPermanent, 0, "retry_budget_exhausted")
	}
	attempt, err := o.startAttempt(ctx, item, now, next+1)
	if err != nil {
		if errors.Is(err, errClaimLost) {
			return o.lostClaimResult(ctx, item)
		}
		return result, &DiagnosticStorageError{Err: err}
	}

	if err := o.pacer.Wait(ctx, item.ChatID); err != nil {
		// Cancellation while waiting means nothing was sent.
		if releaseErr := o.releaseUnsent(ctx, item, attempt, "cancelled"); releaseErr != nil {
			if errors.Is(releaseErr, errClaimLost) {
				return o.lostClaimResult(ctx, item)
			}
			return result, errors.Join(err, releaseErr)
		}
		result.State = "cancelled"
		return result, nil
	}

	// Pacing can take seconds; a deletion or block may have completed while
	// this worker held the slot. Re-read persisted cancellation and recipient
	// state immediately before the call so Telegram is never contacted for an
	// ineligible recipient.
	verdict, eligible, err := o.recheckEligibility(ctx, item)
	if err != nil {
		return result, err
	}
	if !eligible {
		return o.skipClaim(ctx, item, attempt, verdict.Reason)
	}

	// Pacing may have consumed the strict freshness window. Allow exactly one
	// coalesced refresh outside any transaction, then rely on the final
	// send-start transaction to revalidate the evidence and every live fence.
	if err := o.refreshScheduleIfStale(ctx, item, refreshAfterPacing); err != nil {
		if errors.Is(err, errClaimLost) {
			return o.lostClaimResult(ctx, item)
		}
		if errors.Is(err, ErrScheduleStorage) {
			return result, err
		}
		return o.settleRefreshFailure(ctx, item, attempt, err)
	}

	text := item.Payload.Text
	var prepared BatchPrepare
	// Timeline roots are rendered inside commitSendStart after its claim lock
	// and decision instant sample; they never use a separate pre-send
	// preparation transaction as the source of truth.
	if !isTimelineRoot(item.Key, item.RawPayload) {
		if batchID, isBatch := batchIdentity(item); isBatch {
			if o.batch == nil {
				return o.skipClaim(ctx, item, attempt, "batch_hook_missing")
			}
			var err error
			prepared, err = o.prepareBatch(ctx, item, batchID)
			if err != nil {
				return result, err
			}
			if prepared.Suppress {
				return o.skipClaim(ctx, item, attempt, prepared.Reason)
			}
		}
	}
	if prepared.Text != "" {
		text = prepared.Text
	}

	// Durable send-start. Content and digest preparation are complete; this
	// guarded transaction revalidates the live claim, epoch, gates and strict
	// schedule evidence as the last step before the transport call, so an
	// activation or eligibility change that wins the race leaves no send.
	decision, err := o.commitSendStart(ctx, item)
	if err != nil {
		if errors.Is(err, errClaimLost) {
			return o.lostClaimResult(ctx, item)
		}
		return result, &DiagnosticStorageError{Err: err}
	}
	if !decision.Allowed {
		if decision.Cancel || decision.Failure == ScheduleFailureSourceEpochChanged {
			result.State = "cancelled"
			return result, o.finishPreflight(ctx, item, "cancelled", attempt, decision.Reason)
		}
		skipped, skipErr := o.skipClaim(ctx, item, attempt, decision.Reason)
		skipped.Failure = decision.Failure
		return skipped, skipErr
	}
	if decision.Text != "" {
		text = decision.Text
	}
	if decision.Group != "" || len(decision.Tail) > 0 {
		prepared.Tail = decision.Tail
		prepared.Group = decision.Group
	}

	sendCtx, cancel := context.WithTimeout(ctx, o.cfg.SendTimeout)
	outcome, sendErr := o.sender.Send(sendCtx, SendRequest{
		ChatID:              item.ChatID,
		Kind:                item.Kind,
		Text:                text,
		DisableNotification: item.Payload.DisableNotification,
	})
	cancel()

	if sendErr == nil {
		if err := o.finishSent(ctx, item, attempt, outcome.MessageID, prepared); err != nil {
			if errors.Is(err, errClaimLost) {
				return o.lostClaimResult(ctx, item)
			}
			return result, settlementError(err)
		}
		result.State = "sent"
		return result, nil
	}

	item.sendErr = sendErr
	class, retryAfter := Classify(sendErr)
	result.Class = class
	if class.Retryable() && used+1 < o.cfg.MaxAttempts {
		delay := Backoff(used+1, o.cfg.RetryBase, o.cfg.RetryMax, o.jitter)
		if retryAfter > delay {
			delay = retryAfter
		}
		state, err := o.finishRetry(ctx, item, attempt, class, retryAfter, delay)
		if err != nil {
			return result, settlementError(err)
		}
		result.State = state
		if state == "pending" {
			result.Retried = true
			result.DeferredUntil = o.now().Add(delay)
		}
		return result, nil
	}

	terminal := "failed"
	switch class {
	case ClassAmbiguous, ClassCrashInFlight:
		terminal = "uncertain"
	case ClassRecipientBlocked:
		terminal = "blocked"
	}
	result.State = terminal
	if class == ClassRecipientBlocked {
		if err := o.finishBlocked(ctx, item, attempt, class); err != nil {
			if errors.Is(err, errClaimLost) {
				return o.lostClaimResult(ctx, item)
			}
			return result, settlementError(err)
		}
		return result, nil
	}
	return result, settlementError(o.finishTerminal(ctx, item, terminal, attempt, class, retryAfter, string(class)))
}

// recheckEligibility re-reads the persisted intent and delivery state and the
// current recipient snapshot after pacing. Sending is allowed only while the
// delivery is still this worker's in-flight claim and gating still decides to
// send. The read is deliberately fresh: a deletion that completed during the
// pacing wait cancels the rows and flips the recipient snapshot, and a
// same-worker reclaim carries a different token, so a stale worker cannot act
// on the newer claim.
func (o *Outbox) recheckEligibility(ctx context.Context, item claimed) (Verdict, bool, error) {
	var deliveryState, intentState string
	err := o.db.QueryRowContext(ctx, `
SELECT d.state, i.state FROM deliveries d JOIN intents i ON i.id = d.intent_id
WHERE d.id = ? AND d.claimed_by = ?`,
		item.DeliveryID, item.ClaimToken).Scan(&deliveryState, &intentState)
	if errors.Is(err, sql.ErrNoRows) {
		return Verdict{Action: ActionCancel, Reason: "cancelled_at_dispatch"}, false, nil
	}
	if err != nil {
		return Verdict{}, false, fmt.Errorf("recheck delivery state for intent %s: %w", item.Key, store.Translate(err))
	}
	if deliveryState != "in_flight" || intentState != "processing" {
		return Verdict{Action: ActionCancel, Reason: "cancelled_at_dispatch"}, false, nil
	}
	recipient, err := o.recipients.Recipient(ctx, item.UserID, item.ProfileID)
	if err != nil {
		return Verdict{}, false, fmt.Errorf("recheck recipient %d: %w", item.UserID, err)
	}
	verdict := Decide(o.now(), DispatchRules{
		ExpiresAt: item.ExpiresAt,
		Quiet:     item.Payload.Quiet,
		Emergency: item.Payload.Emergency,
	}, recipient, o.cfg.Location)
	return verdict, verdict.Action == ActionSend, nil
}

// skipIneligible closes a claimed attempt that must not be sent because the
// intent was cancelled or the recipient became ineligible while the worker was
// paced. It never marks a delivery sent, and it preserves an already-terminal
// cancellation recorded by a concurrent deletion. The skip is logged once.
//
// The guarded delivery transition is the first write and the claim recheck: a
// recovery that settled the attempt, or a same-worker reclaim carrying a fresh
// token, matches no row, so no attempt, intent, ledger, digest, or held
// duplicate is touched and the recorded outcome stands.
func (o *Outbox) skipIneligible(ctx context.Context, item claimed, attempt int, reason string) error {
	return o.finishPreflight(ctx, item, "skipped", attempt, reason)
}

// skipClaim closes an ineligible claimed attempt and reports the state that
// stands afterwards. When another write settled the claim first, its recorded
// outcome is reported instead of a competing skip.
func (o *Outbox) skipClaim(ctx context.Context, item claimed, attempt int, reason string) (Result, error) {
	if err := o.skipIneligible(ctx, item, attempt, reason); err != nil {
		if errors.Is(err, errClaimLost) {
			closed, closeErr := o.closeAbandonedAttempt(ctx, item, attempt)
			if closeErr != nil {
				return Result{IntentKey: item.Key}, closeErr
			}
			if closed {
				o.emitTerminalSkip(ctx, item, attempt, "skipped", string(preflightReason(reason)))
			}
			return o.lostClaimResult(ctx, item)
		}
		return Result{IntentKey: item.Key}, err
	}
	return Result{IntentKey: item.Key, State: "skipped"}, nil
}

// closeAbandonedAttempt closes this worker's still-open pre-transport attempt
// when another writer already settled the delivery (for example a deletion
// cancelled it while the worker was paced). The delivery's recorded outcome
// stays untouched; it returns true only when this call closed the attempt, so
// the late skip is logged once instead of competing with the recorded result.
func (o *Outbox) closeAbandonedAttempt(ctx context.Context, item claimed, attempt int) (bool, error) {
	if attempt <= 0 {
		return false, nil
	}
	var closed bool
	err := o.withTx(ctx, func(tx *sql.Tx) error {
		var live int
		if err := tx.QueryRowContext(ctx, `
SELECT COUNT(*) FROM deliveries WHERE id=? AND state='in_flight' AND COALESCE(claimed_by,'')=?`,
			item.DeliveryID, item.ClaimToken).Scan(&live); err != nil {
			return fmt.Errorf("check abandoned claim: %w", store.Translate(err))
		}
		if live != 0 {
			return nil
		}
		ok, err := store.CloseNotificationAttemptTx(ctx, tx, item.DeliveryID, store.AttemptClosure{
			Number: attempt, Outcome: "cancelled", Facts: store.AttemptFacts{
				Stage: "preflight", Class: "none", Transmission: "not_attempted", Retry: "not_retryable_before_send",
			},
		}, o.now())
		if err != nil {
			return fmt.Errorf("close abandoned attempt: %w", store.Translate(err))
		}
		closed = ok
		return nil
	})
	return closed, err
}

// lostClaimResult reports the outcome another writer recorded for a claim this
// worker no longer owns. A late worker must not present its stale transition as
// the settled result.
func (o *Outbox) lostClaimResult(ctx context.Context, item claimed) (Result, error) {
	result := Result{IntentKey: item.Key}
	var state string
	err := o.db.QueryRowContext(ctx, `SELECT state FROM deliveries WHERE id=?`, item.DeliveryID).Scan(&state)
	if errors.Is(err, sql.ErrNoRows) {
		result.State = "skipped"
		return result, nil
	}
	if err != nil {
		return result, fmt.Errorf("read settled delivery state for intent %s: %w", item.Key, store.Translate(err))
	}
	result.State = state
	return result, nil
}

// interrupted is one delivery attempt left in flight by a stopped process. The
// claim owner is captured so recovery can verify the attempt it selected is
// still the same claim when its transaction runs.
type interrupted struct {
	deliveryID string
	intentID   string
	key        string
	kind       string
	claimedBy  string
	// expired is set only by the serialized periodic sweep. Startup recovery
	// keeps its distinct, non-expiry-guarded rules.
	expired bool
}

// Recover releases durably scheduled retries and classifies other interrupted
// attempts as terminal uncertain, without repeating an ambiguous transport call.
// The selection is only a candidate list: each attempt is claimed again inside
// its recovery transaction, so an attempt that a live worker settled after the
// selection (for example a retry it proved undelivered) keeps that outcome.
// Every terminal row of one interrupted attempt is classified, and its digest
// generation closed, in one transaction: an interruption during recovery
// leaves the attempt intact for the next run.
func (o *Outbox) Recover(ctx context.Context) (int, error) {
	return o.recover(ctx, false)
}

// recoverLegacy settles only interrupted attempts that never committed a
// send-start marker. Activation uses it so a live worker whose send-start
// already committed is not recalled as uncertain by the cutover.
func (o *Outbox) recoverLegacy(ctx context.Context) (int, error) {
	return o.recover(ctx, true)
}

func (o *Outbox) recover(ctx context.Context, legacyOnly bool) (int, error) {
	now := o.now()
	found, err := o.selectInterruptedFor(ctx, legacyOnly)
	if err != nil {
		return 0, err
	}
	settled := 0
	for _, entry := range found {
		if o.ownerGuard().startupPhase() && o.ownerGuard().isActive(entry.claimedBy) {
			continue
		}
		attempt, err := o.recoverInterrupted(ctx, entry, now, legacyOnly)
		if err != nil {
			return 0, err
		}
		if attempt == 0 {
			continue
		}
		settled++
		logging.EmitContext(ctx, o.log, slog.LevelError, logging.MsgDeliveryRestartUncertain,
			logging.Component(logging.ComponentDelivery),
			logging.Stage("classify"),
			logging.DeliveryID(entry.deliveryID),
			logging.Attempt(attempt),
			logging.ErrorClass(string(ClassCrashInFlight)),
			logging.DeliveryState("uncertain"),
			logging.Kind(entry.kind),
			logging.Reason("restart"))
	}
	return settled, nil
}

// selectInterrupted lists the attempts currently left in flight, capturing the
// claim each was selected under.
func (o *Outbox) selectInterrupted(ctx context.Context) ([]interrupted, error) {
	return o.selectInterruptedFor(ctx, false)
}

// selectInterruptedFor lists interrupted attempts, optionally excluding attempts
// with a committed send-start marker because they may be a live transport call
// rather than interrupted legacy work.
func (o *Outbox) selectInterruptedFor(ctx context.Context, legacyOnly bool) ([]interrupted, error) {
	query := `
SELECT d.id, d.intent_id, i.dedup_key, i.kind, COALESCE(d.claimed_by,'')
FROM deliveries d JOIN intents i ON i.id = d.intent_id
WHERE d.state = 'in_flight'`
	if legacyOnly {
		query += ` AND i.send_started_at IS NULL AND i.state <> 'sending'`
	}
	rows, err := o.db.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("find interrupted deliveries: %w", store.Translate(err))
	}
	defer rows.Close()
	var found []interrupted
	for rows.Next() {
		var entry interrupted
		if err := rows.Scan(&entry.deliveryID, &entry.intentID, &entry.key, &entry.kind, &entry.claimedBy); err != nil {
			return nil, fmt.Errorf("scan interrupted delivery: %w", err)
		}
		found = append(found, entry)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate interrupted deliveries: %w", err)
	}
	return found, nil
}

// recoverInterrupted settles one interrupted attempt that is still the same
// in-flight claim the selection observed. The guarded delivery update runs
// first and is the claim recheck: if a live worker retried or otherwise settled
// the attempt after the selection, no row matches, the recorded outcome stands,
// and no attempt, intent, ledger, held duplicate, or digest generation is
// touched. When legacyOnly is set, the same update atomically rechecks the
// legacy predicate so a worker that commits send-start after the selection is
// left running rather than settled uncertain. It returns the recorded attempt
// number, or zero when the claim was already settled.
func (o *Outbox) recoverInterrupted(ctx context.Context, entry interrupted, now time.Time, legacyOnly bool) (int, error) {
	released, err := o.recoverRetry(ctx, entry, now)
	if err != nil || released {
		return 0, err
	}
	var attempt int
	var cancelled frozenCancellation
	err = o.withTx(ctx, func(tx *sql.Tx) error {
		query := `
UPDATE deliveries SET state='uncertain', diagnostic_version=1, terminal_at=?, terminal_reason_code='restart_unknown', terminal_description_version=1, terminal_attempt=MAX(1,COALESCE((SELECT MAX(attempt) FROM delivery_attempts WHERE delivery_id=deliveries.id),0)), retry_disposition='no_retry_possible_acceptance', claimed_by=NULL, claimed_until=NULL, updated_at=?
WHERE id=? AND state='in_flight' AND COALESCE(claimed_by,'')=?
 AND NOT EXISTS (
  SELECT 1 FROM delivery_attempts a JOIN intents i ON i.id=deliveries.intent_id
  WHERE a.delivery_id=deliveries.id AND i.state='sending'
   AND a.attempt=(SELECT MAX(b.attempt) FROM delivery_attempts b WHERE b.delivery_id=deliveries.id)
   AND a.outcome='undelivered' AND a.finished_at IS NOT NULL AND deliveries.next_attempt_at IS NOT NULL)`
		if legacyOnly {
			query += `
 AND EXISTS (
  SELECT 1 FROM intents i
  WHERE i.id=deliveries.intent_id AND i.send_started_at IS NULL AND i.state <> 'sending')`
		}
		args := []any{formatTime(now), formatTime(now), entry.deliveryID, entry.claimedBy}
		if entry.expired {
			query += `
 AND claimed_until <= ?`
			args = append(args, formatTime(now))
		}
		update, err := tx.ExecContext(ctx, query, args...)
		if err != nil {
			return fmt.Errorf("claim interrupted delivery: %w", store.Translate(err))
		}
		affected, err := update.RowsAffected()
		if err != nil {
			return fmt.Errorf("count claimed interrupted delivery: %w", err)
		}
		if affected == 0 {
			return nil
		}
		if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(attempt),0) FROM delivery_attempts WHERE delivery_id=?`, entry.deliveryID).Scan(&attempt); err != nil {
			return fmt.Errorf("count delivery attempts: %w", store.Translate(err))
		}
		if attempt == 0 {
			attempt = 1
			if _, err := tx.ExecContext(ctx, `
INSERT INTO delivery_attempts(id,delivery_id,attempt,started_at,finished_at,outcome,error_class,diagnostic_version,transport_stage,transport_class,transmission_knowledge,retry_disposition)
VALUES (?,?,?,?,?,?,?,1,'recovery','unknown','restart_unknown','no_retry_possible_acceptance')`,
				mustID(), entry.deliveryID, attempt, formatTime(now), formatTime(now), "uncertain", string(ClassCrashInFlight)); err != nil {
				return fmt.Errorf("record interrupted attempt: %w", store.Translate(err))
			}
		}
		if _, err := tx.ExecContext(ctx, `
UPDATE delivery_attempts SET finished_at=?, outcome='uncertain', error_class=?, diagnostic_version=1, transport_stage='recovery', transport_class='unknown', transmission_knowledge='restart_unknown', retry_disposition='no_retry_possible_acceptance'
WHERE delivery_id=? AND finished_at IS NULL`, formatTime(now), string(ClassCrashInFlight), entry.deliveryID); err != nil {
			return fmt.Errorf("finish interrupted attempt: %w", store.Translate(err))
		}
		if _, err := tx.ExecContext(ctx, `UPDATE intents SET state='uncertain', updated_at=? WHERE id=?`, formatTime(now), entry.intentID); err != nil {
			return fmt.Errorf("mark interrupted intent uncertain: %w", store.Translate(err))
		}
		if _, err := tx.ExecContext(ctx, `UPDATE announcement_recipients SET state='uncertain', updated_at=? WHERE intent_id=?`, formatTime(now), entry.intentID); err != nil {
			return fmt.Errorf("update announcement ledger: %w", store.Translate(err))
		}
		cancelled, err = o.cancelFrozenSuccessors(ctx, tx, claimed{
			DeliveryID: entry.deliveryID, IntentID: entry.intentID, Key: entry.key, Kind: entry.kind,
		}, "uncertain")
		if err != nil {
			return err
		}
		return o.closeBatchKey(ctx, tx, entry.key, "uncertain")
	})
	if err != nil {
		return 0, err
	}
	if attempt == 0 {
		_, err := o.recoverRetry(ctx, entry, now)
		return 0, err
	}
	if err := o.reconcileHeldIntents(ctx); err != nil {
		return attempt, err
	}
	_ = o.drainFrozenSuccessors(ctx, cancelled)
	return attempt, nil
}

// recoverRetry observes a committed non-acceptance before completing its
// separate guarded release. The latest attempt and sending state distinguish
// this disposition from an older retry followed by a new claim.
func (o *Outbox) recoverRetry(ctx context.Context, entry interrupted, now time.Time) (bool, error) {
	var attempt int
	var class, next string
	var retrySeconds sql.NullInt64
	err := o.db.QueryRowContext(ctx, `
SELECT a.attempt, COALESCE(a.error_class,''), a.retry_after_seconds, d.next_attempt_at
FROM deliveries d JOIN intents i ON i.id=d.intent_id
JOIN delivery_attempts a ON a.delivery_id=d.id
WHERE d.id=? AND d.state='in_flight' AND COALESCE(d.claimed_by,'')=?
 AND i.state='sending' AND d.next_attempt_at IS NOT NULL
 AND a.attempt=(SELECT MAX(b.attempt) FROM delivery_attempts b WHERE b.delivery_id=d.id)
 AND a.outcome='undelivered' AND a.finished_at IS NOT NULL`, entry.deliveryID, entry.claimedBy).
		Scan(&attempt, &class, &retrySeconds, &next)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read interrupted retry disposition: %w", store.Translate(err))
	}
	item := claimed{DeliveryID: entry.deliveryID, IntentID: entry.intentID, Key: entry.key, Kind: entry.kind, ClaimToken: entry.claimedBy}
	_, err = o.releaseRetry(ctx, item, attempt, Class(class), time.Duration(retrySeconds.Int64)*time.Second, parseTime(next), now)
	return true, err
}

// startAttempt records the open attempt ledger row for a claimed attempt. The
// conditional insert is the claim recheck: recovery may have settled the
// attempt as uncertain, and a same-worker reclaim carries a fresh token, so
// neither may receive a late attempt row.
func (o *Outbox) startAttempt(ctx context.Context, item claimed, now time.Time, attempt int) (int, error) {
	result, err := o.db.ExecContext(ctx, `
INSERT INTO delivery_attempts(id,delivery_id,attempt,started_at,outcome)
SELECT ?,?,?,?,'in_flight'
WHERE EXISTS (SELECT 1 FROM deliveries WHERE id=? AND state='in_flight' AND claimed_by=?)`,
		mustID(), item.DeliveryID, attempt, formatTime(now), item.DeliveryID, item.ClaimToken)
	if err != nil {
		return 0, fmt.Errorf("record attempt start: %w", store.Translate(err))
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("count recorded attempt: %w", err)
	}
	if affected == 0 {
		return 0, errClaimLost
	}
	return attempt, nil
}

// attemptLedger returns the highest recorded attempt number and the number of
// attempts that reached the transport. Attempts recorded as cancelled ended
// before the call, so they do not consume the budget, but their number still
// has to stay taken.
func (o *Outbox) attemptLedger(ctx context.Context, deliveryID string) (next, used int, err error) {
	if err := o.db.QueryRowContext(ctx, `
SELECT COALESCE(MAX(attempt),0),
       COALESCE(SUM(CASE WHEN outcome <> 'cancelled' THEN 1 ELSE 0 END),0)
FROM delivery_attempts WHERE delivery_id=?`, deliveryID).Scan(&next, &used); err != nil {
		return 0, 0, fmt.Errorf("read delivery attempt ledger: %w", store.Translate(err))
	}
	return next, used, nil
}

// finishSent accepts one sent message. The guarded delivery transition is the
// first write and the claim recheck, so an attempt recovery already classified
// uncertain keeps that recorded outcome and no terminal, digest, held, or
// ledger state is overwritten by a late success.
//
// For an oversized digest the hook's prepared tail (rows 2..N) is frozen
// through the transaction-scoped store.InsertFrozenIntentsTx inside this same
// terminal transaction, so a tail row exists only if part 1 was durably
// accepted. A failed insertion rolls the whole transaction back: the delivery
// is later recovered as uncertain and no tail is ever claimed. A group
// already committed by a previous accepted attempt is a no-op duplicate.
func (o *Outbox) finishSent(ctx context.Context, item claimed, attempt int, messageID int64, prepared BatchPrepare) error {
	if len(prepared.Tail) > 0 && prepared.Group == "" {
		return fmt.Errorf("delivery: prepared digest tail without group")
	}
	now := o.now()
	err := o.withTx(ctx, func(tx *sql.Tx) error {
		changed, err := store.SettleNotificationsTx(ctx, tx, []store.TerminalTransition{{
			DeliveryID: item.DeliveryID, FromState: "in_flight", ClaimToken: item.ClaimToken,
			State: "sent", Retry: "not_applicable", At: now, MessageID: messageID,
		}}, nil)
		if err != nil {
			return err
		}
		if len(changed) == 0 {
			return errClaimLost
		}
		if err := o.closeAttempt(ctx, tx, item, attempt, "accepted", "", 0, now); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE intents SET state='sent', updated_at=? WHERE id=?`, formatTime(now), item.IntentID); err != nil {
			return fmt.Errorf("mark intent sent: %w", store.Translate(err))
		}
		if err := o.closeBatch(ctx, tx, item, "sent"); err != nil {
			return err
		}
		if len(prepared.Tail) > 0 {
			if _, _, err := store.InsertFrozenIntentsTx(ctx, tx, prepared.Group, prepared.Tail, nil); err != nil {
				return fmt.Errorf("freeze digest tail: %w", err)
			}
		}
		return o.updateLedger(ctx, tx, item.IntentID, "sent", now)
	})
	if err != nil {
		return err
	}
	return o.reconcileHeldIntents(ctx)
}

// finishRetry returns a claimed delivery to the pending queue for a later
// attempt and reports the delivery state that stands afterwards. A retry may
// only be scheduled while this worker still owns the claim: recovery can
// classify a live in-flight attempt as uncertain while its transport call is
// still outstanding, and that possibly delivered outcome must never be
// downgraded to a replayable retry.
//
// A retry is only queued while the intent could still commit a send-start: the
// same source gate the transport call needs. A send whose send-start committed
// before the activation transaction, but whose claim was taken after recovery's
// selection, therefore reaches this point with a superseded epoch. Requeueing it
// would defer the outcome until a retry that can never send becomes due and
// would block any duplicate held behind it for that whole delay, so the
// provably undelivered attempt is settled cancelled in the same transaction and
// its held duplicates are released.
func (o *Outbox) finishRetry(ctx context.Context, item claimed, attempt int, class Class, retryAfter, delay time.Duration) (string, error) {
	now := o.now()
	next := now.Add(delay)
	recorded := "pending"
	settled := false
	// Persist the known non-acceptance and retry time without releasing the
	// claim. A commit error may mean this transaction applied, so the caller
	// must never release the delivery on that error.
	err := o.withTx(ctx, func(tx *sql.Tx) error {
		update, err := tx.ExecContext(ctx, `
UPDATE deliveries SET next_attempt_at=?, updated_at=?, diagnostic_version=1, retry_disposition='retry_scheduled'
WHERE id=? AND state='in_flight' AND claimed_by=?`,
			formatTime(next), formatTime(now), item.DeliveryID, item.ClaimToken)
		if err != nil {
			return fmt.Errorf("record retry disposition: %w", store.Translate(err))
		}
		affected, err := update.RowsAffected()
		if err != nil {
			return fmt.Errorf("count retry disposition: %w", err)
		}
		if affected == 0 {
			settled = true
			return tx.QueryRowContext(ctx, `SELECT state FROM deliveries WHERE id=?`, item.DeliveryID).Scan(&recorded)
		}
		return o.closeAttempt(ctx, tx, item, attempt, "undelivered", class, retryAfter, now)
	})
	if err != nil {
		return "", err
	}
	if settled {
		return recorded, nil
	}
	return o.releaseRetry(ctx, item, attempt, class, retryAfter, next, now)
}

// releaseRetry is safe only after the known non-acceptance transaction has
// committed. Its guarded release cannot replay the preceding transport call.
func (o *Outbox) releaseRetry(ctx context.Context, item claimed, attempt int, class Class, retryAfter time.Duration, next, now time.Time) (string, error) {
	recorded := "pending"
	staleSource := false
	err := o.withTx(ctx, func(tx *sql.Tx) error {
		update, err := tx.ExecContext(ctx, `
UPDATE deliveries SET state='pending', claimed_by=NULL, claimed_until=NULL, next_attempt_at=?, updated_at=?
WHERE id=? AND state='in_flight' AND claimed_by=?
 AND EXISTS (SELECT 1 FROM delivery_attempts a WHERE a.delivery_id=deliveries.id AND a.attempt=? AND a.outcome='undelivered' AND a.finished_at IS NOT NULL)
 AND EXISTS (SELECT 1 FROM intents i WHERE i.id=?
  AND (COALESCE(i.source_id,'')='' OR `+exactOperatorAuthoritySQL("i")+`))`,
			formatTime(next), formatTime(now), item.DeliveryID, item.ClaimToken, attempt, item.IntentID)
		if err != nil {
			return fmt.Errorf("schedule retry: %w", store.Translate(err))
		}
		affected, err := update.RowsAffected()
		if err != nil {
			return fmt.Errorf("count scheduled retry: %w", err)
		}
		if affected == 0 {
			settled, err := o.retryClaimSettled(ctx, tx, item, &recorded)
			if err != nil {
				return err
			}
			if !settled {
				// Our own claim is still live but its source epoch is
				// superseded. This transaction holds the write lock, so no
				// activation can commit between the failed requeue and this
				// settlement.
				return o.settleStaleSourceRetry(ctx, tx, item, attempt, class, retryAfter, now, &recorded, &staleSource)
			}
			return nil
		}
		// The failure class proved Telegram did not accept this attempt, so the
		// intent no longer has a committed send-start. Clearing it lets the
		// retry re-authorise, and lets an activation committed before the retry
		// cancel this row and release any duplicate held behind it.
		if _, err := tx.ExecContext(ctx, `
UPDATE intents SET state='pending', send_started_at=NULL, updated_at=? WHERE id=?`,
			formatTime(now), item.IntentID); err != nil {
			return fmt.Errorf("reset intent for retry: %w", store.Translate(err))
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	switch {
	case recorded == "pending":
		logging.EmitContext(ctx, o.log, slog.LevelInfo, logging.MsgDeliveryRetryScheduled,
			logging.Component(logging.ComponentDelivery),
			logging.Stage("classify"),
			logging.DeliveryID(item.DeliveryID),
			logging.Attempt(attempt),
			logging.ErrorClass(string(class)),
			logging.DeliveryState("pending"),
			logging.Kind(item.Kind),
			logging.Reason("retryable"))
	case staleSource:
		o.emitTerminalSkip(ctx, item, attempt, "cancelled", "source_epoch_changed")
	}
	return recorded, nil
}

// retryClaimSettled reports whether the guarded requeue lost the claim to
// another write. A delivery that is still this worker's in-flight claim of a
// sending intent is not settled: only its source epoch is stale.
func (o *Outbox) retryClaimSettled(ctx context.Context, tx *sql.Tx, item claimed, recorded *string) (bool, error) {
	var deliveryState, claimedBy, intentState string
	var eligible bool
	err := tx.QueryRowContext(ctx, `
SELECT d.state, COALESCE(d.claimed_by,''), i.state,
 (COALESCE(i.source_id,'')='' OR `+exactOperatorAuthoritySQL("i")+`)
FROM deliveries d JOIN intents i ON i.id=d.intent_id WHERE d.id=?`,
		item.DeliveryID).Scan(&deliveryState, &claimedBy, &intentState, &eligible)
	if err != nil {
		return false, fmt.Errorf("read settled delivery state: %w", store.Translate(err))
	}
	if deliveryState == "in_flight" && claimedBy == item.ClaimToken && intentState == "sending" && !eligible {
		return false, nil
	}
	// Another write settled the claim; its recorded outcome stands.
	*recorded = deliveryState
	return true, nil
}

// settleStaleSourceRetry closes an undelivered attempt whose source epoch was
// superseded. It is provably unsent, so the intent becomes terminal cancelled
// and a duplicate held behind it is released to normal gating.
func (o *Outbox) settleStaleSourceRetry(ctx context.Context, tx *sql.Tx, item claimed, attempt int, class Class, retryAfter time.Duration, now time.Time, recorded *string, settled *bool) error {
	update, err := tx.ExecContext(ctx, `
UPDATE deliveries SET state='cancelled', diagnostic_version=1, terminal_at=?, terminal_reason_code='source_epoch_changed',
 terminal_description_version=1, terminal_attempt=?, retry_disposition='no_retry_known_failure',
 claimed_by=NULL, claimed_until=NULL, next_attempt_at=NULL, updated_at=?
WHERE id=? AND state='in_flight' AND claimed_by=?`,
		formatTime(now), attempt, formatTime(now), item.DeliveryID, item.ClaimToken)
	if err != nil {
		return fmt.Errorf("cancel stale-source delivery: %w", store.Translate(err))
	}
	affected, err := update.RowsAffected()
	if err != nil {
		return fmt.Errorf("count cancelled stale-source delivery: %w", err)
	}
	if affected == 0 {
		// The claim was settled between the requeue and this write; the
		// recorded outcome stands.
		if err := tx.QueryRowContext(ctx, `SELECT state FROM deliveries WHERE id=?`, item.DeliveryID).Scan(recorded); err != nil {
			return fmt.Errorf("read settled delivery state: %w", store.Translate(err))
		}
		return nil
	}
	// The attempt did reach the transport and was proved undelivered, so it
	// keeps that ledger outcome while the intent becomes terminal.
	if _, err := tx.ExecContext(ctx, `
UPDATE intents SET state='cancelled', send_started_at=NULL, updated_at=? WHERE id=?`,
		formatTime(now), item.IntentID); err != nil {
		return fmt.Errorf("cancel stale-source intent: %w", store.Translate(err))
	}
	if err := o.closeBatch(ctx, tx, item, "cancelled"); err != nil {
		return err
	}
	if _, err := o.resolveHeldIntents(ctx, tx, item.IntentID, "cancelled"); err != nil {
		return err
	}
	if err := o.updateLedger(ctx, tx, item.IntentID, "cancelled", now); err != nil {
		return err
	}
	*recorded = "cancelled"
	*settled = true
	return nil
}

// deferTo releases a claimed intent until until, without counting an attempt.
// The guarded delivery transition is the first write and the claim recheck: a
// settled uncertain delivery or a newer same-worker claim is left untouched.
func (o *Outbox) deferTo(ctx context.Context, item claimed, until time.Time) error {
	now := o.now()
	return o.withTx(ctx, func(tx *sql.Tx) error {
		update, err := tx.ExecContext(ctx, `
UPDATE deliveries SET state='pending', claimed_by=NULL, claimed_until=NULL, next_attempt_at=NULL, updated_at=?
WHERE id=? AND state='in_flight' AND claimed_by=?`,
			formatTime(now), item.DeliveryID, item.ClaimToken)
		if err != nil {
			return fmt.Errorf("defer delivery: %w", store.Translate(err))
		}
		affected, err := update.RowsAffected()
		if err != nil {
			return fmt.Errorf("count deferred delivery: %w", err)
		}
		if affected == 0 {
			return errClaimLost
		}
		update, err = tx.ExecContext(ctx, `
UPDATE intents SET state='pending', not_before=?, updated_at=? WHERE id=? AND state='processing'`,
			formatTime(until), formatTime(now), item.IntentID)
		if err != nil {
			return fmt.Errorf("defer intent: %w", store.Translate(err))
		}
		affected, err = update.RowsAffected()
		if err != nil {
			return fmt.Errorf("count deferred intent: %w", err)
		}
		if affected == 0 {
			return errClaimLost
		}
		return nil
	})
}

// releaseUnsent records a claimed delivery that was never attempted because
// shutdown interrupted the wait for a pacing slot. The guarded delivery
// transition is the first write, so a claim settled by recovery or reclaimed
// under a fresh token is not released, closed, or propagated to its digest,
// held duplicates, or ledger.
func (o *Outbox) releaseUnsent(ctx context.Context, item claimed, attempt int, state string) error {
	now := o.now()
	var cancelled frozenCancellation
	var changes []store.TerminalChange
	err := o.withTx(ctx, func(tx *sql.Tx) error {
		var unstarted bool
		if err := tx.QueryRowContext(ctx, `SELECT send_started_at IS NULL AND state='processing' FROM intents WHERE id=?`, item.IntentID).Scan(&unstarted); err != nil {
			return fmt.Errorf("check shutdown send-start: %w", store.Translate(err))
		}
		if !unstarted {
			return errClaimLost
		}
		var err error
		changes, err = store.SettleNotificationsTx(ctx, tx, []store.TerminalTransition{{
			DeliveryID: item.DeliveryID, FromState: "in_flight", ClaimToken: item.ClaimToken,
			State: state, Reason: "shutdown", Retry: "not_retryable_before_send", At: now,
			Attempt: &store.AttemptClosure{Number: attempt, Outcome: "cancelled", Facts: store.AttemptFacts{
				Stage: "pacing", Class: "none", Transmission: "not_attempted", Retry: "not_retryable_before_send",
			}},
		}}, nil)
		if err != nil {
			return fmt.Errorf("release delivery: %w", store.Translate(err))
		}
		if len(changes) == 0 {
			return errClaimLost
		}
		if _, err := tx.ExecContext(ctx, `UPDATE intents SET state=?, updated_at=? WHERE id=?`, state, formatTime(now), item.IntentID); err != nil {
			return fmt.Errorf("release intent: %w", store.Translate(err))
		}
		if err := o.closeBatch(ctx, tx, item, state); err != nil {
			return err
		}
		cancelled, err = o.cancelFrozenSuccessors(ctx, tx, item, state)
		if err != nil {
			return err
		}
		if _, err := o.resolveHeldIntents(ctx, tx, item.IntentID, state); err != nil {
			return err
		}
		return o.updateLedger(ctx, tx, item.IntentID, state, now)
	})
	if err != nil {
		return err
	}
	emitCommittedDecisions(ctx, o.log, o.sqlDB(), changes, decisionRecord{kind: item.Kind, attempt: attempt})
	_ = o.drainFrozenSuccessors(ctx, cancelled)
	return nil
}

// preflightReason translates the existing gate vocabulary to the closed catalogue.
func preflightReason(reason string) store.ReasonCode {
	switch reason {
	case "manual_pause_indefinite":
		return "manual_pause"
	case "unusable_schedule":
		return "source_unusable"
	case "batch_not_reserved":
		return "batch_reserved"
	case "settings_off":
		return "batch_settings_off"
	case "missing_authoritative_snapshot":
		return "missing_fetch"
	case "no_network":
		return "batch_no_network"
	case "noop":
		return "digest_no_net_changes"
	case "unknown_applicability", "applicability_unknown":
		return "applicability_unknown"
	case "qualification_not_allowed", "qualification_evidence", "qualification_frame":
		return "applicability_unknown"
	case "emergency", "emergency_active":
		return "emergency_active"
	case "stale_fetch":
		return "stale_schedule"
	case "cancelled":
		return "shutdown"
	case "not_due":
		return "boundary_timing_invalid"
	case "recipient_binding_mismatch":
		return "scope_mismatch"
	case "timeline_hook_missing":
		return "batch_hook_missing"
	case "timeline_evidence_unavailable":
		return "missing_fetch"
	case "timeline_alert_disabled":
		return "notifications_disabled"
	case "timeline_root_missing":
		return "boundary_revision_missing"
	case "timeline_variant_unsupported":
		return "malformed_payload"
	case "prewindow_retired":
		return "boundary_ineligible"
	case "approaching_after_start":
		return "cancelled_at_dispatch"
	default:
		return store.ReasonCode(reason)
	}
}

func (o *Outbox) finishPreflight(ctx context.Context, item claimed, state string, attempt int, reason string) error {
	now := o.now()
	deliveryState := state
	if state == "expired" {
		deliveryState = "skipped"
	}
	transition := store.TerminalTransition{
		DeliveryID: item.DeliveryID, FromState: "in_flight", ClaimToken: item.ClaimToken,
		State: deliveryState, Reason: preflightReason(reason), Retry: "not_retryable_before_send", At: now,
	}
	if attempt > 0 {
		transition.Attempt = &store.AttemptClosure{Number: attempt, Outcome: "cancelled", Facts: store.AttemptFacts{
			Stage: "preflight", Class: "none", Transmission: "not_attempted", Retry: "not_retryable_before_send",
		}}
	}
	var cancelled frozenCancellation
	var changes []store.TerminalChange
	err := o.withTx(ctx, func(tx *sql.Tx) error {
		var err error
		changes, err = store.SettleNotificationsTx(ctx, tx, []store.TerminalTransition{transition}, func(ctx context.Context, tx *sql.Tx, _ store.TerminalChange) error {
			if state == "expired" {
				if _, err := tx.ExecContext(ctx, `UPDATE intents SET state='expired' WHERE id=?`, item.IntentID); err != nil {
					return fmt.Errorf("expire intent: %w", store.Translate(err))
				}
			}
			if err := o.closeBatch(ctx, tx, item, state); err != nil {
				return err
			}
			var err error
			cancelled, err = o.cancelFrozenSuccessors(ctx, tx, item, state)
			if err != nil {
				return err
			}
			_, err = o.resolveHeldIntents(ctx, tx, item.IntentID, state)
			return err
		})
		if err != nil {
			return err
		}
		if len(changes) == 0 {
			return errClaimLost
		}
		return nil
	})
	if err != nil {
		return err
	}
	_ = o.drainFrozenSuccessors(ctx, cancelled)
	emitCommittedDecisions(ctx, o.log, o.sqlDB(), changes, decisionRecord{
		kind: item.Kind, attempt: attempt, reason: string(transition.Reason),
	})
	return nil
}

// finishTerminal persists a terminal state with exactly one structured log
// entry for failures and uncertainties. A cancellation with a reason also gets
// one Info entry, so the deciding cause remains diagnosable even when the
// frozen tail has no successors to cancel. Message bodies and tokens are never
// logged.
func (o *Outbox) finishTerminal(ctx context.Context, item claimed, state string, attempt int, class Class, retryAfter time.Duration, reason string) error {
	cancelled, changes, callbackErr := o.terminalTransaction(ctx, item, state, attempt, class, retryAfter, reason)
	if errors.Is(callbackErr, errClaimLost) {
		// Another owner already settled this claim, so its recorded outcome
		// stands and this late write must not log a competing terminal result.
		return nil
	}
	if callbackErr != nil {
		return callbackErr
	}
	emitCommittedDecisions(ctx, o.log, o.sqlDB(), changes, decisionRecord{
		kind: item.Kind, attempt: attempt, class: class, reason: reason,
	})
	if err := o.reconcileHeldIntents(ctx); err != nil {
		return err
	}
	_ = o.drainFrozenSuccessors(ctx, cancelled)
	return nil
}

func (o *Outbox) terminalTransaction(ctx context.Context, item claimed, state string, attempt int, class Class, retryAfter time.Duration, reason string) (frozenCancellation, []store.TerminalChange, error) {
	now := o.now()
	var cancelled frozenCancellation
	var changes []store.TerminalChange
	err := o.withTx(ctx, func(tx *sql.Tx) error {
		intentState := state
		deliveryState := state
		if state == "expired" {
			deliveryState = "skipped"
		}
		code := store.ReasonCode("permanent_failure")
		retry := store.RetryDisposition("no_retry_known_failure")
		switch {
		case reason == "retry_budget_exhausted" || class.Retryable():
			code = "retry_exhausted"
		case state == "uncertain":
			code, retry = "send_outcome_uncertain", "no_retry_possible_acceptance"
		case class == ClassPermanent:
			code = "delivery_rejected"
		}
		if attempt == 0 {
			retry = "not_retryable_before_send"
		}
		transition := store.TerminalTransition{
			DeliveryID: item.DeliveryID, FromState: "in_flight", ClaimToken: item.ClaimToken,
			State: deliveryState, Reason: code, Retry: retry, At: now,
		}
		var err error
		changes, err = store.SettleNotificationsTx(ctx, tx, []store.TerminalTransition{transition}, nil)
		if err != nil {
			return err
		}
		if attempt > 0 && len(changes) > 0 {
			if _, err := tx.ExecContext(ctx, `UPDATE deliveries SET terminal_attempt=? WHERE id=?`, attempt, item.DeliveryID); err != nil {
				return fmt.Errorf("link terminal attempt: %w", store.Translate(err))
			}
		}
		if len(changes) == 0 {
			return errClaimLost
		}
		if attempt > 0 {
			outcome := state
			if state == "failed" {
				outcome = "rejected"
			}
			if err := o.closeAttempt(ctx, tx, item, attempt, outcome, class, retryAfter, now); err != nil {
				return err
			}
		}
		if _, err := tx.ExecContext(ctx, `UPDATE intents SET state=?, updated_at=? WHERE id=?`, intentState, formatTime(now), item.IntentID); err != nil {
			return fmt.Errorf("finish intent %s: %w", state, store.Translate(err))
		}
		if err := o.closeBatch(ctx, tx, item, intentState); err != nil {
			return err
		}
		cancelled, err = o.cancelFrozenSuccessors(ctx, tx, item, intentState)
		if err != nil {
			return err
		}
		if intentState != "uncertain" {
			if _, err := o.resolveHeldIntents(ctx, tx, item.IntentID, intentState); err != nil {
				return err
			}
		}
		return o.updateLedger(ctx, tx, item.IntentID, deliveryState, now)
	})
	return cancelled, changes, err
}

// finishBlocked marks the recipient blocked, keeps the profile, and suppresses
// every other pending asynchronous message for that user. The guarded
// transition of the claimed delivery is the first write: when recovery already
// settled the attempt uncertain or a newer claim owns the delivery, nothing is
// blocked, no digest is closed, no held duplicate is released, and the
// recipient is not marked blocked.
func (o *Outbox) finishBlocked(ctx context.Context, item claimed, attempt int, class Class) error {
	now := o.now()
	var cancelled frozenCancellation
	var changes []store.TerminalChange
	err := o.withTx(ctx, func(tx *sql.Tx) error {
		retry := store.RetryDisposition("not_retryable_before_send")
		if attempt > 0 {
			retry = "no_retry_known_failure"
		}
		var err error
		changes, err = store.SettleNotificationsTx(ctx, tx, []store.TerminalTransition{{
			DeliveryID: item.DeliveryID, FromState: "in_flight", ClaimToken: item.ClaimToken,
			State: "blocked", Reason: "recipient_blocked", Retry: retry, At: now,
		}}, nil)
		if err != nil {
			return err
		}
		if len(changes) == 0 {
			return errClaimLost
		}
		if err := o.closeAttempt(ctx, tx, item, attempt, "blocked", class, 0, now); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE users SET blocked=1, updated_at=? WHERE id=?`,
			formatTime(now), int64(item.UserID)); err != nil {
			return fmt.Errorf("persist recipient block: %w", store.Translate(err))
		}
		cancelled, err = o.cancelFrozenSuccessors(ctx, tx, item, "blocked")
		if err != nil {
			return err
		}
		if err := o.closeBatch(ctx, tx, item, "blocked"); err != nil {
			return err
		}
		return o.updateLedger(ctx, tx, item.IntentID, "blocked", now)
	})
	if err != nil {
		return err
	}
	emitCommittedDecisions(ctx, o.log, o.sqlDB(), changes, decisionRecord{
		kind: item.Kind, attempt: attempt, class: class, reason: "recipient_blocked",
	})
	_ = o.drainFrozenSuccessors(ctx, cancelled)
	// The block was committed with the outcome. A later write could re-block
	// a recipient after /start re-engages them.
	return o.cleanupBlockedRecipient(ctx, item.UserID, now)
}

// ReengageRecipient resolves all unsent blocked work before enabling new
// deliveries. The final guarded update serializes with concurrent enqueue and
// block transactions; a failed cleanup leaves the recipient blocked.
func (o *Outbox) ReengageRecipient(ctx context.Context, userID identity.UserID) error {
	for {
		if err := o.cleanupBlockedRecipient(ctx, userID, o.now()); err != nil {
			return err
		}
		done := false
		err := o.withTx(ctx, func(tx *sql.Tx) error {
			result, err := tx.ExecContext(ctx, `UPDATE users SET blocked=0, updated_at=?
WHERE id=? AND blocked=1 AND NOT EXISTS (
 SELECT 1 FROM deliveries d JOIN intents i ON i.id=d.intent_id
 WHERE d.user_id=users.id AND d.state='pending' AND i.send_started_at IS NULL
)`, formatTime(o.now()), int64(userID))
			if err != nil {
				return fmt.Errorf("clear recipient block: %w", store.Translate(err))
			}
			n, err := result.RowsAffected()
			if err != nil {
				return fmt.Errorf("count cleared recipient blocks: %w", err)
			}
			if n != 0 {
				done = true
				return nil
			}
			var blocked int
			if err := tx.QueryRowContext(ctx, `SELECT blocked FROM users WHERE id=?`, int64(userID)).Scan(&blocked); err != nil {
				return fmt.Errorf("read recipient block: %w", store.Translate(err))
			}
			done = blocked == 0
			return nil
		})
		if err != nil {
			return err
		}
		if done {
			return nil
		}
	}
}

// reconcileBlockedRecipients resumes bounded suppression from the durable user
// flag before claiming any work. The flag is committed with the original
// blocked outcome, so a failed propagation or cleanup cannot open a send path.
func (o *Outbox) reconcileBlockedRecipients(ctx context.Context) error {
	rows, err := o.db.QueryContext(ctx, `SELECT u.id FROM users u WHERE u.blocked=1 AND EXISTS (
 SELECT 1 FROM deliveries d JOIN intents i ON i.id=d.intent_id
 WHERE d.user_id=u.id AND d.state='pending' AND i.send_started_at IS NULL
) ORDER BY u.id`)
	if err != nil {
		return fmt.Errorf("find blocked recipients: %w", store.Translate(err))
	}
	var users []identity.UserID
	for rows.Next() {
		var userID int64
		if err := rows.Scan(&userID); err != nil {
			rows.Close()
			return fmt.Errorf("scan blocked recipient: %w", store.Translate(err))
		}
		users = append(users, identity.UserID(userID))
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return fmt.Errorf("read blocked recipients: %w", store.Translate(err))
	}
	if err := rows.Close(); err != nil {
		return fmt.Errorf("close blocked recipients: %w", store.Translate(err))
	}
	for _, userID := range users {
		if err := o.cleanupBlockedRecipient(ctx, userID, o.now()); err != nil {
			return err
		}
	}
	return nil
}

// cleanupBlockedRecipient terminally settles pending and held work in
// bounded, idempotent chunks. It never calls the transport.
func (o *Outbox) cleanupBlockedRecipient(ctx context.Context, userID identity.UserID, now time.Time) error {
	for {
		var changed []store.TerminalChange
		err := o.withTx(ctx, func(tx *sql.Tx) error {
			rows, err := tx.QueryContext(ctx, `
SELECT d.id FROM deliveries d JOIN intents i ON i.id=d.intent_id
WHERE d.user_id=? AND d.state='pending' AND i.send_started_at IS NULL
 AND EXISTS (SELECT 1 FROM users u WHERE u.id=d.user_id AND u.blocked=1)
ORDER BY d.id LIMIT 100`, int64(userID))
			if err != nil {
				return fmt.Errorf("select deliveries to block: %w", store.Translate(err))
			}
			var transitions []store.TerminalTransition
			for rows.Next() {
				var id string
				if err := rows.Scan(&id); err != nil {
					rows.Close()
					return fmt.Errorf("scan delivery to block: %w", store.Translate(err))
				}
				transitions = append(transitions, store.TerminalTransition{
					DeliveryID: id, FromState: "pending", State: "blocked",
					Reason: "recipient_blocked", Retry: "not_retryable_before_send", At: now,
				})
			}
			if err := rows.Err(); err != nil {
				rows.Close()
				return fmt.Errorf("read deliveries to block: %w", store.Translate(err))
			}
			if err := rows.Close(); err != nil {
				return fmt.Errorf("close deliveries to block: %w", store.Translate(err))
			}
			changed, err = store.SettleNotificationsTx(ctx, tx, transitions, nil)
			return err
		})
		if err != nil {
			return err
		}
		emitCommittedDecisions(ctx, o.log, o.sqlDB(), changed, decisionRecord{
			kind: "announcement", class: ClassRecipientBlocked, reason: "recipient_blocked",
		})
		if len(changed) == 0 {
			break
		}
	}
	return nil
}

func (o *Outbox) closeAttempt(ctx context.Context, tx *sql.Tx, item claimed, attempt int, outcome string, class Class, retryAfter time.Duration, now time.Time) error {
	if attempt <= 0 {
		return nil
	}
	var retrySeconds any
	if retryAfter > 0 {
		retrySeconds = int(retryAfter / time.Second)
	}
	facts := attemptFacts(outcome, class, item.sendErr)
	if _, err := tx.ExecContext(ctx, `
UPDATE delivery_attempts SET finished_at=?, outcome=?, error_class=?, retry_after_seconds=?, diagnostic_version=1,
 transport_stage=?, transport_class=?, transmission_knowledge=?, retry_disposition=?, http_status=?, api_status=?
WHERE delivery_id=? AND attempt=?`,
		formatTime(now), outcome, string(class), retrySeconds, string(facts.Stage), string(facts.Class), string(facts.Transmission), string(facts.Retry), nullableStatus(facts.HTTPStatus), nullableStatus(facts.APIStatus), item.DeliveryID, attempt); err != nil {
		return fmt.Errorf("finish attempt: %w", store.Translate(err))
	}
	return nil
}

// attemptFacts records only observed transport facts, never raw response or
// error text. A received Bot API response is the sole evidence for
// response_received: a classification alone, including a locally decided
// permanent rejection, never claims that a response arrived.
func attemptFacts(outcome string, class Class, sendErr error) store.AttemptFacts {
	f := store.AttemptFacts{Stage: "transport", Class: "unknown", Transmission: "acceptance_unknown", Retry: "no_retry_possible_acceptance"}
	var apiErr *telegram.APIError
	responded := errors.As(sendErr, &apiErr) && apiErr != nil && apiErr.HTTPStatus >= 100 && apiErr.HTTPStatus <= 599
	switch {
	case responded:
		f.Stage, f.Transmission = "response", "response_received"
		f.HTTPStatus = apiErr.HTTPStatus
		if apiErr.CodeFromAPI && apiErr.Code >= 100 && apiErr.Code <= 599 {
			f.Class, f.APIStatus = "api_rejection", apiErr.Code
		} else {
			f.Class = "http_response"
		}
		switch class {
		case ClassRateLimited, ClassPermanent, ClassRecipientBlocked:
			f.Retry = "no_retry_known_failure"
		}
	case class == ClassUnreachable:
		f.Class, f.Transmission, f.Retry = "network_unavailable", "pre_transmission_failure", "no_retry_known_failure"
	case class == ClassPermanent:
		// No response was observed, so the permanent rejection was decided
		// locally before any request bytes were written.
		f.Class, f.Transmission, f.Retry = "none", "pre_transmission_failure", "no_retry_known_failure"
	case class == ClassRateLimited, class == ClassRecipientBlocked:
		// These classes assert a provider response that was not observed.
		f.Retry = "no_retry_possible_acceptance"
	case class == ClassCrashInFlight:
		f.Stage, f.Transmission = "recovery", "restart_unknown"
	case class == "":
		f.Stage, f.Class, f.Transmission, f.Retry = "response", "none", "response_received", "not_applicable"
	case class == ClassAmbiguous:
		// A timeout or reset may follow a written request, so acceptance stays
		// unknown; only the observed transport class becomes more specific.
		if errors.Is(sendErr, context.DeadlineExceeded) {
			f.Class = "timeout"
		} else if errors.Is(sendErr, syscall.ECONNRESET) {
			f.Class = "connection_reset"
		}
	}
	if outcome == "undelivered" {
		f.Retry = "retry_scheduled"
	}
	return f
}

func nullableStatus(status int) any {
	if status == 0 {
		return nil
	}
	return status
}

func (o *Outbox) updateLedger(ctx context.Context, tx *sql.Tx, intentID, state string, now time.Time) error {
	if _, err := tx.ExecContext(ctx, `UPDATE announcement_recipients SET state=?, updated_at=? WHERE intent_id=?`,
		state, formatTime(now), intentID); err != nil {
		return fmt.Errorf("update announcement ledger: %w", store.Translate(err))
	}
	return nil
}

// emitTerminalSkip records one committed terminal skip or cancellation that
// did not reach the transport. It carries only the opaque delivery identifier,
// the numeric attempt, and bounded lifecycle values. The message matches the
// reported state: a committed cancellation is forwarded as a cancellation
// record, never as a terminal skip.
func (o *Outbox) emitTerminalSkip(ctx context.Context, item claimed, attempt int, state, reason string) {
	message := logging.MsgDeliveryTerminalSkip
	switch state {
	case "cancelled", "canceled":
		message = logging.MsgDeliveryCancellation
	}
	logging.EmitContext(ctx, o.log, slog.LevelInfo, message,
		logging.Component(logging.ComponentDelivery),
		logging.DeliveryID(item.DeliveryID),
		logging.Attempt(attempt),
		logging.DeliveryState(state),
		logging.Kind(item.Kind),
		logging.Reason(reason))
}

// decisionRecord carries the non-decision fields of the single operational
// record written for a committed terminal delivery decision.
type decisionRecord struct {
	kind    string
	attempt int
	class   Class
	// reason is the legacy lifecycle reason. When empty the committed
	// catalogue code is used. Both values stay within their closed sets.
	reason string
}

// emitCommittedDecisions writes exactly one operational record per committed
// terminal decision, only after the enclosing transaction committed. The
// message is the existing record for the committed state, extended with the
// persisted decision facts: the catalogue code, its fixed description version,
// the decision instant, and the immutable planned scope when known. The raw
// delivery identity is addressed to the app's redacting handler.
func emitCommittedDecisions(ctx context.Context, log *slog.Logger, q decisionScopeQuerier, changes []store.TerminalChange, rec decisionRecord) {
	for _, change := range changes {
		if change.Reason == "" || change.DescriptionVersion != 1 {
			continue
		}
		fields := []logging.Field{
			logging.Component(logging.ComponentDelivery),
			logging.ForwardedDeliveryID(change.DeliveryID),
			logging.Kind(rec.kind),
			logging.DeliveryState(change.State),
			logging.DecisionReason(string(change.Reason)),
			logging.DecisionVersion(change.DescriptionVersion),
			logging.DecidedAt(change.At),
		}
		level := slog.LevelInfo
		message := logging.MsgDeliveryTerminalSkip
		switch change.State {
		case "failed", "uncertain", "blocked":
			message = logging.MsgDeliveryTerminal
			level = slog.LevelError
			fields = append(fields, logging.ErrorClass(string(rec.class)))
		case "cancelled", "canceled":
			message = logging.MsgDeliveryCancellation
		}
		if rec.attempt > 0 {
			fields = append(fields, logging.Attempt(rec.attempt))
		}
		reason := rec.reason
		if reason == "" {
			reason = string(change.Reason)
		}
		if reason != "" {
			fields = append(fields, logging.Reason(reason))
		}
		if q != nil && change.IntentID != "" {
			var source, region, operator, queue string
			err := q.QueryRowContext(ctx, `SELECT COALESCE(schedule_source,''),COALESCE(schedule_region,''),COALESCE(schedule_operator,''),COALESCE(schedule_queue,'') FROM intents WHERE id=?`, change.IntentID).
				Scan(&source, &region, &operator, &queue)
			if err == nil {
				fields = append(fields, logging.Source(source), logging.Region(region), logging.Operator(operator), logging.Queue(queue))
			}
		}
		logging.EmitContext(ctx, log, level, message, fields...)
	}
}

type decisionScopeQuerier interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func (o *Outbox) now() time.Time {
	return o.clock.Now().UTC().Truncate(time.Second)
}

func formatTime(t time.Time) string {
	return t.UTC().Truncate(time.Second).Format(time.RFC3339)
}

func parseTime(value string) time.Time {
	parsed, err := time.Parse(time.RFC3339, value)
	if err != nil {
		return time.Time{}
	}
	return parsed.UTC()
}

// newClaimToken returns a fresh identity for one successful claim. The owner
// prefix keeps the worker visible in the stored claim, while the random suffix
// makes every claim distinct, so a same-worker reclaim can never satisfy an
// earlier claim's guards.
func (o *Outbox) newClaimToken() (string, error) {
	id, err := newID()
	if err != nil {
		return "", err
	}
	return o.owner + ":" + id, nil
}

func newID() (string, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("generate identifier: %w", err)
	}
	return hex.EncodeToString(raw[:]), nil
}

func mustID() string {
	id, err := newID()
	if err != nil {
		panic(err)
	}
	return id
}

func nullableString(value string) any {
	if value == "" {
		return nil
	}
	return value
}

func randFloat() float64 {
	var raw [8]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return 0.5
	}
	value := uint64(raw[0])<<56 | uint64(raw[1])<<48 | uint64(raw[2])<<40 | uint64(raw[3])<<32 |
		uint64(raw[4])<<24 | uint64(raw[5])<<16 | uint64(raw[6])<<8 | uint64(raw[7])
	return float64(value>>11) / float64(uint64(1)<<53)
}
