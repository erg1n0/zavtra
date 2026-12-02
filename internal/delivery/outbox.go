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
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/identity"
	"energy-mk/internal/store"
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

// BoundaryGuard revalidates a frozen quiet view in the send-start transaction.
type BoundaryGuard interface {
	CheckBoundary(context.Context, *sql.Tx, BoundaryRequest) (bool, error)
}

type BoundaryRequest struct {
	UserID identity.UserID
	ChatID identity.ChatID
	ProfileID, SourceID, Payload string
	Now time.Time
}

// Options configures an Outbox.
type Options struct {
	Clock      clock.Clock
	Sender     Sender
	Recipients RecipientState
	Schedule   ScheduleValidity
	Batch      BatchHook
	Boundary BoundaryGuard
	Logger     *slog.Logger
	Config     Config
	Pacer      Pacer
	Owner      string
	Jitter     func() float64
}

// Outbox is the durable delivery path.
type Outbox struct {
	db         DB
	clock      clock.Clock
	sender     Sender
	recipients RecipientState
	schedule   ScheduleValidity
	batch      BatchHook
	boundary   BoundaryGuard
	log        *slog.Logger
	cfg        Config
	pacer      Pacer
	owner      string
	jitter     func() float64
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
		db:         db,
		clock:      now,
		sender:     opts.Sender,
		recipients: opts.Recipients,
		schedule:   opts.Schedule,
		batch:      opts.Batch,
		boundary:   opts.Boundary,
		log:        logger,
		cfg:        cfg,
		pacer:      pacer,
		owner:      owner,
		jitter:     jitter,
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

// Enqueue persists an intent and its delivery row in one transaction. A
// duplicate key is suppressed: the existing intent is untouched and the
// suppression is recorded once in the audit log.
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
		inserted, err := tx.ExecContext(ctx, `
INSERT INTO intents(id,dedup_key,user_id,profile_id,kind,payload,payload_hash,state,not_before,expires_at,created_at,updated_at)
VALUES (?,?,?,?,?,?,?,'pending',?,?,?,?)
ON CONFLICT(dedup_key) DO NOTHING`,
			intentID, request.Key, int64(request.UserID), nullableString(request.ProfileID), request.Kind,
			payload, request.PayloadHash, formatTime(request.NotBefore), formatTime(request.ExpiresAt),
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
			if err := store.Append(ctx, tx, "system", "delivery_duplicate", "suppressed", ""); err != nil {
				return err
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
	rows, err := o.db.QueryContext(ctx, `SELECT id, dedup_key FROM intents WHERE state='pending' AND `+where, args...)
	if err != nil {
		return 0, fmt.Errorf("find cancellable intents: %w", store.Translate(err))
	}
	type candidate struct {
		id  string
		key string
	}
	var candidates []candidate
	for rows.Next() {
		var entry candidate
		if err := rows.Scan(&entry.id, &entry.key); err != nil {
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
		cancelled, err := o.cancelCandidate(ctx, entry.id, entry.key)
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
func (o *Outbox) cancelCandidate(ctx context.Context, intentID, key string) (bool, error) {
	nowText := formatTime(o.now())
	cancelled := false
	err := o.withTx(ctx, func(tx *sql.Tx) error {
		update, err := tx.ExecContext(ctx, `UPDATE intents SET state='cancelled', updated_at=? WHERE id=? AND state='pending'`, nowText, intentID)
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
		if _, err := tx.ExecContext(ctx, `UPDATE deliveries SET state='cancelled', claimed_by=NULL, claimed_until=NULL, updated_at=? WHERE intent_id=? AND state='pending'`, nowText, intentID); err != nil {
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
		if err := o.resolveHeldIntents(ctx, tx, intentID, "cancelled"); err != nil {
			return err
		}
		cancelled = true
		return nil
	})
	if err != nil {
		return false, err
	}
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
	if db := o.sqlDB(); db != nil {
		return store.WithTx(ctx, db, fn)
	}
	return fn(nil)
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
}

// Result describes one processed delivery.
type Result struct {
	IntentKey     string
	State         string
	Attempts      int
	Class         Class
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
// order. It is the seam used by tests and by Run's worker loop.
func (o *Outbox) ProcessOnce(ctx context.Context) (Batch, error) {
	var batch Batch
	for range o.cfg.BatchSize {
		if err := ctx.Err(); err != nil {
			return batch, err
		}
		item, ok, err := o.claim(ctx)
		if err != nil {
			return batch, err
		}
		if !ok {
			return batch, nil
		}
		result, err := o.dispatch(ctx, item)
		if err != nil {
			return batch, err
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
	return batch, nil
}

// Run recovers interrupted attempts, then dispatches until ctx ends. A clean
// shutdown returns nil.
func (o *Outbox) Run(ctx context.Context) error {
	if _, err := o.Recover(ctx); err != nil {
		return err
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
	if err := ctx.Err(); err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	return nil
}

func (o *Outbox) worker(ctx context.Context) {
	for {
		if err := ctx.Err(); err != nil {
			return
		}
		if _, err := o.ProcessOnce(ctx); err != nil {
			if errors.Is(err, context.Canceled) {
				return
			}
			o.log.ErrorContext(ctx, "delivery worker pass failed", "error_class", "delivery_worker")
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
func (o *Outbox) claim(ctx context.Context) (claimed, bool, error) {
	now := o.now()
	var item claimed
	token, err := o.newClaimToken()
	if err != nil {
		return claimed{}, false, err
	}
	item.ClaimToken = token
	var payloadRaw, notBefore, expiresAt string
	err = o.withTx(ctx, func(tx *sql.Tx) error {
		if tx == nil {
			return fmt.Errorf("delivery: database does not support transactions")
		}
		row := tx.QueryRowContext(ctx, `
SELECT d.id, d.intent_id, i.dedup_key, d.user_id, d.chat_id, COALESCE(i.profile_id,''), i.kind, i.payload, i.not_before, i.expires_at, COALESCE(i.source_id,''), i.source_epoch
FROM deliveries d
JOIN intents i ON i.id = d.intent_id
WHERE d.state = 'pending' AND i.state = 'pending'
  AND (d.next_attempt_at IS NULL OR d.next_attempt_at <= ?)
  AND i.not_before <= ?
  AND (
	i.kind NOT IN ('quiet_prewindow','quiet_postwindow') OR i.dedup_key NOT LIKE 'frozen:%'
	OR NOT EXISTS (
		SELECT 1 FROM intents earlier
		WHERE earlier.dedup_key >= substr(i.dedup_key, 1, length(i.dedup_key) - 10)
		  AND earlier.dedup_key < i.dedup_key
		  AND earlier.state IN ('pending','processing','sending','held')
	))
  AND NOT EXISTS (
	SELECT 1 FROM deliveries other WHERE other.state = 'in_flight'
	AND (other.user_id = d.user_id OR other.chat_id = d.chat_id))
ORDER BY i.created_at ASC, i.id ASC
LIMIT 1`, formatTime(now), formatTime(now))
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
		return claimed{}, false, err
	}
	payload, err := decodePayload(payloadRaw)
	if err != nil {
		// A corrupt payload can never be sent; fail the delivery terminally.
		o.log.ErrorContext(ctx, "delivery payload unreadable",
			"intent_key", item.Key, "attempt", 0, "error_class", string(ClassPermanent))
		if err := o.finishTerminal(ctx, item, "failed", 0, ClassPermanent, 0, ""); err != nil {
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

// dispatch gates and performs one claimed attempt.
func (o *Outbox) dispatch(ctx context.Context, item claimed) (Result, error) {
	now := o.now()
	result := Result{IntentKey: item.Key}

	recipient, err := o.recipients.Recipient(ctx, item.UserID, item.ProfileID)
	if err != nil {
		return result, fmt.Errorf("read recipient %d: %w", item.UserID, err)
	}
	rules := DispatchRules{ExpiresAt: item.ExpiresAt, Quiet: item.Payload.Quiet, Emergency: item.Payload.Emergency}
	verdict := Decide(now, rules, recipient, o.cfg.Location)

	if verdict.Action == ActionSend && item.Payload.RequiresFreshSchedule && o.schedule != nil {
		usable, err := o.schedule.ScheduleUsable(ctx, item.ProfileID)
		if err != nil {
			return result, fmt.Errorf("revalidate schedule for intent %s: %w", item.Key, err)
		}
		if !usable {
			verdict = Verdict{Action: ActionCancel, Reason: "stale_schedule"}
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
		return result, o.finishTerminal(ctx, item, "expired", 0, "", 0, verdict.Reason)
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
		return result, o.finishTerminal(ctx, item, "cancelled", 0, "", 0, verdict.Reason)
	default:
		result.State = "skipped"
		return result, o.finishTerminal(ctx, item, "skipped", 0, "", 0, verdict.Reason)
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
		return result, err
	}

	if err := o.pacer.Wait(ctx, item.ChatID); err != nil {
		// Cancellation while waiting means nothing was sent.
		if releaseErr := o.releaseUnsent(ctx, item, attempt, "cancelled"); releaseErr != nil {
			if errors.Is(releaseErr, errClaimLost) {
				return o.lostClaimResult(ctx, item)
			}
			return result, releaseErr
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

	text := item.Payload.Text
	if batchID, isBatch := batchIdentity(item); isBatch {
		if o.batch == nil {
			return o.skipClaim(ctx, item, attempt, "batch_hook_missing")
		}
		prepared, err := o.prepareBatch(ctx, item, batchID)
		if err != nil {
			return result, err
		}
		if prepared.Suppress {
			return o.skipClaim(ctx, item, attempt, prepared.Reason)
		}
		if prepared.Text != "" {
			text = prepared.Text
		}
	}

	// Durable send-start. Content and digest preparation are complete; this
	// guarded transition is the last step before the transport call, so an
	// activation commit that wins the race leaves no row to start and no send.
	started, err := o.commitSendStart(ctx, item)
	if err != nil {
		return result, err
	}
	if !started {
		result.State = "cancelled"
		return result, o.finishTerminal(ctx, item, "cancelled", attempt, "", 0, "source_switch")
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
		if err := o.finishSent(ctx, item, attempt, outcome.MessageID); err != nil {
			if errors.Is(err, errClaimLost) {
				return o.lostClaimResult(ctx, item)
			}
			return result, err
		}
		result.State = "sent"
		return result, nil
	}

	class, retryAfter := Classify(sendErr)
	result.Class = class
	if class.Retryable() && used+1 < o.cfg.MaxAttempts {
		delay := Backoff(used+1, o.cfg.RetryBase, o.cfg.RetryMax, o.jitter)
		if retryAfter > delay {
			delay = retryAfter
		}
		state, err := o.finishRetry(ctx, item, attempt, class, retryAfter, delay)
		if err != nil {
			return result, err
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
			return result, err
		}
		return result, nil
	}
	return result, o.finishTerminal(ctx, item, terminal, attempt, class, retryAfter, string(class))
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
	now := o.now()
	err := o.withTx(ctx, func(tx *sql.Tx) error {
		update, err := tx.ExecContext(ctx, `
UPDATE deliveries SET state='skipped', claimed_by=NULL, claimed_until=NULL, updated_at=?
WHERE id=? AND state='in_flight' AND claimed_by=?`,
			formatTime(now), item.DeliveryID, item.ClaimToken)
		if err != nil {
			return fmt.Errorf("skip delivery: %w", store.Translate(err))
		}
		affected, err := update.RowsAffected()
		if err != nil {
			return fmt.Errorf("count skipped delivery: %w", err)
		}
		if affected == 0 {
			return errClaimLost
		}
		if err := o.closeAttempt(ctx, tx, item.DeliveryID, attempt, "cancelled", "", 0, now); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE intents SET state='skipped', updated_at=? WHERE id=? AND state='processing'`,
			formatTime(now), item.IntentID); err != nil {
			return fmt.Errorf("skip intent: %w", store.Translate(err))
		}
		if _, err := tx.ExecContext(ctx, `
UPDATE announcement_recipients SET state='skipped', updated_at=? WHERE intent_id=? AND state='pending'`,
			formatTime(now), item.IntentID); err != nil {
			return fmt.Errorf("skip announcement ledger row: %w", store.Translate(err))
		}
		if err := o.closeBatch(ctx, tx, item, "skipped"); err != nil {
			return err
		}
		return o.resolveHeldIntents(ctx, tx, item.IntentID, "skipped")
	})
	if err != nil {
		return err
	}
	o.log.InfoContext(ctx, "delivery terminal skip",
		"intent_key", item.Key, "attempt", attempt, "delivery_state", "skipped", "kind", item.Kind, "reason", reason)
	return nil
}

// skipClaim closes an ineligible claimed attempt and reports the state that
// stands afterwards. When another write settled the claim first, its recorded
// outcome is reported instead of a competing skip.
func (o *Outbox) skipClaim(ctx context.Context, item claimed, attempt int, reason string) (Result, error) {
	if err := o.skipIneligible(ctx, item, attempt, reason); err != nil {
		if errors.Is(err, errClaimLost) {
			return o.lostClaimResult(ctx, item)
		}
		return Result{IntentKey: item.Key}, err
	}
	return Result{IntentKey: item.Key, State: "skipped"}, nil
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
	claimedBy  string
}

// Recover classifies attempts interrupted by a process stop. Their outcome is
// indeterminate, so they are settled as terminal uncertain and never replayed.
// The selection is only a candidate list: each attempt is claimed again inside
// its recovery transaction, so an attempt that a live worker settled after the
// selection (for example a retry it proved undelivered) keeps that outcome.
// Every terminal row of one interrupted attempt is classified, and its digest
// generation closed, in one transaction: an interruption during recovery
// leaves the attempt intact for the next run.
func (o *Outbox) Recover(ctx context.Context) (int, error) {
	now := o.now()
	found, err := o.selectInterrupted(ctx)
	if err != nil {
		return 0, err
	}
	settled := 0
	for _, entry := range found {
		attempt, err := o.recoverInterrupted(ctx, entry, now)
		if err != nil {
			return 0, err
		}
		if attempt == 0 {
			continue
		}
		settled++
		o.log.ErrorContext(ctx, "delivery attempt uncertain after restart",
			"intent_key", entry.key, "attempt", attempt, "error_class", string(ClassCrashInFlight))
	}
	return settled, nil
}

// selectInterrupted lists the attempts currently left in flight, capturing the
// claim each was selected under.
func (o *Outbox) selectInterrupted(ctx context.Context) ([]interrupted, error) {
	rows, err := o.db.QueryContext(ctx, `
SELECT d.id, d.intent_id, i.dedup_key, COALESCE(d.claimed_by,'')
FROM deliveries d JOIN intents i ON i.id = d.intent_id
WHERE d.state = 'in_flight'`)
	if err != nil {
		return nil, fmt.Errorf("find interrupted deliveries: %w", store.Translate(err))
	}
	defer rows.Close()
	var found []interrupted
	for rows.Next() {
		var entry interrupted
		if err := rows.Scan(&entry.deliveryID, &entry.intentID, &entry.key, &entry.claimedBy); err != nil {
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
// touched. It returns the recorded attempt number, or zero when the claim was
// already settled.
func (o *Outbox) recoverInterrupted(ctx context.Context, entry interrupted, now time.Time) (int, error) {
	var attempt int
	err := o.withTx(ctx, func(tx *sql.Tx) error {
		update, err := tx.ExecContext(ctx, `
UPDATE deliveries SET state='uncertain', claimed_by=NULL, claimed_until=NULL, updated_at=?
WHERE id=? AND state='in_flight' AND COALESCE(claimed_by,'')=?`,
			formatTime(now), entry.deliveryID, entry.claimedBy)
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
INSERT INTO delivery_attempts(id,delivery_id,attempt,started_at,finished_at,outcome,error_class)
VALUES (?,?,?,?,?,?,?)`,
				mustID(), entry.deliveryID, attempt, formatTime(now), formatTime(now), "uncertain", string(ClassCrashInFlight)); err != nil {
				return fmt.Errorf("record interrupted attempt: %w", store.Translate(err))
			}
		}
		if _, err := tx.ExecContext(ctx, `
UPDATE delivery_attempts SET finished_at=?, outcome='uncertain', error_class=?
WHERE delivery_id=? AND finished_at IS NULL`, formatTime(now), string(ClassCrashInFlight), entry.deliveryID); err != nil {
			return fmt.Errorf("finish interrupted attempt: %w", store.Translate(err))
		}
		if _, err := tx.ExecContext(ctx, `UPDATE intents SET state='uncertain', updated_at=? WHERE id=?`, formatTime(now), entry.intentID); err != nil {
			return fmt.Errorf("mark interrupted intent uncertain: %w", store.Translate(err))
		}
		if _, err := tx.ExecContext(ctx, `UPDATE announcement_recipients SET state='uncertain', updated_at=? WHERE intent_id=?`, formatTime(now), entry.intentID); err != nil {
			return fmt.Errorf("update announcement ledger: %w", store.Translate(err))
		}
		if err := o.resolveHeldIntents(ctx, tx, entry.intentID, "uncertain"); err != nil {
			return err
		}
		return o.closeBatchKey(ctx, tx, entry.key, "uncertain")
	})
	if err != nil {
		return 0, err
	}
	return attempt, nil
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
func (o *Outbox) finishSent(ctx context.Context, item claimed, attempt int, messageID int64) error {
	now := o.now()
	err := o.withTx(ctx, func(tx *sql.Tx) error {
		update, err := tx.ExecContext(ctx, `
UPDATE deliveries SET state='sent', telegram_message_id=?, claimed_by=NULL, claimed_until=NULL, next_attempt_at=NULL, sent_at=?, updated_at=?
WHERE id=? AND state='in_flight' AND claimed_by=?`,
			messageID, formatTime(now), formatTime(now), item.DeliveryID, item.ClaimToken)
		if err != nil {
			return fmt.Errorf("mark delivery sent: %w", store.Translate(err))
		}
		affected, err := update.RowsAffected()
		if err != nil {
			return fmt.Errorf("count sent delivery: %w", err)
		}
		if affected == 0 {
			return errClaimLost
		}
		if err := o.closeAttempt(ctx, tx, item.DeliveryID, attempt, "accepted", "", 0, now); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE intents SET state='sent', updated_at=? WHERE id=?`, formatTime(now), item.IntentID); err != nil {
			return fmt.Errorf("mark intent sent: %w", store.Translate(err))
		}
		if err := o.closeBatch(ctx, tx, item, "sent"); err != nil {
			return err
		}
		if err := o.resolveHeldIntents(ctx, tx, item.IntentID, "sent"); err != nil {
			return err
		}
		return o.updateLedger(ctx, tx, item.IntentID, "sent", now)
	})
	if err != nil {
		return err
	}
	return nil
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
	staleSource := false
	err := o.withTx(ctx, func(tx *sql.Tx) error {
		update, err := tx.ExecContext(ctx, `
UPDATE deliveries SET state='pending', claimed_by=NULL, claimed_until=NULL, next_attempt_at=?, updated_at=?
WHERE id=? AND state='in_flight' AND claimed_by=?
 AND EXISTS (SELECT 1 FROM intents i WHERE i.id=?
  AND (COALESCE(i.source_id,'')=''
   OR i.source_epoch=COALESCE((SELECT a.epoch FROM source_activation a JOIN profiles p ON p.id=i.profile_id AND p.region_id=a.region_id), (SELECT a.epoch FROM source_activation a WHERE a.region_id=''), -1)))`,
			formatTime(next), formatTime(now), item.DeliveryID, item.ClaimToken, item.IntentID)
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
		if err := o.closeAttempt(ctx, tx, item.DeliveryID, attempt, "undelivered", class, retryAfter, now); err != nil {
			return err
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
	if staleSource {
		o.log.InfoContext(ctx, "delivery terminal skip",
			"intent_key", item.Key, "attempt", attempt, "delivery_state", "cancelled", "kind", item.Kind, "reason", "source_switch")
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
 (COALESCE(i.source_id,'')=''
  OR i.source_epoch=COALESCE((SELECT a.epoch FROM source_activation a JOIN profiles p ON p.id=i.profile_id AND p.region_id=a.region_id), (SELECT a.epoch FROM source_activation a WHERE a.region_id=''), -1))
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
UPDATE deliveries SET state='cancelled', claimed_by=NULL, claimed_until=NULL, next_attempt_at=NULL, updated_at=?
WHERE id=? AND state='in_flight' AND claimed_by=?`,
		formatTime(now), item.DeliveryID, item.ClaimToken)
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
	if err := o.closeAttempt(ctx, tx, item.DeliveryID, attempt, "undelivered", class, retryAfter, now); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
UPDATE intents SET state='cancelled', send_started_at=NULL, updated_at=? WHERE id=?`,
		formatTime(now), item.IntentID); err != nil {
		return fmt.Errorf("cancel stale-source intent: %w", store.Translate(err))
	}
	if err := o.closeBatch(ctx, tx, item, "cancelled"); err != nil {
		return err
	}
	if err := o.resolveHeldIntents(ctx, tx, item.IntentID, "cancelled"); err != nil {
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
	return o.withTx(ctx, func(tx *sql.Tx) error {
		update, err := tx.ExecContext(ctx, `
UPDATE deliveries SET state=?, claimed_by=NULL, claimed_until=NULL, updated_at=?
WHERE id=? AND state='in_flight' AND claimed_by=?`,
			state, formatTime(now), item.DeliveryID, item.ClaimToken)
		if err != nil {
			return fmt.Errorf("release delivery: %w", store.Translate(err))
		}
		affected, err := update.RowsAffected()
		if err != nil {
			return fmt.Errorf("count released delivery: %w", err)
		}
		if affected == 0 {
			return errClaimLost
		}
		if _, err := tx.ExecContext(ctx, `
UPDATE delivery_attempts SET finished_at=?, outcome='cancelled', error_class='shutdown' WHERE delivery_id=? AND attempt=?`,
			formatTime(now), item.DeliveryID, attempt); err != nil {
			return fmt.Errorf("close unattempted delivery: %w", store.Translate(err))
		}
		if _, err := tx.ExecContext(ctx, `UPDATE intents SET state=?, updated_at=? WHERE id=?`, state, formatTime(now), item.IntentID); err != nil {
			return fmt.Errorf("release intent: %w", store.Translate(err))
		}
		if err := o.closeBatch(ctx, tx, item, state); err != nil {
			return err
		}
		if err := o.resolveHeldIntents(ctx, tx, item.IntentID, state); err != nil {
			return err
		}
		return o.updateLedger(ctx, tx, item.IntentID, state, now)
	})
}

// finishTerminal persists a terminal state with exactly one structured log
// entry for failures and uncertainties. Message bodies and tokens are never
// logged.
func (o *Outbox) finishTerminal(ctx context.Context, item claimed, state string, attempt int, class Class, retryAfter time.Duration, reason string) error {
	callbackErr := o.terminalTransaction(ctx, item, state, attempt, class, retryAfter, reason)
	if errors.Is(callbackErr, errClaimLost) {
		// Another owner already settled this claim, so its recorded outcome
		// stands and this late write must not log a competing terminal result.
		return nil
	}
	if callbackErr != nil {
		return callbackErr
	}
	if state == "failed" || state == "uncertain" || state == "blocked" {
		o.logTerminal(ctx, item, state, attempt, class, reason)
	}
	return nil
}

func (o *Outbox) terminalTransaction(ctx context.Context, item claimed, state string, attempt int, class Class, retryAfter time.Duration, reason string) error {
	now := o.now()
	return o.withTx(ctx, func(tx *sql.Tx) error {
		intentState := state
		deliveryState := state
		if state == "expired" {
			deliveryState = "skipped"
		}
		// Settle only a claim this worker still owns. Recovery can classify a
		// live in-flight claim as uncertain, and activation can cancel the
		// intent, after the claim was taken; neither outcome may be overwritten
		// by a late terminal write.
		update, err := tx.ExecContext(ctx, `
UPDATE deliveries SET state=?, claimed_by=NULL, claimed_until=NULL, updated_at=?
WHERE id=? AND state='in_flight' AND claimed_by=?`,
			deliveryState, formatTime(now), item.DeliveryID, item.ClaimToken)
		if err != nil {
			return fmt.Errorf("finish delivery %s: %w", state, store.Translate(err))
		}
		affected, err := update.RowsAffected()
		if err != nil {
			return fmt.Errorf("count finished delivery %s: %w", state, err)
		}
		if affected == 0 {
			return errClaimLost
		}
		if attempt > 0 {
			outcome := state
			if state == "failed" {
				outcome = "rejected"
			}
			if err := o.closeAttempt(ctx, tx, item.DeliveryID, attempt, outcome, class, retryAfter, now); err != nil {
				return err
			}
		}
		if _, err := tx.ExecContext(ctx, `UPDATE intents SET state=?, updated_at=? WHERE id=?`, intentState, formatTime(now), item.IntentID); err != nil {
			return fmt.Errorf("finish intent %s: %w", state, store.Translate(err))
		}
		if err := o.closeBatch(ctx, tx, item, intentState); err != nil {
			return err
		}
		if err := o.resolveHeldIntents(ctx, tx, item.IntentID, intentState); err != nil {
			return err
		}
		return o.updateLedger(ctx, tx, item.IntentID, deliveryState, now)
	})
}

// finishBlocked marks the recipient blocked, keeps the profile, and suppresses
// every other pending asynchronous message for that user. The guarded
// transition of the claimed delivery is the first write: when recovery already
// settled the attempt uncertain or a newer claim owns the delivery, nothing is
// blocked, no digest is closed, no held duplicate is released, and the
// recipient is not marked blocked.
func (o *Outbox) finishBlocked(ctx context.Context, item claimed, attempt int, class Class) error {
	now := o.now()
	err := o.withTx(ctx, func(tx *sql.Tx) error {
		update, err := tx.ExecContext(ctx, `
UPDATE deliveries SET state='blocked', claimed_by=NULL, claimed_until=NULL, updated_at=?
WHERE id=? AND state='in_flight' AND claimed_by=?`,
			formatTime(now), item.DeliveryID, item.ClaimToken)
		if err != nil {
			return fmt.Errorf("mark claimed delivery blocked: %w", store.Translate(err))
		}
		affected, err := update.RowsAffected()
		if err != nil {
			return fmt.Errorf("count blocked delivery: %w", err)
		}
		if affected == 0 {
			return errClaimLost
		}
		if err := o.closeAttempt(ctx, tx, item.DeliveryID, attempt, "blocked", class, 0, now); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
UPDATE deliveries SET state='blocked', updated_at=? WHERE user_id=? AND state='pending'`,
			formatTime(now), int64(item.UserID)); err != nil {
			return fmt.Errorf("mark deliveries blocked: %w", store.Translate(err))
		}
		if _, err := tx.ExecContext(ctx, `
UPDATE intents SET state='blocked', updated_at=? WHERE id=? OR (user_id=? AND state='pending')`,
			formatTime(now), item.IntentID, int64(item.UserID)); err != nil {
			return fmt.Errorf("mark intents blocked: %w", store.Translate(err))
		}
		if _, err := tx.ExecContext(ctx, `UPDATE announcement_recipients SET state='blocked', updated_at=? WHERE user_id=? AND state='pending'`,
			formatTime(now), int64(item.UserID)); err != nil {
			return fmt.Errorf("update announcement ledger: %w", store.Translate(err))
		}
		if err := o.closeBatch(ctx, tx, item, "blocked"); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
UPDATE intents SET state='pending', blocking_intent_id=NULL, updated_at=?
WHERE state='held' AND blocking_intent_id IN (
 SELECT id FROM intents WHERE user_id=? AND state='blocked')`,
			formatTime(now), int64(item.UserID)); err != nil {
			return fmt.Errorf("release held duplicates of blocked intents: %w", store.Translate(err))
		}
		return o.updateLedger(ctx, tx, item.IntentID, "blocked", now)
	})
	if err != nil {
		return err
	}
	if err := o.recipients.MarkBlocked(ctx, item.UserID); err != nil {
		o.log.ErrorContext(ctx, "mark recipient blocked failed",
			"intent_key", item.Key, "attempt", 0, "error_class", string(class))
		return fmt.Errorf("mark user %d blocked: %w", item.UserID, err)
	}
	o.logTerminal(ctx, item, "blocked", attempt, class, "recipient_blocked")
	return nil
}

func (o *Outbox) closeAttempt(ctx context.Context, tx *sql.Tx, deliveryID string, attempt int, outcome string, class Class, retryAfter time.Duration, now time.Time) error {
	if attempt <= 0 {
		return nil
	}
	var retrySeconds any
	if retryAfter > 0 {
		retrySeconds = int(retryAfter / time.Second)
	}
	if _, err := tx.ExecContext(ctx, `
UPDATE delivery_attempts SET finished_at=?, outcome=?, error_class=?, retry_after_seconds=?
WHERE delivery_id=? AND attempt=?`,
		formatTime(now), outcome, string(class), retrySeconds, deliveryID, attempt); err != nil {
		return fmt.Errorf("finish attempt: %w", store.Translate(err))
	}
	return nil
}

func (o *Outbox) updateLedger(ctx context.Context, tx *sql.Tx, intentID, state string, now time.Time) error {
	if _, err := tx.ExecContext(ctx, `UPDATE announcement_recipients SET state=?, updated_at=? WHERE intent_id=?`,
		state, formatTime(now), intentID); err != nil {
		return fmt.Errorf("update announcement ledger: %w", store.Translate(err))
	}
	return nil
}

func (o *Outbox) logTerminal(ctx context.Context, item claimed, state string, attempt int, class Class, reason string) {
	attributes := []any{
		"intent_key", item.Key,
		"attempt", attempt,
		"error_class", string(class),
		"delivery_state", state,
		"kind", item.Kind,
	}
	if item.ProfileID != "" {
		attributes = append(attributes, "profile_id", item.ProfileID)
	}
	if reason != "" {
		attributes = append(attributes, "reason", reason)
	}
	o.log.ErrorContext(ctx, "delivery terminal failure", attributes...)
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
