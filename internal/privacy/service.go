package privacy

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/clock"
	"energy-mk/internal/identity"
	"energy-mk/internal/logging"
	"energy-mk/internal/store"
)

// ErrDeletionPending reports that a user requested deletion; the profile must
// not be used for new alerts or configuration changes.
var ErrDeletionPending = errors.New("privacy: deletion requested")

// Audit action names for administrative access to user-linked data.
const (
	ActionSupportAccess        = "user.support.view"
	ActionDeletionRequested    = "user.deletion.request"
	ActionDeletionComplete     = "user.deletion.complete"
	ActionDeletionConfirmation = "user.deletion.confirm"
)

// ConfirmationText is the single confirmation sent after deletion. It contains
// no data about the deleted profile.
const ConfirmationText = "Ваші дані видалено. Дякуємо, що користувалися ботом."

const confirmationLifetime = 15 * time.Minute

// postCommitTimeout bounds the confirmation attempt and the cleanup that must
// happen after the deletion transaction commits, independent of the
// administrator's request context.
const postCommitTimeout = 30 * time.Second

// ConfirmationSender delivers the one-time deletion confirmation to the
// minimal transient destination.
type ConfirmationSender interface {
	Send(ctx context.Context, chatID identity.ChatID, text string) error
}

// Options configures a Service.
type Options struct {
	Clock        clock.Clock
	Confirmation ConfirmationSender
	// DispatchLock is shared with inbox dispatch. Only completion acquires
	// it; a handler may request deletion while already holding this lock.
	DispatchLock sync.Locker
	// Logger receives sanitized cleanup diagnostics. A nil logger writes
	// nothing; production completion callers pass the process logger.
	Logger *slog.Logger
	// EmitDecision forwards committed deletion decisions through the app's
	// redacting boundary. It is optional: persistence stays authoritative
	// when no emitter is wired.
	EmitDecision func(ctx context.Context, db *sql.DB, changes []store.TerminalChange, kind string)
}

// Service owns the deletion lifecycle and audited administrative access to
// user-linked data.
type Service struct {
	db           *sql.DB
	tx           *sql.Tx
	clock        clock.Clock
	confirmation ConfirmationSender
	dispatchLock sync.Locker
	logger       *slog.Logger
	emitDecision func(ctx context.Context, db *sql.DB, changes []store.TerminalChange, kind string)
}

// New returns a deletion service.
func New(db *sql.DB, opts Options) (*Service, error) {
	if db == nil {
		return nil, fmt.Errorf("privacy: nil database")
	}
	c := opts.Clock
	if c == nil {
		c = clock.SystemClock{}
	}
	return &Service{db: db, clock: c, confirmation: opts.Confirmation, dispatchLock: opts.DispatchLock, logger: opts.Logger, emitDecision: opts.EmitDecision}, nil
}

// WithTx returns a copy that records the request through tx, so a Telegram
// deletion request commits atomically with the profile flags and menu removal
// that accompany it. The receiver is unchanged.
func (s *Service) WithTx(tx *sql.Tx) *Service {
	if s == nil || tx == nil {
		return s
	}
	copy := *s
	copy.tx = tx
	return &copy
}

func (s *Service) transact(ctx context.Context, fn func(*sql.Tx) error) error {
	if s.tx != nil {
		return fn(s.tx)
	}
	return store.WithTx(ctx, s.db, fn)
}

// DeletionRequest is the recorded request an administrator completes.
type DeletionRequest struct {
	ID          string
	UserID      identity.UserID
	RequestedAt time.Time
	State       string
}

// Completion reports the outcome of one administrator completion. A failed
// confirmation is reported here and in the audit log without undoing deletion.
type Completion struct {
	UserID            identity.UserID
	ConfirmationSent  bool
	ConfirmationError error
}

// RequestDeletion records the request, blocks profile use, cancels pending
// intents and deliveries, and stops asynchronous notifications immediately.
func (s *Service) RequestDeletion(ctx context.Context, userID identity.UserID) (DeletionRequest, error) {
	now := s.now()
	request := DeletionRequest{UserID: userID, RequestedAt: now, State: "pending"}
	err := s.transact(ctx, func(tx *sql.Tx) error {
		var exists int
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM users WHERE id = ?`, int64(userID)).Scan(&exists); err != nil {
			return fmt.Errorf("look up user: %w", err)
		}
		if exists == 0 {
			return apperr.ErrNotFound
		}

		request.ID = rand.Text()
		result, err := tx.ExecContext(ctx, `
INSERT INTO deletion_requests(id,user_id,requested_at,state) VALUES (?,?,?,'pending')
ON CONFLICT(user_id) DO NOTHING`,
			request.ID, int64(userID), formatTime(now))
		if err != nil {
			return fmt.Errorf("record deletion request: %w", store.Translate(err))
		}
		inserted, err := result.RowsAffected()
		if err != nil {
			return fmt.Errorf("record deletion request: %w", err)
		}
		if inserted == 0 {
			var requestedAt string
			if err := tx.QueryRowContext(ctx, `SELECT id, requested_at, state FROM deletion_requests WHERE user_id = ?`, int64(userID)).
				Scan(&request.ID, &requestedAt, &request.State); err != nil {
				return fmt.Errorf("look up deletion request: %w", err)
			}
			parsed, err := time.Parse(time.RFC3339Nano, requestedAt)
			if err != nil {
				return fmt.Errorf("parse deletion request time: %w", err)
			}
			request.RequestedAt = parsed
		}
		if _, err := tx.ExecContext(ctx, `UPDATE users SET deletion_requested = 1, updated_at = ? WHERE id = ?`,
			formatTime(now), int64(userID)); err != nil {
			return fmt.Errorf("mark user deletion requested: %w", store.Translate(err))
		}
		if _, err := tx.ExecContext(ctx, `UPDATE profiles SET deletion_requested = 1, updated_at = ? WHERE user_id = ?`,
			formatTime(now), int64(userID)); err != nil {
			return fmt.Errorf("mark profile deletion requested: %w", store.Translate(err))
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM notification_suppressions WHERE user_id = ?`, int64(userID)); err != nil {
			return fmt.Errorf("remove notification suppressions: %w", store.Translate(err))
		}
		if s.tx != nil {
			// The caller owns the commit. Drain bounded settlements here so
			// a later batch failure rolls back with the request and menu.
			for {
				_, _, selected, err := cancelDeletionBatch(ctx, tx, userID, now)
				if err != nil {
					return fmt.Errorf("cancel pending deliveries: %w", err)
				}
				if selected < deletionDeliveryBatchSize {
					break
				}
			}
		}
		if inserted != 0 {
			return store.Append(ctx, tx, "user", ActionDeletionRequested, "recorded", "")
		}
		return nil
	})
	if err != nil {
		return DeletionRequest{}, err
	}
	if s.tx == nil {
		for {
			changes, kinds, selected, err := s.cancelDeletionDeliveries(ctx, userID, now)
			if err != nil {
				return DeletionRequest{}, err
			}
			if s.logger != nil && len(changes) > 0 {
				s.emitDeletionDecisions(ctx, changes, kinds)
			}
			if selected == 0 {
				break
			}
		}
	}
	return request, nil
}

const deletionDeliveryBatchSize = 100

func cancelDeletionBatch(ctx context.Context, tx *sql.Tx, userID identity.UserID, at time.Time) ([]store.TerminalChange, map[string]string, int, error) {
	rows, err := tx.QueryContext(ctx, `
SELECT d.id,d.state,i.kind
FROM deliveries d JOIN intents i ON i.id=d.intent_id
WHERE d.user_id=? AND d.state IN ('pending','in_flight')
  AND i.send_started_at IS NULL AND i.state IN ('pending','processing')
  AND COALESCE(d.claimed_by,'')=''
ORDER BY d.id LIMIT ?`, int64(userID), deletionDeliveryBatchSize)
	if err != nil {
		return nil, nil, 0, fmt.Errorf("select deletion deliveries: %w", store.Translate(err))
	}
	type candidate struct{ id, state, kind string }
	var candidates []candidate
	for rows.Next() {
		var item candidate
		if err := rows.Scan(&item.id, &item.state, &item.kind); err != nil {
			_ = rows.Close()
			return nil, nil, 0, fmt.Errorf("scan deletion delivery: %w", err)
		}
		candidates = append(candidates, item)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, nil, 0, fmt.Errorf("read deletion deliveries: %w", err)
	}
	if err := rows.Close(); err != nil {
		return nil, nil, 0, fmt.Errorf("close deletion deliveries: %w", err)
	}
	transitions := make([]store.TerminalTransition, 0, len(candidates))
	kinds := make(map[string]string, len(candidates))
	for _, item := range candidates {
		transitions = append(transitions, store.TerminalTransition{
			DeliveryID: item.id, FromState: item.state, State: "cancelled",
			Reason: store.ReasonCode("deletion_requested"),
			Retry:  store.RetryDisposition("not_applicable"), At: at,
		})
		kinds[item.id] = item.kind
	}
	changes, err := store.SettleNotificationsTx(ctx, tx, transitions, nil)
	if err != nil {
		return nil, nil, len(candidates), fmt.Errorf("settle deletion deliveries: %w", err)
	}
	return changes, kinds, len(candidates), nil
}

func (s *Service) cancelDeletionDeliveries(ctx context.Context, userID identity.UserID, at time.Time) ([]store.TerminalChange, map[string]string, int, error) {
	var changes []store.TerminalChange
	var kinds map[string]string
	var selected int
	err := store.WithTx(ctx, s.db, func(tx *sql.Tx) error {
		var err error
		changes, kinds, selected, err = cancelDeletionBatch(ctx, tx, userID, at)
		return err
	})
	if err != nil {
		return nil, nil, 0, err
	}
	return changes, kinds, selected, nil
}

func (s *Service) emitDeletionDecisions(ctx context.Context, changes []store.TerminalChange, kinds map[string]string) {
	byKind := make(map[string][]store.TerminalChange)
	for _, change := range changes {
		byKind[kinds[change.DeliveryID]] = append(byKind[kinds[change.DeliveryID]], change)
	}
	if s.emitDecision == nil {
		return
	}
	for kind, group := range byKind {
		s.emitDecision(ctx, s.db, group, kind)
	}
}

// EnsureUsable rejects profile use after a deletion request.
func (s *Service) EnsureUsable(ctx context.Context, userID identity.UserID) error {
	var userBlocked, profileBlocked int
	err := s.db.QueryRowContext(ctx, `
SELECT u.deletion_requested,
       COALESCE((SELECT p.deletion_requested FROM profiles p WHERE p.user_id = u.id AND p.active = 1), 0)
FROM users u WHERE u.id = ?`, int64(userID)).Scan(&userBlocked, &profileBlocked)
	if errors.Is(err, sql.ErrNoRows) {
		return apperr.ErrNotFound
	}
	if err != nil {
		return fmt.Errorf("check deletion state: %w", err)
	}
	if userBlocked == 1 || profileBlocked == 1 {
		return ErrDeletionPending
	}
	return nil
}

// AuditSupportAccess records an administrator's access to user-linked data
// using an opaque subject reference. The audit row contains no user, chat,
// username, or name value.
func (s *Service) AuditSupportAccess(ctx context.Context, actor string, userID identity.UserID) error {
	if actor == "" {
		return &apperr.ValidationError{Field: "actor", Err: fmt.Errorf("must not be empty")}
	}
	return store.WithTx(ctx, s.db, func(tx *sql.Tx) error {
		var exists int
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM users WHERE id = ?`, int64(userID)).Scan(&exists); err != nil {
			return fmt.Errorf("look up user: %w", err)
		}
		if exists == 0 {
			return apperr.ErrNotFound
		}
		ref, err := subjectRef(ctx, tx, userID)
		if err != nil {
			return err
		}
		return store.Append(ctx, tx, actor, ActionSupportAccess, "allowed", ref)
	})
}

// Serialize the deletion transaction with inbox reload and dispatch. Acquire
// before taking a DB connection and release before any confirmation I/O.
func (s *Service) completeDeletionTx(ctx context.Context, fn func(*sql.Tx) error) error {
	if s.dispatchLock != nil {
		s.dispatchLock.Lock()
		defer s.dispatchLock.Unlock()
	}
	return store.WithTx(ctx, s.db, fn)
}

// CompleteDeletion removes all user-linked rows in one transaction, removes the
// audit subject mapping without touching existing audit rows, and then makes a
// single confirmation attempt to a transient destination that is removed
// afterwards. Confirmation failure never rolls back deletion.
func (s *Service) CompleteDeletion(ctx context.Context, actor string, userID identity.UserID) (Completion, error) {
	if actor == "" {
		return Completion{}, &apperr.ValidationError{Field: "actor", Err: fmt.Errorf("must not be empty")}
	}
	report := Completion{UserID: userID}
	now := s.now()
	var chatID int64
	err := s.completeDeletionTx(ctx, func(tx *sql.Tx) error {
		var state string
		err := tx.QueryRowContext(ctx, `SELECT state FROM deletion_requests WHERE user_id = ?`, int64(userID)).Scan(&state)
		if errors.Is(err, sql.ErrNoRows) {
			return apperr.ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("read deletion request: %w", err)
		}
		if err := tx.QueryRowContext(ctx, `SELECT chat_id FROM users WHERE id = ?`, int64(userID)).Scan(&chatID); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return apperr.ErrNotFound
			}
			return fmt.Errorf("read user destination: %w", err)
		}

		ref, err := subjectRef(ctx, tx, userID)
		if err != nil {
			return err
		}
		if err := store.Append(ctx, tx, actor, ActionDeletionComplete, "completed", ref); err != nil {
			return err
		}

		for _, statement := range []struct {
			query string
			args  []any
		}{
			{`DELETE FROM delivery_attempts WHERE delivery_id IN (SELECT id FROM deliveries WHERE user_id = ?)`, []any{int64(userID)}},
			{`DELETE FROM announcement_recipients WHERE user_id = ?`, []any{int64(userID)}},
			{`DELETE FROM deliveries WHERE user_id = ?`, []any{int64(userID)}},
			{`DELETE FROM intents WHERE user_id = ?`, []any{int64(userID)}},
			{`DELETE FROM notification_suppressions WHERE user_id = ?`, []any{int64(userID)}},
			{`DELETE FROM profile_policy_history WHERE user_id = ?`, []any{int64(userID)}},
			{`DELETE FROM profiles WHERE user_id = ?`, []any{int64(userID)}},
			{`DELETE FROM settings WHERE key IN (?, ?, ?)`, []any{
				"profile_setup:" + strconv.FormatInt(int64(userID), 10),
				"profile_setup:" + strconv.FormatInt(int64(userID), 10) + ":work",
				"profile_setup:" + strconv.FormatInt(int64(userID), 10) + ":family",
			}},
			{`DELETE FROM deletion_requests WHERE user_id = ?`, []any{int64(userID)}},
		} {
			if _, err := tx.ExecContext(ctx, statement.query, statement.args...); err != nil {
				return fmt.Errorf("remove user-linked row: %w", store.Translate(err))
			}
		}
		if err := store.DeleteSubject(ctx, tx, int64(userID)); err != nil {
			return err
		}

		// Replace every stored update payload that identifies this subject with
		// non-identifying metadata. Processing timestamps and audit rows are
		// never rewritten. Only rows present at completion are touched, so a
		// later Telegram ID reuse cannot inherit an old payload.
		if _, err := tx.ExecContext(ctx, `
UPDATE inbox_updates
SET payload = json_object('update_id', json_extract(payload, '$.update_id'))
WHERE json_valid(payload)
  AND (json_extract(payload, '$.message.from.id') = ?
       OR json_extract(payload, '$.message.chat.id') = ?
       OR json_extract(payload, '$.message.chat.id') = ?
       OR json_extract(payload, '$.callback_query.from.id') = ?
       OR json_extract(payload, '$.callback_query.message.chat.id') = ?
       OR json_extract(payload, '$.callback_query.message.chat.id') = ?)`,
			int64(userID), int64(userID), chatID, int64(userID), int64(userID), chatID); err != nil {
			return fmt.Errorf("redact subject inbox payloads: %w", store.Translate(err))
		}

		// The destination deliberately outlives the user row: it exists only
		// until the single confirmation attempt below.
		if _, err := tx.ExecContext(ctx, `
INSERT INTO transient_confirmations(chat_id,user_id,expires_at) VALUES (?,?,?)
ON CONFLICT(chat_id) DO UPDATE SET user_id = excluded.user_id, expires_at = excluded.expires_at`,
			chatID, int64(userID), formatTime(now.Add(confirmationLifetime))); err != nil {
			return fmt.Errorf("record transient destination: %w", store.Translate(err))
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM users WHERE id = ?`, int64(userID)); err != nil {
			return fmt.Errorf("remove user: %w", store.Translate(err))
		}
		return nil
	})
	if err != nil {
		return Completion{}, err
	}

	// Reporting and transient-destination cleanup must survive an administrator
	// disconnect: they run on a bounded context detached from the request.
	postCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), postCommitTimeout)
	defer cancel()

	if s.confirmation == nil {
		report.ConfirmationError = fmt.Errorf("privacy: no confirmation sender configured")
	} else {
		report.ConfirmationError = s.confirmation.Send(postCtx, identity.ChatID(chatID), ConfirmationText)
	}
	report.ConfirmationSent = report.ConfirmationError == nil

	outcome := "sent"
	if !report.ConfirmationSent {
		outcome = "failed"
	}
	// The destination is discarded after this single attempt even if the send
	// was canceled, and the outcome is recorded regardless. Deletion is never
	// retried or rolled back.
	_, removalErr := s.db.ExecContext(postCtx, `DELETE FROM transient_confirmations WHERE chat_id = ?`, chatID)
	auditErr := s.recordConfirmation(postCtx, outcome)
	if removalErr != nil {
		removalErr = fmt.Errorf("remove transient destination: %w", removalErr)
		logging.EmitContext(postCtx, s.logger, slog.LevelWarn, logging.MsgCleanupFailed,
			logging.Component("privacy"),
			logging.Stage("cleanup"),
			logging.Operation("cleanup"),
			logging.Reason("cleanup_failed"),
			logging.ErrorClass(apperr.Class(removalErr)),
		)
	}
	if auditErr != nil {
		logging.EmitContext(postCtx, s.logger, slog.LevelWarn, logging.MsgCleanupFailed,
			logging.Component("privacy"),
			logging.Stage("audit"),
			logging.Operation("audit"),
			logging.Reason("cleanup_failed"),
			logging.ErrorClass(apperr.Class(auditErr)),
		)
	}
	if cleanupErr := errors.Join(removalErr, auditErr); cleanupErr != nil {
		return report, cleanupErr
	}
	return report, nil
}

// PendingDeletions lists requests an administrator still has to complete.
func (s *Service) PendingDeletions(ctx context.Context) ([]DeletionRequest, error) {
	rows, err := s.db.QueryContext(ctx, `
SELECT id, user_id, requested_at, state FROM deletion_requests
WHERE state = 'pending' ORDER BY requested_at, id`)
	if err != nil {
		return nil, fmt.Errorf("list deletion requests: %w", err)
	}
	defer rows.Close()

	var requests []DeletionRequest
	for rows.Next() {
		var (
			request     DeletionRequest
			userID      int64
			requestedAt string
		)
		if err := rows.Scan(&request.ID, &userID, &requestedAt, &request.State); err != nil {
			return nil, fmt.Errorf("scan deletion request: %w", err)
		}
		request.UserID = identity.UserID(userID)
		request.RequestedAt, err = time.Parse(time.RFC3339Nano, requestedAt)
		if err != nil {
			return nil, fmt.Errorf("parse deletion request time: %w", err)
		}
		requests = append(requests, request)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate deletion requests: %w", err)
	}
	return requests, nil
}

// recordConfirmation reports the single confirmation outcome to administrators
// through the audit log. It carries no subject reference because deletion has
// already removed the mapping.
func (s *Service) recordConfirmation(ctx context.Context, outcome string) error {
	return store.WithTx(ctx, s.db, func(tx *sql.Tx) error {
		return store.Append(ctx, tx, "system", ActionDeletionConfirmation, outcome, "")
	})
}

func subjectRef(ctx context.Context, tx *sql.Tx, userID identity.UserID) (string, error) {
	var ref string
	err := tx.QueryRowContext(ctx, `SELECT subject_ref FROM audit_subject_map WHERE user_id = ?`, int64(userID)).Scan(&ref)
	if err == nil {
		return ref, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return "", fmt.Errorf("look up audit subject: %w", err)
	}
	ref = rand.Text()
	if err := store.EnsureSubject(ctx, tx, ref, int64(userID)); err != nil {
		return "", err
	}
	return ref, nil
}

func (s *Service) now() time.Time {
	return s.clock.Now().UTC().Truncate(time.Second)
}

func formatTime(t time.Time) string {
	return t.UTC().Format(time.RFC3339Nano)
}
