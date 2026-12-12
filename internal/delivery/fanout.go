package delivery

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/identity"
	"energy-mk/internal/store"
)

// Fanout owns announcement recipient ledgers. It creates one ledger row and
// one outbox intent per recipient, so a restart resumes without resending and
// a cancelled announcement stops unsent intents.
type Fanout struct {
	db         *sql.DB
	clock      clock.Clock
	recipients RecipientState
	log        *slog.Logger
}

// FanoutOptions configures a Fanout.
type FanoutOptions struct {
	Clock      clock.Clock
	Recipients RecipientState
	Logger     *slog.Logger
}

// NewFanout returns a fan-out service.
func NewFanout(db *sql.DB, opts FanoutOptions) (*Fanout, error) {
	if db == nil {
		return nil, fmt.Errorf("delivery: nil database")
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
	return &Fanout{db: db, clock: now, recipients: opts.Recipients, log: logger}, nil
}

// FanoutRequest is one announcement dispatch. Recipients are resolved by the
// announcement slice; this service never selects an audience itself.
type FanoutRequest struct {
	AnnouncementID string
	Recipients     []identity.UserID
	Kind           string
	Text           string
	PayloadHash    string
	NotBefore      time.Time
	ExpiresAt      time.Time
	Emergency      bool
	Quiet          QuietAction
	ChunkSize      int
}

// FanoutReport summarises one idempotent dispatch pass.
type FanoutReport struct {
	Created  int
	Skipped  int
	Existing int
}

// Dispatch creates missing ledger rows and intents in chunks. Calling it again
// after a restart resumes fan-out: recipients with an existing ledger row are
// never enqueued twice.
func (f *Fanout) Dispatch(ctx context.Context, request FanoutRequest) (FanoutReport, error) {
	var report FanoutReport
	if strings.TrimSpace(request.AnnouncementID) == "" {
		return report, fmt.Errorf("delivery: empty announcement id")
	}
	if strings.TrimSpace(request.Text) == "" {
		return report, fmt.Errorf("delivery: empty announcement text")
	}
	if request.ExpiresAt.IsZero() {
		return report, fmt.Errorf("delivery: missing announcement expiry")
	}
	if request.NotBefore.IsZero() {
		request.NotBefore = f.now()
	}
	if request.Quiet == "" {
		request.Quiet = QuietSuppress
	}
	if !request.Quiet.Valid() {
		return report, fmt.Errorf("delivery: unknown quiet action %q", request.Quiet)
	}
	if len(request.Recipients) == 0 {
		return report, nil
	}
	chunkSize := request.ChunkSize
	if chunkSize <= 0 {
		chunkSize = 200
	}

	type prepared struct {
		user   identity.UserID
		chat   identity.ChatID
		reason store.ReasonCode
	}
	for start := 0; start < len(request.Recipients); start += chunkSize {
		end := start + chunkSize
		if end > len(request.Recipients) {
			end = len(request.Recipients)
		}
		chunk := request.Recipients[start:end]

		// Recipient state is read outside the write transaction because the
		// provider shares the single database connection.
		preparedChunk := make([]prepared, 0, len(chunk))
		for _, user := range chunk {
			state, err := f.recipients.Recipient(ctx, user, "")
			if err != nil {
				return report, fmt.Errorf("read fan-out recipient %d: %w", user, err)
			}
			entry := prepared{user: user, chat: state.ChatID}
			switch {
			case state.DeletionRequested:
				entry.reason = "deletion_requested"
			case state.Blocked:
				entry.reason = "recipient_blocked"
			case !state.Found || !state.ChatID.Valid():
				entry.reason = "announcement_recipient_ineligible"
			}
			preparedChunk = append(preparedChunk, entry)
		}

		now := f.now()
		if !request.ExpiresAt.After(now) {
			for i := range preparedChunk {
				if preparedChunk[i].reason == "" {
					preparedChunk[i].reason = "expired"
				}
			}
		}
		var chunkReport FanoutReport
		var committed []store.TerminalChange
		err := store.WithTx(ctx, f.db, func(tx *sql.Tx) error {
			for index := range preparedChunk {
				entry := &preparedChunk[index]
				initial := "pending"
				inserted, err := tx.ExecContext(ctx, `
INSERT INTO announcement_recipients(announcement_id,user_id,intent_id,state,updated_at)
VALUES (?,?,?,?,?)
ON CONFLICT(announcement_id,user_id) DO NOTHING`,
					request.AnnouncementID, int64(entry.user), nil, initial, formatTime(now))
				if err != nil {
					return fmt.Errorf("insert announcement recipient: %w", store.Translate(err))
				}
				affected, err := inserted.RowsAffected()
				if err != nil {
					return fmt.Errorf("count announcement recipients: %w", err)
				}
				if affected == 0 {
					chunkReport.Existing++
					continue
				}

				key := announcementKey(request.AnnouncementID, entry.user)
				intentID, err := newID()
				if err != nil {
					return err
				}
				payload, err := intentPayload{
					Text:           request.Text,
					Quiet:          request.Quiet,
					Emergency:      request.Emergency,
					AnnouncementID: request.AnnouncementID,
				}.encode()
				if err != nil {
					return err
				}
				deliveryID, err := newID()
				if err != nil {
					return err
				}
				duplicate, err := store.InsertPlannedIntentTx(ctx, tx, key, store.FrozenIntent{
					IntentID: intentID, DeliveryID: deliveryID, UserID: int64(entry.user), ChatID: int64(entry.chat),
					Kind: request.Kind, Payload: payload, PayloadHash: request.PayloadHash,
					NotBefore: formatTime(request.NotBefore), ExpiresAt: formatTime(request.ExpiresAt), CreatedAt: formatTime(now),
				}, store.PlannedFacts{
					PlannedAt: now, Trigger: store.TriggerAnnouncementDispatch, Basis: store.BasisDispatchNow, TriggerAt: now,
				})
				if err != nil {
					return fmt.Errorf("insert fan-out intent: %w", err)
				}
				if duplicate {
					if err := tx.QueryRowContext(ctx, `SELECT id FROM intents WHERE dedup_key=?`, key).Scan(&intentID); err != nil {
						return fmt.Errorf("read existing fan-out intent: %w", store.Translate(err))
					}
					if _, err := tx.ExecContext(ctx, `UPDATE announcement_recipients SET intent_id=? WHERE announcement_id=? AND user_id=?`,
						intentID, request.AnnouncementID, int64(entry.user)); err != nil {
						return fmt.Errorf("link existing fan-out intent: %w", store.Translate(err))
					}
					chunkReport.Existing++
					continue
				}
				if _, err := tx.ExecContext(ctx, `UPDATE announcement_recipients SET intent_id=? WHERE announcement_id=? AND user_id=?`,
					intentID, request.AnnouncementID, int64(entry.user)); err != nil {
					return fmt.Errorf("link fan-out intent: %w", store.Translate(err))
				}
				if entry.reason != "" {
					changed, err := store.SettleNotificationsTx(ctx, tx, []store.TerminalTransition{{
						DeliveryID: deliveryID, FromState: "pending", State: "skipped",
						Reason: entry.reason, Retry: "not_retryable_before_send", At: now,
					}}, nil)
					if err != nil {
						return fmt.Errorf("settle ineligible fan-out recipient: %w", err)
					}
					if len(changed) != 1 {
						return fmt.Errorf("settle ineligible fan-out recipient: delivery not pending")
					}
					chunkReport.Skipped++
					committed = append(committed, changed...)
					continue
				}
				chunkReport.Created++
			}
			return nil
		})
		if err != nil {
			return report, err
		}
		emitCommittedDecisions(ctx, f.log, f.db, committed, decisionRecord{kind: request.Kind})
		report.Created += chunkReport.Created
		report.Skipped += chunkReport.Skipped
		report.Existing += chunkReport.Existing
	}
	return report, nil
}

// FanoutProgress is the administrator-visible progress view.
type FanoutProgress struct {
	Total     int
	Pending   int
	Delivered int
	Uncertain int
	Failed    int
	Skipped   int
	Blocked   int
	Cancelled int
}

// Remaining reports recipients that have not reached a terminal outcome.
func (p FanoutProgress) Remaining() int { return p.Pending }

// Progress returns terminal and remaining counts for one announcement.
func (f *Fanout) Progress(ctx context.Context, announcementID string) (FanoutProgress, error) {
	rows, err := f.db.QueryContext(ctx, `
SELECT state, COUNT(*) FROM announcement_recipients WHERE announcement_id=? GROUP BY state`, announcementID)
	if err != nil {
		return FanoutProgress{}, fmt.Errorf("count fan-out recipients: %w", store.Translate(err))
	}
	defer rows.Close()
	var progress FanoutProgress
	for rows.Next() {
		var state string
		var count int
		if err := rows.Scan(&state, &count); err != nil {
			return FanoutProgress{}, fmt.Errorf("scan fan-out count: %w", err)
		}
		progress.Total += count
		switch state {
		case "pending", "in_flight":
			progress.Pending += count
		case "sent":
			progress.Delivered += count
		case "uncertain":
			progress.Uncertain += count
		case "failed":
			progress.Failed += count
		case "skipped":
			progress.Skipped += count
		case "blocked":
			progress.Blocked += count
		case "cancelled":
			progress.Cancelled += count
		}
	}
	if err := rows.Err(); err != nil {
		return FanoutProgress{}, fmt.Errorf("iterate fan-out counts: %w", err)
	}
	return progress, nil
}

// Cancel stops every unsent intent of an announcement. In-flight sends are
// left to finish; delivered and uncertain recipients keep their records.
func (f *Fanout) Cancel(ctx context.Context, announcementID string) (int, error) {
	rows, err := f.db.QueryContext(ctx, `
SELECT d.id FROM announcement_recipients a JOIN deliveries d ON d.intent_id=a.intent_id
WHERE a.announcement_id=? AND a.state='pending' AND d.state='pending'`, announcementID)
	if err != nil {
		return 0, fmt.Errorf("find pending fan-out intents: %w", store.Translate(err))
	}
	var deliveryIDs []string
	for rows.Next() {
		var deliveryID string
		if err := rows.Scan(&deliveryID); err != nil {
			rows.Close()
			return 0, fmt.Errorf("scan pending fan-out delivery: %w", err)
		}
		deliveryIDs = append(deliveryIDs, deliveryID)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, fmt.Errorf("iterate pending fan-out intents: %w", err)
	}
	rows.Close()

	now := f.now()
	cancelled := 0
	for start := 0; start < len(deliveryIDs); start += 100 {
		end := min(start+100, len(deliveryIDs))
		transitions := make([]store.TerminalTransition, 0, end-start)
		for _, id := range deliveryIDs[start:end] {
			transitions = append(transitions, store.TerminalTransition{
				DeliveryID: id, FromState: "pending", State: "cancelled",
				Reason: "announcement_cancelled", Retry: "not_retryable_before_send", At: now,
			})
		}
		changed, err := store.SettleNotifications(ctx, f.db, transitions, nil)
		if err != nil {
			return cancelled, fmt.Errorf("cancel fan-out deliveries: %w", err)
		}
		cancelled += len(changed)
		emitCommittedDecisions(ctx, f.log, f.db, changed, decisionRecord{kind: "announcement"})
	}
	return cancelled, nil
}

func (f *Fanout) now() time.Time {
	return f.clock.Now().UTC().Truncate(time.Second)
}

func announcementKey(announcementID string, user identity.UserID) string {
	return fmt.Sprintf("announcement:%s:%d", announcementID, user)
}
