package profile

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"energy-mk/internal/identity"
	"energy-mk/internal/logging"
	"energy-mk/internal/store"
)

// Policy history kinds. A row records one effective quiet-hours state. Every
// quiet-hours mutation closes the open row and opens the new one in the same
// transaction as the profile update, so a fixed deadline verdict never depends
// on the settings that happen to be stored later. Recorded member-level pause
// rows are historical data only: silence is per profile and never writes here.
const (
	policyKindQuiet = "quiet"
)

// quietPolicyPayload mirrors the migration seed: minute boundaries after local
// midnight, both null when quiet hours are cleared.
type quietPolicyPayload struct {
	StartMinute *int `json:"start_minute"`
	EndMinute   *int `json:"end_minute"`
}

func marshalPolicyPayload(payload any) (string, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("encode policy history payload: %w", err)
	}
	return string(raw), nil
}

// quietPolicyJSON captures window, or the cleared state when window is nil.
func quietPolicyJSON(window *QuietHours) (string, error) {
	payload := quietPolicyPayload{}
	if window != nil {
		start, end := window.StartMinute, window.EndMinute
		payload.StartMinute = &start
		payload.EndMinute = &end
	}
	return marshalPolicyPayload(payload)
}

// transactPolicy runs fn in the service's current write transaction, or in a
// new one when the service is not already bound. WithTx rebinds the intent
// invalidator too, so an invalidating change commits or rolls back as one unit.
func (s *Service) transactPolicy(ctx context.Context, fn func(*Service) error) error {
	if _, bound := s.db.(txDB); bound {
		return fn(s)
	}
	// No deferred observation: callback panic has no evidenced cleanup here.
	obs := logging.ObserveTransaction(ctx, nil, "profile_policy", "begin", store.StorageClass)
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		obs.Finish(ctx, &err)
		return fmt.Errorf("begin profile policy transaction: %w", translate(err))
	}
	bound := s.WithTx(tx)
	obs.Stage = "callback"
	if err := fn(bound); err != nil {
		obs.RecordRollback(tx.Rollback())
		obs.Finish(ctx, &err)
		return err
	}
	obs.Stage = "commit"
	if err := tx.Commit(); err != nil {
		obs.Finish(ctx, &err)
		return fmt.Errorf("commit profile policy transaction: %w", translate(err))
	}
	obs.Outcome = "committed"
	obs.Finish(ctx, &err)
	bound.EmitCommitted(ctx)
	return nil
}

// closePolicyRow ends the open history row of one kind. A row is open while
// effective_to is null.
func (s *Service) closePolicyRow(ctx context.Context, userID identity.UserID, kind string, now time.Time) error {
	if _, err := s.db.ExecContext(ctx, `
UPDATE profile_policy_history SET effective_to = ?
WHERE user_id = ? AND kind = ? AND effective_to IS NULL`,
		formatTime(now), int64(userID), kind); err != nil {
		return fmt.Errorf("close %s policy history for user %d: %w", kind, userID, translate(err))
	}
	return nil
}

// openPolicyRow records the new effective policy.
func (s *Service) openPolicyRow(ctx context.Context, userID identity.UserID, kind, payload string, now time.Time) error {
	stamp := formatTime(now)
	if _, err := s.db.ExecContext(ctx, `
INSERT INTO profile_policy_history(user_id, kind, effective_from, effective_to, payload, captured_at)
VALUES (?, ?, ?, NULL, ?, ?)`,
		int64(userID), kind, stamp, payload, stamp); err != nil {
		return fmt.Errorf("open %s policy history for user %d: %w", kind, userID, translate(err))
	}
	return nil
}

// seedPolicyHistory opens the default quiet row for a newly created profile in
// the same transaction as the profile insert. A later deadline for this user
// then has durable quiet evidence instead of being suppressed by default; the
// pause-policy boundary supplies pause coverage after migration.
func (s *Service) seedPolicyHistory(ctx context.Context, userID identity.UserID, now time.Time) error {
	quiet, err := quietPolicyJSON(nil)
	if err != nil {
		return err
	}
	if err := s.closePolicyRow(ctx, userID, policyKindQuiet, now); err != nil {
		return err
	}
	return s.openPolicyRow(ctx, userID, policyKindQuiet, quiet, now)
}
