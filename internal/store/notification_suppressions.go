package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"
)

// SuppressionCapacityError means the decision was not recorded. No rows are
// evicted, and the producer must not treat a capacity fault as a recorded decision.
type SuppressionCapacityError struct{ Scope string }

func (e *SuppressionCapacityError) Error() string {
	return "notification suppression capacity reached: " + e.Scope
}

// Suppression contains a genuine quiet-summary candidate. Its owner and opportunity
// fields are private lifecycle linkage, not operational diagnostic projections.
// The producer must recheck opportunity, failing predicate, scope/epoch and absence
// of an equivalent intent in this same transaction before calling admission.
// This store seam checks structural validity, deletion/ownership and storage bounds.
type Suppression struct {
	UserID                                    int64
	ProfileID, Kind, BoundaryKind, TargetDate string
	TriggerSlot                               time.Time
	Source, Region, Operator, Queue           string
	SourceEpoch                               int64
	Reason                                    ReasonCode
	DecidedAt, ExpiresAt                      time.Time
}

func (f Suppression) Validate() error {
	if f.UserID <= 0 || f.ProfileID == "" {
		return &DecisionMappingError{Field: "suppression owner"}
	}
	if !((f.Kind == "quiet_prewindow" && f.BoundaryKind == "pre") || (f.Kind == "quiet_postwindow" && f.BoundaryKind == "end")) {
		return &DecisionMappingError{Field: "suppression kind"}
	}
	if err := closed("suppression reason", string(f.Reason), "quiet_hours manual_pause notifications_disabled all_profiles_silenced emergency_active snapshot_absent snapshot_stale snapshot_unpublished snapshot_unknown wrong_target_date scope_changed scope_mismatch source_epoch_changed source_unusable applicability_unknown profile_missing profile_changed recipient_blocked deletion_requested boundary_expired_during_pacing boundary_timing_invalid boundary_revision_missing boundary_revision_changed boundary_source_unhealthy boundary_stale boundary_ineligible summary_not_relevant urgent_only"); err != nil {
		return err
	}
	for _, s := range []string{f.Source, f.Region, f.Operator, f.Queue} {
		if s == "" || !safeFact(s, 64) {
			return &DecisionMappingError{Field: "suppression scope"}
		}
	}
	if f.SourceEpoch < 1 {
		return &DecisionMappingError{Field: "suppression epoch"}
	}
	for _, t := range []time.Time{f.DecidedAt, f.ExpiresAt, f.TriggerSlot} {
		if t.IsZero() || t.Year() < 1 || t.Year() > 9999 {
			return &DecisionMappingError{Field: "suppression time"}
		}
	}
	if !f.ExpiresAt.After(f.DecidedAt) {
		return &DecisionMappingError{Field: "suppression expiry"}
	}
	if journalKyivErr != nil {
		return fmt.Errorf("load suppression timezone: %w", journalKyivErr)
	}
	day, err := time.ParseInLocation(time.DateOnly, f.TargetDate, journalKyiv)
	now := f.DecidedAt.In(journalKyiv)
	today := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, journalKyiv)
	if err != nil || day.Format(time.DateOnly) != f.TargetDate || day.Before(today.AddDate(0, 0, -1)) || day.After(today.AddDate(0, 0, 1)) {
		return &DecisionMappingError{Field: "suppression date"}
	}
	return nil
}

// AdmitSuppressionTx returns the stable opaque ID and whether a new row was
// inserted. False with an empty ID means ownership/deletion admission was lost;
// false with an ID means duplicate. Neither is a new decision. Callers must
// propagate errors and emit operational records only after a successful commit.
func AdmitSuppressionTx(ctx context.Context, tx *sql.Tx, f Suppression) (string, bool, error) {
	if err := f.Validate(); err != nil {
		return "", false, err
	}
	var eligible int
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM profiles p JOIN users u ON u.id=p.user_id WHERE p.id=? AND p.user_id=? AND p.deletion_requested=0 AND u.deletion_requested=0)`, f.ProfileID, f.UserID).Scan(&eligible); err != nil {
		return "", false, fmt.Errorf("check suppression admission: %w", Translate(err))
	}
	if eligible == 0 {
		return "", false, nil
	}
	slot := f.TriggerSlot.UTC().Truncate(time.Minute).Format(time.RFC3339)
	var id string
	err := tx.QueryRowContext(ctx, `SELECT id FROM notification_suppressions WHERE profile_id=? AND kind=? AND boundary_kind=? AND target_date=? AND trigger_slot=?`, f.ProfileID, f.Kind, f.BoundaryKind, f.TargetDate, slot).Scan(&id)
	if err == nil {
		return id, false, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return "", false, fmt.Errorf("read suppression identity: %w", Translate(err))
	}
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", false, fmt.Errorf("create suppression correlation: %w", err)
	}
	id = hex.EncodeToString(b[:])
	// Fixed precision preserves lexical ordering across whole/fractional seconds.
	const stamp = "2006-01-02T15:04:05.000000000Z"
	_, err = tx.ExecContext(ctx, `INSERT INTO notification_suppressions(id,user_id,profile_id,kind,boundary_kind,target_date,trigger_slot,source_id,region_id,operator_id,queue_key,source_epoch,reason_code,decided_at,expires_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`, id, f.UserID, f.ProfileID, f.Kind, f.BoundaryKind, f.TargetDate, slot, f.Source, f.Region, f.Operator, f.Queue, f.SourceEpoch, string(f.Reason), f.DecidedAt.UTC().Format(stamp), f.ExpiresAt.UTC().Format(stamp))
	if err != nil {
		for _, scope := range []string{"profile_day", "profile", "global"} {
			if strings.Contains(err.Error(), "suppression_capacity_"+scope) {
				return "", false, &SuppressionCapacityError{Scope: scope}
			}
		}
		return "", false, fmt.Errorf("insert suppression: %w", Translate(err))
	}
	return id, true, nil
}
