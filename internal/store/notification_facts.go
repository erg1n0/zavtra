package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

// DecisionMappingError identifies a producer defect without retaining unsafe input.
type DecisionMappingError struct{ Field string }

func (e *DecisionMappingError) Error() string { return "invalid notification diagnostic " + e.Field }

func closed(field, value, values string) error {
	if value == "" || strings.ContainsAny(value, " \t\r\n") || !strings.Contains(" "+values+" ", " "+value+" ") {
		return &DecisionMappingError{Field: field}
	}
	return nil
}

type TriggerCode string
type TriggerBasis string

const (
	TriggerAnnouncementDispatch TriggerCode  = "announcement_dispatch"
	BasisDispatchNow            TriggerBasis = "dispatch_now"
)

func (v TriggerCode) Validate() error {
	return closed("trigger", string(v), "prewarning late_warning start change digest cancellation restoration tomorrow_publication tomorrow_revision quiet_prewindow quiet_postwindow resume_summary emergency_warning announcement_dispatch")
}
func (v TriggerBasis) Validate() error {
	return closed("trigger basis", string(v), "configured_lead yellow_plus_five interval_start interval_end publication_observed quiet_boundary batch_deadline resume_observed emergency_observed dispatch_now")
}

// PlannedFacts is captured by the producer, never reconstructed from mutable state.
// Zero optional times and empty optional strings persist as NULL.
type PlannedFacts struct {
	PlannedAt                             time.Time
	Source, Region, Operator, Queue, Date string
	Trigger                               TriggerCode
	Basis                                 TriggerBasis
	TriggerAt, EventStartAt, EventEndAt   time.Time
	RevisionID                            string
	PartIndex, PartCount                  int
	PredecessorIntentID                   string
}

func safeFact(v string, n int) bool {
	if len(v) > n {
		return false
	}
	for _, c := range v {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || strings.ContainsRune("._:-", c)) {
			return false
		}
	}
	return true
}
func (f PlannedFacts) Validate() error {
	if err := f.Trigger.Validate(); err != nil {
		return err
	}
	if err := f.Basis.Validate(); err != nil {
		return err
	}
	if f.PlannedAt.IsZero() || f.TriggerAt.IsZero() || f.PlannedAt.Year() < 1 || f.PlannedAt.Year() > 9999 || f.TriggerAt.Year() < 1 || f.TriggerAt.Year() > 9999 {
		return &DecisionMappingError{Field: "time"}
	}
	for _, v := range []string{f.Source, f.Region, f.Operator, f.Queue} {
		if !safeFact(v, 64) {
			return &DecisionMappingError{Field: "scope"}
		}
	}
	if !safeFact(f.RevisionID, 128) || !safeFact(f.PredecessorIntentID, 128) {
		return &DecisionMappingError{Field: "identity"}
	}
	if f.Date != "" {
		d, err := time.Parse("2006-01-02", f.Date)
		if err != nil || d.Format("2006-01-02") != f.Date {
			return &DecisionMappingError{Field: "date"}
		}
	}
	if f.PartIndex < 0 || f.PartCount < 0 || f.PartIndex > f.PartCount || (f.PartCount == 0) != (f.PartIndex == 0) || f.PartCount > 2147483647 {
		return &DecisionMappingError{Field: "multipart"}
	}
	if !f.EventStartAt.IsZero() && !f.EventEndAt.IsZero() && !f.EventEndAt.After(f.EventStartAt) {
		return &DecisionMappingError{Field: "event range"}
	}
	if f.Trigger == TriggerAnnouncementDispatch {
		if f.Source != "" || f.Region != "" || f.Operator != "" || f.Queue != "" || f.Date != "" || f.RevisionID != "" || !f.EventStartAt.IsZero() || !f.EventEndAt.IsZero() || f.Basis != BasisDispatchNow {
			return &DecisionMappingError{Field: "announcement scope"}
		}
	} else if f.Trigger != "emergency_warning" && (f.Source == "" || f.Region == "" || f.Operator == "" || f.Queue == "" || f.Date == "") {
		return &DecisionMappingError{Field: "schedule scope"}
	}
	return nil
}
func diagnosticTime(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t.UTC().Format(time.RFC3339Nano)
}
func diagnosticText(s string) any {
	if s == "" {
		return nil
	}
	return s
}
func diagnosticPart(n int) any {
	if n == 0 {
		return nil
	}
	return n
}

// InsertPlannedIntentTx inserts intent, delivery and planned facts together.
// Duplicate identities are no-ops, including legacy rows. Caller must roll back
// on any error and must not send or report success before committing.
func InsertPlannedIntentTx(ctx context.Context, tx *sql.Tx, dedupKey string, p FrozenIntent, f PlannedFacts) (bool, error) {
	if err := f.Validate(); err != nil {
		return false, err
	}
	if dedupKey == "" || p.IntentID == "" || p.DeliveryID == "" {
		return false, &DecisionMappingError{Field: "intent identity"}
	}
	var existing string
	err := tx.QueryRowContext(ctx, `SELECT id FROM intents WHERE dedup_key=?`, dedupKey).Scan(&existing)
	if err == nil {
		return true, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return false, fmt.Errorf("read planned identity: %w", Translate(err))
	}
	state := p.State
	if state == "" {
		state = "pending"
	}
	if state != "pending" && state != "held" || state == "held" && p.BlockingIntentID == "" || state == "pending" && p.BlockingIntentID != "" {
		return false, &DecisionMappingError{Field: "intent state"}
	}
	origin := p.ProvenanceOrigin
	if origin == "" {
		origin = "unknown"
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO intents(id,dedup_key,user_id,profile_id,kind,payload,payload_hash,not_before,expires_at,created_at,updated_at,source_id,source_epoch,semantic_subject,provenance_origin,diagnostic_version,planned_at,schedule_source,schedule_region,schedule_operator,schedule_queue,schedule_date,trigger_code,trigger_basis,trigger_at,event_start_at,event_end_at,revision_id,part_index,part_count,predecessor_intent_id) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,1,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`, p.IntentID, dedupKey, p.UserID, diagnosticText(p.ProfileID), p.Kind, p.Payload, p.PayloadHash, p.NotBefore, p.ExpiresAt, p.CreatedAt, p.CreatedAt, p.SourceID, p.SourceEpoch, diagnosticText(p.SemanticSubject), origin, diagnosticTime(f.PlannedAt), diagnosticText(f.Source), diagnosticText(f.Region), diagnosticText(f.Operator), diagnosticText(f.Queue), diagnosticText(f.Date), string(f.Trigger), string(f.Basis), diagnosticTime(f.TriggerAt), diagnosticTime(f.EventStartAt), diagnosticTime(f.EventEndAt), diagnosticText(f.RevisionID), diagnosticPart(f.PartIndex), diagnosticPart(f.PartCount), diagnosticText(f.PredecessorIntentID))
	if err != nil {
		return false, fmt.Errorf("insert planned intent: %w", Translate(err))
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO deliveries(id,intent_id,user_id,chat_id,state,created_at,updated_at) VALUES(?,?,?,?,'pending',?,?)`, p.DeliveryID, p.IntentID, p.UserID, p.ChatID, p.CreatedAt, p.CreatedAt)
	if err != nil {
		return false, fmt.Errorf("insert planned delivery: %w", Translate(err))
	}
	if state == "held" {
		if _, err := tx.ExecContext(ctx, `UPDATE intents SET state=?,blocking_intent_id=? WHERE id=?`, state, p.BlockingIntentID, p.IntentID); err != nil {
			return false, fmt.Errorf("set planned intent state: %w", Translate(err))
		}
	}
	return false, nil
}
