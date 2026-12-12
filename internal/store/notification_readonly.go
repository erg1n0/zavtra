package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"time"
)

// NotificationDeliveryCorrelation is shared by operator query and logging
// boundaries; the underlying delivery identity never leaves those boundaries.
func NotificationDeliveryCorrelation(id string) string {
	sum := sha256.Sum256([]byte("energy-mk/notification-delivery/v1\x00" + id))
	return hex.EncodeToString(sum[:16])
}

// NotificationFilter requires a half-open UTC time range. Scope, when supplied,
// is matched against immutable facts, never current profile settings.
type NotificationFilter struct {
	From, Until                     time.Time
	Source, Region, Operator, Queue string
	Limit                           int
}

// NotificationCursor is an opaque in-process continuation. Private database
// identities are intentionally not serializable or exposed to callers.
type NotificationCursor struct{ at, id, filter, kind string }

func (*NotificationCursor) String() string   { return "notification-continuation" }
func (*NotificationCursor) GoString() string { return "notification-continuation" }

type NotificationLifecycleRow struct {
	Correlation                                                                string
	DiagnosticVersion                                                          int
	ExplanationAvailable                                                       bool
	Outcome, RawState, IntentState                                             string
	PlannedAt, Source, Region, Operator, Queue, ScheduleDate                   sql.NullString
	TriggerCode, TriggerBasis, TriggerAt, EventStartAt, EventEndAt, RevisionID sql.NullString
	PartIndex, PartCount                                                       sql.NullInt64
	NotBefore                                                                  string
	SentAt, TerminalAt, ReasonCode, Description, RetryDisposition              sql.NullString
	DescriptionVersion, TerminalAttempt                                        sql.NullInt64
}
type NotificationLifecyclePage struct {
	Rows []NotificationLifecycleRow
	Next *NotificationCursor
}

func (f NotificationFilter) validate() error {
	if f.From.IsZero() || f.Until.IsZero() || !f.From.Before(f.Until) || f.Limit < 1 || f.Limit > 100 {
		return errors.New("notification query requires time range and limit 1..100")
	}
	return nil
}
func (f NotificationFilter) key() string {
	return fmt.Sprintf("%s/%s/%q/%q/%q/%q", f.From.UTC().Format(time.RFC3339Nano), f.Until.UTC().Format(time.RFC3339Nano), f.Source, f.Region, f.Operator, f.Queue)
}
func (f NotificationFilter) where(alias string, columns [4]string, clock string, c *NotificationCursor, kind string) (string, []any, error) {
	if err := f.validate(); err != nil {
		return "", nil, err
	}
	if c != nil && (c.filter != f.key() || c.kind != kind) {
		return "", nil, errors.New("notification cursor does not match query")
	}
	q := clock + ">=? AND " + clock + "<?"
	args := []any{f.From.UTC().Format(time.RFC3339Nano), f.Until.UTC().Format(time.RFC3339Nano)}
	for n, v := range []string{f.Source, f.Region, f.Operator, f.Queue} {
		if v != "" {
			q += " AND " + alias + "." + columns[n] + "=?"
			args = append(args, v)
		}
	}
	if c != nil {
		q += " AND (" + clock + ">? OR (" + clock + "=? AND " + alias + ".id>?))"
		args = append(args, c.at, c.at, c.id)
	}
	return q, args, nil
}

// NotificationLifecyclePage reads one row per intent; attempts are deliberately
// absent from this join. Legacy created_at is used only as a pagination key,
// never presented as an invented planned timestamp.
func (r *ReadOnlyDB) NotificationLifecyclePage(ctx context.Context, f NotificationFilter, c *NotificationCursor) (page NotificationLifecyclePage, err error) {
	const clock = "COALESCE(i.planned_at,i.created_at)"
	where, args, err := f.where("i", [4]string{"schedule_source", "schedule_region", "schedule_operator", "schedule_queue"}, clock, c, "lifecycle")
	if err != nil {
		return page, err
	}
	if err = r.Check(ctx); err != nil {
		return page, err
	}
	defer func() { err = errors.Join(err, r.Check(ctx)) }()
	args = append(args, f.Limit)
	rows, err := r.Conn.QueryContext(ctx, `SELECT i.id,`+clock+`,d.id,i.diagnostic_version,i.state,d.state,
 i.planned_at,i.schedule_source,i.schedule_region,i.schedule_operator,i.schedule_queue,i.schedule_date,
 i.trigger_code,i.trigger_basis,i.trigger_at,i.event_start_at,i.event_end_at,i.revision_id,i.part_index,i.part_count,
 i.not_before,d.sent_at,d.terminal_at,d.terminal_reason_code,d.terminal_description_version,c.description,d.retry_disposition,d.terminal_attempt
 FROM intents i LEFT JOIN deliveries d ON d.intent_id=i.id
 LEFT JOIN notification_reason_catalogue c ON c.code=d.terminal_reason_code AND c.description_version=d.terminal_description_version
 WHERE `+where+` ORDER BY `+clock+`,i.id LIMIT ?`, args...)
	if err != nil {
		return page, fmt.Errorf("query notification lifecycle: %w", err)
	}
	defer func() { err = errors.Join(err, rows.Close()) }()
	for rows.Next() {
		var row NotificationLifecycleRow
		var id, at string
		var delivery, state sql.NullString
		if err = rows.Scan(&id, &at, &delivery, &row.DiagnosticVersion, &row.IntentState, &state, &row.PlannedAt, &row.Source, &row.Region, &row.Operator, &row.Queue, &row.ScheduleDate, &row.TriggerCode, &row.TriggerBasis, &row.TriggerAt, &row.EventStartAt, &row.EventEndAt, &row.RevisionID, &row.PartIndex, &row.PartCount, &row.NotBefore, &row.SentAt, &row.TerminalAt, &row.ReasonCode, &row.DescriptionVersion, &row.Description, &row.RetryDisposition, &row.TerminalAttempt); err != nil {
			return page, fmt.Errorf("scan notification lifecycle: %w", err)
		}
		row.RawState = state.String
		if !state.Valid {
			row.RawState = row.IntentState
		}
		row.Outcome = row.RawState
		switch row.RawState {
		case "pending", "held", "processing", "sending", "in_flight":
			row.Outcome = "planned"
		case "expired":
			row.Outcome = "skipped"
		case "blocked":
			row.Outcome = "failed"
		}
		// Only the durable delivery row can establish sent.
		if row.Outcome == "sent" && (!state.Valid || state.String != "sent") {
			row.Outcome = "planned"
		}
		row.ExplanationAvailable = row.DiagnosticVersion == 1 && (row.Outcome == "planned" || row.Outcome == "sent" || row.Description.Valid)
		if delivery.Valid {
			row.Correlation = NotificationDeliveryCorrelation(delivery.String)
		}
		page.Rows = append(page.Rows, row)
		page.Next = &NotificationCursor{at: at, id: id, filter: f.key(), kind: "lifecycle"}
	}
	return page, rows.Err()
}

// NotificationSuppressionRow intentionally excludes ownership, source epoch,
// candidate slot and other private uniqueness/linkage fields.
type NotificationSuppressionRow struct {
	Correlation, Kind, BoundaryKind, TargetDate string
	Source, Region, Operator, Queue             string
	ReasonCode, Description, DecidedAt          string
	DescriptionVersion, DiagnosticVersion       int
}
type NotificationSuppressionPage struct {
	Rows []NotificationSuppressionRow
	Next *NotificationCursor
}

func (r *ReadOnlyDB) NotificationSuppressionPage(ctx context.Context, f NotificationFilter, c *NotificationCursor) (page NotificationSuppressionPage, err error) {
	where, args, err := f.where("s", [4]string{"source_id", "region_id", "operator_id", "queue_key"}, "s.decided_at", c, "suppression")
	if err != nil {
		return page, err
	}
	if err = r.Check(ctx); err != nil {
		return page, err
	}
	defer func() { err = errors.Join(err, r.Check(ctx)) }()
	args = append(args, f.Limit)
	rows, err := r.Conn.QueryContext(ctx, `SELECT s.id,s.kind,s.boundary_kind,s.target_date,s.source_id,s.region_id,s.operator_id,s.queue_key,s.reason_code,c.description,s.decided_at,s.description_version,s.diagnostic_version FROM notification_suppressions s JOIN notification_reason_catalogue c ON c.code=s.reason_code AND c.description_version=s.description_version WHERE `+where+` ORDER BY s.decided_at,s.id LIMIT ?`, args...)
	if err != nil {
		return page, fmt.Errorf("query notification suppressions: %w", err)
	}
	defer func() { err = errors.Join(err, rows.Close()) }()
	for rows.Next() {
		var row NotificationSuppressionRow
		if err = rows.Scan(&row.Correlation, &row.Kind, &row.BoundaryKind, &row.TargetDate, &row.Source, &row.Region, &row.Operator, &row.Queue, &row.ReasonCode, &row.Description, &row.DecidedAt, &row.DescriptionVersion, &row.DiagnosticVersion); err != nil {
			return page, fmt.Errorf("scan notification suppression: %w", err)
		}
		page.Rows = append(page.Rows, row)
		page.Next = &NotificationCursor{at: row.DecidedAt, id: row.Correlation, filter: f.key(), kind: "suppression"}
	}
	return page, rows.Err()
}

// NotificationAttemptRow omits raw error_class and arbitrary legacy outcome
// strings. Only versioned, closed diagnostic facts are exposed.
type NotificationAttemptRow struct {
	Correlation, StartedAt                       string
	FinishedAt                                   sql.NullString
	Attempt, DiagnosticVersion                   int
	ExplanationAvailable                         bool
	Stage, Class, Transmission, RetryDisposition sql.NullString
	HTTPStatus, APIStatus, RetryAfterSeconds     sql.NullInt64
}
type NotificationAttemptPage struct {
	Rows []NotificationAttemptRow
	Next *NotificationCursor
}

// NotificationAttemptPage has an independent bounded keyset. It does not expand
// lifecycle rows, even when a delivery has a long attempt history.
func (r *ReadOnlyDB) NotificationAttemptPage(ctx context.Context, f NotificationFilter, c *NotificationCursor) (page NotificationAttemptPage, err error) {
	if err = f.validate(); err != nil {
		return page, err
	}
	// Scope belongs to immutable intent facts, not attempt rows.
	where := "a.started_at>=? AND a.started_at<?"
	args := []any{f.From.UTC().Format(time.RFC3339Nano), f.Until.UTC().Format(time.RFC3339Nano)}
	for n, v := range []string{f.Source, f.Region, f.Operator, f.Queue} {
		if v != "" {
			where += " AND i." + []string{"schedule_source", "schedule_region", "schedule_operator", "schedule_queue"}[n] + "=?"
			args = append(args, v)
		}
	}
	if c != nil {
		if c.filter != f.key() || c.kind != "attempt" {
			return page, errors.New("notification cursor does not match query")
		}
		where += " AND (a.started_at>? OR (a.started_at=? AND a.id>?))"
		args = append(args, c.at, c.at, c.id)
	}
	if err = r.Check(ctx); err != nil {
		return page, err
	}
	defer func() { err = errors.Join(err, r.Check(ctx)) }()
	args = append(args, f.Limit)
	rows, err := r.Conn.QueryContext(ctx, `SELECT a.id,d.id,a.started_at,a.finished_at,a.attempt,a.diagnostic_version,
 CASE WHEN a.diagnostic_version=1 THEN a.transport_stage END,
 CASE WHEN a.diagnostic_version=1 THEN a.transport_class END,
 CASE WHEN a.diagnostic_version=1 THEN a.transmission_knowledge END,
 CASE WHEN a.diagnostic_version=1 THEN a.retry_disposition END,
 CASE WHEN a.diagnostic_version=1 THEN a.http_status END,
 CASE WHEN a.diagnostic_version=1 THEN a.api_status END,a.retry_after_seconds
 FROM delivery_attempts a JOIN deliveries d ON d.id=a.delivery_id JOIN intents i ON i.id=d.intent_id WHERE `+where+` ORDER BY a.started_at,a.id LIMIT ?`, args...)
	if err != nil {
		return page, fmt.Errorf("query notification attempts: %w", err)
	}
	defer func() { err = errors.Join(err, rows.Close()) }()
	for rows.Next() {
		var row NotificationAttemptRow
		var id, delivery string
		if err = rows.Scan(&id, &delivery, &row.StartedAt, &row.FinishedAt, &row.Attempt, &row.DiagnosticVersion, &row.Stage, &row.Class, &row.Transmission, &row.RetryDisposition, &row.HTTPStatus, &row.APIStatus, &row.RetryAfterSeconds); err != nil {
			return page, fmt.Errorf("scan notification attempt: %w", err)
		}
		row.Correlation = NotificationDeliveryCorrelation(delivery)
		row.ExplanationAvailable = row.DiagnosticVersion == 1
		page.Rows = append(page.Rows, row)
		page.Next = &NotificationCursor{at: row.StartedAt, id: id, filter: f.key(), kind: "attempt"}
	}
	return page, rows.Err()
}
