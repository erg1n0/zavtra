package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// SvitloSourceAttempt describes one metadata-only regional request attempt.
type SvitloSourceAttempt struct {
	ID              string
	GroupID         string
	GrantGeneration int64
	RegionID        string
	EndpointID      string
	PolicyRevision  int64
	Ordinal         int
	StartedAt       time.Time
	Coordinator     bool
}

// SvitloSourceAttemptCompletion carries bounded endpoint metadata only.
type SvitloSourceAttemptCompletion struct {
	TransportClass   string
	HTTPSucceeded    bool
	HTTPStatus       int
	ElapsedMS        int64
	ReceivedBytes    int64
	ConnectionReused *bool
}

func svitloAttemptRegionEndpoint(region, endpoint string) bool {
	return (region == "mykolaiv" && endpoint == "mykolaiv") ||
		(region == "dnipro" && (endpoint == "dnipro" || endpoint == "dnipro-cek")) ||
		(region == "odesa" && endpoint == "odesa")
}

func svitloResultRegionOperatorEndpoint(region, operator, endpoint string) bool {
	return (region == "mykolaiv" && operator == "mykolaivoblenergo" && endpoint == "mykolaiv") ||
		(region == "dnipro" && operator == "dnem" && endpoint == "dnipro") ||
		(region == "dnipro" && operator == "tsek" && endpoint == "dnipro-cek") ||
		(region == "odesa" && operator == "dtek-odesa" && endpoint == "odesa")
}

func svitloRetentionDaysTx(ctx context.Context, tx *sql.Tx, generation int64, at time.Time) (days int, grantID string, err error) {
	var active int
	err = tx.QueryRowContext(ctx, `SELECT g.grant_id,g.metadata_retention_days,
 CASE WHEN h.id=1 AND h.generation=g.generation AND g.state='active'
      AND julianday(g.not_before)<=julianday(?) AND julianday(g.expires_at)>julianday(?) THEN 1 ELSE 0 END
 FROM svitlo_authorization_generations g LEFT JOIN svitlo_authorization_head h ON h.id=1
 WHERE g.generation=?`, svitloTimeText(at), svitloTimeText(at), generation).Scan(&grantID, &days, &active)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, "", ErrSvitloFence
	}
	if err != nil {
		return 0, "", fmt.Errorf("read svitlo history grant: %w", Translate(err))
	}
	if active != 1 {
		days = 30
	}
	if days < 1 || days > 30 {
		return 0, "", ErrSvitloFence
	}
	return days, grantID, nil
}

// ReserveSvitloSourceAttempt records metadata-only pending Svitlo attempt. It
// never creates or references raw bodies and shares the existing history caps.
func ReserveSvitloSourceAttempt(ctx context.Context, db *sql.DB, a SvitloSourceAttempt) error {
	if !svitloTextBound(a.ID, 128) || !svitloTextBound(a.GroupID, 128) || a.GrantGeneration <= 0 || a.PolicyRevision <= 0 ||
		!svitloAttemptRegionEndpoint(a.RegionID, a.EndpointID) || a.Ordinal < 1 || a.Ordinal > 64 || a.StartedAt.IsZero() {
		return ErrSvitloHistory
	}
	start := a.StartedAt.UTC().UnixMilli()
	if start < 0 || start > 253402300799999 {
		return ErrSvitloHistory
	}
	return WithTx(ctx, db, func(tx *sql.Tx) error {
		days, grantID, err := svitloRetentionDaysTx(ctx, tx, a.GrantGeneration, a.StartedAt)
		if err != nil {
			return err
		}
		var scoped int
		err = tx.QueryRowContext(ctx, `SELECT 1 FROM svitlo_route_scopes WHERE generation=? AND region_id=? LIMIT 1`, a.GrantGeneration, a.RegionID).Scan(&scoped)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrSvitloScope
		}
		if err != nil {
			return fmt.Errorf("read svitlo history scope: %w", Translate(err))
		}
		coord := 0
		if a.Coordinator {
			coord = 1
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO svitlo_source_attempts(attempt_id,fetch_group_id,grant_generation,grant_id,region_id,endpoint_id,policy_revision,ordinal,started_at,expires_at,protected_until,coordinator)
VALUES(?,?,?,?,?,?,?,?,?,?,?,?)`,
			a.ID, a.GroupID, a.GrantGeneration, grantID, a.RegionID, a.EndpointID, a.PolicyRevision, a.Ordinal,
			start, start+int64(days)*86400000, start+300000, coord)
		if err != nil {
			return fmt.Errorf("reserve svitlo source attempt: %w", Translate(err))
		}
		return nil
	})
}

// CompleteSvitloSourceAttempt records bounded transport metadata for a pending attempt.
func CompleteSvitloSourceAttempt(ctx context.Context, db *sql.DB, id string, c SvitloSourceAttemptCompletion) error {
	if !svitloTextBound(id, 128) || c.TransportClass == "" || c.TransportClass == "pending" || c.ElapsedMS < 0 || c.ReceivedBytes < 0 {
		return ErrSvitloHistory
	}
	var status any
	if c.HTTPStatus != 0 {
		if c.HTTPStatus < 100 || c.HTTPStatus > 599 {
			return ErrSvitloHistory
		}
		status = c.HTTPStatus
	}
	var reused any
	if c.ConnectionReused != nil {
		reused = boolInt(*c.ConnectionReused)
	}
	return WithTx(ctx, db, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `UPDATE svitlo_source_attempts SET transport_class=?,http_succeeded=?,http_status=?,elapsed_ms=?,received_bytes=?,connection_reused=?
WHERE attempt_id=? AND transport_class='pending' AND evicting=0`,
			c.TransportClass, boolInt(c.HTTPSucceeded), status, c.ElapsedMS, c.ReceivedBytes, reused, id)
		if err != nil {
			return fmt.Errorf("complete svitlo source attempt: %w", Translate(err))
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n != 1 {
			return ErrSvitloHistory
		}
		return nil
	})
}

// SvitloSourceResult identifies one metadata-only operator result sharing one attempt.
type SvitloSourceResult struct {
	ID              string
	GroupID         string
	CoordinatorID   string
	GrantGeneration int64
	RegionID        string
	OperatorID      string
	EndpointID      string
	RoundID         string
	ParserVersion   string
	StartedAt       time.Time
}

// BeginSvitloSourceResult records a pending operator result and its exact
// consumption links atomically, with bounded group capacity.
func BeginSvitloSourceResult(ctx context.Context, db *sql.DB, r SvitloSourceResult, attemptIDs []string) error {
	if !svitloTextBound(r.ID, 128) || !svitloTextBound(r.GroupID, 128) || !svitloTextBound(r.CoordinatorID, 128) ||
		r.GrantGeneration <= 0 || !svitloResultRegionOperatorEndpoint(r.RegionID, r.OperatorID, r.EndpointID) ||
		!svitloTextBound(r.RoundID, 128) || !svitloTextBound(r.ParserVersion, 128) || r.StartedAt.IsZero() || len(attemptIDs) == 0 {
		return ErrSvitloHistory
	}
	start := r.StartedAt.UTC().UnixMilli()
	if start < 0 || start > 253402300799999 {
		return ErrSvitloHistory
	}
	return WithTx(ctx, db, func(tx *sql.Tx) error {
		days, _, err := svitloRetentionDaysTx(ctx, tx, r.GrantGeneration, r.StartedAt)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO svitlo_source_results(result_id,fetch_group_id,coordinator_id,grant_generation,region_id,operator_id,endpoint_id,round_id,parser_version,started_at,expires_at)
VALUES(?,?,?,?,?,?,?,?,?,?,?)`,
			r.ID, r.GroupID, r.CoordinatorID, r.GrantGeneration, r.RegionID, r.OperatorID, r.EndpointID, r.RoundID, r.ParserVersion,
			start, start+int64(days)*86400000); err != nil {
			return fmt.Errorf("begin svitlo source result: %w", Translate(err))
		}
		seen := make(map[string]struct{}, len(attemptIDs))
		for _, id := range attemptIDs {
			if !svitloTextBound(id, 128) {
				return ErrSvitloHistory
			}
			if _, dup := seen[id]; dup {
				return ErrSvitloHistory
			}
			seen[id] = struct{}{}
			if _, err := tx.ExecContext(ctx, `INSERT INTO svitlo_source_result_attempts(result_id,attempt_id) VALUES(?,?)`, r.ID, id); err != nil {
				return fmt.Errorf("link svitlo source attempt: %w", Translate(err))
			}
		}
		return nil
	})
}

// SvitloSourceResultFinalization records a terminal metadata outcome. An
// unknown commit outcome never becomes confirmed and never infers changed.
type SvitloSourceResultFinalization struct {
	CompletedAt                                             time.Time
	ParseOutcome, CommitOutcome, FailureStage, FailureClass string
	Changed                                                 *bool
}

// FinalizeSvitloSourceResult records a terminal per-operator outcome and
// recomputes shared-attempt semantic change only when all consumers finalize.
func FinalizeSvitloSourceResult(ctx context.Context, db *sql.DB, id string, f SvitloSourceResultFinalization) error {
	if !svitloTextBound(id, 128) || f.CompletedAt.IsZero() {
		return ErrSvitloHistory
	}
	switch f.ParseOutcome {
	case "accepted", "rejected", "failed":
	default:
		return ErrSvitloHistory
	}
	switch f.CommitOutcome {
	case "confirmed", "failed", "unknown", "unattempted":
	default:
		return ErrSvitloHistory
	}
	if f.Changed != nil && (f.ParseOutcome != "accepted" || f.CommitOutcome != "confirmed") {
		return ErrSvitloHistory
	}
	var changed any
	if f.Changed != nil {
		changed = boolInt(*f.Changed)
	}
	return WithTx(ctx, db, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `UPDATE svitlo_source_results SET completed_at=?,parse_outcome=?,commit_outcome=?,changed=?,failure_stage=?,failure_class=?
WHERE result_id=? AND completed_at IS NULL AND parse_outcome='pending' AND commit_outcome='pending'`,
			f.CompletedAt.UTC().UnixMilli(), f.ParseOutcome, f.CommitOutcome, changed, f.FailureStage, f.FailureClass, id)
		if err != nil {
			return fmt.Errorf("finalize svitlo source result: %w", Translate(err))
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n != 1 {
			return ErrSvitloHistory
		}
		return finalizeSvitloAttemptChangesTx(ctx, tx, id)
	})
}

func finalizeSvitloAttemptChangesTx(ctx context.Context, tx *sql.Tx, resultID string) error {
	var group string
	if err := tx.QueryRowContext(ctx, `SELECT fetch_group_id FROM svitlo_source_results WHERE result_id=?`, resultID).Scan(&group); err != nil {
		return fmt.Errorf("read svitlo history group: %w", Translate(err))
	}
	var sealed, expected, count, done int
	err := tx.QueryRowContext(ctx, `SELECT c.sealed,COALESCE(c.expected_results,-1),count(r.result_id),COALESCE(sum(r.completed_at IS NOT NULL AND r.parse_outcome<>'pending' AND r.commit_outcome<>'pending'),0)
FROM svitlo_source_attempts c LEFT JOIN svitlo_source_results r ON r.fetch_group_id=c.fetch_group_id
WHERE c.fetch_group_id=? AND c.coordinator=1 AND c.evicting=0 GROUP BY c.attempt_id`, group).Scan(&sealed, &expected, &count, &done)
	if err != nil {
		return fmt.Errorf("read svitlo history group state: %w", Translate(err))
	}
	if sealed != 1 || expected < 0 || expected != count || done != expected {
		return nil
	}
	rows, err := tx.QueryContext(ctx, `SELECT a.attempt_id,a.http_succeeded,count(l.result_id),
COALESCE(sum(CASE WHEN r.completed_at IS NULL OR r.parse_outcome<>'accepted' OR r.commit_outcome<>'confirmed' OR r.changed IS NULL THEN 1 ELSE 0 END),0),
COALESCE(sum(r.changed=1),0),COALESCE(sum(r.changed=0),0)
FROM svitlo_source_attempts a LEFT JOIN svitlo_source_result_attempts l ON l.attempt_id=a.attempt_id
LEFT JOIN svitlo_source_results r ON r.result_id=l.result_id
WHERE a.fetch_group_id=? GROUP BY a.attempt_id,a.http_succeeded`, group)
	if err != nil {
		return fmt.Errorf("read svitlo attempt outcomes: %w", Translate(err))
	}
	type update struct {
		id    string
		value any
	}
	var updates []update
	for rows.Next() {
		var id string
		var succeeded sql.NullInt64
		var consumers, unsuitable, appended, unchanged int
		if err := rows.Scan(&id, &succeeded, &consumers, &unsuitable, &appended, &unchanged); err != nil {
			_ = rows.Close()
			return err
		}
		var value any
		if succeeded.Valid && succeeded.Int64 == 1 && consumers > 0 && unsuitable == 0 {
			if appended > 0 {
				value = 1
			} else if unchanged == consumers {
				value = 0
			}
		}
		updates = append(updates, update{id: id, value: value})
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return fmt.Errorf("read svitlo attempt outcomes: %w", err)
	}
	for _, u := range updates {
		if _, err := tx.ExecContext(ctx, `UPDATE svitlo_source_attempts SET changed=? WHERE attempt_id=? AND fetch_group_id=?`, u.value, u.id, group); err != nil {
			return fmt.Errorf("write svitlo attempt outcome: %w", Translate(err))
		}
	}
	return nil
}

// SealSvitloSourceGroup freezes the exact admitted per-operator result count.
func SealSvitloSourceGroup(ctx context.Context, db *sql.DB, group string, expected int) error {
	if !svitloTextBound(group, 128) || expected < 0 || expected > 16 {
		return ErrSvitloHistory
	}
	return WithTx(ctx, db, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `UPDATE svitlo_source_attempts SET sealed=1,expected_results=?
WHERE fetch_group_id=? AND coordinator=1 AND sealed=0 AND evicting=0
 AND (SELECT count(*) FROM svitlo_source_results WHERE fetch_group_id=?)=?`, expected, group, group, expected)
		if err != nil {
			return fmt.Errorf("seal svitlo source group: %w", Translate(err))
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n != 1 {
			return ErrSvitloHistory
		}
		return nil
	})
}

// SvitloSourceGroupOutcome returns unknown, failed or accepted only for a
// sealed group whose declared consumers all durably finalized.
func SvitloSourceGroupOutcome(ctx context.Context, db *sql.DB, group string) (string, error) {
	if !svitloTextBound(group, 128) {
		return "", ErrSvitloHistory
	}
	var outcome string
	err := WithTx(ctx, db, func(tx *sql.Tx) error {
		var sealed, expected, count, done, unknown, failed int
		err := tx.QueryRowContext(ctx, `SELECT c.sealed,COALESCE(c.expected_results,-1),count(r.result_id),
COALESCE(sum(r.completed_at IS NOT NULL AND r.parse_outcome<>'pending' AND r.commit_outcome<>'pending'),0),
COALESCE(sum(r.commit_outcome='unknown'),0),
COALESCE(sum(r.parse_outcome IN ('failed','rejected') OR r.commit_outcome='failed'),0)
FROM svitlo_source_attempts c LEFT JOIN svitlo_source_results r ON r.fetch_group_id=c.fetch_group_id
WHERE c.fetch_group_id=? AND c.coordinator=1 AND c.evicting=0 GROUP BY c.attempt_id`, group).Scan(&sealed, &expected, &count, &done, &unknown, &failed)
		if err != nil {
			return fmt.Errorf("read svitlo source group outcome: %w", Translate(err))
		}
		if sealed != 1 || expected != count || done != expected {
			return ErrSvitloHistory
		}
		outcome = "accepted"
		if failed > 0 {
			outcome = "failed"
		}
		if unknown > 0 {
			outcome = "unknown"
		}
		return nil
	})
	return outcome, err
}

// LinkSvitloSourcePublication records metadata-only correlation between a
// confirmed changed result and a Svitlo publication journal revision. It never
// creates a raw-body link.
func LinkSvitloSourcePublication(ctx context.Context, db *sql.DB, resultID string, journalSeq int64) error {
	if !svitloTextBound(resultID, 128) || journalSeq <= 0 {
		return ErrSvitloHistory
	}
	return WithTx(ctx, db, func(tx *sql.Tx) error {
		var found int
		err := tx.QueryRowContext(ctx, `SELECT 1 FROM svitlo_source_results r JOIN publication_journal j ON j.seq=?
WHERE r.result_id=? AND j.source='svitlo' AND j.region=r.region_id AND j.operator=r.operator_id
 AND r.parse_outcome='accepted' AND r.commit_outcome='confirmed' AND r.changed=1`, journalSeq, resultID).Scan(&found)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrSvitloHistory
		}
		if err != nil {
			return fmt.Errorf("read svitlo publication link: %w", Translate(err))
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO svitlo_source_result_publications(result_id,journal_seq) SELECT ?,? WHERE NOT EXISTS (SELECT 1 FROM svitlo_source_result_publications WHERE result_id=? AND journal_seq=?)`, resultID, journalSeq, resultID, journalSeq)
		if err != nil {
			return fmt.Errorf("link svitlo publication metadata: %w", Translate(err))
		}
		return nil
	})
}

// CleanupSvitloSourceHistory physically removes expired metadata-only Svitlo
// history in bounded chunks, preserving journal content and legacy history.
func CleanupSvitloSourceHistory(ctx context.Context, db *sql.DB, now time.Time) (int, error) {
	if now.IsZero() {
		return 0, ErrSvitloHistory
	}
	nowMS := now.UTC().UnixMilli()
	work := 0
	err := WithTx(ctx, db, func(tx *sql.Tx) error {
		for work < 256 {
			changed := false
			steps := []string{
				`DELETE FROM svitlo_source_result_publications WHERE rowid=(SELECT rowid FROM svitlo_source_result_publications WHERE result_id IN (SELECT result_id FROM svitlo_source_results WHERE expires_at<=?) LIMIT 1)`,
				`DELETE FROM svitlo_source_result_attempts WHERE rowid=(SELECT rowid FROM svitlo_source_result_attempts WHERE result_id IN (SELECT result_id FROM svitlo_source_results WHERE expires_at<=?) LIMIT 1)`,
				`DELETE FROM svitlo_source_results WHERE rowid=(SELECT rowid FROM svitlo_source_results WHERE expires_at<=? LIMIT 1)`,
				`DELETE FROM svitlo_source_attempts WHERE rowid=(SELECT rowid FROM svitlo_source_attempts WHERE expires_at<=? AND NOT EXISTS (SELECT 1 FROM svitlo_source_results WHERE coordinator_id=svitlo_source_attempts.attempt_id) AND NOT EXISTS (SELECT 1 FROM svitlo_source_result_attempts WHERE attempt_id=svitlo_source_attempts.attempt_id) LIMIT 1)`,
			}
			for _, q := range steps {
				res, err := tx.ExecContext(ctx, q, nowMS)
				if err != nil {
					return fmt.Errorf("cleanup svitlo source history: %w", Translate(err))
				}
				n, err := res.RowsAffected()
				if err != nil {
					return err
				}
				if n > 0 {
					work++
					changed = true
					break
				}
			}
			if !changed {
				return nil
			}
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return work, nil
}
