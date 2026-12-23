package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// SvitloScopeHealth is the reserved scope health state, fenced by the active
// authorization generation, region policy revision and operator generation.
type SvitloScopeHealth struct {
	GrantGeneration     int64
	RegionID            string
	OperatorID          string
	EndpointID          string
	PolicyRevision      int64
	OperatorGeneration  int64
	LastSuccessAt       *time.Time
	ConsecutiveFailures int
	ErrorClass          string
	PayloadVersion      string
	Stale               bool
	Incompatible        bool
	IncompatibleCount   int
	UnavailableReason   string
	MappingGaps         string
	UpdatedAt           time.Time
}

// CommitSvitloScopeHealth writes reserved scope health only when the exact
// authorization/policy/operator fence still matches. On ErrUncertainCommit
// callers must reopen and read state before retrying.
func CommitSvitloScopeHealth(ctx context.Context, db *sql.DB, in SvitloScopeHealth) error {
	if in.UpdatedAt.IsZero() || in.ConsecutiveFailures < 0 || in.IncompatibleCount < 0 ||
		len(in.ErrorClass) > 64 || len(in.PayloadVersion) > 64 || len(in.UnavailableReason) > 64 {
		return ErrSvitloScope
	}
	if in.MappingGaps == "" {
		in.MappingGaps = "[]"
	}
	if len(in.MappingGaps) > 4096 || !json.Valid([]byte(in.MappingGaps)) {
		return ErrSvitloScope
	}
	var lastSuccess any
	if in.LastSuccessAt != nil {
		lastSuccess = svitloTimeText(*in.LastSuccessAt)
	}
	return WithTx(ctx, db, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `UPDATE svitlo_authorization_head SET updated_at=updated_at WHERE id=1`); err != nil {
			return fmt.Errorf("lock svitlo authorization: %w", Translate(err))
		}
		if err := checkSvitloFenceTx(ctx, tx, in.GrantGeneration, in.PolicyRevision, in.OperatorGeneration, in.RegionID, in.OperatorID, in.EndpointID, in.UpdatedAt); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, `
INSERT INTO svitlo_scope_health(grant_generation,region_id,operator_id,endpoint_id,policy_revision,operator_generation,last_success_at,consecutive_failures,error_class,payload_version,stale,incompatible,incompatible_count,unavailable_reason,source_role,mapping_gaps,updated_at)
VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,'fallback',?,?)
ON CONFLICT(grant_generation,region_id,operator_id,endpoint_id) DO UPDATE SET
 policy_revision=excluded.policy_revision,operator_generation=excluded.operator_generation,
 last_success_at=excluded.last_success_at,consecutive_failures=excluded.consecutive_failures,
 error_class=excluded.error_class,payload_version=excluded.payload_version,stale=excluded.stale,
 incompatible=excluded.incompatible,incompatible_count=excluded.incompatible_count,
 unavailable_reason=excluded.unavailable_reason,mapping_gaps=excluded.mapping_gaps,updated_at=excluded.updated_at`,
			in.GrantGeneration, in.RegionID, in.OperatorID, in.EndpointID, in.PolicyRevision, in.OperatorGeneration,
			lastSuccess, in.ConsecutiveFailures, in.ErrorClass, in.PayloadVersion, boolInt(in.Stale),
			boolInt(in.Incompatible), in.IncompatibleCount, in.UnavailableReason, in.MappingGaps, svitloTimeText(in.UpdatedAt))
		if err != nil {
			return fmt.Errorf("write svitlo scope health: %w", Translate(err))
		}
		return nil
	})
}

// ReadSvitloScopeHealth reads one reserved scope health row.
func ReadSvitloScopeHealth(ctx context.Context, db *sql.DB, grantGeneration int64, region, operator, endpoint string) (out SvitloScopeHealth, present bool, err error) {
	var lastSuccess sql.NullString
	var stale, incompatible int
	var updated string
	err = db.QueryRowContext(ctx, `SELECT grant_generation,region_id,operator_id,endpoint_id,policy_revision,operator_generation,last_success_at,consecutive_failures,error_class,payload_version,stale,incompatible,incompatible_count,unavailable_reason,mapping_gaps,updated_at
FROM svitlo_scope_health WHERE grant_generation=? AND region_id=? AND operator_id=? AND endpoint_id=?`,
		grantGeneration, region, operator, endpoint).Scan(&out.GrantGeneration, &out.RegionID, &out.OperatorID, &out.EndpointID,
		&out.PolicyRevision, &out.OperatorGeneration, &lastSuccess, &out.ConsecutiveFailures, &out.ErrorClass,
		&out.PayloadVersion, &stale, &incompatible, &out.IncompatibleCount, &out.UnavailableReason, &out.MappingGaps, &updated)
	if errors.Is(err, sql.ErrNoRows) {
		return out, false, nil
	}
	if err != nil {
		return out, false, fmt.Errorf("read svitlo scope health: %w", Translate(err))
	}
	out.Stale, out.Incompatible = stale == 1, incompatible == 1
	if lastSuccess.Valid {
		t, e := parseSvitloTime(lastSuccess.String)
		if e != nil {
			return out, false, fmt.Errorf("read svitlo scope health: %w", e)
		}
		out.LastSuccessAt = &t
	}
	out.UpdatedAt, err = parseSvitloTime(updated)
	if err != nil {
		return out, false, fmt.Errorf("read svitlo scope health: %w", err)
	}
	return out, true, nil
}

// SvitloRegionCadence is durable per-region due/attempt/success state bound to
// one authorization generation.
type SvitloRegionCadence struct {
	RegionID        string
	GrantGeneration int64
	NextDueAt       time.Time
	LastAttemptAt   *time.Time
	LastSuccessAt   *time.Time
	UpdatedAt       time.Time
}

// CommitSvitloRegionCadence writes cadence state only for the current active
// authorization generation and an authorized region scope.
func CommitSvitloRegionCadence(ctx context.Context, db *sql.DB, in SvitloRegionCadence) error {
	if in.RegionID == "" || in.GrantGeneration <= 0 || in.NextDueAt.IsZero() || in.UpdatedAt.IsZero() {
		return ErrSvitloScope
	}
	next := in.NextDueAt.UTC().UnixMilli()
	if next < 0 {
		return ErrSvitloScope
	}
	var attempt, success any
	if in.LastAttemptAt != nil {
		attempt = in.LastAttemptAt.UTC().UnixMilli()
	}
	if in.LastSuccessAt != nil {
		success = in.LastSuccessAt.UTC().UnixMilli()
	}
	return WithTx(ctx, db, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `UPDATE svitlo_authorization_head SET updated_at=updated_at WHERE id=1`); err != nil {
			return fmt.Errorf("lock svitlo authorization: %w", Translate(err))
		}
		var state, expires, notBefore string
		err := tx.QueryRowContext(ctx, `SELECT g.state,g.expires_at,g.not_before FROM svitlo_authorization_head h JOIN svitlo_authorization_generations g ON g.generation=h.generation WHERE h.id=1 AND h.generation=?`, in.GrantGeneration).Scan(&state, &expires, &notBefore)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrSvitloFence
		}
		if err != nil {
			return fmt.Errorf("read svitlo cadence fence: %w", Translate(err))
		}
		exp, err1 := parseSvitloTime(expires)
		nb, err2 := parseSvitloTime(notBefore)
		if state != SvitloStateActive || err1 != nil || err2 != nil || in.UpdatedAt.UTC().Before(nb) || !in.UpdatedAt.UTC().Before(exp) {
			return ErrSvitloFence
		}
		var exists int
		err = tx.QueryRowContext(ctx, `SELECT 1 FROM svitlo_route_scopes sc JOIN regions r ON r.id=sc.region_id AND r.enabled=1 WHERE sc.generation=? AND sc.region_id=? LIMIT 1`, in.GrantGeneration, in.RegionID).Scan(&exists)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrSvitloScope
		}
		if err != nil {
			return fmt.Errorf("read svitlo cadence scope: %w", Translate(err))
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO svitlo_region_cadence(region_id,grant_generation,next_due_at,last_attempt_at,last_success_at,updated_at) VALUES(?,?,?,?,?,?)
ON CONFLICT(region_id,grant_generation) DO UPDATE SET next_due_at=excluded.next_due_at,last_attempt_at=excluded.last_attempt_at,last_success_at=excluded.last_success_at,updated_at=excluded.updated_at`,
			in.RegionID, in.GrantGeneration, next, attempt, success, in.UpdatedAt.UTC().UnixMilli())
		return err
	})
}

// ReadSvitloRegionCadence reads cadence state for one region generation.
func ReadSvitloRegionCadence(ctx context.Context, db *sql.DB, regionID string, grantGeneration int64) (out SvitloRegionCadence, present bool, err error) {
	var next, updated int64
	var attempt, success sql.NullInt64
	err = db.QueryRowContext(ctx, `SELECT region_id,grant_generation,next_due_at,last_attempt_at,last_success_at,updated_at FROM svitlo_region_cadence WHERE region_id=? AND grant_generation=?`, regionID, grantGeneration).Scan(&out.RegionID, &out.GrantGeneration, &next, &attempt, &success, &updated)
	if errors.Is(err, sql.ErrNoRows) {
		return out, false, nil
	}
	if err != nil {
		return out, false, fmt.Errorf("read svitlo region cadence: %w", Translate(err))
	}
	toTime := func(ms int64) time.Time { return time.UnixMilli(ms).UTC() }
	out.NextDueAt, out.UpdatedAt = toTime(next), toTime(updated)
	if attempt.Valid {
		t := toTime(attempt.Int64)
		out.LastAttemptAt = &t
	}
	if success.Valid {
		t := toTime(success.Int64)
		out.LastSuccessAt = &t
	}
	return out, true, nil
}

// SvitloObservationPublication is one immutable publication snapshot linked to
// an authorized Svitlo observation, including its coverage identity.
type SvitloObservationPublication struct {
	JournalSeq                                        int64
	Source, Region, Operator, Queue, DateLabel, State string
	Stale                                             bool
	IntervalsJSON, Digest, FetchedAt                  string
	PublishedAt                                       sql.NullString
	LastSeenAt, CreatedAt, UnavailableReason          string
	CoverageVersion                                   int
	CoverageDigest, CoverageAtomsJSON                 string
}

// SvitloObservation is one immutable reserved observation with all linked
// authorized publication snapshots.
type SvitloObservation struct {
	ID                   string
	GrantGeneration      int64
	RegionID, OperatorID string
	EndpointID           string
	PolicyRevision       int64
	OperatorGeneration   int64
	ObservedAt           time.Time
	Publications         []SvitloObservationPublication
}

// SvitloActivation is the currently installed reserved observation activation.
type SvitloActivation struct {
	RegionID, OperatorID, SourceID, EndpointID string
	GrantGeneration                            int64
	PolicyRevision, OperatorGeneration, Epoch  int64
	ObservationID                              string
}

// SvitloCommitObservationInput stages an observation fenced by exact grant,
// policy and operator generations and exact non-stale journal revisions.
type SvitloCommitObservationInput struct {
	ID                   string
	GrantGeneration      int64
	RegionID, OperatorID string
	EndpointID           string
	PolicyRevision       int64
	OperatorGeneration   int64
	ObservedAt           time.Time
	Publications         []PublicationRevision
}

// CommitSvitloObservation atomically installs a reserved observation and
// activation. On ErrUncertainCommit reopen and read before deciding whether to retry.
func CommitSvitloObservation(ctx context.Context, db *sql.DB, in SvitloCommitObservationInput) (SvitloActivation, error) {
	var out SvitloActivation
	err := WithTx(ctx, db, func(tx *sql.Tx) error {
		var err error
		out, err = CommitSvitloObservationTx(ctx, tx, in)
		return err
	})
	if err != nil {
		return SvitloActivation{}, err
	}
	return out, nil
}

// CommitSvitloObservationTx stages an observation in the caller's transaction.
// The caller owns rollback and commit uncertainty resolution.
func CommitSvitloObservationTx(ctx context.Context, tx *sql.Tx, in SvitloCommitObservationInput) (out SvitloActivation, err error) {
	if strings.TrimSpace(in.ID) == "" || len(in.ID) > 128 || in.ObservedAt.IsZero() || len(in.Publications) == 0 {
		return out, ErrSvitloObservation
	}
	if _, err := tx.ExecContext(ctx, `UPDATE svitlo_authorization_head SET updated_at=updated_at WHERE id=1`); err != nil {
		return out, fmt.Errorf("lock svitlo authorization: %w", Translate(err))
	}
	if err := checkSvitloFenceTx(ctx, tx, in.GrantGeneration, in.PolicyRevision, in.OperatorGeneration, in.RegionID, in.OperatorID, in.EndpointID, in.ObservedAt); err != nil {
		return out, err
	}
	seen := make(map[int64]struct{}, len(in.Publications))
	type checkedPublication struct {
		rev   PublicationRevision
		stale int
	}
	checked := make([]checkedPublication, 0, len(in.Publications))
	for _, pub := range in.Publications {
		if pub.Seq <= 0 || pub.Version <= 0 {
			return out, ErrSvitloObservation
		}
		if _, dup := seen[pub.Seq]; dup {
			return out, ErrSvitloObservation
		}
		seen[pub.Seq] = struct{}{}
		var version int64
		var stale int
		var source, region, operator, queue string
		err := tx.QueryRowContext(ctx, `SELECT mutation_version,stale,source,region,operator,queue FROM publication_journal WHERE seq=?`, pub.Seq).Scan(&version, &stale, &source, &region, &operator, &queue)
		if errors.Is(err, sql.ErrNoRows) {
			return out, ErrPublicationVersion
		}
		if err != nil {
			return out, fmt.Errorf("read svitlo staged publication: %w", Translate(err))
		}
		if version != pub.Version {
			return out, ErrPublicationVersion
		}
		if stale != 0 {
			return out, ErrSvitloObservation
		}
		if source != "svitlo" || region != in.RegionID || operator != in.OperatorID {
			return out, ErrSvitloScope
		}
		var bound int
		err = tx.QueryRowContext(ctx, `SELECT 1 FROM svitlo_route_bindings WHERE generation=? AND region_id=? AND operator_id=? AND endpoint_id=? AND queue_key=?`, in.GrantGeneration, in.RegionID, in.OperatorID, in.EndpointID, queue).Scan(&bound)
		if errors.Is(err, sql.ErrNoRows) {
			return out, ErrSvitloScope
		}
		if err != nil {
			return out, fmt.Errorf("read svitlo binding: %w", Translate(err))
		}
		var covered int
		err = tx.QueryRowContext(ctx, `SELECT 1 FROM svitlo_journal_coverage WHERE journal_seq=?`, pub.Seq).Scan(&covered)
		if errors.Is(err, sql.ErrNoRows) {
			return out, ErrSvitloCoverageMissing
		}
		if err != nil {
			return out, fmt.Errorf("read svitlo journal coverage: %w", Translate(err))
		}
		checked = append(checked, checkedPublication{rev: pub, stale: stale})
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO svitlo_observations(id,grant_generation,region_id,operator_id,endpoint_id,policy_revision,operator_generation,observed_at) VALUES(?,?,?,?,?,?,?,?)`,
		in.ID, in.GrantGeneration, in.RegionID, in.OperatorID, in.EndpointID, in.PolicyRevision, in.OperatorGeneration, svitloTimeText(in.ObservedAt)); err != nil {
		return out, fmt.Errorf("store svitlo observation: %w", Translate(err))
	}
	for _, pub := range checked {
		if _, err := tx.ExecContext(ctx, `INSERT INTO svitlo_observation_publications(observation_id,journal_seq) VALUES(?,?)`, in.ID, pub.rev.Seq); err != nil {
			return out, fmt.Errorf("link svitlo observation publication: %w", Translate(err))
		}
	}
	epoch := int64(1)
	var oldEndpoint string
	var oldGrant, oldPolicy, oldOperator, oldEpoch int64
	err = tx.QueryRowContext(ctx, `SELECT endpoint_id,grant_generation,policy_revision,operator_generation,epoch FROM svitlo_activation WHERE region_id=? AND operator_id=?`, in.RegionID, in.OperatorID).Scan(&oldEndpoint, &oldGrant, &oldPolicy, &oldOperator, &oldEpoch)
	if err == nil {
		epoch = oldEpoch
		if oldEndpoint != in.EndpointID || oldGrant != in.GrantGeneration || oldPolicy != in.PolicyRevision || oldOperator != in.OperatorGeneration {
			epoch++
		}
	} else if !errors.Is(err, sql.ErrNoRows) {
		return out, fmt.Errorf("read svitlo activation: %w", Translate(err))
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO svitlo_activation(region_id,operator_id,source_id,endpoint_id,grant_generation,policy_revision,operator_generation,epoch,observation_id) VALUES(?,?,'svitlo',?,?,?,?,?,?)
ON CONFLICT(region_id,operator_id) DO UPDATE SET endpoint_id=excluded.endpoint_id,grant_generation=excluded.grant_generation,policy_revision=excluded.policy_revision,operator_generation=excluded.operator_generation,epoch=excluded.epoch,observation_id=excluded.observation_id`,
		in.RegionID, in.OperatorID, in.EndpointID, in.GrantGeneration, in.PolicyRevision, in.OperatorGeneration, epoch, in.ID); err != nil {
		return out, fmt.Errorf("activate svitlo observation: %w", Translate(err))
	}
	return SvitloActivation{RegionID: in.RegionID, OperatorID: in.OperatorID, SourceID: "svitlo", EndpointID: in.EndpointID,
		GrantGeneration: in.GrantGeneration, PolicyRevision: in.PolicyRevision, OperatorGeneration: in.OperatorGeneration,
		Epoch: epoch, ObservationID: in.ID}, nil
}

// ReadSvitloObservation reads one observation and its immutable publication
// snapshots, rejecting corrupt or missing Svitlo coverage.
func ReadSvitloObservation(ctx context.Context, db *sql.DB, observationID string) (out SvitloObservation, err error) {
	var observed string
	err = db.QueryRowContext(ctx, `SELECT id,grant_generation,region_id,operator_id,endpoint_id,policy_revision,operator_generation,observed_at FROM svitlo_observations WHERE id=?`, observationID).Scan(
		&out.ID, &out.GrantGeneration, &out.RegionID, &out.OperatorID, &out.EndpointID, &out.PolicyRevision, &out.OperatorGeneration, &observed)
	if errors.Is(err, sql.ErrNoRows) {
		return out, ErrSvitloObservation
	}
	if err != nil {
		return out, fmt.Errorf("read svitlo observation: %w", Translate(err))
	}
	out.ObservedAt, err = parseSvitloTime(observed)
	if err != nil {
		return out, fmt.Errorf("read svitlo observation time: %w", err)
	}
	rows, err := db.QueryContext(ctx, `SELECT journal_seq,source,region,operator,queue,date_label,state,stale,intervals_json,digest,fetched_at,published_at,last_seen_at,created_at,unavailable_reason,coverage_version,coverage_digest,coverage_atoms_json FROM svitlo_observation_publication_snapshots WHERE observation_id=? ORDER BY journal_seq`, observationID)
	if err != nil {
		return out, fmt.Errorf("read svitlo observation publications: %w", Translate(err))
	}
	defer func() { err = errors.Join(err, rows.Close()) }()
	for rows.Next() {
		var p SvitloObservationPublication
		var stale int
		if err := rows.Scan(&p.JournalSeq, &p.Source, &p.Region, &p.Operator, &p.Queue, &p.DateLabel, &p.State, &stale, &p.IntervalsJSON, &p.Digest, &p.FetchedAt, &p.PublishedAt, &p.LastSeenAt, &p.CreatedAt, &p.UnavailableReason, &p.CoverageVersion, &p.CoverageDigest, &p.CoverageAtomsJSON); err != nil {
			return out, fmt.Errorf("read svitlo observation publication: %w", err)
		}
		p.Stale = stale == 1
		if _, e := ParseSvitloCoverage(p.CoverageVersion, p.CoverageDigest, p.CoverageAtomsJSON); e != nil {
			return out, e
		}
		out.Publications = append(out.Publications, p)
	}
	if err := rows.Err(); err != nil {
		return out, fmt.Errorf("read svitlo observation publications: %w", err)
	}
	return out, nil
}

// ReadCurrentSvitloObservation reads the current authorized Svitlo activation
// from the reserved authorization-fenced view.
func ReadCurrentSvitloObservation(ctx context.Context, db *sql.DB, region, operator string) (out SvitloActivation, present bool, err error) {
	err = db.QueryRowContext(ctx, `SELECT region_id,operator_id,source_id,endpoint_id,grant_generation,policy_revision,operator_generation,epoch,observation_id FROM current_svitlo_observation WHERE region_id=? AND operator_id=?`, region, operator).Scan(
		&out.RegionID, &out.OperatorID, &out.SourceID, &out.EndpointID, &out.GrantGeneration, &out.PolicyRevision, &out.OperatorGeneration, &out.Epoch, &out.ObservationID)
	if errors.Is(err, sql.ErrNoRows) {
		return out, false, nil
	}
	if err != nil {
		return out, false, fmt.Errorf("read current svitlo observation: %w", Translate(err))
	}
	return out, true, nil
}

// SvitloRequestReservation is one durable authoritative budget/cooldown claim.
type SvitloRequestReservation struct {
	ID              string
	GrantGeneration int64
	RegionID        string
	WindowKey       string
	ReservedAt      time.Time
	ExpiresAt       time.Time
	State           string
}

// SvitloReserveRequestInput requests one atomic reservation bound to the
// active grant generation and region rolling window.
type SvitloReserveRequestInput struct {
	ID              string
	GrantGeneration int64
	RegionID        string
	At              time.Time
	ExpiresAt       time.Time
}

// ReserveSvitloRequest atomically enforces the active grant's regional/global
// rolling-hour budgets, minimum interval, concurrency and validity before
// persisting a durable reservation. Refusals never write a reservation.
func ReserveSvitloRequest(ctx context.Context, db *sql.DB, in SvitloReserveRequestInput) (out SvitloRequestReservation, err error) {
	if !svitloTextBound(in.ID, 128) || in.GrantGeneration <= 0 || in.RegionID == "" || in.At.IsZero() || in.ExpiresAt.IsZero() {
		return out, ErrSvitloReservation
	}
	at := in.At.UTC()
	expires := in.ExpiresAt.UTC()
	if !expires.After(at) || expires.Sub(at) > time.Hour {
		return out, ErrSvitloReservation
	}
	ms := at.UnixMilli()
	expMS := expires.UnixMilli()
	if ms < 0 || expMS < 0 || expMS > 253402300799999 {
		return out, ErrSvitloReservation
	}
	windowKey := fmt.Sprintf("%d:%s:%d", in.GrantGeneration, in.RegionID, ms)
	err = WithTx(ctx, db, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `UPDATE svitlo_authorization_head SET updated_at=updated_at WHERE id=1`); err != nil {
			return fmt.Errorf("lock svitlo authorization: %w", Translate(err))
		}
		var state, notBefore, expiresAt string
		var regionalLimit, globalLimit, minInterval, regionalConc, globalConc int
		err := tx.QueryRowContext(ctx, `SELECT g.state,g.not_before,g.expires_at,g.regional_requests_per_hour,g.global_requests_per_hour,g.min_interval_seconds,g.regional_concurrency,g.global_concurrency
FROM svitlo_authorization_head h JOIN svitlo_authorization_generations g ON g.generation=h.generation WHERE h.id=1 AND h.generation=?`, in.GrantGeneration).Scan(
			&state, &notBefore, &expiresAt, &regionalLimit, &globalLimit, &minInterval, &regionalConc, &globalConc)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrSvitloFence
		}
		if err != nil {
			return fmt.Errorf("read svitlo reservation authorization: %w", Translate(err))
		}
		nb, err1 := parseSvitloTime(notBefore)
		ex, err2 := parseSvitloTime(expiresAt)
		if state != SvitloStateActive || err1 != nil || err2 != nil || at.Before(nb) || !at.Before(ex) {
			return ErrSvitloFence
		}
		var scope int
		err = tx.QueryRowContext(ctx, `SELECT 1 FROM svitlo_route_scopes sc JOIN regions r ON r.id=sc.region_id AND r.enabled=1 WHERE sc.generation=? AND sc.region_id=? LIMIT 1`, in.GrantGeneration, in.RegionID).Scan(&scope)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrSvitloScope
		}
		if err != nil {
			return fmt.Errorf("read svitlo reservation scope: %w", Translate(err))
		}
		windowStart := ms - 3600000
		var regionalCount, globalCount int
		var lastReserved sql.NullInt64
		err = tx.QueryRowContext(ctx, `SELECT count(*),COALESCE(max(reserved_at),-1) FROM svitlo_request_reservations
WHERE grant_generation=? AND region_id=? AND reserved_at>? AND reserved_at<=?
 AND (state='consumed' OR (state='reserved' AND expires_at>?))`, in.GrantGeneration, in.RegionID, windowStart, ms, ms).Scan(&regionalCount, &lastReserved)
		if err != nil {
			return fmt.Errorf("read regional svitlo budget: %w", Translate(err))
		}
		if err = tx.QueryRowContext(ctx, `SELECT count(*) FROM svitlo_request_reservations
WHERE grant_generation=? AND reserved_at>? AND reserved_at<=?
 AND (state='consumed' OR (state='reserved' AND expires_at>?))`, in.GrantGeneration, windowStart, ms, ms).Scan(&globalCount); err != nil {
			return fmt.Errorf("read global svitlo budget: %w", Translate(err))
		}
		var regionalInflight, globalInflight int
		if err = tx.QueryRowContext(ctx, `SELECT count(*) FROM svitlo_request_reservations WHERE grant_generation=? AND region_id=? AND state='reserved' AND expires_at>? AND reserved_at<=?`, in.GrantGeneration, in.RegionID, ms, ms).Scan(&regionalInflight); err != nil {
			return fmt.Errorf("read regional svitlo concurrency: %w", Translate(err))
		}
		if err = tx.QueryRowContext(ctx, `SELECT count(*) FROM svitlo_request_reservations WHERE grant_generation=? AND state='reserved' AND expires_at>? AND reserved_at<=?`, in.GrantGeneration, ms, ms).Scan(&globalInflight); err != nil {
			return fmt.Errorf("read global svitlo concurrency: %w", Translate(err))
		}
		if regionalLimit <= 0 || regionalCount >= regionalLimit || globalLimit <= 0 || globalCount >= globalLimit {
			return ErrSvitloBudget
		}
		if lastReserved.Valid && lastReserved.Int64 >= 0 && ms-lastReserved.Int64 < int64(minInterval)*1000 {
			return ErrSvitloBudget
		}
		if regionalConc <= 0 || regionalInflight >= regionalConc || globalConc <= 0 || globalInflight >= globalConc {
			return ErrSvitloBudget
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO svitlo_request_reservations(reservation_id,grant_generation,region_id,window_key,reserved_at,expires_at,state) VALUES(?,?,?,?,?,?,'reserved')`,
			in.ID, in.GrantGeneration, in.RegionID, windowKey, ms, expMS); err != nil {
			return fmt.Errorf("insert svitlo reservation: %w", Translate(err))
		}
		out = SvitloRequestReservation{ID: in.ID, GrantGeneration: in.GrantGeneration, RegionID: in.RegionID, WindowKey: windowKey, ReservedAt: at, ExpiresAt: expires, State: "reserved"}
		return nil
	})
	if err != nil {
		return SvitloRequestReservation{}, err
	}
	return out, nil
}

func svitloReservationRowTx(ctx context.Context, tx *sql.Tx, id string) (SvitloRequestReservation, error) {
	var r SvitloRequestReservation
	var reserved, expires int64
	err := tx.QueryRowContext(ctx, `SELECT reservation_id,grant_generation,region_id,window_key,reserved_at,expires_at,state FROM svitlo_request_reservations WHERE reservation_id=?`, id).Scan(
		&r.ID, &r.GrantGeneration, &r.RegionID, &r.WindowKey, &reserved, &expires, &r.State)
	if errors.Is(err, sql.ErrNoRows) {
		return r, ErrSvitloReservation
	}
	if err != nil {
		return r, fmt.Errorf("read svitlo reservation: %w", Translate(err))
	}
	r.ReservedAt, r.ExpiresAt = time.UnixMilli(reserved).UTC(), time.UnixMilli(expires).UTC()
	return r, nil
}

// ConsumeSvitloRequest marks a reserved request as started so it continues to
// count against rolling budgets and cooldown after any later failure.
func ConsumeSvitloRequest(ctx context.Context, db *sql.DB, id string, at time.Time) error {
	if !svitloTextBound(id, 128) || at.IsZero() {
		return ErrSvitloReservation
	}
	atMS := at.UTC().UnixMilli()
	return WithTx(ctx, db, func(tx *sql.Tx) error {
		r, err := svitloReservationRowTx(ctx, tx, id)
		if err != nil {
			return err
		}
		switch r.State {
		case "consumed":
			return nil
		case "released":
			return ErrSvitloReservation
		}
		if atMS < r.ReservedAt.UnixMilli() || atMS >= r.ExpiresAt.UnixMilli() {
			return ErrSvitloReservation
		}
		res, err := tx.ExecContext(ctx, `UPDATE svitlo_request_reservations SET state='consumed',consumed_at=? WHERE reservation_id=? AND state='reserved'`, atMS, id)
		if err != nil {
			return fmt.Errorf("consume svitlo reservation: %w", Translate(err))
		}
		if n, err := res.RowsAffected(); err != nil || n != 1 {
			if err != nil {
				return err
			}
			return ErrSvitloReservation
		}
		return nil
	})
}

// ReleaseSvitloRequest releases an unstarted reservation. A started reservation
// cannot be released and remains counted against budget and cooldown.
func ReleaseSvitloRequest(ctx context.Context, db *sql.DB, id string, at time.Time) error {
	if !svitloTextBound(id, 128) || at.IsZero() {
		return ErrSvitloReservation
	}
	atMS := at.UTC().UnixMilli()
	return WithTx(ctx, db, func(tx *sql.Tx) error {
		r, err := svitloReservationRowTx(ctx, tx, id)
		if err != nil {
			return err
		}
		switch r.State {
		case "released":
			return nil
		case "consumed":
			return ErrSvitloReservationStarted
		}
		if atMS < r.ReservedAt.UnixMilli() {
			return ErrSvitloReservation
		}
		res, err := tx.ExecContext(ctx, `UPDATE svitlo_request_reservations SET state='released',released_at=? WHERE reservation_id=? AND state='reserved'`, atMS, id)
		if err != nil {
			return fmt.Errorf("release svitlo reservation: %w", Translate(err))
		}
		if n, err := res.RowsAffected(); err != nil || n != 1 {
			if err != nil {
				return err
			}
			return ErrSvitloReservation
		}
		return nil
	})
}

// ReadSvitloRequestReservation reads one durable reservation state.
func ReadSvitloRequestReservation(ctx context.Context, db *sql.DB, id string) (out SvitloRequestReservation, present bool, err error) {
	var reserved, expires int64
	err = db.QueryRowContext(ctx, `SELECT reservation_id,grant_generation,region_id,window_key,reserved_at,expires_at,state FROM svitlo_request_reservations WHERE reservation_id=?`, id).Scan(
		&out.ID, &out.GrantGeneration, &out.RegionID, &out.WindowKey, &reserved, &expires, &out.State)
	if errors.Is(err, sql.ErrNoRows) {
		return out, false, nil
	}
	if err != nil {
		return out, false, fmt.Errorf("read svitlo reservation: %w", Translate(err))
	}
	out.ReservedAt, out.ExpiresAt = time.UnixMilli(reserved).UTC(), time.UnixMilli(expires).UTC()
	return out, true, nil
}
