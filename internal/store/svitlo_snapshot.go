package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

const (
	SvitloCoverageVersion  = 1
	SvitloKindDefinite     = "definite"
	SvitloKindPossible     = "possible"
	SvitloKindUnknown      = "unknown"
	SvitloKindClearance    = "clearance"
	SvitloMinutePerDay     = 1440
	SvitloMaxCoverageAtoms = 288
)

// SvitloCoverageAtom is one maximal ordered interval in local Kyiv minutes
// [StartMinute, EndMinute) within [0, 1440).
type SvitloCoverageAtom struct {
	Kind        string `json:"kind"`
	StartMinute int    `json:"start"`
	EndMinute   int    `json:"end"`
}

// SvitloCoverage is a validated, digest-identified explicit day partition.
type SvitloCoverage struct {
	Version int
	Digest  string
	Atoms   []SvitloCoverageAtom
}

// SvitloSnapshotInterval is one definite or possible outage window.
type SvitloSnapshotInterval struct {
	ID        string
	QueueKey  string
	DateLabel string
	Start     time.Time
	End       time.Time
	Certainty string
}

// SvitloFirstObservationKey identifies the exact Svitlo scope and canonical
// digest whose earliest recorded observation time is durable.
type SvitloFirstObservationKey struct {
	RegionID   string
	OperatorID string
	EndpointID string
	QueueKey   string
	DateLabel  string
	Digest     string
}

// SvitloSnapshotInput writes one Svitlo snapshot together with its complete
// intervals, explicit coverage partition, publication revision and coverage
// identity atomically. EndpointID is optional; when empty the active
// authorization binding for the exact queue supplies the endpoint scope.
type SvitloSnapshotInput struct {
	ID                string
	RegionID          string
	OperatorID        string
	EndpointID        string
	QueueKey          string
	DateLabel         string
	PublicationState  string
	FetchedAt         time.Time
	FirstObservedAt   time.Time
	PublishedAt       *time.Time
	PayloadVersion    string
	CanonicalDigest   string
	OffsetMismatch    bool
	Stale             bool
	UnavailableReason string
	SourceRole        string
	Intervals         []SvitloSnapshotInterval
	Coverage          []SvitloCoverageAtom
}

func svitloCoverageDigest(atoms []SvitloCoverageAtom) string {
	h := sha256.New()
	write := func(parts ...string) {
		for _, part := range parts {
			fmt.Fprintf(h, "%d:%s", len(part), part)
		}
	}
	write("svitlo-coverage-v1", fmt.Sprint(SvitloCoverageVersion))
	for _, a := range atoms {
		write(a.Kind, fmt.Sprint(a.StartMinute), fmt.Sprint(a.EndMinute))
	}
	return hex.EncodeToString(h.Sum(nil))
}

func validateSvitloAtoms(atoms []SvitloCoverageAtom) (string, string, error) {
	if len(atoms) < 1 || len(atoms) > SvitloMaxCoverageAtoms {
		return "", "", ErrSvitloCoverage
	}
	prev := 0
	for i, a := range atoms {
		switch a.Kind {
		case SvitloKindDefinite, SvitloKindPossible, SvitloKindUnknown, SvitloKindClearance:
		default:
			return "", "", ErrSvitloCoverage
		}
		if a.StartMinute < 0 || a.StartMinute >= SvitloMinutePerDay || a.EndMinute <= a.StartMinute || a.EndMinute > SvitloMinutePerDay {
			return "", "", ErrSvitloCoverage
		}
		if i == 0 && a.StartMinute != 0 {
			return "", "", ErrSvitloCoverage
		}
		if a.StartMinute != prev {
			return "", "", ErrSvitloCoverage
		}
		prev = a.EndMinute
	}
	if prev != SvitloMinutePerDay {
		return "", "", ErrSvitloCoverage
	}
	b, err := json.Marshal(atoms)
	if err != nil {
		return "", "", ErrSvitloCoverage
	}
	return string(b), svitloCoverageDigest(atoms), nil
}

// ValidateSvitloCoverage validates a complete ordered [0,1440) partition and
// returns its version, digest and normalized atoms.
func ValidateSvitloCoverage(atoms []SvitloCoverageAtom) (SvitloCoverage, error) {
	_, digest, err := validateSvitloAtoms(atoms)
	if err != nil {
		return SvitloCoverage{}, err
	}
	out := append([]SvitloCoverageAtom(nil), atoms...)
	return SvitloCoverage{Version: SvitloCoverageVersion, Digest: digest, Atoms: out}, nil
}

// ParseSvitloCoverage validates stored coverage identity and atoms.
func ParseSvitloCoverage(version int, digest, atomsJSON string) (SvitloCoverage, error) {
	if version != SvitloCoverageVersion || !svitloDigestValid(digest) || atomsJSON == "" || len([]byte(atomsJSON)) > 65536 {
		return SvitloCoverage{}, ErrSvitloCoverage
	}
	var atoms []SvitloCoverageAtom
	dec := json.NewDecoder(strings.NewReader(atomsJSON))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&atoms); err != nil {
		return SvitloCoverage{}, ErrSvitloCoverage
	}
	if dec.More() {
		return SvitloCoverage{}, ErrSvitloCoverage
	}
	canonical, computed, err := validateSvitloAtoms(atoms)
	if err != nil || canonical != atomsJSON || computed != digest {
		return SvitloCoverage{}, ErrSvitloCoverage
	}
	return SvitloCoverage{Version: version, Digest: digest, Atoms: append([]SvitloCoverageAtom(nil), atoms...)}, nil
}

func validateSvitloSnapshotInput(in SvitloSnapshotInput) (atomsJSON, coverageDigest string, intervals []SvitloSnapshotInterval, err error) {
	if strings.TrimSpace(in.ID) == "" || in.RegionID == "" || in.OperatorID == "" || in.QueueKey == "" || len(in.DateLabel) != 10 {
		return "", "", nil, ErrSvitloCoverage
	}
	if _, e := time.Parse("2006-01-02", in.DateLabel); e != nil {
		return "", "", nil, ErrSvitloCoverage
	}
	switch in.PublicationState {
	case "scheduled", "unpublished", "unknown":
	default:
		return "", "", nil, ErrSvitloCoverage
	}
	if in.FetchedAt.IsZero() || in.FirstObservedAt.IsZero() || in.PayloadVersion == "" || len(in.PayloadVersion) > 64 ||
		in.CanonicalDigest == "" || len(in.CanonicalDigest) > 256 || len(in.UnavailableReason) > 64 {
		return "", "", nil, ErrSvitloCoverage
	}
	if in.SourceRole != "" && in.SourceRole != "fallback" {
		return "", "", nil, ErrSvitloCoverage
	}
	if in.EndpointID != "" && (len(in.EndpointID) > 64 || strings.TrimSpace(in.EndpointID) != in.EndpointID) {
		return "", "", nil, ErrSvitloCoverage
	}
	atomsJSON, coverageDigest, err = validateSvitloAtoms(in.Coverage)
	if err != nil {
		return "", "", nil, err
	}
	seen := make(map[string]struct{}, len(in.Intervals))
	for _, iv := range in.Intervals {
		if iv.ID == "" || len(iv.ID) > 128 {
			return "", "", nil, ErrSvitloCoverage
		}
		if iv.QueueKey == "" {
			iv.QueueKey = in.QueueKey
		}
		if iv.DateLabel == "" {
			iv.DateLabel = in.DateLabel
		}
		if iv.QueueKey != in.QueueKey || iv.DateLabel != in.DateLabel || iv.Start.IsZero() || iv.End.IsZero() || !iv.End.After(iv.Start) {
			return "", "", nil, ErrSvitloCoverage
		}
		if iv.Certainty != "definite" && iv.Certainty != "possible" {
			return "", "", nil, ErrSvitloCoverage
		}
		if _, dup := seen[iv.ID]; dup {
			return "", "", nil, ErrSvitloCoverage
		}
		seen[iv.ID] = struct{}{}
		iv.Start, iv.End = iv.Start.UTC(), iv.End.UTC()
		intervals = append(intervals, iv)
	}
	return atomsJSON, coverageDigest, intervals, nil
}

// WriteSvitloSnapshot commits one Svitlo snapshot, its intervals, its explicit
// coverage partition and its semantic publication revision atomically.
func WriteSvitloSnapshot(ctx context.Context, db *sql.DB, in SvitloSnapshotInput) (rev PublicationRevision, err error) {
	atomsJSON, coverageDigest, intervals, err := validateSvitloSnapshotInput(in)
	if err != nil {
		return rev, err
	}
	err = WithTx(ctx, db, func(tx *sql.Tx) error {
		rev, err = WriteSvitloSnapshotTx(ctx, tx, in)
		return err
	})
	_ = atomsJSON
	_ = coverageDigest
	_ = intervals
	if err != nil {
		return PublicationRevision{}, err
	}
	return rev, nil
}

// WriteSvitloSnapshotTx stages an atomic Svitlo snapshot write in the caller's
// transaction. The caller owns rollback and commit uncertainty handling; an
// uncertain commit must be resolved by reopening and verifying, never replaying.
func WriteSvitloSnapshotTx(ctx context.Context, tx *sql.Tx, in SvitloSnapshotInput) (rev PublicationRevision, err error) {
	atomsJSON, coverageDigest, intervals, err := validateSvitloSnapshotInput(in)
	if err != nil {
		return rev, err
	}
	var existingID string
	err = tx.QueryRowContext(ctx, `SELECT id FROM snapshots WHERE id=?`, in.ID).Scan(&existingID)
	exists := err == nil
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return rev, fmt.Errorf("read svitlo snapshot: %w", Translate(err))
	}
	var publishedAt any
	hasPublished := 0
	if in.PublishedAt != nil {
		publishedAt = svitloTimeText(*in.PublishedAt)
		hasPublished = 1
	}
	if exists {
		var source, region, operator, queue, date string
		if err := tx.QueryRowContext(ctx, `SELECT source_id,region_id,operator_id,queue_key,date_label FROM snapshots WHERE id=?`, in.ID).Scan(&source, &region, &operator, &queue, &date); err != nil {
			return rev, fmt.Errorf("read stored svitlo snapshot scope: %w", Translate(err))
		}
		if source != "svitlo" || region != in.RegionID || operator != in.OperatorID || queue != in.QueueKey || date != in.DateLabel {
			return rev, fmt.Errorf("svitlo snapshot %s conflicts with stored scope", in.ID)
		}
		if _, err := tx.ExecContext(ctx, `UPDATE snapshots SET publication_state=?,fetched_at=?,published_at=?,has_published_at=?,first_observed_at=?,payload_version=?,canonical_digest=?,offset_mismatch=?,stale=?,unavailable_reason=?,source_role=? WHERE id=?`,
			in.PublicationState, svitloTimeText(in.FetchedAt), publishedAt, hasPublished, svitloTimeText(in.FirstObservedAt),
			in.PayloadVersion, in.CanonicalDigest, boolInt(in.OffsetMismatch), boolInt(in.Stale), in.UnavailableReason, in.SourceRole, in.ID); err != nil {
			return rev, fmt.Errorf("update svitlo snapshot: %w", Translate(err))
		}
	} else {
		var other string
		err := tx.QueryRowContext(ctx, `SELECT id FROM snapshots WHERE source_id='svitlo' AND region_id=? AND operator_id=? AND queue_key=? AND date_label=?`, in.RegionID, in.OperatorID, in.QueueKey, in.DateLabel).Scan(&other)
		if err == nil {
			return rev, fmt.Errorf("svitlo snapshot %s conflicts with stored snapshot %s", in.ID, other)
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return rev, fmt.Errorf("check svitlo snapshot scope: %w", Translate(err))
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO snapshots(id,source_id,region_id,operator_id,queue_key,date_label,publication_state,fetched_at,published_at,has_published_at,first_observed_at,payload_version,canonical_digest,offset_mismatch,stale,unavailable_reason,source_role) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
			in.ID, "svitlo", in.RegionID, in.OperatorID, in.QueueKey, in.DateLabel, in.PublicationState,
			svitloTimeText(in.FetchedAt), publishedAt, hasPublished, svitloTimeText(in.FirstObservedAt),
			in.PayloadVersion, in.CanonicalDigest, boolInt(in.OffsetMismatch), boolInt(in.Stale), in.UnavailableReason, in.SourceRole); err != nil {
			return rev, fmt.Errorf("store svitlo snapshot: %w", Translate(err))
		}
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM intervals WHERE snapshot_id=?`, in.ID); err != nil {
		return rev, fmt.Errorf("reconcile svitlo intervals: %w", Translate(err))
	}
	for _, iv := range intervals {
		if _, err := tx.ExecContext(ctx, `INSERT INTO intervals(snapshot_id,interval_id,queue_key,date_label,start_utc,end_utc,certainty) VALUES(?,?,?,?,?,?,?)`,
			in.ID, iv.ID, iv.QueueKey, iv.DateLabel, svitloTimeText(iv.Start), svitloTimeText(iv.End), iv.Certainty); err != nil {
			return rev, fmt.Errorf("store svitlo interval: %w", Translate(err))
		}
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO svitlo_snapshot_coverage(snapshot_id,coverage_version,coverage_digest,atoms_json) VALUES(?,?,?,?) ON CONFLICT(snapshot_id) DO UPDATE SET coverage_version=excluded.coverage_version,coverage_digest=excluded.coverage_digest,atoms_json=excluded.atoms_json`,
		in.ID, SvitloCoverageVersion, coverageDigest, atomsJSON); err != nil {
		return rev, fmt.Errorf("store svitlo coverage: %w", Translate(err))
	}
	endpointID, resolved, err := resolveSvitloSnapshotEndpointTx(ctx, tx, in.RegionID, in.OperatorID, in.QueueKey, in.EndpointID)
	if err != nil {
		return rev, err
	}
	if resolved {
		if _, err := RecordSvitloFirstObservedTx(ctx, tx, SvitloFirstObservationKey{
			RegionID: in.RegionID, OperatorID: in.OperatorID, EndpointID: endpointID,
			QueueKey: in.QueueKey, DateLabel: in.DateLabel, Digest: in.CanonicalDigest,
		}, in.FetchedAt); err != nil {
			return rev, err
		}
	}
	return recordSvitloPublicationRevisionTx(ctx, tx, in.ID, coverageDigest, endpointID)
}

type svitloRowQuerier interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

func svitloObservationSourceID(endpointID string) string {
	return "svitlo:" + endpointID
}

func validateSvitloFirstObservationKey(key SvitloFirstObservationKey) error {
	if key.RegionID == "" || key.OperatorID == "" || key.QueueKey == "" || key.Digest == "" || len(key.Digest) > 256 ||
		len(key.DateLabel) != 10 || key.EndpointID == "" || len(key.EndpointID) > 64 || strings.TrimSpace(key.EndpointID) != key.EndpointID {
		return ErrSvitloObservation
	}
	if _, err := time.Parse("2006-01-02", key.DateLabel); err != nil {
		return ErrSvitloObservation
	}
	return nil
}

func readSvitloFirstObserved(ctx context.Context, q svitloRowQuerier, key SvitloFirstObservationKey) (time.Time, bool, error) {
	if err := validateSvitloFirstObservationKey(key); err != nil {
		return time.Time{}, false, err
	}
	var first string
	err := q.QueryRowContext(ctx, `SELECT first_observed_at FROM snapshot_observations WHERE source_id=? AND region_id=? AND operator_id=? AND queue_key=? AND date_label=? AND digest=?`,
		svitloObservationSourceID(key.EndpointID), key.RegionID, key.OperatorID, key.QueueKey, key.DateLabel, key.Digest).Scan(&first)
	if errors.Is(err, sql.ErrNoRows) {
		return time.Time{}, false, nil
	}
	if err != nil {
		return time.Time{}, false, fmt.Errorf("read svitlo first observed: %w", Translate(err))
	}
	parsed, err := parseSvitloTime(first)
	if err != nil {
		return time.Time{}, false, fmt.Errorf("read svitlo first observed time: %w", err)
	}
	return parsed, true, nil
}

// ReadSvitloFirstObserved reads the earliest durable observation time for the
// exact Svitlo scope and canonical digest.
func ReadSvitloFirstObserved(ctx context.Context, db *sql.DB, key SvitloFirstObservationKey) (time.Time, bool, error) {
	return readSvitloFirstObserved(ctx, db, key)
}

// ReadSvitloFirstObservedTx reads the earliest durable observation time inside
// the caller's transaction.
func ReadSvitloFirstObservedTx(ctx context.Context, tx *sql.Tx, key SvitloFirstObservationKey) (time.Time, bool, error) {
	return readSvitloFirstObserved(ctx, tx, key)
}

// RecordSvitloFirstObserved atomically records an observation time for the
// exact Svitlo scope and canonical digest, keeping the earliest recorded time.
func RecordSvitloFirstObserved(ctx context.Context, db *sql.DB, key SvitloFirstObservationKey, observedAt time.Time) (time.Time, error) {
	var earliest time.Time
	err := WithTx(ctx, db, func(tx *sql.Tx) error {
		var err error
		earliest, err = RecordSvitloFirstObservedTx(ctx, tx, key, observedAt)
		return err
	})
	if err != nil {
		return time.Time{}, err
	}
	return earliest, nil
}

// RecordSvitloFirstObservedTx records an observation time inside the caller's
// transaction, keeping the earliest recorded time for the exact digest.
func RecordSvitloFirstObservedTx(ctx context.Context, tx *sql.Tx, key SvitloFirstObservationKey, observedAt time.Time) (time.Time, error) {
	if err := validateSvitloFirstObservationKey(key); err != nil {
		return time.Time{}, err
	}
	if observedAt.IsZero() {
		return time.Time{}, ErrSvitloObservation
	}
	if _, err := tx.ExecContext(ctx, `
INSERT INTO snapshot_observations(source_id,region_id,operator_id,queue_key,date_label,digest,first_observed_at)
VALUES(?,?,?,?,?,?,?)
ON CONFLICT(source_id,region_id,operator_id,queue_key,date_label,digest) DO UPDATE SET
 first_observed_at=CASE
  WHEN julianday(excluded.first_observed_at)<julianday(snapshot_observations.first_observed_at)
  THEN excluded.first_observed_at ELSE snapshot_observations.first_observed_at END`,
		svitloObservationSourceID(key.EndpointID), key.RegionID, key.OperatorID, key.QueueKey, key.DateLabel, key.Digest, svitloTimeText(observedAt)); err != nil {
		return time.Time{}, fmt.Errorf("record svitlo first observed: %w", Translate(err))
	}
	earliest, present, err := readSvitloFirstObserved(ctx, tx, key)
	if err != nil {
		return time.Time{}, err
	}
	if !present {
		return time.Time{}, ErrSvitloObservation
	}
	return earliest, nil
}

func resolveSvitloSnapshotEndpointTx(ctx context.Context, tx *sql.Tx, region, operator, queue, explicit string) (string, bool, error) {
	if explicit != "" {
		return explicit, true, nil
	}
	var endpoint string
	err := tx.QueryRowContext(ctx, `SELECT b.endpoint_id FROM svitlo_route_bindings b JOIN svitlo_authorization_head h ON h.generation=b.generation WHERE b.region_id=? AND b.operator_id=? AND b.queue_key=?`,
		region, operator, queue).Scan(&endpoint)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("resolve svitlo snapshot endpoint: %w", Translate(err))
	}
	return endpoint, true, nil
}

func svitloSnapshotFirstObservedTx(ctx context.Context, tx *sql.Tx, snapshotID, endpointID string) (time.Time, bool, error) {
	if endpointID == "" {
		return time.Time{}, false, nil
	}
	var region, operator, queue, dateLabel, digest string
	if err := tx.QueryRowContext(ctx, `SELECT region_id,operator_id,queue_key,date_label,canonical_digest FROM snapshots WHERE id=?`, snapshotID).Scan(&region, &operator, &queue, &dateLabel, &digest); err != nil {
		return time.Time{}, false, fmt.Errorf("read svitlo snapshot observation scope: %w", Translate(err))
	}
	return readSvitloFirstObserved(ctx, tx, SvitloFirstObservationKey{
		RegionID: region, OperatorID: operator, EndpointID: endpointID,
		QueueKey: queue, DateLabel: dateLabel, Digest: digest,
	})
}

func recordSvitloPublicationRevisionTx(ctx context.Context, tx *sql.Tx, snapshotID, coverageDigest, endpointID string) (PublicationRevision, error) {
	var state, windows, fetchedAt string
	var stale int
	var identicalSeq sql.NullInt64
	if err := tx.QueryRowContext(ctx, `
WITH current_windows AS (
 SELECT interval_id,start_utc,end_utc,certainty FROM intervals WHERE snapshot_id=?
), publication AS (
 SELECT s.*,
  (SELECT json_group_array(json_object('start',start_utc,'end',end_utc,'certainty',certainty,'id',interval_id))
   FROM (SELECT * FROM current_windows ORDER BY start_utc,end_utc,certainty,interval_id)
  ) AS windows,
  (SELECT json_group_array(json_object('start',start_utc,'end',end_utc,'certainty',certainty))
   FROM (SELECT DISTINCT start_utc,end_utc,certainty FROM current_windows ORDER BY start_utc,end_utc,certainty)
  ) AS semantic_windows
 FROM snapshots s WHERE s.id=?
), latest AS (
 SELECT j.* FROM publication_journal j, publication p
 WHERE j.source=p.source_id AND j.region=p.region_id AND j.operator=p.operator_id AND j.queue=p.queue_key AND j.date_label=p.date_label
 ORDER BY j.seq DESC LIMIT 1
)
SELECT p.publication_state,p.windows,p.fetched_at,p.stale,
 CASE WHEN l.seq IS NOT NULL AND l.state=p.publication_state AND l.unavailable_reason=p.unavailable_reason
  AND p.semantic_windows=(
   SELECT json_group_array(json_object('start',start_utc,'end',end_utc,'certainty',certainty))
   FROM (
    SELECT DISTINCT json_extract(value,'$.start') AS start_utc,json_extract(value,'$.end') AS end_utc,
           json_extract(value,'$.certainty') AS certainty
    FROM json_each(l.intervals_json)
    ORDER BY start_utc,end_utc,certainty
   )
  )
  AND COALESCE((SELECT coverage_digest FROM svitlo_journal_coverage WHERE journal_seq=l.seq),'')=?
 THEN l.seq END
FROM publication p LEFT JOIN latest l ON 1=1`, snapshotID, snapshotID, coverageDigest).Scan(&state, &windows, &fetchedAt, &stale, &identicalSeq); err != nil {
		return PublicationRevision{}, fmt.Errorf("read svitlo publication: %w", Translate(err))
	}
	if identicalSeq.Valid {
		if _, err := tx.ExecContext(ctx, `UPDATE publication_journal SET fetched_at=?,last_seen_at=?,stale=? WHERE seq=?`, fetchedAt, fetchedAt, stale, identicalSeq.Int64); err != nil {
			return PublicationRevision{}, fmt.Errorf("refresh svitlo publication: %w", Translate(err))
		}
		var version int64
		if err := tx.QueryRowContext(ctx, `SELECT mutation_version FROM publication_journal WHERE seq=?`, identicalSeq.Int64).Scan(&version); err != nil {
			return PublicationRevision{}, fmt.Errorf("read svitlo journal version: %w", Translate(err))
		}
		return PublicationRevision{Seq: identicalSeq.Int64, Version: version}, nil
	}
	createdAt := fetchedAt
	if first, present, err := svitloSnapshotFirstObservedTx(ctx, tx, snapshotID, endpointID); err != nil {
		return PublicationRevision{}, err
	} else if present {
		createdAt = svitloTimeText(first)
	}
	result, err := tx.ExecContext(ctx, `
INSERT INTO publication_journal(source,region,operator,queue,date_label,state,stale,intervals_json,digest,fetched_at,published_at,last_seen_at,created_at,unavailable_reason)
SELECT source_id,region_id,operator_id,queue_key,date_label,?,stale,?,canonical_digest,fetched_at,published_at,fetched_at,?,unavailable_reason
FROM snapshots WHERE id=?`, state, windows, createdAt, snapshotID)
	if err != nil {
		return PublicationRevision{}, fmt.Errorf("append svitlo publication: %w", Translate(err))
	}
	seq, err := result.LastInsertId()
	if err != nil {
		return PublicationRevision{}, fmt.Errorf("identify svitlo publication: %w", Translate(err))
	}
	return PublicationRevision{Seq: seq, Version: 1, Appended: true}, nil
}

// ReadSvitloSnapshotCoverage reads and verifies coverage for a snapshot.
// Legacy non-Svitlo snapshots without coverage return present=false, nil.
// Svitlo snapshots without coverage fail with ErrSvitloCoverageMissing.
func ReadSvitloSnapshotCoverage(ctx context.Context, db *sql.DB, snapshotID string) (out SvitloCoverage, present bool, err error) {
	var source string
	var version sql.NullInt64
	var digest, atoms sql.NullString
	err = db.QueryRowContext(ctx, `SELECT s.source_id,c.coverage_version,c.coverage_digest,c.atoms_json
FROM snapshots s LEFT JOIN svitlo_snapshot_coverage c ON c.snapshot_id=s.id WHERE s.id=?`, snapshotID).Scan(&source, &version, &digest, &atoms)
	if errors.Is(err, sql.ErrNoRows) {
		return out, false, Translate(err)
	}
	if err != nil {
		return out, false, fmt.Errorf("read snapshot coverage: %w", Translate(err))
	}
	if !version.Valid {
		if source == "svitlo" {
			return out, false, ErrSvitloCoverageMissing
		}
		return out, false, nil
	}
	out, err = ParseSvitloCoverage(int(version.Int64), digest.String, atoms.String)
	if err != nil {
		return SvitloCoverage{}, false, err
	}
	return out, true, nil
}
