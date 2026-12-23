package app

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source/ranok"
	"energy-mk/internal/store"
)

// operatorActivationLookupQuery reads one activation row without evaluating the
// current_operator_observation view; eligibility is evaluated in the single
// observation/publication read below so the command path keeps one indexed
// snapshot-table query.
const operatorActivationLookupQuery = `SELECT source_id,endpoint_id,epoch,generation,observation_id FROM operator_activation WHERE region_id=? AND operator_id=?`

// operatorObservationQuery returns one observation row plus its requested
// publications and the same eligibility verdict as current_operator_observation.
// The view nests authority_regional_bindings, whose UNION is not pushed down by
// the planner; this direct equivalent preserves every view condition including
// the dynamic DnEM queue_mappings branch.
func operatorObservationQuery(queueFilter string) string {
	query := `WITH eligible AS (
 SELECT o.observed_at,o.region_id,o.operator_id,o.source_id,o.endpoint_id,o.generation,o.epoch,
 CASE WHEN EXISTS (SELECT 1 FROM operator_observation_seals seal WHERE seal.observation_id=o.id)
  AND EXISTS (SELECT 1 FROM operator_observation_publications op WHERE op.observation_id=o.id)
  AND NOT EXISTS (
   SELECT 1 FROM operator_observation_publications op
   LEFT JOIN operator_observation_publication_snapshots s ON (s.observation_id,s.journal_seq)=(op.observation_id,op.journal_seq)
   LEFT JOIN operator_observations o2 ON o2.id=op.observation_id AND (o2.region_id,o2.operator_id,o2.source_id,o2.endpoint_id,o2.generation,o2.epoch)=(o.region_id,o.operator_id,o.source_id,o.endpoint_id,o.generation,o.epoch)
   WHERE op.observation_id=o.id AND (
    s.observation_id IS NULL OR s.stale<>0 OR o2.id IS NULL
    OR (s.region,s.operator,s.source) IS NOT (o2.region_id,o2.operator_id,o2.source_id)
    OR s.date_label=''
    OR NOT (
     EXISTS (SELECT 1 FROM approved_regional_bindings b WHERE b.source_id=o2.source_id AND b.region_id=o2.region_id AND b.operator_id=o2.operator_id AND b.endpoint_id=o2.endpoint_id AND b.queue_key=s.queue)
     OR EXISTS (SELECT 1 FROM queue_mappings m JOIN approved_regional_routes rr ON (rr.source_id,rr.region_id,rr.operator_id,rr.endpoint_id)=('miyinvertor','dnipro','dnem','dnipro')
      WHERE (m.source_id,m.region_id,m.operator_id)=('miyinvertor','dnipro','dnem')
       AND o2.source_id='miyinvertor' AND o2.region_id='dnipro' AND o2.operator_id='dnem' AND o2.endpoint_id='dnipro'
       AND m.external_id=m.queue_key AND m.queue_key=s.queue AND m.verified_at IS NOT NULL
       AND length(m.queue_key) BETWEEN 3 AND 32 AND m.queue_key NOT GLOB '*[^0-9.]*'
       AND instr(m.queue_key,'.')>1 AND instr(m.queue_key,'.')<length(m.queue_key)
       AND instr(substr(m.queue_key,instr(m.queue_key,'.')+1),'.')=0)
    )
   )
  )
 THEN 1 ELSE 0 END AS eligible
 FROM operator_observations o
 WHERE o.id=?
)
SELECT e.observed_at,e.region_id,e.operator_id,e.source_id,e.endpoint_id,e.generation,e.epoch,e.eligible,
 p.journal_seq,p.source,p.region,p.operator,p.queue,p.date_label,p.state,p.stale,p.intervals_json,p.digest,p.fetched_at,p.published_at,p.last_seen_at,p.created_at,p.unavailable_reason
FROM eligible e
LEFT JOIN (
 SELECT journal_seq,source,region,operator,queue,date_label,state,stale,intervals_json,digest,fetched_at,published_at,last_seen_at,created_at,unavailable_reason
 FROM operator_observation_publication_snapshots
 WHERE observation_id=?`
	if queueFilter != "" {
		query += ` AND queue=?`
	}
	query += `
 ORDER BY journal_seq
) p ON 1=1
ORDER BY p.journal_seq`
	return query
}

// readOperatorAuthorityAny reads the same authority contract through a caller's
// transaction or connection. The public store reader is reused for *sql.DB.
// When queue is supplied, publication reads are restricted to that exact queue;
// an omitted or empty queue preserves the all-publication contract.
func readOperatorAuthorityAny(ctx context.Context, reader appSQLReader, region, operator string, queue ...string) (a store.OperatorAuthority, err error) {
	queueFilter := ""
	if len(queue) > 0 {
		queueFilter = queue[0]
	}
	if db, ok := reader.(*sql.DB); ok {
		a, err = store.ReadOperatorAuthority(ctx, db, region, operator)
		if err != nil {
			return a, err
		}
		if a.Activation != nil && a.Activation.Eligible && a.Observation != nil {
			filterAuthorityQueue(&a, queueFilter)
			return a, nil
		}
		return readReservedSvitloAuthority(ctx, db, region, operator, queueFilter, a)
	}
	a.RegionID, a.OperatorID = region, operator
	err = reader.QueryRowContext(ctx, `SELECT r.enabled,v.revision,p.generation FROM regions r JOIN regional_policy_revision v ON v.region_id=r.id JOIN operator_policy p ON p.region_id=r.id WHERE r.id=? AND p.operator_id=?`, region, operator).Scan(&a.Enabled, &a.Revision, &a.Generation)
	if errors.Is(err, sql.ErrNoRows) {
		return store.OperatorAuthority{}, store.ErrUnsupportedRegionalPolicy
	}
	if err != nil {
		return store.OperatorAuthority{}, fmt.Errorf("app: read operator authority: %w", store.Translate(err))
	}
	rows, err := reader.QueryContext(ctx, `SELECT source_id,endpoint_id,rank FROM operator_route_order WHERE region_id=? AND operator_id=? ORDER BY rank`, region, operator)
	if err != nil {
		return store.OperatorAuthority{}, fmt.Errorf("app: read operator routes: %w", store.Translate(err))
	}
	for rows.Next() {
		var r store.RegionalRoute
		var rank int
		if err = rows.Scan(&r.SourceID, &r.EndpointID, &rank); err != nil {
			break
		}
		if rank != len(a.Routes)+1 {
			err = store.ErrRegionalPolicy
			break
		}
		a.Routes = append(a.Routes, r)
	}
	if err == nil {
		err = rows.Err()
	}
	err = errors.Join(err, rows.Close())
	if err != nil {
		return store.OperatorAuthority{}, fmt.Errorf("app: read operator routes: %w", store.Translate(err))
	}
	if len(a.Routes) == 0 {
		return store.OperatorAuthority{}, store.ErrRegionalPolicy
	}
	var act store.RegionalActivation
	var observationID sql.NullString
	err = reader.QueryRowContext(ctx, operatorActivationLookupQuery, region, operator).Scan(&act.SourceID, &act.EndpointID, &act.Epoch, &act.Generation, &observationID)
	if errors.Is(err, sql.ErrNoRows) {
		return readReservedSvitloAuthority(ctx, reader, region, operator, queueFilter, a)
	}
	if err != nil {
		return store.OperatorAuthority{}, fmt.Errorf("app: read operator activation: %w", store.Translate(err))
	}
	act.ObservationID = observationID.String
	a.Activation = &act
	if !a.Enabled || act.Generation != a.Generation || act.ObservationID == "" {
		return readReservedSvitloAuthority(ctx, reader, region, operator, queueFilter, a)
	}
	observationArgs := []any{act.ObservationID, act.ObservationID}
	if queueFilter != "" {
		observationArgs = append(observationArgs, queueFilter)
	}
	rows, err = reader.QueryContext(ctx, operatorObservationQuery(queueFilter), observationArgs...)
	if err != nil {
		return store.OperatorAuthority{}, fmt.Errorf("app: read current publications: %w", store.Translate(err))
	}
	var (
		obs           *store.OperatorObservation
		observationOK bool
	)
	for rows.Next() {
		var (
			observedAt, obsRegion, obsOperator, obsSource, obsEndpoint string
			obsGeneration, obsEpoch                                    int64
			eligible                                                   int
			journalSeq, stale                                          sql.NullInt64
			pubSource, pubRegion, pubOperator, pubQueue                sql.NullString
			pubDateLabel, pubState, pubIntervals, pubDigest            sql.NullString
			pubFetchedAt, pubPublishedAt, pubLastSeen, pubCreatedAt    sql.NullString
			pubUnavailable                                             sql.NullString
		)
		if err = rows.Scan(&observedAt, &obsRegion, &obsOperator, &obsSource, &obsEndpoint, &obsGeneration, &obsEpoch, &eligible,
			&journalSeq, &pubSource, &pubRegion, &pubOperator, &pubQueue, &pubDateLabel, &pubState, &stale,
			&pubIntervals, &pubDigest, &pubFetchedAt, &pubPublishedAt, &pubLastSeen, &pubCreatedAt, &pubUnavailable); err != nil {
			break
		}
		if obs == nil {
			obs = &store.OperatorObservation{ID: act.ObservationID, ObservedAt: observedAt}
			observationOK = eligible == 1 &&
				obsRegion == region && obsOperator == operator &&
				obsSource == act.SourceID && obsEndpoint == act.EndpointID &&
				obsGeneration == act.Generation && obsEpoch == act.Epoch
		}
		if !journalSeq.Valid {
			continue
		}
		p := store.OperatorPublication{
			JournalSeq: journalSeq.Int64, Source: pubSource.String, Region: pubRegion.String,
			Operator: pubOperator.String, Queue: pubQueue.String, DateLabel: pubDateLabel.String,
			State: pubState.String, Stale: stale.Int64 != 0, IntervalsJSON: pubIntervals.String,
			Digest: pubDigest.String, FetchedAt: pubFetchedAt.String, PublishedAt: pubPublishedAt,
			LastSeenAt: pubLastSeen.String, CreatedAt: pubCreatedAt.String,
			UnavailableReason: pubUnavailable.String,
		}
		obs.PublicationSeqs = append(obs.PublicationSeqs, p.JournalSeq)
		obs.Publications = append(obs.Publications, p)
	}
	if err == nil {
		err = rows.Err()
	}
	err = errors.Join(err, rows.Close())
	if err != nil {
		return store.OperatorAuthority{}, fmt.Errorf("app: read current publications: %w", store.Translate(err))
	}
	if obs == nil || !observationOK {
		return readReservedSvitloAuthority(ctx, reader, region, operator, queueFilter, a)
	}
	act.Eligible = true
	a.Observation = obs
	return a, nil
}

// readReservedSvitloAuthority resolves one exact authorized reserved fallback
// selection from the migration-008 views when no higher live observation is
// current. The view already fences active grant, exact scope/binding, policy
// generation and higher-source absence; a missing row leaves live authority
// untouched.
func readReservedSvitloAuthority(ctx context.Context, reader appSQLReader, region, operator, queue string, a store.OperatorAuthority) (store.OperatorAuthority, error) {
	allowed, generation := svitloReadGateFromContext(ctx)
	if !allowed || generation <= 0 {
		return a, nil
	}
	selectionQuery := `
SELECT s.source_id,s.endpoint_id,s.policy_revision,s.authority_generation,s.observation_id,
 s.journal_seq,s.source_id,s.region_id,s.operator_id,s.queue,s.date_label,s.state,s.stale,s.intervals_json,
 s.digest,s.fetched_at,s.published_at,s.last_seen_at,s.created_at,s.unavailable_reason,
 act.epoch,o.observed_at
FROM current_schedule_selection s
JOIN svitlo_activation act ON act.region_id=s.region_id AND act.operator_id=s.operator_id
 AND act.observation_id=s.observation_id AND act.endpoint_id=s.endpoint_id AND act.grant_generation=s.grant_generation
JOIN svitlo_observations o ON o.id=s.observation_id
WHERE s.region_id=? AND s.operator_id=? AND s.selection_kind='reserved_fallback'
 AND s.grant_generation=?`
	selectionArgs := []any{region, operator, generation}
	if queue != "" {
		selectionQuery += ` AND s.queue=?`
		selectionArgs = append(selectionArgs, queue)
	}
	selectionQuery += ` ORDER BY s.journal_seq`
	rows, err := reader.QueryContext(ctx, selectionQuery, selectionArgs...)
	if err != nil {
		return store.OperatorAuthority{}, fmt.Errorf("app: read reserved svitlo selection: %w", store.Translate(err))
	}
	var (
		found                                                    bool
		sourceID, endpoint, observationID, observedAt, policyRev string
		authorityGen, epoch                                      int64
		obs                                                      *store.OperatorObservation
		act                                                      store.RegionalActivation
	)
	for rows.Next() {
		var journalSeq int64
		var pub store.OperatorPublication
		var stale int
		var published sql.NullString
		var policyRevision int64
		if err := rows.Scan(&sourceID, &endpoint, &policyRevision, &authorityGen, &observationID,
			&journalSeq, &pub.Source, &pub.Region, &pub.Operator, &pub.Queue, &pub.DateLabel,
			&pub.State, &stale, &pub.IntervalsJSON, &pub.Digest, &pub.FetchedAt, &published,
			&pub.LastSeenAt, &pub.CreatedAt, &pub.UnavailableReason, &epoch, &observedAt); err != nil {
			rows.Close()
			return store.OperatorAuthority{}, fmt.Errorf("app: scan reserved svitlo selection: %w", store.Translate(err))
		}
		_ = policyRev
		pub.JournalSeq = journalSeq
		pub.Stale = stale == 1
		pub.PublishedAt = published
		if obs == nil {
			obs = &store.OperatorObservation{ID: observationID, ObservedAt: observedAt}
		}
		obs.PublicationSeqs = append(obs.PublicationSeqs, pub.JournalSeq)
		obs.Publications = append(obs.Publications, pub)
		found = true
	}
	err = errors.Join(err, rows.Err(), rows.Close())
	if err != nil {
		return store.OperatorAuthority{}, fmt.Errorf("app: read reserved svitlo selection: %w", store.Translate(err))
	}
	if !found {
		return a, nil
	}
	act = store.RegionalActivation{
		SourceID: sourceID, EndpointID: endpoint, Epoch: epoch,
		Generation: authorityGen, ObservationID: observationID, Eligible: true,
	}
	a.Activation = &act
	a.Observation = obs
	return a, nil
}

// snapshotsFromOperatorAuthority projects only exact committed observation
// publications into the model snapshot surface. Staged snapshots/journal rows
// are invisible until their observation is linked to confirmed activation.
func snapshotsFromOperatorAuthority(a store.OperatorAuthority, region model.RegionID, operator model.OperatorID, queue model.QueueKey) ([]model.Snapshot, error) {
	if !a.Enabled || a.Activation == nil || !a.Activation.Eligible || a.Observation == nil {
		return nil, nil
	}
	out := make([]model.Snapshot, 0, len(a.Observation.Publications))
	for _, pub := range a.Observation.Publications {
		if region != "" && model.RegionID(pub.Region) != region {
			continue
		}
		if operator != "" && model.OperatorID(pub.Operator) != operator {
			continue
		}
		if queue != "" && model.QueueKey(pub.Queue) != queue {
			continue
		}
		scope := store.BatchScope{
			Source: model.SourceID(pub.Source), Region: model.RegionID(pub.Region),
			Operator: model.OperatorID(pub.Operator), Queue: model.QueueKey(pub.Queue), DateLabel: pub.DateLabel,
		}
		intervals, err := store.DecodeJournalWindows(pub.IntervalsJSON, scope)
		if err != nil {
			return nil, err
		}
		if model.PublicationState(pub.State) != model.StateScheduled {
			intervals = nil
		}
		snapshot := model.Snapshot{
			ID:                fmt.Sprintf("journal-%d", pub.JournalSeq),
			Source:            model.SourceID(pub.Source),
			Region:            model.RegionID(pub.Region),
			Operator:          model.OperatorID(pub.Operator),
			Queue:             model.QueueKey(pub.Queue),
			DateLabel:         pub.DateLabel,
			State:             model.PublicationState(pub.State),
			Intervals:         intervals,
			Stale:             pub.Stale,
			UnavailableReason: pub.UnavailableReason,
			Provenance: model.Provenance{
				Source:          pub.Source,
				PayloadVersion:  "journal",
				Digest:          pub.Digest,
				FetchedAt:       parseTime(pub.FetchedAt),
				FirstObservedAt: parseTime(pub.CreatedAt),
				HasPublishedAt:  pub.PublishedAt.Valid,
			},
		}
		if pub.PublishedAt.Valid {
			snapshot.Provenance.PublishedAt = parseTime(pub.PublishedAt.String)
		}
		out = append(out, snapshot)
	}
	return out, nil
}

// filterAuthorityQueue narrows an already-read authority observation to one
// exact queue while keeping publication revisions aligned with their rows.
func filterAuthorityQueue(a *store.OperatorAuthority, queue string) {
	if queue == "" || a == nil || a.Observation == nil {
		return
	}
	publications := make([]store.OperatorPublication, 0, len(a.Observation.Publications))
	seqs := make([]int64, 0, len(a.Observation.Publications))
	for _, pub := range a.Observation.Publications {
		if pub.Queue != queue {
			continue
		}
		publications = append(publications, pub)
		seqs = append(seqs, pub.JournalSeq)
	}
	a.Observation.Publications = publications
	a.Observation.PublicationSeqs = seqs
}

// loadAuthoritySnapshots reads current snapshots for the requested scope from
// durable operator observations. Missing or ineligible operator authority
// yields no current snapshot for that operator.
func (p *Pipeline) loadAuthoritySnapshots(ctx context.Context, reader appSQLReader, region model.RegionID, operator model.OperatorID, queue model.QueueKey) ([]model.Snapshot, error) {
	type scopeKey struct{ region, operator string }
	scopes := make([]scopeKey, 0)
	if operator != "" && region != "" {
		scopes = append(scopes, scopeKey{string(region), string(operator)})
	} else {
		query := `SELECT DISTINCT region_id, operator_id FROM operator_policy`
		args := []any{}
		if region != "" {
			query += ` WHERE region_id=?`
			args = append(args, string(region))
		}
		if operator != "" {
			query += ` WHERE operator_id=?`
			args = append(args, string(operator))
		}
		query += ` ORDER BY region_id, operator_id`
		rows, err := reader.QueryContext(ctx, query, args...)
		if err != nil {
			return nil, fmt.Errorf("app: list operator scopes: %w", store.Translate(err))
		}
		for rows.Next() {
			var r, o string
			if err = rows.Scan(&r, &o); err != nil {
				rows.Close()
				return nil, fmt.Errorf("app: scan operator scope: %w", err)
			}
			scopes = append(scopes, scopeKey{r, o})
		}
		if err = rows.Err(); err != nil {
			rows.Close()
			return nil, fmt.Errorf("app: list operator scopes: %w", err)
		}
		if err = rows.Close(); err != nil {
			return nil, err
		}
	}
	var snapshots []model.Snapshot
	for _, scope := range scopes {
		authority, err := readOperatorAuthorityAny(ctx, reader, scope.region, scope.operator, string(queue))
		if errors.Is(err, store.ErrUnsupportedRegionalPolicy) {
			continue
		}
		if err != nil {
			return nil, err
		}
		projected, err := snapshotsFromOperatorAuthority(authority, region, operator, queue)
		if err != nil {
			return nil, err
		}
		if authority.Activation != nil && authority.Activation.Eligible && authority.Activation.SourceID == "svitlo" {
			if err := attachSvitloJournalCoverage(ctx, reader, projected); err != nil {
				return nil, err
			}
		}
		snapshots = append(snapshots, projected...)
	}
	return snapshots, nil
}

// applyCurrentFreshnessAuthority recomputes freshness from the exact source
// health of each snapshot's operator/source scope.
func (p *Pipeline) applyCurrentFreshnessAuthority(ctx context.Context, reader appSQLReader, snapshots []model.Snapshot) error {
	if len(snapshots) == 0 {
		return nil
	}
	now := p.clock.Now().UTC()
	type scopeKey struct{ source, region, operator string }
	verdicts := make(map[scopeKey]ranokFreshness)
	for index := range snapshots {
		snapshot := &snapshots[index]
		if snapshot.Source == "svitlo" {
			freshness, _, err := svitloHealthFreshness(ctx, reader, string(snapshot.Region), string(snapshot.Operator), now, p.thresholds)
			if err != nil {
				return err
			}
			snapshot.Stale = freshness.Stale(*snapshot)
			continue
		}
		key := scopeKey{string(snapshot.Source), string(snapshot.Region), string(snapshot.Operator)}
		verdict, ok := verdicts[key]
		if !ok {
			var lastSuccess sql.NullString
			var incompatible int
			err := reader.QueryRowContext(ctx, `SELECT last_success_at, incompatible FROM source_health WHERE source_id=? AND region_id=? AND operator_id=?`,
				key.source, key.region, key.operator).Scan(&lastSuccess, &incompatible)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return fmt.Errorf("app: read source health for freshness: %w", store.Translate(err))
			}
			verdict = ranokFreshness{incompatible: incompatible, lastSuccess: lastSuccess}
			verdicts[key] = verdict
		}
		freshness := freshnessForHealth(now, p.thresholds, verdict)
		snapshot.Stale = freshness.Stale(*snapshot)
	}
	return nil
}

func attachSvitloJournalCoverage(ctx context.Context, reader appSQLReader, snapshots []model.Snapshot) error {
	for i := range snapshots {
		if snapshots[i].Source != "svitlo" {
			continue
		}
		var seq int64
		if _, err := fmt.Sscanf(snapshots[i].ID, "journal-%d", &seq); err != nil {
			return store.ErrSvitloCoverageMissing
		}
		var version int
		var digest, atoms string
		err := reader.QueryRowContext(ctx, `SELECT coverage_version,coverage_digest,atoms_json FROM svitlo_journal_coverage WHERE journal_seq=?`, seq).
			Scan(&version, &digest, &atoms)
		if errors.Is(err, sql.ErrNoRows) {
			return store.ErrSvitloCoverageMissing
		}
		if err != nil {
			return fmt.Errorf("app: read svitlo journal coverage: %w", store.Translate(err))
		}
		cov, err := store.ParseSvitloCoverage(version, digest, atoms)
		if err != nil {
			return err
		}
		snapshots[i].Coverage = storeCoverageModel(cov)
		if err := snapshots[i].Coverage.Validate(); err != nil {
			return fmt.Errorf("app: selected coverage: %w", err)
		}
	}
	return nil
}

type ranokFreshness struct {
	incompatible int
	lastSuccess  sql.NullString
}

func freshnessForHealth(now time.Time, thresholds ranok.Thresholds, health ranokFreshness) ranok.Freshness {
	verdict := ranok.Freshness{Now: now, Thresholds: thresholds}
	if health.incompatible == 0 && health.lastSuccess.Valid && health.lastSuccess.String != "" {
		verdict.LastSuccessAt = parseTime(health.lastSuccess.String)
		verdict.HasLastSuccess = !verdict.LastSuccessAt.IsZero()
	}
	return verdict
}

var _ = time.Time{}
