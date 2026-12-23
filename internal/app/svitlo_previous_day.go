package app

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"energy-mk/internal/schedule/model"
	"energy-mk/internal/store"
)

// svitloPreviousDayFromObservation loads one previous-day publication bound to
// the exact current grant generation, policy revision, operator generation,
// endpoint and scope. Old-generation publications are invisible.
func (p *Pipeline) svitloPreviousDayFromObservation(ctx context.Context, reader appSQLReader,
	region, operator, queue, dateLabel string,
	grantGeneration, policyRevision, operatorGeneration int64, endpointID string) (*model.Snapshot, error) {
	var journalSeq int64
	var state, intervalsJSON, digest, fetched, created, unavailable string
	var published sql.NullString
	var stale int
	var coverageVersion int
	var coverageDigest, coverageAtoms string
	err := reader.QueryRowContext(ctx, `
SELECT p.journal_seq,p.state,p.stale,p.intervals_json,p.digest,p.fetched_at,p.published_at,
 p.created_at,p.unavailable_reason, c.coverage_version,c.coverage_digest,c.atoms_json
FROM svitlo_observations o
JOIN svitlo_observation_publication_snapshots p ON p.observation_id=o.id
JOIN svitlo_journal_coverage c ON c.journal_seq=p.journal_seq
WHERE o.grant_generation=? AND o.region_id=? AND o.operator_id=? AND o.endpoint_id=?
 AND o.policy_revision=? AND o.operator_generation=?
 AND p.source='svitlo' AND p.region=? AND p.operator=? AND p.queue=? AND p.date_label=?
ORDER BY o.observed_at DESC,p.journal_seq DESC LIMIT 1`,
		grantGeneration, region, operator, endpointID, policyRevision, operatorGeneration,
		region, operator, queue, dateLabel).
		Scan(&journalSeq, &state, &stale, &intervalsJSON, &digest, &fetched, &published,
			&created, &unavailable, &coverageVersion, &coverageDigest, &coverageAtoms)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("app: read svitlo previous-day observation: %w", store.Translate(err))
	}
	if stale == 1 || !store.UnavailableReasonEligible(unavailable) ||
		(model.PublicationState(state) != model.StateScheduled && model.PublicationState(state) != model.StateNoScheduledOutages) {
		return nil, nil
	}
	coverage, err := store.ParseSvitloCoverage(coverageVersion, coverageDigest, coverageAtoms)
	if err != nil {
		return nil, fmt.Errorf("app: parse svitlo previous-day coverage: %w", err)
	}
	scope := store.BatchScope{
		Source: "svitlo", Region: model.RegionID(region), Operator: model.OperatorID(operator),
		Queue: model.QueueKey(queue), DateLabel: dateLabel,
	}
	intervals, err := store.DecodeJournalWindows(intervalsJSON, scope)
	if err != nil {
		return nil, fmt.Errorf("app: decode svitlo previous-day intervals: %w", err)
	}
	if model.PublicationState(state) != model.StateScheduled {
		intervals = nil
	}
	snapshot := model.Snapshot{
		ID: fmt.Sprintf("journal-%d", journalSeq), Source: "svitlo",
		Region: model.RegionID(region), Operator: model.OperatorID(operator),
		Queue: model.QueueKey(queue), DateLabel: dateLabel,
		State: model.PublicationState(state), Intervals: intervals,
		UnavailableReason: unavailable, Coverage: storeCoverageModel(coverage),
		Provenance: model.Provenance{
			Source: "svitlo", PayloadVersion: "journal", Digest: digest,
			FetchedAt: parseTime(fetched), FirstObservedAt: parseTime(created),
			HasPublishedAt: published.Valid,
		},
	}
	if published.Valid {
		snapshot.Provenance.PublishedAt = parseTime(published.String)
	}
	return &snapshot, nil
}

// loadPreviousDaySnapshot routes Svitlo previous-day evidence through the
// gated, generation-bound selection while preserving other sources' existing
// previous-day contract.
func (p *Pipeline) loadPreviousDaySnapshot(ctx context.Context, reader appSQLReader, today model.Snapshot) (*model.Snapshot, error) {
	if today.Source == "svitlo" {
		if p == nil {
			return nil, nil
		}
		return p.loadSelectedSvitloPreviousDay(ctx, reader, today)
	}
	return PreviousDayDigestSnapshot(ctx, reader, store.BatchScope{
		Source: today.Source, Region: today.Region, Operator: today.Operator,
		Queue: today.Queue, DateLabel: today.DateLabel,
	}, today)
}

// loadSelectedSvitloPreviousDay binds the previous-day coverage used by
// commands, alerts and delivery to the currently authorized selection's exact
// grant generation, policy revision, operator generation, endpoint and scope.
func (p *Pipeline) loadSelectedSvitloPreviousDay(ctx context.Context, reader appSQLReader, today model.Snapshot) (*model.Snapshot, error) {
	allowed, generation := svitloReadGateFromContext(ctx)
	if !allowed || generation <= 0 {
		return nil, nil
	}
	label, ok := previousKyivDateLabel(today.DateLabel)
	if !ok {
		return nil, nil
	}
	var grantGeneration, policyRevision, operatorGeneration int64
	var endpointID string
	err := reader.QueryRowContext(ctx, `
SELECT s.grant_generation,s.policy_revision,s.authority_generation,s.endpoint_id
FROM current_schedule_selection s
WHERE s.region_id=? AND s.operator_id=? AND s.selection_kind='reserved_fallback'
 AND s.grant_generation=?
ORDER BY s.journal_seq DESC LIMIT 1`,
		string(today.Region), string(today.Operator), generation).
		Scan(&grantGeneration, &policyRevision, &operatorGeneration, &endpointID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("app: read selected svitlo scope generation: %w", store.Translate(err))
	}
	return p.svitloPreviousDayFromObservation(ctx, reader,
		string(today.Region), string(today.Operator), string(today.Queue), label,
		grantGeneration, policyRevision, operatorGeneration, endpointID)
}

var _ = time.Time{}
