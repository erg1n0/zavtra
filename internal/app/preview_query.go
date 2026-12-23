package app

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source/offenergy"
	"energy-mk/internal/source/ranok"
	"energy-mk/internal/store"
)

// previewRow is the complete input to one preview read. Every field is
// returned by the single SELECT in loadPreviewState; no follow-up query is
// issued after it.
type previewRow struct {
	RegionName sql.NullString

	AuthorityJSON sql.NullString
	RoutesJSON    string
	ObservedAt    sql.NullString
	Publications  string
	Health        string

	EpisodeJSON  sql.NullString
	ClearJSON    sql.NullString
	GAVObserved  sql.NullString
	SGAVObserved sql.NullString

	DigestPrimary  sql.NullString
	DigestPrevious sql.NullString
}

type previewAuthorityJSON struct {
	Enabled              int     `json:"enabled"`
	Revision             int64   `json:"revision"`
	Generation           int64   `json:"generation"`
	ActivationSource     *string `json:"activation_source"`
	ActivationEndpoint   *string `json:"activation_endpoint"`
	Epoch                *int64  `json:"epoch"`
	ActivationGeneration *int64  `json:"activation_generation"`
	ObservationID        *string `json:"observation_id"`
	Eligible             int     `json:"eligible"`
}

type previewRouteJSON struct {
	SourceID   string `json:"source_id"`
	EndpointID string `json:"endpoint_id"`
	Rank       int    `json:"rank"`
}

type previewPublicationJSON struct {
	JournalSeq        int64   `json:"journal_seq"`
	Source            string  `json:"source"`
	Region            string  `json:"region"`
	Operator          string  `json:"operator"`
	Queue             string  `json:"queue"`
	DateLabel         string  `json:"date_label"`
	State             string  `json:"state"`
	Stale             int     `json:"stale"`
	IntervalsJSON     string  `json:"intervals_json"`
	Digest            string  `json:"digest"`
	FetchedAt         string  `json:"fetched_at"`
	PublishedAt       *string `json:"published_at"`
	LastSeenAt        string  `json:"last_seen_at"`
	CreatedAt         string  `json:"created_at"`
	UnavailableReason string  `json:"unavailable_reason"`
}

type previewHealthJSON struct {
	Source       string  `json:"source"`
	LastSuccess  *string `json:"last_success_at"`
	Incompatible int     `json:"incompatible"`
	Stale        int     `json:"stale"`
	Failures     int     `json:"failures"`
	ExpiresAt    string  `json:"expires_at"`
}

type previewEpisodeJSON struct {
	State          string `json:"state"`
	EpisodeID      string `json:"episode_id"`
	EvidenceDigest string `json:"evidence_digest"`
	UpdatedAt      string `json:"updated_at"`
}

type previewClearJSON struct {
	EvidenceDigest string `json:"evidence_digest"`
	GAVDigest      string `json:"gav_digest"`
	SGAVDigest     string `json:"sgav_digest"`
}

type previewIntervalJSON struct {
	ID        string `json:"interval_id"`
	Queue     string `json:"queue_key"`
	DateLabel string `json:"date_label"`
	Start     string `json:"start_utc"`
	End       string `json:"end_utc"`
	Certainty string `json:"certainty"`
}

type previewDigestSnapshotJSON struct {
	ID                string                `json:"id"`
	Source            string                `json:"source_id"`
	Region            string                `json:"region_id"`
	Operator          string                `json:"operator_id"`
	Queue             string                `json:"queue_key"`
	DateLabel         string                `json:"date_label"`
	State             string                `json:"publication_state"`
	FetchedAt         string                `json:"fetched_at"`
	PublishedAt       *string               `json:"published_at"`
	HasPublishedAt    int                   `json:"has_published_at"`
	FirstObservedAt   string                `json:"first_observed_at"`
	PayloadVersion    string                `json:"payload_version"`
	Digest            string                `json:"canonical_digest"`
	OffsetMismatch    int                   `json:"offset_mismatch"`
	Stale             int                   `json:"stale"`
	UnavailableReason string                `json:"unavailable_reason"`
	Intervals         []previewIntervalJSON `json:"intervals"`
}

// previewState is the decoded result of the single read. Legacy contains the
// digest surfaces read from the legacy snapshots table for the requested mode;
// they are never substituted into Snapshots.
type previewState struct {
	Snapshots      []model.Snapshot
	RegionName     string
	Emergency      alert.EmergencyEvidence
	Primary        *model.Snapshot
	DigestPrimary  *model.Snapshot
	DigestPrevious *model.Snapshot
	FetchedAt      time.Time
	Now            time.Time
	Scope          previewScope
	// publications are the immutable publications of the selected observation.
	// Digest inputs must match one of them exactly; a newer mutable row is not
	// authority until an observation commits it.
	publications []previewPublicationJSON
}

type previewScope struct {
	Region   model.RegionID
	Operator model.OperatorID
	Queue    model.QueueKey
}

// previewSingleStatement is the only SELECT issued by LoadPreviewData. Its
// compound CTE gathers authority, routes, activation, observation publications,
// source health, emergency evidence and, for the digest mode, both legacy
// snapshot rows and their intervals in one statement so SQLite's statement
// snapshot applies to every input at once.
const previewSingleStatement = `
WITH
ep AS (
  SELECT state, episode_id, evidence_digest, updated_at
  FROM emergency_episodes
  WHERE source_id=? AND region_id=? AND operator_id=?
),
clear_ev AS (
  SELECT evidence_digest, gav_digest, sgav_digest
  FROM emergency_evidence e
  WHERE e.source_id=? AND e.region_id=? AND e.operator_id=? AND e.state='clear'
    AND (COALESCE((SELECT evidence_digest FROM ep),'')='' OR e.evidence_digest=(SELECT evidence_digest FROM ep))
  ORDER BY e.seq DESC LIMIT 1
),
gav_obs AS (
  SELECT MAX(last_observed_at) AS observed_at FROM snapshot_observations
  WHERE source_id=? AND region_id=? AND operator_id=? AND queue_key=?
    AND digest=(SELECT gav_digest FROM clear_ev)
),
sgav_obs AS (
  SELECT MAX(last_observed_at) AS observed_at FROM snapshot_observations
  WHERE source_id=? AND region_id=? AND operator_id=? AND queue_key=?
    AND digest=(SELECT sgav_digest FROM clear_ev)
),
sf AS (
  SELECT s.region_id,s.operator_id,s.source_id,s.endpoint_id,s.observation_id,s.authority_generation,s.policy_revision,s.grant_generation,s_act.epoch
  FROM current_schedule_selection s
  JOIN svitlo_activation s_act ON s_act.region_id=s.region_id AND s_act.operator_id=s.operator_id
   AND s_act.observation_id=s.observation_id AND s_act.endpoint_id=s.endpoint_id AND s_act.grant_generation=s.grant_generation
  WHERE s.selection_kind='reserved_fallback' AND s.grant_generation=?
   AND s.journal_seq=(SELECT MAX(x.journal_seq) FROM current_schedule_selection x
     WHERE x.selection_kind='reserved_fallback' AND x.grant_generation=s.grant_generation
      AND x.region_id=s.region_id AND x.operator_id=s.operator_id)
),
auth AS (
  SELECT r.enabled AS enabled, v.revision AS revision, p.generation AS generation,
    COALESCE(c.source_id,sf.source_id) AS activation_source,
    COALESCE(c.endpoint_id,sf.endpoint_id) AS activation_endpoint,
    COALESCE(c.epoch,sf.epoch) AS epoch,
    COALESCE(c.generation,sf.authority_generation) AS activation_generation,
    COALESCE(c.observation_id,sf.observation_id) AS observation_id,
    CASE WHEN c.observation_id IS NULL AND sf.observation_id IS NULL THEN 0 ELSE 1 END AS eligible
  FROM regions r
  JOIN regional_policy_revision v ON v.region_id=r.id
  JOIN operator_policy p ON p.region_id=r.id
  LEFT JOIN operator_activation a ON a.region_id=r.id AND a.operator_id=p.operator_id
  LEFT JOIN current_operator_observation c ON (c.region_id,c.operator_id)=(r.id,p.operator_id)
  LEFT JOIN sf ON sf.region_id=r.id AND sf.operator_id=p.operator_id
  WHERE r.id=? AND p.operator_id=?
)
SELECT
  (SELECT name FROM regions WHERE id=?),
  (SELECT json_object(
     'enabled', enabled, 'revision', revision, 'generation', generation,
     'activation_source', activation_source, 'activation_endpoint', activation_endpoint,
     'epoch', epoch, 'activation_generation', activation_generation,
     'observation_id', observation_id, 'eligible', eligible) FROM auth),
  (SELECT COALESCE(json_group_array(json_object(
     'source_id', source_id, 'endpoint_id', endpoint_id, 'rank', rank)), '[]')
   FROM (SELECT source_id, endpoint_id, rank FROM operator_route_order
         WHERE region_id=? AND operator_id=? ORDER BY rank)),
  COALESCE(
   (SELECT observed_at FROM operator_observations
    WHERE id=(SELECT observation_id FROM auth) AND (SELECT eligible FROM auth)=1
      AND (SELECT activation_source FROM auth)<>'svitlo'),
   (SELECT observed_at FROM svitlo_observations
    WHERE id=(SELECT observation_id FROM auth) AND (SELECT eligible FROM auth)=1
      AND (SELECT activation_source FROM auth)='svitlo')),
  (SELECT COALESCE(json_group_array(json_object(
     'journal_seq', journal_seq, 'source', source, 'region', region, 'operator', operator,
     'queue', queue, 'date_label', date_label, 'state', state, 'stale', stale,
     'intervals_json', intervals_json, 'digest', digest, 'fetched_at', fetched_at,
     'published_at', published_at, 'last_seen_at', last_seen_at, 'created_at', created_at,
     'unavailable_reason', unavailable_reason)), '[]')
   FROM (SELECT journal_seq, source, region, operator, queue, date_label, state, stale,
                intervals_json, digest, fetched_at, published_at, last_seen_at, created_at,
                unavailable_reason
         FROM operator_observation_publication_snapshots
         WHERE observation_id=(SELECT observation_id FROM auth)
           AND region=? AND operator=? AND queue=?
         UNION ALL
         SELECT journal_seq, source, region, operator, queue, date_label, state, stale,
                intervals_json, digest, fetched_at, published_at, last_seen_at, created_at,
                unavailable_reason
         FROM svitlo_observation_publication_snapshots
         WHERE (SELECT activation_source FROM auth)='svitlo'
           AND observation_id=(SELECT observation_id FROM auth)
           AND region=? AND operator=? AND queue=?
         ORDER BY journal_seq)),
  (SELECT COALESCE(json_group_array(json_object(
     'source', source, 'last_success_at', last_success_at, 'incompatible', incompatible,
     'stale', stale, 'failures', failures, 'expires_at', expires_at)), '[]')
   FROM (
     SELECT source_id AS source, last_success_at, incompatible, 0 AS stale, 0 AS failures, '' AS expires_at
     FROM source_health WHERE region_id=? AND operator_id=?
     UNION ALL
     SELECT 'svitlo', h.last_success_at,
       CASE WHEN h.stale=1 OR h.incompatible=1 OR h.consecutive_failures>0 THEN 1 ELSE 0 END,
       h.stale, h.consecutive_failures, COALESCE(g.expires_at,'')
     FROM svitlo_scope_health h
     JOIN svitlo_authorization_head ah ON ah.id=1 AND ah.generation=h.grant_generation
     JOIN svitlo_authorization_generations g ON g.generation=ah.generation
     WHERE h.region_id=? AND h.operator_id=?
   )),
  (SELECT json_object('state', state, 'episode_id', episode_id,
     'evidence_digest', evidence_digest, 'updated_at', updated_at) FROM ep),
  (SELECT json_object('evidence_digest', evidence_digest,
     'gav_digest', gav_digest, 'sgav_digest', sgav_digest) FROM clear_ev),
  (SELECT observed_at FROM gav_obs),
  (SELECT observed_at FROM sgav_obs),
  (SELECT json_object(
     'id', s.id, 'source_id', s.source_id, 'region_id', s.region_id,
     'operator_id', s.operator_id, 'queue_key', s.queue_key, 'date_label', s.date_label,
     'publication_state', s.publication_state, 'fetched_at', s.fetched_at,
     'published_at', s.published_at, 'has_published_at', s.has_published_at,
     'first_observed_at', s.first_observed_at, 'payload_version', s.payload_version,
     'canonical_digest', s.canonical_digest, 'offset_mismatch', s.offset_mismatch,
     'stale', s.stale, 'unavailable_reason', s.unavailable_reason,
     'intervals', COALESCE((SELECT json_group_array(json_object(
        'interval_id', i.interval_id, 'queue_key', i.queue_key, 'date_label', i.date_label,
        'start_utc', i.start_utc, 'end_utc', i.end_utc, 'certainty', i.certainty))
       FROM (SELECT interval_id, queue_key, date_label, start_utc, end_utc, certainty
             FROM intervals WHERE snapshot_id=s.id ORDER BY start_utc, end_utc, certainty, interval_id) i), '[]'))
   FROM snapshots s
   WHERE s.source_id=(SELECT activation_source FROM auth)
     AND s.region_id=? AND s.operator_id=? AND s.queue_key=? AND s.date_label=?
     AND (s.source_id<>'svitlo' OR EXISTS (
       SELECT 1 FROM svitlo_observations o
       JOIN svitlo_observation_publication_snapshots p ON p.observation_id=o.id
       JOIN sf ON sf.region_id=o.region_id AND sf.operator_id=o.operator_id
       WHERE o.grant_generation=sf.grant_generation
         AND o.region_id=s.region_id AND o.operator_id=s.operator_id
         AND o.endpoint_id=sf.endpoint_id AND o.policy_revision=sf.policy_revision
         AND o.operator_generation=sf.authority_generation
         AND p.source='svitlo' AND p.queue=s.queue_key AND p.date_label=s.date_label
         AND p.digest=s.canonical_digest))
   ORDER BY rtrim(s.fetched_at,'Z') DESC, s.id DESC LIMIT 1),
  (SELECT json_object(
     'id', s.id, 'source_id', s.source_id, 'region_id', s.region_id,
     'operator_id', s.operator_id, 'queue_key', s.queue_key, 'date_label', s.date_label,
     'publication_state', s.publication_state, 'fetched_at', s.fetched_at,
     'published_at', s.published_at, 'has_published_at', s.has_published_at,
     'first_observed_at', s.first_observed_at, 'payload_version', s.payload_version,
     'canonical_digest', s.canonical_digest, 'offset_mismatch', s.offset_mismatch,
     'stale', s.stale, 'unavailable_reason', s.unavailable_reason,
     'intervals', COALESCE((SELECT json_group_array(json_object(
        'interval_id', i.interval_id, 'queue_key', i.queue_key, 'date_label', i.date_label,
        'start_utc', i.start_utc, 'end_utc', i.end_utc, 'certainty', i.certainty))
       FROM (SELECT interval_id, queue_key, date_label, start_utc, end_utc, certainty
             FROM intervals WHERE snapshot_id=s.id ORDER BY start_utc, end_utc, certainty, interval_id) i), '[]'))
   FROM snapshots s
   WHERE s.source_id=(SELECT activation_source FROM auth)
     AND s.region_id=? AND s.operator_id=? AND s.queue_key=? AND s.date_label=?
     AND (s.source_id<>'svitlo' OR EXISTS (
       SELECT 1 FROM svitlo_observations o
       JOIN svitlo_observation_publication_snapshots p ON p.observation_id=o.id
       JOIN sf ON sf.region_id=o.region_id AND sf.operator_id=o.operator_id
       WHERE o.grant_generation=sf.grant_generation
         AND o.region_id=s.region_id AND o.operator_id=s.operator_id
         AND o.endpoint_id=sf.endpoint_id AND o.policy_revision=sf.policy_revision
         AND o.operator_generation=sf.authority_generation
         AND p.source='svitlo' AND p.queue=s.queue_key AND p.date_label=s.date_label
         AND p.digest=s.canonical_digest))
   ORDER BY rtrim(s.fetched_at,'Z') DESC, COALESCE(rtrim(s.published_at,'Z'),'') DESC, s.id DESC LIMIT 1)
`

func loadPreviewState(ctx context.Context, conn *sql.Conn, req PreviewRequest, label, previousLabel string, barrier func()) (previewState, error) {
	if conn == nil {
		return previewState{}, errors.New("app: preview requires a database connection")
	}
	var row previewRow
	allowedGeneration := previewSvitloReadGeneration(ctx, conn, req.Now.UTC())
	err := conn.QueryRowContext(ctx, previewSingleStatement,
		string(offenergy.SourceID), string(req.Region), string(mykolaivEmergencyOperator),
		string(offenergy.SourceID), string(req.Region), string(mykolaivEmergencyOperator),
		string(offenergy.SourceID), string(req.Region), string(mykolaivEmergencyOperator), offenergy.CatalogueGAV.Label(),
		string(offenergy.SourceID), string(req.Region), string(mykolaivEmergencyOperator), offenergy.CatalogueSGAV.Label(),
		allowedGeneration,
		string(req.Region), string(req.Operator),
		string(req.Region),
		string(req.Region), string(req.Operator),
		string(req.Region), string(req.Operator), string(req.Queue),
		string(req.Region), string(req.Operator), string(req.Queue),
		string(req.Region), string(req.Operator),
		string(req.Region), string(req.Operator),
		string(req.Region), string(req.Operator), string(req.Queue), label,
		string(req.Region), string(req.Operator), string(req.Queue), previousLabel,
	).Scan(
		&row.RegionName, &row.AuthorityJSON, &row.RoutesJSON, &row.ObservedAt,
		&row.Publications, &row.Health, &row.EpisodeJSON, &row.ClearJSON,
		&row.GAVObserved, &row.SGAVObserved, &row.DigestPrimary, &row.DigestPrevious,
	)
	if err != nil {
		return previewState{}, fmt.Errorf("app: read preview inputs: %w", store.Translate(err))
	}
	// barrier runs after the single statement's row has been retrieved and
	// before any of it is decoded, so a concurrent policy or activation commit
	// cannot split the inputs of one preview read. Production passes nil.
	if barrier != nil {
		barrier()
	}
	state := previewState{Now: req.Now, Scope: previewScope{Region: req.Region, Operator: req.Operator, Queue: req.Queue}}
	if row.RegionName.Valid {
		state.RegionName = row.RegionName.String
	}
	snapshots, publications, err := previewAuthoritySnapshots(ctx, row, req)
	if err != nil {
		return previewState{}, err
	}
	state.Snapshots = snapshots
	state.publications = publications
	health := decodeHealth(row.Health)
	state.Emergency, err = previewEmergency(row, req, state.Now)
	if err != nil {
		return previewState{}, err
	}
	resolverLabel := label
	var primary *model.Snapshot
	if req.Message != PreviewDigest {
		var err error
		primary, err = validatePreviewPrimary(snapshots, req, resolverLabel)
		if err != nil {
			return previewState{}, err
		}
		state.Primary = primary
	}
	if req.Message == PreviewTomorrowPublication && !scheduleAlertApplicable(*primary) {
		return previewState{}, previewRejection(
			"the schedule applicability is unknown",
			fmt.Errorf("app: preview has no usable %s snapshot: the schedule applicability is unknown", label),
		)
	}
	if req.Message == PreviewDigest {
		// A missing, disabled or superseded selection keeps the existing
		// primary-day rejection reason before digest rows are considered.
		if _, err := selectPrimarySnapshot(snapshots, req.Region, req.Operator, req.Queue, label); err != nil {
			return previewState{}, err
		}
		if !row.DigestPrimary.Valid {
			return previewState{}, previewRejection(
				"no authoritative snapshot for digest",
				fmt.Errorf("app: preview has no usable %s authoritative snapshot for digest", label),
			)
		}
		var candidate previewDigestSnapshotJSON
		if err := json.Unmarshal([]byte(row.DigestPrimary.String), &candidate); err != nil {
			return previewState{}, fmt.Errorf("app: decode digest primary snapshot: %w", err)
		}
		// The digest row must be the exact publication of the selected
		// observation, not merely a same-source mutable row.
		pub, bound := digestPublicationForCandidate(publications, candidate)
		if !bound {
			return previewState{}, previewRejection(
				"no authoritative snapshot for digest",
				fmt.Errorf("app: preview has no usable %s authoritative snapshot for digest", label),
			)
		}
		authority, bound := publicationAuthoritySnapshot(snapshots, pub)
		if !bound {
			return previewState{}, previewRejection(
				"no authoritative snapshot for digest",
				fmt.Errorf("app: preview has no usable %s authoritative snapshot for digest", label),
			)
		}
		batchScope := store.BatchScope{Source: model.SourceID(candidate.Source), Region: req.Region, Operator: req.Operator, Queue: req.Queue, DateLabel: candidate.DateLabel}
		freshness := previewBatchFreshness(health, batchScope, req.Now, req.Thresholds)
		snapshot := snapshotFromDigestJSON(candidate)
		snapshot.Stale = freshness.Stale(snapshot)
		// A semantic refetch reuses the journal revision while the mutable
		// snapshot advances its digest and publication provenance. Evaluate
		// the bound authority against that current provenance instead of the
		// publication time retained by the sealed journal row; the stored
		// stale flags and source-health verdict are never discarded.
		authorityCurrent := *authority
		authorityCurrent.Provenance.PublishedAt = snapshot.Provenance.PublishedAt
		authorityCurrent.Provenance.FirstObservedAt = snapshot.Provenance.FirstObservedAt
		authorityCurrent.Provenance.HasPublishedAt = snapshot.Provenance.HasPublishedAt
		authorityCurrent.Provenance.FetchedAt = snapshot.Provenance.FetchedAt
		authorityCurrent.Stale = pub.Stale == 1 || freshness.Stale(authorityCurrent)
		// Validate the authority publication the digest will render before
		// failing on any recomputed staleness, so stale authority reports the
		// same bounded reason as production. Never discard this error and
		// reselect a more convenient mutable row.
		primary, err = validateDigestAuthority(authorityCurrent, req, label)
		if err != nil {
			return previewState{}, err
		}
		state.Primary = primary
		state.DigestPrimary = &snapshot
		if row.DigestPrevious.Valid {
			var candidate previewDigestSnapshotJSON
			if err := json.Unmarshal([]byte(row.DigestPrevious.String), &candidate); err != nil {
				return previewState{}, fmt.Errorf("app: decode digest previous-day snapshot: %w", err)
			}
			// Production reads yesterday directly from the stored snapshot of
			// this source and scope; a daily observation need not republish
			// it. The single-statement query already isolates source, scope
			// and previous date, and previousDigestSnapshot honors the stored
			// staleness flag.
			if previous := previousDigestSnapshot(candidate); previous != nil {
				state.DigestPrevious = previous
			}
		}
	}
	return state, nil
}

func previewAuthoritySnapshots(ctx context.Context, row previewRow, req PreviewRequest) ([]model.Snapshot, []previewPublicationJSON, error) {
	if !row.AuthorityJSON.Valid {
		return nil, nil, nil
	}
	var auth previewAuthorityJSON
	if err := json.Unmarshal([]byte(row.AuthorityJSON.String), &auth); err != nil {
		return nil, nil, fmt.Errorf("app: decode operator authority: %w", err)
	}
	var routes []previewRouteJSON
	if err := json.Unmarshal([]byte(row.RoutesJSON), &routes); err != nil {
		return nil, nil, fmt.Errorf("app: decode operator routes: %w", err)
	}
	sort.Slice(routes, func(i, j int) bool { return routes[i].Rank < routes[j].Rank })
	authority := store.OperatorAuthority{
		RegionID: string(req.Region), OperatorID: string(req.Operator),
		Enabled: auth.Enabled == 1, Revision: auth.Revision, Generation: auth.Generation,
	}
	for index, route := range routes {
		if route.Rank != index+1 {
			return nil, nil, fmt.Errorf("app: read operator routes: %w", store.ErrRegionalPolicy)
		}
		authority.Routes = append(authority.Routes, store.RegionalRoute{SourceID: route.SourceID, EndpointID: route.EndpointID})
	}
	if len(authority.Routes) == 0 {
		return nil, nil, fmt.Errorf("app: read operator routes: %w", store.ErrRegionalPolicy)
	}
	var pubs []previewPublicationJSON
	if auth.ActivationSource != nil {
		act := &store.RegionalActivation{
			SourceID:   *auth.ActivationSource,
			EndpointID: derefString(auth.ActivationEndpoint),
			Epoch:      derefInt64(auth.Epoch), Generation: derefInt64(auth.ActivationGeneration),
			ObservationID: derefString(auth.ObservationID), Eligible: auth.Eligible == 1,
		}
		authority.Activation = act
		if act.Eligible {
			if !row.ObservedAt.Valid || row.ObservedAt.String == "" {
				return nil, nil, fmt.Errorf("app: read current observation: missing observation row")
			}
			obs := &store.OperatorObservation{ID: act.ObservationID, ObservedAt: row.ObservedAt.String}
			if err := json.Unmarshal([]byte(row.Publications), &pubs); err != nil {
				return nil, nil, fmt.Errorf("app: decode current publications: %w", err)
			}
			for _, pub := range pubs {
				published := sql.NullString{String: derefString(pub.PublishedAt), Valid: pub.PublishedAt != nil}
				obs.PublicationSeqs = append(obs.PublicationSeqs, pub.JournalSeq)
				obs.Publications = append(obs.Publications, store.OperatorPublication{
					JournalSeq: pub.JournalSeq, Source: pub.Source, Region: pub.Region,
					Operator: pub.Operator, Queue: pub.Queue, DateLabel: pub.DateLabel,
					State: pub.State, Stale: pub.Stale == 1, IntervalsJSON: pub.IntervalsJSON,
					Digest: pub.Digest, FetchedAt: pub.FetchedAt, PublishedAt: published,
					LastSeenAt: pub.LastSeenAt, CreatedAt: pub.CreatedAt,
					UnavailableReason: pub.UnavailableReason,
				})
			}
			authority.Observation = obs
		}
	}
	snapshots, err := snapshotsFromOperatorAuthority(authority, req.Region, req.Operator, req.Queue)
	if err != nil {
		return nil, nil, fmt.Errorf("app: decode operator authority publications: %w", err)
	}
	if len(snapshots) == 0 {
		return snapshots, pubs, nil
	}
	health := decodeHealth(row.Health)
	for index := range snapshots {
		freshness := previewFreshness(health, string(snapshots[index].Source), req.Now.UTC(), req.Thresholds)
		snapshots[index].Stale = freshness.Stale(snapshots[index])
	}
	return snapshots, pubs, nil
}

func decodeHealth(raw string) []previewHealthJSON {
	var rows []previewHealthJSON
	if raw == "" {
		return rows
	}
	if err := json.Unmarshal([]byte(raw), &rows); err != nil {
		return nil
	}
	return rows
}

func previewBatchFreshness(health []previewHealthJSON, scope store.BatchScope, now time.Time, thresholds ranok.Thresholds) ranok.Freshness {
	if scope.Source == "svitlo" {
		return previewFreshness(health, "svitlo", now.UTC(), thresholds)
	}
	var verdict ranokFreshness
	for _, h := range health {
		if h.Source != string(scope.Source) {
			continue
		}
		verdict = ranokFreshness{incompatible: h.Incompatible}
		if h.LastSuccess != nil {
			verdict.lastSuccess = sql.NullString{String: *h.LastSuccess, Valid: true}
		}
		break
	}
	return freshnessForHealth(now.UTC(), thresholds, verdict)
}

func previewEmergency(row previewRow, req PreviewRequest, now time.Time) (alert.EmergencyEvidence, error) {
	source := &emergencyEvidenceSource{clock: previewClock(now), fetchRecency: req.Thresholds.FetchRecency}
	data := emergencySourceData{}
	if row.EpisodeJSON.Valid {
		var episode previewEpisodeJSON
		if err := json.Unmarshal([]byte(row.EpisodeJSON.String), &episode); err != nil {
			return alert.EmergencyEvidence{}, fmt.Errorf("app: decode emergency episode: %w", err)
		}
		data.EpisodeFound = true
		data.Episode = store.EmergencyEpisode{
			State: store.EmergencyState(episode.State), EpisodeID: episode.EpisodeID,
			EvidenceDigest: episode.EvidenceDigest, UpdatedAt: parseTime(episode.UpdatedAt),
		}
	}
	if row.ClearJSON.Valid {
		var clear previewClearJSON
		if err := json.Unmarshal([]byte(row.ClearJSON.String), &clear); err != nil {
			return alert.EmergencyEvidence{}, fmt.Errorf("app: decode clear emergency evidence: %w", err)
		}
		data.ClearFound = true
		data.ClearEvidenceDigest = clear.EvidenceDigest
		data.ClearGAVDigest = clear.GAVDigest
		data.ClearSGAVDigest = clear.SGAVDigest
	}
	if row.GAVObserved.Valid && row.GAVObserved.String != "" {
		data.GAVObservedFound = true
		data.GAVObservedAt = parseTime(row.GAVObserved.String)
	}
	if row.SGAVObserved.Valid && row.SGAVObserved.String != "" {
		data.SGAVObservedFound = true
		data.SGAVObservedAt = parseTime(row.SGAVObserved.String)
	}
	return source.resolve(req.Region, data), nil
}

func derefString(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

func derefInt64(value *int64) int64 {
	if value == nil {
		return 0
	}
	return *value
}

func previewIntervals(rows []previewIntervalJSON) []model.Interval {
	intervals := make([]model.Interval, 0, len(rows))
	for _, row := range rows {
		intervals = append(intervals, model.Interval{
			ID: row.ID, Queue: model.QueueKey(row.Queue), DateLabel: row.DateLabel,
			Start: parseTime(row.Start), End: parseTime(row.End), Certainty: model.Certainty(row.Certainty),
		})
	}
	return intervals
}

func snapshotFromDigestJSON(row previewDigestSnapshotJSON) model.Snapshot {
	snapshot := model.Snapshot{
		ID: row.ID, Source: model.SourceID(row.Source), Region: model.RegionID(row.Region),
		Operator: model.OperatorID(row.Operator), Queue: model.QueueKey(row.Queue),
		DateLabel: row.DateLabel, State: model.PublicationState(row.State),
		Intervals: previewIntervals(row.Intervals),
		Provenance: model.Provenance{
			Source: row.Source, PayloadVersion: row.PayloadVersion, Digest: row.Digest,
			FetchedAt: parseTime(row.FetchedAt), FirstObservedAt: parseTime(row.FirstObservedAt),
			OffsetMismatch: row.OffsetMismatch == 1, HasPublishedAt: row.HasPublishedAt == 1,
		},
	}
	if row.PublishedAt != nil {
		snapshot.Provenance.PublishedAt = parseTime(*row.PublishedAt)
	}
	return snapshot
}

// validateDigestAuthority applies the production primary gate to the bound
// authority publication and keeps the digest's authoritative rejection wording
// for internal diagnostics while preserving the bounded reason.
func validateDigestAuthority(authority model.Snapshot, req PreviewRequest, label string) (*model.Snapshot, error) {
	primary, err := validatePrimarySnapshot([]model.Snapshot{authority}, req.Region, req.Operator, req.Queue, label)
	if err == nil {
		return primary, nil
	}
	var rejection *PreviewRejection
	if errors.As(err, &rejection) {
		return nil, previewRejection(rejection.Reason(),
			fmt.Errorf("app: preview has no usable %s authoritative snapshot for digest: %w", label, err))
	}
	return nil, err
}
func previousDigestSnapshot(row previewDigestSnapshotJSON) *model.Snapshot {
	if row.Stale == 1 || row.UnavailableReason != "" {
		return nil
	}
	if model.PublicationState(row.State) != model.StateScheduled && model.PublicationState(row.State) != model.StateNoScheduledOutages {
		return nil
	}
	snapshot := snapshotFromDigestJSON(row)
	snapshot.Stale = false
	return &snapshot
}

// validatePreviewPrimary mirrors validatePrimarySnapshot for the already
// loaded authority snapshots while preserving the exact rejection reasons.
func validatePreviewPrimary(snapshots []model.Snapshot, req PreviewRequest, label string) (*model.Snapshot, error) {
	return validatePrimarySnapshot(snapshots, req.Region, req.Operator, req.Queue, label)
}

// digestPublicationForCandidate matches a mutable snapshot row to the exact
// immutable publication of the selected observation. RecordPublicationRevision
// identifies a revision by state, unavailable reason and distinct semantic
// windows, and refreshes only its fetch instant on reuse; it neither rewrites
// the retained journal digest nor its first publication time. Binding uses
// the sealed fetch instant and windows instead of digest equality so a valid
// refetch remains the committed publication while an unsealed replacement is
// still rejected.
func digestPublicationForCandidate(pubs []previewPublicationJSON, candidate previewDigestSnapshotJSON) (previewPublicationJSON, bool) {
	candidateFetched := parseTime(candidate.FetchedAt)
	if candidateFetched.IsZero() {
		return previewPublicationJSON{}, false
	}
	for _, pub := range pubs {
		pubFetched := parseTime(pub.FetchedAt)
		if pubFetched.IsZero() || !pubFetched.Equal(candidateFetched) ||
			pub.Source != candidate.Source || pub.Region != candidate.Region ||
			pub.Operator != candidate.Operator || pub.Queue != candidate.Queue ||
			pub.DateLabel != candidate.DateLabel ||
			pub.State != candidate.State || pub.Stale != candidate.Stale ||
			pub.UnavailableReason != candidate.UnavailableReason ||
			!digestIntervalsMatchPublication(candidate.Intervals, pub.IntervalsJSON) {
			continue
		}
		return pub, true
	}
	return previewPublicationJSON{}, false
}

// digestIntervalsMatchPublication compares the distinct semantic windows used
// by RecordPublicationRevision: interval IDs and duplicate multiplicity are
// not schedule content and must not reject a reused revision.
func digestIntervalsMatchPublication(intervals []previewIntervalJSON, raw string) bool {
	type windowKey struct {
		start     time.Time
		end       time.Time
		certainty model.Certainty
	}
	var windows []struct {
		Start     time.Time       `json:"start"`
		End       time.Time       `json:"end"`
		Certainty model.Certainty `json:"certainty"`
	}
	if err := json.Unmarshal([]byte(raw), &windows); err != nil {
		return false
	}
	committed := make(map[windowKey]struct{}, len(windows))
	for _, window := range windows {
		committed[windowKey{start: window.Start, end: window.End, certainty: window.Certainty}] = struct{}{}
	}
	candidate := make(map[windowKey]struct{}, len(intervals))
	for _, interval := range intervals {
		candidate[windowKey{
			start:     parseTime(interval.Start),
			end:       parseTime(interval.End),
			certainty: model.Certainty(interval.Certainty),
		}] = struct{}{}
	}
	if len(candidate) != len(committed) {
		return false
	}
	for window := range candidate {
		if _, ok := committed[window]; !ok {
			return false
		}
	}
	return true
}

// publicationAuthoritySnapshot locates the projected authority snapshot of one
// exact observation publication. The projection names each row journal-<seq>.
func publicationAuthoritySnapshot(snapshots []model.Snapshot, pub previewPublicationJSON) (*model.Snapshot, bool) {
	id := fmt.Sprintf("journal-%d", pub.JournalSeq)
	for index := range snapshots {
		if snapshots[index].ID == id {
			return &snapshots[index], true
		}
	}
	return nil, false
}
