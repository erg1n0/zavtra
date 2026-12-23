package app

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
	"energy-mk/internal/source/offenergy"
	"energy-mk/internal/source/svitlo"
	"energy-mk/internal/source/svitlo/live"
	"energy-mk/internal/store"
)

const svitloCacheMaxAge = 30 * time.Minute

// svitloPollDeps holds the optional reserved Svitlo fallback wiring. A nil
// field disables fallback with no traffic or side effects.
type svitloPollDeps struct {
	authority     *SvitloAuthority
	coordinator   *live.Coordinator
	history       *live.HistoryRecorder
	db            *sql.DB
	clientOptions []live.Option
}

type svitloCandidate struct {
	region       model.RegionID
	operator     model.OperatorID
	generation   int64
	scope        SvitloScopeAuthority
	routeErrors  []error
	unavailable  *OperatorResult
	eligErr      error
	result       *OperatorResult
	failure      *OperatorFailure
	err          error
}

type svitloOpOutcome struct {
	discarded   bool
	result      *OperatorResult
	failure     *OperatorFailure
	err         error
	parse       string
	commit      string
	stage       string
	class       string
	changed     bool
	handle      live.ResultHandle
	revisions   []store.PublicationRevision
	hasOutcome  bool
}

type svitloRequestOutcome struct {
	ran        bool
	fetchErr   error
	byOp       map[model.OperatorID]*svitloOpOutcome
}

// svitloProfileID maps one eligible scope to its approved page profile.
func svitloProfileID(region model.RegionID, operator model.OperatorID) (string, bool) {
	switch string(region) + "/" + string(operator) {
	case "mykolaiv/mykolaivoblenergo":
		return "mykolaiv", true
	case "dnipro/dnem":
		return "dnipro-dnem", true
	case "dnipro/tsek":
		return "dnipro-cek", true
	case "odesa/dtek-odesa":
		return "odesa", true
	default:
		return "", false
	}
}

func svitloHistoryEndpoint(region model.RegionID) string {
	switch region {
	case "mykolaiv", "dnipro", "odesa":
		return string(region)
	default:
		return ""
	}
}

func (p *miyinvertorPoller) svitloEmergencyBlocked(ctx context.Context, region source.Region, operator model.OperatorID) bool {
	loader, ok := p.emergency.(emergencyEpisodeLoader)
	if !ok || loader == nil {
		return false
	}
	episode, found, err := loader.LoadEmergencyEpisode(ctx, offenergy.SourceID, region.ID, offenergy.Operator)
	if err != nil {
		return true
	}
	if !found {
		return false
	}
	return episode.State != store.EmergencyClear
}

func (p *miyinvertorPoller) newSvitloCandidate(ctx context.Context, region source.Region, operator model.OperatorID, generation int64, routeErrors []error, unavailable *OperatorResult) (*svitloCandidate, bool) {
	deps := p.svitlo
	if deps == nil || deps.authority == nil || deps.coordinator == nil || deps.db == nil || deps.history == nil {
		return nil, false
	}
	profileID, ok := svitloProfileID(region.ID, operator)
	if !ok {
		return nil, false
	}
	profile, ok := svitlo.ApprovedProfiles()[profileID]
	if !ok || profile.Digest == "" {
		return nil, false
	}
	scope, err := deps.authority.Scope(ctx, string(region.ID), string(operator))
	if err != nil {
		return &svitloCandidate{region: region.ID, operator: operator, generation: generation, eligErr: err}, false
	}
	if !scope.Authorized || scope.EndpointID == "" || scope.ProfileDigest == "" {
		return nil, false
	}
	return &svitloCandidate{
		region: region.ID, operator: operator, generation: generation, scope: scope,
		routeErrors: append([]error(nil), routeErrors...), unavailable: unavailable,
	}, true
}

// pollSvitloRegion performs at most one shared regional request for all
// eligible operator candidates and commits each eligible section independently.
func (p *miyinvertorPoller) pollSvitloRegion(ctx context.Context, region source.Region, candidates []*svitloCandidate) ([]OperatorResult, []OperatorFailure, error) {
	deps := p.svitlo
	if deps == nil || deps.authority == nil || deps.coordinator == nil || deps.db == nil || deps.history == nil {
		return nil, nil, nil
	}
	state, err := deps.authority.Enforce(ctx)
	if err != nil {
		for _, cand := range candidates {
			cand.err = fmt.Errorf("poll svitlo %s: %w", region.ID, err)
		}
		return nil, nil, nil
	}
	if !state.Active || state.Generation <= 0 {
		return nil, nil, nil
	}
	snapshot, present, err := deps.authority.provider.Current()
	if err != nil || !present || snapshot.Digest == "" || snapshot.Digest != state.ManifestDigest {
		return nil, nil, nil
	}
	eligible := make([]*svitloCandidate, 0, len(candidates))
	for _, cand := range candidates {
		if cand.scope.GrantGeneration != state.Generation {
			continue
		}
		eligible = append(eligible, cand)
	}
	if len(eligible) == 0 {
		return nil, nil, nil
	}
	verified := make([]*svitloCandidate, 0, len(eligible))
	for _, cand := range eligible {
		scope, scopeErr := deps.authority.Scope(ctx, string(region.ID), string(cand.operator))
		if scopeErr != nil || !scope.Authorized || !scope.Eligible ||
			scope.GrantGeneration != state.Generation ||
			scope.EndpointID != cand.scope.EndpointID ||
			scope.PolicyRevision != cand.scope.PolicyRevision ||
			scope.OperatorGeneration != cand.scope.OperatorGeneration ||
			scope.ProfileDigest != cand.scope.ProfileDigest {
			continue
		}
		verified = append(verified, cand)
	}
	if len(verified) == 0 {
		return nil, nil, nil
	}
	eligible = verified
	profileID, _ := svitloProfileID(region.ID, eligible[0].operator)
	profile := svitlo.ApprovedProfiles()[profileID]
	client, err := live.NewClient(profile, snapshot.Grant.Limits, deps.clientOptions...)
	if err != nil {
		for _, cand := range eligible {
			cand.err = fmt.Errorf("poll svitlo %s: %w", region.ID, err)
		}
		return nil, nil, nil
	}

	requestStarted := p.clock.Now().UTC()
	var captured svitloRequestOutcome
	req := live.Request{
		Authorization: live.Authorization{Generation: state.Generation, Snapshot: snapshot},
		Region:        string(region.ID),
		Window:        "scheduled",
		Mode:          live.ModeScheduled,
	}
	_, doErr := live.Do(ctx, deps.coordinator, req, func(runCtx context.Context, lease live.Lease) (svitloRequestOutcome, error) {
		out := p.runSvitloRequest(runCtx, lease, region, eligible, client, state.Generation, requestStarted)
		captured = out
		if out.fetchErr != nil {
			return svitloRequestOutcome{}, out.fetchErr
		}
		anySuccess := false
		for _, op := range out.byOp {
			if op.result != nil {
				anySuccess = true
				break
			}
		}
		if !anySuccess {
			return svitloRequestOutcome{}, firstSvitloOutcomeError(out)
		}
		return out, nil
	})

	if !captured.ran {
		switch {
		case doErr == nil:
			return nil, nil, nil
		case errors.Is(doErr, live.ErrCadenceNotDue),
			errors.Is(doErr, store.ErrSvitloBudget),
			errors.Is(doErr, store.ErrSvitloScope),
			errors.Is(doErr, store.ErrSvitloFence),
			errors.Is(doErr, store.ErrSvitloAuthorization),
			errors.Is(doErr, store.ErrSvitloReservation),
			errors.Is(doErr, context.Canceled),
			errors.Is(doErr, context.DeadlineExceeded):
			return nil, nil, nil
		default:
			for _, cand := range eligible {
				cand.err = fmt.Errorf("poll svitlo %s operator %s: %w", region.ID, cand.operator, doErr)
			}
			return nil, nil, nil
		}
	}

	var results []OperatorResult
	for _, cand := range eligible {
		op, ok := captured.byOp[cand.operator]
		if !ok || op == nil || op.discarded {
			continue
		}
		if op.result != nil {
			cand.result = op.result
			results = append(results, *op.result)
			continue
		}
		if op.failure != nil {
			cand.failure = op.failure
		}
		if op.err != nil {
			cand.err = op.err
		}
	}
	return results, nil, nil
}

func firstSvitloOutcomeError(out svitloRequestOutcome) error {
	var joined error
	for _, op := range out.byOp {
		if op.err != nil {
			joined = errors.Join(joined, op.err)
		}
	}
	if out.fetchErr != nil {
		joined = errors.Join(joined, out.fetchErr)
	}
	if joined == nil {
		joined = apperr.ErrSourceUnavailable
	}
	return joined
}

func (p *miyinvertorPoller) runSvitloRequest(ctx context.Context, lease live.Lease, region source.Region, candidates []*svitloCandidate, client *live.Client, generation int64, requestStarted time.Time) svitloRequestOutcome {
	out := svitloRequestOutcome{ran: true, byOp: make(map[model.OperatorID]*svitloOpOutcome, len(candidates))}
	deps := p.svitlo
	started := lease.StartedAt.UTC()
	if started.IsZero() {
		started = requestStarted
	}
	handle, _ := deps.history.StartAttempt(ctx, live.AttemptSpec{
		GrantGeneration: generation, Region: string(region.ID),
		Endpoint: svitloHistoryEndpoint(region.ID), PolicyRevision: candidates[0].scope.PolicyRevision,
		Ordinal: 1, StartedAt: started,
	})
	fetchStart := p.clock.Now().UTC()
	fetchRes, fetchErr := client.Fetch(ctx)
	elapsed := p.clock.Now().UTC().Sub(fetchStart).Milliseconds()
	transportClass := "ok"
	if fetchErr != nil {
		transportClass = svitloTransportClass(fetchErr)
		_ = deps.history.CompleteAttempt(ctx, handle, live.AttemptCompletion{
			TransportClass: transportClass, HTTPSucceeded: false, ElapsedMS: elapsed,
		})
		out.fetchErr = fetchErr
		for _, cand := range candidates {
			op := &svitloOpOutcome{hasOutcome: true, parse: "failed", commit: "unattempted", stage: "fetch", class: svitloFailureClass(fetchErr)}
			still, err := p.revalidateSvitloCommit(ctx, region.ID, cand, requestStarted)
			if err != nil {
				op.err = fmt.Errorf("poll svitlo %s operator %s: %w", region.ID, cand.operator, err)
				op.failure = p.svitloFailure(cand, err)
			} else if still {
				cause := fmt.Errorf("poll svitlo %s operator %s: %w", region.ID, cand.operator, fetchErr)
				p.recordSvitloFailureHealth(ctx, cand, p.clock.Now().UTC(), cause)
				op.err = cause
				op.failure = p.svitloFailure(cand, cause)
			} else {
				op.discarded = true
				op.hasOutcome = false
			}
			out.byOp[cand.operator] = op
		}
		p.recordSvitloHistoryOutcomes(ctx, handle, candidates, out.byOp, started)
		return out
	}
	_ = deps.history.CompleteAttempt(ctx, handle, live.AttemptCompletion{
		TransportClass: transportClass, HTTPSucceeded: true, HTTPStatus: fetchRes.StatusCode,
		ElapsedMS: elapsed, ReceivedBytes: int64(fetchRes.Bytes),
	})
	fetchedAt := p.clock.Now().UTC()
	if fetchedAt.Before(started) {
		fetchedAt = started
	}
	observation := svitlo.ObservationInterval{Start: started, End: fetchedAt}
	profiles := svitlo.ApprovedProfiles()
	for _, cand := range candidates {
		profileID, _ := svitloProfileID(region.ID, cand.operator)
		profile := profiles[profileID]
		op := &svitloOpOutcome{hasOutcome: true}
		parsed, parseErr := svitlo.ParsePage(fetchRes.Body, svitlo.PageOptions{Profile: profile, Observation: observation})
		if parseErr != nil || len(parsed.Operators) != 1 {
			if parseErr == nil {
				parseErr = fmt.Errorf("%w: operator section missing", apperr.ErrPayloadIncompatible)
			}
			cause := fmt.Errorf("poll svitlo %s operator %s: %w", region.ID, cand.operator, parseErr)
			op.parse, op.commit, op.stage, op.class = "rejected", "unattempted", "parse", "validation"
			still, revalErr := p.revalidateSvitloCommit(ctx, region.ID, cand, requestStarted)
			if revalErr != nil {
				cause = errors.Join(cause, revalErr)
			}
			if still {
				p.recordSvitloFailureHealth(ctx, cand, fetchedAt, cause)
				op.err = cause
				op.failure = p.svitloFailure(cand, cause)
			} else {
				op.discarded = true
				op.hasOutcome = false
			}
			out.byOp[cand.operator] = op
			continue
		}
		sched := parsed.Operators[0]
		if sched.Region != string(region.ID) || sched.Operator != string(cand.operator) {
			cause := fmt.Errorf("poll svitlo %s operator %s: %w: section identity mismatch", region.ID, cand.operator, apperr.ErrPayloadIncompatible)
			op.parse, op.commit, op.stage, op.class = "rejected", "unattempted", "parse", "validation"
			if still, _ := p.revalidateSvitloCommit(ctx, region.ID, cand, requestStarted); still {
				p.recordSvitloFailureHealth(ctx, cand, fetchedAt, cause)
				op.err = cause
				op.failure = p.svitloFailure(cand, cause)
			} else {
				op.discarded = true
				op.hasOutcome = false
			}
			out.byOp[cand.operator] = op
			continue
		}
		still, revalErr := p.revalidateSvitloCommit(ctx, region.ID, cand, requestStarted)
		if revalErr != nil {
			cause := fmt.Errorf("poll svitlo %s operator %s: %w", region.ID, cand.operator, revalErr)
			op.parse, op.commit, op.stage, op.class = "accepted", "unattempted", "commit", svitloFailureClass(revalErr)
			op.err = cause
			op.failure = p.svitloFailure(cand, cause)
			out.byOp[cand.operator] = op
			continue
		}
		if !still {
			op.discarded = true
			op.hasOutcome = false
			out.byOp[cand.operator] = op
			continue
		}
		result, revisions, changed, commitErr := p.commitSvitloSection(ctx, region, cand, profile, sched, fetchedAt)
		if commitErr != nil {
			op.parse = "accepted"
			if errors.Is(commitErr, store.ErrUncertainCommit) {
				op.commit = "unknown"
			} else {
				op.commit = "failed"
			}
			op.stage, op.class = "commit", svitloFailureClass(commitErr)
			cause := fmt.Errorf("poll svitlo %s operator %s: %w", region.ID, cand.operator, commitErr)
			p.recordSvitloFailureHealth(ctx, cand, fetchedAt, cause)
			op.err = cause
			op.failure = p.svitloFailure(cand, cause)
			out.byOp[cand.operator] = op
			continue
		}
		op.parse, op.commit, op.changed, op.revisions = "accepted", "confirmed", changed, revisions
		op.result = result
		out.byOp[cand.operator] = op
	}
	p.recordSvitloHistoryOutcomes(ctx, handle, candidates, out.byOp, started)
	return out
}

func svitloTransportClass(err error) string {
	switch {
	case errors.Is(err, context.Canceled):
		return "cancelled"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case apperr.Class(err) == "payload_incompatible":
		return "read"
	default:
		return "transport"
	}
}

func svitloFailureClass(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, context.Canceled):
		return "cancelled"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, apperr.ErrLeaseLost):
		return "lease"
	case apperr.Class(err) == "payload_incompatible":
		return "validation"
	default:
		return "storage"
	}
}

func (p *miyinvertorPoller) svitloFailure(cand *svitloCandidate, cause error) *OperatorFailure {
	return &OperatorFailure{
		Source: "svitlo", Region: cand.region, Operator: cand.operator,
		Role: source.OperatorRoleFallback, ErrorClass: apperr.Class(cause), Err: cause,
	}
}

func (p *miyinvertorPoller) recordSvitloHistoryOutcomes(ctx context.Context, handle live.AttemptHandle, candidates []*svitloCandidate, outcomes map[model.OperatorID]*svitloOpOutcome, started time.Time) {
	deps := p.svitlo
	if deps == nil || deps.history == nil {
		return
	}
	count := 0
	for _, cand := range candidates {
		op := outcomes[cand.operator]
		if op == nil || op.discarded || op.handle.ResultID != "" {
			continue
		}
		count++
	}
	if count == 0 {
		return
	}
	for _, cand := range candidates {
		op := outcomes[cand.operator]
		if op == nil || op.discarded || op.handle.ResultID != "" {
			continue
		}
		h, _ := deps.history.BeginResult(ctx, handle, live.ResultSpec{
			Operator: string(cand.operator), Endpoint: cand.scope.EndpointID,
			ParserVersion: svitlo.PageContractVersion, StartedAt: started,
		})
		op.handle = h
	}
	_ = deps.history.SealGroup(ctx, handle, count)
	for _, cand := range candidates {
		op := outcomes[cand.operator]
		if op == nil || op.discarded || op.handle.ResultID == "" && !op.handle.Persisted {
			if op == nil || op.discarded || op.handle.Persisted {
				continue
			}
		}
		if op == nil || op.discarded {
			continue
		}
		completion := live.ResultCompletion{
			CompletedAt: p.clock.Now().UTC(), ParseOutcome: op.parse,
			CommitOutcome: op.commit, FailureStage: op.stage, FailureClass: op.class,
		}
		if op.commit == "confirmed" {
			changed := op.changed
			completion.Changed = &changed
		}
		_ = deps.history.FinalizeResult(ctx, op.handle, completion)
		if op.result != nil && op.changed {
			for _, rev := range op.revisions {
				if rev.Appended {
					_ = deps.history.LinkPublication(ctx, op.handle, rev.Seq)
				}
			}
		}
	}
}

// revalidateSvitloCommit checks that the exact grant, policy, operator scope
// and no newer higher-priority activation still admit the pending commit.
func (p *miyinvertorPoller) revalidateSvitloCommit(ctx context.Context, region model.RegionID, cand *svitloCandidate, requestStarted time.Time) (bool, error) {
	deps := p.svitlo
	if deps == nil || deps.authority == nil || deps.db == nil {
		return false, nil
	}
	cur, err := deps.authority.Scope(ctx, string(region), string(cand.operator))
	if err != nil {
		return false, err
	}
	if !cur.Authorized || cur.EndpointID == "" ||
		cur.GrantGeneration != cand.scope.GrantGeneration ||
		cur.PolicyRevision != cand.scope.PolicyRevision ||
		cur.OperatorGeneration != cand.scope.OperatorGeneration ||
		cur.EndpointID != cand.scope.EndpointID ||
		cur.ProfileDigest != cand.scope.ProfileDigest {
		return false, nil
	}
	var observedAt string
	err = deps.db.QueryRowContext(ctx, `
SELECT o.observed_at FROM current_operator_observation c
JOIN operator_observations o ON o.id=c.observation_id
WHERE c.region_id=? AND c.operator_id=?`, string(region), string(cand.operator)).Scan(&observedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("read higher activation: %w", store.Translate(err))
	}
	at, parseErr := time.Parse(time.RFC3339Nano, observedAt)
	if parseErr != nil {
		at, parseErr = time.Parse(time.RFC3339, observedAt)
	}
	if parseErr == nil && at.After(requestStarted) {
		return false, nil
	}
	return true, nil
}

func (p *miyinvertorPoller) recordSvitloFailureHealth(ctx context.Context, cand *svitloCandidate, now time.Time, cause error) {
	deps := p.svitlo
	if deps == nil || deps.db == nil || cand == nil {
		return
	}
	prev, present, err := store.ReadSvitloScopeHealth(ctx, deps.db, cand.scope.GrantGeneration,
		string(cand.region), string(cand.operator), cand.scope.EndpointID)
	if err != nil {
		return
	}
	h := store.SvitloScopeHealth{
		GrantGeneration: cand.scope.GrantGeneration, RegionID: string(cand.region),
		OperatorID: string(cand.operator), EndpointID: cand.scope.EndpointID,
		PolicyRevision: cand.scope.PolicyRevision, OperatorGeneration: cand.scope.OperatorGeneration,
		Stale: true,
	}
	if present {
		h = prev
	}
	if h.GrantGeneration != cand.scope.GrantGeneration || h.RegionID != string(cand.region) ||
		h.OperatorID != string(cand.operator) || h.EndpointID != cand.scope.EndpointID {
		h = store.SvitloScopeHealth{
			GrantGeneration: cand.scope.GrantGeneration, RegionID: string(cand.region),
			OperatorID: string(cand.operator), EndpointID: cand.scope.EndpointID,
			PolicyRevision: cand.scope.PolicyRevision, OperatorGeneration: cand.scope.OperatorGeneration,
			Stale: true,
		}
	}
	h.PolicyRevision = cand.scope.PolicyRevision
	h.OperatorGeneration = cand.scope.OperatorGeneration
	h.ConsecutiveFailures++
	class := apperr.Class(cause)
	if len(class) > 64 {
		class = class[:64]
	}
	h.ErrorClass = class
	h.UpdatedAt = now
	if errors.Is(cause, apperr.ErrPayloadIncompatible) {
		h.Incompatible = true
		h.IncompatibleCount++
		h.Stale = true
	}
	if h.LastSuccessAt == nil || now.Before(*h.LastSuccessAt) || now.Sub(*h.LastSuccessAt) >= svitloCacheMaxAge {
		h.Stale = true
	}
	_ = store.CommitSvitloScopeHealth(ctx, deps.db, h)
}

func (p *miyinvertorPoller) commitSvitloSection(ctx context.Context, region source.Region, cand *svitloCandidate, profile svitlo.Profile, sched svitlo.OperatorSchedule, fetchedAt time.Time) (*OperatorResult, []store.PublicationRevision, bool, error) {
	deps := p.svitlo
	if deps == nil || deps.db == nil {
		return nil, nil, false, apperr.ErrSourceUnavailable
	}
	snapshots, inputs, err := p.buildSvitloSnapshots(ctx, region.ID, cand.operator, profile, sched, fetchedAt)
	if err != nil {
		return nil, nil, false, err
	}
	if len(inputs) == 0 {
		return nil, nil, false, fmt.Errorf("%w: operator produced no queue snapshots", apperr.ErrPayloadIncompatible)
	}
	obsID := "svitlo-obs-" + rand.Text()
	if len(obsID) > 128 {
		obsID = obsID[:128]
	}
	in := store.SvitloCommitObservationInput{
		ID: obsID, GrantGeneration: cand.scope.GrantGeneration,
		RegionID: string(cand.region), OperatorID: string(cand.operator),
		EndpointID: cand.scope.EndpointID,
		PolicyRevision: cand.scope.PolicyRevision, OperatorGeneration: cand.scope.OperatorGeneration,
		ObservedAt: fetchedAt,
	}
	revisions := make([]store.PublicationRevision, 0, len(inputs))
	commit := func() error {
		revisions = revisions[:0]
		return store.WithTx(ctx, deps.db, func(tx *sql.Tx) error {
			for _, input := range inputs {
				rev, err := store.WriteSvitloSnapshotTx(ctx, tx, input)
				if err != nil {
					return err
				}
				revisions = append(revisions, rev)
			}
			in.Publications = revisions
			_, err := store.CommitSvitloObservationTx(ctx, tx, in)
			return err
		})
	}
	commitErr := commit()
	if errors.Is(commitErr, store.ErrUncertainCommit) {
		current, present, readErr := store.ReadCurrentSvitloObservation(ctx, deps.db, in.RegionID, in.OperatorID)
		if readErr != nil {
			return nil, nil, false, readErr
		}
		if present && current.ObservationID == in.ID && current.GrantGeneration == in.GrantGeneration &&
			current.PolicyRevision == in.PolicyRevision && current.OperatorGeneration == in.OperatorGeneration &&
			current.EndpointID == in.EndpointID {
			commitErr = nil
		} else {
			commitErr = commit()
		}
	}
	if commitErr != nil {
		return nil, nil, false, commitErr
	}
	changed := false
	for _, rev := range revisions {
		changed = changed || rev.Appended
	}
	payloadVersion := svitlo.PageContractVersion
	mappingGaps := sched.MissingQueues
	if mappingGaps == nil {
		mappingGaps = []string{}
	}
	gapsJSON, _ := json.Marshal(mappingGaps)
	health := store.SvitloScopeHealth{
		GrantGeneration: cand.scope.GrantGeneration, RegionID: string(cand.region),
		OperatorID: string(cand.operator), EndpointID: cand.scope.EndpointID,
		PolicyRevision: cand.scope.PolicyRevision, OperatorGeneration: cand.scope.OperatorGeneration,
		LastSuccessAt: &fetchedAt, ConsecutiveFailures: 0, PayloadVersion: payloadVersion,
		Stale: false, Incompatible: false, MappingGaps: string(gapsJSON), UpdatedAt: fetchedAt,
	}
	if err := store.CommitSvitloScopeHealth(ctx, deps.db, health); err != nil {
		return nil, nil, false, err
	}
	result := &OperatorResult{
		Source: "svitlo", Region: cand.region, Operator: cand.operator, Role: source.OperatorRoleFallback,
		FetchedAt: fetchedAt, PayloadVersion: payloadVersion, Snapshots: snapshots,
		MappingGaps: mappingGaps, CacheMaxAge: svitloCacheMaxAge, HasCacheMaxAge: true,
		Generation: cand.generation, EndpointID: cand.scope.EndpointID,
		Health: model.SourceHealth{
			Source: "svitlo", Region: cand.region, Operator: cand.operator,
			LastSuccessAt: fetchedAt, PayloadVersion: payloadVersion, Declared: true, Enabled: true,
		},
	}
	return result, revisions, changed, nil
}

func (p *miyinvertorPoller) buildSvitloSnapshots(ctx context.Context, region model.RegionID, operator model.OperatorID, profile svitlo.Profile, sched svitlo.OperatorSchedule, fetchedAt time.Time) ([]model.Snapshot, []store.SvitloSnapshotInput, error) {
	location, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		return nil, nil, fmt.Errorf("%w: kyiv timezone unavailable", apperr.ErrPayloadIncompatible)
	}
	var snapshots []model.Snapshot
	var inputs []store.SvitloSnapshotInput
	for _, queue := range sched.Queues {
		for _, day := range queue.Days {
			atoms := make([]store.SvitloCoverageAtom, 0, len(day.Coverage))
			for _, cell := range day.Coverage {
				kind, ok := svitloCoverageKind(cell.Kind)
				if !ok {
					return nil, nil, fmt.Errorf("%w: unsupported coverage kind", apperr.ErrPayloadIncompatible)
				}
				atoms = append(atoms, store.SvitloCoverageAtom{Kind: kind, StartMinute: cell.StartMinute, EndMinute: cell.EndMinute})
			}
			coverageStore, err := store.ValidateSvitloCoverage(atoms)
			if err != nil {
				return nil, nil, fmt.Errorf("%w: invalid coverage partition", apperr.ErrPayloadIncompatible)
			}
			endpointID, ok := svitloEndpointID(string(region), string(operator))
			if !ok {
				return nil, nil, fmt.Errorf("%w: missing svitlo endpoint binding", apperr.ErrPayloadIncompatible)
			}
			state, digest := svitloSnapshotStateAndDigest(region, operator, profile.Endpoint, queue, day)
			intervals, storeIntervals, err := svitloIntervals(location, queue.Queue, day, state)
			if err != nil {
				return nil, nil, err
			}
			coverageModel := &model.Coverage{Version: coverageStore.Version, Digest: coverageStore.Digest, Atoms: make([]model.CoverageAtom, 0, len(coverageStore.Atoms))}
			for _, atom := range coverageStore.Atoms {
				kind := model.CoverageKind(atom.Kind)
				coverageModel.Atoms = append(coverageModel.Atoms, model.CoverageAtom{Kind: kind, StartMinute: atom.StartMinute, EndMinute: atom.EndMinute})
			}
			firstObserved := fetchedAt
			var observationDB *sql.DB
			if p.svitlo != nil {
				observationDB = p.svitlo.db
			}
			if observationDB == nil {
				observationDB = p.historyDB
			}
			if observationDB != nil {
				earliest, present, readErr := store.ReadSvitloFirstObserved(ctx, observationDB, store.SvitloFirstObservationKey{
					RegionID: string(region), OperatorID: string(operator), EndpointID: endpointID,
					QueueKey: queue.Queue, DateLabel: day.DateLabel, Digest: digest,
				})
				if readErr != nil {
					return nil, nil, markPersistenceFailure(fmt.Errorf("read svitlo observation: %w", readErr))
				}
				if present && !earliest.IsZero() {
					firstObserved = earliest
				}
			}
			id := svitloSnapshotID(region, operator, queue.Queue, day.DateLabel)
			snapshot := model.Snapshot{
				ID: id, Source: "svitlo", Region: region, Operator: operator,
				Queue: model.QueueKey(queue.Queue), DateLabel: day.DateLabel, State: state,
				Intervals: intervals,
				Provenance: model.Provenance{
					Source: "svitlo", Role: string(source.OperatorRoleFallback),
					PayloadVersion: svitlo.PageContractVersion, Digest: digest,
					FetchedAt: fetchedAt, FirstObservedAt: firstObserved,
				},
				Coverage: coverageModel,
			}
			if err := snapshot.Validate(); err != nil {
				return nil, nil, fmt.Errorf("%w: %v", apperr.ErrPayloadIncompatible, err)
			}
			snapshots = append(snapshots, snapshot)
			inputs = append(inputs, store.SvitloSnapshotInput{
				ID: id, RegionID: string(region), OperatorID: string(operator),
				EndpointID: endpointID, QueueKey: queue.Queue, DateLabel: day.DateLabel,
				PublicationState: string(state), FetchedAt: fetchedAt, FirstObservedAt: firstObserved,
				PayloadVersion: svitlo.PageContractVersion, CanonicalDigest: digest,
				SourceRole: string(source.OperatorRoleFallback), Intervals: storeIntervals, Coverage: atoms,
			})
		}
	}
	return snapshots, inputs, nil
}

func svitloCoverageKind(kind svitlo.CellKind) (string, bool) {
	switch kind {
	case svitlo.KindDefinite:
		return store.SvitloKindDefinite, true
	case svitlo.KindPossible:
		return store.SvitloKindPossible, true
	case svitlo.KindUnknown:
		return store.SvitloKindUnknown, true
	case svitlo.KindOn:
		return store.SvitloKindClearance, true
	default:
		return "", false
	}
}

func svitloIntervals(location *time.Location, queue string, day svitlo.Day, state model.PublicationState) ([]model.Interval, []store.SvitloSnapshotInterval, error) {
	if state != model.StateScheduled {
		return nil, nil, nil
	}
	date, err := time.ParseInLocation("2006-01-02", day.DateLabel, location)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: invalid proved date", apperr.ErrPayloadIncompatible)
	}
	var intervals []model.Interval
	var storeIntervals []store.SvitloSnapshotInterval
	for _, cell := range day.Cells {
		var certainty model.Certainty
		switch cell.Kind {
		case svitlo.KindDefinite:
			certainty = model.CertaintyDefinite
		case svitlo.KindPossible:
			certainty = model.CertaintyPossible
		default:
			continue
		}
		if cell.EndMinute <= cell.StartMinute {
			continue
		}
		start := kyivMinuteInstant(date, cell.StartMinute, location)
		end := kyivMinuteInstant(date, cell.EndMinute, location)
		id := fmt.Sprintf("svitlo-%s-%s-%d-%d-%s", queue, day.DateLabel, cell.StartMinute, cell.EndMinute, certainty)
		intervals = append(intervals, model.Interval{
			ID: id, Queue: model.QueueKey(queue), DateLabel: day.DateLabel,
			Start: start, End: end, Certainty: certainty,
		})
		storeIntervals = append(storeIntervals, store.SvitloSnapshotInterval{
			ID: id, QueueKey: queue, DateLabel: day.DateLabel,
			Start: start, End: end, Certainty: string(certainty),
		})
	}
	return intervals, storeIntervals, nil
}

func svitloSnapshotID(region model.RegionID, operator model.OperatorID, queue string, dateLabel string) string {
	return fmt.Sprintf("svitlo-%s-%s-%s-%s", region, operator, strings.ReplaceAll(queue, ".", "-"), dateLabel)
}

func kyivMinuteInstant(date time.Time, minute int, location *time.Location) time.Time {
	day := date
	if minute == 1440 {
		day = date.AddDate(0, 0, 1)
		minute = 0
	}
	return time.Date(day.Year(), day.Month(), day.Day(), minute/60, minute%60, 0, 0, location).UTC()
}

// svitloSnapshotStateAndDigest is the canonical snapshot identity shared by
// scheduled polling and delivery refresh. It covers the exact endpoint,
// region, operator, queue identity, proven Kyiv date, publication state,
// tentative flag and explicit coverage partition. Unchanged content keeps its
// digest, while a tentative day is always unpublished rather than confirmed.
func svitloSnapshotStateAndDigest(region model.RegionID, operator model.OperatorID, endpoint string, queue svitlo.Queue, day svitlo.Day) (model.PublicationState, string) {
	state := model.StateUnknown
	switch {
	case day.Tentative:
		state = model.StateUnpublished
	case day.State == svitlo.DayStateScheduled:
		state = model.StateScheduled
	}
	cells := day.Coverage
	if len(cells) == 0 {
		cells = day.Cells
	}
	h := sha256.New()
	parts := []string{"svitlo", endpoint, string(region), string(operator), queue.Queue, queue.ExternalID,
		day.DateLabel, string(state), fmt.Sprintf("%t", day.Tentative)}
	atoms := make([]string, 0, len(cells))
	for _, atom := range cells {
		atoms = append(atoms, fmt.Sprintf("%s:%d-%d", atom.Kind, atom.StartMinute, atom.EndMinute))
	}
	sort.Strings(atoms)
	parts = append(parts, atoms...)
	for _, part := range parts {
		fmt.Fprintf(h, "%d:%s\n", len(part), part)
	}
	return state, hex.EncodeToString(h.Sum(nil))
}

