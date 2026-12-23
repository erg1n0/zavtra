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
	"log/slog"
	"strconv"
	"strings"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/alert/quiettime"
	"energy-mk/internal/delivery"
	"energy-mk/internal/logging"
	"energy-mk/internal/profile"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/schedule/status"
	"energy-mk/internal/source/ranok"
	"energy-mk/internal/store"
	"energy-mk/internal/telegram"
	tursogo "turso.tech/database/tursogo"
)

var errBoundaryInvalid = errors.New("quiet boundary no longer eligible")

type quietFailure struct {
	reason store.ReasonCode
}

// quietSnapshotFailure returns the first failing schedule predicate among the
// snapshot causes. It never inspects profile ownership or settings.
func quietSnapshotFailure(ctx context.Context, p *Pipeline, reader appSQLReader, view alert.BoundaryView, now time.Time) (store.ReasonCode, bool, error) {
	snapshots, err := p.loadSnapshotsReader(ctx, reader, view.Profile.Region, view.Profile.Operator, view.Profile.Queue)
	if err != nil {
		return "", false, err
	}
	resolver, err := status.New(p.clock)
	if err != nil {
		return "", false, fmt.Errorf("build boundary resolver: %w", err)
	}
	today := resolver.Now(snapshots, view.Profile.Queue)
	if today.Snapshot.ID == "" {
		// A truly missing snapshot resolves as unpublished; only an empty
		// identity distinguishes absence from a publication state.
		return "snapshot_absent", true, nil
	}
	if today.Stale {
		return "snapshot_stale", true, nil
	}
	if today.UnavailableReason != "" {
		return "source_unusable", true, nil
	}
	if today.State != model.StateScheduled && today.State != model.StateNoScheduledOutages {
		switch today.State {
		case model.StateUnpublished:
			return "snapshot_unpublished", true, nil
		case model.StateUnknown:
			return "snapshot_unknown", true, nil
		default:
			return "source_unusable", true, nil
		}
	}
	resolved := resolver.Today(snapshots, view.Profile.Queue)
	if view.Tomorrow {
		resolved = resolver.Tomorrow(snapshots, view.Profile.Queue)
	}
	if resolved.Label != view.DateLabel {
		return "wrong_target_date", true, nil
	}
	return "", false, nil
}

// quietCandidateSettings is the transactionally rechecked live profile state.
// It carries only fields needed to name the failing predicate; ownership and
// deletion are decided by admitQuietCandidate.
type quietCandidateSettings struct {
	Region, Operator, Queue string
	QuietStart, QuietEnd    int
	HasQuiet                bool
	NotificationsEnabled    bool
	PausedUntil             time.Time
}

// admitQuietCandidate is the admission guard, not a suppression cause. It
// verifies current ownership, activity, chat identity, block and deletion
// state. Any loss here means no row; deletion always wins.
func admitQuietCandidate(ctx context.Context, tx *sql.Tx, view alert.BoundaryView) (quietCandidateSettings, bool, error) {
	var settings quietCandidateSettings
	var start, end, paused sql.NullString
	var enabled int
	err := tx.QueryRowContext(ctx, `SELECT p.region_id,p.operator_id,p.queue_key,p.dnd_start,p.dnd_end,p.notifications_enabled,p.paused_until
FROM profiles p JOIN users u ON u.id=p.user_id
WHERE p.id=? AND p.user_id=? AND p.active=1 AND u.chat_id=?
 AND p.deletion_requested=0 AND u.deletion_requested=0 AND u.blocked=0`,
		view.Profile.ID, int64(view.Profile.UserID), int64(view.Profile.ChatID)).Scan(&settings.Region, &settings.Operator, &settings.Queue, &start, &end, &enabled, &paused)
	if errors.Is(err, sql.ErrNoRows) {
		return quietCandidateSettings{}, false, nil
	}
	if err != nil {
		return quietCandidateSettings{}, false, fmt.Errorf("read quiet candidate admission: %w", err)
	}
	settings.NotificationsEnabled = enabled == 1
	if start.Valid && end.Valid {
		if window, err := profile.ParseQuietHours(start.String, end.String); err == nil {
			settings.HasQuiet = true
			settings.QuietStart = window.StartMinute
			settings.QuietEnd = window.EndMinute
		}
	}
	if paused.Valid {
		settings.PausedUntil = parseTime(paused.String)
	}
	return settings, true, nil
}

func normalizeQuietMinute(minute int) int {
	minute %= 24 * 60
	if minute < 0 {
		minute += 24 * 60
	}
	return minute
}

func insideQuietWindow(startMinute, endMinute int, now time.Time, kyiv *time.Location) bool {
	if normalizeQuietMinute(startMinute) == normalizeQuietMinute(endMinute) {
		return false
	}
	local := now.In(kyiv)
	day := time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, kyiv)
	for offset := -1; offset <= 1; offset++ {
		start, end := quiettime.Occurrence(day.AddDate(0, 0, offset), startMinute, endMinute)
		if !now.Before(start) && now.Before(end) {
			return true
		}
	}
	return false
}

// quietFailingCause rechecks the candidate's exact evidence in deterministic
// order and returns the first failing predicate. An empty reason means the
// opportunity still materializes, so no suppression is recorded. A failing
// predicate is recorded because its evidence is present, never because it
// became true.
func quietFailingCause(ctx context.Context, p *Pipeline, reader appSQLReader, view alert.BoundaryView, settings quietCandidateSettings, sourceID string, epoch int64, now time.Time) (store.ReasonCode, error) {
	ctx = p.gateSvitloRead(ctx, reader)
	kyiv, err := time.LoadLocation(status.KyivZone)
	if err != nil {
		return "", fmt.Errorf("load quiet boundary location: %w", err)
	}
	captured := view.Profile.Settings.Quiet
	if captured == nil {
		return "boundary_timing_invalid", nil
	}
	occurrenceStart, occurrenceEnd := quiettime.Occurrence(view.Start.In(kyiv), captured.StartMinute, captured.EndMinute)
	if !occurrenceStart.Equal(view.Start) || !occurrenceEnd.Equal(view.End) {
		return "boundary_timing_invalid", nil
	}
	expires := view.End.Add(alert.DefaultPostWindowGrace)
	if view.Pre {
		expires = view.Start
	}
	if !now.Before(expires) {
		return "boundary_expired_during_pacing", nil
	}
	if settings.HasQuiet && insideQuietWindow(settings.QuietStart, settings.QuietEnd, now, kyiv) {
		return "quiet_hours", nil
	}
	if !settings.HasQuiet ||
		normalizeQuietMinute(settings.QuietStart) != normalizeQuietMinute(captured.StartMinute) ||
		normalizeQuietMinute(settings.QuietEnd) != normalizeQuietMinute(captured.EndMinute) {
		return "boundary_timing_invalid", nil
	}
	if settings.PausedUntil.After(now) {
		return "manual_pause", nil
	}
	if !settings.NotificationsEnabled {
		return "notifications_disabled", nil
	}
	if settings.Region != string(view.Profile.Region) || settings.Operator != string(view.Profile.Operator) || settings.Queue != string(view.Profile.Queue) {
		return "scope_changed", nil
	}
	currentSource, currentEpoch, err := boundaryActivation(ctx, reader, view.Profile.ID)
	if err != nil {
		return "", err
	}
	if currentSource != sourceID || currentEpoch != epoch {
		return "source_epoch_changed", nil
	}
	reason, failed, err := quietSnapshotFailure(ctx, p, reader, view, now)
	if err != nil {
		return "", err
	}
	if failed {
		return reason, nil
	}
	return "", nil
}

func boundaryActivation(ctx context.Context, reader appSQLReader, profileID string) (string, int64, error) {
	authority, err := readProfileAuthority(ctx, reader, profileID)
	if err != nil {
		return "", 0, err
	}
	return string(authority.Source), authority.Epoch, nil
}

func recordQuietSuppression(ctx context.Context, p *Pipeline, view alert.BoundaryView, group, sourceID string, epoch int64) error {
	kind, boundary := "quiet_postwindow", "end"
	if view.Pre {
		kind, boundary = "quiet_prewindow", "pre"
	}
	fact := store.Suppression{
		UserID: int64(view.Profile.UserID), ProfileID: view.Profile.ID, Kind: kind, BoundaryKind: boundary,
		TargetDate: view.DateLabel, TriggerSlot: view.Start, Source: sourceID,
		Region: string(view.Profile.Region), Operator: string(view.Profile.Operator), Queue: string(view.Profile.Queue),
		SourceEpoch: epoch,
	}
	if !view.Pre {
		fact.TriggerSlot = view.End
	}
	prefix := "frozen:" + hex.EncodeToString([]byte(group)) + ":"
	var decisionID string
	var committed bool
	err := retryBoundaryTransaction(ctx, func() error {
		decisionID, committed = "", false
		return store.WithTx(ctx, p.db, func(tx *sql.Tx) error {
			// Admission guards and the failing cause are separate decisions.
			// Ownership, activity, block, deletion and an already-frozen
			// equivalent intent mean no row at all.
			settings, admitted, err := admitQuietCandidate(ctx, tx, view)
			if err != nil {
				return err
			}
			if !admitted {
				return nil
			}
			var equivalent int
			if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM intents WHERE dedup_key>=? AND dedup_key<?)`, prefix, prefix+"~").Scan(&equivalent); err != nil {
				return fmt.Errorf("check equivalent quiet intent: %w", err)
			}
			if equivalent != 0 {
				return nil
			}
			transactionNow := p.clock.Now()
			// Recheck the exact evidence; the first failing predicate is
			// persisted even though that predicate cannot become true.
			reason, err := quietFailingCause(ctx, p, tx, view, settings, sourceID, epoch, transactionNow)
			if err != nil {
				return err
			}
			if reason == "" {
				return nil
			}
			fact.Reason = reason
			fact.DecidedAt = transactionNow
			fact.ExpiresAt = transactionNow.Add(180 * 24 * time.Hour)
			id, inserted, err := store.AdmitSuppressionTx(ctx, tx, fact)
			if err != nil {
				return err
			}
			if inserted {
				decisionID, committed = id, true
			}
			return nil
		})
	})
	if err != nil {
		return err
	}
	if committed {
		newDeliveryDiagnostics(p.logger).InfoContext(ctx, "notification decision committed",
			"delivery_id", decisionID,
			"reason_code", string(fact.Reason),
			"description_version", 1,
			"decided_at", fact.DecidedAt.UTC().Format(time.RFC3339Nano),
			"source", fact.Source,
			"region", fact.Region,
			"operator", fact.Operator,
			"queue", fact.Queue,
		)
	}
	return nil
}

type quietBoundaryMaterializer struct {
	pipeline *Pipeline
	pacer    delivery.Pacer
}

type boundaryRevision struct {
	ID     string                 `json:"id"`
	Digest string                 `json:"digest"`
	State  model.PublicationState `json:"state"`
}

type frozenBoundaryPayload struct {
	Text                  string             `json:"text"`
	RequiresFreshSchedule bool               `json:"requires_fresh_schedule"`
	Quiet                 string             `json:"quiet"`
	BoundaryStart         time.Time          `json:"boundary_start"`
	BoundaryEnd           time.Time          `json:"boundary_end"`
	BoundaryPre           bool               `json:"boundary_pre"`
	BoundaryDate          string             `json:"boundary_date"`
	PartIndex             int                `json:"part_index"`
	PartCount             int                `json:"part_count"`
	Revisions             []boundaryRevision `json:"boundary_revisions"`
}

// postQuietBoundaryMaterializer is the production boundary adapter. The
// pre-quiet opportunity is retired, so the evaluator's pre-window view never
// reaches materialization or its pre-intent suppression path. The wrapped
// materializer still recognizes persisted pre-window work for legacy handling.
type postQuietBoundaryMaterializer struct{ inner alert.BoundaryMaterializer }

func (m postQuietBoundaryMaterializer) Materialize(ctx context.Context, view alert.BoundaryView) error {
	if view.Pre {
		return nil
	}
	return m.inner.Materialize(ctx, view)
}

func (m *quietBoundaryMaterializer) Materialize(ctx context.Context, view alert.BoundaryView) error {
	p := m.pipeline
	ctx = p.gateSvitloRead(ctx, p.db)
	kind, boundary := string(alert.KindQuietPostwindow), "end"
	if view.Pre {
		kind, boundary = string(alert.KindQuietPrewindow), "pre"
	}
	group := fmt.Sprintf("quiet|%s|%s|%s|%s", view.Profile.ID, boundary, view.Start.UTC().Format(time.RFC3339Nano), view.DateLabel)
	_, found, err := store.LoadFrozenIntents(ctx, p.db, group)
	if err != nil {
		return fmt.Errorf("load frozen quiet boundary: %w", err)
	}
	if found {
		return nil
	}
	expires := view.End.Add(alert.DefaultPostWindowGrace)
	if view.Pre {
		expires = view.Start
	}
	entry := p.clock.Now()
	if !entry.Before(expires) || (!view.Pre && entry.Before(view.End)) {
		// Outside a genuine milestone: no candidate ever existed.
		return nil
	}
	if err := m.pacer.Wait(ctx, view.Profile.ChatID); err != nil {
		return fmt.Errorf("pace quiet boundary: %w", err)
	}
	now := p.clock.Now()
	sourceID, epoch, err := boundaryActivation(ctx, p.db, view.Profile.ID)
	if err != nil {
		return fmt.Errorf("read boundary activation: %w", err)
	}
	suppress := func() error {
		return recordQuietSuppression(ctx, p, view, group, sourceID, epoch)
	}
	if !now.Before(expires) {
		// The live candidate expired while pacing.
		return suppress()
	}
	snapshots, err := p.loadSnapshots(ctx, view.Profile.Region, view.Profile.Operator, view.Profile.Queue)
	if err != nil {
		return err
	}
	resolver, err := status.New(p.clock)
	if err != nil {
		return fmt.Errorf("build boundary resolver: %w", err)
	}
	today := resolver.Now(snapshots, view.Profile.Queue)
	if today.Snapshot.ID == "" || today.Stale || today.UnavailableReason != "" {
		return suppress()
	}
	if today.State != model.StateScheduled && today.State != model.StateNoScheduledOutages {
		return suppress()
	}
	var resolved status.DayView
	if view.Tomorrow {
		resolved = resolver.Tomorrow(snapshots, view.Profile.Queue)
	} else {
		resolved = resolver.Today(snapshots, view.Profile.Queue)
	}
	if resolved.Label != view.DateLabel {
		return suppress()
	}
	converted := dayView(resolved)
	converted.FetchedAt = fetchedAtFor(snapshots, view.Profile.Region, view.Profile.Operator, view.Profile.Queue, resolved.Label)
	texts := telegram.RenderTodayMessages(converted)
	if view.Tomorrow {
		texts = telegram.RenderTomorrowMessages(converted)
	}
	revisions := make([]boundaryRevision, 0, len(snapshots))
	for _, snapshot := range snapshots {
		revisions = append(revisions, boundaryRevision{ID: snapshot.ID, Digest: snapshot.Provenance.Digest, State: snapshot.State})
	}
	parts := make([]store.FrozenIntent, 0, len(texts))
	for i, text := range texts {
		payload, err := json.Marshal(frozenBoundaryPayload{Text: text, RequiresFreshSchedule: true, Quiet: string(delivery.QuietSuppress), BoundaryStart: view.Start, BoundaryEnd: view.End, BoundaryPre: view.Pre, BoundaryDate: view.DateLabel, PartIndex: i, PartCount: len(texts), Revisions: revisions})
		if err != nil {
			return fmt.Errorf("encode boundary part: %w", err)
		}
		hash := sha256.Sum256(payload)
		parts = append(parts, store.FrozenIntent{IntentID: rand.Text(), DeliveryID: rand.Text(), UserID: int64(view.Profile.UserID), ChatID: int64(view.Profile.ChatID), ProfileID: view.Profile.ID, Kind: kind, Payload: string(payload), PayloadHash: hex.EncodeToString(hash[:]), NotBefore: formatTime(now), ExpiresAt: formatTime(expires), CreatedAt: formatTime(now), SourceID: sourceID, SourceEpoch: epoch, ProvenanceOrigin: "payload"})
	}
	guard := func(ctx context.Context, tx *sql.Tx) error {
		var count int
		err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM profiles p JOIN users u ON u.id=p.user_id WHERE p.id=? AND p.user_id=? AND p.active=1 AND p.notifications_enabled=1 AND p.deletion_requested=0 AND u.deletion_requested=0 AND u.blocked=0 AND u.chat_id=? AND p.region_id=? AND p.operator_id=? AND p.queue_key=? AND p.dnd_start=? AND p.dnd_end=?`, view.Profile.ID, int64(view.Profile.UserID), int64(view.Profile.ChatID), string(view.Profile.Region), string(view.Profile.Operator), string(view.Profile.Queue), fmt.Sprintf("%02d:%02d", view.Profile.Settings.Quiet.StartMinute/60, view.Profile.Settings.Quiet.StartMinute%60), fmt.Sprintf("%02d:%02d", view.Profile.Settings.Quiet.EndMinute/60, view.Profile.Settings.Quiet.EndMinute%60)).Scan(&count)
		if err != nil {
			return err
		}
		if count != 1 {
			return errBoundaryInvalid
		}
		currentEpoch, epochErr := profileAuthorityEpoch(ctx, tx, view.Profile.ID, sourceID)
		if epochErr != nil || currentEpoch != epoch {
			return errBoundaryInvalid
		}
		verdict, err := (&quietBoundaryGuard{pipeline: p}).CheckBoundary(ctx, tx, delivery.BoundaryRequest{
			UserID: view.Profile.UserID, ChatID: view.Profile.ChatID, ProfileID: view.Profile.ID,
			SourceID: sourceID, Payload: parts[0].Payload, Now: p.clock.Now(),
		})
		if err != nil {
			return err
		}
		if !verdict.Eligible {
			return errBoundaryInvalid
		}
		return nil
	}
	err = retryBoundaryTransaction(ctx, func() error {
		_, _, err := store.InsertFrozenIntents(ctx, p.db, group, parts, guard)
		return err
	})
	if errors.Is(err, errBoundaryInvalid) {
		return suppress()
	}
	return err
}

func retryBoundaryTransaction(ctx context.Context, transaction func() error) error {
	const maxRetries = 7
	log := logging.PersistenceLogger(ctx, nil)
	debug := logging.DiagnosticEnabled(ctx, log, slog.LevelDebug)
	trace := debug && logging.DiagnosticEnabled(ctx, log, logging.LevelTrace)
	var start time.Time
	if debug {
		start = time.Now()
	}
	// Flush only after replay is over, never between a busy result and its timer.
	var steps [maxRetries]struct {
		class   string
		elapsed time.Duration
	}
	var err error
	var retries int
	exhausted := false
	for {
		err = transaction()
		// Existing stale-snapshot replay policy only. Diagnostics never infer
		// busy from this text or from the fact that replay was permitted.
		retryable := errors.Is(err, tursogo.ErrTursoBusy) ||
			(errors.Is(err, tursogo.ErrTursoGeneric) && strings.Contains(err.Error(), "database snapshot is stale, rollback and retry the transaction"))
		if !retryable || retries == maxRetries {
			if retries == 0 {
				return err
			}
			exhausted = retryable
			break
		}
		var waitStart time.Time
		if trace {
			waitStart = time.Now()
		}
		timer := time.NewTimer(time.Millisecond)
		interrupted := false
		select {
		case <-ctx.Done():
			timer.Stop()
			interrupted = true
		case <-timer.C:
		}
		if trace {
			steps[retries].elapsed = time.Since(waitStart)
			steps[retries].class = store.StorageClass(err)
		}
		if interrupted {
			err = fmt.Errorf("retry quiet boundary transaction: %w", ctx.Err())
			break
		}
		retries++
	}
	if debug {
		summary := logging.PersistenceEvent{Operation: "quiet_boundary", Stage: "retry", Attempt: retries + 1, Duration: time.Since(start), Outcome: "recovered"}
		if err != nil {
			summary.Outcome, summary.Class = "failed", store.StorageClass(err)
			if exhausted {
				summary.Outcome = "exhausted"
			}
		}
		if trace {
			for i, step := range steps {
				if step.class == "" {
					break
				}
				logging.PersistenceEvent{Operation: "quiet_boundary", Stage: "backoff", Attempt: i + 1, Duration: step.elapsed, Outcome: "retrying", Class: step.class}.Emit(ctx, log, logging.MsgDatabaseStep)
			}
		}
		summary.Emit(ctx, log, logging.MsgDatabaseTransaction)
	}
	return err
}

type quietBoundaryGuard struct{ pipeline *Pipeline }

func (g *quietBoundaryGuard) CheckBoundary(ctx context.Context, tx *sql.Tx, request delivery.BoundaryRequest) (delivery.BoundaryVerdict, error) {
	ctx = g.pipeline.gateSvitloRead(ctx, tx)
	var payload frozenBoundaryPayload
	if err := json.Unmarshal([]byte(request.Payload), &payload); err != nil {
		return delivery.BoundaryVerdict{}, fmt.Errorf("decode frozen boundary: %w", err)
	}
	if payload.BoundaryStart.IsZero() || payload.BoundaryEnd.IsZero() || payload.PartCount < 1 || payload.PartIndex < 0 || payload.PartIndex >= payload.PartCount {
		return delivery.BoundaryVerdict{}, nil
	}
	var region, operator, queue string
	var start, end sql.NullString
	err := tx.QueryRowContext(ctx, `SELECT p.region_id,p.operator_id,p.queue_key,p.dnd_start,p.dnd_end FROM profiles p JOIN users u ON u.id=p.user_id WHERE p.id=? AND p.user_id=? AND p.active=1 AND p.notifications_enabled=1 AND p.deletion_requested=0 AND u.deletion_requested=0 AND u.blocked=0 AND u.chat_id=?`, request.ProfileID, int64(request.UserID), int64(request.ChatID)).Scan(&region, &operator, &queue, &start, &end)
	if errors.Is(err, sql.ErrNoRows) {
		return delivery.BoundaryVerdict{}, nil
	}
	if err != nil {
		return delivery.BoundaryVerdict{}, fmt.Errorf("read boundary profile: %w", err)
	}
	if !start.Valid || !end.Valid {
		return delivery.BoundaryVerdict{}, nil
	}
	window, err := profile.ParseQuietHours(start.String, end.String)
	if err != nil {
		return delivery.BoundaryVerdict{}, nil
	}
	loc, err := time.LoadLocation(status.KyivZone)
	if err != nil {
		return delivery.BoundaryVerdict{}, fmt.Errorf("load boundary location: %w", err)
	}
	resolvedStart, resolvedEnd := quiettime.Occurrence(payload.BoundaryStart.In(loc), window.StartMinute, window.EndMinute)
	if !resolvedStart.Equal(payload.BoundaryStart) || !resolvedEnd.Equal(payload.BoundaryEnd) {
		return delivery.BoundaryVerdict{}, nil
	}
	if payload.BoundaryPre {
		if request.Now.Before(payload.BoundaryStart.Add(-alert.DefaultPreWindowOffset)) || !request.Now.Before(payload.BoundaryStart) {
			return delivery.BoundaryVerdict{}, nil
		}
	} else if request.Now.Before(payload.BoundaryEnd) {
		return delivery.BoundaryVerdict{}, nil
	}
	var success sql.NullString
	var incompatible int
	err = tx.QueryRowContext(ctx, `SELECT last_success_at,incompatible FROM source_health WHERE source_id=? AND region_id=? AND operator_id=?`, request.SourceID, region, operator).Scan(&success, &incompatible)
	if errors.Is(err, sql.ErrNoRows) {
		return delivery.BoundaryVerdict{}, nil
	}
	if err != nil {
		return delivery.BoundaryVerdict{}, fmt.Errorf("read boundary source health: %w", err)
	}
	fresh := ranok.Freshness{Now: request.Now, Thresholds: g.pipeline.thresholds, HasLastSuccess: success.Valid && incompatible == 0}
	if success.Valid {
		fresh.LastSuccessAt = parseTime(success.String)
	}
	// Validate the frozen basis against the live authoritative operator
	// observation. Authority-projected revisions are named journal-<seq> and
	// live in the operator observation journal rather than the legacy snapshots
	// table; stored historical revisions (such as the previous-day coverage
	// snapshot) are still validated against snapshots below.
	authority, authorityErr := readOperatorAuthorityAny(ctx, tx, region, operator)
	if errors.Is(authorityErr, store.ErrUnsupportedRegionalPolicy) {
		return delivery.BoundaryVerdict{}, nil
	}
	if authorityErr != nil {
		return delivery.BoundaryVerdict{}, fmt.Errorf("read boundary authority: %w", store.Translate(authorityErr))
	}
	live := make(map[int64]store.OperatorPublication)
	if authority.Activation != nil && authority.Activation.Eligible && authority.Observation != nil &&
		authority.Activation.SourceID == request.SourceID {
		for _, publication := range authority.Observation.Publications {
			if publication.Source != request.SourceID || publication.Region != region ||
				publication.Operator != operator || publication.Queue != queue {
				continue
			}
			live[publication.JournalSeq] = publication
		}
	}
	frozenJournal := 0
	for _, revision := range payload.Revisions {
		if strings.HasPrefix(revision.ID, "journal-") {
			frozenJournal++
		}
	}
	if len(live) < frozenJournal {
		// Live authoritative schedule evidence is missing against the frozen basis.
		return delivery.BoundaryVerdict{}, nil
	}
	if len(live) > frozenJournal {
		// Newer authoritative revisions exist beyond the frozen basis; obsolete.
		return delivery.BoundaryVerdict{Superseded: true}, nil
	}
	todayUsable := false
	for _, revision := range payload.Revisions {
		var digest, state, label, fetched, first string
		var published sql.NullString
		var hasPublished int
		if seqText, ok := strings.CutPrefix(revision.ID, "journal-"); ok {
			seq, parseErr := strconv.ParseInt(seqText, 10, 64)
			if parseErr != nil {
				return delivery.BoundaryVerdict{}, fmt.Errorf("parse boundary journal revision %q: %w", revision.ID, parseErr)
			}
			publication, found := live[seq]
			if !found {
				// The captured authoritative revision no longer exists, so a
				// newer revision replaced it.
				return delivery.BoundaryVerdict{Superseded: true}, nil
			}
			digest, state, label, fetched, first = publication.Digest, publication.State, publication.DateLabel, publication.FetchedAt, publication.CreatedAt
			published = publication.PublishedAt
			if publication.PublishedAt.Valid {
				hasPublished = 1
			}
		} else {
			err := tx.QueryRowContext(ctx, `SELECT canonical_digest,publication_state,date_label,fetched_at,first_observed_at,published_at,has_published_at FROM snapshots WHERE id=? AND source_id=? AND region_id=? AND operator_id=? AND queue_key=?`, revision.ID, request.SourceID, region, operator, queue).Scan(&digest, &state, &label, &fetched, &first, &published, &hasPublished)
			if errors.Is(err, sql.ErrNoRows) {
				// The captured revision no longer exists at the same count, so a
				// newer revision replaced it.
				return delivery.BoundaryVerdict{Superseded: true}, nil
			}
			if err != nil {
				return delivery.BoundaryVerdict{}, fmt.Errorf("read boundary revision: %w", err)
			}
		}
		if digest != revision.Digest || state != string(revision.State) {
			return delivery.BoundaryVerdict{Superseded: true}, nil
		}
		if label == request.Now.In(loc).Format("2006-01-02") {
			snapshot := model.Snapshot{State: model.PublicationState(state), Provenance: model.Provenance{FetchedAt: parseTime(fetched), FirstObservedAt: parseTime(first), HasPublishedAt: hasPublished != 0}}
			if published.Valid {
				snapshot.Provenance.PublishedAt = parseTime(published.String)
			}
			todayUsable = (snapshot.State == model.StateScheduled || snapshot.State == model.StateNoScheduledOutages) && !fresh.Stale(snapshot)
		}
	}
	return delivery.BoundaryVerdict{Eligible: todayUsable}, nil
}
