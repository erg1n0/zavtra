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
	"strings"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/alert/quiettime"
	"energy-mk/internal/delivery"
	"energy-mk/internal/profile"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/schedule/status"
	"energy-mk/internal/source/ranok"
	"energy-mk/internal/store"
	"energy-mk/internal/telegram"
	tursogo "turso.tech/database/tursogo"
)

var errBoundaryInvalid = errors.New("quiet boundary no longer eligible")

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

func (m *quietBoundaryMaterializer) Materialize(ctx context.Context, view alert.BoundaryView) error {
	p := m.pipeline
	kind := string(alert.KindQuietPostwindow)
	boundary := "end"
	if view.Pre {
		kind = string(alert.KindQuietPrewindow)
		boundary = "pre"
	}
	group := fmt.Sprintf("quiet|%s|%s|%s|%s", view.Profile.ID, boundary, view.Start.UTC().Format(time.RFC3339Nano), view.DateLabel)
	_, found, err := store.LoadFrozenIntents(ctx, p.db, group)
	if err != nil {
		return fmt.Errorf("load frozen quiet boundary: %w", err)
	}
	if found {
		return nil
	}
	if err := m.pacer.Wait(ctx, view.Profile.ChatID); err != nil {
		return fmt.Errorf("pace quiet boundary: %w", err)
	}
	now := p.clock.Now()
	expires := view.End.Add(alert.DefaultPostWindowGrace)
	if view.Pre {
		expires = view.Start
	}
	if !now.Before(expires) || (!view.Pre && now.Before(view.End)) {
		return nil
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
	if today.Stale || (today.State != model.StateScheduled && today.State != model.StateNoScheduledOutages) {
		return nil
	}
	var resolved status.DayView
	if view.Tomorrow {
		resolved = resolver.Tomorrow(snapshots, view.Profile.Queue)
	} else {
		resolved = resolver.Today(snapshots, view.Profile.Queue)
	}
	if resolved.Label != view.DateLabel {
		return nil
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
	var sourceID string
	var epoch int64
	if err := p.db.QueryRowContext(ctx, `
SELECT COALESCE(
 (SELECT a.source_id FROM source_activation a JOIN profiles pr ON pr.id=? AND pr.region_id=a.region_id),
 (SELECT s.source_id FROM source_activation s WHERE s.region_id=''), ''),
COALESCE(
 (SELECT a.epoch FROM source_activation a JOIN profiles pr ON pr.id=? AND pr.region_id=a.region_id),
 (SELECT s.epoch FROM source_activation s WHERE s.region_id=''), 0)`,
		view.Profile.ID, view.Profile.ID).Scan(&sourceID, &epoch); err != nil {
		return fmt.Errorf("read boundary activation: %w", err)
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
		err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM profiles p JOIN users u ON u.id=p.user_id WHERE p.id=? AND p.user_id=? AND p.active=1 AND p.notifications_enabled=1 AND p.deletion_requested=0 AND u.deletion_requested=0 AND u.blocked=0 AND u.chat_id=? AND p.region_id=? AND p.operator_id=? AND p.queue_key=? AND p.dnd_start=? AND p.dnd_end=? AND (SELECT COALESCE((SELECT a.epoch FROM source_activation a JOIN profiles pr ON pr.id=p.id AND pr.region_id=a.region_id AND a.source_id=?),(SELECT g.epoch FROM source_activation g WHERE g.region_id='' AND g.source_id=?),-1))=?`, view.Profile.ID, int64(view.Profile.UserID), int64(view.Profile.ChatID), string(view.Profile.Region), string(view.Profile.Operator), string(view.Profile.Queue), fmt.Sprintf("%02d:%02d", view.Profile.Settings.Quiet.StartMinute/60, view.Profile.Settings.Quiet.StartMinute%60), fmt.Sprintf("%02d:%02d", view.Profile.Settings.Quiet.EndMinute/60, view.Profile.Settings.Quiet.EndMinute%60), sourceID, sourceID, epoch).Scan(&count)
		if count != 1 {
			return errBoundaryInvalid
		}
		allowed, err := (&quietBoundaryGuard{pipeline: p}).CheckBoundary(ctx, tx, delivery.BoundaryRequest{
			UserID: view.Profile.UserID, ChatID: view.Profile.ChatID, ProfileID: view.Profile.ID,
			SourceID: sourceID, Payload: parts[0].Payload, Now: p.clock.Now(),
		})
		if err != nil {
			return err
		}
		if !allowed {
			return errBoundaryInvalid
		}
		return nil
	}
	err = retryBoundaryTransaction(ctx, func() error {
		_, _, err := store.InsertFrozenIntents(ctx, p.db, group, parts, guard)
		return err
	})
	if errors.Is(err, errBoundaryInvalid) {
		return nil
	}
	return err
}

func retryBoundaryTransaction(ctx context.Context, transaction func() error) error {
	for attempt := 0; ; attempt++ {
		err := transaction()
		retryable := errors.Is(err, tursogo.ErrTursoBusy) ||
			(errors.Is(err, tursogo.ErrTursoGeneric) && strings.Contains(err.Error(), "database snapshot is stale, rollback and retry the transaction"))
		if !retryable || attempt == 7 {
			return err
		}
		timer := time.NewTimer(time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return fmt.Errorf("retry quiet boundary transaction: %w", ctx.Err())
		case <-timer.C:
		}
	}
}

type quietBoundaryGuard struct{ pipeline *Pipeline }

func (g *quietBoundaryGuard) CheckBoundary(ctx context.Context, tx *sql.Tx, request delivery.BoundaryRequest) (bool, error) {
	var payload frozenBoundaryPayload
	if err := json.Unmarshal([]byte(request.Payload), &payload); err != nil {
		return false, fmt.Errorf("decode frozen boundary: %w", err)
	}
	if payload.BoundaryStart.IsZero() || payload.BoundaryEnd.IsZero() || payload.PartCount < 1 || payload.PartIndex < 0 || payload.PartIndex >= payload.PartCount {
		return false, nil
	}
	var region, operator, queue string
	var start, end sql.NullString
	err := tx.QueryRowContext(ctx, `SELECT p.region_id,p.operator_id,p.queue_key,p.dnd_start,p.dnd_end FROM profiles p JOIN users u ON u.id=p.user_id WHERE p.id=? AND p.user_id=? AND p.active=1 AND p.notifications_enabled=1 AND p.deletion_requested=0 AND u.deletion_requested=0 AND u.blocked=0 AND u.chat_id=?`, request.ProfileID, int64(request.UserID), int64(request.ChatID)).Scan(&region, &operator, &queue, &start, &end)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read boundary profile: %w", err)
	}
	if !start.Valid || !end.Valid {
		return false, nil
	}
	window, err := profile.ParseQuietHours(start.String, end.String)
	if err != nil {
		return false, nil
	}
	loc, err := time.LoadLocation(status.KyivZone)
	if err != nil {
		return false, fmt.Errorf("load boundary location: %w", err)
	}
	resolvedStart, resolvedEnd := quiettime.Occurrence(payload.BoundaryStart.In(loc), window.StartMinute, window.EndMinute)
	if !resolvedStart.Equal(payload.BoundaryStart) || !resolvedEnd.Equal(payload.BoundaryEnd) {
		return false, nil
	}
	if payload.BoundaryPre {
		if request.Now.Before(payload.BoundaryStart.Add(-alert.DefaultPreWindowOffset)) || !request.Now.Before(payload.BoundaryStart) {
			return false, nil
		}
	} else if request.Now.Before(payload.BoundaryEnd) {
		return false, nil
	}
	var success sql.NullString
	var incompatible int
	err = tx.QueryRowContext(ctx, `SELECT last_success_at,incompatible FROM source_health WHERE source_id=? AND region_id=? AND operator_id=?`, request.SourceID, region, operator).Scan(&success, &incompatible)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read boundary source health: %w", err)
	}
	fresh := ranok.Freshness{Now: request.Now, Thresholds: g.pipeline.thresholds, HasLastSuccess: success.Valid && incompatible == 0}
	if success.Valid {
		fresh.LastSuccessAt = parseTime(success.String)
	}
	var total int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM snapshots WHERE source_id=? AND region_id=? AND operator_id=? AND queue_key=?`, request.SourceID, region, operator, queue).Scan(&total); err != nil {
		return false, fmt.Errorf("count boundary revisions: %w", err)
	}
	if total != len(payload.Revisions) {
		return false, nil
	}
	todayUsable := false
	for _, revision := range payload.Revisions {
		var digest, state, label, fetched, first string
		var published sql.NullString
		var hasPublished int
		err := tx.QueryRowContext(ctx, `SELECT canonical_digest,publication_state,date_label,fetched_at,first_observed_at,published_at,has_published_at FROM snapshots WHERE id=? AND source_id=? AND region_id=? AND operator_id=? AND queue_key=?`, revision.ID, request.SourceID, region, operator, queue).Scan(&digest, &state, &label, &fetched, &first, &published, &hasPublished)
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		if err != nil {
			return false, fmt.Errorf("read boundary revision: %w", err)
		}
		if digest != revision.Digest || state != string(revision.State) {
			return false, nil
		}
		if label == request.Now.In(loc).Format("2006-01-02") {
			snapshot := model.Snapshot{State: model.PublicationState(state), Provenance: model.Provenance{FetchedAt: parseTime(fetched), FirstObservedAt: parseTime(first), HasPublishedAt: hasPublished != 0}}
			if published.Valid {
				snapshot.Provenance.PublishedAt = parseTime(published.String)
			}
			todayUsable = (snapshot.State == model.StateScheduled || snapshot.State == model.StateNoScheduledOutages) && !fresh.Stale(snapshot)
		}
	}
	return todayUsable, nil
}
