package app

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"energy-mk/internal/schedule/model"
	"energy-mk/internal/schedule/status"
	"energy-mk/internal/store"
	"energy-mk/internal/telegram"
)

// SelectedScheduleRequest names one exact scope and instant for the unified
// selected-source schedule view.
type SelectedScheduleRequest struct {
	Region     model.RegionID
	Operator   model.OperatorID
	Queue      model.QueueKey
	Source     model.SourceID
	Now        time.Time
	Tomorrow   bool
	Emergency  status.EmergencyState
	RegionName string
}

// SelectedScheduleView is the stable unified selected-source view consumed by
// commands, preview, alerts and delivery. Only the selected source authority
// and exact queue/date coverage contribute.
type SelectedScheduleView struct {
	Region           model.RegionID
	Operator         model.OperatorID
	Queue            model.QueueKey
	Source           model.SourceID
	SelectionKind    string
	GrantGeneration  int64
	Label            string
	ExplicitCoverage bool
	CoverageUnknown  bool
	Now              status.NowView
	Day              status.DayView
	TelegramNow      telegram.NowView
	TelegramDay      telegram.DayView
}

// BuildSelectedScheduleView resolves one exact selected-source scope into the
// unified status and Telegram views. Snapshots from any other source are
// excluded; when req.Source is empty the selected source is the newest source
// for the requested queue and primary day.
func BuildSelectedScheduleView(snapshots []model.Snapshot, req SelectedScheduleRequest) (SelectedScheduleView, error) {
	if req.Now.IsZero() {
		return SelectedScheduleView{}, errors.New("app: selected schedule view requires a rendering instant")
	}
	resolver, err := status.New(previewClock(req.Now))
	if err != nil {
		return SelectedScheduleView{}, fmt.Errorf("app: build status resolver: %w", err)
	}
	label := resolver.TodayLabel()
	if req.Tomorrow {
		label = resolver.TomorrowLabel()
	}
	selectedSource := req.Source
	if selectedSource == "" {
		var newest model.Snapshot
		found := false
		for _, snap := range snapshots {
			if req.Region != "" && snap.Region != req.Region {
				continue
			}
			if req.Operator != "" && snap.Operator != req.Operator {
				continue
			}
			if req.Queue != "" && snap.Queue != req.Queue {
				continue
			}
			if snap.DateLabel != label {
				continue
			}
			if !found || newerSnapshot(snap, newest) {
				newest, found = snap, true
			}
		}
		if found {
			selectedSource = newest.Source
		}
	}
	filtered := make([]model.Snapshot, 0, len(snapshots))
	for _, snap := range snapshots {
		if req.Region != "" && snap.Region != req.Region {
			continue
		}
		if req.Operator != "" && snap.Operator != req.Operator {
			continue
		}
		if req.Queue != "" && snap.Queue != req.Queue {
			continue
		}
		if selectedSource != "" && snap.Source != selectedSource {
			continue
		}
		filtered = append(filtered, snap)
	}
	// Resolve only the selected primary day and, for coverage/crossing, its
	// same-source previous day; no other day or source can fill a gap.
	wanted := map[string]bool{label: true}
	if previous, ok := previousKyivDateLabel(label); ok {
		wanted[previous] = true
	}
	kept := make([]model.Snapshot, 0, len(filtered))
	for _, snap := range filtered {
		if wanted[snap.DateLabel] {
			kept = append(kept, snap)
		}
	}
	nowStatus := resolver.Current(kept, req.Queue)
	dayStatus := resolver.Day(kept, req.Queue, label)
	nowTelegram := telegramNowView(nowStatus)
	nowTelegram.Region = req.Region
	nowTelegram.Operator = req.Operator
	nowTelegram.Queue = req.Queue
	nowTelegram.RegionName = req.RegionName
	nowTelegram.Trust = telegramTrustFromDecision(status.NowDecision(nowStatus, req.Emergency))
	dayTelegram := telegramDayView(dayStatus)
	dayTelegram.Trust = telegramTrustFromDecision(status.DayDecision(dayStatus, req.Emergency))
	dayTelegram.FetchedAt = fetchedAtFor(kept, req.Region, req.Operator, req.Queue, label)
	return SelectedScheduleView{
		Region: req.Region, Operator: req.Operator, Queue: req.Queue,
		Source: selectedSource, Label: label,
		ExplicitCoverage: dayStatus.ExplicitCoverage, CoverageUnknown: dayStatus.CoverageUnknown,
		Now: nowStatus, Day: dayStatus, TelegramNow: nowTelegram, TelegramDay: dayTelegram,
	}, nil
}

// LoadSelectedScheduleView loads the unified selected-source view through the
// app Svitlo authority reader. Only exact selected queue/date publications and
// coverage contribute; missing or invalid reserved coverage fails closed.
func LoadSelectedScheduleView(ctx context.Context, db *sql.DB, authority *SvitloAuthority, req SelectedScheduleRequest) (SelectedScheduleView, error) {
	if authority == nil {
		return BuildSelectedScheduleView(nil, req)
	}
	selection, err := authority.CurrentSelection(ctx, string(req.Region), string(req.Operator))
	if err != nil {
		return SelectedScheduleView{}, err
	}
	if !selection.Selected {
		view, buildErr := BuildSelectedScheduleView(nil, req)
		view.SelectionKind = selection.Kind
		view.GrantGeneration = selection.GrantGeneration
		return view, buildErr
	}
	snapshots := make([]model.Snapshot, 0, len(selection.Publications))
	for _, pub := range selection.Publications {
		if req.Queue != "" && model.QueueKey(pub.Queue) != req.Queue {
			continue
		}
		scope := store.BatchScope{
			Source: model.SourceID(selection.SourceID), Region: req.Region,
			Operator: req.Operator, Queue: model.QueueKey(pub.Queue), DateLabel: pub.DateLabel,
		}
		intervals, err := store.DecodeJournalWindows(pub.IntervalsJSON, scope)
		if err != nil {
			return SelectedScheduleView{}, fmt.Errorf("app: decode selected schedule intervals: %w", err)
		}
		if model.PublicationState(pub.State) != model.StateScheduled {
			intervals = nil
		}
		snapshot := model.Snapshot{
			ID: fmt.Sprintf("journal-%d", pub.JournalSeq),
			Source: model.SourceID(selection.SourceID), Region: req.Region,
			Operator: req.Operator, Queue: model.QueueKey(pub.Queue),
			DateLabel: pub.DateLabel, State: model.PublicationState(pub.State),
			Intervals: intervals, Stale: pub.Stale, UnavailableReason: pub.UnavailableReason,
			Provenance: model.Provenance{
				Source: selection.SourceID, PayloadVersion: "journal", Digest: pub.Digest,
				FetchedAt: parseTime(pub.FetchedAt), FirstObservedAt: parseTime(pub.CreatedAt),
				HasPublishedAt: pub.PublishedAt.Valid,
			},
		}
		if pub.PublishedAt.Valid {
			snapshot.Provenance.PublishedAt = parseTime(pub.PublishedAt.String)
		}
		if selection.Kind == "reserved_fallback" || selection.SourceID == "svitlo" {
			if len(pub.Coverage.Atoms) == 0 || pub.Coverage.Version != store.SvitloCoverageVersion {
				return SelectedScheduleView{}, store.ErrSvitloCoverageMissing
			}
			if _, err := store.ParseSvitloCoverage(pub.Coverage.Version, pub.Coverage.Digest, mustCoverageAtomsJSON(pub.Coverage)); err != nil {
				// ParseSvitloCoverage operates on the canonical stored form; the
				// authority reader already parsed and validated it, so validate
				// the converted model partition directly.
				if covErr := storeCoverageModel(pub.Coverage).Validate(); covErr != nil {
					return SelectedScheduleView{}, fmt.Errorf("app: selected coverage: %w", covErr)
				}
			}
			snapshot.Coverage = storeCoverageModel(pub.Coverage)
			if err := snapshot.Coverage.Validate(); err != nil {
				return SelectedScheduleView{}, fmt.Errorf("app: selected coverage: %w", err)
			}
		}
		snapshots = append(snapshots, snapshot)
	}
	req.Source = model.SourceID(selection.SourceID)
	view, err := BuildSelectedScheduleView(snapshots, req)
	if err != nil {
		return SelectedScheduleView{}, err
	}
	view.SelectionKind = selection.Kind
	view.GrantGeneration = selection.GrantGeneration
	return view, nil
}

// LoadSnapshotCoverage reads and verifies explicit Svitlo coverage for one
// stored snapshot id through the store contract. Non-Svitlo legacy snapshots
// return nil, nil; Svitlo snapshots without valid coverage fail closed.
func LoadSnapshotCoverage(ctx context.Context, db *sql.DB, snapshotID string) (*model.Coverage, error) {
	if db == nil {
		return nil, errors.New("app: snapshot coverage requires a database")
	}
	cov, present, err := store.ReadSvitloSnapshotCoverage(ctx, db, snapshotID)
	if err != nil {
		return nil, err
	}
	if !present {
		return nil, nil
	}
	out := storeCoverageModel(cov)
	if err := out.Validate(); err != nil {
		return nil, err
	}
	return out, nil
}

func storeCoverageModel(cov store.SvitloCoverage) *model.Coverage {
	out := &model.Coverage{Version: cov.Version, Digest: cov.Digest, Atoms: make([]model.CoverageAtom, 0, len(cov.Atoms))}
	if cov.Version == 0 {
		out.Version = store.SvitloCoverageVersion
	}
	for _, atom := range cov.Atoms {
		out.Atoms = append(out.Atoms, model.CoverageAtom{
			Kind: model.CoverageKind(atom.Kind), StartMinute: atom.StartMinute, EndMinute: atom.EndMinute,
		})
	}
	return out
}

func mustCoverageAtomsJSON(cov store.SvitloCoverage) string {
	var b []byte
	b = append(b, '[')
	for i, atom := range cov.Atoms {
		if i > 0 {
			b = append(b, ',')
		}
		b = fmt.Appendf(b, `{"kind":%q,"start":%d,"end":%d}`, atom.Kind, atom.StartMinute, atom.EndMinute)
	}
	b = append(b, ']')
	return string(b)
}

// attachPreviewCoverage enriches preview snapshots with explicit Svitlo
// coverage. Missing or invalid coverage fails the preview read closed instead
// of allowing substitution from another source or day.
func attachPreviewCoverage(ctx context.Context, conn *sql.Conn, snapshots []model.Snapshot) ([]model.Snapshot, error) {
	for i := range snapshots {
		if snapshots[i].Source != "svitlo" {
			continue
		}
		var seq int64
		if _, err := fmt.Sscanf(snapshots[i].ID, "journal-%d", &seq); err == nil {
			var version int
			var digest, atoms string
			err := conn.QueryRowContext(ctx, `SELECT coverage_version,coverage_digest,atoms_json FROM svitlo_journal_coverage WHERE journal_seq=?`, seq).Scan(&version, &digest, &atoms)
			if errors.Is(err, sql.ErrNoRows) {
				return nil, store.ErrSvitloCoverageMissing
			}
			if err != nil {
				return nil, fmt.Errorf("app: read preview svitlo coverage: %w", store.Translate(err))
			}
			cov, err := store.ParseSvitloCoverage(version, digest, atoms)
			if err != nil {
				return nil, err
			}
			snapshots[i].Coverage = storeCoverageModel(cov)
			continue
		}
		var version int
		var digest, atoms string
		err := conn.QueryRowContext(ctx, `SELECT c.coverage_version,c.coverage_digest,c.atoms_json FROM snapshots s JOIN svitlo_snapshot_coverage c ON c.snapshot_id=s.id WHERE s.id=?`, snapshots[i].ID).Scan(&version, &digest, &atoms)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, store.ErrSvitloCoverageMissing
		}
		if err != nil {
			return nil, fmt.Errorf("app: read preview svitlo coverage: %w", store.Translate(err))
		}
		cov, err := store.ParseSvitloCoverage(version, digest, atoms)
		if err != nil {
			return nil, err
		}
		snapshots[i].Coverage = storeCoverageModel(cov)
	}
	return snapshots, nil
}

// telegramNowView maps a resolved status NowView into the Telegram contract,
// including explicit coverage state so unknown coverage never renders green.
func telegramNowView(view status.NowView) telegram.NowView {
	out := telegram.NowView{
		Region: view.Region, Operator: view.Operator, Queue: view.Queue,
		Source: view.Source, Label: view.Label, State: view.State, Stale: view.Stale,
		PreviousDayCovered: view.PreviousDayCovered, ClearCovered: view.ClearCovered,
		ExplicitCoverage: view.ExplicitCoverage, CoverageUnknown: view.CoverageUnknown,
		Snapshot: view.Snapshot,
	}
	if view.Current != nil {
		converted := intervalView(*view.Current)
		out.Current = &converted
	}
	if view.PossibleCurrent != nil {
		converted := intervalView(*view.PossibleCurrent)
		out.PossibleCurrent = &converted
	}
	if view.Next != nil {
		converted := intervalView(*view.Next)
		out.Next = &converted
	}
	if view.NextPossible != nil {
		converted := intervalView(*view.NextPossible)
		out.NextPossible = &converted
	}
	return out
}

func telegramDayView(view status.DayView) telegram.DayView {
	out := telegram.DayView{
		Region: view.Region, Operator: view.Operator, Queue: view.Queue,
		Source: view.Source, Label: view.Label, State: view.State, Stale: view.Stale,
		ExplicitCoverage: view.ExplicitCoverage, CoverageUnknown: view.CoverageUnknown,
	}
	for _, segment := range view.Segments {
		out.Segments = append(out.Segments, daySegment(segment))
	}
	return out
}
