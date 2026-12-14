package app

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/schedule/status"
	"energy-mk/internal/source/ranok"
	"energy-mk/internal/store"
	"energy-mk/internal/telegram"
)

// PreviewMessage identifies the operator-selectable message kind of
// `adminctl preview`. The values are the config file's `message` strings.
type PreviewMessage string

const (
	// PreviewNow renders the command-equivalent /now reply.
	PreviewNow PreviewMessage = "now"
	// PreviewDay renders the command-equivalent /day reply.
	PreviewDay PreviewMessage = "day"
	// PreviewTomorrow renders the command-equivalent /tomorrow reply.
	PreviewTomorrow PreviewMessage = "tomorrow"
	// PreviewDigest renders the batched digest for the scope's today snapshot.
	PreviewDigest PreviewMessage = "digest"
	// PreviewTomorrowPublication renders the tomorrow-publication alert for
	// the scope's tomorrow snapshot; today is its previous day.
	PreviewTomorrowPublication PreviewMessage = "tomorrow_publication"
)

// Valid reports whether the message kind is one of the accepted kinds.
func (m PreviewMessage) Valid() bool {
	switch m {
	case PreviewNow, PreviewDay, PreviewTomorrow, PreviewDigest, PreviewTomorrowPublication:
		return true
	default:
		return false
	}
}

// primaryTomorrow reports whether the kind resolves tomorrow's Kyiv date as
// its primary day. Both tomorrow kinds still read today, their previous day.
func (m PreviewMessage) primaryTomorrow() bool {
	return m == PreviewTomorrow || m == PreviewTomorrowPublication
}

// PreviewRequest names one schedule scope, one message kind, the rendering
// instant, and the deployment freshness thresholds. The preview resolves the
// same views as the bot: the rendering clock selects the primary Kyiv date and
// the current segment, and the thresholds decide staleness exactly as the
// deployment configured them — never silently defaulted.
type PreviewRequest struct {
	Region     model.RegionID
	Operator   model.OperatorID
	Queue      model.QueueKey
	Message    PreviewMessage
	Now        time.Time
	Thresholds ranok.Thresholds
}

// PreviewRejection reports a fail-closed preview refusal together with a
// bounded, operator-safe description. Error retains the internal detail for
// tests and diagnostics; Reason is fixed catalogue text and never repeats scope
// identifiers, dates, arguments, or raw store error text.
type PreviewRejection struct {
	reason string
	err    error
}

// Error returns the internal diagnostic text, never the operator-facing reason.
func (e *PreviewRejection) Error() string { return e.err.Error() }

// Unwrap exposes the underlying failure for errors.Is and errors.As.
func (e *PreviewRejection) Unwrap() error { return e.err }

// Reason returns the bounded description an operator boundary may print.
func (e *PreviewRejection) Reason() string { return e.reason }

func previewRejection(reason string, err error) error {
	return &PreviewRejection{reason: reason, err: err}
}

// PreviewData carries everything the shared view builders and production
// renderers need for one scope: the snapshots the bot's own loader returns for
// the scope, the resolved trust inputs, the publishable region label, the
// fetch instant of the kind's primary date, and the rendering instant.
type PreviewData struct {
	Snapshots  []model.Snapshot
	Scope      telegram.Scope
	Emergency  status.EmergencyState
	RegionName string
	FetchedAt  time.Time
	Now        time.Time
	// DigestPrimary is the exact authoritative snapshot the digest's
	// production pre-send path would render. It is nil for every other message
	// kind, so the CLI renderer never re-selects a snapshot from Snapshots.
	DigestPrimary *model.Snapshot
	// DigestPrevious is the production previous-day read for PreviewDigest,
	// scoped to the primary snapshot's source and read on the preview's
	// dedicated connection. It is nil for every other message kind.
	DigestPrevious *model.Snapshot
}

// LoadPreviewData reads one scope through the caller's dedicated connection —
// the store.OpenReadOnly connection in production — using the bot's own
// snapshot read path: the durable regional activation with its global
// fallback, the ДнЕМ catalogue filter, the interval loads, and the freshness
// recompute under the given thresholds. It then loads the emergency evidence,
// the region label, and the kind's primary-date fetch instant. A failed read
// is returned, never replaced by fabricated data.
func LoadPreviewData(ctx context.Context, conn *sql.Conn, req PreviewRequest) (PreviewData, error) {
	if conn == nil {
		return PreviewData{}, errors.New("app: preview requires a database connection")
	}
	if !req.Message.Valid() {
		return PreviewData{}, fmt.Errorf("app: preview message kind %q is not one of now, day, tomorrow, digest, tomorrow_publication", string(req.Message))
	}
	// The preview names one exact queue, so the operator is mandatory here
	// even though telegram.Scope.Complete only requires a region and queue
	// for the bot's profile scopes.
	if req.Region == "" || req.Operator == "" || req.Queue == "" {
		return PreviewData{}, errors.New("app: preview requires a complete region, operator, and queue scope")
	}
	scope := telegram.Scope{Region: req.Region, Operator: req.Operator, Queue: req.Queue}
	if req.Now.IsZero() {
		return PreviewData{}, errors.New("app: preview requires a rendering instant")
	}
	reader := &Pipeline{clock: previewClock(req.Now), thresholds: req.Thresholds}
	snapshots, err := reader.loadSnapshotsReader(ctx, conn, req.Region, req.Operator, req.Queue)
	if err != nil {
		return PreviewData{}, err
	}
	evidence, err := newEmergencyEvidenceSource(conn, previewClock(req.Now), req.Thresholds.FetchRecency).
		forScopeReader(ctx, conn, req.Region)
	if err != nil {
		return PreviewData{}, err
	}
	regionName, err := previewRegionName(ctx, conn, req.Region)
	if err != nil {
		return PreviewData{}, err
	}
	resolver, err := status.New(previewClock(req.Now))
	if err != nil {
		return PreviewData{}, fmt.Errorf("app: build status resolver: %w", err)
	}
	label := resolver.TodayLabel()
	if req.Message.primaryTomorrow() {
		label = resolver.TomorrowLabel()
	}
	// For every non-digest kind the primary is the resolver-selected row and
	// must pass the resolver usability gate. The digest instead selects only
	// the active source and date here: its primary is validated by the
	// production authoritative read below, whose equal-fetch tie-break is row
	// id rather than publication time.
	var primary *model.Snapshot
	if req.Message == PreviewDigest {
		primary, err = selectPrimarySnapshot(snapshots, req.Region, req.Operator, req.Queue, label)
	} else {
		primary, err = validatePrimarySnapshot(snapshots, req.Region, req.Operator, req.Queue, label)
	}
	if err != nil {
		return PreviewData{}, err
	}
	// Automatic alerts are suppressed by the operator applicability warning,
	// so the tomorrow publication is not eligible while its primary snapshot
	// carries it. The /tomorrow command kind keeps rendering the qualified
	// schedule; only the alert kind fails closed, before any view or part is
	// built and before the CLI can make a network call.
	if req.Message == PreviewTomorrowPublication && !scheduleAlertApplicable(*primary) {
		return PreviewData{}, previewRejection(
			"the schedule applicability is unknown",
			fmt.Errorf("app: preview has no usable %s snapshot: the schedule applicability is unknown", label),
		)
	}
	// The digest's primary and previous-day snapshots follow the production
	// pre-send reads on this dedicated connection, not the day resolver's
	// latest-for-day view: equal fetch instants break by row id, a stored stale
	// newest row has no fallback, and the previous day uses the same source.
	var digestPrimary, digestPrevious *model.Snapshot
	if req.Message == PreviewDigest {
		batchScope := store.BatchScope{
			Source:    primary.Source,
			Region:    req.Region,
			Operator:  req.Operator,
			Queue:     req.Queue,
			DateLabel: primary.DateLabel,
		}
		selected, err := digestPrimarySnapshot(ctx, conn, batchScope, req.Now, req.Thresholds)
		if err != nil {
			return PreviewData{}, err
		}
		digestPrimary = &selected
		digestPrevious, err = PreviousDayDigestSnapshot(ctx, conn, batchScope, selected)
		if err != nil {
			return PreviewData{}, err
		}
		if digestPrevious != nil {
			freshness, _, err := batchFreshnessTx(ctx, conn, batchScope, req.Now, req.Thresholds)
			if err != nil {
				return PreviewData{}, err
			}
			if freshness.Stale(*digestPrevious) {
				digestPrevious = nil
			}
		}
	}
	return PreviewData{
		Snapshots:      snapshots,
		Scope:          scope,
		Emergency:      emergencyTrustState(req.Region, evidence),
		RegionName:     regionName,
		FetchedAt:      fetchedAtFor(snapshots, req.Region, req.Operator, req.Queue, label),
		Now:            req.Now,
		DigestPrevious: digestPrevious,
		DigestPrimary:  digestPrimary,
	}, nil
}

// digestPrimarySnapshot reads the digest's primary through the production
// authoritative snapshot path on the preview's own connection. A missing,
// stored stale, unpublished, unknown, or otherwise unusable newest row fails
// closed; no older or foreign snapshot is ever substituted.
func digestPrimarySnapshot(ctx context.Context, reader appSQLReader, scope store.BatchScope, now time.Time, thresholds ranok.Thresholds) (model.Snapshot, error) {
	freshness, _, err := batchFreshnessTx(ctx, reader, scope, now, thresholds)
	if err != nil {
		return model.Snapshot{}, err
	}
	snapshot, ok, err := latestAuthoritativeSnapshot(ctx, reader, scope, freshness)
	if err != nil {
		return model.Snapshot{}, err
	}
	if !ok {
		return model.Snapshot{}, previewRejection(
			"no authoritative snapshot for digest",
			fmt.Errorf("app: preview has no usable %s authoritative snapshot for digest", scope.DateLabel),
		)
	}
	return snapshot, nil
}

// selectPrimarySnapshot picks the newest snapshot for one primary Kyiv date
// using the resolver's latest-for-day order (newest fetch, then newest
// publication, then the larger id). It applies no usability gate: the digest
// uses it only to name the active source and date before the production
// authoritative read validates the row the digest will render.
func selectPrimarySnapshot(snapshots []model.Snapshot, region model.RegionID, operator model.OperatorID, queue model.QueueKey, label string) (*model.Snapshot, error) {
	var selected model.Snapshot
	found := false
	for _, snap := range snapshots {
		if snap.Region != region || snap.Operator != operator || snap.Queue != queue || snap.DateLabel != label {
			continue
		}
		if !found || newerSnapshot(snap, selected) {
			selected, found = snap, true
		}
	}
	if !found {
		return nil, previewRejection(
			"no snapshot for the primary day",
			fmt.Errorf("app: preview has no usable %s snapshot: no snapshot for the primary day", label),
		)
	}
	return &selected, nil
}

// validatePrimarySnapshot fails the preview closed when the message kind's
// primary-day snapshot is missing, stale, unpublished, unknown, or otherwise
// unusable, so no preview prints or sends an unavailable or historical reply
// with a successful exit. Selection mirrors the resolver's latest-for-day rule
// (newest fetch, then newest publication, then the larger id), and usability
// mirrors the resolved state: a stale snapshot, an unpublished or unknown
// publication state, a scheduled publication without intervals, and any
// unavailable reason other than the renderable ДнЕМ applicability warning all
// fail closed before any view is built.
func validatePrimarySnapshot(snapshots []model.Snapshot, region model.RegionID, operator model.OperatorID, queue model.QueueKey, label string) (*model.Snapshot, error) {
	selected, err := selectPrimarySnapshot(snapshots, region, operator, queue, label)
	if err != nil {
		return nil, err
	}
	if selected.Stale {
		return nil, previewRejection(
			"the latest snapshot is stale",
			fmt.Errorf("app: preview has no usable %s snapshot: the latest snapshot is stale", label),
		)
	}
	switch {
	case selected.State == model.StateUnpublished:
		return nil, previewRejection(
			"the day is unpublished",
			fmt.Errorf("app: preview has no usable %s snapshot: the day is unpublished", label),
		)
	case selected.State != model.StateScheduled && selected.State != model.StateNoScheduledOutages:
		return nil, previewRejection(
			"the publication state is unknown",
			fmt.Errorf("app: preview has no usable %s snapshot: the publication state is unknown", label),
		)
	case selected.State == model.StateScheduled && len(selected.Intervals) == 0:
		return nil, previewRejection(
			"the scheduled publication carries no intervals",
			fmt.Errorf("app: preview has no usable %s snapshot: the scheduled publication carries no intervals", label),
		)
	}
	if reason := selected.UnavailableReason; reason != "" && reason != "schedule_may_not_apply" {
		// Unknown reasons are never repeated: only the catalogue's own
		// "suspended" token gets a specific bounded description.
		description := "the snapshot is unavailable"
		if reason == "suspended" {
			description = "the source suspended the day"
		}
		return nil, previewRejection(description, fmt.Errorf("app: preview has no usable %s snapshot: %s", label, reason))
	}
	return selected, nil
}

// newerSnapshot orders two snapshots the way the resolver's latest-for-day
// selection does: newest fetch, then newest publication, then the larger id.
func newerSnapshot(a, b model.Snapshot) bool {
	if !a.Provenance.FetchedAt.Equal(b.Provenance.FetchedAt) {
		return a.Provenance.FetchedAt.After(b.Provenance.FetchedAt)
	}
	if !a.Provenance.PublishedAt.Equal(b.Provenance.PublishedAt) {
		return a.Provenance.PublishedAt.After(b.Provenance.PublishedAt)
	}
	return a.ID > b.ID
}

// previewRegionName reads the publishable region label on the preview's own
// connection. A missing row is an empty label so the renderer uses its neutral
// fallback instead of the internal identifier.
func previewRegionName(ctx context.Context, conn *sql.Conn, region model.RegionID) (string, error) {
	var name string
	err := conn.QueryRowContext(ctx, `SELECT name FROM regions WHERE id = ?`, string(region)).Scan(&name)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return "", nil
	case err != nil:
		return "", fmt.Errorf("app: read region name: %w", store.Translate(err))
	}
	return name, nil
}

// emergencyTrustState maps resolved evidence onto the trust-relevant emergency
// state shared by the view builders and the status adapter. Only Mykolaiv has
// an official evidence feed; every other region keeps its source-local colors.
func emergencyTrustState(region model.RegionID, evidence alert.EmergencyEvidence) status.EmergencyState {
	if region != alert.MykolaivRegion {
		return status.EmergencyNotApplicable
	}
	switch evidence.State {
	case alert.EmergencyActive:
		return status.EmergencyActive
	case alert.EmergencyClear:
		return status.EmergencyClear
	default:
		return status.EmergencyUnresolved
	}
}

// previewClock adapts one rendering instant to the resolver's clock.
type previewClock time.Time

func (c previewClock) Now() time.Time { return time.Time(c) }

// BuildNowView resolves the current state from exactly the same day resolution
// the live /now adapter uses: the shared resolver, trust gate, and view
// mapping, with the caller's rendering instant and region label.
func BuildNowView(data PreviewData) (telegram.NowView, error) {
	resolver, err := status.New(previewClock(data.Now))
	if err != nil {
		return telegram.NowView{}, fmt.Errorf("app: build status resolver: %w", err)
	}
	view := resolver.Current(data.Snapshots, data.Scope.Queue)
	out := nowView(view)
	out.Trust = telegramTrust(status.NowTrust(view, data.Emergency))
	out.RegionName = data.RegionName
	return out, nil
}

// BuildDayView resolves the shared day view for today or tomorrow from the
// same snapshots, trust gate, and view mapping the live /day and /tomorrow
// adapter uses. The fetch instant comes from the resolved view's own label, so
// a sibling operator publishing the same queue key can never lend its time.
func BuildDayView(data PreviewData, tomorrow bool) (telegram.DayView, error) {
	view, err := BuildStatusDayView(data, tomorrow)
	if err != nil {
		return telegram.DayView{}, err
	}
	out := dayView(view)
	out.Trust = telegramTrust(status.DayTrust(view, data.Emergency))
	out.FetchedAt = fetchedAtFor(data.Snapshots, data.Scope.Region, data.Scope.Operator, view.Queue, view.Label)
	return out, nil
}

// BuildStatusDayView resolves the status-package day view for today or
// tomorrow: the input type the production alert renderers accept.
func BuildStatusDayView(data PreviewData, tomorrow bool) (status.DayView, error) {
	resolver, err := status.New(previewClock(data.Now))
	if err != nil {
		return status.DayView{}, fmt.Errorf("app: build status resolver: %w", err)
	}
	if tomorrow {
		return resolver.Tomorrow(data.Snapshots, data.Scope.Queue), nil
	}
	return resolver.Today(data.Snapshots, data.Scope.Queue), nil
}
