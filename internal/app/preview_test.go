package app

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/schedule/model"
	"energy-mk/internal/schedule/status"
	"energy-mk/internal/source/offenergy"
	"energy-mk/internal/source/ranok"
	"energy-mk/internal/store"
	"energy-mk/internal/telegram"
)

func previewFixture(t *testing.T) (*pipelineFixture, context.Context) {
	t.Helper()
	f := newPipelineFixture(t)
	if err := f.pipe.PollRound(context.Background()); err != nil {
		t.Fatalf("poll round: %v", err)
	}
	return f, context.Background()
}

// TestPreviewViewsMatchTheLiveAdapters proves the preview builds its views
// through the shared adapters rather than a copied renderer or trust gate:
// for the same fixture data, the same instant, and the same scope, the CLI
// views are deeply equal to the live command adapter's views.
func TestPreviewViewsMatchTheLiveAdapters(t *testing.T) {
	f, ctx := previewFixture(t)
	scope := mykolaivScope
	now := f.pipe.clock.Now()
	adapter := &telegramStatus{pipeline: f.pipe}

	// load borrows the pool's single connection for one preview read and
	// returns it before the live adapter reads the same pool: the fixture
	// database allows exactly one connection, so holding it across an
	// adapter call would deadlock the parity comparison.
	load := func(req PreviewRequest) PreviewData {
		t.Helper()
		conn, err := f.db.Conn(ctx)
		if err != nil {
			t.Fatalf("open connection: %v", err)
		}
		defer conn.Close()
		data, err := LoadPreviewData(ctx, conn, req)
		if err != nil {
			t.Fatalf("%s: LoadPreviewData: %v", req.Message, err)
		}
		return data
	}

	cases := []struct {
		name     string
		message  PreviewMessage
		build    func(PreviewData) (any, error)
		live     func() (any, error)
		compare  func(got, want any) bool
		fetchDay bool
	}{
		{
			name:    "now",
			message: PreviewNow,
		},
		{
			name:     "day",
			message:  PreviewDay,
			fetchDay: true,
		},
		{
			name:     "tomorrow",
			message:  PreviewTomorrow,
			fetchDay: true,
		},
	}
	for _, tc := range cases {
		req := PreviewRequest{Region: scope.Region, Operator: scope.Operator, Queue: scope.Queue,
			Message: tc.message, Now: now, Thresholds: f.pipe.thresholds}
		data := load(req)
		if data.RegionName == "" {
			t.Fatalf("%s: RegionName empty, want the seeded catalog name", tc.name)
		}
		if data.Emergency == status.EmergencyActive {
			t.Fatalf("%s: fixture has no emergency episode, want no active emergency", tc.name)
		}
		if tc.message == PreviewNow {
			got, err := BuildNowView(data)
			if err != nil {
				t.Fatalf("now: BuildNowView: %v", err)
			}
			want, err := adapter.Now(ctx, scope)
			if err != nil {
				t.Fatalf("now: live adapter: %v", err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("now view = %+v, want the live adapter view %+v", got, want)
			}
			continue
		}
		got, err := BuildDayView(data, tc.message == PreviewTomorrow)
		if err != nil {
			t.Fatalf("%s: BuildDayView: %v", tc.name, err)
		}
		var want telegram.DayView
		if tc.message == PreviewTomorrow {
			want, err = adapter.Tomorrow(ctx, scope)
		} else {
			want, err = adapter.Day(ctx, scope)
		}
		if err != nil {
			t.Fatalf("%s: live adapter: %v", tc.name, err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("%s view = %+v, want the live adapter view %+v", tc.name, got, want)
		}
		if got.FetchedAt.IsZero() {
			t.Fatalf("%s: FetchedAt zero, want the primary date's fetch instant", tc.name)
		}
		if data.FetchedAt.IsZero() {
			t.Fatalf("%s: PreviewData.FetchedAt zero, want the primary date's fetch instant", tc.name)
		}
	}

	// The status-package day view the alert renderers accept resolves the same
	// segments the telegram view maps from it.
	data := load(PreviewRequest{Region: scope.Region, Operator: scope.Operator,
		Queue: scope.Queue, Message: PreviewTomorrowPublication, Now: now,
		Thresholds: f.pipe.thresholds})
	dayStatus, err := BuildStatusDayView(data, true)
	if err != nil {
		t.Fatalf("BuildStatusDayView: %v", err)
	}
	wantTelegram, err := adapter.Tomorrow(ctx, scope)
	if err != nil {
		t.Fatalf("tomorrow: live adapter: %v", err)
	}
	if len(dayStatus.Segments) != len(wantTelegram.Segments) {
		t.Fatalf("status day segments = %d, want the telegram view's %d", len(dayStatus.Segments), len(wantTelegram.Segments))
	}
	if dayStatus.Label != wantTelegram.Label || dayStatus.Queue != wantTelegram.Queue {
		t.Fatalf("status day identity %s/%s, want the telegram view's %s/%s",
			dayStatus.Label, dayStatus.Queue, wantTelegram.Label, wantTelegram.Queue)
	}
}

// TestBuildNowViewAppliesSharedTrustGates pins the trust mapping the preview
// shares with the live adapter: an active emergency suppresses the colors and
// a region without an official feed keeps its source-local decision. The
// fixture carries today's fresh scheduled snapshot with a definite window
// covering the rendering instant, so the non-evidence case earns the trusted
// decision through the same gates the live adapter passes.
func TestBuildNowViewAppliesSharedTrustGates(t *testing.T) {
	now := time.Date(2026, 12, 5, 19, 55, 0, 0, time.UTC)
	kyiv, err := time.LoadLocation(status.KyivZone)
	if err != nil {
		t.Fatalf("load Kyiv zone: %v", err)
	}
	label := now.In(kyiv).Format("2006-01-02")
	today := model.Snapshot{
		ID:        "snap-preview-trust",
		Source:    "ranok",
		Region:    mykolaivScope.Region,
		Operator:  mykolaivScope.Operator,
		Queue:     mykolaivScope.Queue,
		DateLabel: label,
		State:     model.StateScheduled,
		Intervals: []model.Interval{{
			ID:        "q/1.1/" + label + "-2100-2300",
			Queue:     mykolaivScope.Queue,
			DateLabel: label,
			Start:     time.Date(2026, 12, 5, 21, 0, 0, 0, kyiv),
			End:       time.Date(2026, 12, 5, 23, 0, 0, 0, kyiv),
			Certainty: model.CertaintyDefinite,
		}},
		Provenance: model.Provenance{
			Source:          "ranok",
			PayloadVersion:  "ranok-nextjs-flight-v1",
			Digest:          "digest-preview-trust",
			FetchedAt:       now.Add(-time.Hour),
			FirstObservedAt: now.Add(-time.Hour),
		},
	}
	data := PreviewData{Scope: mykolaivScope, Emergency: status.EmergencyActive, Now: now,
		Snapshots: []model.Snapshot{today}}
	got, err := BuildNowView(data)
	if err != nil {
		t.Fatalf("BuildNowView: %v", err)
	}
	if got.Trust != telegram.TrustEmergency {
		t.Fatalf("Trust = %q with an active emergency, want %q", got.Trust, telegram.TrustEmergency)
	}
	if got.Current == nil {
		t.Fatal("view resolved no current interval, want the fixture's definite window")
	}
	data.Emergency = status.EmergencyNotApplicable
	got, err = BuildNowView(data)
	if err != nil {
		t.Fatalf("BuildNowView: %v", err)
	}
	if got.Trust != telegram.TrustTrusted {
		t.Fatalf("Trust = %q for a non-evidence region, want %q", got.Trust, telegram.TrustTrusted)
	}
}

// TestLoadPreviewDataRejectsInvalidRequests keeps the preview fail-closed on
// incomplete configuration before any read happens.
func TestLoadPreviewDataRejectsInvalidRequests(t *testing.T) {
	f, ctx := previewFixture(t)
	conn, err := f.db.Conn(ctx)
	if err != nil {
		t.Fatalf("open connection: %v", err)
	}
	defer conn.Close()
	now := f.pipe.clock.Now()
	base := PreviewRequest{Region: mykolaivScope.Region, Operator: mykolaivScope.Operator,
		Queue: mykolaivScope.Queue, Message: PreviewNow, Now: now}

	if _, err := LoadPreviewData(ctx, nil, base); err == nil {
		t.Fatal("nil connection accepted, want an error")
	}
	unknown := base
	unknown.Message = PreviewMessage("weekly")
	if _, err := LoadPreviewData(ctx, conn, unknown); err == nil {
		t.Fatal("unknown message kind accepted, want an error")
	}
	incomplete := base
	incomplete.Operator = ""
	if _, err := LoadPreviewData(ctx, conn, incomplete); err == nil {
		t.Fatal("incomplete scope accepted, want an error")
	}
	zeroNow := base
	zeroNow.Now = time.Time{}
	if _, err := LoadPreviewData(ctx, conn, zeroNow); err == nil {
		t.Fatal("zero rendering instant accepted, want an error")
	}
}

// TestLoadPreviewDataAppliesDeploymentThresholdOverrides proves the preview
// recomputes staleness with the deployment's own thresholds: a last success
// older than the default fetch recency reads stale under the defaults and
// fresh under a deployment override, never silently re-defaulted.
func TestLoadPreviewDataAppliesDeploymentThresholdOverrides(t *testing.T) {
	f, ctx := previewFixture(t)
	scope := mykolaivScope
	now := f.pipe.clock.Now()
	staleSuccess := now.UTC().Add(-2 * time.Hour).Format(time.RFC3339Nano)
	if _, err := f.db.ExecContext(ctx,
		`UPDATE source_health SET last_success_at = ? WHERE region_id = ? AND operator_id = ?`,
		staleSuccess, string(scope.Region), string(scope.Operator)); err != nil {
		t.Fatalf("age source health: %v", err)
	}
	conn, err := f.db.Conn(ctx)
	if err != nil {
		t.Fatalf("open connection: %v", err)
	}
	defer conn.Close()
	req := PreviewRequest{Region: scope.Region, Operator: scope.Operator, Queue: scope.Queue,
		Message: PreviewDay, Now: now}

	// The preview fails closed on a stale primary snapshot instead of
	// rendering the unavailable reply with a successful exit: the stale
	// verdict itself proves the deployment's default fetch recency applied.
	if _, err := LoadPreviewData(ctx, conn, req); err == nil {
		t.Fatal("preview accepted a stale primary snapshot with a 2h-old last success and the default 15m fetch recency")
	} else if !strings.Contains(err.Error(), "stale") {
		t.Fatalf("stale preview error %q does not name the staleness", err.Error())
	}

	req.Thresholds = ranok.Thresholds{FetchRecency: 48 * time.Hour, MaxPublicationAge: 24 * time.Hour}
	data, err := LoadPreviewData(ctx, conn, req)
	if err != nil {
		t.Fatalf("LoadPreviewData with override: %v", err)
	}
	for _, snapshot := range data.Snapshots {
		if snapshot.Stale {
			t.Fatalf("snapshot %s/%s still stale under the deployment's 48h fetch-recency override",
				snapshot.Queue, snapshot.DateLabel)
		}
	}
}

// TestLoadPreviewDataFailsClosedOnUnusablePrimarySnapshot proves the preview
// loader rejects the selected primary-day snapshot when it is missing,
// unpublished, unknown, suspended, or stale, while keeping the renderable ДнЕМ
// applicability warning, so no preview prints or sends an unavailable or
// historical reply with a successful exit.
func TestLoadPreviewDataFailsClosedOnUnusablePrimarySnapshot(t *testing.T) {
	f, ctx := previewFixture(t)
	scope := mykolaivScope
	now := f.pipe.clock.Now()
	kyiv, err := time.LoadLocation(status.KyivZone)
	if err != nil {
		t.Fatalf("load Kyiv zone: %v", err)
	}
	today := now.In(kyiv).Format("2006-01-02")
	day := PreviewRequest{Region: scope.Region, Operator: scope.Operator,
		Queue: scope.Queue, Message: PreviewDay, Now: now}

	// The fixture database serves exactly one connection at a time, so every
	// preview read borrows it and returns it before the next mutation.
	loadErr := func(req PreviewRequest) error {
		conn, err := f.db.Conn(ctx)
		if err != nil {
			t.Fatalf("open connection: %v", err)
		}
		defer conn.Close()
		_, err = LoadPreviewData(ctx, conn, req)
		return err
	}
	setSnapshot := func(column, value string) {
		t.Helper()
		if _, err := f.db.ExecContext(ctx,
			`UPDATE snapshots SET `+column+` = ? WHERE region_id = ? AND operator_id = ? AND queue_key = ? AND date_label = ?`,
			value, string(scope.Region), string(scope.Operator), string(scope.Queue), today); err != nil {
			t.Fatalf("set snapshot %s: %v", column, err)
		}
	}
	mustReject := func(name, want string, mutate func()) {
		t.Helper()
		mutate()
		err := loadErr(day)
		if err == nil {
			t.Fatalf("%s: unusable primary snapshot accepted, want an error", name)
		}
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("%s: error %q lacks %q", name, err.Error(), want)
		}
		for _, leaked := range []string{string(scope.Queue), "9.9", string(scope.Region), string(scope.Operator)} {
			if strings.Contains(err.Error(), leaked) {
				t.Fatalf("%s: error %q leaks scope identifier %q", name, err.Error(), leaked)
			}
		}
	}

	missing := day
	missing.Queue = "9.9"
	if err := loadErr(missing); err == nil {
		t.Fatal("missing primary snapshot accepted, want an error")
	} else if !strings.Contains(err.Error(), "no snapshot for the primary day") {
		t.Fatalf("missing-primary error %q is not explicit", err.Error())
	} else {
		for _, leaked := range []string{"9.9", string(scope.Queue), string(scope.Region), string(scope.Operator)} {
			if strings.Contains(err.Error(), leaked) {
				t.Fatalf("missing-primary error %q leaks scope identifier %q", err.Error(), leaked)
			}
		}
	}
	mustReject("unpublished", "unpublished", func() { setSnapshot("publication_state", "unpublished") })
	setSnapshot("publication_state", "scheduled")
	mustReject("unknown", "unknown", func() { setSnapshot("publication_state", "unknown") })
	setSnapshot("publication_state", "scheduled")
	mustReject("suspended", "suspended", func() { setSnapshot("unavailable_reason", "suspended") })
	setSnapshot("unavailable_reason", "")

	// The ДнЕМ applicability warning keeps its schedules renderable: the
	// production /day renders that state with a notice, so the preview loads it.
	setSnapshot("unavailable_reason", "schedule_may_not_apply")
	if err := loadErr(day); err != nil {
		t.Fatalf("applicability warning rejected: %v", err)
	}
	setSnapshot("unavailable_reason", "")

	// A scheduled publication without intervals resolves unknown and fails
	// closed; it runs last because it drops the fixture's own intervals.
	if _, err := f.db.ExecContext(ctx,
		`DELETE FROM intervals WHERE queue_key = ? AND date_label = ?`,
		string(scope.Queue), today); err != nil {
		t.Fatalf("drop intervals: %v", err)
	}
	if err := loadErr(day); err == nil {
		t.Fatal("scheduled snapshot without intervals accepted, want an error")
	} else if !strings.Contains(err.Error(), "no intervals") {
		t.Fatalf("empty-schedule error %q is not explicit", err.Error())
	} else {
		for _, leaked := range []string{string(scope.Queue), "9.9", string(scope.Region), string(scope.Operator)} {
			if strings.Contains(err.Error(), leaked) {
				t.Fatalf("empty-schedule error %q leaks scope identifier %q", err.Error(), leaked)
			}
		}
	}
}

// TestPreviewActiveEmergencyRenderedMatchesLive proves that with an active
// emergency episode the CLI's rendered /now text is exactly the live
// adapter's rendered text. Both paths must reach the same shared view builder
// and renderer rather than a copied emergency or trust decision.
func TestPreviewActiveEmergencyRenderedMatchesLive(t *testing.T) {
	f, ctx := previewFixture(t)
	scope := mykolaivScope
	now := f.pipe.clock.Now()
	updated := now.UTC().Format(time.RFC3339Nano)
	if _, err := f.db.ExecContext(ctx, `
INSERT INTO emergency_episodes(source_id,region_id,operator_id,state,episode_id,evidence_digest,version,updated_at)
VALUES (?,?,?,?,?,?,?,?)
ON CONFLICT(source_id,region_id,operator_id) DO UPDATE SET
 state=excluded.state, episode_id=excluded.episode_id, evidence_digest=excluded.evidence_digest,
 version=excluded.version, updated_at=excluded.updated_at`,
		string(offenergy.SourceID), string(scope.Region), string(scope.Operator),
		"active", "episode-preview-parity", "preview-parity-digest", 1, updated); err != nil {
		t.Fatalf("seed active emergency: %v", err)
	}

	conn, err := f.db.Conn(ctx)
	if err != nil {
		t.Fatalf("open connection: %v", err)
	}
	data, err := LoadPreviewData(ctx, conn, PreviewRequest{
		Region: scope.Region, Operator: scope.Operator, Queue: scope.Queue,
		Message: PreviewNow, Now: now, Thresholds: f.pipe.thresholds,
	})
	if err != nil {
		t.Fatalf("LoadPreviewData: %v", err)
	}
	if err := conn.Close(); err != nil {
		t.Fatalf("close connection: %v", err)
	}
	// The fixture database serves exactly one connection: return the
	// dedicated one before the live adapter opens its own read path.
	if data.Emergency != status.EmergencyActive {
		t.Fatalf("Emergency = %q with an active episode, want active", data.Emergency)
	}
	previewView, err := BuildNowView(data)
	if err != nil {
		t.Fatalf("BuildNowView: %v", err)
	}
	liveView, err := (&telegramStatus{pipeline: f.pipe}).Now(ctx, scope)
	if err != nil {
		t.Fatalf("live adapter: %v", err)
	}
	if !reflect.DeepEqual(previewView, liveView) {
		t.Fatalf("active-emergency now view = %+v, want live %+v", previewView, liveView)
	}
	if previewView.Trust != telegram.TrustEmergency || liveView.Trust != telegram.TrustEmergency {
		t.Fatalf("trust preview=%q live=%q, want %q", previewView.Trust, liveView.Trust, telegram.TrustEmergency)
	}
	previewText, liveText := telegram.RenderNow(previewView), telegram.RenderNow(liveView)
	if previewText == "" {
		t.Fatal("rendered /now text is empty")
	}
	if previewText != liveText {
		t.Fatalf("rendered /now text differs:\npreview: %q\nlive: %q", previewText, liveText)
	}
}

// TestLoadPreviewDataMatchesLiveActivationCatalogueAndPreviousDay proves the
// preview loads exactly the snapshots the live loader does — the same durable
// regional activation, the same ДнЕМ catalogue filter, and the immediately
// previous Kyiv day each production resolution needs — for every message
// kind. The comparison uses the live pipeline's own read path, not a copied
// selection.
func TestLoadPreviewDataMatchesLiveActivationCatalogueAndPreviousDay(t *testing.T) {
	f, ctx := previewFixture(t)
	scope := mykolaivScope
	now := f.pipe.clock.Now()
	seedDayBoundarySnapshot(t, f.db, "preview-prev-day", "2026-11-22", "no_scheduled_outages", now, nil)

	// Read the live view first: the fixture database serves one connection.
	want, err := f.pipe.loadSnapshots(ctx, scope.Region, scope.Operator, scope.Queue)
	if err != nil {
		t.Fatalf("live snapshot loader: %v", err)
	}
	kyiv, err := time.LoadLocation(status.KyivZone)
	if err != nil {
		t.Fatalf("load Kyiv zone: %v", err)
	}
	today := now.In(kyiv).Format("2006-01-02")
	tomorrow := now.In(kyiv).AddDate(0, 0, 1).Format("2006-01-02")
	for _, label := range []string{today, tomorrow} {
		found := false
		for _, snap := range want {
			if snap.DateLabel == label && len(snap.Intervals) > 0 {
				found = true
			}
		}
		if !found {
			t.Fatalf("live loader has no snapshot with intervals for %s", label)
		}
	}

	for _, message := range []PreviewMessage{PreviewNow, PreviewDay, PreviewTomorrow, PreviewDigest, PreviewTomorrowPublication} {
		conn, err := f.db.Conn(ctx)
		if err != nil {
			t.Fatalf("%s: open connection: %v", message, err)
		}
		data, err := LoadPreviewData(ctx, conn, PreviewRequest{
			Region: scope.Region, Operator: scope.Operator, Queue: scope.Queue,
			Message: message, Now: now, Thresholds: f.pipe.thresholds,
		})
		if closeErr := conn.Close(); closeErr != nil {
			t.Fatalf("%s: close connection: %v", message, closeErr)
		}
		if err != nil {
			t.Fatalf("%s: LoadPreviewData: %v", message, err)
		}
		if !reflect.DeepEqual(data.Snapshots, want) {
			t.Fatalf("%s snapshots = %+v, want the live loader's %+v", message, data.Snapshots, want)
		}
		if data.FetchedAt.IsZero() {
			t.Fatalf("%s: FetchedAt zero, want the primary day's fetch instant", message)
		}
		if message == PreviewTomorrowPublication {
			primary := time.Time{}
			for _, snap := range want {
				if snap.DateLabel == tomorrow && snap.Queue == scope.Queue && snap.Operator == scope.Operator {
					primary = snap.Provenance.FetchedAt
				}
			}
			if primary.IsZero() || !data.FetchedAt.Equal(primary) {
				t.Fatalf("tomorrow_publication FetchedAt = %v, want tomorrow's own %v", data.FetchedAt, primary)
			}
		}
		if message == PreviewDigest {
			if data.DigestPrevious == nil || data.DigestPrevious.ID != "preview-prev-day" {
				t.Fatalf("digest DigestPrevious = %+v, want the seeded previous-day snapshot", data.DigestPrevious)
			}
			var primary model.Snapshot
			for _, snap := range want {
				if snap.DateLabel == today && snap.Queue == scope.Queue && snap.Operator == scope.Operator &&
					(primary.ID == "" || newerSnapshot(snap, primary)) {
					primary = snap
				}
			}
			batchScope := store.BatchScope{Source: primary.Source, Region: scope.Region, Operator: scope.Operator, Queue: scope.Queue, DateLabel: primary.DateLabel}
			productionConn, err := f.db.Conn(ctx)
			if err != nil {
				t.Fatalf("digest: open production-read connection: %v", err)
			}
			wantPrevious, err := PreviousDayDigestSnapshot(ctx, productionConn, batchScope, primary)
			if closeErr := productionConn.Close(); closeErr != nil {
				t.Fatalf("digest: close production-read connection: %v", closeErr)
			}
			if err != nil {
				t.Fatalf("digest: production previous-day read: %v", err)
			}
			if !reflect.DeepEqual(data.DigestPrevious, wantPrevious) {
				t.Fatalf("digest DigestPrevious = %+v, want the production read %+v", data.DigestPrevious, wantPrevious)
			}
		} else if data.DigestPrevious != nil {
			t.Fatalf("%s: DigestPrevious = %+v, want nil for a non-digest kind", message, data.DigestPrevious)
		}
	}
}

// TestLoadPreviewDataFailsClosedOnIncompatibleOrMissingSourceHealth covers
// the incompatible case, including when the health row is absent: retained
// snapshots must not render just because their stored staleness is false.
func TestLoadPreviewDataFailsClosedOnIncompatibleOrMissingSourceHealth(t *testing.T) {
	f, ctx := previewFixture(t)
	scope := mykolaivScope
	req := PreviewRequest{Region: scope.Region, Operator: scope.Operator, Queue: scope.Queue,
		Message: PreviewDay, Now: f.pipe.clock.Now(), Thresholds: f.pipe.thresholds}
	loadErr := func() error {
		conn, err := f.db.Conn(ctx)
		if err != nil {
			t.Fatalf("open connection: %v", err)
		}
		defer conn.Close()
		_, err = LoadPreviewData(ctx, conn, req)
		return err
	}
	if err := loadErr(); err != nil {
		t.Fatalf("baseline preview: %v", err)
	}
	for _, tc := range []struct {
		name, sql string
	}{
		{"incompatible", `UPDATE source_health SET incompatible=1 WHERE source_id='miyinvertor' AND region_id=? AND operator_id=?`},
		{"missing health row", `DELETE FROM source_health WHERE source_id='miyinvertor' AND region_id=? AND operator_id=?`},
	} {
		if _, err := f.db.ExecContext(ctx, tc.sql, string(scope.Region), string(scope.Operator)); err != nil {
			t.Fatalf("%s: seed: %v", tc.name, err)
		}
		err := loadErr()
		if err == nil {
			t.Fatalf("%s: preview accepted retained snapshots, want a stale error", tc.name)
		}
		if !strings.Contains(err.Error(), "stale") {
			t.Fatalf("%s: error %q does not name the staleness", tc.name, err.Error())
		}
	}
}
