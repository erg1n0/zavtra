package app

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/delivery"
	"energy-mk/internal/source/svitlo"
	"energy-mk/internal/store"
	"energy-mk/internal/svitloauth"
	"energy-mk/internal/svitloauth/testutil"
)

type svitloTestTransport struct {
	mu    sync.Mutex
	calls int
	body  []byte
}

func (t *svitloTestTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	t.mu.Lock()
	t.calls++
	body := t.body
	t.mu.Unlock()
	return &http.Response{
		StatusCode: http.StatusOK,
		Status:     "200 OK",
		Header:     http.Header{"Content-Type": {"text/html; charset=UTF-8"}},
		Body:       io.NopCloser(bytes.NewReader(body)),
		Request:    req,
	}, nil
}

func (t *svitloTestTransport) callCount() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.calls
}

func svitloTestPage(profile svitlo.Profile, label string) []byte {
	var b strings.Builder
	b.WriteString("<!doctype html><html><body><h1>" + profile.RegionLabel + "</h1>")
	for _, binding := range profile.Bindings {
		b.WriteString(`<article class="card"><div class="sched-head"><h3 class="h">Черга ` + binding.ExternalID + `</h3></div>`)
		b.WriteString(`<div class="day"><div class="day__lab"><b>` + label + `</b></div><div class="bar bar--plain">`)
		b.WriteString(`<i class="bar__cell--off" title="00:00–24:00 — світла немає"></i>`)
		b.WriteString(`</div></div></article>`)
	}
	b.WriteString("</body></html>")
	return []byte(b.String())
}

func newSvitloDeliveryFixture(t *testing.T, now time.Time, body []byte) (*Pipeline, *sql.DB, *switchableSvitloProvider, *svitloTestTransport) {
	t.Helper()
	cfg := pipelineConfig(t)
	cfg.DBPath = filepath.Join(t.TempDir(), "svitlo-delivery.db")
	db := openTestDB(t, cfg)
	seedDayBoundaryClearEmergency(t, db, now)
	provider := &switchableSvitloProvider{}
	grant := testutil.GrantForScopes(now, "mykolaiv")
	grant.IssuedAt = now.Add(-24 * time.Hour)
	grant.NotBefore = now.Add(-24 * time.Hour)
	if err := svitloauth.ValidateAt(&grant, now); err != nil {
		t.Fatalf("validate fixture grant: %v", err)
	}
	digest, err := svitloauth.GrantDigest(&grant)
	if err != nil {
		t.Fatalf("digest fixture grant: %v", err)
	}
	snapshot := svitloauth.Snapshot{Grant: grant, Digest: digest, LoadedAt: now.UTC()}
	provider.set(snapshot, true, nil)
	authority, err := NewSvitloAuthority(db, provider, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	transport := &svitloTestTransport{body: body}
	fake := &fakeTransport{t: t, pages: miyinvertorFixtures(t)}
	pipe, err := NewPipeline(context.Background(), PipelineDeps{
		Config: cfg, DB: db, Clock: clock.NewFakeClock(now),
		HTTPClient:      &http.Client{Transport: fake},
		Logger:          slog.New(slog.DiscardHandler),
		SvitloAuthority: authority, SvitloTransport: transport,
	})
	if err != nil {
		t.Fatalf("build pipeline: %v", err)
	}
	if err := authority.ReconcileStartup(context.Background()); err != nil {
		t.Fatalf("reconcile svitlo startup: %v", err)
	}
	stamp := now.UTC().Format(time.RFC3339)
	if _, err := db.ExecContext(context.Background(), `INSERT INTO users(id,chat_id,display_name,created_at,updated_at) VALUES (?,?,?,?,?)`,
		int64(4242), int64(777000), "Svitlo", stamp, stamp); err != nil {
		t.Fatalf("seed user: %v", err)
	}
	if _, err := db.ExecContext(context.Background(), `INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,created_at,updated_at) VALUES (?,?,?,?,?,?,?)`,
		"profile-svitlo", int64(4242), "mykolaiv", "mykolaivoblenergo", "1.1", stamp, stamp); err != nil {
		t.Fatalf("seed profile: %v", err)
	}
	return pipe, db, provider, transport
}

func seedSvitloDeliveryObservation(t *testing.T, db *sql.DB, now, fetchedAt time.Time, state string, coverage []store.SvitloCoverageAtom, intervals []store.SvitloSnapshotInterval) {
	t.Helper()
	ctx := context.Background()
	head, err := store.ReadSvitloAuthorization(ctx, db)
	if err != nil {
		t.Fatalf("read svitlo head: %v", err)
	}
	var policyRev, opGen int64
	if err := db.QueryRowContext(ctx, `SELECT revision FROM regional_policy_revision WHERE region_id='mykolaiv'`).Scan(&policyRev); err != nil {
		t.Fatalf("read policy revision: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT generation FROM operator_policy WHERE region_id='mykolaiv' AND operator_id='mykolaivoblenergo'`).Scan(&opGen); err != nil {
		t.Fatalf("read operator generation: %v", err)
	}
	endpointID, _ := svitloEndpointID("mykolaiv", "mykolaivoblenergo")
	snapshotID := "svitlo-mykolaiv-mykolaivoblenergo-1-1-2026-12-20"
	rev, err := store.WriteSvitloSnapshot(ctx, db, store.SvitloSnapshotInput{
		ID: snapshotID, RegionID: "mykolaiv", OperatorID: "mykolaivoblenergo", QueueKey: "1.1",
		DateLabel: "2026-12-20", PublicationState: state,
		FetchedAt: fetchedAt, FirstObservedAt: fetchedAt,
		PayloadVersion: svitlo.PageContractVersion, CanonicalDigest: "digest-" + fetchedAt.Format(time.RFC3339Nano) + "-" + state,
		SourceRole: "fallback", Intervals: intervals, Coverage: coverage,
	})
	if err != nil {
		t.Fatalf("write svitlo snapshot: %v", err)
	}
	if _, err := store.CommitSvitloObservation(ctx, db, store.SvitloCommitObservationInput{
		ID: "obs-" + fetchedAt.Format(time.RFC3339Nano), GrantGeneration: head.Current.Generation,
		RegionID: "mykolaiv", OperatorID: "mykolaivoblenergo", EndpointID: endpointID,
		PolicyRevision: policyRev, OperatorGeneration: opGen, ObservedAt: fetchedAt,
		Publications: []store.PublicationRevision{rev},
	}); err != nil {
		t.Fatalf("commit svitlo observation: %v", err)
	}
}

func svitloFullDayCoverage() []store.SvitloCoverageAtom {
	return []store.SvitloCoverageAtom{{Kind: store.SvitloKindDefinite, StartMinute: 0, EndMinute: 1440}}
}

func svitloFullDayInterval(observedAt time.Time) []store.SvitloSnapshotInterval {
	loc, _ := time.LoadLocation("Europe/Kyiv")
	start := time.Date(2026, 12, 20, 0, 0, 0, 0, loc).UTC()
	end := time.Date(2026, 12, 21, 0, 0, 0, 0, loc).UTC()
	return []store.SvitloSnapshotInterval{{ID: "svitlo-i1", QueueKey: "1.1", DateLabel: "2026-12-20", Start: start, End: end, Certainty: "definite"}}
}

func TestSvitloDeliveryValidationRefreshAndRefusals(t *testing.T) {
	now := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	profile := svitlo.ApprovedProfiles()["mykolaiv"]

	t.Run("4:59 no refresh", func(t *testing.T) {
		pipe, db, _, transport := newSvitloDeliveryFixture(t, now, svitloTestPage(profile, "Сьогодні, 20.12.2026"))
		fetched := now.Add(-5*time.Minute + time.Second)
		seedSvitloDeliveryObservation(t, db, now, fetched, "scheduled", svitloFullDayCoverage(), svitloFullDayInterval(fetched))
		validity := &scheduleValidity{pipeline: pipe}
		v, err := validity.ValidateSchedule(context.Background(), nil, "profile-svitlo", "svitlo", now)
		if err != nil || !v.Usable {
			t.Fatalf("4:59 validation = %+v err=%v, want usable", v, err)
		}
		if v.Coverage.Version == 0 || v.DateLabel != "2026-12-20" {
			t.Fatalf("coverage/date missing: %+v", v)
		}
		if err := validity.RefreshSchedule(context.Background(), "profile-svitlo", "svitlo"); !errors.Is(err, delivery.ErrScheduleRefreshDenied) {
			t.Fatalf("4:59 refresh error = %v, want denied", err)
		}
		if transport.callCount() != 0 {
			t.Fatalf("4:59 issued %d requests, want 0", transport.callCount())
		}
	})

	t.Run("5:00 coalesced refresh commits fresh evidence", func(t *testing.T) {
		pipe, db, _, transport := newSvitloDeliveryFixture(t, now, svitloTestPage(profile, "Сьогодні, 20.12.2026"))
		fetched := now.Add(-5 * time.Minute)
		seedSvitloDeliveryObservation(t, db, now, fetched, "scheduled", svitloFullDayCoverage(), svitloFullDayInterval(fetched))
		validity := &scheduleValidity{pipeline: pipe}
		before, err := validity.ValidateSchedule(context.Background(), nil, "profile-svitlo", "svitlo", now)
		if err != nil || before.Usable || before.Reason != delivery.ScheduleFailureStaleFetch {
			t.Fatalf("5:00 validation = %+v err=%v, want stale_fetch", before, err)
		}
		if err := validity.RefreshSchedule(context.Background(), "profile-svitlo", "svitlo"); err != nil {
			t.Fatalf("5:00 refresh: %v", err)
		}
		if transport.callCount() != 1 {
			t.Fatalf("refresh requests = %d, want 1", transport.callCount())
		}
		after, err := validity.ValidateSchedule(context.Background(), nil, "profile-svitlo", "svitlo", now)
		if err != nil || !after.Usable || after.Reason != "" {
			t.Fatalf("post-refresh validation = %+v err=%v, want fresh usable", after, err)
		}
		if after.Coverage.Version == 0 || after.DateLabel != "2026-12-20" {
			t.Fatalf("post-refresh coverage missing: %+v", after)
		}
	})

	t.Run("cooldown or budget denial issues no request or freshness change", func(t *testing.T) {
		pipe, db, _, transport := newSvitloDeliveryFixture(t, now, svitloTestPage(profile, "Сьогодні, 20.12.2026"))
		fetched := now.Add(-5 * time.Minute)
		seedSvitloDeliveryObservation(t, db, now, fetched, "scheduled", svitloFullDayCoverage(), svitloFullDayInterval(fetched))
		head, err := store.ReadSvitloAuthorization(context.Background(), db)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := store.ReserveSvitloRequest(context.Background(), db, store.SvitloReserveRequestInput{
			ID: "svitlo-existing-reservation", GrantGeneration: head.Current.Generation,
			RegionID: "mykolaiv", At: now.Add(-30 * time.Second), ExpiresAt: now.Add(30 * time.Second),
		}); err != nil {
			t.Fatalf("seed reservation: %v", err)
		}
		validity := &scheduleValidity{pipeline: pipe}
		err = validity.RefreshSchedule(context.Background(), "profile-svitlo", "svitlo")
		if !errors.Is(err, delivery.ErrScheduleRefreshDenied) {
			t.Fatalf("cooldown refresh error = %v, want denied", err)
		}
		if transport.callCount() != 0 {
			t.Fatalf("denied refresh issued %d requests", transport.callCount())
		}
		after, err := validity.ValidateSchedule(context.Background(), nil, "profile-svitlo", "svitlo", now)
		if err != nil || after.Usable || after.Reason != delivery.ScheduleFailureStaleFetch {
			t.Fatalf("denied refresh changed freshness: %+v err=%v", after, err)
		}
	})

	t.Run("grant loss at send-start", func(t *testing.T) {
		pipe, db, provider, transport := newSvitloDeliveryFixture(t, now, svitloTestPage(profile, "Сьогодні, 20.12.2026"))
		fetched := now.Add(-time.Minute)
		seedSvitloDeliveryObservation(t, db, now, fetched, "scheduled", svitloFullDayCoverage(), svitloFullDayInterval(fetched))
		provider.set(svitloauth.Snapshot{}, false, nil)
		validity := &scheduleValidity{pipeline: pipe}
		v, err := validity.ValidateSchedule(context.Background(), nil, "profile-svitlo", "svitlo", now)
		if err != nil || v.Usable || v.Reason != delivery.ScheduleFailureSourceEpochChanged {
			t.Fatalf("grant loss validation = %+v err=%v, want source_epoch_changed", v, err)
		}
		if transport.callCount() != 0 {
			t.Fatalf("grant loss issued transport")
		}
	})

	t.Run("higher source recovery", func(t *testing.T) {
		pipe, db, _, _ := newSvitloDeliveryFixture(t, now, svitloTestPage(profile, "Сьогодні, 20.12.2026"))
		fetched := now.Add(-time.Minute)
		seedSvitloDeliveryObservation(t, db, now, fetched, "scheduled", svitloFullDayCoverage(), svitloFullDayInterval(fetched))
		commitFixtureAuthority(t, db, now, "mykolaiv", "mykolaivoblenergo", "miyinvertor", "svitlo-recovered")
		validity := &scheduleValidity{pipeline: pipe}
		v, err := validity.ValidateSchedule(context.Background(), nil, "profile-svitlo", "svitlo", now)
		if err != nil || v.Usable || v.Reason != "activation_changed" {
			t.Fatalf("recovery validation = %+v err=%v, want activation_changed", v, err)
		}
	})

	t.Run("missing exact date is scope mismatch", func(t *testing.T) {
		pipe, db, _, _ := newSvitloDeliveryFixture(t, now, svitloTestPage(profile, "Сьогодні, 20.12.2026"))
		fetched := now.Add(-time.Minute)
		seedSvitloDeliveryObservation(t, db, now, fetched, "scheduled", svitloFullDayCoverage(), svitloFullDayInterval(fetched))
		validity := &scheduleValidity{pipeline: pipe}
		v, err := validity.ValidateScheduleDate(context.Background(), nil, "profile-svitlo", "svitlo", "2026-12-21", now)
		if err != nil || v.Usable || v.Reason != delivery.ScheduleFailureScopeMismatch {
			t.Fatalf("missing date validation = %+v err=%v, want scope_mismatch", v, err)
		}
	})

	t.Run("unknown coverage is applicability_unknown", func(t *testing.T) {
		pipe, db, _, _ := newSvitloDeliveryFixture(t, now, svitloTestPage(profile, "Сьогодні, 20.12.2026"))
		fetched := now.Add(-time.Minute)
		seedSvitloDeliveryObservation(t, db, now, fetched, "unknown",
			[]store.SvitloCoverageAtom{{Kind: store.SvitloKindUnknown, StartMinute: 0, EndMinute: 1440}}, nil)
		validity := &scheduleValidity{pipeline: pipe}
		v, err := validity.ValidateSchedule(context.Background(), nil, "profile-svitlo", "svitlo", now)
		if err != nil || v.Usable || v.Reason != delivery.ScheduleFailureQualification {
			t.Fatalf("unknown coverage validation = %+v err=%v, want applicability_unknown", v, err)
		}
		if v.Coverage.Version == 0 || len(v.Coverage.Atoms) == 0 {
			t.Fatalf("unknown coverage not carried into validation: %+v", v.Coverage)
		}
	})
}
