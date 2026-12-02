package profile_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/clock"
	"energy-mk/internal/identity"
	"energy-mk/internal/profile"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/store"
)

type fakeLocalities struct {
	byRegion map[model.RegionID][]profile.LocalityOption
}

func (f fakeLocalities) Localities(_ context.Context, region model.RegionID) ([]profile.LocalityOption, error) {
	if options, ok := f.byRegion[region]; ok {
		return options, nil
	}
	return nil, apperr.ErrNotFound
}

type fakeLookup struct {
	supported map[model.RegionID]bool
	result    profile.HouseResult
	lastQuery string
}

func (f *fakeLookup) SupportsAddressLookup(region model.RegionID) bool { return f.supported[region] }

func (f *fakeLookup) LookupHouse(_ context.Context, _ model.RegionID, _ model.OperatorID, address string) (profile.HouseResult, error) {
	f.lastQuery = address
	return f.result, nil
}

type recorder struct{ calls []string }

func (f *recorder) Invalidate(_ context.Context, _ identity.UserID, reason string) error {
	f.calls = append(f.calls, reason)
	return nil
}

func (f *recorder) InvalidateProfile(_ context.Context, _ identity.UserID, _ string, reason string) error {
	f.calls = append(f.calls, reason)
	return nil
}

var _ profile.IntentInvalidator = (*recorder)(nil)

func newService(t *testing.T, opts profile.Options) (*profile.Service, *sql.DB) {
	t.Helper()
	ctx := context.Background()
	db, err := store.Open(ctx, t.TempDir()+"/test.db")
	if err != nil {
		t.Fatalf("open test database: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	seed(t, db)
	if opts.Clock == nil {
		opts.Clock = clock.NewFakeClock(time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC))
	}
	service, err := profile.New(db, opts)
	if err != nil {
		t.Fatalf("new profile service: %v", err)
	}
	return service, db
}

func seed(t *testing.T, db *sql.DB) {
	t.Helper()
	stmts := []string{
		`INSERT INTO regions(id,name,enabled) VALUES ('mykolaiv','Миколаївська область',1)`,
		`INSERT INTO regions(id,name,enabled) VALUES ('dnipro','Дніпропетровська область',1)`,
		`INSERT INTO regions(id,name,enabled) VALUES ('odesa','Одеська область',0)`,
		`INSERT INTO operators(id,region_id,name) VALUES ('obl','mykolaiv','Миколаївобленерго')`,
		`INSERT INTO operators(id,region_id,name) VALUES ('dnem','dnipro','ДнЕМ')`,
		`INSERT INTO operators(id,region_id,name) VALUES ('tsek','dnipro','ЦЕК')`,
		`INSERT INTO queues(region_id,operator_id,queue_key,name) VALUES ('mykolaiv','obl','1.1','1.1')`,
		`INSERT INTO queues(region_id,operator_id,queue_key,name) VALUES ('mykolaiv','obl','1.2','1.2')`,
		`INSERT INTO queues(region_id,operator_id,queue_key,name) VALUES ('dnipro','dnem','1.1','1.1')`,
		`INSERT INTO queues(region_id,operator_id,queue_key,name) VALUES ('dnipro','dnem','1.2','1.2')`,
		`INSERT INTO queues(region_id,operator_id,queue_key,name) VALUES ('dnipro','tsek','1.1','1.1')`,
		`INSERT INTO queues(region_id,operator_id,queue_key,name) VALUES ('mykolaiv','obl','9.9','9.9')`,
		`INSERT INTO queue_mappings(source_id,region_id,operator_id,external_id,queue_key,verified_at) VALUES ('ranok','mykolaiv','obl','mk-1.1','1.1','2026-11-17T00:00:00Z')`,
		`INSERT INTO queue_mappings(source_id,region_id,operator_id,external_id,queue_key,verified_at) VALUES ('ranok','mykolaiv','obl','mk-1.2','1.2','2026-11-17T00:00:00Z')`,
		`INSERT INTO queue_mappings(source_id,region_id,operator_id,external_id,queue_key,verified_at) VALUES ('ranok','dnipro','dnem','dp-1.1','1.1','2026-11-17T00:00:00Z')`,
		`INSERT INTO queue_mappings(source_id,region_id,operator_id,external_id,queue_key,verified_at) VALUES ('ranok','dnipro','dnem','dp-1.2','1.2','2026-11-17T00:00:00Z')`,
		`INSERT INTO queue_mappings(source_id,region_id,operator_id,external_id,queue_key,verified_at) VALUES ('ranok','dnipro','tsek','tk-1.1','1.1','2026-11-17T00:00:00Z')`,
	}
	for _, stmt := range stmts {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("seed %q: %v", stmt, err)
		}
	}
}

func contact() profile.Contact {
	return profile.Contact{
		UserID:       42,
		ChatID:       42,
		Username:     "tester",
		DisplayName:  "Тест",
		LanguageCode: "uk",
		PhotoFileRef: "file-ref-1",
	}
}

func configured(t *testing.T, service *profile.Service, queue model.QueueKey) profile.Profile {
	t.Helper()
	ctx := context.Background()
	if _, err := service.Start(ctx, contact()); err != nil {
		t.Fatalf("start: %v", err)
	}
	if _, err := service.SelectRegion(ctx, 42, "mykolaiv"); err != nil {
		t.Fatalf("select region: %v", err)
	}
	p, err := service.SelectQueue(ctx, 42, queue)
	if err != nil {
		t.Fatalf("select queue: %v", err)
	}
	return p
}

func TestStartCreatesSingleActiveProfileWithDefaults(t *testing.T) {
	service, db := newService(t, profile.Options{Source: "ranok"})
	ctx := context.Background()

	view, err := service.Start(ctx, contact())
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	if view.Step != profile.StepNew {
		t.Fatalf("step = %q, want %q", view.Step, profile.StepNew)
	}
	view, err = service.SelectRegion(ctx, 42, "mykolaiv")
	if err != nil {
		t.Fatalf("select region: %v", err)
	}
	if view.Step != profile.StepQueue || len(view.Queues) != 2 {
		t.Fatalf("step = %q queues = %d, want queue step with 2 options", view.Step, len(view.Queues))
	}
	p, err := service.SelectQueue(ctx, 42, "1.1")
	if err != nil {
		t.Fatalf("select queue: %v", err)
	}
	if p.LeadMinutes != 15 || p.EmergencyBypass || p.QuietHours != nil || p.Pause.Active {
		t.Fatalf("unexpected defaults: %+v", p)
	}
	if !p.Alerts.PreWarning || !p.Alerts.Restoration || !p.Alerts.Start || !p.Alerts.Change || !p.Alerts.TomorrowPublication || !p.Alerts.TomorrowRevision {
		t.Fatalf("alert defaults not enabled: %+v", p.Alerts)
	}

	again, err := service.Start(ctx, contact())
	if err != nil {
		t.Fatalf("restart: %v", err)
	}
	if again.Step != profile.StepComplete || again.Profile == nil || again.Profile.ID != p.ID {
		t.Fatalf("restart did not resume the same profile: %+v", again)
	}
	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM profiles WHERE user_id = 42 AND active = 1`).Scan(&count); err != nil {
		t.Fatalf("count profiles: %v", err)
	}
	if count != 1 {
		t.Fatalf("active profiles = %d, want 1", count)
	}
}

func TestMultiOperatorRequiresOperatorChoice(t *testing.T) {
	service, _ := newService(t, profile.Options{Source: "ranok"})
	ctx := context.Background()
	if _, err := service.Start(ctx, contact()); err != nil {
		t.Fatalf("start: %v", err)
	}
	view, err := service.SelectRegion(ctx, 42, "dnipro")
	if err != nil {
		t.Fatalf("select region: %v", err)
	}
	if view.Step != profile.StepOperator || len(view.Queues) != 0 {
		t.Fatalf("step = %q queues = %d, want operator step without queues", view.Step, len(view.Queues))
	}
	if _, err := service.SelectQueue(ctx, 42, "1.1"); err == nil {
		t.Fatal("selecting a queue without an operator succeeded")
	} else {
		var validation *apperr.ValidationError
		if !errors.As(err, &validation) || validation.Field != "operator" {
			t.Fatalf("error = %v, want operator validation error", err)
		}
	}
	view, err = service.SelectOperator(ctx, 42, "tsek")
	if err != nil {
		t.Fatalf("select operator: %v", err)
	}
	if view.Step != profile.StepQueue || len(view.Queues) != 1 {
		t.Fatalf("step = %q queues = %d, want one TSEK queue", view.Step, len(view.Queues))
	}
	p, err := service.SelectQueue(ctx, 42, "1.1")
	if err != nil {
		t.Fatalf("select queue: %v", err)
	}
	if p.Operator != "tsek" {
		t.Fatalf("operator = %q, want tsek", p.Operator)
	}
}

func TestDisabledRegionAndUnmappedQueueRejected(t *testing.T) {
	service, db := newService(t, profile.Options{Source: "ranok"})
	ctx := context.Background()
	if _, err := service.Start(ctx, contact()); err != nil {
		t.Fatalf("start: %v", err)
	}
	if _, err := service.SelectRegion(ctx, 42, "odesa"); err == nil {
		t.Fatal("disabled region was accepted")
	} else if !errors.Is(err, apperr.ErrRegionUnsupported) {
		t.Fatalf("error = %v, want ErrRegionUnsupported", err)
	}
	if _, err := service.SelectRegion(ctx, 42, "mykolaiv"); err != nil {
		t.Fatalf("select region: %v", err)
	}
	if _, err := service.SelectQueue(ctx, 42, "9.9"); err == nil {
		t.Fatal("unmapped queue was accepted")
	} else if !errors.Is(err, apperr.ErrUnmappedQueue) {
		t.Fatalf("error = %v, want ErrUnmappedQueue", err)
	}
	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM profiles`).Scan(&count); err != nil {
		t.Fatalf("count profiles: %v", err)
	}
	if count != 0 {
		t.Fatalf("profiles = %d, want none", count)
	}
}

func TestQueueAndLeadChangesInvalidatePendingIntents(t *testing.T) {
	rec := &recorder{}
	service, db := newService(t, profile.Options{Source: "ranok", Intents: rec})
	ctx := context.Background()
	p := configured(t, service, "1.1")

	if _, err := service.SetLeadMinutes(ctx, 42, 30); err != nil {
		t.Fatalf("set lead: %v", err)
	}
	updated, err := service.SelectQueue(ctx, 42, "1.2")
	if err != nil {
		t.Fatalf("change queue: %v", err)
	}
	if updated.ID != p.ID || updated.Queue != "1.2" {
		t.Fatalf("queue change created a new profile or kept the old queue: %+v", updated)
	}
	if len(rec.calls) != 2 || rec.calls[0] != profile.ReasonLeadChange || rec.calls[1] != profile.ReasonScopeChange {
		t.Fatalf("invalidation calls = %v, want lead then scope", rec.calls)
	}
	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM profiles WHERE user_id = 42`).Scan(&count); err != nil {
		t.Fatalf("count profiles: %v", err)
	}
	if count != 1 {
		t.Fatalf("profile rows = %d, want 1", count)
	}
}

func TestQuietHoursAndSilenceRemainIndependent(t *testing.T) {
	service, db := newService(t, profile.Options{Source: "ranok"})
	ctx := context.Background()
	p := configured(t, service, "1.1")
	window, err := profile.ParseQuietHours("23:00", "07:00")
	if err != nil {
		t.Fatalf("parse quiet hours: %v", err)
	}
	if _, err := service.SetQuietHours(ctx, 42, &window); err != nil {
		t.Fatalf("set quiet hours: %v", err)
	}
	p, err = service.SetSilence(ctx, 42, p.ID, true)
	if err != nil {
		t.Fatalf("set silence: %v", err)
	}
	if p.QuietHours == nil || *p.QuietHours != window || !p.Pause.Active {
		t.Fatalf("both states not stored: %+v", p)
	}
	var pausedUntil sql.NullString
	if err := db.QueryRow(`SELECT paused_until FROM profiles WHERE id = ?`, p.ID).Scan(&pausedUntil); err != nil {
		t.Fatalf("read paused_until: %v", err)
	}
	if pausedUntil.Valid {
		t.Fatalf("silence stored a resume instant: %q", pausedUntil.String)
	}
	p, err = service.SetSilence(ctx, 42, p.ID, false)
	if err != nil {
		t.Fatalf("clear silence: %v", err)
	}
	if p.Pause.Active || p.QuietHours == nil || *p.QuietHours != window {
		t.Fatalf("clearing silence altered quiet hours: %+v", p)
	}
	p, err = service.SetQuietHours(ctx, 42, nil)
	if err != nil {
		t.Fatalf("clear quiet hours: %v", err)
	}
	if p.QuietHours != nil {
		t.Fatalf("quiet hours not cleared: %+v", p)
	}
}

func TestLocalitiesRequireVerifiedListAndHouseLookupIsOptional(t *testing.T) {
	lookup := &fakeLookup{
		supported: map[model.RegionID]bool{"dnipro": true},
		result:    profile.HouseResult{Region: "dnipro", Operator: "dnem", Queue: "1.1"},
	}
	service, _ := newService(t, profile.Options{
		Source:     "ranok",
		Localities: fakeLocalities{byRegion: map[model.RegionID][]profile.LocalityOption{"mykolaiv": {{ID: "mk-city", Name: "Миколаїв"}}}},
		Lookup:     lookup,
	})
	ctx := context.Background()
	configured(t, service, "1.1")
	if _, err := service.SetLocalities(ctx, 42, []string{"mk-city"}); err != nil {
		t.Fatalf("set verified locality: %v", err)
	}
	if _, err := service.SetLocalities(ctx, 42, []string{"some free text"}); err == nil {
		t.Fatal("free-text locality accepted")
	} else {
		var validation *apperr.ValidationError
		if !errors.As(err, &validation) || validation.Field != "localities" {
			t.Fatalf("error = %v, want localities validation error", err)
		}
	}
	if _, err := service.ProposeHouseLookup(ctx, 42, "вул. Тестова 1"); err == nil {
		t.Fatal("house lookup accepted for unsupported region")
	} else if !errors.Is(err, apperr.ErrLookupUnsupported) {
		t.Fatalf("error = %v, want ErrLookupUnsupported", err)
	}

	// A multi-operator region needs a chosen operator before lookup.
	if _, err := service.SelectRegion(ctx, 42, "dnipro"); err != nil {
		t.Fatalf("select region: %v", err)
	}
	if _, err := service.SelectOperator(ctx, 42, "dnem"); err != nil {
		t.Fatalf("select operator: %v", err)
	}
	proposal, err := service.ProposeHouseLookup(ctx, 42, "просп. Тестовий 2")
	if err != nil {
		t.Fatalf("supported house lookup: %v", err)
	}
	if proposal.Queue != "1.1" || lookup.lastQuery != "просп. Тестовий 2" {
		t.Fatalf("proposal = %+v", proposal)
	}
	if _, err := service.ApplyHouseLookup(ctx, 42, proposal, false); err == nil {
		t.Fatal("unconfirmed house lookup applied")
	}
	if _, err := service.ApplyHouseLookup(ctx, 42, proposal, true); err != nil {
		t.Fatalf("confirmed house lookup: %v", err)
	}
}

func TestSupportViewContainsOnlyOperationalMetadata(t *testing.T) {
	service, _ := newService(t, profile.Options{Source: "ranok"})
	ctx := context.Background()
	configured(t, service, "1.1")
	view, err := service.Support(ctx, 42)
	if err != nil {
		t.Fatalf("support view: %v", err)
	}
	if view.User.PhotoFileRef != "file-ref-1" {
		t.Fatalf("photo reference not stored: %+v", view.User)
	}
	payload, err := json.Marshal(view)
	if err != nil {
		t.Fatalf("marshal support view: %v", err)
	}
	for _, forbidden := range []string{"phone", "contact", "address", "message", "image"} {
		if strings.Contains(strings.ToLower(string(payload)), forbidden) {
			t.Fatalf("support view contains forbidden field %q: %s", forbidden, payload)
		}
	}
}

func TestRequestDeletionStopsNotificationsAndKeepsProfile(t *testing.T) {
	rec := &recorder{}
	service, _ := newService(t, profile.Options{Source: "ranok", Intents: rec})
	ctx := context.Background()
	configured(t, service, "1.1")
	p, err := service.RequestDeletion(ctx, 42)
	if err != nil {
		t.Fatalf("request deletion: %v", err)
	}
	if !p.DeletionRequested {
		t.Fatalf("profile not marked deletion requested: %+v", p)
	}
	if len(rec.calls) != 1 || rec.calls[0] != profile.ReasonDeletion {
		t.Fatalf("invalidation calls = %v, want deletion", rec.calls)
	}
}
