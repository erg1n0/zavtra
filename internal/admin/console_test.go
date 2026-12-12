package admin_test

import (
	"bytes"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/admin"
	"energy-mk/internal/schedule/model"
)

func TestSourceHealthShowsDegradedStateAndNeverHealthy(t *testing.T) {
	env := newTestEnv(t)
	recorder := env.get(t, "/admin/sources")
	requireStatus(t, recorder, http.StatusOK)
	body := recorder.Body.String()
	dnipro := rowAfter(body, "Дніпропетровська область")
	for _, want := range []string{"застарілий", "timeout", "3"} {
		if !strings.Contains(dnipro, want) {
			t.Errorf("dnipro region row missing %q:\n%s", want, dnipro)
		}
	}
	requireAbsent(t, dnipro, "здоровий")
	requireContains(t, body, "ДнЕМ (ДТЕК)/7.9")
}

func TestDisabledRegionsAreNotShownAsFailedOrStale(t *testing.T) {
	env := newTestEnv(t)
	recorder := env.get(t, "/admin/sources")
	requireStatus(t, recorder, http.StatusOK)
	lviv := rowAfter(recorder.Body.String(), "Львівська область")
	requireContains(t, lviv, "вимкнено")
	requireAbsent(t, lviv, "застарілий")
	requireAbsent(t, lviv, "збій")
}

func TestAllDeclaredRegionsAppearWithEnabledState(t *testing.T) {
	env := newTestEnv(t)
	names := []string{"Вінницька", "Волинська", "Дніпропетровська", "Донецька", "Житомирська", "Закарпатська",
		"Запорізька", "Івано-Франківська", "Київська", "Кіровоградська", "Луганська", "Львівська", "Миколаївська",
		"Одеська", "Полтавська", "Рівненська", "Сумська", "Тернопільська", "Харківська", "Херсонська",
		"Хмельницька", "Черкаська", "Чернівецька", "Чернігівська", "Київ", "Автономна Республіка Крим"}
	env.health.snapshot.Regions = nil
	for index, name := range names {
		enabled := index == 2 || index == 12
		env.health.snapshot.Regions = append(env.health.snapshot.Regions, admin.RegionCoverage{ID: model.RegionID(fmt.Sprintf("r%d", index)), Name: name, Enabled: enabled})
	}
	recorder := env.get(t, "/admin/sources")
	requireStatus(t, recorder, http.StatusOK)
	body := recorder.Body.String()
	for _, name := range names {
		requireContains(t, body, name)
	}
	if got := strings.Count(body, ">вимкнено<"); got < 24 {
		t.Errorf("disabled state count = %d, want at least 24", got)
	}
}

func TestSourcesPageShowsActiveSourceAndHistory(t *testing.T) {
	env := newTestEnv(t)
	env.health.snapshot.ActiveByRegion = map[model.RegionID]model.SourceID{"mykolaiv": "miyinvertor"}
	env.health.snapshot.Sources = []model.SourceHealth{
		{Source: "miyinvertor", Region: "mykolaiv", Operator: "mykolaivoblenergo", LastSuccessAt: testNow.Add(-time.Minute),
			Declared: true, Enabled: true},
		{Source: "ranok", Region: "mykolaiv", Operator: "mykolaivoblenergo", LastSuccessAt: testNow.Add(-time.Hour),
			Declared: true, Enabled: true, Stale: true, ConsecutiveFailures: 4, ErrorClass: "timeout"},
	}
	recorder := env.get(t, "/admin/sources")
	requireStatus(t, recorder, http.StatusOK)
	body := recorder.Body.String()
	requireAbsent(t, body, "Активне джерело: <strong>")
	active := rowAfter(body, "Миколаївобленерго")
	requireContains(t, active, "активне")
	requireContains(t, active, "здоровий")
	history := rowAfter(body, ">ranok<")
	requireContains(t, history, "історія")
	requireContains(t, history, "застарілий")
	requireAbsent(t, history, "активне")
	// The inactive source's failing row must not degrade the active region.
	region := rowAfter(body, "Миколаївська область")
	requireContains(t, region, "miyinvertor")
	requireContains(t, region, "здоровий")
	requireAbsent(t, region, "застарілий")
}

func TestOperatorHealthIsIndependentAndShowsSuspension(t *testing.T) {
	env := newTestEnv(t)
	env.health.snapshot.ActiveByRegion = map[model.RegionID]model.SourceID{"mykolaiv": "miyinvertor", "dnipro": "miyinvertor"}
	env.health.snapshot.Sources = []model.SourceHealth{
		{Source: "miyinvertor", Region: "dnipro", Operator: "dnem", LastSuccessAt: testNow.Add(-time.Minute),
			Declared: true, Enabled: true},
		{Source: "miyinvertor", Region: "dnipro", Operator: "tsek", LastSuccessAt: testNow.Add(-45 * time.Minute),
			Declared: true, Enabled: true, Stale: true, ConsecutiveFailures: 2, ErrorClass: "timeout",
			Incompatible: true, IncompatibleCount: 3},
		{Source: "miyinvertor", Region: "mykolaiv", Operator: "mykolaivoblenergo", LastSuccessAt: testNow.Add(-time.Minute),
			Declared: true, Enabled: true, UnavailableReason: "suspended"},
	}
	recorder := env.get(t, "/admin/sources")
	requireStatus(t, recorder, http.StatusOK)
	body := recorder.Body.String()
	requireContains(t, body, "ДнЕМ (ДТЕК)")
	requireContains(t, body, "ЦЕК")
	dnem := rowAfter(body, "ДнЕМ (ДТЕК)")
	requireContains(t, dnem, "здоровий")
	requireAbsent(t, dnem, "несумісний")
	requireAbsent(t, dnem, "застарілий")
	tsek := rowAfter(body, "ЦЕК")
	requireContains(t, tsek, "несумісний")
	requireContains(t, tsek, "3")
	suspended := rowAfter(body, "призупинено")
	requireContains(t, suspended, "suspended")
}

func TestSourceHealthShowsRoleFallbackAndCatalogueEvidence(t *testing.T) {
	env := newTestEnv(t)
	env.health.snapshot.ActiveByRegion = map[model.RegionID]model.SourceID{"mykolaiv": "official"}
	env.health.snapshot.Sources = []model.SourceHealth{{
		Source: "official", Region: "mykolaiv", Operator: "mykolaivoblenergo",
		Role: "primary", LastSuccessAt: testNow.Add(-2 * time.Minute), Declared: true, Enabled: true,
		MappingGaps: []string{"gap-one"}, Stale: true, Incompatible: true, IncompatibleCount: 2,
		FallbackReason: "primary official unusable: source_unavailable",
		EmergencyState: "active", GAVState: "active", SGAVState: "clear",
		GAVFetchedAt: testNow.Add(-3 * time.Minute), SGAVFetchedAt: testNow.Add(-4 * time.Minute),
	}}
	recorder := env.get(t, "/admin/sources")
	requireStatus(t, recorder, http.StatusOK)
	body := recorder.Body.String()
	row := rowAfter(body, "Миколаївобленерго")
	for _, want := range []string{
		"primary", "primary official unusable: source_unavailable", "gap-one",
		"active", "clear", "3 хв тому", "4 хв тому",
	} {
		requireContains(t, row, want)
	}
	if !strings.Contains(row, ">2<") {
		t.Errorf("source row missing incompatible count 2:\n%s", row)
	}
	if !strings.Contains(row, ">так<") {
		t.Errorf("source row missing stale marker:\n%s", row)
	}
}

func TestAnnouncementLifecycleWithExplicitConfirmations(t *testing.T) {
	env := newTestEnv(t)
	preview := env.post(t, "/admin/announcements/a1/preview", url.Values{}, true)
	requireStatus(t, preview, http.StatusOK)
	requireContains(t, preview.Body.String(), "Планове відключення 14:00–16:00")
	requireContains(t, preview.Body.String(), "Попередній перегляд записано")

	schedule := env.post(t, "/admin/announcements/a1/schedule", url.Values{"scheduled_at": {"2026-11-18T10:00"}}, true)
	requireStatus(t, schedule, http.StatusBadRequest)
	if calls := env.announcements.Calls(); len(calls) != 1 || calls[0] != "preview" {
		t.Fatalf("schedule applied without explicit confirmation: %v", calls)
	}

	ok := env.post(t, "/admin/announcements/a1/schedule", url.Values{"scheduled_at": {"2026-11-18T10:00"}, "confirm": {"yes"}}, true)
	requireStatus(t, ok, http.StatusSeeOther)

	cancel := env.post(t, "/admin/announcements/a1/cancel", url.Values{}, true)
	requireStatus(t, cancel, http.StatusBadRequest)
	cancelOK := env.post(t, "/admin/announcements/a1/cancel", url.Values{"confirm": {"yes"}}, true)
	requireStatus(t, cancelOK, http.StatusSeeOther)

	duplicate := env.post(t, "/admin/announcements/a1/duplicate", url.Values{}, true)
	requireStatus(t, duplicate, http.StatusBadRequest)
	duplicateOK := env.post(t, "/admin/announcements/a1/duplicate", url.Values{"confirm": {"yes"}}, true)
	requireStatus(t, duplicateOK, http.StatusSeeOther)
}

func TestDuplicateContentRequiresConfirmation(t *testing.T) {
	env := newTestEnv(t)
	env.announcements.match = &admin.Announcement{ID: "a1", Body: "Те саме", Audience: "all", State: "scheduled", CreatedAt: testNow}
	form := url.Values{"body": {"Те саме"}, "audience": {"all"}}
	first := env.post(t, "/admin/announcements", form, true)
	requireStatus(t, first, http.StatusConflict)
	requireContains(t, first.Body.String(), "ідентичне активне оголошення")
	if len(env.announcements.Calls()) != 0 {
		t.Fatalf("duplicate created without confirmation: %v", env.announcements.Calls())
	}
	form.Set("confirm_duplicate", "yes")
	second := env.post(t, "/admin/announcements", form, true)
	requireStatus(t, second, http.StatusSeeOther)
}

func TestSupportLookupIsAuditedAndShowsAllowedFieldsOnly(t *testing.T) {
	env := newTestEnv(t)
	recorder := env.get(t, "/admin/support/1")
	requireStatus(t, recorder, http.StatusOK)
	body := recorder.Body.String()
	for _, want := range []string{"Олена", "mykolaiv", "23:00–07:00", "Історія повідомлень не зберігається"} {
		requireContains(t, body, want)
	}
	requireAbsent(t, body, "photo-ref-1")
	requireAbsent(t, body, "message")
	if len(env.support.audits) != 1 || env.support.audits[0] != testActor+":1" {
		t.Fatalf("audit calls = %v", env.support.audits)
	}
}

func TestSupportLookupFailsClosedWhenAuditFails(t *testing.T) {
	env := newTestEnv(t)
	env.support.auditErr = fmt.Errorf("audit unavailable")
	recorder := env.get(t, "/admin/support/1")
	requireStatus(t, recorder, http.StatusInternalServerError)
	requireAbsent(t, recorder.Body.String(), "Олена")
}

func TestTelegramPhotoIsProxiedOnDemandWithoutPersistence(t *testing.T) {
	env := newTestEnv(t)
	first := env.get(t, "/admin/support/1/photo")
	requireStatus(t, first, http.StatusOK)
	if got := first.Header().Get("Content-Type"); got != "image/jpeg" {
		t.Fatalf("content type = %q", got)
	}
	requireContains(t, first.Body.String(), "\xff\xd8")
	second := env.get(t, "/admin/support/1/photo")
	requireStatus(t, second, http.StatusOK)
	if env.support.photoCalls != 2 {
		t.Fatalf("photo fetches = %d, want 2 (no cache/persistence)", env.support.photoCalls)
	}
	if len(env.support.audits) != 2 {
		t.Fatalf("photo accesses not audited: %v", env.support.audits)
	}
}

func TestSupportViewShowsEveryNamedProfileInFixedOrderWithoutResumeTime(t *testing.T) {
	env := newTestEnv(t)
	base := sampleSupportProfiles()[0]
	home := base
	home.Name = "home"
	work := base
	work.Name = "work"
	work.Region = "dnipro"
	work.Silenced = true
	family := base
	family.Name = "family"
	family.Region = "lviv"
	env.support.view.Profiles = []admin.SupportProfile{home, work, family}

	body := env.get(t, "/admin/support/1").Body.String()
	homeAt := strings.Index(body, ">Home<")
	workAt := strings.Index(body, ">Work<")
	familyAt := strings.Index(body, ">Family<")
	if homeAt < 0 || workAt < 0 || familyAt < 0 {
		t.Fatalf("support view missing named profiles:\n%s", body)
	}
	if !(homeAt < workAt && workAt < familyAt) {
		t.Fatalf("profile order = home %d, work %d, family %d", homeAt, workAt, familyAt)
	}
	for _, want := range []string{"<td>dnipro<", "<td>lviv<"} {
		requireContains(t, body, want)
	}
	if got := strings.Count(body, "Тиша</th><td>так<"); got != 1 {
		t.Fatalf("silenced profile rows = %d, want 1:\n%s", got, body)
	}
	if got := strings.Count(body, "Тиша</th><td>ні<"); got != 2 {
		t.Fatalf("unsilenced profile rows = %d, want 2:\n%s", got, body)
	}
	requireAbsent(t, body, "Пауза")
}

func TestDeletionCompletionRequiresConfirmation(t *testing.T) {
	env := newTestEnv(t)
	noConfirm := env.post(t, "/admin/deletions/7/complete", url.Values{}, true)
	requireStatus(t, noConfirm, http.StatusBadRequest)
	if len(env.deletions.completed) != 0 {
		t.Fatalf("deletion completed without confirmation")
	}
	ok := env.post(t, "/admin/deletions/7/complete", url.Values{"confirm": {"yes"}}, true)
	requireStatus(t, ok, http.StatusOK)
	requireContains(t, ok.Body.String(), "Видалення завершено")
	if len(env.deletions.completed) != 1 || env.deletions.completed[0] != 7 {
		t.Fatalf("completed = %v", env.deletions.completed)
	}
}

func TestRetentionBoundsKeepPreviousValue(t *testing.T) {
	env := newTestEnv(t)
	for _, form := range []url.Values{
		{"delivery_days": {"0"}, "aggregate_days": {"730"}, "min_group": {"5"}},
		{"delivery_days": {"180"}, "aggregate_days": {"10"}, "min_group": {"5"}},
		{"delivery_days": {"180"}, "aggregate_days": {"730"}, "min_group": {"1"}},
		{"delivery_days": {"99999"}, "aggregate_days": {"730"}, "min_group": {"5"}},
	} {
		recorder := env.post(t, "/admin/retention", form, true)
		requireStatus(t, recorder, http.StatusBadRequest)
		if len(env.retention.saved) != 0 {
			t.Fatalf("out-of-bounds retention saved: %v", env.retention.saved)
		}
		requireContains(t, recorder.Body.String(), "value=\"180\"")
	}
	ok := env.post(t, "/admin/retention", url.Values{"delivery_days": {"90"}, "aggregate_days": {"365"}, "min_group": {"10"}}, true)
	requireStatus(t, ok, http.StatusOK)
	if len(env.retention.saved) != 1 || env.retention.saved[0] != (admin.RetentionSettings{DeliveryDays: 90, AggregateDays: 365, MinGroup: 10}) {
		t.Fatalf("saved = %v", env.retention.saved)
	}
}

func TestAnalyticsSuppressesSmallGroups(t *testing.T) {
	env := newTestEnv(t)
	recorder := env.get(t, "/admin/analytics")
	requireStatus(t, recorder, http.StatusOK)
	body := recorder.Body.String()
	requireContains(t, body, "96%")
	requireContains(t, body, ">12<")
	// mykolaiv has 8 profiles (shown), dnipro has 4 (suppressed).
	requireContains(t, body, ">8<")
	dnipro := rowAfter(body, "dnipro")
	requireContains(t, dnipro, "приховано")

	env.analytics.report = admin.AnalyticsReport{ActiveProfiles: 3, Deliveries: 2, Delivered: 2, MinGroup: 5}
	small := env.get(t, "/admin/analytics")
	requireStatus(t, small, http.StatusOK)
	requireContains(t, small.Body.String(), "приховано")
	requireAbsent(t, small.Body.String(), "100%")
}

func TestAuditIsFilterableNewestFirstAndReadOnly(t *testing.T) {
	env := newTestEnv(t)
	recorder := env.get(t, "/admin/audit?actor=operator&action=user.support.view&from=2026-11-16&to=2026-11-17")
	requireStatus(t, recorder, http.StatusOK)
	if len(env.audit.filters) != 1 {
		t.Fatalf("filters = %d", len(env.audit.filters))
	}
	filter := env.audit.filters[0]
	if filter.Actor != "operator" || filter.Action != "user.support.view" || filter.From == nil || filter.To == nil {
		t.Fatalf("filter = %+v", filter)
	}
	body := recorder.Body.String()
	first := strings.Index(body, "user.support.view")
	second := strings.Index(body, "announcement.create")
	if first < 0 || second < 0 || first > second {
		t.Fatalf("audit not newest first: support=%d create=%d", first, second)
	}
	requireAbsent(t, body, "/admin/audit/")
	requireAbsent(t, body, "delete")
}

func TestAuditRejectsInvalidFilterWithoutQuerying(t *testing.T) {
	env := newTestEnv(t)
	recorder := env.get(t, "/admin/audit?from=17.11.2026")
	requireStatus(t, recorder, http.StatusBadRequest)
	if len(env.audit.filters) != 0 {
		t.Fatalf("audit queried with invalid filter")
	}
	_ = time.Now
}

// rowAfter returns the first table row containing marker, bounded by its own
// <tr>…</tr> tags so assertions cannot pick up text from adjacent rows.
// Whitespace is normalized so markers can span the template's line breaks.
func rowAfter(body, marker string) string {
	normalize := func(value string) string {
		return strings.Join(strings.Fields(value), "")
	}
	want := normalize(marker)
	for rest := body; ; {
		start := strings.Index(rest, "<tr")
		if start < 0 {
			return ""
		}
		end := strings.Index(rest[start:], "</tr>")
		if end < 0 {
			return ""
		}
		row := rest[start : start+end+len("</tr>")]
		if strings.Contains(normalize(row), want) {
			return row
		}
		rest = rest[start+end+len("</tr>"):]
	}
}

func TestSupportSearchPassesAdministratorActor(t *testing.T) {
	env := newTestEnv(t)
	recorder := env.get(t, "/admin/support?q=olena")
	requireStatus(t, recorder, http.StatusOK)
	if len(env.support.searches) != 1 || env.support.searches[0] != testActor+":olena" {
		t.Fatalf("search calls = %v", env.support.searches)
	}
}

func TestSupportSearchFailsClosedWithoutDisclosure(t *testing.T) {
	env := newTestEnv(t)
	env.support.lookupErr = fmt.Errorf("audit unavailable")
	recorder := env.get(t, "/admin/support?q=olena")
	requireStatus(t, recorder, http.StatusInternalServerError)
	requireAbsent(t, recorder.Body.String(), "Олена")
}

func TestDeletionQueuePassesAdministratorActor(t *testing.T) {
	env := newTestEnv(t)
	recorder := env.get(t, "/admin/deletions")
	requireStatus(t, recorder, http.StatusOK)
	if len(env.deletions.pendingBy) != 1 || env.deletions.pendingBy[0] != testActor {
		t.Fatalf("deletion queue actors = %v", env.deletions.pendingBy)
	}
}

func TestAnalyticsSuppressesByDistinctPeopleNotDeliveries(t *testing.T) {
	env := newTestEnv(t)
	// Many alert sends and deliveries from two people stay suppressed even
	// though the volume itself is large.
	env.analytics.report = admin.AnalyticsReport{
		ActiveProfiles: 10, AlertUsers: 2, AlertsSent: 900,
		DeliveryUsers: 2, Deliveries: 1000, Delivered: 999,
		Regions:  []admin.RegionStat{{Region: "mykolaiv", Profiles: 10}},
		MinGroup: 5,
	}
	body := env.get(t, "/admin/analytics").Body.String()
	requireAbsent(t, body, "90%")
	requireAbsent(t, body, ">900<")
	requireContains(t, body, "приховано")

	env.analytics.report = admin.AnalyticsReport{
		ActiveProfiles: 10, AlertUsers: 11, AlertsSent: 900,
		DeliveryUsers: 12, Deliveries: 1000, Delivered: 999,
		Regions:  []admin.RegionStat{{Region: "mykolaiv", Profiles: 10}},
		MinGroup: 5,
	}
	body = env.get(t, "/admin/analytics").Body.String()
	requireContains(t, body, ">900<")
	requireContains(t, body, "99%")
}

func TestSourcesPageResolvesRegionalSelectionsFromLiveShape(t *testing.T) {
	env := newTestEnv(t)
	env.health.snapshot.ActiveByRegion = map[model.RegionID]model.SourceID{"mykolaiv": "official", "dnipro": "miyinvertor"}
	env.health.snapshot.Sources = []model.SourceHealth{
		{Source: "official", Region: "mykolaiv", Operator: "mykolaivoblenergo", LastSuccessAt: testNow.Add(-2 * time.Minute),
			PayloadVersion: "v2", Role: "primary", Declared: true, Enabled: true},
		{Source: "miyinvertor", Region: "dnipro", Operator: "dnem", LastSuccessAt: testNow.Add(-time.Minute),
			PayloadVersion: "v2", Declared: true, Enabled: true},
		{Source: "miyinvertor", Region: "mykolaiv", Operator: "mykolaivoblenergo", LastSuccessAt: testNow.Add(-time.Hour),
			PayloadVersion: "v2", Declared: true, Enabled: true, Stale: true, ConsecutiveFailures: 4, ErrorClass: "timeout"},
		{Source: "ranok", Region: "mykolaiv", Operator: "mykolaivoblenergo", LastSuccessAt: testNow.Add(-3 * time.Hour),
			PayloadVersion: "v1", Declared: true, Enabled: true, Incompatible: true, IncompatibleCount: 2},
		{Source: "ranok", Region: "dnipro", Operator: "dnem", LastSuccessAt: testNow.Add(-30 * time.Minute),
			PayloadVersion: "v1", Declared: true, Enabled: true, Incompatible: true, IncompatibleCount: 1},
	}
	recorder := env.get(t, "/admin/sources")
	requireStatus(t, recorder, http.StatusOK)
	body := recorder.Body.String()
	requireAbsent(t, body, "Активне джерело: <strong>")
	requireContains(t, body, "Активне джерело визначається окремо для кожного регіону")
	mykolaiv := rowAfter(body, "Миколаївська область")
	requireContains(t, mykolaiv, "official")
	requireContains(t, mykolaiv, "здоровий")
	requireAbsent(t, mykolaiv, "застарілий")
	requireAbsent(t, mykolaiv, "несумісний")
	dnipro := rowAfter(body, "Дніпропетровська область")
	requireContains(t, dnipro, "miyinvertor")
	requireContains(t, dnipro, "здоровий")
	requireAbsent(t, dnipro, "несумісний")
	active := rowAfter(body, ">official</td><td><span class=\"state active\">активне</span></td><td>Миколаївська область</td>")
	requireContains(t, active, "активне")
	requireContains(t, active, "здоровий")
	staleHistory := rowAfter(body, ">miyinvertor</td><td><span class=\"state history\">історія</span></td><td>Миколаївська область</td>")
	requireContains(t, staleHistory, "історія")
	requireContains(t, staleHistory, "застарілий")
	incompatibleHistory := rowAfter(body, ">ranok</td><td><span class=\"state history\">історія</span></td><td>Миколаївська область</td>")
	requireContains(t, incompatibleHistory, "історія")
	requireContains(t, incompatibleHistory, "несумісний")
	otherRegionHistory := rowAfter(body, ">ranok</td><td><span class=\"state history\">історія</span></td><td>Дніпропетровська область</td>")
	requireContains(t, otherRegionHistory, "історія")
	requireContains(t, otherRegionHistory, "несумісний")
}

func TestSourcesPageMarksUnknownSelectionWithoutOtherSourceHealth(t *testing.T) {
	env := newTestEnv(t)
	env.health.snapshot.ActiveByRegion = map[model.RegionID]model.SourceID{"dnipro": "miyinvertor"}
	env.health.snapshot.Sources = []model.SourceHealth{
		{Source: "miyinvertor", Region: "dnipro", Operator: "dnem", LastSuccessAt: testNow.Add(-time.Minute),
			Declared: true, Enabled: true},
		{Source: "ranok", Region: "mykolaiv", Operator: "mykolaivoblenergo", LastSuccessAt: testNow.Add(-time.Minute),
			Declared: true, Enabled: true},
	}
	recorder := env.get(t, "/admin/sources")
	requireStatus(t, recorder, http.StatusOK)
	body := recorder.Body.String()
	mykolaiv := rowAfter(body, "Миколаївська область")
	requireContains(t, mykolaiv, "не визначено")
	requireAbsent(t, mykolaiv, "здоровий")
	unknown := rowAfter(body, ">ranok</td><td><span class=\"state selection_unknown\">невідомо</span></td><td>Миколаївська область</td>")
	requireContains(t, unknown, "невідомо")
	requireAbsent(t, unknown, "активне")
	requireAbsent(t, unknown, "історія")
	requireContains(t, unknown, "здоровий")
	dnipro := rowAfter(body, "Дніпропетровська область")
	requireContains(t, dnipro, "miyinvertor")
	requireContains(t, dnipro, "здоровий")

	// With no activation rows at all, every enabled region is unknown and no
	// source row may borrow another source's health.
	env.health.snapshot.ActiveByRegion = nil
	recorder = env.get(t, "/admin/sources")
	requireStatus(t, recorder, http.StatusOK)
	body = recorder.Body.String()
	for _, name := range []string{"Миколаївська область", "Дніпропетровська область"} {
		row := rowAfter(body, name)
		requireContains(t, row, "не визначено")
		requireAbsent(t, row, "здоровий")
	}
	requireContains(t, body, "state selection_unknown")
	requireContains(t, body, ">невідомо<")
}

func TestSourcesPageInternalFailureIsGenericAndSecretFree(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	env := newTestEnvWithLogger(t, logger)
	const (
		sentinel   = "raw-driver-sentinel-value"
		credential = "fake-api-token-value"
		connString = "postgres://user:password@db.internal/energy"
	)
	env.health.err = fmt.Errorf("%s credential=%s dsn=%s", sentinel, credential, connString)
	recorder := env.get(t, "/admin/sources")
	requireStatus(t, recorder, http.StatusInternalServerError)
	body := recorder.Body.String()
	requireContains(t, body, "Внутрішня помилка. Дію не виконано.")
	for _, forbidden := range []string{sentinel, credential, connString} {
		requireAbsent(t, body, forbidden)
	}
	logged := logs.String()
	if !strings.Contains(logged, "admin.internal_error") {
		t.Fatalf("internal failure diagnostic missing from logs: %q", logged)
	}
	for _, forbidden := range []string{sentinel, credential, connString} {
		if strings.Contains(logged, forbidden) {
			t.Fatalf("diagnostic leaked %q: %q", forbidden, logged)
		}
	}
	if got := strings.Count(logged, "admin.internal_error"); got != 1 {
		t.Fatalf("admin.internal_error occurrences = %d, want exactly 1: %q", got, logged)
	}
}

// TestAdminInternalFaultsLogOneBoundedRecord drives each console route that
// owns an internal fault and asserts one admin.internal_error record with the
// fixed route action/stage, while the page stays generic and no sentinel value
// reaches either the response or the log.
func TestAdminInternalFaultsLogOneBoundedRecord(t *testing.T) {
	const (
		sentinel   = "raw-driver-sentinel-value"
		credential = "fake-api-token-value"
	)
	cases := []struct {
		name   string
		path   string
		form   url.Values
		post   bool
		inject func(*testEnv, error)
		action string
		stage  string
	}{
		{
			name: "audit", path: "/admin/audit", post: false,
			inject: func(env *testEnv, err error) { env.audit.err = err },
			action: "audit.query", stage: "query",
		},
		{
			name: "support access", path: "/admin/support/1", post: false,
			inject: func(env *testEnv, err error) { env.support.auditErr = err },
			action: "support.view", stage: "query",
		},
		{
			name: "deletion", path: "/admin/deletions/7/complete", post: true,
			form:   url.Values{"confirm": {"yes"}},
			inject: func(env *testEnv, err error) { env.deletions.err = err },
			action: "deletions.complete", stage: "delete",
		},
		{
			name: "refresh", path: "/admin/refresh", post: true,
			form:   url.Values{"scope": {"all"}},
			inject: func(env *testEnv, err error) { env.refresh.err = err },
			action: "refresh.immediate", stage: "audit",
		},
		{
			name: "retention save", path: "/admin/retention", post: true,
			form: url.Values{"delivery_days": {"30"}, "aggregate_days": {"730"}, "min_group": {"5"}},
			inject: func(env *testEnv, err error) {
				env.retention.err = err
			},
			action: "retention.save", stage: "persist",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			env := newTestEnvWithLogger(t, slog.New(slog.NewJSONHandler(&logs, nil)))
			tc.inject(env, fmt.Errorf("%s credential=%s", sentinel, credential))

			var recorder *httptest.ResponseRecorder
			if tc.post {
				recorder = env.post(t, tc.path, tc.form, true)
			} else {
				recorder = env.get(t, tc.path)
			}
			requireStatus(t, recorder, http.StatusInternalServerError)
			body := recorder.Body.String()
			requireContains(t, body, "Внутрішня помилка. Дію не виконано.")
			requireAbsent(t, body, sentinel)
			requireAbsent(t, body, credential)

			raw := logs.String()
			lines := strings.Split(strings.TrimSpace(raw), "\n")
			if len(lines) != 1 {
				t.Fatalf("log records = %d, want exactly 1: %q", len(lines), raw)
			}
			for _, want := range []string{
				"admin.internal_error",
				`"error_class":"internal"`,
				`"action":"` + tc.action + `"`,
				`"stage":"` + tc.stage + `"`,
			} {
				if !strings.Contains(raw, want) {
					t.Fatalf("record missing %s: %q", want, raw)
				}
			}
			requireAbsent(t, raw, sentinel)
			requireAbsent(t, raw, credential)
		})
	}
}

// TestOrdinaryAdminOutcomesLogNothing pins the quiet paths: anonymous,
// expired-or-revoked, CSRF-invalid, not-found, and conflict outcomes are not
// operational errors.
func TestOrdinaryAdminOutcomesLogNothing(t *testing.T) {
	var logs bytes.Buffer
	env := newTestEnvWithLogger(t, slog.New(slog.NewJSONHandler(&logs, nil)))

	anonymous := serve(env, newRequest(t, http.MethodGet, "/admin/announcements", nil))
	requireStatus(t, anonymous, http.StatusSeeOther)

	unknown := newRequest(t, http.MethodGet, "/admin/", nil)
	unknown.AddCookie(&http.Cookie{Name: "admin_session", Value: "expired-or-revoked"})
	requireStatus(t, serve(env, unknown), http.StatusSeeOther)

	csrfInvalid := env.post(t, "/admin/retention", url.Values{
		"delivery_days": {"30"}, "aggregate_days": {"730"}, "min_group": {"5"},
	}, false)
	requireStatus(t, csrfInvalid, http.StatusForbidden)

	notFound := env.get(t, "/admin/support/999")
	requireStatus(t, notFound, http.StatusNotFound)
	requireContains(t, notFound.Body.String(), "Запис не знайдено.")

	env.announcements.items[0].State = "sent"
	conflict := env.get(t, "/admin/announcements/a1/edit")
	requireStatus(t, conflict, http.StatusConflict)
	requireContains(t, conflict.Body.String(), "Дію відхилено через конфлікт стану.")

	if logs.Len() != 0 {
		t.Fatalf("ordinary outcomes emitted operational records: %q", logs.String())
	}
}
