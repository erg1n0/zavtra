package e2e_test

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"energy-mk/internal/apperr"
	"energy-mk/internal/identity"
	"energy-mk/internal/profile"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/testutil"
)

// Task 6.1: one offline end-to-end matrix through the real pipeline (fixture →
// poller → snapshots/journal → resolver → evaluator/delivery) covering both
// enabled regions and all three operator scopes, an unpublished day, a possible
// window, a suspended ДнЕМ page with a valid ЦЕК page, a mapping gap, an absent
// day, and fail-closed handling of no-outage-like input. Every scenario also
// proves no Ranok request, no cross-source row/message, and no all-clear.
const (
	dnemUser     identity.UserID  = 8102
	dnemChat     identity.ChatID  = 778002
	tsekUser     identity.UserID  = 8103
	tsekChat     identity.ChatID  = 778003
	mykUser      identity.UserID  = 8101
	mykChat      identity.ChatID  = 778001
	dnemOp       model.OperatorID = "dnem"
	tsekOp       model.OperatorID = "tsek"
	mykOp        model.OperatorID = "mykolaivoblenergo"
	providerGap                   = "ДнЕМ (ДТЕК)/9.9"
	allClearText                  = "відключень не заплановано"
)

// providerPublishedDay is a definite 09:00–10:00 window plus one possible
// window, so prewarning delivery and possible-window mapping are observable.
func providerPublishedDay() *miyDay {
	return &miyDay{
		Definite: []miyWindow{{Start: 540, End: 600}},
		Possible: []miyWindow{{Start: 630, End: 660}},
	}
}

func providerQueue(days miyQueueDays) map[string]miyQueueDays {
	return map[string]miyQueueDays{queueOneOne: days}
}

func addProviderProfile(t *testing.T, f *fixture, user identity.UserID, chat identity.ChatID, region model.RegionID, operator model.OperatorID) {
	t.Helper()
	ctx := context.Background()
	if _, err := f.prof.Start(ctx, profile.Contact{
		UserID: user, ChatID: chat, Username: string(region) + "-matrix", DisplayName: "Тест", LanguageCode: "uk",
	}); err != nil {
		t.Fatalf("start profile %d: %v", user, err)
	}
	if _, err := f.prof.SelectRegion(ctx, user, region); err != nil {
		t.Fatalf("select region %s for %d: %v", region, user, err)
	}
	if operator != "" {
		if _, err := f.prof.SelectOperator(ctx, user, operator); err != nil {
			t.Fatalf("select operator %s for %d: %v", operator, user, err)
		}
	}
	if _, err := f.prof.SelectQueue(ctx, user, queueOneOne); err != nil {
		t.Fatalf("select queue for %d: %v", user, err)
	}
}

// providerSnapshot returns the stored state and unavailable reason of one
// scope/day. The primary key replaces a scope's row on every fetch, so the
// single row is the latest revision.
func providerSnapshot(t *testing.T, f *fixture, region model.RegionID, operator model.OperatorID, label string) (string, string) {
	t.Helper()
	var state, reason string
	err := f.db.QueryRow(`
SELECT publication_state, unavailable_reason FROM snapshots
WHERE source_id='miyinvertor' AND region_id=? AND operator_id=? AND queue_key=? AND date_label=?`,
		string(region), string(operator), queueOneOne, label).Scan(&state, &reason)
	if err != nil {
		t.Fatalf("snapshot %s/%s %s: %v", region, operator, label, err)
	}
	return state, reason
}

type providerHealthRow struct {
	failures          int
	incompatibleCount int
	errorClass        string
	mappingGaps       string
	reason            string
}

func providerHealth(t *testing.T, f *fixture, region model.RegionID, operator model.OperatorID) providerHealthRow {
	t.Helper()
	var row providerHealthRow
	err := f.db.QueryRow(`
SELECT consecutive_failures, incompatible_count, error_class, mapping_gaps, unavailable_reason FROM source_health
WHERE source_id='miyinvertor' AND region_id=? AND operator_id=?`,
		string(region), string(operator)).Scan(&row.failures, &row.incompatibleCount, &row.errorClass, &row.mappingGaps, &row.reason)
	if err != nil {
		t.Fatalf("health %s/%s: %v", region, operator, err)
	}
	return row
}

func providerSends(sends []testutil.Send, chat identity.ChatID) []testutil.Send {
	var filtered []testutil.Send
	for _, send := range sends {
		if send.ChatID == int64(chat) {
			filtered = append(filtered, send)
		}
	}
	return filtered
}

// assertProviderNoRanok proves no retired-source request was made and no
// previous-source data reached snapshots, health, or intents.
func assertProviderNoRanok(t *testing.T, f *fixture) {
	t.Helper()
	if got := f.fake.RanokRequests(); got != 0 {
		t.Fatalf("Ranok requests = %d, want 0", got)
	}
	if misses := f.fake.MissingPages(); len(misses) != 0 {
		t.Fatalf("missing miyinvertor fixtures = %v", misses)
	}
	for _, query := range []string{
		`SELECT COUNT(*) FROM snapshots WHERE source_id<>'miyinvertor'`,
		`SELECT COUNT(*) FROM source_health WHERE source_id<>'miyinvertor'`,
		`SELECT COUNT(*) FROM intents WHERE source_id<>'miyinvertor'`,
	} {
		if got := testutil.MustCount(t, f.db, query); got != 0 {
			t.Fatalf("%s = %d, want 0 (no cross-source rows)", query, got)
		}
	}
}

// assertProviderNoAllClear proves the deferred no-outage state and its rendered
// all-clear wording never appear in this change.
func assertProviderNoAllClear(t *testing.T, f *fixture, sends []testutil.Send) {
	t.Helper()
	if got := testutil.MustCount(t, f.db, `SELECT COUNT(*) FROM snapshots WHERE publication_state='no_scheduled_outages'`); got != 0 {
		t.Fatalf("no_scheduled_outages snapshots = %d, want 0", got)
	}
	if got := testutil.MustCount(t, f.db, `SELECT COUNT(*) FROM intents WHERE payload LIKE '%no_scheduled_outages%'`); got != 0 {
		t.Fatalf("no-outage intents = %d, want 0", got)
	}
	for _, send := range sends {
		if strings.Contains(send.Text, allClearText) {
			t.Fatalf("all-clear message delivered: %q", send.Text)
		}
	}
}

// providerPageWithGap adds one queue identifier outside the verified mapping.
// The payload stays valid, so the gap must be recorded without displacing the
// required queues.
func providerPageWithGap(t *testing.T, base []byte) []byte {
	t.Helper()
	fragment := `<li class="qc" id="q-9-9" data-q="9.9">` +
		`<div class="day"><div class="day-h"><b>Сьогодні</b><span></span></div><p class="times">Без світла: 12:00–13:00</p></div>` +
		`<div class="day"><div class="day-h"><b>Завтра</b><span></span></div><p class="wait">Графік ще не опублікований</p></div>` +
		`</li></ul>`
	injected := bytes.Replace(base, []byte("</ul>"), []byte(fragment), 1)
	if bytes.Equal(injected, base) {
		t.Fatal("queue list end was not found in the fixture page")
	}
	return injected
}

// providerPageWithStatement injects one page-level statement before </body>.
func providerPageWithStatement(t *testing.T, base []byte, statement string) []byte {
	t.Helper()
	injected := bytes.Replace(base, []byte("</body>"), []byte("<p>"+statement+"</p></body>"), 1)
	if bytes.Equal(injected, base) {
		t.Fatal("body end was not found in the fixture page")
	}
	return injected
}

// TestProviderMatrixBothRegionsAndOperators covers the published matrix: every
// region/operator scope is ingested independently, the unpublished ДнЕМ day is
// not an all-clear and produces no delivery, while the published mykolaiv and
// ЦЕК scopes map the possible window and alert only their own chats.
func TestProviderMatrixBothRegionsAndOperators(t *testing.T) {
	f := newFixture(t)
	addProviderProfile(t, f, mykUser, mykChat, "mykolaiv", "")
	addProviderProfile(t, f, dnemUser, dnemChat, "dnipro", dnemOp)
	addProviderProfile(t, f, tsekUser, tsekChat, "dnipro", tsekOp)

	published := miyQueueDays{Today: providerPublishedDay(), Tomorrow: &miyDay{Unpublished: true}}
	f.fake.SetPage("mykolaiv", miyPage(t, "mykolaiv", providerQueue(published)))
	f.fake.SetPage("dnipro", miyPage(t, "dnipro", providerQueue(miyQueueDays{
		Today: &miyDay{Unpublished: true}, Tomorrow: &miyDay{Unpublished: true},
	})))
	f.fake.SetPage("dnipro-cek", miyPage(t, "dnipro-cek", providerQueue(published)))

	f.round(t, kyiv(t, 8, 0))
	today := "2026-11-17"
	if state, _ := providerSnapshot(t, f, "mykolaiv", mykOp, today); state != "scheduled" {
		t.Fatalf("mykolaiv today state = %q, want scheduled", state)
	}
	if state, _ := providerSnapshot(t, f, "mykolaiv", mykOp, "2026-11-18"); state != "unpublished" {
		t.Fatalf("mykolaiv tomorrow state = %q, want unpublished", state)
	}
	if state, _ := providerSnapshot(t, f, "dnipro", dnemOp, today); state != "unpublished" {
		t.Fatalf("dnem today state = %q, want unpublished", state)
	}
	if state, _ := providerSnapshot(t, f, "dnipro", tsekOp, today); state != "scheduled" {
		t.Fatalf("tsek today state = %q, want scheduled", state)
	}
	if got := testutil.MustCount(t, f.db, `SELECT COUNT(*) FROM intervals i JOIN snapshots s ON s.id=i.snapshot_id
WHERE s.source_id='miyinvertor' AND s.operator_id='tsek' AND s.date_label=? AND i.certainty='possible'`, today); got != 1 {
		t.Fatalf("tsek possible intervals = %d, want 1", got)
	}
	if got := testutil.MustCount(t, f.db, `SELECT COUNT(*) FROM intervals i JOIN snapshots s ON s.id=i.snapshot_id
WHERE s.source_id='miyinvertor' AND s.operator_id='tsek' AND s.date_label=? AND i.certainty='definite'`, today); got != 1 {
		t.Fatalf("tsek definite intervals = %d, want 1", got)
	}
	for _, scope := range []struct {
		operator model.OperatorID
	}{{mykOp}, {dnemOp}, {tsekOp}} {
		region := model.RegionID("mykolaiv")
		if scope.operator != mykOp {
			region = "dnipro"
		}
		if health := providerHealth(t, f, region, scope.operator); health.failures != 0 || health.errorClass != "" {
			t.Fatalf("%s/%s health = %+v, want success", region, scope.operator, health)
		}
	}
	assertProviderNoRanok(t, f)

	f.round(t, kyiv(t, 8, 45))
	sends := f.deliver(t)
	if got := providerSends(sends, mykChat); len(got) == 0 || !strings.Contains(got[0].Text, "Наближається") {
		t.Fatalf("mykolaiv sends = %+v, want prewarning", got)
	}
	if got := providerSends(sends, tsekChat); len(got) == 0 || !strings.Contains(got[0].Text, "Наближається") {
		t.Fatalf("tsek sends = %+v, want prewarning", got)
	}
	if got := providerSends(sends, dnemChat); len(got) != 0 {
		t.Fatalf("dnem unpublished day sent %+v, want no delivery", got)
	}
	assertProviderNoRanok(t, f)
	assertProviderNoAllClear(t, f, sends)
}

// TestProviderMatrixSuspendedDniproKeepsCekValid covers operator isolation:
// a suspended ДнЕМ page cancels its own due work without a send while the
// independently fetched ЦЕК page stays usable and delivers its own prewarning.
func TestProviderMatrixSuspendedDniproKeepsCekValid(t *testing.T) {
	f := newFixture(t)
	addProviderProfile(t, f, dnemUser, dnemChat, "dnipro", dnemOp)
	addProviderProfile(t, f, tsekUser, tsekChat, "dnipro", tsekOp)

	published := miyQueueDays{Today: providerPublishedDay(), Tomorrow: &miyDay{Unpublished: true}}
	f.fake.SetPage("dnipro", miyPage(t, "dnipro", providerQueue(published)))
	f.fake.SetPage("dnipro-cek", miyPage(t, "dnipro-cek", providerQueue(published)))

	f.round(t, kyiv(t, 8, 0))
	f.round(t, kyiv(t, 8, 45))
	if got := testutil.MustCount(t, f.db, `SELECT COUNT(*) FROM intents WHERE user_id=? AND kind='prewarning' AND state='pending'`, int64(dnemUser)); got != 1 {
		t.Fatalf("dnem pending prewarnings before suspension = %d, want 1", got)
	}

	// Only the ДнЕМ page states the hourly schedule is not in effect. Its
	// listed windows must not become planned intervals.
	suspended := providerPageWithStatement(t, miyPage(t, "dnipro", nil), "Графік погодинних відключень зараз не діє")
	f.fake.SetPage("dnipro", suspended)
	f.now.Set(kyiv(t, 8, 45))
	if err := f.pipe.PollRound(context.Background()); err != nil {
		t.Fatalf("suspended poll round: %v", err)
	}
	if err := f.pipe.Evaluate(context.Background()); err != nil {
		t.Fatalf("suspended evaluate: %v", err)
	}

	state, reason := providerSnapshot(t, f, "dnipro", dnemOp, "2026-11-17")
	if state != "unknown" || reason != "suspended" {
		t.Fatalf("dnem suspended snapshot = %q/%q, want unknown/suspended", state, reason)
	}
	if got := testutil.MustCount(t, f.db, `SELECT COUNT(*) FROM snapshots WHERE operator_id='dnem' AND (publication_state<>'unknown' OR unavailable_reason<>'suspended')`); got != 0 {
		t.Fatalf("non-suspended dnem snapshots = %d, want 0", got)
	}
	dnemHealth := providerHealth(t, f, "dnipro", dnemOp)
	if dnemHealth.reason != "suspended" || dnemHealth.failures != 0 {
		t.Fatalf("dnem health = %+v, want suspended success", dnemHealth)
	}
	tsekHealth := providerHealth(t, f, "dnipro", tsekOp)
	if tsekHealth.reason != "" || tsekHealth.failures != 0 || tsekHealth.errorClass != "" {
		t.Fatalf("tsek health = %+v, want unaffected success", tsekHealth)
	}
	if state, reason := providerSnapshot(t, f, "dnipro", tsekOp, "2026-11-17"); state != "scheduled" || reason != "" {
		t.Fatalf("tsek snapshot = %q/%q, want scheduled/", state, reason)
	}
	if got := testutil.MustCount(t, f.db, `SELECT COUNT(*) FROM intents WHERE user_id=? AND state IN ('pending','processing','sending','held')`, int64(dnemUser)); got != 0 {
		t.Fatalf("dnem dispatchable intents after suspension = %d, want 0", got)
	}

	sends := f.deliver(t)
	if got := providerSends(sends, dnemChat); len(got) != 0 {
		t.Fatalf("dnem suspended scope sent %+v, want no delivery", got)
	}
	if got := providerSends(sends, tsekChat); len(got) == 0 {
		t.Fatal("tsek valid operator delivered nothing while dnem was suspended")
	}
	assertProviderNoRanok(t, f)
	assertProviderNoAllClear(t, f, sends)
}

// TestProviderMatrixMappingGapDoesNotDisplaceScopes covers an unmapped queue
// identifier: it is recorded in the affected operator's health, resolves to
// unknown, and leaves both the operator's verified scopes and ЦЕК usable.
func TestProviderMatrixMappingGapDoesNotDisplaceScopes(t *testing.T) {
	f := newFixture(t)
	published := miyQueueDays{Today: providerPublishedDay(), Tomorrow: &miyDay{Unpublished: true}}
	f.fake.SetPage("dnipro", providerPageWithGap(t, miyPage(t, "dnipro", providerQueue(published))))
	f.fake.SetPage("dnipro-cek", miyPage(t, "dnipro-cek", providerQueue(published)))

	f.round(t, kyiv(t, 8, 0))

	health := providerHealth(t, f, "dnipro", dnemOp)
	if health.failures != 0 || health.errorClass != "" {
		t.Fatalf("dnem gap health = %+v, want a non-failing gap", health)
	}
	if !strings.Contains(health.mappingGaps, providerGap) {
		t.Fatalf("dnem mapping gaps = %q, want %q", health.mappingGaps, providerGap)
	}
	if state, _ := providerSnapshot(t, f, "dnipro", dnemOp, "2026-11-17"); state != "scheduled" {
		t.Fatalf("dnem verified queue state = %q, want scheduled despite the gap", state)
	}
	if got := testutil.MustCount(t, f.db, `SELECT COUNT(*) FROM snapshots WHERE queue_key='9.9'`); got != 0 {
		t.Fatalf("unmapped queue stored %d snapshots, want 0 (never guessed)", got)
	}
	tsekHealth := providerHealth(t, f, "dnipro", tsekOp)
	if strings.Contains(tsekHealth.mappingGaps, "9.9") || tsekHealth.failures != 0 {
		t.Fatalf("tsek health = %+v, want unaffected clean health", tsekHealth)
	}
	if state, _ := providerSnapshot(t, f, "dnipro", tsekOp, "2026-11-17"); state != "scheduled" {
		t.Fatalf("tsek state = %q, want scheduled", state)
	}
	assertProviderNoRanok(t, f)
	assertProviderNoAllClear(t, f, nil)
}

// TestProviderMatrixAbsentDayAndNoOutageLikeInputStaysClosed covers the absent
// day block and fail-closed no-outage handling: an absent day and an empty
// published block resolve to unknown, and unestablished no-outage wording
// rejects the operator payload instead of producing an all-clear.
func TestProviderMatrixAbsentDayAndNoOutageLikeInputStaysClosed(t *testing.T) {
	f := newFixture(t)
	emptyToday := miyQueueDays{Today: &miyDay{}, Tomorrow: &miyDay{Absent: true}}
	f.fake.SetPage("mykolaiv", miyPage(t, "mykolaiv", providerQueue(emptyToday)))
	f.fake.SetPage("dnipro", miyPage(t, "dnipro", providerQueue(miyQueueDays{
		Today: &miyDay{}, Tomorrow: &miyDay{Unpublished: true},
	})))
	f.fake.SetPage("dnipro-cek", miyPage(t, "dnipro-cek", providerQueue(miyQueueDays{
		Today: &miyDay{}, Tomorrow: &miyDay{Unpublished: true},
	})))

	f.round(t, kyiv(t, 8, 0))
	for _, label := range []string{"2026-11-17", "2026-11-18"} {
		if state, _ := providerSnapshot(t, f, "mykolaiv", mykOp, label); state != "unknown" {
			t.Fatalf("mykolaiv %s absent/empty state = %q, want unknown", label, state)
		}
	}
	if state, _ := providerSnapshot(t, f, "dnipro", dnemOp, "2026-11-17"); state != "unknown" {
		t.Fatalf("dnem empty block state = %q, want unknown", state)
	}
	assertProviderNoAllClear(t, f, nil)

	f.round(t, kyiv(t, 8, 45))
	sends := f.deliver(t)
	if len(sends) != 0 {
		t.Fatalf("unknown/unpublished scopes sent %+v, want no delivery", sends)
	}
	assertProviderNoAllClear(t, f, sends)

	// A no-outage-like marker without established published meaning rejects
	// the operator payload rather than producing an all-clear.
	valid := miyPage(t, "dnipro", providerQueue(miyQueueDays{
		Today: providerPublishedDay(), Tomorrow: &miyDay{Unpublished: true},
	}))
	f.fake.SetPage("dnipro", providerPageWithStatement(t, valid, "Графік на сьогодні не опубліковано"))
	f.now.Set(kyiv(t, 9, 0))
	err := f.pipe.PollRound(context.Background())
	if !errors.Is(err, apperr.ErrPayloadIncompatible) {
		t.Fatalf("no-outage-like poll error = %v, want payload incompatible", err)
	}
	rejected := providerHealth(t, f, "dnipro", dnemOp)
	if rejected.errorClass != apperr.Class(apperr.ErrPayloadIncompatible) || rejected.incompatibleCount == 0 {
		t.Fatalf("dnem rejected health = %+v, want a recorded incompatible failure", rejected)
	}
	if got := testutil.MustCount(t, f.db, `SELECT COUNT(*) FROM snapshots WHERE operator_id='dnem' AND publication_state='scheduled'`); got != 0 {
		t.Fatalf("rejected dnem page produced %d scheduled snapshots, want 0", got)
	}
	if state, _ := providerSnapshot(t, f, "dnipro", tsekOp, "2026-11-17"); state != "unknown" {
		t.Fatalf("tsek state = %q, want its own previous unknown unchanged", state)
	}
	assertProviderNoRanok(t, f)
	assertProviderNoAllClear(t, f, sends)
}
