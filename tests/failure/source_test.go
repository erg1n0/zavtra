package failure

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/store"
	"energy-mk/internal/telegram"
)

func (f *fixture) nowText(t *testing.T) string {
	t.Helper()
	update := telegram.Update{
		UpdateID: 1,
		Message: &telegram.Message{
			MessageID: 10,
			From:      &telegram.User{ID: 4242, FirstName: "Тест"},
			Chat:      telegram.Chat{ID: 777000, Type: "private"},
			Text:      "/now",
		},
	}
	if err := f.pipe.HandleUpdate(context.Background(), update); err != nil {
		t.Fatalf("handle /now: %v", err)
	}
	sends := f.fake.sent()
	if len(sends) != 1 {
		t.Fatalf("sendMessage calls = %d, want 1", len(sends))
	}
	return sends[0].Text
}

// assertDegradedNoAllClear checks that a source failure is reported as a
// failing, stale region and that /now never claims that no outages are planned.
func assertDegradedNoAllClear(t *testing.T, f *fixture, wantClass string, wantIncompatible int) {
	t.Helper()
	var (
		failures, stale, incompatible, enabled int
		errorClass                             string
		lastSuccess                            *string
	)
	err := f.db.QueryRowContext(context.Background(), `
SELECT consecutive_failures, error_class, stale, incompatible, enabled, last_success_at
FROM source_health WHERE source_id = 'miyinvertor' AND region_id = 'mykolaiv'`).
		Scan(&failures, &errorClass, &stale, &incompatible, &enabled, &lastSuccess)
	if err != nil {
		t.Fatalf("read source health: %v", err)
	}
	if failures != 1 {
		t.Errorf("consecutive_failures = %d, want 1", failures)
	}
	if errorClass != wantClass {
		t.Errorf("error_class = %q, want %q", errorClass, wantClass)
	}
	if stale != 1 {
		t.Error("source_health stale = 0, want 1 (degraded state must be visible)")
	}
	if incompatible != wantIncompatible {
		t.Errorf("source_health incompatible = %d, want %d", incompatible, wantIncompatible)
	}
	if enabled != 1 {
		t.Error("source_health enabled = 0; a failure must not disable a declared region")
	}
	if lastSuccess != nil {
		t.Errorf("last_success_at = %q, want NULL for a first-round failure", *lastSuccess)
	}
	if got := f.count(`SELECT COUNT(*) FROM snapshots WHERE region_id = 'mykolaiv'`); got != 0 {
		t.Errorf("mykolaiv snapshots = %d, want 0; a failed round must not invent a schedule", got)
	}
	text := f.nowText(t)
	if strings.Contains(text, "відключень не заплановано") || strings.Contains(text, "відключення не заплановано") {
		t.Fatalf("/now claimed an all-clear during a failure: %q", text)
	}
	if !strings.Contains(text, "не опубліковано") && !strings.Contains(text, "невідомий") {
		t.Fatalf("/now did not surface an unpublished/unknown state: %q", text)
	}
}

func TestSourceTimeoutDegradesTruthfully(t *testing.T) {
	f := newFixture(t)
	f.fake.setPage("mykolaiv", func() (*http.Response, error) {
		return nil, fmt.Errorf("dial: %w", context.DeadlineExceeded)
	})

	if err := f.pipe.PollRound(context.Background()); err == nil {
		t.Fatal("poll round succeeded, want a source timeout error")
	}
	if got := f.fake.pageRequests("mykolaiv"); got < 2 {
		t.Errorf("miyinvertor page requests = %d, want a bounded retry of the timeout", got)
	}
	// The miyinvertor client wraps the transport failure with ErrSourceUnavailable,
	// but the deadline classification outranks the sentinel in apperr.Class.
	assertDegradedNoAllClear(t, f, "deadline_exceeded", 0)
}

func TestSourceHTTP500DegradesTruthfully(t *testing.T) {
	f := newFixture(t)
	f.fake.setPage("mykolaiv", func() (*http.Response, error) {
		return response(nil, http.StatusInternalServerError, "text/html", []byte("boom")), nil
	})

	if err := f.pipe.PollRound(context.Background()); err == nil {
		t.Fatal("poll round succeeded, want an HTTP 500 error")
	}
	assertDegradedNoAllClear(t, f, "source_unavailable", 0)
}

func TestSourceEmptyBodyIsIncompatibleAndNotRetried(t *testing.T) {
	f := newFixture(t)
	f.fake.setPage("mykolaiv", bodyHandler(nil))

	err := f.pipe.PollRound(context.Background())
	if err == nil {
		t.Fatal("poll round succeeded, want an incompatible payload error")
	}
	if !errors.Is(err, apperr.ErrPayloadIncompatible) {
		t.Fatalf("error = %v, want ErrPayloadIncompatible", err)
	}
	if got := f.fake.pageRequests("mykolaiv"); got != 1 {
		t.Errorf("miyinvertor page requests = %d, want 1; an incompatible payload is not retried", got)
	}
	assertDegradedNoAllClear(t, f, "payload_incompatible", 1)
}

func TestSourceChangedPayloadKeepsLastKnownGoodAndFlagsIncompatible(t *testing.T) {
	f := newFixture(t)
	if err := f.pipe.PollRound(context.Background()); err != nil {
		t.Fatalf("initial poll round: %v", err)
	}
	snapshotsBefore := f.count(`SELECT COUNT(*) FROM snapshots WHERE region_id = 'mykolaiv'`)
	if snapshotsBefore == 0 {
		t.Fatal("initial poll stored no snapshots")
	}
	intervalsBefore := f.count(`SELECT COUNT(*) FROM intervals`)

	page := readFixture(t, "mykolaiv.html")
	changed := strings.Replace(string(page),
		"Миколаївська область", "Невідома область", 1)
	if changed == string(page) {
		t.Fatal("fixture does not contain the page title the changed-payload case replaces")
	}
	f.fake.setPage("mykolaiv", bodyHandler([]byte(changed)))

	if err := f.pipe.PollRound(context.Background()); err == nil {
		t.Fatal("poll round succeeded, want a changed-payload rejection")
	}
	var failures, stale, incompatible int
	var errorClass string
	if err := f.db.QueryRowContext(context.Background(), `
SELECT consecutive_failures, error_class, stale, incompatible FROM source_health
WHERE source_id = 'miyinvertor' AND region_id = 'mykolaiv'`).
		Scan(&failures, &errorClass, &stale, &incompatible); err != nil {
		t.Fatalf("read source health: %v", err)
	}
	// The previous good data is still inside the freshness window, so the
	// payload incompatibility must be visible through the health record.
	if failures != 1 || errorClass != "payload_incompatible" || incompatible != 1 {
		t.Fatalf("health failures=%d class=%q stale=%d incompatible=%d, want 1/payload_incompatible/1",
			failures, errorClass, stale, incompatible)
	}
	if got := f.count(`SELECT COUNT(*) FROM snapshots WHERE region_id = 'mykolaiv'`); got != snapshotsBefore {
		t.Errorf("snapshots = %d, want the last known good %d retained", got, snapshotsBefore)
	}
	if got := f.count(`SELECT COUNT(*) FROM intervals`); got != intervalsBefore {
		t.Errorf("intervals = %d, want the last known good %d retained", got, intervalsBefore)
	}
	// The retained snapshot stays fresh and published, but this first-day
	// fixture has no trustworthy previous Kyiv-day snapshot. Under the /now
	// contract that is an explicit unavailable state, never an all-clear.
	var state string
	var retainedStale int
	if err := f.db.QueryRowContext(context.Background(), `
SELECT publication_state, stale FROM snapshots
WHERE region_id = 'mykolaiv' AND queue_key = '1.1' AND date_label = '2026-11-23'
ORDER BY fetched_at DESC LIMIT 1`).Scan(&state, &retainedStale); err != nil {
		t.Fatalf("read retained mykolaiv snapshot: %v", err)
	}
	if state != "scheduled" || retainedStale != 0 {
		t.Fatalf("retained snapshot state=%q stale=%d, want a fresh scheduled last known good", state, retainedStale)
	}
	text := f.nowText(t)
	if !strings.Contains(text, "Черга <b>1.1</b>") || !strings.Contains(text, "невідомий") {
		t.Fatalf("/now = %q, want the explicit unavailable state for the retained schedule", text)
	}
	if strings.Contains(text, "🟢") || strings.Contains(text, "не заплановано") {
		t.Fatalf("/now claimed an all-clear without previous-day coverage: %q", text)
	}
}

func TestDatabaseBusyLeavesNoPartialStateAndRecovers(t *testing.T) {
	f := newFixture(t)

	locker, err := store.Open(context.Background(), f.cfg.DBPath)
	if err != nil {
		t.Fatalf("open locking handle: %v", err)
	}
	defer func() { _ = locker.Close() }()
	ctx := context.Background()
	if _, err := locker.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		t.Fatalf("acquire write lock: %v", err)
	}
	locked := true
	release := func() {
		if locked {
			_, _ = locker.ExecContext(ctx, "ROLLBACK")
			locked = false
		}
	}
	defer release()

	pollCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	err = f.pipe.PollRound(pollCtx)
	cancel()
	release()
	if err == nil {
		t.Fatal("poll round succeeded while the database write lock was held")
	}
	if got := f.count(`SELECT COUNT(*) FROM snapshots WHERE region_id = 'mykolaiv'`); got != 0 {
		t.Errorf("mykolaiv snapshots = %d after a busy database, want 0", got)
	}
	if got := f.count(`SELECT COUNT(*) FROM source_health`); got != 0 {
		t.Errorf("source_health rows = %d after a busy database, want 0 (no invented health)", got)
	}
	if got := f.nowText(t); strings.Contains(got, "не заплановано") {
		t.Fatalf("/now claimed an all-clear while no data was stored: %q", got)
	}

	if err := f.pipe.PollRound(context.Background()); err != nil {
		t.Fatalf("poll round after lock release: %v", err)
	}
	if got := f.count(`SELECT COUNT(*) FROM snapshots WHERE region_id = 'mykolaiv'`); got == 0 {
		t.Fatal("poll round did not recover after the lock was released")
	}
}
