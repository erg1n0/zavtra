package app

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/apperr"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source/miyinvertor"
)

// TestPipelineConstructsOnlyMiyinvertorAndPollsActiveSource covers task 2.2:
// construction wires the one configured active source, seeds its catalogue,
// and a real round records results only for miyinvertor with no Ranok rows or
// requests.
func TestPipelineConstructsOnlyMiyinvertorAndPollsActiveSource(t *testing.T) {
	f := newPipelineFixture(t)
	if f.pipe.source != miyinvertor.SourceID {
		t.Fatalf("pipeline source = %q, want miyinvertor", f.pipe.source)
	}
	if f.pipe.poller == nil || f.pipe.poller.source != miyinvertor.SourceID {
		t.Fatalf("poller source = %+v, want the miyinvertor poller", f.pipe.poller)
	}
	if got := f.count(`SELECT COUNT(*) FROM queue_mappings WHERE source_id = 'miyinvertor' AND verified_at IS NOT NULL`); got != 36 {
		t.Fatalf("seeded miyinvertor mappings = %d, want 36", got)
	}

	if err := f.pipe.PollRound(context.Background()); err != nil {
		t.Fatalf("poll round: %v", err)
	}

	for _, scope := range []struct {
		region   string
		operator string
	}{
		{"mykolaiv", "mykolaivoblenergo"},
		{"dnipro", "dnem"},
		{"dnipro", "tsek"},
	} {
		if got := f.count(`SELECT COUNT(*) FROM snapshots WHERE source_id = 'miyinvertor' AND region_id = ? AND operator_id = ?`, scope.region, scope.operator); got == 0 {
			t.Errorf("miyinvertor snapshots for %s/%s = 0", scope.region, scope.operator)
		}
		if got := f.count(`SELECT COUNT(*) FROM source_health WHERE source_id = 'miyinvertor' AND region_id = ? AND operator_id = ? AND consecutive_failures = 0`, scope.region, scope.operator); got != 1 {
			t.Errorf("miyinvertor health for %s/%s = %d, want 1 success", scope.region, scope.operator, got)
		}
	}
	if got := f.count(`SELECT COUNT(*) FROM snapshots WHERE source_id <> 'miyinvertor'`); got != 0 {
		t.Fatalf("non-miyinvertor snapshots = %d, want 0", got)
	}
	if got := f.count(`SELECT COUNT(*) FROM source_health WHERE source_id <> 'miyinvertor'`); got != 0 {
		t.Fatalf("non-miyinvertor health rows = %d, want 0", got)
	}
}

// TestPipelineProvenanceOmitsPublicationTimeAcrossPageTimestampChange covers
// task 3.1: every stored snapshot carries miyinvertor provenance, the page
// timestamp is diagnostics only and never becomes PublishedAt, and a changed,
// absent, or unparseable page timestamp neither changes the revision nor
// makes it unusable.
func TestPipelineProvenanceOmitsPublicationTimeAcrossPageTimestampChange(t *testing.T) {
	cases := []struct {
		name      string
		transform func(string) string
	}{
		{
			name: "changed page timestamp",
			transform: func(page string) string {
				return strings.Replace(page, "Оновлено 23 листопада о 21:54", "Оновлено 23 листопада о 22:59", 1)
			},
		},
		{
			name: "missing page timestamp",
			transform: func(page string) string {
				return strings.Replace(page, "Оновлено 23 листопада о 21:54", "", 1)
			},
		},
		{
			name: "invalid page timestamp",
			transform: func(page string) string {
				return strings.Replace(page, "Оновлено 23 листопада о 21:54", "Оновлено 99 фейкобря о 99:99", 1)
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newPipelineFixture(t)
			ctx := context.Background()
			if err := f.pipe.PollRound(ctx); err != nil {
				t.Fatalf("initial poll round: %v", err)
			}

			before, err := f.pipe.loadSnapshots(ctx, "mykolaiv", "mykolaivoblenergo", "1.1")
			if err != nil {
				t.Fatalf("load initial snapshots: %v", err)
			}
			today := todaySnapshot(t, before, "2026-11-23")
			if err := today.Provenance.Validate(); err != nil {
				t.Fatalf("initial provenance invalid: %v", err)
			}
			if today.Provenance.Source != string(miyinvertor.SourceID) ||
				today.Provenance.PayloadVersion == "" ||
				today.Provenance.Digest == "" ||
				today.Provenance.FetchedAt.IsZero() ||
				today.Provenance.FirstObservedAt.IsZero() {
				t.Fatalf("initial provenance incomplete: %+v", today.Provenance)
			}
			if today.Provenance.HasPublishedAt || !today.Provenance.PublishedAt.IsZero() {
				t.Fatalf("page timestamp became a publication time: %+v", today.Provenance)
			}

			page := string(readFixture(t, "mykolaiv.html"))
			changed := tc.transform(page)
			if changed == page {
				t.Fatalf("fixture page timestamp was not found for case %q", tc.name)
			}
			f.fake.mu.Lock()
			f.fake.pages["mykolaiv"] = []byte(changed)
			f.fake.mu.Unlock()

			f.now.Advance(time.Minute)
			if err := f.pipe.PollRound(ctx); err != nil {
				t.Fatalf("refetch poll round: %v", err)
			}

			after, err := f.pipe.loadSnapshots(ctx, "mykolaiv", "mykolaivoblenergo", "1.1")
			if err != nil {
				t.Fatalf("load refetched snapshots: %v", err)
			}
			refetched := todaySnapshot(t, after, "2026-11-23")
			if refetched.Stale || refetched.State != model.StateScheduled {
				t.Fatalf("refetch with page timestamp change became unusable: %+v", refetched)
			}
			if err := refetched.Provenance.Validate(); err != nil {
				t.Fatalf("refetched provenance invalid: %v", err)
			}
			if refetched.Provenance.HasPublishedAt || !refetched.Provenance.PublishedAt.IsZero() {
				t.Fatalf("refetch substituted a publication time: %+v", refetched.Provenance)
			}
			if refetched.Provenance.Digest != today.Provenance.Digest {
				t.Fatalf("page timestamp changed the queue digest %q -> %q", today.Provenance.Digest, refetched.Provenance.Digest)
			}
			if !refetched.Provenance.FirstObservedAt.Equal(today.Provenance.FirstObservedAt) {
				t.Fatalf("unchanged refetch moved first observation %s -> %s", today.Provenance.FirstObservedAt, refetched.Provenance.FirstObservedAt)
			}
			if !refetched.Provenance.FetchedAt.After(today.Provenance.FetchedAt) {
				t.Fatalf("refetch fetch time did not advance: %s", refetched.Provenance.FetchedAt)
			}
		})
	}
}

// TestPipelineRefetchedUnchangedDigestExpiresAtFirstObservationAge covers task
// 3.2: a successful, recent refetch of unchanged content stays unavailable
// because the operator-scoped first observation exceeded the maximum upstream
// age.
func TestPipelineRefetchedUnchangedDigestExpiresAtFirstObservationAge(t *testing.T) {
	f := newPipelineFixture(t)
	ctx := context.Background()
	if err := f.pipe.PollRound(ctx); err != nil {
		t.Fatalf("initial poll round: %v", err)
	}
	initial, err := f.pipe.loadSnapshots(ctx, "mykolaiv", "mykolaivoblenergo", "1.1")
	if err != nil {
		t.Fatalf("load initial snapshots: %v", err)
	}
	today := todaySnapshot(t, initial, "2026-11-23")
	oldFirst := f.now.Now().Add(-25 * time.Hour)
	if _, err := f.db.ExecContext(ctx, `UPDATE snapshot_observations SET first_observed_at = ?
WHERE source_id = 'miyinvertor' AND region_id = 'mykolaiv' AND operator_id = 'mykolaivoblenergo'
 AND queue_key = '1.1' AND date_label = '2026-11-23' AND digest = ?`,
		formatTime(oldFirst), today.Provenance.Digest); err != nil {
		t.Fatalf("backdate observation: %v", err)
	}
	if _, err := f.db.ExecContext(ctx, `UPDATE snapshots SET first_observed_at = ?
WHERE source_id = 'miyinvertor' AND region_id = 'mykolaiv' AND operator_id = 'mykolaivoblenergo'
 AND queue_key = '1.1' AND date_label = '2026-11-23' AND canonical_digest = ?`,
		formatTime(oldFirst), today.Provenance.Digest); err != nil {
		t.Fatalf("backdate snapshot observation: %v", err)
	}

	f.now.Advance(time.Minute)
	if err := f.pipe.PollRound(ctx); err != nil {
		t.Fatalf("unchanged refetch poll round: %v", err)
	}
	refetched, err := f.pipe.loadSnapshots(ctx, "mykolaiv", "mykolaivoblenergo", "1.1")
	if err != nil {
		t.Fatalf("load refetched snapshots: %v", err)
	}
	latest := newestSnapshot(t, refetched, "1.1", "2026-11-23")
	if !latest.Stale {
		t.Fatalf("recent unchanged refetch is usable despite 25h first observation age: %+v", latest)
	}
	if !latest.Provenance.FirstObservedAt.Equal(oldFirst) {
		t.Fatalf("unchanged refetch refreshed first observation to %s, want %s", latest.Provenance.FirstObservedAt, oldFirst)
	}
	if latest.Provenance.HasPublishedAt {
		t.Fatalf("stale snapshot acquired a publication time: %+v", latest.Provenance)
	}
	if usable, err := (&scheduleValidity{pipeline: f.pipe}).ScheduleUsable(ctx, "profile-4242"); err != nil || usable {
		t.Fatalf("ScheduleUsable = %v, %v; want false, nil for expired first observation", usable, err)
	}
}

// TestPipelineSuspensionSuppressesDeliveryAndDoesNotReplayAfterRecovery covers
// task 5.6: a recognized suspension makes the affected queues unusable, cancels
// due work without a send, and a later usable publication neither replays
// intervals that ended while suspended nor derives a change from that period.
func TestPipelineSuspensionSuppressesDeliveryAndDoesNotReplayAfterRecovery(t *testing.T) {
	f := newPipelineFixture(t)
	ctx := context.Background()
	if err := f.pipe.PollRound(ctx); err != nil {
		t.Fatalf("initial poll round: %v", err)
	}
	if err := f.pipe.Evaluate(ctx); err != nil {
		t.Fatalf("initial evaluate: %v", err)
	}
	if got := f.count(`SELECT COUNT(*) FROM intents WHERE state = 'pending'`); got == 0 {
		t.Fatal("initial evaluation created no pending intents to suppress")
	}

	// The source now states the hourly schedule is not in effect. The whole
	// mykolaiv operator scope resolves to unknown with no intervals.
	f.fake.mu.Lock()
	f.fake.pages["mykolaiv"] = readFixture(t, "suspended.html")
	f.fake.mu.Unlock()
	f.now.Advance(time.Minute)
	if err := f.pipe.PollRound(ctx); err != nil {
		t.Fatalf("suspended poll round: %v", err)
	}
	suspended, err := f.pipe.loadSnapshots(ctx, "mykolaiv", "mykolaivoblenergo", "1.1")
	if err != nil {
		t.Fatalf("load suspended snapshots: %v", err)
	}
	if len(suspended) == 0 {
		t.Fatal("suspension stored no snapshot coverage for the operator scope")
	}
	for _, snapshot := range suspended {
		if snapshot.State != model.StateUnknown || len(snapshot.Intervals) != 0 {
			t.Fatalf("suspended snapshot = %+v, want unknown with no intervals", snapshot)
		}
		if snapshot.UnavailableReason != "suspended" {
			t.Fatalf("suspended snapshot reason = %q, want suspended", snapshot.UnavailableReason)
		}
	}
	if usable, err := (&scheduleValidity{pipeline: f.pipe}).ScheduleUsable(ctx, "profile-4242"); err != nil || usable {
		t.Fatalf("ScheduleUsable = %v, %v during suspension; want false, nil", usable, err)
	}

	if err := f.pipe.Evaluate(ctx); err != nil {
		t.Fatalf("suspended evaluate: %v", err)
	}
	if got := f.count(`SELECT COUNT(*) FROM intents WHERE state = 'pending'`); got != 0 {
		t.Fatalf("pending intents after suspension = %d, want 0", got)
	}
	if got := f.count(`SELECT COUNT(*) FROM intents WHERE state = 'cancelled'`); got == 0 {
		t.Fatal("suspension did not cancel the due schedule intent")
	}
	if err := f.pipe.Deliver(ctx); err != nil {
		t.Fatalf("deliver during suspension: %v", err)
	}
	if sends := f.fake.sent(); len(sends) != 0 {
		t.Fatalf("suspended source sent %d messages: %+v", len(sends), sends)
	}

	// Recover late in the same Kyiv day, after the observed windows ended.
	// The first usable publication must re-baseline rather than replay them.
	f.fake.mu.Lock()
	f.fake.pages["mykolaiv"] = readFixture(t, "mykolaiv.html")
	f.fake.mu.Unlock()
	f.now.Advance(14 * time.Hour)
	if err := f.pipe.PollRound(ctx); err != nil {
		t.Fatalf("recovery poll round: %v", err)
	}
	recoveredAt := f.now.Now().UTC()
	refreshDayBoundaryClearEmergency(t, f.db, recoveredAt)
	if err := f.pipe.Evaluate(ctx); err != nil {
		t.Fatalf("recovery evaluate: %v", err)
	}
	rows, err := f.db.QueryContext(ctx, `SELECT kind, state, payload FROM intents WHERE kind IN ('prewarning','late_warning','start','change','cancellation','restoration')`)
	if err != nil {
		t.Fatalf("read recovered intents: %v", err)
	}
	defer rows.Close()
	checked := 0
	for rows.Next() {
		var kind, state, payload string
		if err := rows.Scan(&kind, &state, &payload); err != nil {
			t.Fatalf("scan recovered intent: %v", err)
		}
		if state != "pending" && state != "sent" && state != "processing" && state != "sending" {
			continue
		}
		checked++
		decoded, err := alertPayload(payload)
		if err != nil {
			t.Fatalf("decode recovered intent %s: %v", kind, err)
		}
		if decoded.Primary != nil && decoded.Primary.End.Before(recoveredAt) {
			t.Fatalf("recovery replayed a %s intent for an interval that ended at %s before recovery %s", kind, decoded.Primary.End, recoveredAt)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate recovered intents: %v", err)
	}
	if err := f.pipe.Deliver(ctx); err != nil {
		t.Fatalf("deliver after recovery: %v", err)
	}
	for _, send := range f.fake.sent() {
		if strings.Contains(send.text, "не діє") || strings.Contains(send.text, "Аварій") {
			t.Fatalf("recovery sent suspension-period content: %q", send.text)
		}
	}
	_ = checked
}

// TestPipelineRejectedPayloadRecordsMappingGapHealth proves a whole-payload
// rejection still records the mapping gap observed on the same page in the
// operator-scoped health row, stores no snapshots for that operator, and
// leaves the sibling Dnipro operator usable. The rejection targets the ЦЕК
// page, whose queue coverage is still fixed; the ДнЕМ page defines its own
// exact catalogue, so an added or omitted queue ID is a valid publication.
func TestPipelineRejectedPayloadRecordsMappingGapHealth(t *testing.T) {
	f := newPipelineFixture(t)
	ctx := context.Background()
	f.fake.mu.Lock()
	f.fake.pages["dnipro-cek"] = rejectedTsekPageWithUnmappedQueue(t)
	f.fake.mu.Unlock()

	err := f.pipe.PollRound(ctx)
	if !errors.Is(err, apperr.ErrPayloadIncompatible) {
		t.Fatalf("poll round error = %v, want payload incompatible", err)
	}
	const gap = "ЦЕК/9.9"
	var (
		failures         int
		errorClass, gaps string
	)
	if err := f.db.QueryRowContext(ctx, `SELECT consecutive_failures, error_class, mapping_gaps
FROM source_health WHERE source_id = 'miyinvertor' AND region_id = 'dnipro' AND operator_id = 'tsek'`).
		Scan(&failures, &errorClass, &gaps); err != nil {
		t.Fatalf("load rejected tsek health: %v", err)
	}
	if failures != 1 || errorClass != apperr.Class(apperr.ErrPayloadIncompatible) {
		t.Fatalf("tsek health = failures %d class %q, want one payload_incompatible failure", failures, errorClass)
	}
	if !strings.Contains(gaps, gap) {
		t.Fatalf("tsek mapping gaps = %s, want %q", gaps, gap)
	}
	if got := f.count(`SELECT COUNT(*) FROM snapshots WHERE source_id = 'miyinvertor' AND operator_id = 'tsek'`); got != 0 {
		t.Fatalf("rejected tsek stored %d snapshots, want 0", got)
	}
	if got := f.count(`SELECT COUNT(*) FROM snapshots WHERE source_id = 'miyinvertor' AND operator_id = 'dnem'`); got == 0 {
		t.Fatalf("usable dnem stored no snapshots")
	}
	if got := f.count(`SELECT COUNT(*) FROM source_health WHERE source_id = 'miyinvertor' AND operator_id = 'dnem' AND consecutive_failures = 0`); got != 1 {
		t.Fatalf("dnem health was degraded by the tsek rejection")
	}
}

func todaySnapshot(t *testing.T, snapshots []model.Snapshot, label string) model.Snapshot {
	t.Helper()
	var found model.Snapshot
	ok := false
	for _, snapshot := range snapshots {
		if snapshot.DateLabel != label {
			continue
		}
		if !ok || snapshot.Provenance.FetchedAt.After(found.Provenance.FetchedAt) {
			found = snapshot
			ok = true
		}
	}
	if !ok {
		t.Fatalf("no snapshot for label %s in %d snapshots", label, len(snapshots))
	}
	return found
}

func newestSnapshot(t *testing.T, snapshots []model.Snapshot, queue model.QueueKey, label string) model.Snapshot {
	t.Helper()
	var found model.Snapshot
	ok := false
	for _, snapshot := range snapshots {
		if snapshot.Queue != queue || snapshot.DateLabel != label {
			continue
		}
		if !ok || snapshot.Provenance.FetchedAt.After(found.Provenance.FetchedAt) {
			found = snapshot
			ok = true
		}
	}
	if !ok {
		t.Fatalf("no %s snapshot for %s", queue, label)
	}
	return found
}

// alertPayload decodes the serialized intent payload written by evaluation.
func alertPayload(raw string) (alert.Payload, error) {
	var payload alert.Payload
	if err := json.Unmarshal([]byte(raw), &payload); err != nil {
		return alert.Payload{}, err
	}
	return payload, nil
}
