package ranok_test

import (
	"errors"
	"testing"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
	"energy-mk/internal/source/ranok"
)

func trialRegistry(t *testing.T) *source.RegionRegistry {
	t.Helper()
	registry, err := source.NewRegionRegistry(source.DefaultRegions())
	if err != nil {
		t.Fatalf("build region registry: %v", err)
	}
	return registry
}

func rawFixture(t *testing.T, region model.RegionID, name string) source.RawPayload {
	t.Helper()
	return source.RawPayload{
		Source:    "ranok",
		Region:    region,
		Kind:      source.CapabilitySchedules,
		Body:      parserFixture(t, name),
		FetchedAt: time.Date(2026, 11, 17, 8, 10, 0, 0, time.UTC),
	}
}

func findSnapshot(t *testing.T, result ranok.Result, operator model.OperatorID, queue model.QueueKey, label string) model.Snapshot {
	t.Helper()
	for _, snapshot := range result.Snapshots {
		if snapshot.Operator == operator && snapshot.Queue == queue && snapshot.DateLabel == label {
			return snapshot
		}
	}
	t.Fatalf("no snapshot for operator %s queue %s date %s", operator, queue, label)
	return model.Snapshot{}
}

func TestNormalizeMapsMykolaivQueuesStatesAndIntervals(t *testing.T) {
	result, err := ranok.Normalize(rawFixture(t, "mykolaiv", "mykolaiv-scheduled"), trialRegistry(t))
	if err != nil {
		t.Fatalf("normalize: %v", err)
	}
	if result.StructureVersion != source.PayloadStructureVersion {
		t.Fatalf("structure version = %q, want %q", result.StructureVersion, source.PayloadStructureVersion)
	}
	if got := len(result.Snapshots); got != 24 {
		t.Fatalf("snapshots = %d, want 24 (12 queues for two days)", got)
	}
	if len(result.MappingGaps) != 0 {
		t.Fatalf("mapping gaps = %v, want none for verified queues", result.MappingGaps)
	}

	scheduled := findSnapshot(t, result, "mykolaivoblenergo", "1.1", "2026-11-17")
	if scheduled.State != model.StateScheduled {
		t.Fatalf("state = %q, want scheduled", scheduled.State)
	}
	if len(scheduled.Intervals) != 2 {
		t.Fatalf("intervals = %d, want 2", len(scheduled.Intervals))
	}
	first := scheduled.Intervals[0]
	assertKyivWallClock(t, first.Start, "2026-11-17 05:30")
	assertKyivWallClock(t, first.End, "2026-11-17 06:00")
	if first.Certainty != model.CertaintyDefinite {
		t.Fatalf("first certainty = %q, want definite", first.Certainty)
	}
	second := scheduled.Intervals[1]
	assertKyivWallClock(t, second.Start, "2026-11-17 06:00")
	assertKyivWallClock(t, second.End, "2026-11-17 07:00")
	if second.Certainty != model.CertaintyPossible {
		t.Fatalf("recorded maybe:true certainty = %q, want possible", second.Certainty)
	}
	if first.ID == second.ID {
		t.Fatalf("interval ids collide: %q", first.ID)
	}
	if scheduled.Provenance.Digest == "" {
		t.Fatal("snapshot must carry a canonical digest")
	}
	if !scheduled.Provenance.HasPublishedAt || !scheduled.Provenance.PublishedAt.Equal(time.Date(2026, 11, 17, 8, 5, 0, 0, time.UTC)) {
		t.Fatalf("published at = %s (set %v), want the operator dataAsOf", scheduled.Provenance.PublishedAt, scheduled.Provenance.HasPublishedAt)
	}
	if !scheduled.Provenance.OffsetMismatch {
		t.Fatal("the +03:00 November label must be recorded as an offset mismatch")
	}

	lateQueue := findSnapshot(t, result, "mykolaivoblenergo", "2.2", "2026-11-17")
	assertKyivWallClock(t, lateQueue.Intervals[0].Start, "2026-11-17 22:00")
	assertKyivWallClock(t, lateQueue.Intervals[0].End, "2026-11-17 23:00")

	unknownQueue := findSnapshot(t, result, "mykolaivoblenergo", "1.2", "2026-11-17")
	if unknownQueue.State != model.StateUnknown {
		t.Fatalf("queue listed without slots under ScheduleApplies = %q, want unknown rather than an all-clear", unknownQueue.State)
	}
	if len(unknownQueue.Intervals) != 0 {
		t.Fatal("an unknown queue must carry no intervals")
	}

	noOutagesQueue := findSnapshot(t, result, "mykolaivoblenergo", "3.1", "2026-11-17")
	if noOutagesQueue.State != model.StateNoScheduledOutages {
		t.Fatalf("queue with its own NoOutages status = %q, want no_scheduled_outages", noOutagesQueue.State)
	}
	waitingQueue := findSnapshot(t, result, "mykolaivoblenergo", "3.2", "2026-11-17")
	if waitingQueue.State != model.StateUnpublished {
		t.Fatalf("queue with its own WaitingForSchedule status = %q, want unpublished", waitingQueue.State)
	}

	tomorrow := findSnapshot(t, result, "mykolaivoblenergo", "1.1", "2026-11-18")
	if tomorrow.State != model.StateNoScheduledOutages {
		t.Fatalf("explicit NoOutages state = %q, want no_scheduled_outages", tomorrow.State)
	}
	if len(tomorrow.Intervals) != 0 {
		t.Fatal("an explicit no-outage publication must carry zero intervals")
	}

	for _, snapshot := range result.Snapshots {
		if err := snapshot.Validate(); err != nil {
			t.Fatalf("invalid snapshot %+v: %v", snapshot, err)
		}
	}
}

func TestNormalizeKeepsTheLiteralLabelAcrossMidnightAndOffsets(t *testing.T) {
	result, err := ranok.Normalize(rawFixture(t, "mykolaiv", "midnight-crossing"), trialRegistry(t))
	if err != nil {
		t.Fatalf("normalize: %v", err)
	}
	if len(result.Snapshots) != 2 {
		t.Fatalf("snapshots = %d, want the published day plus an unpublished tomorrow", len(result.Snapshots))
	}
	snapshot := findSnapshot(t, result, "mykolaivoblenergo", "1.1", "2026-11-17")
	if snapshot.DateLabel != "2026-11-17" {
		t.Fatalf("date label = %q, want the literal 2026-11-17", snapshot.DateLabel)
	}
	interval := snapshot.Intervals[0]
	assertKyivWallClock(t, interval.Start, "2026-11-17 23:00")
	assertKyivWallClock(t, interval.End, "2026-11-18 01:00")
	if !interval.End.After(interval.Start) {
		t.Fatalf("interval %s..%s must cross midnight forward", interval.Start, interval.End)
	}
}

func TestNormalizeKeepsDSTDaysOnTheirLabelledKyivDay(t *testing.T) {
	spring, err := ranok.Normalize(rawFixture(t, "mykolaiv", "dst-spring-forward"), trialRegistry(t))
	if err != nil {
		t.Fatalf("normalize spring: %v", err)
	}
	springDay := spring.Snapshots[0]
	if springDay.DateLabel != "2026-03-29" {
		t.Fatalf("spring label = %q, want 2026-03-29", springDay.DateLabel)
	}
	if springDay.Provenance.OffsetMismatch {
		t.Fatal("a midnight +02:00 label on the spring transition day matches Europe/Kyiv")
	}
	springIntervals := springDay.Intervals
	if len(springIntervals) != 2 {
		t.Fatalf("spring intervals = %d, want 2", len(springIntervals))
	}
	assertKyivWallClock(t, springIntervals[0].Start, "2026-03-29 01:00")
	assertKyivWallClock(t, springIntervals[0].End, "2026-03-29 01:30")
	assertKyivWallClock(t, springIntervals[1].Start, "2026-03-29 04:30")
	assertKyivWallClock(t, springIntervals[1].End, "2026-03-29 05:00")
	if !springIntervals[0].Start.Before(springIntervals[1].Start) {
		t.Fatal("spring transition intervals must stay ordered")
	}

	fall, err := ranok.Normalize(rawFixture(t, "mykolaiv", "dst-fall-back"), trialRegistry(t))
	if err != nil {
		t.Fatalf("normalize fall: %v", err)
	}
	fallDay := fall.Snapshots[0]
	if fallDay.DateLabel != "2026-10-25" {
		t.Fatalf("fall label = %q, want 2026-10-25", fallDay.DateLabel)
	}
	if len(fallDay.Intervals) != 2 {
		t.Fatalf("fall intervals = %d, want 2", len(fallDay.Intervals))
	}
	for index, interval := range fallDay.Intervals {
		if !interval.End.After(interval.Start) {
			t.Fatalf("fall interval %d ends before it starts", index)
		}
		if interval.Start.In(kyivZone(t)).Format("2006-01-02") != fallDay.DateLabel {
			t.Fatalf("fall interval %d left its labelled day", index)
		}
	}
}

func TestNormalizeSeparatesOperatorsAndPublicationStates(t *testing.T) {
	result, err := ranok.Normalize(rawFixture(t, "dnipro", "dnipro-two-operators"), trialRegistry(t))
	if err != nil {
		t.Fatalf("normalize: %v", err)
	}
	if got := len(result.Snapshots); got != 48 {
		t.Fatalf("snapshots = %d, want 48 (two operators, 12 queues, two days)", got)
	}

	dnem := findSnapshot(t, result, "dnem", "1.1", "2026-11-17")
	assertKyivWallClock(t, dnem.Intervals[0].Start, "2026-11-17 05:00")
	if dnem.State != model.StateScheduled {
		t.Fatalf("ДнЕМ 1.1 state = %q, want scheduled", dnem.State)
	}
	if dnem.Provenance.PublishedAt.Equal(findSnapshot(t, result, "tsek", "1.1", "2026-11-17").Provenance.PublishedAt) {
		t.Fatal("each operator carries its own dataAsOf")
	}

	tsek := findSnapshot(t, result, "tsek", "1.1", "2026-11-17")
	if tsek.State != model.StateNoScheduledOutages {
		t.Fatalf("ЦЕК 1.1 state = %q, want no_scheduled_outages", tsek.State)
	}
	if tsek.Provenance.OffsetMismatch {
		t.Fatal("+02:00 November labels match Europe/Kyiv")
	}

	for _, operator := range []model.OperatorID{"dnem", "tsek"} {
		tomorrow := findSnapshot(t, result, operator, "1.1", "2026-11-18")
		if tomorrow.State != model.StateUnpublished {
			t.Fatalf("%s tomorrow state = %q, want unpublished", operator, tomorrow.State)
		}
	}
}

func TestNormalizeReportsAbsentDaysAsUnpublished(t *testing.T) {
	result, err := ranok.Normalize(rawFixture(t, "mykolaiv", "tomorrow-absent"), trialRegistry(t))
	if err != nil {
		t.Fatalf("normalize: %v", err)
	}
	if got := len(result.Snapshots); got != 2 {
		t.Fatalf("snapshots = %d, want today and an unpublished tomorrow", got)
	}
	absent := findSnapshot(t, result, "mykolaivoblenergo", "1.1", "2026-11-18")
	if absent.State != model.StateUnpublished {
		t.Fatalf("absent day state = %q, want unpublished", absent.State)
	}
	if len(absent.Intervals) != 0 {
		t.Fatal("an unpublished day must carry no intervals")
	}
}

func TestNormalizeTreatsSchedulesWithoutSlotsAsUnknown(t *testing.T) {
	result, err := ranok.Normalize(rawFixture(t, "mykolaiv", "scheduled-without-slots"), trialRegistry(t))
	if err != nil {
		t.Fatalf("normalize: %v", err)
	}
	for _, queue := range []model.QueueKey{"1.1", "1.2"} {
		snapshot := findSnapshot(t, result, "mykolaivoblenergo", queue, "2026-11-17")
		if snapshot.State != model.StateUnknown {
			t.Fatalf("queue %s state = %q, want unknown when no slots were published", queue, snapshot.State)
		}
	}
	// An explicit NoOutages tomorrow stays an explicit empty publication even
	// without a slots array.
	tomorrow := findSnapshot(t, result, "mykolaivoblenergo", "1.1", "2026-11-18")
	if tomorrow.State != model.StateNoScheduledOutages {
		t.Fatalf("tomorrow state = %q, want no_scheduled_outages", tomorrow.State)
	}
}

func TestNormalizeRecordsMappingGapsWithoutGuessing(t *testing.T) {
	result, err := ranok.Normalize(rawFixture(t, "mykolaiv", "unmapped-queue"), trialRegistry(t))
	if err != nil {
		t.Fatalf("normalize: %v", err)
	}
	if got := len(result.MappingGaps); got != 1 || result.MappingGaps[0] != "Миколаївобленерго/60" {
		t.Fatalf("mapping gaps = %v, want [Миколаївобленерго/60]", result.MappingGaps)
	}
	for _, snapshot := range result.Snapshots {
		if snapshot.Queue == "60" {
			t.Fatal("an unmapped external identifier must not become a guessed internal queue")
		}
	}
	scheduled := findSnapshot(t, result, "mykolaivoblenergo", "1.1", "2026-11-17")
	if scheduled.State != model.StateScheduled {
		t.Fatalf("mapped queue state = %q, want scheduled", scheduled.State)
	}
}

func TestNormalizeRejectsIncompatiblePayloadWithoutPartialSchedules(t *testing.T) {
	result, err := ranok.Normalize(rawFixture(t, "mykolaiv", "broken-chunk"), trialRegistry(t))
	if !errors.Is(err, apperr.ErrPayloadIncompatible) {
		t.Fatalf("error = %v, want ErrPayloadIncompatible", err)
	}
	if len(result.Snapshots) != 0 {
		t.Fatalf("snapshots = %d, want none from an incompatible payload", len(result.Snapshots))
	}
}

func TestNormalizeRejectsDisabledRegion(t *testing.T) {
	_, err := ranok.Normalize(rawFixture(t, "kyiv", "mykolaiv-scheduled"), trialRegistry(t))
	if !errors.Is(err, apperr.ErrRegionUnsupported) {
		t.Fatalf("error = %v, want ErrRegionUnsupported", err)
	}
}

func TestNormalizeNeverInventsAPublicationTime(t *testing.T) {
	result, err := ranok.Normalize(rawFixture(t, "mykolaiv", "no-publication-time"), trialRegistry(t))
	if err != nil {
		t.Fatalf("normalize: %v", err)
	}
	for _, snapshot := range result.Snapshots {
		if snapshot.Provenance.HasPublishedAt || !snapshot.Provenance.PublishedAt.IsZero() {
			t.Fatalf("snapshot %s claims a publication time the source did not supply", snapshot.ID)
		}
		if !snapshot.Provenance.FirstObservedAt.Equal(snapshot.Provenance.FetchedAt) {
			t.Fatalf("first observation = %s, want the fetch time %s", snapshot.Provenance.FirstObservedAt, snapshot.Provenance.FetchedAt)
		}
	}
}

func assertKyivWallClock(t *testing.T, instant time.Time, want string) {
	t.Helper()
	if got := instant.In(kyivZone(t)).Format("2006-01-02 15:04"); got != want {
		t.Fatalf("instant = %s (%s), want Kyiv wall clock %s", instant, got, want)
	}
}

func kyivZone(t *testing.T) *time.Location {
	t.Helper()
	location, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		t.Fatalf("load Europe/Kyiv: %v", err)
	}
	return location
}
