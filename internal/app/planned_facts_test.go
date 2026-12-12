package app

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/identity"
	"energy-mk/internal/schedule/model"
)

var plannedTestNow = time.Date(2026, 11, 23, 5, 20, 0, 0, time.UTC)

func plannedCandidate(key string, kind alert.Kind, facts alert.PlannedFacts) alert.Intent {
	return alert.Intent{
		ID:           "intent-" + key,
		DedupKey:     key,
		UserID:       identity.UserID(gateUserID),
		ProfileID:    gateProfileID,
		Kind:         kind,
		Payload:      []byte(`{"kind":"` + string(kind) + `","profile_id":"` + gateProfileID + `","text":"planned"}`),
		PayloadHash:  "hash-" + key,
		State:        alert.State("pending"),
		NotBefore:    plannedTestNow,
		ExpiresAt:    plannedTestNow.Add(24 * time.Hour),
		CreatedAt:    plannedTestNow,
		UpdatedAt:    plannedTestNow,
		Source:       model.SourceID(facts.Source),
		PlannedFacts: facts,
	}
}

type storedPlan struct {
	version                                          int
	plannedAt, source, region, operator, queue, date string
	trigger, basis, revision                         string
	triggerAt, eventStart, eventEnd                  string
	partIndex, partCount                             int
}

func readStoredPlan(t *testing.T, db *sql.DB, key string) storedPlan {
	t.Helper()
	var p storedPlan
	if err := db.QueryRow(`
SELECT diagnostic_version, COALESCE(planned_at,''), COALESCE(schedule_source,''),
 COALESCE(schedule_region,''), COALESCE(schedule_operator,''), COALESCE(schedule_queue,''),
 COALESCE(schedule_date,''), COALESCE(trigger_code,''), COALESCE(trigger_basis,''),
 COALESCE(trigger_at,''), COALESCE(event_start_at,''), COALESCE(event_end_at,''),
 COALESCE(revision_id,''), COALESCE(part_index,0), COALESCE(part_count,0)
FROM intents WHERE dedup_key=?`, key).Scan(
		&p.version, &p.plannedAt, &p.source, &p.region, &p.operator, &p.queue,
		&p.date, &p.trigger, &p.basis, &p.triggerAt, &p.eventStart, &p.eventEnd,
		&p.revision, &p.partIndex, &p.partCount); err != nil {
		t.Fatalf("read planned facts for %s: %v", key, err)
	}
	return p
}

func scheduleFacts() alert.PlannedFacts {
	return alert.PlannedFacts{
		PlannedAt: plannedTestNow,
		Source:    "miyinvertor", Region: "mykolaiv", Operator: "obl", Queue: "1.1",
		Date: "2026-11-23", Trigger: "start", Basis: "interval_start",
		TriggerAt:    plannedTestNow.Add(-time.Minute),
		EventStartAt: plannedTestNow, EventEndAt: plannedTestNow.Add(2 * time.Hour),
		RevisionID: "rev-1",
	}
}

func TestInsertPersistsSchedulePlannedFacts(t *testing.T) {
	f := newGateFixture(t)
	intent := plannedCandidate("planned-start", alert.KindStart, scheduleFacts())
	created, err := f.intents().Insert(context.Background(), intent)
	if err != nil || !created {
		t.Fatalf("insert: created=%v err=%v", created, err)
	}
	got := readStoredPlan(t, f.db, "planned-start")
	want := storedPlan{
		version: 1, plannedAt: formatTime(plannedTestNow),
		source: "miyinvertor", region: "mykolaiv", operator: "obl", queue: "1.1", date: "2026-11-23",
		trigger: "start", basis: "interval_start",
		triggerAt:  formatTime(plannedTestNow.Add(-time.Minute)),
		eventStart: formatTime(plannedTestNow), eventEnd: formatTime(plannedTestNow.Add(2 * time.Hour)),
		revision: "rev-1",
	}
	if got != want {
		t.Fatalf("stored plan = %+v, want %+v", got, want)
	}
	var delivery int
	if err := f.db.QueryRow(`SELECT COUNT(*) FROM deliveries WHERE intent_id=? AND state='pending'`, intent.ID).Scan(&delivery); err != nil || delivery != 1 {
		t.Fatalf("delivery rows = %d (%v), want one pending", delivery, err)
	}
}

func TestInsertPersistsDigestBatchFacts(t *testing.T) {
	f := newGateFixture(t)
	facts := alert.PlannedFacts{
		PlannedAt: plannedTestNow, Source: "miyinvertor", Region: "mykolaiv", Operator: "obl",
		Queue: "1.1", Date: "2026-11-23", Trigger: "digest", Basis: "batch_deadline",
		TriggerAt: plannedTestNow.Add(30 * time.Minute),
	}
	if _, err := f.intents().Insert(context.Background(), plannedCandidate("planned-digest", alert.KindDigest, facts)); err != nil {
		t.Fatalf("insert digest: %v", err)
	}
	got := readStoredPlan(t, f.db, "planned-digest")
	if got.version != 1 || got.trigger != "digest" || got.basis != "batch_deadline" ||
		got.revision != "" || got.eventStart != "" || got.eventEnd != "" {
		t.Fatalf("digest plan = %+v", got)
	}
}

func TestInsertPersistsMultipartFacts(t *testing.T) {
	f := newGateFixture(t)
	facts := scheduleFacts()
	facts.Trigger = "tomorrow_publication"
	facts.Basis = "publication_observed"
	facts.PartIndex, facts.PartCount, facts.RevisionID = 2, 3, "rev-multi"
	if _, err := f.intents().Insert(context.Background(), plannedCandidate("planned-multipart", alert.KindTomorrowPublication, facts)); err != nil {
		t.Fatalf("insert multipart: %v", err)
	}
	got := readStoredPlan(t, f.db, "planned-multipart")
	if got.version != 1 || got.trigger != "tomorrow_publication" || got.basis != "publication_observed" ||
		got.partIndex != 2 || got.partCount != 3 || got.revision != "rev-multi" {
		t.Fatalf("multipart plan = %+v", got)
	}
}

func TestInsertPersistsEmergencyFactsWithoutScheduleExtras(t *testing.T) {
	f := newGateFixture(t)
	facts := alert.PlannedFacts{
		PlannedAt: plannedTestNow, Source: "miyinvertor", Region: "mykolaiv", Operator: "obl",
		Trigger: "emergency_warning", Basis: "emergency_observed", TriggerAt: plannedTestNow,
	}
	if _, err := f.intents().Insert(context.Background(), plannedCandidate("planned-emergency", alert.KindEmergencyWarning, facts)); err != nil {
		t.Fatalf("insert emergency: %v", err)
	}
	got := readStoredPlan(t, f.db, "planned-emergency")
	if got.version != 1 || got.trigger != "emergency_warning" || got.basis != "emergency_observed" {
		t.Fatalf("emergency plan = %+v", got)
	}
	if got.queue != "" || got.date != "" {
		t.Fatalf("emergency schedule extras = %q/%q, want NULL", got.queue, got.date)
	}
}

// Announcement fan-out inserts through the delivery path, not this writer, but
// the shared converter must keep announcement scope absent.
func TestPlannedIntentFactsAnnouncementScopeAbsent(t *testing.T) {
	facts, ok, err := plannedIntentFacts(alert.PlannedFacts{
		PlannedAt: plannedTestNow, Trigger: "announcement_dispatch", Basis: "dispatch_now", TriggerAt: plannedTestNow,
	})
	if err != nil || !ok {
		t.Fatalf("converter: ok=%v err=%v", ok, err)
	}
	if facts.Source != "" || facts.Region != "" || facts.Operator != "" || facts.Queue != "" ||
		facts.Date != "" || facts.RevisionID != "" || !facts.EventStartAt.IsZero() || !facts.EventEndAt.IsZero() {
		t.Fatalf("announcement scope = %+v, want empty", facts)
	}
}

func TestInsertZeroFactsStaysLegacyVersionZero(t *testing.T) {
	f := newGateFixture(t)
	if _, err := f.intents().Insert(context.Background(), plannedCandidate("legacy-plan", alert.KindStart, alert.PlannedFacts{})); err != nil {
		t.Fatalf("insert legacy: %v", err)
	}
	got := readStoredPlan(t, f.db, "legacy-plan")
	if got.version != 0 || got.trigger != "" || got.plannedAt != "" {
		t.Fatalf("legacy plan = %+v, want version 0 without facts", got)
	}
}

func TestInsertUnknownOrPartialFactsFailClosed(t *testing.T) {
	cases := []struct {
		name  string
		facts alert.PlannedFacts
	}{
		{"unknown trigger", alert.PlannedFacts{PlannedAt: plannedTestNow, Trigger: "bogus", Basis: "interval_start", TriggerAt: plannedTestNow}},
		{"unknown basis", alert.PlannedFacts{PlannedAt: plannedTestNow, Trigger: "start", Basis: "bogus", TriggerAt: plannedTestNow}},
		{"partial view", alert.PlannedFacts{PlannedAt: plannedTestNow}},
		{"missing schedule scope", alert.PlannedFacts{PlannedAt: plannedTestNow, Trigger: "start", Basis: "interval_start", TriggerAt: plannedTestNow}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newGateFixture(t)
			created, err := f.intents().Insert(context.Background(), plannedCandidate("bad-plan", alert.KindStart, tc.facts))
			if err == nil || created {
				t.Fatalf("insert = %v/%v, want a closed producer defect", created, err)
			}
			var intents, deliveries int
			if err := f.db.QueryRow(`SELECT (SELECT COUNT(*) FROM intents WHERE dedup_key='bad-plan'),(SELECT COUNT(*) FROM deliveries)`).Scan(&intents, &deliveries); err != nil {
				t.Fatal(err)
			}
			if intents != 0 || deliveries != 0 {
				t.Fatalf("failed insert left %d intents and %d deliveries", intents, deliveries)
			}
		})
	}
}

func TestInsertDuplicateKeepsCommittedPlannedFacts(t *testing.T) {
	f := newGateFixture(t)
	first := plannedCandidate("planned-dedup", alert.KindStart, scheduleFacts())
	if _, err := f.intents().Insert(context.Background(), first); err != nil {
		t.Fatalf("first insert: %v", err)
	}
	secondFacts := scheduleFacts()
	secondFacts.Trigger, secondFacts.Basis, secondFacts.RevisionID = "change", "publication_observed", "rev-2"
	second := plannedCandidate("planned-dedup", alert.KindChange, secondFacts)
	if _, err := f.intents().Insert(context.Background(), second); err != nil {
		t.Fatalf("revival insert: %v", err)
	}
	got := readStoredPlan(t, f.db, "planned-dedup")
	if got.version != 1 || got.trigger != "start" || got.basis != "interval_start" || got.revision != "rev-1" {
		t.Fatalf("revival rewrote planned facts: %+v", got)
	}
}

func TestInsertStorageFailurePreventsPlannedRow(t *testing.T) {
	f := newGateFixture(t)
	f.exec(`CREATE TRIGGER planned_fault BEFORE INSERT ON intents WHEN NEW.trigger_code='start'
BEGIN SELECT RAISE(ABORT,'planned fault'); END`)
	created, err := f.intents().Insert(context.Background(), plannedCandidate("planned-fault", alert.KindStart, scheduleFacts()))
	if err == nil || created {
		t.Fatalf("insert = %v/%v, want storage failure", created, err)
	}
	var intents, deliveries int
	if err := f.db.QueryRow(`SELECT (SELECT COUNT(*) FROM intents WHERE dedup_key='planned-fault'),(SELECT COUNT(*) FROM deliveries)`).Scan(&intents, &deliveries); err != nil {
		t.Fatal(err)
	}
	if intents != 0 || deliveries != 0 {
		t.Fatalf("failed enqueue left %d intents and %d deliveries", intents, deliveries)
	}
	if !strings.Contains(err.Error(), "planned fault") {
		t.Fatalf("error = %v, want the storage cause", err)
	}
}

// Frozen multipart publication parts must persist their own fact slice through
// the decided insertion path, not just the single-intent writer.
func TestFreezeGroupPersistsPartPlannedFacts(t *testing.T) {
	db := openDigestScopeDB(t)
	seedFreezeProfile(t, db, 1, 1)
	parts := make([]alert.Intent, 0, 2)
	for index := 1; index <= 2; index++ {
		part := freezePublicationPart(t, "digest-frozen")
		part.PlannedFacts = alert.PlannedFacts{
			PlannedAt: plannedTestNow, Source: "miyinvertor", Region: "mykolaiv", Operator: "obl",
			Queue: "1.1", Date: "2026-11-24", Trigger: "tomorrow_publication",
			Basis: "publication_observed", TriggerAt: plannedTestNow, RevisionID: "rev-frozen",
			PartIndex: index, PartCount: 2,
		}
		parts = append(parts, part)
	}
	outcome, err := newFreezeIntents(t, db).FreezeGroup(context.Background(), freezeGroupKey, parts)
	if err != nil || outcome != alert.FreezeInserted {
		t.Fatalf("freeze = %v/%v", outcome, err)
	}
	prefix := hexGroupPrefix(freezeGroupKey)
	rows, err := db.Query(`SELECT diagnostic_version,trigger_code,part_index,part_count FROM intents WHERE dedup_key LIKE ? ORDER BY dedup_key`, prefix+"%")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	seen := 0
	for rows.Next() {
		var version, index, count int
		var trigger string
		if err := rows.Scan(&version, &trigger, &index, &count); err != nil {
			t.Fatal(err)
		}
		seen++
		if version != 1 || trigger != "tomorrow_publication" || index != seen || count != 2 {
			t.Fatalf("part %d facts = version %d trigger %s index %d count %d", seen, version, trigger, index, count)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if seen != 2 {
		t.Fatalf("frozen parts = %d, want 2", seen)
	}
}
