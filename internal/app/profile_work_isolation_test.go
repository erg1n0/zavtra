package app

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/delivery"
	"energy-mk/internal/profile"
	"energy-mk/internal/store"
)

// These tests cover change task 5.3 against the production profile service,
// intent adapter, and database policy seam: a scope change, a silence write,
// and a shared-setting write may only cancel or re-evaluate the work they own.
// A silence write cancels the silenced profile's own pending schedule work and
// closes its digest generation; clearing the toggle later never releases that
// backlog. Unaffected profiles keep their pending intents, deliveries, and
// digest batches, silence never creates member-level pause evidence, and the
// digest pause-policy boundary keeps deciding historical deadlines only.

func applyInteractiveTx(t *testing.T, f *intentFixture, change profile.InteractiveChange) {
	t.Helper()
	if err := store.WithTx(context.Background(), f.db, func(tx *sql.Tx) error {
		_, err := f.service.WithTx(tx).ApplyInteractive(context.Background(), 42, change)
		return err
	}); err != nil {
		t.Fatalf("apply interactive %s: %v", change.Kind, err)
	}
}

func seedPrewarningWork(t *testing.T, f *intentFixture, profileID, suffix string) (string, string) {
	t.Helper()
	id := "pw-" + suffix
	delivery := "delivery-pw-" + suffix
	start := intentTestNow.Add(time.Hour)
	f.insertIntent(t, storedIntent{
		id: id, dedupKey: "pw|" + profileID + "|" + suffix, profileID: profileID,
		kind: string(alert.KindPrewarning), payload: prewarningPayload(profileID, start, start.Add(time.Hour)),
		state: string(alert.StatePending), notBefore: intentTestNow.Add(45 * time.Minute), expiresAt: start.Add(time.Hour),
	})
	f.insertDelivery(t, delivery, id, 42, "pending")
	return id, delivery
}

func seedDigestWork(t *testing.T, f *intentFixture, profileID, suffix string) (string, string) {
	t.Helper()
	id := "digest-" + suffix
	delivery := "delivery-digest-" + suffix
	deadline := intentTestNow.Add(20 * time.Minute)
	f.insertIntent(t, storedIntent{
		id: id, dedupKey: "batch:" + suffix, profileID: profileID,
		kind: string(alert.KindDigest), payload: map[string]string{"kind": "digest"},
		state: string(alert.StatePending), notBefore: deadline, expiresAt: deadline.Add(time.Hour),
	})
	f.insertDelivery(t, delivery, id, 42, "pending")
	return id, delivery
}

func TestSilenceWriteCancelsNoSiblingWorkAndWritesNoMemberPauseState(t *testing.T) {
	f := newIntentFixture(t, nil)
	ctx := context.Background()
	work, err := f.service.CreateNamedProfile(ctx, 42, profile.Work, profile.Scope{
		Region: "mykolaiv", Operator: "obl", Queue: "1.3",
	})
	if err != nil {
		t.Fatalf("create work profile: %v", err)
	}

	homeIntent, homeDelivery := seedPrewarningWork(t, f, f.profileID, "home")
	workIntent, workDelivery := seedPrewarningWork(t, f, work.ID, "work")
	homeDigest, homeDigestDelivery := seedDigestWork(t, f, f.profileID, "home")
	workDigest, workDigestDelivery := seedDigestWork(t, f, work.ID, "work")

	deadline := intentTestNow.Add(20 * time.Minute).Format(time.RFC3339)
	insertChangeGeneration(t, f.db, f.profileID, "2026-11-17", "open", "", deadline)
	insertChangeGeneration(t, f.db, work.ID, "2026-11-17", "open", "", deadline)
	// Historical member-level pause evidence must survive a per-profile
	// silence write untouched: silence is not member-level pause state.
	if _, err := f.db.Exec(`
INSERT INTO profile_policy_history(user_id, kind, effective_from, effective_to, payload, captured_at)
VALUES (42, 'pause', ?, ?, '{"active":true,"until":null}', ?)`,
		"2026-11-16T08:00:00Z", "2026-11-16T09:00:00Z", "2026-11-16T08:00:00Z"); err != nil {
		t.Fatalf("seed historical pause history: %v", err)
	}

	applyInteractiveTx(t, f, profile.InteractiveChange{
		Kind: profile.InteractiveSilence, Profile: profile.Work, Silent: true,
	})

	var workEnabled, homeEnabled int
	var workPaused sql.NullString
	if err := f.db.QueryRow(`SELECT notifications_enabled, paused_until FROM profiles WHERE id=?`, work.ID).
		Scan(&workEnabled, &workPaused); err != nil {
		t.Fatalf("read work silence: %v", err)
	}
	if workEnabled != 0 || workPaused.Valid {
		t.Fatalf("work silence = enabled:%d paused:%v, want indefinite silence with no resume instant", workEnabled, workPaused)
	}
	if err := f.db.QueryRow(`SELECT notifications_enabled FROM profiles WHERE id=?`, f.profileID).Scan(&homeEnabled); err != nil {
		t.Fatalf("read home silence: %v", err)
	}
	if homeEnabled != 1 {
		t.Fatal("silencing work changed home's notifications_enabled")
	}

	var pauseRows int
	if err := f.db.QueryRow(`SELECT COUNT(*) FROM profile_policy_history WHERE user_id=42 AND kind='pause'`).
		Scan(&pauseRows); err != nil {
		t.Fatalf("count pause history: %v", err)
	}
	if pauseRows != 1 {
		t.Fatalf("pause history rows = %d, want the one historical row unchanged", pauseRows)
	}

	// Silence is not a delivery-time suppression once the toggle can be
	// cleared before the next evaluation: the silenced profile's backlog is
	// cancelled and its digest generation is closed in the same commit.
	// Home's pending work and batch stay untouched, so only the silenced
	// profile loses work.
	for _, state := range []struct {
		name string
		got  string
		want string
	}{
		{"home intent", f.intentState(t, homeIntent), string(alert.StatePending)},
		{"home digest", f.intentState(t, homeDigest), string(alert.StatePending)},
		{"work intent", f.intentState(t, workIntent), string(alert.StateCancelled)},
		{"work digest", f.intentState(t, workDigest), string(alert.StateCancelled)},
		{"home delivery", f.deliveryState(t, homeDelivery), "pending"},
		{"home digest delivery", f.deliveryState(t, homeDigestDelivery), "pending"},
		{"work delivery", f.deliveryState(t, workDelivery), "cancelled"},
		{"work digest delivery", f.deliveryState(t, workDigestDelivery), "cancelled"},
	} {
		if state.got != state.want {
			t.Errorf("%s state = %q, want %q", state.name, state.got, state.want)
		}
	}
	if state, reason := generationState(t, f.db, work.ID, "2026-11-17"); state != "closed" || reason.String != "settings_off" {
		t.Errorf("silenced work batch = %s/%q, want closed/settings_off", state, reason.String)
	}
	if state, reason := generationState(t, f.db, f.profileID, "2026-11-17"); state != "open" || reason.Valid {
		t.Errorf("home batch = %s/%v, want open and untouched", state, reason)
	}
}

// TestSilenceClearedBeforeEvaluationNeverReleasesOldWork seeds due work for
// Home and Work, silences Work, clears the silence before any evaluation or
// dispatch, and then runs the real outbox. Clearing the toggle must not
// resurrect the cancelled backlog: Work's old warning and digest stay
// cancelled and its generation stays closed, while Home's due warning is
// still dispatched.
func TestSilenceClearedBeforeEvaluationNeverReleasesOldWork(t *testing.T) {
	f := newIntentFixture(t, nil)
	ctx := context.Background()
	work, err := f.service.CreateNamedProfile(ctx, 42, profile.Work, profile.Scope{
		Region: "mykolaiv", Operator: "obl", Queue: "1.3",
	})
	if err != nil {
		t.Fatalf("create work profile: %v", err)
	}

	start := intentTestNow.Add(time.Hour)
	end := start.Add(time.Hour)
	for _, seed := range []struct {
		id        string
		profileID string
	}{
		{"pw-home", f.profileID},
		{"pw-work", work.ID},
	} {
		f.insertIntent(t, storedIntent{
			id: seed.id, dedupKey: "pw|" + seed.profileID + "|due", profileID: seed.profileID,
			kind: string(alert.KindPrewarning), payload: prewarningPayload(seed.profileID, start, end),
			state: string(alert.StatePending), notBefore: intentTestNow.Add(-time.Minute), expiresAt: end,
		})
		f.insertDelivery(t, "delivery-"+seed.id, seed.id, 42, "pending")
	}
	homeDigest, homeDigestDelivery := seedDigestWork(t, f, f.profileID, "home")
	workDigest, workDigestDelivery := seedDigestWork(t, f, work.ID, "work")

	deadline := intentTestNow.Add(20 * time.Minute).Format(time.RFC3339)
	insertChangeGeneration(t, f.db, f.profileID, "2026-11-17", "open", "", deadline)
	insertChangeGeneration(t, f.db, work.ID, "2026-11-17", "open", "", deadline)

	applyInteractiveTx(t, f, profile.InteractiveChange{
		Kind: profile.InteractiveSilence, Profile: profile.Work, Silent: true,
	})
	applyInteractiveTx(t, f, profile.InteractiveChange{
		Kind: profile.InteractiveSilence, Profile: profile.Work, Silent: false,
	})

	// The toggle is cleared, yet the silenced profile's cancellation and
	// closed generation survive: enabling notifications is not a resend.
	for _, state := range []struct {
		name string
		got  string
		want string
	}{
		{"work intent", f.intentState(t, "pw-work"), string(alert.StateCancelled)},
		{"work digest", f.intentState(t, workDigest), string(alert.StateCancelled)},
		{"work delivery", f.deliveryState(t, "delivery-pw-work"), "cancelled"},
		{"work digest delivery", f.deliveryState(t, workDigestDelivery), "cancelled"},
		{"home intent", f.intentState(t, "pw-home"), string(alert.StatePending)},
		{"home digest", f.intentState(t, homeDigest), string(alert.StatePending)},
		{"home delivery", f.deliveryState(t, "delivery-pw-home"), "pending"},
		{"home digest delivery", f.deliveryState(t, homeDigestDelivery), "pending"},
	} {
		if state.got != state.want {
			t.Errorf("%s state = %q, want %q", state.name, state.got, state.want)
		}
	}
	if state, reason := generationState(t, f.db, work.ID, "2026-11-17"); state != "closed" || reason.String != "settings_off" {
		t.Errorf("work batch = %s/%q, want closed/settings_off", state, reason.String)
	}
	if state, reason := generationState(t, f.db, f.profileID, "2026-11-17"); state != "open" || reason.Valid {
		t.Errorf("home batch = %s/%v, want open and eligible", state, reason)
	}
	if got := f.count(t, `SELECT COUNT(*) FROM intents WHERE user_id=42 AND profile_id=? AND state='pending'`, work.ID); got != 0 {
		t.Fatalf("pending work intents = %d, want the cancelled backlog never reopened", got)
	}

	// A real dispatch pass must send only Home's due warning; the cleared
	// silence never exposes Work's cancelled rows to the outbox.
	sender := &countingSender{}
	outbox, err := delivery.NewOutbox(f.db, delivery.Options{
		Clock:      f.clock,
		Sender:     sender,
		Recipients: alwaysRecipient{},
	})
	if err != nil {
		t.Fatalf("new outbox: %v", err)
	}
	batch, err := outbox.ProcessOnce(ctx)
	if err != nil {
		t.Fatalf("dispatch pass: %v", err)
	}
	if batch.Sent != 1 || sender.count() != 1 {
		t.Fatalf("dispatch sent %d messages (batch sent %d), want only Home", sender.count(), batch.Sent)
	}
	if got := f.intentState(t, "pw-home"); got != string(alert.StateSent) {
		t.Errorf("home intent state = %q after dispatch, want sent", got)
	}
	if got := f.deliveryState(t, "delivery-pw-home"); got != "sent" {
		t.Errorf("home delivery state = %q after dispatch, want sent", got)
	}
	if got := f.intentState(t, "pw-work"); got != string(alert.StateCancelled) {
		t.Errorf("work intent state = %q after dispatch, want cancelled", got)
	}
	if got := f.deliveryState(t, "delivery-pw-work"); got != "cancelled" {
		t.Errorf("work delivery state = %q after dispatch, want cancelled", got)
	}
}

func TestScopeChangeAcrossPauseBoundaryClosesOnlyEditedDigestBatch(t *testing.T) {
	f := newIntentFixture(t, nil)
	ctx := context.Background()
	work, err := f.service.CreateNamedProfile(ctx, 42, profile.Work, profile.Scope{
		Region: "mykolaiv", Operator: "obl", Queue: "1.3",
	})
	if err != nil {
		t.Fatalf("create work profile: %v", err)
	}

	var raw string
	if err := f.db.QueryRow(`SELECT applied_at FROM schema_migrations WHERE version=?`, namedProfilesMigration).Scan(&raw); err != nil {
		t.Fatalf("read migration boundary: %v", err)
	}
	boundary, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		t.Fatalf("parse boundary %q: %v", raw, err)
	}
	boundary = boundary.UTC()

	// Both pending digests end after the boundary, so neither is suppressed by
	// historical pause evidence; only the edited profile's batch may close.
	afterBoundary := boundary.Add(time.Hour).Format(time.RFC3339)
	insertChangeGeneration(t, f.db, f.profileID, "2026-11-17", "open", "", afterBoundary)
	insertChangeGeneration(t, f.db, work.ID, "2026-11-17", "open", "", afterBoundary)

	homeIntent, homeDelivery := seedPrewarningWork(t, f, f.profileID, "home")
	workIntent, workDelivery := seedPrewarningWork(t, f, work.ID, "work")
	homeDigest, homeDigestDelivery := seedDigestWork(t, f, f.profileID, "home-boundary")
	workDigest, workDigestDelivery := seedDigestWork(t, f, work.ID, "work-boundary")

	applyInteractiveTx(t, f, profile.InteractiveChange{
		Kind: profile.InteractiveQueue, Target: profile.Work, Queue: "1.2",
	})

	if state, reason := generationState(t, f.db, work.ID, "2026-11-17"); state != "closed" || reason.String != "settings_off" {
		t.Fatalf("edited work batch = %s/%q, want closed/settings_off", state, reason.String)
	}
	if state, reason := generationState(t, f.db, f.profileID, "2026-11-17"); state != "open" || reason.Valid {
		t.Fatalf("home batch = %s/%v, want open across the pause boundary", state, reason)
	}
	for _, state := range []struct {
		name string
		got  string
		want string
	}{
		{"home intent", f.intentState(t, homeIntent), string(alert.StatePending)},
		{"home digest", f.intentState(t, homeDigest), string(alert.StatePending)},
		{"work intent", f.intentState(t, workIntent), string(alert.StateCancelled)},
		{"work digest", f.intentState(t, workDigest), string(alert.StateCancelled)},
		{"home delivery", f.deliveryState(t, homeDelivery), "pending"},
		{"home digest delivery", f.deliveryState(t, homeDigestDelivery), "pending"},
		{"work delivery", f.deliveryState(t, workDelivery), "cancelled"},
		{"work digest delivery", f.deliveryState(t, workDigestDelivery), "cancelled"},
	} {
		if state.got != state.want {
			t.Errorf("%s state = %q, want %q", state.name, state.got, state.want)
		}
	}

	// The boundary keeps historical pause evidence out of new digest verdicts
	// and silence never becomes member-level pause state.
	beforeBoundary, err := policyAsOf(ctx, f.db, 42, boundary.Add(-time.Second))
	if err != nil {
		t.Fatalf("policy before boundary: %v", err)
	}
	if beforeBoundary.PauseCovered {
		t.Fatalf("pause covered before boundary: %+v", beforeBoundary)
	}
	atBoundary, err := policyAsOf(ctx, f.db, 42, boundary)
	if err != nil {
		t.Fatalf("policy at boundary: %v", err)
	}
	if !atBoundary.PauseCovered || atBoundary.PauseActive {
		t.Fatalf("pause verdict at boundary = %+v, want covered and inactive", atBoundary)
	}
	if reason, suppressed := atBoundary.Suppression(); suppressed {
		t.Fatalf("boundary deadline suppressed as %q, want eligibility decided by quiet hours", reason)
	}
}

func TestSharedSettingWriteReevaluatesEveryProfileWithoutCancellingWork(t *testing.T) {
	f := newIntentFixture(t, nil)
	ctx := context.Background()
	work, err := f.service.CreateNamedProfile(ctx, 42, profile.Work, profile.Scope{
		Region: "mykolaiv", Operator: "obl", Queue: "1.3",
	})
	if err != nil {
		t.Fatalf("create work profile: %v", err)
	}

	homeIntent, homeDelivery := seedPrewarningWork(t, f, f.profileID, "home")
	workIntent, workDelivery := seedPrewarningWork(t, f, work.ID, "work")
	homeDigest, homeDigestDelivery := seedDigestWork(t, f, f.profileID, "home")
	workDigest, workDigestDelivery := seedDigestWork(t, f, work.ID, "work")

	deadline := intentTestNow.Add(20 * time.Minute).Format(time.RFC3339)
	insertChangeGeneration(t, f.db, f.profileID, "2026-11-17", "open", "", deadline)
	insertChangeGeneration(t, f.db, work.ID, "2026-11-17", "open", "", deadline)
	digestNotBefore := f.intentNotBefore(t, homeDigest)

	applyInteractiveTx(t, f, profile.InteractiveChange{Kind: profile.InteractiveLead, LeadMinutes: 30})

	wantLead := intentTestNow.Add(30 * time.Minute).UTC().Format(time.RFC3339)
	for _, id := range []string{homeIntent, workIntent} {
		if got := f.intentNotBefore(t, id); got != wantLead {
			t.Errorf("prewarning %s not_before = %q, want the shared %q", id, got, wantLead)
		}
	}
	if got := f.intentNotBefore(t, homeDigest); got != digestNotBefore {
		t.Errorf("digest not_before = %q, want the unchanged fixed deadline %q", got, digestNotBefore)
	}
	for _, state := range []struct {
		name string
		got  string
		want string
	}{
		{"home intent", f.intentState(t, homeIntent), string(alert.StatePending)},
		{"work intent", f.intentState(t, workIntent), string(alert.StatePending)},
		{"home digest", f.intentState(t, homeDigest), string(alert.StatePending)},
		{"work digest", f.intentState(t, workDigest), string(alert.StatePending)},
		{"home delivery", f.deliveryState(t, homeDelivery), "pending"},
		{"work delivery", f.deliveryState(t, workDelivery), "pending"},
		{"home digest delivery", f.deliveryState(t, homeDigestDelivery), "pending"},
		{"work digest delivery", f.deliveryState(t, workDigestDelivery), "pending"},
	} {
		if state.got != state.want {
			t.Errorf("%s state = %q, want %q", state.name, state.got, state.want)
		}
	}
	for _, profileID := range []string{f.profileID, work.ID} {
		if state, reason := generationState(t, f.db, profileID, "2026-11-17"); state != "open" || reason.Valid {
			t.Errorf("digest batch %s = %s/%v, want open after a shared lead change", profileID, state, reason)
		}
	}
	home, err := f.service.ActiveProfileByName(ctx, 42, profile.Home)
	if err != nil {
		t.Fatalf("load home: %v", err)
	}
	edited, err := f.service.ActiveProfileByName(ctx, 42, profile.Work)
	if err != nil {
		t.Fatalf("load work: %v", err)
	}
	if home.LeadMinutes != 30 || edited.LeadMinutes != 30 {
		t.Fatalf("lead = home:%d work:%d, want the shared 30", home.LeadMinutes, edited.LeadMinutes)
	}
}
