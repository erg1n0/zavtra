package app

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/clock"
	"energy-mk/internal/config"
	"energy-mk/internal/identity"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/store"
)

// gateFixture owns one migrated database plus the serving pipeline built over
// it. Construction seeds the catalogue but performs no source activation, so
// each test controls the activation state the pipeline starts from.
type gateFixture struct {
	t    *testing.T
	db   *sql.DB
	now  *clock.FakeClock
	pipe *Pipeline
}

const (
	gateUserID    = int64(4242)
	gateChatID    = int64(777000)
	gateProfileID = "profile-4242"
	gateStamp     = "2026-11-23T02:00:00Z"
)

func newGateFixture(t *testing.T) *gateFixture {
	t.Helper()
	cfg := config.Config{
		DBPath:           filepath.Join(t.TempDir(), "gate.db"),
		TelegramBotToken: "123:gate-token",
		ScheduleSource:   config.ScheduleSourceMiyinvertor,
	}
	db := openGateDB(t, cfg.DBPath)
	now := clock.NewFakeClock(time.Date(2026, 11, 23, 5, 20, 0, 0, time.UTC))
	pipe, err := NewPipeline(context.Background(), PipelineDeps{Config: cfg, DB: db, Clock: now})
	if err != nil {
		t.Fatalf("build pipeline: %v", err)
	}
	f := &gateFixture{t: t, db: db, now: now, pipe: pipe}
	f.seedRecipient()
	return f
}

func openGateDB(t *testing.T, path string) *sql.DB {
	t.Helper()
	db, err := store.Open(context.Background(), path)
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func (f *gateFixture) exec(query string, args ...any) {
	f.t.Helper()
	if _, err := f.db.ExecContext(context.Background(), query, args...); err != nil {
		f.t.Fatalf("exec %q: %v", query, err)
	}
}

func (f *gateFixture) seedRecipient() {
	f.t.Helper()
	f.exec(`INSERT INTO users(id,chat_id,display_name,created_at,updated_at) VALUES (?,?,?,?,?)`,
		gateUserID, gateChatID, "Gate", gateStamp, gateStamp)
	f.exec(`INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,created_at,updated_at)
VALUES (?,?,?,?,?,?,?)`,
		gateProfileID, gateUserID, "mykolaiv", "mykolaivoblenergo", "1.1", gateStamp, gateStamp)
}

func (f *gateFixture) activate(source string, epoch int64) {
	f.t.Helper()
	f.exec(`INSERT INTO source_activation(id,source_id,activated_at,epoch) VALUES (1,?,?,?)
ON CONFLICT(id) DO UPDATE SET source_id=excluded.source_id, activated_at=excluded.activated_at, epoch=excluded.epoch`,
		source, gateStamp, epoch)
}

// seedIntent writes one intent row in the given state, optionally with a
// committed send start and a blocking intent reference.
func (f *gateFixture) seedIntent(id, source, subject, state string, sendStarted bool, blocking string) {
	f.t.Helper()
	var started any
	if sendStarted {
		started = gateStamp
	}
	var blocker any
	if blocking != "" {
		blocker = blocking
	}
	f.exec(`INSERT INTO intents (id,dedup_key,user_id,profile_id,kind,payload,payload_hash,state,
 not_before,expires_at,created_at,updated_at,source_id,source_epoch,semantic_subject,send_started_at,blocking_intent_id)
VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		id, id, gateUserID, gateProfileID, string(alert.KindStart),
		`{"kind":"start","profile_id":"`+gateProfileID+`","text":"seed"}`,
		"hash", state, gateStamp, "2026-11-24T02:00:00Z", gateStamp, gateStamp,
		source, 1, subject, started, blocker)
	delivery := "pending"
	if state == "sending" {
		delivery = "in_flight"
	}
	f.exec(`INSERT INTO deliveries (id,intent_id,user_id,chat_id,state,created_at,updated_at)
VALUES (?,?,?,?,?,?,?)`, "delivery-"+id, id, gateUserID, gateChatID, delivery, gateStamp, gateStamp)
}

func (f *gateFixture) intents() *alertIntents {
	return &alertIntents{db: f.db, clock: f.now}
}

func gateCandidate(dedupKey, source, subject string) alert.Intent {
	now := time.Date(2026, 11, 23, 5, 20, 0, 0, time.UTC)
	return alert.Intent{
		ID:              "intent-" + dedupKey,
		DedupKey:        dedupKey,
		UserID:          identity.UserID(gateUserID),
		ProfileID:       gateProfileID,
		Kind:            alert.KindStart,
		Payload:         []byte(`{"kind":"start","profile_id":"` + gateProfileID + `","text":"candidate"}`),
		PayloadHash:     "hash",
		State:           alert.State("pending"),
		NotBefore:       now,
		ExpiresAt:       now.Add(24 * time.Hour),
		CreatedAt:       now,
		UpdatedAt:       now,
		Source:          model.SourceID(source),
		SemanticSubject: subject,
	}
}

func (f *gateFixture) intentState(dedupKey string) (state string, epoch int64, blocking string, sentStart bool) {
	f.t.Helper()
	var (
		blocker sql.NullString
		started sql.NullString
	)
	err := f.db.QueryRowContext(context.Background(), `
SELECT state, source_epoch, blocking_intent_id, send_started_at FROM intents WHERE dedup_key = ?`, dedupKey).
		Scan(&state, &epoch, &blocker, &started)
	if err != nil {
		f.t.Fatalf("load intent %s: %v", dedupKey, err)
	}
	return state, epoch, blocker.String, started.Valid
}

func (f *gateFixture) count(query string, args ...any) int {
	f.t.Helper()
	var value int
	if err := f.db.QueryRowContext(context.Background(), query, args...).Scan(&value); err != nil {
		f.t.Fatalf("count %q: %v", query, err)
	}
	return value
}

// TestAlertIntentGateSuppressesAcceptedDuplicates proves a candidate from the
// new source is never stored when another source already delivered, or may
// have delivered, the same semantic subject.
func TestAlertIntentGateSuppressesAcceptedDuplicates(t *testing.T) {
	for _, blockerState := range []string{"sent", "uncertain"} {
		t.Run(blockerState, func(t *testing.T) {
			f := newGateFixture(t)
			f.activate("ranok", 1)
			const subject = "start-1.1-2026-11-23T07:30"
			f.seedIntent("ranok-"+blockerState, "ranok", subject, blockerState, true, "")

			created, err := f.intents().Insert(context.Background(), gateCandidate("candidate", "miyinvertor", subject))
			if err != nil {
				t.Fatalf("insert candidate: %v", err)
			}
			if created {
				t.Fatalf("duplicate of a %s intent was stored, want suppression", blockerState)
			}
			if got := f.count(`SELECT COUNT(*) FROM intents WHERE dedup_key = 'candidate'`); got != 0 {
				t.Errorf("candidate intent rows = %d, want 0", got)
			}
			if got := f.count(`SELECT COUNT(*) FROM deliveries WHERE intent_id = 'intent-candidate'`); got != 0 {
				t.Errorf("candidate delivery rows = %d, want 0", got)
			}
		})
	}
}

// TestAlertIntentGateHoldsDuplicateWhileSendStarted proves an unresolved
// previous-source send puts the new candidate in a non-dispatchable held state
// that records its blocker instead of being sent or dropped.
func TestAlertIntentGateHoldsDuplicateWhileSendStarted(t *testing.T) {
	f := newGateFixture(t)
	f.activate("ranok", 1)
	const subject = "start-1.1-2026-11-23T07:30"
	f.seedIntent("ranok-sending", "ranok", subject, "sending", true, "")

	created, err := f.intents().Insert(context.Background(), gateCandidate("candidate", "miyinvertor", subject))
	if err != nil {
		t.Fatalf("insert candidate: %v", err)
	}
	if !created {
		t.Fatal("candidate was suppressed, want held persistence")
	}
	state, epoch, blocking, _ := f.intentState("candidate")
	if state != string(intentStateHeld) {
		t.Errorf("candidate state = %q, want %q", state, intentStateHeld)
	}
	if blocking != "ranok-sending" {
		t.Errorf("candidate blocking intent = %q, want ranok-sending", blocking)
	}
	if epoch != 1 {
		t.Errorf("candidate source epoch = %d, want 1", epoch)
	}
	if got := f.count(`SELECT COUNT(*) FROM deliveries WHERE intent_id = 'intent-candidate' AND state = 'pending'`); got != 1 {
		t.Errorf("candidate pending deliveries = %d, want 1", got)
	}
	pending, err := f.intents().Pending(context.Background(), identity.UserID(gateUserID))
	if err != nil {
		t.Fatalf("list pending intents: %v", err)
	}
	for _, intent := range pending {
		if intent.DedupKey == "candidate" {
			t.Fatal("held candidate was listed as pending and could be dispatched")
		}
	}
	// Dispatch claims only deliveries whose intent is still pending, so the
	// held row's pending delivery is unclaimable.
	if got := f.count(`
SELECT COUNT(*) FROM deliveries d JOIN intents i ON i.id = d.intent_id
WHERE d.state = 'pending' AND i.state = 'pending'`); got != 0 {
		t.Errorf("claimable deliveries = %d, want 0", got)
	}
}

// TestAlertIntentGateAllowsIntentAfterTerminalBlocker proves only an accepted
// or unresolved outcome suppresses the new source; a terminal non-delivery
// leaves the subject free for a normal pending intent.
func TestAlertIntentGateAllowsIntentAfterTerminalBlocker(t *testing.T) {
	for _, blockerState := range []string{"cancelled", "failed", "expired", "skipped", "blocked"} {
		t.Run(blockerState, func(t *testing.T) {
			f := newGateFixture(t)
			f.activate("ranok", 1)
			const subject = "start-1.1-2026-11-23T07:30"
			f.seedIntent("ranok-"+blockerState, "ranok", subject, blockerState, false, "")

			created, err := f.intents().Insert(context.Background(), gateCandidate("candidate", "miyinvertor", subject))
			if err != nil {
				t.Fatalf("insert candidate: %v", err)
			}
			if !created {
				t.Fatalf("candidate was suppressed by a %s intent", blockerState)
			}
			state, _, blocking, _ := f.intentState("candidate")
			if state != "pending" {
				t.Errorf("candidate state = %q, want pending", state)
			}
			if blocking != "" {
				t.Errorf("candidate blocking intent = %q, want none", blocking)
			}
			pending, err := f.intents().Pending(context.Background(), identity.UserID(gateUserID))
			if err != nil {
				t.Fatalf("list pending intents: %v", err)
			}
			found := false
			for _, intent := range pending {
				if intent.DedupKey == "candidate" {
					found = true
					if intent.Source != model.SourceID("miyinvertor") {
						t.Errorf("pending candidate source = %q, want miyinvertor", intent.Source)
					}
				}
			}
			if !found {
				t.Fatal("pending candidate missing from Pending result")
			}
		})
	}
}

// TestAlertIntentGateRecordsActivationEpoch proves every inserted intent
// records the activation epoch current in the same transaction.
func TestAlertIntentGateRecordsActivationEpoch(t *testing.T) {
	f := newGateFixture(t)
	const subject = "start-1.1-2026-11-23T07:30"

	created, err := f.intents().Insert(context.Background(), gateCandidate("no-activation", "miyinvertor", subject))
	if err != nil {
		t.Fatalf("insert unactivated candidate: %v", err)
	}
	if !created {
		t.Fatal("unactivated candidate was not stored")
	}
	if _, epoch, _, _ := f.intentState("no-activation"); epoch != 0 {
		t.Errorf("epoch before activation = %d, want 0", epoch)
	}

	f.activate("miyinvertor", 11)
	created, err = f.intents().Insert(context.Background(), gateCandidate("after-activation", "miyinvertor", subject))
	if err != nil {
		t.Fatalf("insert activated candidate: %v", err)
	}
	if !created {
		t.Fatal("activated candidate was not stored")
	}
	if _, epoch, _, _ := f.intentState("after-activation"); epoch != 11 {
		t.Errorf("epoch after activation = %d, want 11", epoch)
	}
}

// TestPipelineStartupActivationPersistsEpoch covers the first scheduling cycle
// after the source cutover: it commits the activation, cancels previous-source
// work without a committed send start, recovers the dead process's in-flight
// send as uncertain, suppresses the held duplicate behind it, persists the
// epoch, and is idempotent for a second process.
func TestPipelineStartupActivationPersistsEpoch(t *testing.T) {
	f := newGateFixture(t)
	f.activate("ranok", 1)
	const subject = "start-1.1-2026-11-23T07:30"
	f.seedIntent("ranok-pending", "ranok", subject, "pending", false, "")
	f.seedIntent("ranok-sending", "ranok", subject, "sending", true, "")
	f.seedIntent("held-candidate", "miyinvertor", subject, string(intentStateHeld), false, "ranok-sending")

	// Construction alone must not cut over; the first scheduling cycle does.
	if got := f.count(`SELECT epoch FROM source_activation WHERE id = 1`); got != 1 {
		t.Fatalf("epoch after construction = %d, want 1", got)
	}
	if err := f.pipe.Evaluate(context.Background()); err != nil {
		t.Fatalf("first evaluation: %v", err)
	}

	var source string
	var epoch int64
	if err := f.db.QueryRowContext(context.Background(), `
SELECT source_id, epoch FROM source_activation WHERE id = 1`).Scan(&source, &epoch); err != nil {
		t.Fatalf("load activation: %v", err)
	}
	if source != "miyinvertor" || epoch != 2 {
		t.Fatalf("activation = %s epoch %d, want miyinvertor epoch 2", source, epoch)
	}

	if state, _, _, _ := f.intentState("ranok-pending"); state != "cancelled" {
		t.Errorf("previous-source pending intent state = %q, want cancelled", state)
	}
	if got := f.count(`SELECT COUNT(*) FROM deliveries WHERE intent_id = 'ranok-pending' AND state = 'cancelled'`); got != 1 {
		t.Errorf("previous-source pending delivery cancelled rows = %d, want 1", got)
	}
	// The in-flight send of the dead previous process is recovered as
	// uncertain: delivery may have happened, so it is never retried.
	if state, _, _, started := f.intentState("ranok-sending"); state != "uncertain" || !started {
		t.Errorf("recovered previous-source send = (%q, started=%t), want (uncertain, true)", state, started)
	}
	if got := f.count(`SELECT COUNT(*) FROM deliveries WHERE intent_id = 'ranok-sending' AND state = 'uncertain'`); got != 1 {
		t.Errorf("recovered previous-source delivery uncertain rows = %d, want 1", got)
	}
	// An uncertain outcome may have delivered the subject, so the held
	// duplicate is suppressed instead of released or sent.
	if state, _, blocking, _ := f.intentState("held-candidate"); state != "skipped" || blocking != "ranok-sending" {
		t.Errorf("held candidate = (%q, blocker=%q), want (skipped, ranok-sending)", state, blocking)
	}
	if got := f.count(`SELECT COUNT(*) FROM deliveries WHERE intent_id = 'held-candidate' AND state = 'skipped'`); got != 1 {
		t.Errorf("held candidate skipped deliveries = %d, want 1", got)
	}

	// A second process over the same database must find the activation current.
	second, err := NewPipeline(context.Background(), PipelineDeps{
		Config: config.Config{
			DBPath:           f.pipe.cfg.DBPath,
			TelegramBotToken: "123:gate-token",
			ScheduleSource:   config.ScheduleSourceMiyinvertor,
		},
		DB:    f.db,
		Clock: f.now,
	})
	if err != nil {
		t.Fatalf("build second pipeline: %v", err)
	}
	if err := second.Evaluate(context.Background()); err != nil {
		t.Fatalf("second evaluation: %v", err)
	}
	if err := f.db.QueryRowContext(context.Background(), `
SELECT epoch FROM source_activation WHERE id = 1`).Scan(&epoch); err != nil {
		t.Fatalf("reload activation: %v", err)
	}
	if epoch != 2 {
		t.Errorf("epoch after second startup = %d, want 2", epoch)
	}

	created, err := f.intents().Insert(context.Background(), gateCandidate("after-startup", "miyinvertor", "start-1.1-2026-11-23T09:00"))
	if err != nil {
		t.Fatalf("insert after startup: %v", err)
	}
	if !created {
		t.Fatal("intent after startup was not stored")
	}
	if _, recorded, _, _ := f.intentState("after-startup"); recorded != 2 {
		t.Errorf("recorded epoch = %d, want 2", recorded)
	}
}

// TestAlertIntentGateRevivesUndeliveredKey proves a key whose previous attempt
// provably never reached the transport no longer blocks a later eligible
// intent: the row is revived with the new content and a fresh pending delivery
// instead of a second row being created.
func TestAlertIntentGateRevivesUndeliveredKey(t *testing.T) {
	for _, state := range []string{"cancelled", "expired", "skipped"} {
		t.Run(state, func(t *testing.T) {
			f := newGateFixture(t)
			f.activate("miyinvertor", 4)
			const subject = "start-1.1-2026-11-23T07:30"
			f.seedIntent("same-key", "miyinvertor", subject, state, false, "")
			f.exec(`UPDATE deliveries SET state='cancelled', claimed_by='old-worker',
claimed_until=?, next_attempt_at=?, telegram_message_id=42, sent_at=?
WHERE intent_id='same-key'`, gateStamp, gateStamp, gateStamp)

			exists, err := f.intents().Exists(context.Background(), "same-key")
			if err != nil {
				t.Fatalf("check key: %v", err)
			}
			if exists {
				t.Fatalf("%s key still reserved", state)
			}
			created, err := f.intents().Insert(context.Background(), gateCandidate("same-key", "miyinvertor", subject))
			if err != nil {
				t.Fatalf("insert candidate: %v", err)
			}
			if !created {
				t.Fatalf("undelivered %s key blocked a later eligible intent", state)
			}
			intentState, epoch, blocking, started := f.intentState("same-key")
			if intentState != "pending" || blocking != "" || started {
				t.Errorf("revived intent = (%q, blocker=%q, started=%v), want pending/none/false", intentState, blocking, started)
			}
			if epoch != 4 {
				t.Errorf("revived epoch = %d, want 4", epoch)
			}
			if got := f.count(`SELECT COUNT(*) FROM intents`); got != 1 {
				t.Errorf("intent rows = %d, want the single revived row", got)
			}
			if got := f.count(`SELECT COUNT(*) FROM intents WHERE dedup_key='same-key' AND payload LIKE '%candidate%'`); got != 1 {
				t.Errorf("revived payload rows = %d, want the candidate content", got)
			}
			if got := f.count(`SELECT COUNT(*) FROM deliveries WHERE intent_id='same-key'
AND state='pending' AND claimed_by IS NULL AND claimed_until IS NULL
AND next_attempt_at IS NULL AND telegram_message_id IS NULL AND sent_at IS NULL`); got != 1 {
				t.Errorf("reset deliveries = %d, want one clean pending delivery", got)
			}
			if got := f.count(`SELECT COUNT(*) FROM deliveries`); got != 1 {
				t.Errorf("delivery rows = %d, want one", got)
			}
		})
	}
}

// TestAlertIntentGateReservesDeliveredKey proves a key whose send is pending,
// accepted, or of unknown outcome is never reused, so the duplicate can never
// be delivered under it.
func TestAlertIntentGateReservesDeliveredKey(t *testing.T) {
	for _, state := range []string{"pending", "processing", "sending", "held", "sent", "uncertain"} {
		t.Run(state, func(t *testing.T) {
			f := newGateFixture(t)
			f.activate("miyinvertor", 9)
			const subject = "start-1.1-2026-11-23T07:30"
			f.seedIntent("same-key", "miyinvertor", subject, state, true, "")

			exists, err := f.intents().Exists(context.Background(), "same-key")
			if err != nil {
				t.Fatalf("check key: %v", err)
			}
			if !exists {
				t.Fatalf("%s key reported reusable", state)
			}
			created, err := f.intents().Insert(context.Background(), gateCandidate("same-key", "miyinvertor", subject))
			if err != nil {
				t.Fatalf("insert candidate: %v", err)
			}
			if created {
				t.Fatalf("%s key was reused", state)
			}
			intentState, _, _, _ := f.intentState("same-key")
			if intentState != state {
				t.Errorf("persisted state = %q, want unchanged %q", intentState, state)
			}
			if got := f.count(`SELECT COUNT(*) FROM intents WHERE dedup_key='same-key' AND payload LIKE '%seed%'`); got != 1 {
				t.Errorf("seed payload rows = %d, want the original content", got)
			}
			if got := f.count(`SELECT COUNT(*) FROM deliveries`); got != 1 {
				t.Errorf("delivery rows = %d, want one", got)
			}
		})
	}
}

// TestAlertIntentGateWaitsForInFlightDeliveryBeforeReviving proves a key that
// activation cancelled while its delivery is still claimed by a running worker
// is not revived under that worker. The candidate is rejected until the old
// claim settles; only then does the same key revive with a clean delivery.
func TestAlertIntentGateWaitsForInFlightDeliveryBeforeReviving(t *testing.T) {
	f := newGateFixture(t)
	f.activate("miyinvertor", 5)
	const (
		key     = "in-flight-key"
		subject = "start-1.1-2026-11-23T09:00"
	)
	f.seedIntent(key, "ranok", subject, "cancelled", false, "")
	f.exec(`UPDATE deliveries SET state='in_flight', claimed_by='old-worker', claimed_until=?
WHERE intent_id=?`, gateStamp, key)
	f.exec(`INSERT INTO delivery_attempts(id,delivery_id,attempt,started_at,outcome)
VALUES (?,?,1,?,'in_flight')`, "old-attempt", "delivery-"+key, gateStamp)

	created, err := f.intents().Insert(context.Background(), gateCandidate(key, "miyinvertor", subject))
	if err != nil {
		t.Fatalf("insert candidate: %v", err)
	}
	if created {
		t.Fatal("revived a key whose delivery is still in flight")
	}
	intentState, _, _, _ := f.intentState(key)
	if intentState != "cancelled" {
		t.Errorf("intent state = %q, want cancelled while the old claim is live", intentState)
	}
	if got := f.count(`SELECT COUNT(*) FROM deliveries WHERE intent_id=? AND state='in_flight' AND claimed_by='old-worker'`, key); got != 1 {
		t.Errorf("in-flight claim rows = %d, want the old claim intact", got)
	}
	if got := f.count(`SELECT COUNT(*) FROM intents WHERE dedup_key=? AND payload LIKE '%seed%'`, key); got != 1 {
		t.Errorf("payload rows = %d, want the previous content retained", got)
	}
	if got := f.count(`SELECT COUNT(*) FROM delivery_attempts WHERE delivery_id=?`, "delivery-"+key); got != 1 {
		t.Errorf("attempt rows = %d, want the old attempt untouched", got)
	}

	// The old worker settles without a send, so the claim no longer holds the
	// key. The key may now revive, keeping the attempt ledger as history.
	f.exec(`UPDATE deliveries SET state='cancelled', claimed_by=NULL, claimed_until=NULL WHERE intent_id=?`, key)
	created, err = f.intents().Insert(context.Background(), gateCandidate(key, "miyinvertor", subject))
	if err != nil {
		t.Fatalf("insert after settlement: %v", err)
	}
	if !created {
		t.Fatal("settled key did not revive")
	}
	intentState, _, _, _ = f.intentState(key)
	if intentState != "pending" {
		t.Errorf("revived intent state = %q, want pending", intentState)
	}
	if got := f.count(`SELECT COUNT(*) FROM deliveries WHERE intent_id=? AND state='pending' AND claimed_by IS NULL`, key); got != 1 {
		t.Errorf("pending delivery rows = %d, want one", got)
	}
	if got := f.count(`SELECT COUNT(*) FROM delivery_attempts WHERE delivery_id=?`, "delivery-"+key); got != 1 {
		t.Errorf("attempt rows = %d, want the settled attempt preserved", got)
	}
}

// TestAlertIntentGateKeepsRejectedKeyReservedForSameContent proves a key the
// transport rejected stays decided for that content: re-presenting the same
// event neither revives the intent nor resets its attempt ledger, so repeated
// evaluation cannot defeat MaxAttempts or a permanent rejection.
func TestAlertIntentGateKeepsRejectedKeyReservedForSameContent(t *testing.T) {
	for _, state := range []string{"failed", "blocked"} {
		t.Run(state, func(t *testing.T) {
			f := newGateFixture(t)
			f.activate("miyinvertor", 7)
			const (
				key     = "rejected-key"
				subject = "start-1.1-2026-11-23T10:00"
			)
			f.seedIntent(key, "miyinvertor", subject, state, true, "")
			f.exec(`UPDATE deliveries SET state=? WHERE intent_id=?`, state, key)
			for attempt := 1; attempt <= 5; attempt++ {
				f.exec(`INSERT INTO delivery_attempts(id,delivery_id,attempt,started_at,finished_at,outcome,error_class)
VALUES (?,?,?,?,?,'rejected','permanent')`,
					fmt.Sprintf("attempt-%d", attempt), "delivery-"+key, attempt, gateStamp, gateStamp)
			}

			// A repeated evaluation produces the same event content.
			created, err := f.intents().Insert(context.Background(), gateCandidate(key, "miyinvertor", subject))
			if err != nil {
				t.Fatalf("insert repeated candidate: %v", err)
			}
			if created {
				t.Fatal("rejected key revived for identical content")
			}
			intentState, _, _, _ := f.intentState(key)
			if intentState != state {
				t.Errorf("intent state = %q, want unchanged %q", intentState, state)
			}
			if got := f.count(`SELECT COUNT(*) FROM delivery_attempts`); got != 5 {
				t.Errorf("attempt rows = %d, want the rejected history preserved", got)
			}

			// A content revision is a later eligible intent: the key revives
			// but keeps the attempt ledger, so the spent budget is not reset.
			revision := gateCandidate(key, "miyinvertor", subject)
			revision.Payload = []byte(`{"kind":"start","profile_id":"` + gateProfileID + `","text":"revised"}`)
			revision.PayloadHash = "revised-hash"
			created, err = f.intents().Insert(context.Background(), revision)
			if err != nil {
				t.Fatalf("insert revision: %v", err)
			}
			if !created {
				t.Fatal("content revision did not revive the key")
			}
			intentState, _, _, _ = f.intentState(key)
			if intentState != "pending" {
				t.Errorf("revised intent state = %q, want pending", intentState)
			}
			if got := f.count(`SELECT COUNT(*) FROM delivery_attempts`); got != 5 {
				t.Errorf("attempt rows after revision = %d, want the prior budget preserved", got)
			}
			if got := f.count(`SELECT COALESCE(MAX(attempt),0) FROM delivery_attempts`); got != 5 {
				t.Errorf("max attempt after revision = %d, want the budget to continue", got)
			}
			if got := f.count(`SELECT COUNT(*) FROM deliveries WHERE intent_id=? AND state='pending' AND next_attempt_at IS NULL`, key); got != 1 {
				t.Errorf("pending delivery rows = %d, want one unscheduled delivery", got)
			}
		})
	}
}

// TestAlertIntentGateReservesUnknownLegacyHash proves a rejected legacy row
// whose payload hash is empty cannot prove a content revision, so a candidate
// does not revive it.
func TestAlertIntentGateReservesUnknownLegacyHash(t *testing.T) {
	f := newGateFixture(t)
	f.activate("miyinvertor", 7)
	const (
		key     = "legacy-key"
		subject = "start-1.1-2026-11-23T11:00"
	)
	f.seedIntent(key, "miyinvertor", subject, "failed", true, "")
	f.exec(`UPDATE intents SET payload_hash='' WHERE dedup_key=?`, key)
	f.exec(`UPDATE deliveries SET state='failed' WHERE intent_id=?`, key)

	created, err := f.intents().Insert(context.Background(), gateCandidate(key, "miyinvertor", subject))
	if err != nil {
		t.Fatalf("insert candidate: %v", err)
	}
	if created {
		t.Fatal("empty legacy hash revived a rejected key")
	}
	if got := f.count(`SELECT COUNT(*) FROM intents WHERE dedup_key=? AND state='failed'`, key); got != 1 {
		t.Errorf("persisted failed rows = %d, want the key unchanged", got)
	}
}

// TestAlertIntentGateDistinguishesAlertKind proves the semantic subject is
// scoped by the alert kind: an accepted previous-source pre-warning for an
// interval must not suppress the new source's start alert for the same
// interval.
func TestAlertIntentGateDistinguishesAlertKind(t *testing.T) {
	f := newGateFixture(t)
	f.activate("ranok", 1)
	const subject = "start-1.1-2026-11-23T07:30"
	f.exec(`INSERT INTO intents (id,dedup_key,user_id,profile_id,kind,payload,payload_hash,state,
 not_before,expires_at,created_at,updated_at,source_id,source_epoch,semantic_subject)
VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		"ranok-prewarning", "ranok-prewarning", gateUserID, gateProfileID, "prewarning",
		`{"kind":"prewarning","profile_id":"`+gateProfileID+`","text":"seed"}`,
		"hash", "sent", gateStamp, "2026-11-24T02:00:00Z", gateStamp, gateStamp,
		"ranok", 1, subject)

	created, err := f.intents().Insert(context.Background(), gateCandidate("candidate-start", "miyinvertor", subject))
	if err != nil {
		t.Fatalf("insert candidate: %v", err)
	}
	if !created {
		t.Fatal("accepted pre-warning suppressed a start alert with the same interval identity")
	}
	if state, _, blocking, _ := f.intentState("candidate-start"); state != "pending" || blocking != "" {
		t.Errorf("candidate = (%q, blocker=%q), want pending with no blocker", state, blocking)
	}
}
