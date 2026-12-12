package app

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/clock"
)

// startupOrderFixture seeds one cutover-pending database for the startup
// ordering tests: a legacy in-flight attempt, a due pre-cutover message with
// unreadable provenance, and a due active-source message. Triggers record
// each ordering-relevant transition inside the database itself, so tests
// observe the sequence instead of inferring it from postconditions.
type startupOrderFixture struct {
	t    *testing.T
	db   *sql.DB
	pipe *Pipeline
	fake *fakeTransport
}

func newStartupOrderFixture(t *testing.T) *startupOrderFixture {
	t.Helper()
	cfg := pipelineConfig(t)
	db := openTestDB(t, cfg)
	now := time.Date(2026, 11, 23, 5, 20, 0, 0, time.UTC)
	stamp := formatTime(now)
	f := &startupOrderFixture{t: t, db: db}

	// The database records each ordering-relevant transition itself.
	f.exec(`CREATE TABLE startup_order_log(id INTEGER PRIMARY KEY AUTOINCREMENT, step TEXT NOT NULL)`)
	f.exec(`CREATE TRIGGER log_activation AFTER INSERT ON source_activation
BEGIN INSERT INTO startup_order_log(step) VALUES('activation'); END`)
	f.exec(`CREATE TRIGGER log_recovery AFTER UPDATE OF state ON deliveries
WHEN OLD.state='in_flight' AND NEW.state='uncertain'
BEGIN INSERT INTO startup_order_log(step) VALUES('recovery'); END`)
	f.exec(`CREATE TRIGGER log_dispatch AFTER UPDATE OF state ON deliveries
WHEN OLD.state='pending' AND NEW.state='in_flight'
BEGIN INSERT INTO startup_order_log(step) VALUES('dispatch'); END`)

	// Construction seeds the declared queue catalogue the profile foreign key
	// references; it records no source activation of its own, so the cutover
	// below is still pending.
	fake := &fakeTransport{t: t, pages: miyinvertorFixtures(t)}
	f.pipe = buildTestPipeline(t, cfg, db, fake, clock.NewFakeClock(now))
	f.fake = fake

	f.exec(`INSERT INTO users(id,chat_id,display_name,created_at,updated_at) VALUES(4242,777000,'Ordering',?,?)`, stamp, stamp)
	f.exec(`INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,created_at,updated_at)
VALUES('profile-4242',4242,'mykolaiv','mykolaivoblenergo','1.1',?,?)`, stamp, stamp)

	// A pre-migration attempt left in flight by a stopped process: its legacy
	// recovery must complete before activation commits or dispatch starts.
	// Foreign keys are enforced, so the parent intent is written before the
	// delivery row that references it.
	payload := `{"text":"legacy in flight","requires_fresh_schedule":false,"quiet":"suppress"}`
	f.exec(`INSERT INTO intents(id,dedup_key,user_id,profile_id,kind,payload,state,not_before,expires_at,created_at,updated_at)
VALUES('legacy-inflight','legacy-inflight-key',4242,'profile-4242','prewarning',?,'processing',?,?,?,?)`,
		payload, stamp, formatTime(now.Add(time.Hour)), stamp, stamp)
	f.exec(`INSERT INTO deliveries(id,intent_id,user_id,chat_id,state,created_at,updated_at)
VALUES('delivery-legacy-inflight','legacy-inflight',4242,777000,'in_flight',?,?)`, stamp, stamp)

	// A due pre-cutover message with unreadable provenance (source_id=''):
	// activation must cancel it before any claim can send it.
	seedQueuedMessage(t, db, "legacy-due", "legacy-due-key", "prewarning",
		"legacy due copy", now.Add(-time.Minute), now.Add(time.Hour))

	// A due active-source message: it must be dispatched, and only after the
	// recovery and activation steps above.
	seedQueuedMessage(t, db, "fresh-due", "fresh-due-key", "prewarning",
		"fresh copy", now.Add(-time.Minute), now.Add(time.Hour))
	f.exec(`UPDATE intents SET source_id='miyinvertor', source_epoch=1 WHERE id='fresh-due'`)

	return f
}

func (f *startupOrderFixture) exec(query string, args ...any) {
	f.t.Helper()
	if _, err := f.db.ExecContext(context.Background(), query, args...); err != nil {
		f.t.Fatalf("exec %q: %v", query, err)
	}
}

// steps returns the ordering-relevant transitions the database recorded, in
// the order they committed.
func (f *startupOrderFixture) steps() []string {
	f.t.Helper()
	rows, err := f.db.QueryContext(context.Background(), `SELECT step FROM startup_order_log ORDER BY id`)
	if err != nil {
		f.t.Fatalf("read startup order: %v", err)
	}
	defer rows.Close()
	var steps []string
	for rows.Next() {
		var step string
		if err := rows.Scan(&step); err != nil {
			f.t.Fatalf("scan startup order: %v", err)
		}
		steps = append(steps, step)
	}
	if err := rows.Err(); err != nil {
		f.t.Fatalf("iterate startup order: %v", err)
	}
	return steps
}

func (f *startupOrderFixture) wantSteps(want string) {
	f.t.Helper()
	if got := strings.Join(f.steps(), ","); got != want {
		f.t.Fatalf("startup order = %q, want %q", got, want)
	}
}

func (f *startupOrderFixture) wantIntentState(id, want string) {
	f.t.Helper()
	var got string
	if err := f.db.QueryRowContext(context.Background(),
		`SELECT state FROM intents WHERE id=?`, id).Scan(&got); err != nil {
		f.t.Fatalf("read intent %s state: %v", id, err)
	}
	if got != want {
		f.t.Errorf("intent %s state = %s, want %s", id, got, want)
	}
}

func (f *startupOrderFixture) wantDeliveryState(id, want string) {
	f.t.Helper()
	var got string
	if err := f.db.QueryRowContext(context.Background(),
		`SELECT state FROM deliveries WHERE id=?`, id).Scan(&got); err != nil {
		f.t.Fatalf("read delivery %s state: %v", id, err)
	}
	if got != want {
		f.t.Errorf("delivery %s state = %s, want %s", id, got, want)
	}
}

func (f *startupOrderFixture) wantNoSends() {
	f.t.Helper()
	if sends := f.fake.sent(); len(sends) != 0 {
		f.t.Fatalf("sendMessage calls = %d, want none (%+v)", len(sends), sends)
	}
}

// TestDeliverRunsLegacyRecoveryAndActivationBeforeDispatch pins the startup
// ordering the source cutover depends on. One Deliver pass must first recover
// pre-migration in-flight work, then commit the source activation transaction,
// and only then claim any dispatch: dispatching earlier could send a
// previous-source or unreadable-provenance message that activation cancels,
// and running activation's recovery later would race a live send. The exact
// sequence also distinguishes recovery-before-activation from the reverse,
// which would log activation,recovery,dispatch.
func TestDeliverRunsLegacyRecoveryAndActivationBeforeDispatch(t *testing.T) {
	f := newStartupOrderFixture(t)

	if err := f.pipe.Deliver(context.Background()); err != nil {
		t.Fatalf("deliver: %v", err)
	}

	f.wantSteps("recovery,activation,dispatch")

	// The legacy in-flight attempt is terminal uncertain, never replayed.
	f.wantIntentState("legacy-inflight", "uncertain")
	f.wantDeliveryState("delivery-legacy-inflight", "uncertain")

	// The due pre-cutover message was cancelled by activation, not sent.
	f.wantIntentState("legacy-due", "cancelled")

	// Only the active-source message went out, after both startup steps.
	f.wantIntentState("fresh-due", "sent")
	sends := f.fake.sent()
	if len(sends) != 1 {
		t.Fatalf("sendMessage calls = %d, want 1 (%+v)", len(sends), sends)
	}
	if sends[0].text != "fresh copy" {
		t.Errorf("sent text = %q, want %q", sends[0].text, "fresh copy")
	}
}

// TestDeliverBlocksActivationAndDispatchWhenRecoveryFails pins the first
// failure boundary: legacy recovery runs before the activation transaction,
// so a recovery failure must leave activation unattempted and dispatch
// untouched. A reversed order would already have committed activation before
// hitting the same failure, which the empty activation table disproves.
func TestDeliverBlocksActivationAndDispatchWhenRecoveryFails(t *testing.T) {
	f := newStartupOrderFixture(t)
	// Fail exactly at the recovery state transition, inside the recovery
	// transaction, so nothing it writes can commit.
	f.exec(`CREATE TRIGGER fail_recovery BEFORE UPDATE OF state ON deliveries
WHEN OLD.state='in_flight' AND NEW.state='uncertain'
BEGIN SELECT RAISE(ABORT, 'injected recovery failure'); END`)

	err := f.pipe.Deliver(context.Background())
	if err == nil {
		t.Fatal("deliver succeeded, want injected recovery failure")
	}
	if !strings.Contains(err.Error(), "recover legacy in-flight work before activation") {
		t.Fatalf("deliver error = %v, want recovery-step failure", err)
	}

	f.wantSteps("")
	if got := countRows(t, f.db, `SELECT COUNT(*) FROM source_activation`); got != 0 {
		t.Errorf("source activation rows = %d, want 0", got)
	}

	// Nothing recovered, nothing cancelled, nothing dispatched.
	f.wantIntentState("legacy-inflight", "processing")
	f.wantDeliveryState("delivery-legacy-inflight", "in_flight")
	f.wantIntentState("legacy-due", "pending")
	f.wantIntentState("fresh-due", "pending")
	f.wantNoSends()
}

// TestDeliverBlocksDispatchWhenActivationFails pins the second failure
// boundary: dispatch may start only after the activation transaction has
// committed. Recovery must have committed first and must survive the failed
// activation — only the activation transaction's own writes, including its
// log row, roll back — and no claim may reach the transport while the cutover
// is still pending.
func TestDeliverBlocksDispatchWhenActivationFails(t *testing.T) {
	f := newStartupOrderFixture(t)
	// Fail inside the activation transaction, after it started rewriting
	// intents, so the epoch write and the activation log row roll back with
	// the rest of the cutover.
	f.exec(`CREATE TRIGGER fail_activation BEFORE UPDATE ON intents
WHEN OLD.state='pending' AND NEW.state='cancelled'
BEGIN SELECT RAISE(ABORT, 'injected activation failure'); END`)

	err := f.pipe.Deliver(context.Background())
	if err == nil {
		t.Fatal("deliver succeeded, want injected cleanup failure")
	}
	if !strings.Contains(err.Error(), "cancel stale activation intent") {
		t.Fatalf("deliver error = %v, want bounded activation cleanup failure", err)
	}

	// The switch and its startup step commit before the bounded cleanup, which
	// is retried from the durable activation marker.
	f.wantSteps("recovery,activation")
	// The switch rows survive the failed chunk for that retry.
	if got := countRows(t, f.db, `SELECT COUNT(*) FROM source_activation`); got == 0 {
		t.Error("source activation rows = 0, want the committed switch retained for cleanup retry")
	}

	f.wantIntentState("legacy-inflight", "uncertain")
	f.wantDeliveryState("delivery-legacy-inflight", "uncertain")
	// The failed cleanup chunk rolled back; its intents stay pending for the
	// next reconciliation pass.
	f.wantIntentState("legacy-due", "pending")
	f.wantIntentState("fresh-due", "pending")
	f.wantNoSends()
}
