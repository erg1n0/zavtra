package profile_test

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/clock"
	"energy-mk/internal/profile"
)

type policyRow struct {
	kind    string
	from    string
	to      sql.NullString
	payload string
}

func policyRows(t *testing.T, db *sql.DB, userID int64, kind string) []policyRow {
	t.Helper()
	rows, err := db.Query(`
SELECT kind, effective_from, effective_to, payload FROM profile_policy_history
WHERE user_id = ? AND kind = ? ORDER BY effective_from, id`, userID, kind)
	if err != nil {
		t.Fatalf("query policy history: %v", err)
	}
	defer rows.Close()
	var history []policyRow
	for rows.Next() {
		var row policyRow
		if err := rows.Scan(&row.kind, &row.from, &row.to, &row.payload); err != nil {
			t.Fatalf("scan policy history: %v", err)
		}
		history = append(history, row)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate policy history: %v", err)
	}
	return history
}

func assertChain(t *testing.T, history []policyRow) {
	t.Helper()
	if len(history) < 2 {
		t.Fatalf("policy history = %+v, want at least two rows", history)
	}
	last := history[len(history)-1]
	if last.to.Valid {
		t.Errorf("last row is closed: %+v", last)
	}
	for i := 0; i+1 < len(history); i++ {
		if !history[i].to.Valid {
			t.Errorf("row %d is still open before the last row: %+v", i, history[i])
			continue
		}
		if history[i].to.String != history[i+1].from {
			t.Errorf("rows %d and %d are not contiguous: %q then %q", i, i+1, history[i].to.String, history[i+1].from)
		}
	}
}

func TestQuietHoursMutationsRecordEffectiveChain(t *testing.T) {
	fake := clock.NewFakeClock(time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC))
	service, db := newService(t, profile.Options{Clock: fake})
	configured(t, service, "1.1")
	ctx := context.Background()

	if _, err := service.SetQuietHours(ctx, 42, &profile.QuietHours{StartMinute: 22 * 60, EndMinute: 6 * 60}); err != nil {
		t.Fatalf("set quiet hours: %v", err)
	}
	first := fake.Now().UTC().Format(time.RFC3339)
	fake.Advance(time.Hour)
	if _, err := service.SetQuietHours(ctx, 42, nil); err != nil {
		t.Fatalf("clear quiet hours: %v", err)
	}
	second := fake.Now().UTC().Format(time.RFC3339)

	history := policyRows(t, db, 42, "quiet")
	assertChain(t, history)
	changed := history[len(history)-2]
	if changed.payload != `{"start_minute":1320,"end_minute":360}` {
		t.Errorf("changed payload = %s, want the overnight window", changed.payload)
	}
	if changed.from != first || changed.to.String != second {
		t.Errorf("changed window = [%s, %s), want [%s, %s)", changed.from, changed.to.String, first, second)
	}
	cleared := history[len(history)-1]
	if cleared.from != second || cleared.payload != `{"start_minute":null,"end_minute":null}` {
		t.Errorf("cleared row = %+v", cleared)
	}
}

func TestSilenceWritesNoPausePolicyHistory(t *testing.T) {
	fake := clock.NewFakeClock(time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC))
	service, db := newService(t, profile.Options{Clock: fake})
	home := configured(t, service, "1.1")
	ctx := context.Background()

	quietBefore := policyRows(t, db, 42, "quiet")
	if _, err := service.SetSilence(ctx, 42, home.ID, true); err != nil {
		t.Fatalf("silence on: %v", err)
	}
	// Repeating the same absolute state is idempotent and still writes nothing.
	if _, err := service.SetSilence(ctx, 42, home.ID, true); err != nil {
		t.Fatalf("repeat silence on: %v", err)
	}
	fake.Advance(time.Hour)
	if _, err := service.SetSilence(ctx, 42, home.ID, false); err != nil {
		t.Fatalf("silence off: %v", err)
	}

	// Member-level pause history is historical data only. A per-profile silence
	// toggle must not append a row, or batch suppression would leak into the
	// member's other profiles' digests.
	if pause := policyRows(t, db, 42, "pause"); len(pause) != 0 {
		t.Fatalf("silence wrote pause policy history: %+v", pause)
	}
	quietAfter := policyRows(t, db, 42, "quiet")
	if len(quietAfter) != len(quietBefore) {
		t.Fatalf("silence changed quiet policy history: before %+v after %+v", quietBefore, quietAfter)
	}
}

func TestPolicyHistoryRollsBackWithFailedProfileWrite(t *testing.T) {
	fake := clock.NewFakeClock(time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC))
	service, db := newService(t, profile.Options{Clock: fake})
	ctx := context.Background()
	if _, err := service.Start(ctx, contact()); err != nil {
		t.Fatalf("start: %v", err)
	}

	if _, err := service.SetQuietHours(ctx, 42, &profile.QuietHours{StartMinute: 60, EndMinute: 120}); !errors.Is(err, apperr.ErrNotFound) {
		t.Fatalf("set quiet hours without a profile = %v, want not found", err)
	}
	if got := policyRows(t, db, 42, "quiet"); len(got) != 0 {
		t.Fatalf("history after failed write = %+v, want none", got)
	}
}

func TestPolicyHistoryParticipatesInOuterTransaction(t *testing.T) {
	fake := clock.NewFakeClock(time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC))
	service, db := newService(t, profile.Options{Clock: fake})
	configured(t, service, "1.1")
	ctx := context.Background()

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := service.WithTx(tx).SetQuietHours(ctx, 42, &profile.QuietHours{StartMinute: 60, EndMinute: 120}); err != nil {
		t.Fatalf("set quiet hours in transaction: %v", err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("rollback: %v", err)
	}

	active, err := service.ActiveProfile(ctx, 42)
	if err != nil {
		t.Fatalf("active profile: %v", err)
	}
	if active.QuietHours != nil {
		t.Errorf("quiet hours survived rollback: %+v", active.QuietHours)
	}
	for _, row := range policyRows(t, db, 42, "quiet") {
		if row.payload == `{"start_minute":60,"end_minute":120}` {
			t.Fatalf("policy row survived rollback: %+v", row)
		}
	}
}
