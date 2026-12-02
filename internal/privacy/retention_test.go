package privacy_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"energy-mk/internal/identity"
	"energy-mk/internal/privacy"
	"energy-mk/internal/store"
)

func (f *fixture) ageDelivery(t *testing.T, userID int64, state string, age time.Duration) {
	t.Helper()
	at := f.clock.Now().Add(-age).UTC().Format(time.RFC3339Nano)
	if _, err := f.db.Exec(`UPDATE deliveries SET state=?, updated_at=? WHERE user_id=?`, state, at, userID); err != nil {
		t.Fatalf("age delivery: %v", err)
	}
	if _, err := f.db.Exec(`UPDATE intents SET state=?, created_at=?, updated_at=? WHERE user_id=?`, state, at, at, userID); err != nil {
		t.Fatalf("age intent: %v", err)
	}
}

func TestRetentionRemovesExpiredMenusAndTheirButtons(t *testing.T) {
	f := newFixture(t)
	f.addUser(t, 1)
	ctx := context.Background()
	now := f.clock.Now().UTC().Truncate(time.Second)
	const menu = `INSERT INTO telegram_menus(token,user_id,chat_id,screen,stack,draft,revision,expires_at,created_at,updated_at)
VALUES (?,1,1,'settings_root','[]','{}',1,?,?,?)`
	for _, item := range []struct {
		token, handle string
		expiry        time.Time
	}{
		{"AAAAAAAAAAAAAAAAAAAAAA", "AAAAAAAAAAAAAAAA", now},
		{"BBBBBBBBBBBBBBBBBBBBBQ", "BBBBBBBBBBBBBBBB", now.Add(time.Second)},
	} {
		stamp := store.TelegramMenuTime(now.Add(-24 * time.Hour))
		if _, err := f.db.Exec(menu, item.token, store.TelegramMenuTime(item.expiry), stamp, stamp); err != nil {
			t.Fatal(err)
		}
		if _, err := f.db.Exec(`INSERT INTO telegram_menu_buttons(handle,menu_token,action,target,issued_revision,created_at)
VALUES (?,?,'set_emergency','on',1,?)`, item.handle, item.token, stamp); err != nil {
			t.Fatal(err)
		}
	}
	retention, err := privacy.NewRetention(f.db, f.clock)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := retention.Purge(ctx, privacy.DefaultRetentionPolicy()); err != nil {
		t.Fatal(err)
	}
	var token, handle string
	if err := f.db.QueryRow(`SELECT token FROM telegram_menus`).Scan(&token); err != nil || token != "BBBBBBBBBBBBBBBBBBBBBQ" {
		t.Fatalf("remaining menu: %q, %v", token, err)
	}
	if err := f.db.QueryRow(`SELECT handle FROM telegram_menu_buttons`).Scan(&handle); err != nil || handle != "BBBBBBBBBBBBBBBB" {
		t.Fatalf("remaining button: %q, %v", handle, err)
	}
	var count int
	if err := f.db.QueryRow(`SELECT COUNT(*) FROM telegram_menu_buttons`).Scan(&count); err != nil || count != 1 {
		t.Fatalf("remaining button count: %d, %v", count, err)
	}
}

func TestRetentionPurgesAtDefault180DayBoundary(t *testing.T) {
	f := newFixture(t)
	for _, user := range []int64{1, 2, 3} {
		f.addUser(t, user)
	}
	f.ageDelivery(t, 1, "sent", 181*24*time.Hour)
	f.ageDelivery(t, 2, "sent", 179*24*time.Hour)
	f.ageDelivery(t, 3, "sent", 180*24*time.Hour)

	retention, err := privacy.NewRetention(f.db, f.clock)
	if err != nil {
		t.Fatalf("new retention: %v", err)
	}
	report, err := retention.Purge(context.Background(), privacy.DefaultRetentionPolicy())
	if err != nil {
		t.Fatalf("purge: %v", err)
	}
	if report.DeliveriesRemoved != 2 {
		t.Errorf("deliveries removed = %d, want 2", report.DeliveriesRemoved)
	}
	for _, check := range []struct {
		userID int64
		want   int
	}{
		{1, 0},
		{2, 1},
		{3, 0},
	} {
		if got := f.count(t, `SELECT COUNT(*) FROM deliveries WHERE user_id=?`, check.userID); got != check.want {
			t.Errorf("user %d deliveries = %d, want %d", check.userID, got, check.want)
		}
	}
	var count int
	if err := f.db.QueryRow(`SELECT count FROM aggregates WHERE metric='sent'`).Scan(&count); err != nil {
		t.Fatalf("read aggregate: %v", err)
	}
	if count != 2 {
		t.Errorf("aggregate count = %d, want 2", count)
	}

	// The default aggregate retention is 24 months: 729 days keep the row,
	// two more days expire it.
	if _, err := f.db.Exec(`DELETE FROM deliveries`); err != nil {
		t.Fatalf("clear deliveries: %v", err)
	}
	if _, err := f.db.Exec(`DELETE FROM intents`); err != nil {
		t.Fatalf("clear intents: %v", err)
	}
	f.clock.Advance(729 * 24 * time.Hour)
	if _, err := retention.Purge(context.Background(), privacy.DefaultRetentionPolicy()); err != nil {
		t.Fatalf("purge at 729 days: %v", err)
	}
	if got := f.count(t, `SELECT COUNT(*) FROM aggregates`); got != 1 {
		t.Errorf("aggregates at 729 days = %d, want 1", got)
	}
	f.clock.Advance(2 * 24 * time.Hour)
	expired, err := retention.Purge(context.Background(), privacy.DefaultRetentionPolicy())
	if err != nil {
		t.Fatalf("purge after 24 months: %v", err)
	}
	if expired.AggregatesRemoved != 1 {
		t.Errorf("aggregates removed = %d, want 1", expired.AggregatesRemoved)
	}
	if got := f.count(t, `SELECT COUNT(*) FROM aggregates`); got != 0 {
		t.Errorf("aggregates survived 24-month retention: %d", got)
	}
}

func (f *fixture) addDelivery(t *testing.T, id string, userID int64, state string, age time.Duration) {
	t.Helper()
	at := f.clock.Now().Add(-age).UTC().Format(time.RFC3339Nano)
	intentID := "intent-" + id
	if _, err := f.db.Exec(`
INSERT INTO intents(id,dedup_key,user_id,profile_id,kind,payload,not_before,expires_at,created_at,updated_at)
VALUES (?,?,?,?, 'prewarning','{}',?,?,?,?)`,
		intentID, "key-"+id, userID, fmt.Sprintf("profile-%d", userID), at, at, at, at); err != nil {
		t.Fatalf("seed intent %s: %v", intentID, err)
	}
	if _, err := f.db.Exec(`
INSERT INTO deliveries(id,intent_id,user_id,chat_id,state,created_at,updated_at)
VALUES (?,?,?,?,?,?,?)`, id, intentID, userID, userID*100, state, at, at); err != nil {
		t.Fatalf("seed delivery %s: %v", id, err)
	}
}

func TestRetentionAggregatesDistinctUsersNotDeliveryEvents(t *testing.T) {
	f := newFixture(t)
	// One person generates ten deliveries: the group still has one member.
	f.addUser(t, 1)
	for i := range 9 {
		f.addDelivery(t, fmt.Sprintf("single-%d", i), 1, "sent", 181*24*time.Hour)
	}
	f.ageDelivery(t, 1, "sent", 181*24*time.Hour)
	// Five distinct people generate two deliveries each: the group has five
	// members and clears the default minimum.
	for user := int64(2); user <= 6; user++ {
		f.addUser(t, user)
		f.addDelivery(t, fmt.Sprintf("multi-%d", user), user, "failed", 181*24*time.Hour)
		f.ageDelivery(t, user, "failed", 181*24*time.Hour)
	}

	retention, err := privacy.NewRetention(f.db, f.clock)
	if err != nil {
		t.Fatalf("new retention: %v", err)
	}
	if _, err := retention.Purge(context.Background(), privacy.DefaultRetentionPolicy()); err != nil {
		t.Fatalf("purge: %v", err)
	}
	for _, check := range []struct {
		metric string
		want   int
	}{
		{"sent", 1},
		{"failed", 5},
	} {
		var count int
		if err := f.db.QueryRow(`SELECT count FROM aggregates WHERE metric=?`, check.metric).Scan(&count); err != nil {
			t.Fatalf("read %s aggregate: %v", check.metric, err)
		}
		if count != check.want {
			t.Errorf("%s aggregate = %d distinct users, want %d", check.metric, count, check.want)
		}
	}

	// The default configured minimum hides the one-person group even when it
	// produced many events.
	visible, err := retention.Aggregates(context.Background(), 0)
	if err != nil {
		t.Fatalf("read aggregates: %v", err)
	}
	if len(visible) != 1 || visible[0].Metric != "failed" || visible[0].Count != 5 {
		t.Fatalf("visible aggregates = %+v, want only the five-person failed group", visible)
	}

	// Aggregates carry no identifier columns.
	for _, forbidden := range []string{"user_id", "chat_id", "username", "display_name", "name"} {
		if _, ok := tableColumns(t, f, "aggregates")[forbidden]; ok {
			t.Errorf("aggregates has identifier column %q", forbidden)
		}
	}
}

func TestRetentionDeletionOverridesAge(t *testing.T) {
	f := newFixture(t)
	f.addUser(t, 7)
	f.ageDelivery(t, 7, "sent", 24*time.Hour)
	if _, err := f.svc.RequestDeletion(context.Background(), identity.UserID(7)); err != nil {
		t.Fatalf("request deletion: %v", err)
	}
	retention, err := privacy.NewRetention(f.db, f.clock)
	if err != nil {
		t.Fatalf("new retention: %v", err)
	}
	if _, err := retention.Purge(context.Background(), privacy.DefaultRetentionPolicy()); err != nil {
		t.Fatalf("purge: %v", err)
	}
	if got := f.count(t, `SELECT COUNT(*) FROM deliveries WHERE user_id=7`); got != 0 {
		t.Error("deletion-requested user's fresh delivery survived retention")
	}
	if got := f.count(t, `SELECT COUNT(*) FROM intents WHERE user_id=7`); got != 0 {
		t.Error("deletion-requested user's fresh intent survived retention")
	}
	if got := f.count(t, `SELECT COUNT(*) FROM aggregates`); got != 0 {
		t.Error("deletion-requested user contributed to aggregates")
	}
}

func TestRetentionSuppressesSmallGroups(t *testing.T) {
	f := newFixture(t)
	for user := int64(1); user <= 7; user++ {
		f.addUser(t, user)
		if user <= 5 {
			f.ageDelivery(t, user, "sent", 181*24*time.Hour)
		} else {
			f.ageDelivery(t, user, "failed", 181*24*time.Hour)
		}
	}
	retention, err := privacy.NewRetention(f.db, f.clock)
	if err != nil {
		t.Fatalf("new retention: %v", err)
	}
	if _, err := retention.Purge(context.Background(), privacy.RetentionPolicy{MinGroup: 5}); err != nil {
		t.Fatalf("purge: %v", err)
	}
	if got := f.count(t, `SELECT count FROM aggregates WHERE metric='sent'`); got != 5 {
		t.Errorf("sent aggregate = %d, want 5", got)
	}
	if got := f.count(t, `SELECT count FROM aggregates WHERE metric='failed'`); got != 2 {
		t.Errorf("failed aggregate = %d, want 2", got)
	}

	visible, err := retention.Aggregates(context.Background(), 5)
	if err != nil {
		t.Fatalf("read aggregates: %v", err)
	}
	if len(visible) != 1 || visible[0].Metric != "sent" || visible[0].Count != 5 {
		t.Fatalf("visible aggregates = %+v, want only the five-user group", visible)
	}
	all, err := retention.Aggregates(context.Background(), 2)
	if err != nil {
		t.Fatalf("read aggregates: %v", err)
	}
	if len(all) != 2 {
		t.Fatalf("aggregates at minimum 2 = %+v, want two groups", all)
	}
}
