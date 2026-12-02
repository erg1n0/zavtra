package app

import (
	"context"
	"testing"

	"energy-mk/internal/identity"
	"energy-mk/internal/privacy"
	"energy-mk/internal/telegram"
)

// A deletion request sent through Telegram must create the administrator-visible
// lifecycle row in deletion_requests, together with the member-wide flags, so
// the existing privacy queue can list and complete it. Every named profile of
// the requester is affected; another member is untouched.
func TestTelegramDeletionRequestIsRecordedAndAdminCompletable(t *testing.T) {
	f := newPipelineFixture(t)
	ctx := context.Background()
	now := formatTime(f.now.Now())

	// A second, inactive named profile of the requester and an unrelated member
	// with their own profile.
	if _, err := f.db.ExecContext(ctx, `
INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,active,created_at,updated_at,profile_name)
VALUES ('profile-4242-work',4242,'mykolaiv','mykolaivoblenergo','1.1',0,?,?,'work')`, now, now); err != nil {
		t.Fatalf("seed named profile: %v", err)
	}
	if _, err := f.db.ExecContext(ctx, `
INSERT INTO users(id,chat_id,display_name,created_at,updated_at) VALUES (5555,888000,'Інший',?,?)`, now, now); err != nil {
		t.Fatalf("seed unrelated user: %v", err)
	}
	if _, err := f.db.ExecContext(ctx, `
INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,created_at,updated_at)
VALUES ('profile-5555',5555,'mykolaiv','mykolaivoblenergo','1.1',?,?)`, now, now); err != nil {
		t.Fatalf("seed unrelated profile: %v", err)
	}

	deleteUpdate := func(updateID int64) telegram.Update {
		return telegram.Update{
			UpdateID: updateID,
			Message: &telegram.Message{
				MessageID: 20,
				From:      &telegram.User{ID: 4242, FirstName: "Тест"},
				Chat:      telegram.Chat{ID: 777000, Type: "private"},
				Text:      "/config видалити",
			},
		}
	}
	if err := f.pipe.HandleUpdate(ctx, deleteUpdate(1)); err != nil {
		t.Fatalf("handle deletion request: %v", err)
	}
	sends := f.fake.sent()
	if len(sends) != 1 || sends[0].text != "Запит на видалення прийнято. Нові сповіщення не надсилатимуться." {
		t.Fatalf("reply = %+v, want the accepted deletion text", sends)
	}

	service, err := privacy.New(f.db, privacy.Options{Clock: f.now})
	if err != nil {
		t.Fatalf("build privacy service: %v", err)
	}
	pending, err := service.PendingDeletions(ctx)
	if err != nil {
		t.Fatalf("list pending deletions: %v", err)
	}
	if len(pending) != 1 || pending[0].UserID != identity.UserID(4242) || pending[0].State != "pending" {
		t.Fatalf("pending deletions = %+v, want one pending request for 4242", pending)
	}
	if got := f.count(`SELECT COUNT(*) FROM profiles WHERE user_id = 4242 AND deletion_requested = 1`); got != 2 {
		t.Fatalf("flagged profiles = %d, want both named profiles", got)
	}
	if got := f.count(`SELECT deletion_requested FROM users WHERE id = 4242`); got != 1 {
		t.Fatalf("user deletion flag = %d, want 1", got)
	}
	if got := f.count(`SELECT COUNT(*) FROM audit_log WHERE action = 'user.deletion.request'`); got != 1 {
		t.Fatalf("deletion request audit rows = %d, want 1", got)
	}

	// A repeated request stays idempotent: still one lifecycle row and no
	// duplicate audit entry.
	if err := f.pipe.HandleUpdate(ctx, deleteUpdate(2)); err != nil {
		t.Fatalf("repeat deletion request: %v", err)
	}
	if got := f.count(`SELECT COUNT(*) FROM deletion_requests WHERE user_id = 4242`); got != 1 {
		t.Fatalf("deletion requests after repeat = %d, want 1", got)
	}
	if got := f.count(`SELECT COUNT(*) FROM audit_log WHERE action = 'user.deletion.request'`); got != 1 {
		t.Fatalf("deletion request audit rows after repeat = %d, want 1", got)
	}
	if pending, err = service.PendingDeletions(ctx); err != nil || len(pending) != 1 {
		t.Fatalf("pending deletions after repeat = %+v, %v, want one request", pending, err)
	}

	completion, err := service.CompleteDeletion(ctx, "admin", identity.UserID(4242))
	if err != nil {
		t.Fatalf("complete deletion: %v", err)
	}
	if completion.ConfirmationSent {
		t.Fatalf("unexpected confirmation without a sender: %+v", completion)
	}
	if got := f.count(`SELECT COUNT(*) FROM profiles WHERE user_id = 4242`); got != 0 {
		t.Fatalf("profiles left for deleted member = %d, want 0", got)
	}
	if got := f.count(`SELECT COUNT(*) FROM users WHERE id = 4242`); got != 0 {
		t.Fatalf("deleted member user row remains: %d", got)
	}
	if got := f.count(`SELECT COUNT(*) FROM deletion_requests WHERE user_id = 4242`); got != 0 {
		t.Fatalf("deletion request row remains: %d", got)
	}
	if pending, err = service.PendingDeletions(ctx); err != nil || len(pending) != 0 {
		t.Fatalf("pending deletions after completion = %+v, %v, want none", pending, err)
	}

	// The unrelated member keeps their user row, profile, and clean flags.
	if got := f.count(`SELECT COUNT(*) FROM users WHERE id = 5555`); got != 1 {
		t.Fatalf("unrelated user rows = %d, want 1", got)
	}
	if got := f.count(`SELECT COUNT(*) FROM profiles WHERE user_id = 5555 AND deletion_requested = 0`); got != 1 {
		t.Fatalf("unrelated profile rows = %d, want one unflagged profile", got)
	}
}

// The pipeline's Telegram adapter must honour a caller-supplied transaction so
// the lifecycle row and the profile writes roll back together with the menus.
func TestTelegramDeletionAdapterHonoursBoundTransaction(t *testing.T) {
	f := newPipelineFixture(t)
	ctx := context.Background()

	profiles, err := newProfileService(f.db, f.now, "miyinvertor")
	if err != nil {
		t.Fatalf("build profile service: %v", err)
	}
	service, err := privacy.New(f.db, privacy.Options{Clock: f.now})
	if err != nil {
		t.Fatalf("build privacy service: %v", err)
	}

	tx, err := f.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin transaction: %v", err)
	}
	adapter := (&telegramProfiles{service: profiles, privacy: service, db: f.db}).WithTx(tx)
	if _, err := adapter.RequestDeletion(ctx, identity.UserID(4242)); err != nil {
		t.Fatalf("request deletion in transaction: %v", err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("rollback: %v", err)
	}

	if got := f.count(`SELECT COUNT(*) FROM deletion_requests WHERE user_id = 4242`); got != 0 {
		t.Fatalf("rolled-back deletion requests = %d, want 0", got)
	}
	if got := f.count(`SELECT COUNT(*) FROM users WHERE id = 4242 AND deletion_requested = 0`); got != 1 {
		t.Fatalf("user flag was not rolled back")
	}
	if got := f.count(`SELECT COUNT(*) FROM profiles WHERE user_id = 4242 AND deletion_requested = 0`); got != 1 {
		t.Fatalf("profile flag was not rolled back")
	}
	if got := f.count(`SELECT COUNT(*) FROM audit_log WHERE action = 'user.deletion.request'`); got != 0 {
		t.Fatalf("rolled-back audit rows = %d, want 0", got)
	}
}

// A member-level deletion request must close the announcement-recipient rows
// linked to the member's pending intents. The privacy service cancels the
// intents, so the profile invalidator must see them while they are still
// pending; a rollback leaves every row intact and a repeat request is
// idempotent. Another member's linked rows are never touched.
func TestTelegramDeletionRequestCancelsLinkedAnnouncementRecipient(t *testing.T) {
	f := newPipelineFixture(t)
	ctx := context.Background()
	now := formatTime(f.now.Now())

	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := f.db.ExecContext(ctx, query, args...); err != nil {
			t.Fatalf("seed %q: %v", query, err)
		}
	}
	exec(`INSERT INTO admin_users(id,username,password_hash,totp_secret_encrypted,created_at,updated_at)
VALUES ('admin','admin','hash',x'00',?,?)`, now, now)
	exec(`INSERT INTO announcements(id,body,audience,emergency,state,created_by,created_at,updated_at)
VALUES ('ann1','body','all',0,'draft','admin',?,?)`, now, now)
	exec(`INSERT INTO intents(id,dedup_key,user_id,profile_id,kind,payload,state,not_before,expires_at,created_at,updated_at)
VALUES ('intent-4242','ann|ann1|4242',4242,'profile-4242','announcement','{}','pending',?,?,?,?)`,
		now, now, now, now)
	exec(`INSERT INTO announcement_recipients(announcement_id,user_id,intent_id,state,updated_at)
VALUES ('ann1',4242,'intent-4242','pending',?)`, now)

	// An unrelated member with their own pending announcement work.
	exec(`INSERT INTO users(id,chat_id,display_name,created_at,updated_at)
VALUES (5555,888000,'Інший',?,?)`, now, now)
	exec(`INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,created_at,updated_at)
VALUES ('profile-5555',5555,'mykolaiv','mykolaivoblenergo','1.1',?,?)`, now, now)
	exec(`INSERT INTO intents(id,dedup_key,user_id,profile_id,kind,payload,state,not_before,expires_at,created_at,updated_at)
VALUES ('intent-5555','ann|ann1|5555',5555,'profile-5555','announcement','{}','pending',?,?,?,?)`,
		now, now, now, now)
	exec(`INSERT INTO announcement_recipients(announcement_id,user_id,intent_id,state,updated_at)
VALUES ('ann1',5555,'intent-5555','pending',?)`, now)

	// A rolled-back request must not close the recipient or its intent.
	profiles, err := newProfileService(f.db, f.now, "miyinvertor")
	if err != nil {
		t.Fatalf("build profile service: %v", err)
	}
	service, err := privacy.New(f.db, privacy.Options{Clock: f.now})
	if err != nil {
		t.Fatalf("build privacy service: %v", err)
	}
	tx, err := f.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin transaction: %v", err)
	}
	adapter := (&telegramProfiles{service: profiles, privacy: service, db: f.db}).WithTx(tx)
	if _, err := adapter.RequestDeletion(ctx, identity.UserID(4242)); err != nil {
		t.Fatalf("request deletion in transaction: %v", err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("rollback: %v", err)
	}
	if got := f.count(`SELECT COUNT(*) FROM announcement_recipients WHERE user_id = 4242 AND state = 'pending'`); got != 1 {
		t.Fatalf("rolled-back recipient rows = %d, want one pending row", got)
	}
	if got := f.count(`SELECT COUNT(*) FROM intents WHERE id = 'intent-4242' AND state = 'pending'`); got != 1 {
		t.Fatalf("rolled-back intent state is not pending")
	}
	if got := f.count(`SELECT COUNT(*) FROM deletion_requests`); got != 0 {
		t.Fatalf("rolled-back deletion requests = %d, want 0", got)
	}

	deleteUpdate := func(updateID int64) telegram.Update {
		return telegram.Update{
			UpdateID: updateID,
			Message: &telegram.Message{
				MessageID: 20,
				From:      &telegram.User{ID: 4242, FirstName: "Тест"},
				Chat:      telegram.Chat{ID: 777000, Type: "private"},
				Text:      "/config видалити",
			},
		}
	}
	if err := f.pipe.HandleUpdate(ctx, deleteUpdate(1)); err != nil {
		t.Fatalf("handle deletion request: %v", err)
	}
	if got := f.count(`SELECT COUNT(*) FROM announcement_recipients WHERE user_id = 4242 AND state = 'cancelled'`); got != 1 {
		t.Fatalf("requester recipient rows = %d, want one cancelled row", got)
	}
	if got := f.count(`SELECT COUNT(*) FROM intents WHERE id = 'intent-4242' AND state = 'cancelled'`); got != 1 {
		t.Fatalf("requester announcement intent is not cancelled")
	}
	if got := f.count(`SELECT COUNT(*) FROM announcement_recipients WHERE user_id = 5555 AND state = 'pending'`); got != 1 {
		t.Fatalf("unrelated recipient rows = %d, want one untouched pending row", got)
	}
	if got := f.count(`SELECT COUNT(*) FROM intents WHERE id = 'intent-5555' AND state = 'pending'`); got != 1 {
		t.Fatalf("unrelated announcement intent is not untouched")
	}

	// A repeated request is idempotent and keeps the same closed rows.
	if err := f.pipe.HandleUpdate(ctx, deleteUpdate(2)); err != nil {
		t.Fatalf("repeat deletion request: %v", err)
	}
	if got := f.count(`SELECT COUNT(*) FROM deletion_requests WHERE user_id = 4242`); got != 1 {
		t.Fatalf("deletion requests after repeat = %d, want 1", got)
	}
	if got := f.count(`SELECT COUNT(*) FROM announcement_recipients WHERE user_id = 4242 AND state = 'cancelled'`); got != 1 {
		t.Fatalf("requester recipient rows after repeat = %d, want one cancelled row", got)
	}
	if got := f.count(`SELECT COUNT(*) FROM announcement_recipients WHERE user_id = 5555 AND state = 'pending'`); got != 1 {
		t.Fatalf("unrelated recipient rows after repeat = %d, want one untouched pending row", got)
	}
}
