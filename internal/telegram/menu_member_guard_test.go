package telegram

import (
	"context"
	"database/sql"
	"fmt"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/identity"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/store"
)

// This file covers change task 3.7's guard contract: a callback that waited
// for another same-member operation is validated against the time it reaches
// the guarded section, and the member operation guard is shared by the
// composed router paths (callback, typed settings write, menu replacement,
// deletion) while disjoint members stay independent.

// guardEvents records observable operation boundaries in the order they ran.
type guardEvents struct {
	mu  sync.Mutex
	seq []string
}

func (e *guardEvents) add(event string) {
	e.mu.Lock()
	e.seq = append(e.seq, event)
	e.mu.Unlock()
}

func (e *guardEvents) snapshot() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string{}, e.seq...)
}

func (e *guardEvents) first(event string) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	for i, got := range e.seq {
		if got == event {
			return i
		}
	}
	return -1
}

func (e *guardEvents) count(event string) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	total := 0
	for _, got := range e.seq {
		if got == event {
			total++
		}
	}
	return total
}

// callbackGate pauses the first interactive apply while it holds the member
// guard, so the tests can start competing same-member operations.
type callbackGate struct {
	once    sync.Once
	entered chan struct{}
	release chan struct{}
}

func newCallbackGate() *callbackGate {
	return &callbackGate{entered: make(chan struct{}), release: make(chan struct{})}
}

// guardMenuStore records menu lifecycle boundaries on top of the shared fake
// store, so commit and replacement order is observable.
type guardMenuStore struct {
	*fakeMenuStore
	events *guardEvents
}

func (s *guardMenuStore) CreatePending(ctx context.Context, tx *sql.Tx, userID, chatID int64, state MenuState, now time.Time) (MenuEntry, error) {
	s.events.add("open_create")
	return s.fakeMenuStore.CreatePending(ctx, tx, userID, chatID, state, now)
}

func (s *guardMenuStore) Bind(ctx context.Context, tx *sql.Tx, menu MenuEntry, messageID int64, buttons []MenuButton, now time.Time) ([]string, error) {
	s.events.add("open_bind")
	return s.fakeMenuStore.Bind(ctx, tx, menu, messageID, buttons, now)
}

func (s *guardMenuStore) Advance(ctx context.Context, tx *sql.Tx, menu MenuEntry, state MenuState, buttons []MenuButton, now time.Time) ([]string, error) {
	s.events.add("commit_advance")
	return s.fakeMenuStore.Advance(ctx, tx, menu, state, buttons, now)
}

func (s *guardMenuStore) RemoveAll(ctx context.Context, tx *sql.Tx, userID int64) error {
	s.events.add("remove_all")
	return s.fakeMenuStore.RemoveAll(ctx, tx, userID)
}

// guardTransport records the menu and reply transport boundaries.
type guardTransport struct {
	*fakeMenuTransport
	events *guardEvents
}

func (t *guardTransport) AnswerCallbackQuery(ctx context.Context, callbackID, text string) error {
	t.events.add("answer")
	return t.fakeMenuTransport.AnswerCallbackQuery(ctx, callbackID, text)
}

func (t *guardTransport) EditMessageText(ctx context.Context, chatID identity.ChatID, messageID int64, text string, markup *InlineKeyboardMarkup) error {
	t.events.add("edit_text")
	return t.fakeMenuTransport.EditMessageText(ctx, chatID, messageID, text, markup)
}

func (t *guardTransport) EditMessageReplyMarkup(ctx context.Context, chatID identity.ChatID, messageID int64, markup *InlineKeyboardMarkup) error {
	t.events.add("edit_markup")
	return t.fakeMenuTransport.EditMessageReplyMarkup(ctx, chatID, messageID, markup)
}

func (t *guardTransport) SendMessageResult(ctx context.Context, chatID identity.ChatID, text string) (Message, error) {
	t.events.add("send_result")
	return t.fakeMenuTransport.SendMessageResult(ctx, chatID, text)
}

func (t *guardTransport) SendMessage(ctx context.Context, chatID identity.ChatID, text string) error {
	t.events.add("send")
	return t.fakeMenuTransport.SendMessage(ctx, chatID, text)
}

// guardProfiles is one composed profile surface: it serves the callback
// handler and the typed command writes, and it records each write so tests can
// prove no same-member write interleaves with a guarded callback.
type guardProfiles struct {
	*fakeMenuProfiles
	events *guardEvents
	gate   *callbackGate
}

func (p *guardProfiles) WithTx(*sql.Tx) MenuProfiles { return p }

func (p *guardProfiles) ApplyInteractive(ctx context.Context, userID identity.UserID, change MenuUpdate) (ProfileView, error) {
	p.events.add("callback_apply")
	if p.gate != nil {
		p.gate.once.Do(func() { close(p.gate.entered) })
		select {
		case <-p.gate.release:
		case <-ctx.Done():
			return ProfileView{}, ctx.Err()
		}
	}
	return p.fakeMenuProfiles.ApplyInteractive(ctx, userID, change)
}

func (p *guardProfiles) RequestDeletion(ctx context.Context, userID identity.UserID) (DeletionStatus, error) {
	p.events.add(fmt.Sprintf("typed_delete:%d", userID))
	return p.fakeMenuProfiles.RequestDeletion(ctx, userID)
}

func (p *guardProfiles) write(userID identity.UserID) (ProfileView, error) {
	p.events.add(fmt.Sprintf("typed_write:%d", userID))
	return p.fakeMenuProfiles.view, nil
}

func (p *guardProfiles) Start(context.Context, Contact) (ProfileView, error) {
	return p.fakeMenuProfiles.view, nil
}

func (p *guardProfiles) ActiveProfiles(context.Context, identity.UserID) ([]ScheduleProfile, error) {
	return nil, nil
}

func (p *guardProfiles) SelectRegion(_ context.Context, userID identity.UserID, _ model.RegionID) (ProfileView, error) {
	return p.write(userID)
}

func (p *guardProfiles) SelectOperator(_ context.Context, userID identity.UserID, _ model.OperatorID) (ProfileView, error) {
	return p.write(userID)
}

func (p *guardProfiles) SelectQueue(_ context.Context, userID identity.UserID, _ model.QueueKey) (ProfileView, error) {
	return p.write(userID)
}

func (p *guardProfiles) SetAlerts(_ context.Context, userID identity.UserID, _ AlertToggles) (ProfileView, error) {
	return p.write(userID)
}

func (p *guardProfiles) SetLeadMinutes(_ context.Context, userID identity.UserID, _ int) (ProfileView, error) {
	return p.write(userID)
}

func (p *guardProfiles) SetQuietHours(_ context.Context, userID identity.UserID, _ *QuietWindow) (ProfileView, error) {
	return p.write(userID)
}

func (p *guardProfiles) SetEmergencyBypass(_ context.Context, userID identity.UserID, _ bool) (ProfileView, error) {
	return p.write(userID)
}

// guardFixture composes the router exactly as production does, so the menu
// handler and the typed commands share one member operation guard.
type guardFixture struct {
	router    *Router
	store     *guardMenuStore
	transport *guardTransport
	profiles  *guardProfiles
	events    *guardEvents
	gate      *callbackGate
}

func newGuardFixture(t *testing.T, gate *callbackGate) *guardFixture {
	t.Helper()
	events := &guardEvents{}
	store := &guardMenuStore{fakeMenuStore: newFakeMenuStore(nil), events: events}
	transport := &guardTransport{fakeMenuTransport: &fakeMenuTransport{}, events: events}
	profiles := &guardProfiles{fakeMenuProfiles: newFakeMenuProfiles(), events: events, gate: gate}
	router, err := NewRouter(RouterOptions{
		Sender:   transport,
		Profiles: profiles,
		Status:   &fakeStatus{},
		Menus:    store,
		Clock:    clock.NewFakeClock(fixedNow),
	})
	if err != nil {
		t.Fatalf("new router: %v", err)
	}
	return &guardFixture{
		router: router, store: store, transport: transport,
		profiles: profiles, events: events, gate: gate,
	}
}

func guardTypedUpdate(userID int64, text string) Update {
	return Update{UpdateID: 900 + userID, Message: &Message{
		MessageID: 1,
		From:      &User{ID: userID, FirstName: "Оксана"},
		Chat:      Chat{ID: userID, Type: "private"},
		Text:      text,
	}}
}

func guardWait(t *testing.T, ch <-chan error, what string) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(5 * time.Second):
		t.Fatalf("%s did not finish while another operation was in flight (deadlock or lost wakeup)", what)
		return nil
	}
}

func guardWaitEntered(t *testing.T, gate *callbackGate) {
	t.Helper()
	select {
	case <-gate.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the callback never reached its guarded setting change")
	}
}

func guardRequireBefore(t *testing.T, events *guardEvents, before, after string) {
	t.Helper()
	beforeAt, afterAt := events.first(before), events.first(after)
	if beforeAt < 0 || afterAt < 0 {
		t.Fatalf("events = %v, want both %q and %q", events.snapshot(), before, after)
	}
	if beforeAt > afterAt {
		t.Fatalf("events = %v, want %q before %q", events.snapshot(), before, after)
	}
}

// TestComposedRouterSerializesTypedWriteWithCallback proves the composed
// router gives the callback handler and a typed settings write of the same
// member one guard: the write cannot start until the callback's guarded change
// and commit finish, while another member's write completes in the meantime.
func TestComposedRouterSerializesTypedWriteWithCallback(t *testing.T) {
	ctx := context.Background()
	fixture := newGuardFixture(t, newCallbackGate())

	callbackDone := make(chan error, 1)
	go func() { callbackDone <- fixture.router.Handle(ctx, failureMenuUpdate(901)) }()
	guardWaitEntered(t, fixture.gate)

	sameMemberDone := make(chan error, 1)
	go func() {
		sameMemberDone <- fixture.router.Handle(ctx, guardTypedUpdate(failureUserID, "/config попередження 30"))
	}()
	otherMemberDone := make(chan error, 1)
	go func() {
		otherMemberDone <- fixture.router.Handle(ctx, guardTypedUpdate(failureUserID+1, "/config попередження 30"))
	}()

	// A disjoint member is never blocked by this member's guard.
	if err := guardWait(t, otherMemberDone, "unrelated member's typed write"); err != nil {
		t.Fatalf("unrelated member's typed write: %v", err)
	}
	if fixture.events.first(fmt.Sprintf("typed_write:%d", failureUserID+1)) < 0 {
		t.Fatalf("events = %v, want the unrelated member's write", fixture.events.snapshot())
	}

	close(fixture.gate.release)
	if err := guardWait(t, callbackDone, "callback"); err != nil {
		t.Fatalf("callback: %v", err)
	}
	if err := guardWait(t, sameMemberDone, "same-member typed write"); err != nil {
		t.Fatalf("same-member typed write: %v", err)
	}

	guardRequireBefore(t, fixture.events, "answer", "callback_apply")
	guardRequireBefore(t, fixture.events, "callback_apply", "commit_advance")
	sameWrite := fmt.Sprintf("typed_write:%d", failureUserID)
	guardRequireBefore(t, fixture.events, "commit_advance", sameWrite)
	if got := fixture.events.count("commit_advance"); got != 1 {
		t.Fatalf("commits = %d, want exactly the callback's one commit", got)
	}
	if got := fixture.events.count("answer"); got != 1 {
		t.Fatalf("acknowledgements = %d, want exactly one callback acknowledgement", got)
	}
}

// TestComposedRouterMenuReplacementWaitsForCallbackGuard proves opening a menu
// for the same member cannot replace a bound menu while a callback holds the
// member guard: the create and bind happen after that callback's commit.
func TestComposedRouterMenuReplacementWaitsForCallbackGuard(t *testing.T) {
	ctx := context.Background()
	fixture := newGuardFixture(t, newCallbackGate())

	callbackDone := make(chan error, 1)
	go func() { callbackDone <- fixture.router.Handle(ctx, failureMenuUpdate(902)) }()
	guardWaitEntered(t, fixture.gate)

	openDone := make(chan error, 1)
	go func() { openDone <- fixture.router.Handle(ctx, guardTypedUpdate(failureUserID, "/profiles")) }()

	close(fixture.gate.release)
	if err := guardWait(t, callbackDone, "callback"); err != nil {
		t.Fatalf("callback: %v", err)
	}
	if err := guardWait(t, openDone, "menu replacement"); err != nil {
		t.Fatalf("menu replacement: %v", err)
	}

	guardRequireBefore(t, fixture.events, "commit_advance", "open_create")
	guardRequireBefore(t, fixture.events, "open_create", "open_bind")
}

// TestComposedRouterDeletionWaitsForCallbackGuard proves the typed deletion
// path shares the member guard: the recorded request and the removal of the
// member's menus happen only after the in-flight callback commits.
func TestComposedRouterDeletionWaitsForCallbackGuard(t *testing.T) {
	ctx := context.Background()
	fixture := newGuardFixture(t, newCallbackGate())

	callbackDone := make(chan error, 1)
	go func() { callbackDone <- fixture.router.Handle(ctx, failureMenuUpdate(903)) }()
	guardWaitEntered(t, fixture.gate)

	deleteDone := make(chan error, 1)
	go func() {
		deleteDone <- fixture.router.Handle(ctx, guardTypedUpdate(failureUserID, "/config видалити"))
	}()

	close(fixture.gate.release)
	if err := guardWait(t, callbackDone, "callback"); err != nil {
		t.Fatalf("callback: %v", err)
	}
	if err := guardWait(t, deleteDone, "typed deletion"); err != nil {
		t.Fatalf("typed deletion: %v", err)
	}

	guardRequireBefore(t, fixture.events, "commit_advance", fmt.Sprintf("typed_delete:%d", failureUserID))
	guardRequireBefore(t, fixture.events, fmt.Sprintf("typed_delete:%d", failureUserID), "remove_all")
}

// recordingClock reports the first clock read so a test can detect a handler
// that reads the time before it acquires the member guard.
type recordingClock struct {
	inner *clock.FakeClock
	once  sync.Once
	read  chan struct{}
}

func (c *recordingClock) Now() time.Time {
	c.once.Do(func() { close(c.read) })
	return c.inner.Now()
}

// TestMenuCallbackExpiresWhileQueuedForMemberGuard proves a callback that
// waited for another same-member operation is validated with the time it
// actually ran: its menu expired during the wait, so it is answered as expired
// and changes nothing.
func TestMenuCallbackExpiresWhileQueuedForMemberGuard(t *testing.T) {
	store := newFakeMenuStore(nil)
	transport := &fakeMenuTransport{}
	profiles := newFakeMenuProfiles()
	probe := &recordingClock{inner: clock.NewFakeClock(fixedNow), read: make(chan struct{})}
	handler, err := NewMenuHandler(MenuHandlerOptions{
		Profiles: profiles, Menus: store, Transport: transport,
		Clock: probe, Timeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("new menu handler: %v", err)
	}

	release, err := handler.ops.acquire(context.Background(), failureUserID)
	if err != nil {
		t.Fatalf("hold member guard: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- handler.Handle(context.Background(), failureMenuUpdate(950)) }()

	// Before the fix the handler read the clock at entry, before queueing.
	earlyRead := false
	select {
	case <-probe.read:
		earlyRead = true
	case <-time.After(250 * time.Millisecond):
	}

	// The menu lives for one hour from fixedNow; this callback waited longer.
	probe.inner.Advance(2 * time.Hour)
	release()
	if err := guardWait(t, done, "queued callback"); err != nil {
		t.Fatalf("queued callback: %v", err)
	}
	if earlyRead {
		t.Fatal("the callback read the clock before it acquired the member guard")
	}
	if transport.answerCalls != 1 || len(transport.answerTexts) != 1 {
		t.Fatalf("answers = %d, want exactly one", transport.answerCalls)
	}
	if got := transport.answerTexts[0]; got != MenuExpiredText {
		t.Fatalf("answer = %q, want the expired-menu text", got)
	}
	if profiles.applies != 0 || store.advanceCalls != 0 {
		t.Fatalf("applies = %d, advances = %d, want no change for an expired queued press", profiles.applies, store.advanceCalls)
	}
	if transport.editCalls != 0 || transport.sendCalls != 0 {
		t.Fatalf("edits = %d, notices = %d, want none for an expired queued press", transport.editCalls, transport.sendCalls)
	}
}

// blockingAckTransport holds one callback acknowledgement open so a test can
// prove a concurrent member database operation does not wait on it, while
// still recording the acknowledgement boundary.
type blockingAckTransport struct {
	*fakeMenuTransport
	events  *guardEvents
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func newBlockingAckTransport(events *guardEvents) *blockingAckTransport {
	return &blockingAckTransport{
		fakeMenuTransport: &fakeMenuTransport{}, events: events,
		entered: make(chan struct{}), release: make(chan struct{}),
	}
}

func (t *blockingAckTransport) AnswerCallbackQuery(ctx context.Context, callbackID, text string) error {
	t.events.add("answer")
	t.once.Do(func() { close(t.entered) })
	select {
	case <-t.release:
	case <-ctx.Done():
		return ctx.Err()
	}
	return t.fakeMenuTransport.AnswerCallbackQuery(ctx, callbackID, text)
}

// guardedCommitStore records the commit boundary around the real repository.
type guardedCommitStore struct {
	*MenuRepository
	events *guardEvents
}

func (s *guardedCommitStore) Advance(ctx context.Context, tx *sql.Tx, menu MenuEntry, state MenuState, buttons []MenuButton, now time.Time) ([]string, error) {
	s.events.add("advance")
	return s.MenuRepository.Advance(ctx, tx, menu, state, buttons, now)
}

// TestMenuAcknowledgementDoesNotHoldDatabaseConnection proves the callback
// acknowledgement happens after the final guarded validation and before the
// write transaction. The production pool has one connection, so the test
// blocks the acknowledgement's network request and requires an independent
// member's database transaction to complete in the meantime; the same test
// also proves the acknowledgement precedes the commit.
func TestMenuAcknowledgementDoesNotHoldDatabaseConnection(t *testing.T) {
	ctx := context.Background()
	db, err := store.Open(ctx, t.TempDir()+"/menu-ack.db")
	if err != nil {
		t.Fatalf("open test database: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	stamp := store.TelegramMenuTime(fixedNow)
	const otherUserID = int64(43)
	for _, user := range [][2]int64{{failureUserID, failureChatID}, {otherUserID, otherUserID}} {
		if _, err := db.ExecContext(ctx, `INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (?,?,?,?)`,
			user[0], user[1], stamp, stamp); err != nil {
			t.Fatalf("seed user %d: %v", user[0], err)
		}
	}

	repo := NewMenuRepository(db)
	events := &guardEvents{}
	menus := &guardedCommitStore{MenuRepository: repo, events: events}
	transport := newBlockingAckTransport(events)
	profiles := newFakeMenuProfiles()
	handler, err := NewMenuHandler(MenuHandlerOptions{
		Profiles: profiles, Menus: menus, Transport: transport,
		Clock: clock.NewFakeClock(fixedNow), Timeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("new menu handler: %v", err)
	}

	var handle string
	if err := repo.Transact(ctx, func(tx *sql.Tx) error {
		menu, err := repo.CreatePending(ctx, tx, failureUserID, failureChatID, MenuState{Screen: "lead"}, fixedNow)
		if err != nil {
			return err
		}
		data, err := repo.Bind(ctx, tx, menu, failureMessage,
			[]MenuButton{{Action: "set_lead", Target: "minutes:30"}}, fixedNow)
		if err != nil {
			return err
		}
		handle = data[0]
		return nil
	}); err != nil {
		t.Fatalf("seed bound menu: %v", err)
	}

	update := failureMenuUpdate(960)
	update.CallbackQuery.Data = handle
	callbackDone := make(chan error, 1)
	go func() { callbackDone <- handler.Handle(ctx, update) }()
	select {
	case <-transport.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the callback never acknowledged the press")
	}

	// The acknowledgement request is still in flight. An independent member's
	// transaction must complete now: before the fix the acknowledgement ran
	// inside the write transaction and held the pool's single connection.
	otherDone := make(chan error, 1)
	go func() {
		otherDone <- handler.Open(ctx, identity.UserID(otherUserID), identity.ChatID(otherUserID), MenuOpenConfig)
	}()
	if err := guardWait(t, otherDone, "independent member's menu transaction"); err != nil {
		t.Fatalf("independent member's menu transaction: %v", err)
	}
	if events.first("advance") >= 0 {
		t.Fatalf("events = %v, want no commit while the acknowledgement is still in flight", events.snapshot())
	}

	close(transport.release)
	if err := guardWait(t, callbackDone, "callback"); err != nil {
		t.Fatalf("callback: %v", err)
	}
	guardRequireBefore(t, events, "answer", "advance")
	if got := events.count("answer"); got != 1 {
		t.Fatalf("acknowledgements = %d, want exactly one", got)
	}
	if got := profiles.applies; got != 1 {
		t.Fatalf("setting changes = %d, want one", got)
	}
	var revision int64
	if err := db.QueryRowContext(ctx,
		`SELECT revision FROM telegram_menus WHERE user_id=?`, failureUserID).Scan(&revision); err != nil {
		t.Fatalf("read committed revision: %v", err)
	}
	if revision != 2 {
		t.Fatalf("revision = %d, want exactly one commit", revision)
	}
}
