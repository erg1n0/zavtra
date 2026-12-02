package telegram

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"strings"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/identity"
	"energy-mk/internal/profile"
	"energy-mk/internal/schedule/model"
)

// User-visible callback outcomes. A generic notice names both command routes
// because one menu may belong to shared settings or to profile scope.
const (
	MenuExpiredText              = "Меню налаштувань застаріло. Відкрийте /profiles для профілів або /config для спільних налаштувань."
	MenuUnavailableText          = "Цей варіант більше недоступний. Відкрийте /profiles або /config для оновлених варіантів."
	MenuCurrentToast             = "Уже поточно."
	MenuSavedEditFailedText      = "Налаштування збережено, але меню не вдалося оновити. Відкрийте /config або /profiles, щоб побачити поточні значення."
	MenuNavigationEditFailedText = "Меню не вдалося оновити. Налаштування не змінено. Відкрийте /config або /profiles."
	MenuDeletionRecordedText     = "Запит на видалення записано. Нові сповіщення не надсилатимуться. Меню більше не створюватимуться."
	MenuDeleteConfirmFailedText  = "Не вдалося записати запит на видалення. Спробуйте пізніше через /config."
	MenuAttachUnconfirmedText    = "Меню не вдалося підтвердити. Відкрийте /config або /profiles, щоб відкрити його знову."
	MenuPersistenceNoticeText    = "Не вдалося виконати зміну. Відкрийте /config або /profiles і спробуйте ще раз."
	MenuClosedText               = "Меню закрито. Відкрити знову: /config або /profiles."
	MenuCloseFailedText          = "Не вдалося прибрати меню. Відкрийте /config або /profiles, щоб продовжити."
	MenuScopeConflictText        = "Цей регіон, оператор і черга вже зайняті профілем %s. Виберіть іншу чергу в /profiles."
	MenuSlotTakenText            = "Цей профіль уже налаштований. Відкрийте /profiles, щоб змінити його."
)

// Screen groups for scoped invalidation. A member-shared settings write expires
// only the shared screens, a committed scope edit expires only menus bound to
// that profile, and a silence toggle expires only the silence screen.
var (
	sharedSettingsScreens = []string{
		"settings_root", "alerts", "lead",
		"quiet_start_hour", "quiet_start_minute", "quiet_end_hour", "quiet_end_minute",
	}
	profileScopeScreens = []string{"setup_region", "setup_operator", "setup_queue"}
	silenceScreens      = []string{"silence", "profile_settings"}
)

// menuInvalidation names the menus one committed change made stale. Staged
// scope steps and draft clears commit no displayed value, so they expire
// nothing.
func menuInvalidation(change *MenuUpdate) ([]string, string) {
	if change == nil {
		return nil, ""
	}
	switch change.Kind {
	case menuKindAlerts, menuKindLead, menuKindQuiet, menuKindEmergency:
		return sharedSettingsScreens, ""
	case menuKindQueue:
		key := menuProfileKey(change.TargetProfile)
		if key == "" {
			key = "home"
		}
		return profileScopeScreens, key
	case menuKindSilence:
		return silenceScreens, ""
	default:
		return nil, ""
	}
}

// menuOpenScope names the live menus a newly opened menu replaces: only its own
// screen group. A profile scope, silence, or shared settings menu opened
// elsewhere stays actionable because opening a menu changes no displayed value.
func menuOpenScope(state MenuState) ([]string, string) {
	switch state.Screen {
	case "profiles":
		return []string{"profiles"}, ""
	case "silence":
		return silenceScreens, ""
	case "setup_region", "setup_operator", "setup_queue":
		return profileScopeScreens, menuProfileKey(state.Draft.TargetProfile)
	default:
		return sharedSettingsScreens, ""
	}
}

// menuListInvalidation names member-level list menus whose displayed contents
// a committed change made stale. /profiles shows every slot's scope and
// silence state, and /silence lists every configured profile, so a scope or
// silence commit expires both lists; a newly configured slot also adds an
// entry to /silence.
func menuListInvalidation(change *MenuUpdate) []string {
	if change == nil {
		return nil
	}
	switch change.Kind {
	case menuKindQueue, menuKindSilence:
		return []string{"profiles", "silence", "profile_settings"}
	default:
		return nil
	}
}

var errMenuUnavailable = errors.New("menu choice unavailable")

// MenuOpenKind selects the entry point used to open a new menu message.
type MenuOpenKind string

const (
	MenuOpenStart    MenuOpenKind = "start"
	MenuOpenConfig   MenuOpenKind = "config"
	MenuOpenDND      MenuOpenKind = "dnd"
	MenuOpenSilence  MenuOpenKind = "silence"
	MenuOpenProfiles MenuOpenKind = "profiles"
)

// MenuView is the menu-facing profile and setup state supplied by the profile
// service. It carries no locality or address capability.
type MenuView struct {
	Step              string
	Configured        bool
	Region            string
	Operator          string
	Queue             string
	DraftRegion       string
	DraftOperator     string
	Regions           []Option
	Operators         []Option
	Queues            []Option
	LeadMinutes       int
	Alerts            AlertToggles
	QuietHours        *QuietWindow
	Paused            bool
	EmergencyBypass   bool
	DeletionRequested bool
	Profiles          []MenuProfile
	Slots             []MenuProfile
}

// ProfileView converts the menu view for the shared renderer.
func (v MenuView) ProfileView() ProfileView {
	return ProfileView{
		Step:              v.Step,
		Configured:        v.Configured,
		Region:            model.RegionID(v.Region),
		Operator:          model.OperatorID(v.Operator),
		Queue:             model.QueueKey(v.Queue),
		Regions:           v.Regions,
		Operators:         v.Operators,
		Queues:            v.Queues,
		LeadMinutes:       v.LeadMinutes,
		Alerts:            v.Alerts,
		QuietHours:        v.QuietHours,
		Paused:            v.Paused,
		EmergencyBypass:   v.EmergencyBypass,
		DeletionRequested: v.DeletionRequested,
		Profiles:          v.Profiles,
		Slots:             v.Slots,
	}
}

// MenuTransport is the Telegram surface a menu needs: one acknowledgement, one
// edit, one send-with-result for the initial bind, and an independent notice.
type MenuTransport interface {
	AnswerCallbackQuery(ctx context.Context, callbackQueryID, text string) error
	EditMessageText(ctx context.Context, chatID identity.ChatID, messageID int64, text string, markup *InlineKeyboardMarkup) error
	EditMessageReplyMarkup(ctx context.Context, chatID identity.ChatID, messageID int64, markup *InlineKeyboardMarkup) error
	SendMessageResult(ctx context.Context, chatID identity.ChatID, text string) (Message, error)
	SendMessage(ctx context.Context, chatID identity.ChatID, text string) error
}

// MenuStore is the persisted menu lifecycle shared with the profile
// transaction.
type MenuStore interface {
	Transact(ctx context.Context, fn func(*sql.Tx) error) error
	CreatePending(ctx context.Context, tx *sql.Tx, userID, chatID int64, state MenuState, now time.Time) (MenuEntry, error)
	DeletePending(ctx context.Context, tx *sql.Tx, menu MenuEntry) error
	Bind(ctx context.Context, tx *sql.Tx, menu MenuEntry, messageID int64, buttons []MenuButton, now time.Time) ([]string, error)
	Resolve(ctx context.Context, tx *sql.Tx, data string, binding MenuBinding, now time.Time) (MenuEntry, MenuButton, error)
	Advance(ctx context.Context, tx *sql.Tx, menu MenuEntry, state MenuState, buttons []MenuButton, now time.Time) ([]string, error)
	ExpireOthers(ctx context.Context, tx *sql.Tx, userID int64, keepToken string, now time.Time) error
	ExpireScoped(ctx context.Context, tx *sql.Tx, userID int64, keepToken string, screens []string, profileKey string, now time.Time) error
	RemoveAll(ctx context.Context, tx *sql.Tx, userID int64) error
}

// MenuProfiles exposes the transaction-bound view and atomic interactive apply.
type MenuProfiles interface {
	View(ctx context.Context, userID identity.UserID) (ProfileView, error)
	WithTx(tx *sql.Tx) MenuProfiles
	ApplyInteractive(ctx context.Context, userID identity.UserID, change MenuUpdate) (ProfileView, error)
	RequestDeletion(ctx context.Context, userID identity.UserID) (DeletionStatus, error)
}

// menuViewProvider is implemented by the production adapter to expose the
// revalidated durable setup draft for one fixed slot.
type menuViewProvider interface {
	MenuViewFor(ctx context.Context, userID identity.UserID, target string) (MenuView, error)
}

// MenuHandlerOptions configures callback handling and menu opening.
type MenuHandlerOptions struct {
	Profiles  MenuProfiles
	Menus     MenuStore
	Transport MenuTransport
	Clock     clock.Clock
	Logger    *slog.Logger
	Timeout   time.Duration
	// Ops is the per-member operation guard shared with the router's typed
	// settings writes. A nil value gets a private guard, which is correct for
	// a standalone handler and for tests.
	Ops *memberOps
}

// MenuHandler processes one callback query and opens bound menus.
type MenuHandler struct {
	profiles  MenuProfiles
	menus     MenuStore
	transport MenuTransport
	clock     clock.Clock
	logger    *slog.Logger
	timeout   time.Duration
	ops       *memberOps
}

// NewMenuHandler validates dependencies.
func NewMenuHandler(options MenuHandlerOptions) (*MenuHandler, error) {
	if options.Profiles == nil || options.Menus == nil || options.Transport == nil {
		return nil, fmt.Errorf("telegram menu handler: missing dependency")
	}
	if options.Clock == nil {
		options.Clock = clock.SystemClock{}
	}
	if options.Logger == nil {
		options.Logger = slog.New(slog.DiscardHandler)
	}
	if options.Timeout <= 0 {
		options.Timeout = defaultCommandTimeout
	}
	if options.Ops == nil {
		options.Ops = newMemberOps()
	}
	return &MenuHandler{
		profiles: options.Profiles, menus: options.Menus, transport: options.Transport,
		clock: options.Clock, logger: options.Logger, timeout: options.Timeout,
		ops: options.Ops,
	}, nil
}

// Handle validates one callback, detects an unchanged render, commits the
// absolute change with the menu transition, acknowledges it exactly once with
// the resulting outcome, then edits or sends one independent notice. An action
// whose render, profile, draft, and stack all equal the current state only
// answers with a short toast.
func (h *MenuHandler) Handle(ctx context.Context, update Update) error {
	query := update.CallbackQuery
	if query == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, h.timeout)
	defer cancel()

	message, accessible := query.AccessibleMessage()
	if query.From == nil || query.ID == "" || message == nil || !accessible || message.Chat.Type != "private" {
		return h.answer(ctx, update.UpdateID, query.ID, MenuExpiredText)
	}
	binding := MenuBinding{
		UserID: query.From.ID, ChatID: message.Chat.ID, MessageID: message.MessageID,
		Private: message.Chat.Type == "private", Accessible: accessible,
	}
	// Hold the member's single operation slot from the final validation
	// through commit, so no other same-member path can change the revision or
	// the settings this callback validated.
	release, err := h.ops.acquire(ctx, query.From.ID)
	if err != nil {
		return h.answer(ctx, update.UpdateID, query.ID, MenuExpiredText)
	}
	defer release()
	// Read the clock only after the guard is held: a callback that waited for
	// another same-member operation must be validated against the time it
	// actually reached the guarded section, not against its queue entry time.
	now := h.clock.Now().UTC()
	menu, button, err := h.menus.Resolve(ctx, nil, query.Data, binding, now)
	if err != nil {
		if errors.Is(err, ErrMenuExpired) || errors.Is(err, ErrCallbackRejected) || errors.Is(err, ErrMenuUnbound) {
			return h.answer(ctx, update.UpdateID, query.ID, MenuExpiredText)
		}
		return h.fail(ctx, identity.ChatID(message.Chat.ID), MenuPersistenceNoticeText, err)
	}
	userID := identity.UserID(menu.UserID)
	view, err := h.menuView(ctx, userID, menu.State.Draft.TargetProfile)
	if err != nil {
		return h.fail(ctx, identity.ChatID(message.Chat.ID), MenuPersistenceNoticeText, err)
	}
	current := view
	state := normalizeMenuState(current, menu.State)
	nextState, change, err := menuReduce(current, state, button)
	if err != nil {
		text := MenuUnavailableText
		if errors.Is(err, ErrCallbackRejected) {
			text = MenuExpiredText
		}
		return h.answer(ctx, update.UpdateID, query.ID, text)
	}
	oldText := menuText(current, state)
	if err := validateMenuChoice(view, button); err != nil {
		return h.answer(ctx, update.UpdateID, query.ID, MenuUnavailableText)
	}
	nextProfile := view
	if change != nil && change.Kind != menuKindClearDraft && change.Kind != "delete" {
		nextProfile = applyMenuUpdate(view, *change)
	} else if change != nil && change.Kind == menuKindClearDraft {
		if view.Configured {
			nextProfile.Step, nextProfile.Configured = "complete", true
		} else {
			nextProfile = menuEntryProfile(view)
		}
	}
	// An absolute choice that would change nothing normally answers once with
	// the "already current" toast and issues no write, no edit, and no
	// revision rotation. An unchanged render alone cannot prove the press is
	// still current: a concurrent press may advance the revision between
	// Resolve and the state read above, leaving this callback with a stale
	// snapshot of an action the winner already applied. Re-resolve the
	// handle so a revision that the winner replaced is answered as expired
	// instead of being misreported as an idempotent no-op.
	if button.Action != "cancel" && sameRender(oldText, view, nextProfile, nextState, state, change) {
		if _, _, err := h.menus.Resolve(ctx, nil, query.Data, binding, now); err != nil {
			if errors.Is(err, ErrMenuExpired) || errors.Is(err, ErrCallbackRejected) || errors.Is(err, ErrMenuUnbound) {
				return h.answer(ctx, update.UpdateID, query.ID, MenuExpiredText)
			}
			return h.fail(ctx, identity.ChatID(message.Chat.ID), MenuPersistenceNoticeText, err)
		}
		return h.answer(ctx, update.UpdateID, query.ID, MenuCurrentToast)
	}
	if button.Action == "cancel" {
		return h.closeMenu(ctx, update, menu, nextState, change, now, binding)
	}
	// Final bound/expiry/revision validation under the member guard, then the
	// single acknowledgement before the write transaction opens. The guard
	// keeps the validated revision stable through commit, so the network
	// acknowledgement never holds the shared database connection.
	finalMenu, _, err := h.menus.Resolve(ctx, nil, query.Data, binding, now)
	if err != nil {
		if errors.Is(err, ErrMenuExpired) || errors.Is(err, ErrCallbackRejected) || errors.Is(err, ErrMenuUnbound) {
			return h.answer(ctx, update.UpdateID, query.ID, MenuExpiredText)
		}
		return h.fail(ctx, identity.ChatID(message.Chat.ID), MenuPersistenceNoticeText, err)
	}
	menu = finalMenu
	h.ack(ctx, update.UpdateID, query.ID)
	if change != nil && change.Kind == "delete" {
		// The terminal deletion transaction writes under the already-held guard
		// and never acknowledges the callback a second time.
		txErr := h.menus.Transact(ctx, func(tx *sql.Tx) error {
			if _, err := h.profiles.WithTx(tx).RequestDeletion(ctx, userID); err != nil {
				return err
			}
			return h.menus.RemoveAll(ctx, tx, menu.UserID)
		})
		if txErr != nil {
			if errors.Is(txErr, ErrMenuExpired) || errors.Is(txErr, ErrMenuUnbound) {
				return nil
			}
			return h.fail(ctx, identity.ChatID(menu.ChatID), MenuDeleteConfirmFailedText, txErr)
		}
		if err := h.transport.EditMessageText(ctx, identity.ChatID(menu.ChatID), menu.MessageID,
			MenuDeletionRecordedText, nil); err != nil {
			h.logger.Error("telegram callback edit failed", "stage", "callback_edit", "result", "unconfirmed",
				"update_id", update.UpdateID, "error_class", classOf(err), "attempt", 1)
			h.notice(ctx, identity.ChatID(menu.ChatID), MenuDeletionRecordedText)
		}
		return nil
	}

	var data []string
	var nextButtons []MenuButton
	txErr := h.menus.Transact(ctx, func(tx *sql.Tx) error {
		txProfiles := h.profiles.WithTx(tx)
		if change != nil {
			updated, err := txProfiles.ApplyInteractive(ctx, userID, *change)
			if err != nil {
				return err
			}
			nextProfile = updated
		} else if nextState.Draft.TargetProfile != menu.State.Draft.TargetProfile {
			// A slot selection rebinds the flow to another fixed profile.
			// Read that slot through the same transaction so the rendered
			// scope matches the revision advanced below instead of the scope
			// of the slot that was on screen before the selection.
			scoped, err := menuViewFor(ctx, txProfiles, userID, nextState.Draft.TargetProfile)
			if err != nil {
				return err
			}
			nextProfile = scoped
		}
		nextState = normalizeMenuState(nextProfile, nextState)
		nextButtons = menuButtons(nextProfile, nextState)
		data, err = h.menus.Advance(ctx, tx, menu, nextState, nextButtons, now)
		if err != nil {
			return err
		}
		if screens, profileKey := menuInvalidation(change); screens != nil {
			if err := h.menus.ExpireScoped(ctx, tx, menu.UserID, menu.Token, screens, profileKey, now); err != nil {
				return err
			}
		}
		if screens := menuListInvalidation(change); screens != nil {
			return h.menus.ExpireScoped(ctx, tx, menu.UserID, menu.Token, screens, "", now)
		}
		return nil
	})
	if txErr != nil {
		return h.failChange(ctx, identity.ChatID(menu.ChatID), txErr)
	}
	nextText := menuText(nextProfile, nextState)
	markup := menuMarkup(nextProfile, nextButtons, data)
	var editErr error
	attempts := 1
	if nextText == oldText {
		editErr = h.transport.EditMessageReplyMarkup(ctx, identity.ChatID(menu.ChatID), menu.MessageID, markup)
	} else {
		editErr = h.transport.EditMessageText(ctx, identity.ChatID(menu.ChatID), menu.MessageID, nextText, markup)
	}
	if editErr != nil && editRetryable(editErr) {
		attempts++
		if nextText == oldText {
			editErr = h.transport.EditMessageReplyMarkup(ctx, identity.ChatID(menu.ChatID), menu.MessageID, markup)
		} else {
			editErr = h.transport.EditMessageText(ctx, identity.ChatID(menu.ChatID), menu.MessageID, nextText, markup)
		}
	}
	if editErr != nil {
		h.logger.Error("telegram callback edit failed", "stage", "callback_edit", "result", "unconfirmed",
			"update_id", update.UpdateID, "error_class", classOf(editErr), "attempt", attempts)
		notice := MenuNavigationEditFailedText
		if change != nil && change.Kind != menuKindClearDraft {
			notice = MenuSavedEditFailedText
		}
		h.notice(ctx, identity.ChatID(menu.ChatID), notice)
		return nil
	}
	h.logger.Info("telegram callback applied", "stage", "callback", "result", "ok", "update_id", update.UpdateID)
	return nil
}

// Open sends a new menu text without a keyboard, binds the returned message id
// with revision-1 handles, then attaches the keyboard exactly once.
func (h *MenuHandler) Open(ctx context.Context, userID identity.UserID, chatID identity.ChatID, kind MenuOpenKind) error {
	ctx, cancel := context.WithTimeout(ctx, h.timeout)
	defer cancel()
	// Opening a menu is one member operation: the view read, the replacement
	// of the same screen group, and the bind commit together, so a concurrent
	// same-member operation can never interleave with a half-bound menu.
	release, err := h.ops.acquire(ctx, int64(userID))
	if err != nil {
		return err
	}
	defer release()
	// Read the clock after the guard so a queued open creates and binds its
	// menu with the time it actually ran, not with its queue entry time.
	now := h.clock.Now().UTC()
	view, err := h.menuView(ctx, userID, "")
	if err != nil {
		return err
	}
	state := menuEntryState(view)
	switch kind {
	case MenuOpenDND:
		state = MenuState{Screen: "quiet_start_hour", Stack: []MenuScreen{"settings_root"}}
	case MenuOpenSilence:
		state = MenuState{Screen: "silence"}
	case MenuOpenProfiles:
		state = MenuState{Screen: "profiles"}
	case MenuOpenStart:
		// Onboarding keeps the durable entry step so setup resumes where it
		// stopped.
	case MenuOpenConfig:
		// The member-shared settings surface is independent of the active
		// slot's completeness; profile scope is edited only through
		// /profiles.
		state = MenuState{Screen: "settings_root"}
	}
	text := menuText(view, state)
	if kind == MenuOpenStart {
		text = "<b>Розклад відключень</b>\nЦей бот показує графік відключень і надсилає сповіщення за вашими налаштуваннями.\n\n" + text
	}
	var menu MenuEntry
	if err := h.menus.Transact(ctx, func(tx *sql.Tx) error {
		menu, err = h.menus.CreatePending(ctx, tx, int64(userID), int64(chatID), state, now)
		return err
	}); err != nil {
		return err
	}
	sent, err := h.transport.SendMessageResult(ctx, chatID, text)
	if err != nil {
		_ = h.menus.Transact(ctx, func(tx *sql.Tx) error { return h.menus.DeletePending(ctx, tx, menu) })
		return err
	}
	buttons := menuButtons(view, state)
	var data []string
	if err := h.menus.Transact(ctx, func(tx *sql.Tx) error {
		data, err = h.menus.Bind(ctx, tx, menu, sent.MessageID, buttons, now)
		return err
	}); err != nil {
		return err
	}
	markup := menuMarkup(view, buttons, data)
	if err := h.transport.EditMessageReplyMarkup(ctx, chatID, sent.MessageID, markup); err != nil {
		h.logger.Error("telegram menu keyboard attach unconfirmed", "stage", "menu_attach", "result", "unconfirmed",
			"error_class", classOf(err))
		h.notice(ctx, chatID, MenuAttachUnconfirmedText)
	}
	return nil
}

func (h *MenuHandler) answer(ctx context.Context, updateID int64, callbackID, text string) error {
	if err := h.transport.AnswerCallbackQuery(ctx, callbackID, text); err != nil {
		h.logger.Error("telegram callback answer failed", "stage", "callback_ack", "result", "error",
			"update_id", updateID, "error_class", classOf(err), "attempt", 1)
	}
	return nil
}

// ack stops the client progress indicator with one best-effort empty answer.
// Its failure is logged once at this boundary and never blocks the action.
func (h *MenuHandler) ack(ctx context.Context, updateID int64, callbackID string) {
	if err := h.transport.AnswerCallbackQuery(ctx, callbackID, ""); err != nil {
		h.logger.Error("telegram callback answer failed", "stage", "callback_ack", "result", "error",
			"update_id", updateID, "error_class", classOf(err), "attempt", 1)
	}
}

// fail sends the user-visible notice and returns the cause so the durable inbox
// retry policy owns the structured attempt and terminal diagnostics. Logging the
// cause here would duplicate the poller's per-attempt and dropped records.
func (h *MenuHandler) fail(ctx context.Context, chatID identity.ChatID, notice string, cause error) error {
	h.notice(ctx, chatID, notice)
	return cause
}

// failChange maps a rejected profile write to user-visible copy. A duplicate
// scope names the occupying fixed slot and points at /profiles; every other
// failure keeps the generic persistence notice.
func (h *MenuHandler) failChange(ctx context.Context, chatID identity.ChatID, cause error) error {
	var conflict *profile.ProfileScopeConflict
	if errors.As(cause, &conflict) && conflict.Name != "" {
		h.notice(ctx, chatID, fmt.Sprintf(MenuScopeConflictText, menuProfileDisplay(string(conflict.Name))))
		return nil
	}
	if errors.Is(cause, profile.ErrProfileScopeTaken) {
		h.notice(ctx, chatID, MenuScopeConflictText)
		return nil
	}
	if errors.Is(cause, profile.ErrProfileSlotTaken) {
		h.notice(ctx, chatID, MenuSlotTakenText)
		return nil
	}
	return h.fail(ctx, chatID, MenuPersistenceNoticeText, cause)
}

func (h *MenuHandler) notice(ctx context.Context, chatID identity.ChatID, text string) {
	if chatID == 0 || strings.TrimSpace(text) == "" {
		return
	}
	if err := h.transport.SendMessage(ctx, chatID, text); err != nil {
		h.logger.Error("telegram menu notice failed", "stage", "menu_notice", "result", "error", "error_class", classOf(err))
	}
}

// closeMenu applies any draft cleanup and removes the actionable keyboard
// without re-rendering a selection screen or the transparency text.
func (h *MenuHandler) closeMenu(ctx context.Context, update Update, menu MenuEntry, state MenuState, change *MenuUpdate, now time.Time, binding MenuBinding) error {
	userID := identity.UserID(menu.UserID)
	// Final validation under the member guard, then one acknowledgement before
	// the write transaction opens. The guard still covers the commit, so the
	// cancellation cannot lose its revision or hold the database during the
	// network acknowledgement.
	if _, _, err := h.menus.Resolve(ctx, nil, update.CallbackQuery.Data, binding, now); err != nil {
		if errors.Is(err, ErrMenuExpired) || errors.Is(err, ErrCallbackRejected) || errors.Is(err, ErrMenuUnbound) {
			return h.answer(ctx, update.UpdateID, update.CallbackQuery.ID, MenuExpiredText)
		}
		return h.fail(ctx, identity.ChatID(menu.ChatID), MenuPersistenceNoticeText, err)
	}
	h.ack(ctx, update.UpdateID, update.CallbackQuery.ID)
	txErr := h.menus.Transact(ctx, func(tx *sql.Tx) error {
		if change != nil {
			if _, err := h.profiles.WithTx(tx).ApplyInteractive(ctx, userID, *change); err != nil {
				return err
			}
		}
		_, err := h.menus.Advance(ctx, tx, menu, state, nil, now)
		return err
	})
	if txErr != nil {
		if errors.Is(txErr, ErrMenuExpired) || errors.Is(txErr, ErrMenuUnbound) {
			return nil
		}
		return h.fail(ctx, identity.ChatID(menu.ChatID), MenuPersistenceNoticeText, txErr)
	}
	empty := &InlineKeyboardMarkup{InlineKeyboard: [][]InlineKeyboardButton{}}
	editErr := h.transport.EditMessageText(ctx, identity.ChatID(menu.ChatID), menu.MessageID, MenuClosedText, empty)
	attempts := 1
	if editErr != nil && editRetryable(editErr) {
		attempts++
		editErr = h.transport.EditMessageText(ctx, identity.ChatID(menu.ChatID), menu.MessageID, MenuClosedText, empty)
	}
	if editErr != nil {
		h.logger.Error("telegram callback edit failed", "stage", "callback_edit", "result", "unconfirmed",
			"update_id", update.UpdateID, "error_class", classOf(editErr), "attempt", attempts)
		h.notice(ctx, identity.ChatID(menu.ChatID), MenuCloseFailedText)
		return nil
	}
	h.logger.Info("telegram callback applied", "stage", "callback", "result", "ok", "update_id", update.UpdateID)
	return nil
}

// validateMenuChoice rechecks a source-derived choice against the catalog that
// was just rendered, before any acknowledgement or write.
func validateMenuChoice(view ProfileView, button MenuButton) error {
	var options []Option
	var target string
	switch button.Action {
	case "set_region":
		options, target = view.Regions, strings.TrimPrefix(button.Target, "region:")
	case "set_operator":
		options, target = view.Operators, strings.TrimPrefix(button.Target, "operator:")
	case "set_queue":
		options, target = view.Queues, strings.TrimPrefix(button.Target, "queue:")
	default:
		return nil
	}
	for _, option := range options {
		if option.ID == target {
			return nil
		}
	}
	return errMenuUnavailable
}

// editRetryable allows one retry for a rate limit, a server failure, or a
// transport timeout. A 400 or 403 is final.
func editRetryable(err error) bool {
	var api *APIError
	if errors.As(err, &api) {
		return api.Code == 429 || api.Code >= 500
	}
	var transport *transportError
	return errors.As(err, &transport)
}

func classOf(err error) string {
	if err == nil {
		return ""
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "timeout"
	}
	if errors.Is(err, context.Canceled) {
		return "canceled"
	}
	return "transport"
}

// sameRender reports whether an action would produce no visible change: the
// rendered text, profile, draft, and stack all equal the current state. Any
// committed profile or menu change is never a no-op.
func sameRender(oldText string, oldProfile, newProfile ProfileView, nextState, oldState MenuState, change *MenuUpdate) bool {
	if change != nil {
		return false
	}
	if !reflect.DeepEqual(oldState, nextState) || !reflect.DeepEqual(oldProfile, newProfile) {
		return false
	}
	return oldText == menuText(newProfile, nextState)
}

// applyMenuUpdate predicts the post-commit view for rendering. The profile
// service remains the authority: it revalidates and applies the same change.
func applyMenuUpdate(view ProfileView, change MenuUpdate) ProfileView {
	switch change.Kind {
	case menuKindRegion:
		view.Region = model.RegionID(change.Region)
		view.Step = "choose_operator"
		applySlotScope(&view, change.TargetProfile, func(slot *MenuProfile) { slot.Region = change.Region })
	case menuKindOperator:
		view.Operator = model.OperatorID(change.Operator)
		view.Step = "choose_queue"
		applySlotScope(&view, change.TargetProfile, func(slot *MenuProfile) { slot.Operator = change.Operator })
	case menuKindQueue:
		view.Queue = model.QueueKey(change.Queue)
		view.Step, view.Configured = "complete", true
		applySlotScope(&view, change.TargetProfile, func(slot *MenuProfile) {
			slot.Queue, slot.Configured = change.Queue, true
		})
	case menuKindAlerts:
		view.Alerts = change.Alerts
	case menuKindLead:
		view.LeadMinutes = change.LeadMinutes
	case menuKindQuiet:
		view.QuietHours = change.QuietHours
	case menuKindSilence:
		for i := range view.Profiles {
			if menuProfileKey(view.Profiles[i].Name) == change.ProfileName {
				view.Profiles[i].Silent = change.Silent
			}
		}
		for i := range view.Slots {
			if menuProfileKey(view.Slots[i].Name) == change.ProfileName {
				view.Slots[i].Silent = change.Silent
			}
		}
	case menuKindEmergency:
		view.EmergencyBypass = change.Emergency
	}
	return view
}

// applySlotScope updates the slot-bound prediction only for a targeted
// /profiles flow; an untargeted edit still renders through the service.
func applySlotScope(view *ProfileView, target string, apply func(*MenuProfile)) {
	if target == "" {
		return
	}
	for i := range view.Slots {
		if menuProfileKey(view.Slots[i].Name) == target {
			apply(&view.Slots[i])
		}
	}
}

// menuEntryProfile keeps the durable setup step when a cancel discards a
// staged first-time selection; the draft itself lives in the profile service.
func menuEntryProfile(view ProfileView) ProfileView {
	if view.Step == "" {
		view.Step = "new"
	}
	view.Configured = false
	return view
}

func (h *MenuHandler) menuView(ctx context.Context, userID identity.UserID, target string) (ProfileView, error) {
	return menuViewFor(ctx, h.profiles, userID, target)
}

// menuViewFor reads the menu state of one fixed slot through the given profile
// surface. Passing the transaction-bound surface keeps the slot-specific read
// and the menu advance in one revision.
func menuViewFor(ctx context.Context, profiles MenuProfiles, userID identity.UserID, target string) (ProfileView, error) {
	if provider, ok := profiles.(menuViewProvider); ok {
		view, err := provider.MenuViewFor(ctx, userID, target)
		if err != nil {
			return ProfileView{}, err
		}
		return view.ProfileView(), nil
	}
	return profiles.View(ctx, userID)
}

// menuMarkup keeps region names and navigation on separate rows so a long
// region label is never truncated next to a back or close control.
func menuMarkup(view ProfileView, buttons []MenuButton, data []string) *InlineKeyboardMarkup {
	markup := &InlineKeyboardMarkup{InlineKeyboard: [][]InlineKeyboardButton{}}
	row := []InlineKeyboardButton{}
	navRow := []InlineKeyboardButton{}
	flush := func() {
		if len(row) > 0 {
			markup.InlineKeyboard = append(markup.InlineKeyboard, row)
			row = []InlineKeyboardButton{}
		}
	}
	flushNav := func() {
		if len(navRow) > 0 {
			markup.InlineKeyboard = append(markup.InlineKeyboard, navRow)
			navRow = []InlineKeyboardButton{}
		}
	}
	for i, button := range buttons {
		if i >= len(data) {
			break
		}
		item := InlineKeyboardButton{Text: menuButtonLabel(view, button), CallbackData: data[i]}
		switch button.Action {
		case "back", "cancel":
			flush()
			navRow = append(navRow, item)
		case "set_region":
			flush()
			flushNav()
			markup.InlineKeyboard = append(markup.InlineKeyboard, []InlineKeyboardButton{item})
		default:
			flushNav()
			row = append(row, item)
			if len(row) == 4 {
				flush()
			}
		}
	}
	flush()
	flushNav()
	return markup
}

func menuButtonLabel(view ProfileView, button MenuButton) string {
	prefix, value, _ := strings.Cut(button.Target, ":")
	switch button.Action {
	case "set_region":
		return optionName(view.Regions, value)
	case "set_operator":
		return optionName(view.Operators, value)
	case "set_queue":
		return optionName(view.Queues, value)
	case "navigate":
		switch value {
		case "setup_region":
			return "Регіон і черга"
		case "alerts":
			return "Сповіщення"
		case "lead":
			return "Попередження"
		case "quiet_start_hour":
			return "Тихі години"
		}
	case "back":
		return "Назад"
	case "cancel":
		return "Закрити"
	case "delete_request":
		return "Видалити дані"
	case "delete_confirm":
		return "Підтвердити видалення"
	case "set_all_alerts":
		if value == "on" {
			return "Усі: увімк"
		}
		return "Усі: вимк"
	case "toggle_alert":
		return menuAlertLabel(prefix, value == "on")
	case "step_lead", "set_lead":
		return fmt.Sprintf("−%s хв", value)
	case "set_quiet_hour":
		return value + ":00"
	case "set_quiet_minute":
		return ":" + value
	case "clear_quiet":
		return "Вимкнути тихі години"
	case "set_profile_silence":
		key, _, ok := menuSilenceTarget(button.Target)
		if !ok {
			return value
		}
		if prefix == "notifications" {
			return menuProfileNotificationLabel(view, key)
		}
		return menuProfileStatusLabel(view, key)
	case "select_profile":
		return menuProfileStatusLabel(view, value)
	case "add_profile":
		return "Додати " + menuProfileDisplay(value)
	case "set_emergency":
		if value == "on" {
			return "Екстрені: увімк"
		}
		return "Екстрені: вимк"
	}
	return value
}

// menuProfileStatusLabel renders a profile row's current silence state before
// its fixed name. The button's absolute target still names the action a press
// performs; the label never derives from that target.
func menuProfileStatusLabel(view ProfileView, key string) string {
	for _, profile := range view.Profiles {
		if menuProfileKey(profile.Name) == key {
			return profileStateLabel(key, profile.Silent)
		}
	}
	for _, slot := range view.Slots {
		if menuProfileKey(slot.Name) == key {
			return profileStateLabel(key, slot.Silent)
		}
	}
	return menuProfileDisplay(key)
}

func profileStateLabel(key string, silent bool) string {
	if silent {
		return "🔕 " + menuProfileDisplay(key)
	}
	return "🔔 " + menuProfileDisplay(key)
}

// menuProfileNotificationLabel renders the committed notification state of one
// profile. The absolute button target names the state a press would write.
func menuProfileNotificationLabel(view ProfileView, key string) string {
	for _, slot := range view.Slots {
		if menuProfileKey(slot.Name) == key {
			if slot.Silent {
				return "Сповіщення: вимкнено"
			}
			return "Сповіщення: увімкнено"
		}
	}
	for _, profile := range view.Profiles {
		if menuProfileKey(profile.Name) == key {
			if profile.Silent {
				return "Сповіщення: вимкнено"
			}
			return "Сповіщення: увімкнено"
		}
	}
	return "Сповіщення"
}

func menuAlertLabel(key string, enabled bool) string {
	var label string
	switch key {
	case "prewarning":
		label = "Попередження"
	case "start":
		label = "Початок"
	case "change":
		label = "Зміна"
	case "cancellation":
		label = "Скасування"
	case "restoration":
		label = "Відновлення"
	case "tomorrow_publication":
		label = "Завтра"
	case "tomorrow_revision":
		label = "Зміни на завтра"
	default:
		label = key
	}
	if enabled {
		return label + ": увімк"
	}
	return label + ": вимк"
}
