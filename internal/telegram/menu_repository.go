package telegram

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"energy-mk/internal/store"
)

const (
	menuTTL            = 24 * time.Hour
	menuCleanupLimit   = 100
	menuStackLimit     = 16
	menuCallbackPrefix = "v1:"
	menuHandleLength   = 16
)

// MenuDraft stores only bounded UI selections, not profile setup scope.
// QuietBoundary is empty until composition starts, or "start" or "end".
// QuietStart and QuietEnd are minute-of-day values when their flags are set.
type MenuDraft struct {
	QuietBoundary      string `json:"quiet_boundary,omitempty"`
	QuietHour          int    `json:"quiet_hour,omitempty"`
	QuietMinute        int    `json:"quiet_minute,omitempty"`
	QuietStart         int    `json:"quiet_start,omitempty"`
	QuietEnd           int    `json:"quiet_end,omitempty"`
	QuietStartSet      bool   `json:"quiet_start_set,omitempty"`
	QuietEndSet        bool   `json:"quiet_end_set,omitempty"`
	DeleteConfirmation bool   `json:"delete_confirmation,omitempty"`
	TargetProfile      string `json:"target_profile,omitempty"`
}

// MenuState is the complete persisted navigation and composition state.
type MenuState struct {
	Screen MenuScreen
	Stack  []MenuScreen
	Draft  MenuDraft
}

func (s MenuState) validate() error {
	if !s.Screen.valid() || len(s.Stack) > menuStackLimit {
		return ErrCallbackRejected
	}
	for _, screen := range s.Stack {
		if !screen.valid() {
			return ErrCallbackRejected
		}
	}
	d := s.Draft
	if d.QuietBoundary != "" && d.QuietBoundary != "start" && d.QuietBoundary != "end" ||
		d.QuietHour < 0 || d.QuietHour > 23 || d.QuietMinute < 0 || d.QuietMinute > 59 ||
		d.QuietStart < 0 || d.QuietStart >= 1440 || d.QuietEnd < 0 || d.QuietEnd >= 1440 ||
		d.TargetProfile != "" && d.TargetProfile != "home" && d.TargetProfile != "work" && d.TargetProfile != "family" {
		return ErrCallbackRejected
	}
	return nil
}

func (s MenuState) encode() (stack, draft string, err error) {
	if err := s.validate(); err != nil {
		return "", "", err
	}
	stackJSON, err := json.Marshal(s.Stack)
	if err != nil {
		return "", "", fmt.Errorf("encode menu stack: %w", err)
	}
	draftJSON, err := json.Marshal(s.Draft)
	if err != nil {
		return "", "", fmt.Errorf("encode menu draft: %w", err)
	}
	return string(stackJSON), string(draftJSON), nil
}

// PersistedMenu is a persisted menu revision. MessageID is zero before binding.
type MenuEntry struct {
	Token                     string
	UserID, ChatID, MessageID int64
	State                     MenuState
	Revision                  int64
	ExpiresAt                 time.Time
}

// MenuBinding is the identity and accessible private message of an incoming callback.
type MenuBinding struct {
	UserID, ChatID, MessageID int64
	Private, Accessible       bool
}

type MenuRepository struct{ db *sql.DB }

func NewMenuRepository(db *sql.DB) *MenuRepository { return &MenuRepository{db: db} }

// Transact shares one write transaction with the profile/draft service.
func (r *MenuRepository) Transact(ctx context.Context, fn func(*sql.Tx) error) error {
	return store.WithTx(ctx, r.db, fn)
}

// CreatePending replaces only the live menus of the same screen group, derived
// from state: a profile scope, silence, or shared settings menu opened
// elsewhere stays actionable because its displayed values did not change. No
// button is issued until Bind commits, after the caller's external send
// succeeds.
func (r *MenuRepository) CreatePending(ctx context.Context, tx *sql.Tx, userID, chatID int64, state MenuState, now time.Time) (MenuEntry, error) {
	if userID <= 0 || chatID <= 0 {
		return MenuEntry{}, ErrUnsupportedChat
	}
	stack, draft, err := state.encode()
	if err != nil {
		return MenuEntry{}, fmt.Errorf("create pending menu: %w", err)
	}
	if _, err := store.DeleteExpiredTelegramMenus(ctx, tx, now, menuCleanupLimit); err != nil {
		return MenuEntry{}, err
	}
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return MenuEntry{}, fmt.Errorf("generate menu token: %w", err)
	}
	menu := MenuEntry{
		Token: base64.RawURLEncoding.EncodeToString(nonce[:]), UserID: userID, ChatID: chatID,
		State: state, Revision: 1, ExpiresAt: now.Add(menuTTL),
	}
	stamp := store.TelegramMenuTime(now)
	screens, profileKey := menuOpenScope(state)
	if err := store.ExpireTelegramMenusScoped(ctx, tx, userID, "", screens, profileKey, now); err != nil {
		return MenuEntry{}, err
	}
	result, err := tx.ExecContext(ctx, `INSERT INTO telegram_menus
(token,user_id,chat_id,screen,stack,draft,revision,expires_at,created_at,updated_at)
SELECT ?,id,?,?,?,?,1,?,?,? FROM users WHERE id=? AND chat_id=? AND deletion_requested=0`,
		menu.Token, chatID, state.Screen, stack, draft, store.TelegramMenuTime(menu.ExpiresAt), stamp, stamp, userID, chatID)
	if err := requireMenuRow(result, err, "insert pending menu"); err != nil {
		return MenuEntry{}, err
	}
	return menu, nil
}

// DeletePending removes an unbound row following an unsuccessful send.
func (r *MenuRepository) DeletePending(ctx context.Context, tx *sql.Tx, menu MenuEntry) error {
	if _, err := tx.ExecContext(ctx, `DELETE FROM telegram_menus WHERE token=? AND message_id IS NULL`, menu.Token); err != nil {
		return fmt.Errorf("delete pending menu: %w", err)
	}
	return nil
}

// Bind associates the sent message and issues revision-1 handles atomically.
func (r *MenuRepository) Bind(ctx context.Context, tx *sql.Tx, menu MenuEntry, messageID int64, buttons []MenuButton, now time.Time) ([]string, error) {
	if messageID <= 0 {
		return nil, ErrMenuUnbound
	}
	if err := validateMenuButtons(buttons); err != nil {
		return nil, err
	}
	stamp := store.TelegramMenuTime(now)
	result, err := tx.ExecContext(ctx, `UPDATE telegram_menus SET message_id=?,updated_at=?
WHERE token=? AND user_id=? AND chat_id=? AND revision=1 AND message_id IS NULL AND expires_at>?`,
		messageID, stamp, menu.Token, menu.UserID, menu.ChatID, stamp)
	if err := requireMenuRow(result, err, "bind menu message"); err != nil {
		return nil, err
	}
	return issueMenuButtons(ctx, tx, menu.Token, 1, buttons, stamp)
}

// Resolve validates the envelope, binding, revision, expiry, and action. Pass
// the write transaction to recheck just before applying a prepared change.
func (r *MenuRepository) Resolve(ctx context.Context, tx *sql.Tx, data string, binding MenuBinding, now time.Time) (MenuEntry, MenuButton, error) {
	if !binding.Private || !binding.Accessible || binding.MessageID <= 0 || binding.UserID <= 0 || binding.ChatID <= 0 {
		return MenuEntry{}, MenuButton{}, ErrCallbackRejected
	}
	handle, err := parseMenuHandle(data)
	if err != nil {
		return MenuEntry{}, MenuButton{}, err
	}
	var executor interface {
		QueryRowContext(context.Context, string, ...any) *sql.Row
	} = r.db
	if tx != nil {
		executor = tx
	}
	var menu MenuEntry
	var button MenuButton
	var messageID sql.NullInt64
	var issued int64
	var stack, draft, expires string
	err = executor.QueryRowContext(ctx, `SELECT m.token,m.user_id,m.chat_id,m.message_id,m.screen,m.stack,m.draft,m.revision,m.expires_at,
 b.action,b.target,b.issued_revision FROM telegram_menu_buttons b JOIN telegram_menus m ON m.token=b.menu_token
 WHERE b.handle=?`, handle).Scan(&menu.Token, &menu.UserID, &menu.ChatID, &messageID, &menu.State.Screen,
		&stack, &draft, &menu.Revision, &expires, &button.Action, &button.Target, &issued)
	if errors.Is(err, sql.ErrNoRows) {
		return MenuEntry{}, MenuButton{}, ErrMenuExpired
	}
	if err != nil {
		return MenuEntry{}, MenuButton{}, fmt.Errorf("resolve menu button: %w", err)
	}
	if issued != menu.Revision || expires <= store.TelegramMenuTime(now) {
		return MenuEntry{}, MenuButton{}, ErrMenuExpired
	}
	if !messageID.Valid {
		return MenuEntry{}, MenuButton{}, ErrMenuUnbound
	}
	menu.MessageID = messageID.Int64
	if menu.UserID != binding.UserID || menu.ChatID != binding.ChatID || menu.MessageID != binding.MessageID {
		return MenuEntry{}, MenuButton{}, ErrCallbackRejected
	}
	if err := button.Validate(); err != nil {
		return MenuEntry{}, MenuButton{}, err
	}
	if menu.ExpiresAt, err = time.Parse(time.RFC3339Nano, expires); err != nil {
		return MenuEntry{}, MenuButton{}, fmt.Errorf("decode menu expiry: %w", err)
	}
	if err := json.Unmarshal([]byte(stack), &menu.State.Stack); err != nil {
		return MenuEntry{}, MenuButton{}, fmt.Errorf("decode menu stack: %w", err)
	}
	if err := json.Unmarshal([]byte(draft), &menu.State.Draft); err != nil {
		return MenuEntry{}, MenuButton{}, fmt.Errorf("decode menu draft: %w", err)
	}
	if err := menu.State.validate(); err != nil {
		return MenuEntry{}, MenuButton{}, err
	}
	return menu, button, nil
}

// Advance replaces handles and advances only the expected bound revision.
// A caller may include profile changes and cross-menu expiry in the same tx.
func (r *MenuRepository) Advance(ctx context.Context, tx *sql.Tx, menu MenuEntry, state MenuState, buttons []MenuButton, now time.Time) ([]string, error) {
	if menu.MessageID <= 0 {
		return nil, ErrMenuUnbound
	}
	stack, draft, err := state.encode()
	if err != nil {
		return nil, err
	}
	if err := validateMenuButtons(buttons); err != nil {
		return nil, err
	}
	stamp := store.TelegramMenuTime(now)
	result, err := tx.ExecContext(ctx, `UPDATE telegram_menus SET screen=?,stack=?,draft=?,revision=revision+1,updated_at=?
WHERE token=? AND user_id=? AND chat_id=? AND message_id=? AND revision=? AND expires_at>?`,
		state.Screen, stack, draft, stamp, menu.Token, menu.UserID, menu.ChatID, menu.MessageID, menu.Revision, stamp)
	if err := requireMenuRow(result, err, "advance menu revision"); err != nil {
		return nil, err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM telegram_menu_buttons WHERE menu_token=?`, menu.Token); err != nil {
		return nil, fmt.Errorf("replace menu buttons: %w", err)
	}
	return issueMenuButtons(ctx, tx, menu.Token, menu.Revision+1, buttons, stamp)
}

func requireMenuRow(result sql.Result, err error, operation string) error {
	if err != nil {
		return fmt.Errorf("%s: %w", operation, err)
	}
	count, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("%s: count affected rows: %w", operation, err)
	}
	if count != 1 {
		return fmt.Errorf("%s: %w", operation, ErrMenuExpired)
	}
	return nil
}

func validateMenuButtons(buttons []MenuButton) error {
	for _, b := range buttons {
		if err := b.Validate(); err != nil {
			return fmt.Errorf("issue menu button: %w", err)
		}
	}
	return nil
}

func issueMenuButtons(ctx context.Context, tx *sql.Tx, token string, revision int64, buttons []MenuButton, stamp string) ([]string, error) {
	data := make([]string, len(buttons))
	for i, button := range buttons {
		var nonce [12]byte
		if _, err := rand.Read(nonce[:]); err != nil {
			return nil, fmt.Errorf("generate menu button handle: %w", err)
		}
		var envelope [len(menuCallbackPrefix) + menuHandleLength]byte
		copy(envelope[:], menuCallbackPrefix)
		base64.RawURLEncoding.Encode(envelope[len(menuCallbackPrefix):], nonce[:])
		data[i] = string(envelope[:])
		handle, err := parseMenuHandle(data[i])
		if err != nil {
			return nil, fmt.Errorf("construct menu callback data: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO telegram_menu_buttons
(handle,menu_token,action,target,issued_revision,created_at) VALUES (?,?,?,?,?,?)`,
			handle, token, button.Action, button.Target, revision, stamp); err != nil {
			return nil, fmt.Errorf("store menu button: %w", err)
		}
	}
	return data, nil
}

func parseMenuHandle(data string) (string, error) {
	if len(data) != len(menuCallbackPrefix)+menuHandleLength || len(data) > 64 || data[:len(menuCallbackPrefix)] != menuCallbackPrefix {
		return "", ErrCallbackRejected
	}
	handle := data[len(menuCallbackPrefix):]
	for i := range len(handle) {
		b := handle[i]
		if !(b >= '0' && b <= '9' || b >= 'A' && b <= 'Z' || b >= 'a' && b <= 'z' || b == '-' || b == '_') {
			return "", ErrCallbackRejected
		}
	}
	return handle, nil
}
