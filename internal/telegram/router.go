package telegram

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/clock"
	"energy-mk/internal/degradation"
	"energy-mk/internal/identity"
	"energy-mk/internal/logging"
)

const defaultCommandTimeout = 30 * time.Second

// RouterOptions configures command dispatch.
type RouterOptions struct {
	Sender   Sender
	Profiles Profiles
	Status   Status
	Menus    MenuStore
	Clock    clock.Clock
	Logger   *slog.Logger
	Timeout  time.Duration
}

// Router parses one message, dispatches exactly one supported command, and
// sends one or more ordered replies. When a menu store is configured it also dispatches
// callback queries through the shared interactive menu handler.
type Router struct {
	sender        Sender
	profiles      Profiles
	status        Status
	clock         clock.Clock
	logger        *slog.Logger
	timeout       time.Duration
	menus         *MenuHandler
	ops           *memberOps
	handlers      map[string]commandFunc
	multiHandlers map[string]multiCommandFunc
}

// lockMember acquires the per-member operation guard the callback handler
// also uses, so a typed settings write cannot interleave with a menu
// operation of the same member. Disjoint members never block each other.
func (r *Router) lockMember(ctx context.Context, userID identity.UserID) (func(), error) {
	if r.ops == nil {
		return func() {}, nil
	}
	return r.ops.acquire(ctx, int64(userID))
}

type commandFunc func(ctx context.Context, message Message, args []string) (string, error)

// multiCommandFunc answers a command with ordered messages. Only /now, /all,
// /day, and /tomorrow use it, so every other command keeps its single reply
// contract.
type multiCommandFunc func(ctx context.Context, message Message, args []string) ([]string, error)

// menuEnabled reports whether interactive menus are wired.
func (r *Router) menuEnabled() bool { return r.menus != nil }

// NewRouter validates the dependencies and builds the fixed command map.
func NewRouter(options RouterOptions) (*Router, error) {
	if options.Sender == nil {
		return nil, fmt.Errorf("telegram router: missing sender")
	}
	if options.Profiles == nil {
		return nil, fmt.Errorf("telegram router: missing profiles")
	}
	if options.Status == nil {
		return nil, fmt.Errorf("telegram router: missing status")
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
	menus := options.Menus
	ops := newMemberOps()
	router := &Router{
		sender:   options.Sender,
		profiles: options.Profiles,
		status:   options.Status,
		clock:    options.Clock,
		logger:   options.Logger,
		timeout:  options.Timeout,
		ops:      ops,
	}
	if menus != nil {
		transport, ok := options.Sender.(MenuTransport)
		if !ok {
			return nil, fmt.Errorf("telegram router: sender does not implement menu transport")
		}
		menuProfiles, ok := options.Profiles.(MenuProfiles)
		if !ok {
			return nil, fmt.Errorf("telegram router: profiles do not implement menu profiles")
		}
		handler, err := NewMenuHandler(MenuHandlerOptions{
			Profiles: menuProfiles, Menus: menus, Transport: transport,
			Clock: options.Clock, Logger: options.Logger, Timeout: options.Timeout,
			Ops: ops,
		})
		if err != nil {
			return nil, err
		}
		router.menus = handler
	}
	router.handlers = map[string]commandFunc{
		"start":    router.cmdStart,
		"profiles": router.cmdProfiles,
		"config":   router.cmdConfig,
		"dnd":      router.cmdDND,
		"silence":  router.cmdSilence,
		"help":     router.cmdHelp,
	}
	router.multiHandlers = map[string]multiCommandFunc{
		"now":      router.cmdNow,
		"all":      router.cmdAll,
		"day":      router.cmdDay,
		"tomorrow": router.cmdTomorrow,
	}
	return router, nil
}

// Handle processes one durable update. The returned error is only a delivery
// failure; every command failure has already been answered in Ukrainian and
// logged once.
func (r *Router) Handle(ctx context.Context, update Update) error {
	message := update.Message
	if update.CallbackQuery != nil {
		if r.menus == nil {
			r.logger.DebugContext(ctx, "telegram callback ignored", "stage", "dispatch", "result", "ignored")
			return nil
		}
		return r.menus.Handle(ctx, update)
	}
	if message == nil || message.Chat.ID == 0 || message.From == nil {
		r.logger.DebugContext(ctx, "telegram update ignored", "stage", "dispatch", "result", "ignored")
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()

	text := strings.TrimSpace(message.Text)
	if text == "" {
		r.logger.DebugContext(ctx, "telegram update ignored", "stage", "dispatch", "result", "empty")
		return nil
	}
	name, args, isCommand := splitCommand(text)
	if !isCommand {
		r.logger.DebugContext(ctx, "telegram update dispatched",
			"stage", "dispatch", "result", "non_command", "command_category", "non_command")
		return r.reply(ctx, update.UpdateID, "", "non_command", message.Chat.ID, unknownCommand)
	}
	command := strings.ToLower(name)
	if message.Chat.Type != "private" && isPrivateProfileCommand(command) {
		return r.reply(ctx, update.UpdateID, command, "", message.Chat.ID, privateChatOnlyText)
	}
	if multi, ok := r.multiHandlers[command]; ok {
		r.logger.DebugContext(ctx, "telegram command dispatched",
			"stage", "dispatch", "result", "accepted", "command", command)
		observer := degradation.ObserverFrom(ctx)
		var started time.Time
		if observer != nil {
			started = time.Now()
		}
		parts, err := multi(ctx, *message, args)
		if observer != nil {
			observer.Observe(degradation.SignalCommand, time.Since(started), err)
		}
		if err != nil {
			r.recordCommandFailure(ctx, err)
			parts = []string{userErrorText(err)}
		}
		return r.replyParts(ctx, update.UpdateID, command, message.Chat.ID, parts)
	}
	handler, ok := r.handlers[command]
	if !ok {
		r.logger.DebugContext(ctx, "telegram update dispatched",
			"stage", "dispatch", "result", "unsupported", "command_category", "unsupported_command")
		return r.reply(ctx, update.UpdateID, "", "unsupported_command", message.Chat.ID, unknownCommand)
	}
	r.logger.DebugContext(ctx, "telegram command dispatched",
		"stage", "dispatch", "result", "accepted", "command", command)
	observer := degradation.ObserverFrom(ctx)
	var started time.Time
	if observer != nil {
		started = time.Now()
	}
	reply, err := handler(ctx, *message, args)
	if observer != nil {
		observer.Observe(degradation.SignalCommand, time.Since(started), err)
	}
	if err != nil {
		r.recordCommandFailure(ctx, err)
		reply = userErrorText(err)
	}
	if strings.TrimSpace(reply) == "" {
		r.logger.Debug("telegram reply skipped",
			"stage", "send",
			"result", "skipped",
			"command", command)
		return nil
	}
	return r.reply(ctx, update.UpdateID, command, "", message.Chat.ID, reply)
}

// recordCommandFailure writes the single bounded record for a command handler
// failure. The reply stays the existing user-facing text; the record carries
// the classified error only, never the update id, raw error, or arguments.
func (r *Router) recordCommandFailure(ctx context.Context, err error) {
	logging.EmitContext(ctx, r.logger, slog.LevelError, logging.MsgServiceFailed,
		logging.Component("telegram"),
		logging.Stage("dispatch"),
		logging.Operation("dispatch"),
		logging.ErrorClass(apperr.Class(err)))
}

func isPrivateProfileCommand(command string) bool {
	switch command {
	case "start", "profiles", "config", "dnd", "silence", "now", "all", "day", "tomorrow":
		return true
	default:
		return false
	}
}

const privateChatOnlyText = "Ця команда доступна лише в приватному чаті."

func (r *Router) reply(ctx context.Context, updateID int64, command, category string, chatID int64, text string) error {
	err := r.sender.SendMessage(ctx, identity.ChatID(chatID), text)
	if err != nil && errors.Is(err, ErrMessageTooLong) {
		return r.replyTooLongFallback(ctx, updateID, command, category, chatID)
	}
	if err != nil {
		// The Bot API exchange already recorded this failed attempt; a caller
		// must not repeat it.
		return err
	}
	if r.logger.Enabled(ctx, slog.LevelDebug) {
		attrs := []any{"stage", "send", "result", "ok"}
		attrs = append(attrs, commandAttrs(command, category)...)
		r.logger.DebugContext(ctx, "telegram reply sent", attrs...)
	}
	return nil
}

// replyParts sends the ordered parts of one command reply. Earlier parts stay
// delivered if a later send fails; only /now, /all, /day, and /tomorrow use
// this path.
func (r *Router) replyParts(ctx context.Context, updateID int64, command string, chatID int64, parts []string) error {
	sent := false
	for _, part := range parts {
		if strings.TrimSpace(part) == "" {
			continue
		}
		sent = true
		if err := r.reply(ctx, updateID, command, "", chatID, part); err != nil {
			return err
		}
	}
	if !sent {
		r.logger.Debug("telegram reply skipped",
			"stage", "send",
			"result", "skipped",
			"command", command)
	}
	return nil
}

// replyTooLongFallback answers the single pre-network too-long sentinel with
// one fixed safe message. Only the fallback's own failure is logged; any other
// send error may already have been delivered and never triggers a fallback.
func (r *Router) replyTooLongFallback(ctx context.Context, updateID int64, command, category string, chatID int64) error {
	if err := r.sender.SendMessage(ctx, identity.ChatID(chatID), messageTooLongFallback); err != nil {
		// The Bot API exchange already recorded this failed attempt.
		return err
	}
	attrs := []any{"stage", "send", "result", "fallback_sent"}
	attrs = append(attrs, commandAttrs(command, category)...)
	r.logger.Info("telegram reply sent", attrs...)
	return nil
}

// commandAttrs identifies a dispatch without ever logging an unsupported
// command's raw text. Only a command that resolved to a fixed handler is
// recorded by name; everything else uses a bounded category.
func commandAttrs(command, category string) []any {
	if command != "" {
		return []any{"command", command}
	}
	if category != "" {
		return []any{"command_category", category}
	}
	return nil
}

// splitCommand extracts a command name without its leading slash and without a
// @botname suffix. Commands are case-insensitive, as Telegram clients expect.
func splitCommand(text string) (name string, args []string, ok bool) {
	fields := strings.Fields(strings.TrimSpace(text))
	if len(fields) == 0 {
		return "", nil, false
	}
	first := fields[0]
	if !strings.HasPrefix(first, "/") || len(first) < 2 {
		return "", nil, false
	}
	name = strings.TrimPrefix(first, "/")
	if at := strings.Index(name, "@"); at >= 0 {
		name = name[:at]
	}
	name = strings.ToLower(strings.TrimSpace(name))
	if name == "" {
		return "", nil, false
	}
	return name, fields[1:], true
}

// scheduleUnavailableText is the existing explicit unavailable copy for a
// schedule lookup: the same sentence the single-profile commands show when the
// source data is unavailable or stale.
const scheduleUnavailableText = "Дані розкладу зараз недоступні. Спробуйте пізніше."

// genericFailureText is the command-level fallback for an unclassified
// failure: the request itself could not be completed.
const genericFailureText = "Не вдалося виконати запит. Спробуйте пізніше."

// userErrorText maps a failure to Ukrainian copy. It never includes a stack
// trace, a token, a raw error, an internal field name, or a database detail.
// An unclassified failure reads as a rejected request.
func userErrorText(err error) string { return errorText(err, genericFailureText) }

// profileErrorText maps one profile's lookup failure to the copy its labelled
// block shows. Classified failures keep the existing mapping; an unclassified
// failure becomes the explicit schedule-unavailable result, because that block
// is a schedule answer and must never read as a rejected command.
func profileErrorText(err error) string { return errorText(err, scheduleUnavailableText) }

func errorText(err error, fallback string) string {
	var validation *apperr.ValidationError
	var source *apperr.SourceError
	switch {
	case err == nil:
		return ""
	case errors.Is(err, apperr.ErrNotPublished):
		return "Розклад ще не опубліковано."
	case errors.Is(err, apperr.ErrUnknownSchedule):
		return "Стан розкладу невідомий: дані джерела недоступні або застаріли."
	case errors.Is(err, apperr.ErrRegionUnsupported), errors.Is(err, apperr.ErrUnmappedQueue), errors.Is(err, apperr.ErrLookupUnsupported):
		return "Цей регіон або чергу джерело зараз не підтримує."
	case errors.Is(err, apperr.ErrRateLimited):
		return "Забагато запитів. Спробуйте за кілька хвилин."
	case errors.Is(err, apperr.ErrSourceUnavailable), errors.Is(err, context.DeadlineExceeded):
		return scheduleUnavailableText
	case errors.As(err, &validation):
		return "Не вдалося застосувати зміну: перевірте вибране значення."
	case errors.Is(err, apperr.ErrNotFound):
		return "Нічого не знайдено."
	case errors.Is(err, apperr.ErrUnauthorized):
		return "Дію відхилено."
	case errors.Is(err, context.Canceled):
		return "Запит скасовано."
	case errors.As(err, &source):
		return scheduleUnavailableText
	default:
		return fallback
	}
}
