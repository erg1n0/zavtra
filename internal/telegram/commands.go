package telegram

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"energy-mk/internal/apperr"
	"energy-mk/internal/identity"
	"energy-mk/internal/schedule/model"
)

const (
	missingRegionText = "Спочатку виберіть регіон у /profiles. Без вибраного регіону розклад не показується."
	missingQueueText  = "Спочатку виберіть чергу в /profiles. Огляд усього регіону доступний у /all."
	dndUsageText      = "Вкажіть вікно тихих годин, наприклад /dnd 23:00-07:00. Вимкнути: /dnd вимк."
	configUsageText   = "Невідома дія. Доступно: /config попередження, /config сповіщення, /config тихі, /config екстрені, /config видалити."
	scopeInProfiles   = "Регіон, оператор і черга кожного профілю змінюються в /profiles. /config керує лише спільними налаштуваннями."
	allSilencedText   = "Усі профілі вимкнено. Увімкніть потрібний профіль через /silence."
	// profileUnavailableText answers a saved profile whose exact scope is no
	// longer offered by current policy. It makes no claim about electricity
	// availability and never presents a historical schedule as current.
	profileUnavailableText = "Обрані для цього профілю регіон, оператор або черга зараз недоступні. Поточний вибір збережено. Перевірте або змініть його в /profiles."
)

// cmdProfiles opens the fixed-slot list. Without an interactive store it
// answers with the same slot list so the command route never disappears.
func (r *Router) cmdProfiles(ctx context.Context, message Message, _ []string) (string, error) {
	userID := identity.UserID(message.From.ID)
	if r.menuEnabled() {
		return "", r.menus.Open(ctx, userID, identity.ChatID(message.Chat.ID), MenuOpenProfiles)
	}
	view, err := r.profiles.View(ctx, userID)
	if err != nil {
		return "", err
	}
	return menuText(view, MenuState{Screen: "profiles"}), nil
}

func (r *Router) cmdStart(ctx context.Context, message Message, _ []string) (string, error) {
	release, lockErr := r.lockMember(ctx, identity.UserID(message.From.ID))
	if lockErr != nil {
		return "", lockErr
	}
	view, err := r.profiles.Start(ctx, contactFrom(message))
	release()
	if err != nil {
		return "", err
	}
	if r.menuEnabled() {
		err := r.menus.Open(ctx, identity.UserID(message.From.ID), identity.ChatID(message.Chat.ID), MenuOpenStart)
		return "", err
	}
	return startText(view), nil
}

func (r *Router) cmdHelp(_ context.Context, _ Message, _ []string) (string, error) {
	return helpText(), nil
}

// cmdNow renders one bold-labelled block per non-silenced profile in the fixed
// Home, Work, Family order, each resolved from that profile's own scope. A
// member without a configured profile keeps the single-profile onboarding
// semantics, and a configured member never falls back to the shared view scope.
// A profile whose own lookup fails shows the explicit unavailable result under
// its label and is logged once with bounded context; siblings still render.
// The reply is packed into ordered bounded messages: whole labelled blocks
// first, then whole body lines for a block that alone exceeds the bound, so
// profiles are never interleaved and no block content is dropped.
func (r *Router) cmdNow(ctx context.Context, message Message, _ []string) ([]string, error) {
	view, text, err := r.view(ctx, message)
	if err != nil {
		return nil, err
	}
	if text != "" {
		return []string{text}, nil
	}
	profiles, err := r.profiles.ActiveProfiles(ctx, identity.UserID(message.From.ID))
	if err != nil {
		return nil, err
	}
	if len(profiles) == 0 {
		body, err := r.nowScope(ctx, view.Scope())
		if err != nil {
			return nil, err
		}
		return []string{body}, nil
	}
	blocks := make([]labelledBlock, 0, len(profiles))
	for _, profile := range profiles {
		if profile.Silent {
			continue
		}
		if profile.Unavailable {
			blocks = append(blocks, newLabelledBlock(profile.Name, profileUnavailableText))
			continue
		}
		body, err := r.nowScope(ctx, profile.Scope)
		if err != nil {
			body = r.profileFailureText("now", profile.Name, err)
		}
		blocks = append(blocks, newLabelledBlock(profile.Name, body))
	}
	if len(blocks) == 0 {
		return []string{allSilencedText}, nil
	}
	return splitLabelledBlocks(blocks), nil
}

// refreshingText is the only progress wording /now uses while a refresh for
// the queue is genuinely running. It makes no arrival or status claim.
const refreshingText = "Оновлення даних…"

// nowScope resolves one queue scope with the existing /now copy: the queue
// setup instruction before any lookup, and the exact unavailable sentences for
// unpublished or unknown schedule state.
func (r *Router) nowScope(ctx context.Context, scope Scope) (string, error) {
	if !scope.Complete() {
		return missingQueueText, nil
	}
	if progress, ok := r.status.(RefreshProgress); ok && progress.RefreshInProgress(scope) {
		return refreshingText, nil
	}
	now, err := r.status.Now(ctx, scope)
	if err != nil {
		if errors.Is(err, apperr.ErrNotPublished) {
			return "Розклад на сьогодні ще не опубліковано.", nil
		}
		if errors.Is(err, apperr.ErrUnknownSchedule) {
			return "Стан розкладу зараз невідомий: дані джерела недоступні або застаріли.", nil
		}
		return "", err
	}
	return renderNow(now), nil
}

// cmdDay renders /day as one bold-labelled block per non-silenced profile in
// the fixed Home, Work, Family order, each resolved from that profile's own
// scope. A member without a configured profile keeps the single-profile
// onboarding semantics.
func (r *Router) cmdDay(ctx context.Context, message Message, _ []string) ([]string, error) {
	return r.profileDayParts(ctx, message, "day", func(ctx context.Context, scope Scope) (dayReply, error) {
		if !scope.Complete() {
			return singleDayReply(missingQueueText, ""), nil
		}
		day, err := r.status.Day(ctx, scope)
		if err != nil {
			if errors.Is(err, apperr.ErrNotPublished) {
				return singleDayReply("Розклад на сьогодні ще не опубліковано.", ""), nil
			}
			if errors.Is(err, apperr.ErrUnknownSchedule) {
				return singleDayReply("Стан розкладу на сьогодні невідомий: дані джерела недоступні або застаріли.", ""), nil
			}
			return dayReply{}, err
		}
		return newDayReply(day, dayHeader(day, "сьогодні")), nil
	})
}

// cmdTomorrow renders /tomorrow through the same named profile loop, keeping
// each profile's own dated layout and explicit unavailable states.
func (r *Router) cmdTomorrow(ctx context.Context, message Message, _ []string) ([]string, error) {
	return r.profileDayParts(ctx, message, "tomorrow", func(ctx context.Context, scope Scope) (dayReply, error) {
		if !scope.Complete() {
			return singleDayReply(missingQueueText, ""), nil
		}
		tomorrow, err := r.status.Tomorrow(ctx, scope)
		if err != nil {
			if errors.Is(err, apperr.ErrNotPublished) {
				return singleDayReply("Розклад на завтра ще не опубліковано.", ""), nil
			}
			if errors.Is(err, apperr.ErrUnknownSchedule) {
				return singleDayReply("Стан розкладу на завтра невідомий: дані джерела недоступні або застаріли.", ""), nil
			}
			return dayReply{}, err
		}
		return newDayReply(tomorrow, dayHeader(tomorrow, "завтра")), nil
	})
}

// profileDayParts drives the named multi-profile day loop: onboarding first,
// then each non-silenced profile sequentially in fixed order. An empty profile
// list keeps the single-profile scope; profiles that all answer silenced
// produce the exact all-silenced reply before any schedule lookup. Each
// profile's reply is packed under its bold label: whole labelled blocks first,
// then whole content lines for a block that alone exceeds the bound, so every
// emitted message starts with the fixed label and repeats the dated header,
// profiles are never interleaved, and no content is dropped. command names the
// bounded log context when one profile's lookup fails; that profile's block
// becomes the explicit unavailable result and the loop continues with the
// remaining profiles.
func (r *Router) profileDayParts(ctx context.Context, message Message, command string,
	resolve func(context.Context, Scope) (dayReply, error)) ([]string, error) {
	view, text, err := r.view(ctx, message)
	if err != nil {
		return nil, err
	}
	if text != "" {
		return []string{text}, nil
	}
	profiles, err := r.profiles.ActiveProfiles(ctx, identity.UserID(message.From.ID))
	if err != nil {
		return nil, err
	}
	if len(profiles) == 0 {
		reply, err := resolve(ctx, view.Scope())
		if err != nil {
			return nil, err
		}
		return splitDayReply(reply), nil
	}
	blocks := make([]dayBlock, 0, len(profiles))
	for _, profile := range profiles {
		if profile.Silent {
			continue
		}
		if profile.Unavailable {
			blocks = append(blocks, newDayBlock(profile.Name, singleDayReply(profileUnavailableText, "")))
			continue
		}
		reply, err := resolve(ctx, profile.Scope)
		if err != nil {
			reply = singleDayReply(r.profileFailureText(command, profile.Name, err), "")
		}
		blocks = append(blocks, newDayBlock(profile.Name, reply))
	}
	if len(blocks) == 0 {
		return []string{allSilencedText}, nil
	}
	return splitDayBlocks(blocks), nil
}

// cmdAll renders one bold-labelled region overview per non-silenced profile in
// the fixed Home, Work, Family order, each resolved from that profile's own
// region; a profile without a region shows the existing missing-region
// guidance as its block. It answers with the exact all-silenced reply before
// any region lookup when every active profile is silenced. The view gate
// still answers first, and an empty profile list keeps the existing
// single-region overview.
// A profile whose region lookup fails shows the explicit unavailable result
// under its label and is logged once with bounded context; siblings render.
// The reply is packed into ordered bounded messages: whole labelled blocks
// first, then whole queue or operator-group lines for a block that alone
// exceeds the bound, with the freshness line only on the block's final chunk.
func (r *Router) cmdAll(ctx context.Context, message Message, _ []string) ([]string, error) {
	view, text, err := r.view(ctx, message)
	if err != nil {
		return nil, err
	}
	if text != "" {
		return []string{text}, nil
	}
	profiles, err := r.profiles.ActiveProfiles(ctx, identity.UserID(message.From.ID))
	if err != nil {
		return nil, err
	}
	if len(profiles) == 0 {
		body, err := r.regionOverview(ctx, view.Region)
		if err != nil {
			return nil, err
		}
		return []string{body}, nil
	}
	blocks := make([]labelledBlock, 0, len(profiles))
	for _, profile := range profiles {
		if profile.Silent {
			continue
		}
		if profile.Unavailable {
			blocks = append(blocks, newLabelledBlock(profile.Name, profileUnavailableText))
			continue
		}
		body, err := r.regionOverview(ctx, profile.Scope.Region)
		if err != nil {
			body = r.profileFailureText("all", profile.Name, err)
		}
		blocks = append(blocks, newLabelledBlock(profile.Name, body))
	}
	if len(blocks) == 0 {
		return []string{allSilencedText}, nil
	}
	return splitLabelledBlocks(blocks), nil
}

// regionOverview resolves one region with the existing /all copy: the
// missing-region guidance before any lookup, and the rendered overview
// otherwise.
func (r *Router) regionOverview(ctx context.Context, region model.RegionID) (string, error) {
	if region == "" {
		return missingRegionText, nil
	}
	summary, err := r.status.Region(ctx, region)
	if err != nil {
		return "", err
	}
	return renderRegion(summary), nil
}

// labelledBlock is one profile's contribution to a schedule reply: the bold
// fixed-slot label and the body it prefixes.
type labelledBlock struct {
	label string
	body  string
}

// newLabelledBlock builds the bold fixed-slot label every message of a block
// starts with.
func newLabelledBlock(profile, body string) labelledBlock {
	return labelledBlock{label: "<b>" + escape(menuProfileDisplay(profile)) + "</b>", body: body}
}

// text renders the block as its whole, unsplit message form.
func (b labelledBlock) text() string {
	return b.label + "\n" + b.body
}

// split renders the oversized block at whole body lines.
func (b labelledBlock) split() []string { return splitLabelledBlock(b) }

// splitBlock is one profile's contribution to a multi-message schedule reply:
// its unsplit message text and the splitter that keeps the label on every
// chunk when the block alone exceeds the outbound bound.
type splitBlock interface {
	text() string
	split() []string
}

// splitBlocks packs ordered profile blocks into outbound messages of at most
// maxMessageUTF16Units UTF-16 units. Whole blocks are packed first and
// separated by a blank line; a block that alone cannot fit is split by its own
// splitter at whole content boundaries. Every emitted message begins with a
// profile label, blocks are never interleaved, and no block content is
// dropped.
func splitBlocks[T splitBlock](blocks []T) []string {
	fits := func(text string) bool { return messageUTF16Units(text) <= maxMessageUTF16Units }
	messages := make([]string, 0, len(blocks))
	current := ""
	flush := func() {
		if current != "" {
			messages = append(messages, current)
			current = ""
		}
	}
	for _, block := range blocks {
		full := block.text()
		switch {
		case current == "" && fits(full):
			current = full
		case current == "":
			messages = append(messages, block.split()...)
		case fits(current + "\n\n" + full):
			current += "\n\n" + full
		default:
			flush()
			if fits(full) {
				current = full
			} else {
				messages = append(messages, block.split()...)
			}
		}
	}
	flush()
	return messages
}

// splitLabelledBlocks packs the labelled /now and /all blocks.
func splitLabelledBlocks(blocks []labelledBlock) []string { return splitBlocks(blocks) }

// splitDayBlocks packs the labelled /day and /tomorrow blocks.
func splitDayBlocks(blocks []dayBlock) []string { return splitBlocks(blocks) }

// splitLabelledBlock splits one oversized labelled block at whole body lines:
// every chunk repeats the label, no line is broken across messages, and a
// trailing freshness line after a blank line stays on the final chunk only.
// A single line that cannot fit with its label answers with the fixed
// too-long fallback instead of a truncated message.
func splitLabelledBlock(block labelledBlock) []string {
	body, suffix := splitFreshnessSuffix(block.body)
	prefix := block.label
	frame, rest := qualificationFrameAtStart(body)
	content := body
	if frame != "" {
		prefix += "\n" + frame
		content = rest
	}
	lines := strings.Split(content, "\n")
	capacity := maxMessageUTF16Units - messageUTF16Units(prefix) - 1
	finalCapacity := capacity - messageUTF16Units(suffix)
	if capacity <= 0 || finalCapacity < 0 {
		return []string{messageTooLongFallback}
	}
	for _, line := range lines {
		if messageUTF16Units(line) > capacity {
			return []string{messageTooLongFallback}
		}
	}
	parts := splitLineParts(lines, capacity, finalCapacity)
	messages := make([]string, 0, len(parts))
	for i, part := range parts {
		text := prefix
		if len(part) > 0 {
			text += "\n" + strings.Join(part, "\n")
		}
		if i == len(parts)-1 {
			text += suffix
		}
		if messageUTF16Units(text) > maxMessageUTF16Units {
			return []string{messageTooLongFallback}
		}
		messages = append(messages, text)
	}
	return messages
}

// splitFreshnessSuffix separates a trailing «Оновлено: HH:MM» freshness line
// that follows a blank line, so a split keeps it on the block's final chunk.
func splitFreshnessSuffix(body string) (head, suffix string) {
	const marker = "\n\nОновлено: "
	i := strings.LastIndex(body, marker)
	if i < 0 || strings.Contains(body[i+len(marker):], "\n") {
		return body, ""
	}
	return body[:i], body[i:]
}

// dayBlock is one profile's day reply ready for labelling: the bold label, the
// dated header that repeats after the label on every emitted message, the
// ordered whole content lines, and the freshness suffix kept only on the final
// message. A single state sentence carries the dated header inline as its only
// line, so it has no separate header to repeat.
type dayBlock struct {
	label  string
	header string
	lines  []string
	suffix string
}

// newDayBlock builds the bold fixed-slot label and the repeated dated header
// every emitted message of a day block starts with.
func newDayBlock(profile string, reply dayReply) dayBlock {
	return dayBlock{
		label:  "<b>" + escape(menuProfileDisplay(profile)) + "</b>",
		header: reply.header,
		lines:  reply.lines,
		suffix: reply.suffix,
	}
}

// text renders the block as its whole, unsplit message form.
func (b dayBlock) text() string {
	var builder strings.Builder
	builder.WriteString(b.label)
	builder.WriteString("\n")
	if b.header != "" {
		builder.WriteString(b.header)
		builder.WriteString("\n")
	}
	builder.WriteString(strings.Join(b.lines, "\n"))
	builder.WriteString(b.suffix)
	return builder.String()
}

// split renders the oversized block at whole content lines.
func (b dayBlock) split() []string { return splitDayBlock(b) }

// splitDayBlock splits one oversized labelled day block at whole content
// lines: every chunk starts with the label and repeats the dated header, no
// line is broken across messages, and the freshness line after a blank line
// stays on the final chunk only. A single line that cannot fit with its label
// and header answers with the fixed too-long fallback instead of a truncated
// message.
func splitDayBlock(block dayBlock) []string {
	if full := block.text(); messageUTF16Units(full) <= maxMessageUTF16Units {
		return []string{full}
	}
	if len(block.lines) == 0 {
		return []string{messageTooLongFallback}
	}
	prefix := block.label
	if block.header != "" {
		prefix += "\n" + block.header
	}
	capacity := maxMessageUTF16Units - messageUTF16Units(prefix) - 1
	finalCapacity := capacity - messageUTF16Units(block.suffix)
	if capacity <= 0 || finalCapacity < 0 {
		return []string{messageTooLongFallback}
	}
	for _, line := range block.lines {
		if messageUTF16Units(line) > capacity {
			return []string{messageTooLongFallback}
		}
	}
	parts := splitLineParts(block.lines, capacity, finalCapacity)
	messages := make([]string, 0, len(parts))
	for i, part := range parts {
		text := prefix
		if len(part) > 0 {
			text += "\n" + strings.Join(part, "\n")
		}
		if i == len(parts)-1 {
			text += block.suffix
		}
		if messageUTF16Units(text) > maxMessageUTF16Units {
			return []string{messageTooLongFallback}
		}
		messages = append(messages, text)
	}
	return messages
}

// profileFailureText logs one bounded record for a failed profile lookup and
// returns the explicit unavailable copy for that profile's block: a classified
// failure keeps its existing schedule copy, and an unclassified failure reads
// as schedule-unavailable rather than as a rejected command. The log carries
// only the fixed command name, the fixed-slot profile token, and the
// low-cardinality error class: never the profile's scope or raw error text.
func (r *Router) profileFailureText(command, profile string, err error) string {
	r.logger.Error("telegram profile lookup failed",
		"stage", "profile_lookup",
		"result", "error",
		"command", command,
		"profile", profileLogToken(profile),
		apperr.ClassAttr(err))
	return profileErrorText(err)
}

// profileLogToken maps a profile to its fixed-slot log token so log
// cardinality stays bounded and a stored name outside the fixed set never
// reaches the log.
func profileLogToken(name string) string {
	switch slot := menuProfileKey(name); slot {
	case "home", "work", "family":
		return slot
	}
	return "unknown"
}

// cmdSilence opens the per-profile silence menu. Silence is an absolute
// per-profile toggle with no duration argument, so any argument is treated as
// an unknown command and changes nothing.
func (r *Router) cmdSilence(ctx context.Context, message Message, args []string) (string, error) {
	if len(args) != 0 {
		return unknownCommand, nil
	}
	if r.menuEnabled() {
		err := r.menus.Open(ctx, identity.UserID(message.From.ID), identity.ChatID(message.Chat.ID), MenuOpenSilence)
		return "", err
	}
	view, text, err := r.view(ctx, message)
	if err != nil || text != "" {
		return text, err
	}
	if view.Paused {
		return "Сповіщення вимкнено. Увімкнути: /silence.", nil
	}
	return "Сповіщення увімкнено. Вимкнути: /silence.", nil
}

func (r *Router) cmdDND(ctx context.Context, message Message, args []string) (string, error) {
	userID := identity.UserID(message.From.ID)
	if len(args) == 0 {
		if r.menuEnabled() {
			err := r.menus.Open(ctx, userID, identity.ChatID(message.Chat.ID), MenuOpenDND)
			return "", err
		}
		view, text, err := r.view(ctx, message)
		if err != nil || text != "" {
			return text, err
		}
		if view.QuietHours == nil {
			return "Тихі години не налаштовані. Налаштувати: /dnd 23:00-07:00.", nil
		}
		return "Тихі години: " + quietText(view.QuietHours) + ". Змінити: /dnd 23:00-07:00. Вимкнути: /dnd вимк.", nil
	}
	// Typed quiet-hour writes are member operations: they serialize with
	// every menu callback of the same member.
	release, lockErr := r.lockMember(ctx, userID)
	if lockErr != nil {
		return "", lockErr
	}
	defer release()
	window, clear, ok := parseQuietWindow(args)
	if !ok {
		return dndUsageText, nil
	}
	if clear {
		window = nil
	}
	view, err := r.writeWithMenuExpiry(ctx, userID, func(profiles Profiles) (ProfileView, error) {
		return profiles.SetQuietHours(ctx, userID, window)
	})
	if err != nil {
		return "", err
	}
	return quietConfirmation(view.QuietHours), nil
}

func (r *Router) cmdConfig(ctx context.Context, message Message, args []string) (string, error) {
	userID := identity.UserID(message.From.ID)
	if len(args) == 0 {
		if r.menuEnabled() {
			err := r.menus.Open(ctx, userID, identity.ChatID(message.Chat.ID), MenuOpenConfig)
			return "", err
		}
		view, text, err := r.view(ctx, message)
		if err != nil || text != "" {
			return text, err
		}
		return configText(view), nil
	}
	// Typed /config writes, including deletion, serialize with every menu
	// callback of the same member so no read-modify-write or menu rebuild
	// interleaves with another member operation.
	release, lockErr := r.lockMember(ctx, userID)
	if lockErr != nil {
		return "", lockErr
	}
	defer release()
	subcommand := strings.ToLower(args[0])
	switch subcommand {
	case "регіон", "region", "оператор", "operator", "черга", "queue":
		return scopeInProfiles, nil
	case "попередження", "lead":
		if len(args) != 2 {
			return configUsageText, nil
		}
		minutes, err := strconv.Atoi(args[1])
		if err != nil {
			return "Попередження задається цілим числом хвилин, наприклад /config попередження 15.", nil
		}
		view, err := r.writeWithMenuExpiry(ctx, userID, func(profiles Profiles) (ProfileView, error) {
			return profiles.SetLeadMinutes(ctx, userID, minutes)
		})
		return r.configResult(ctx, userID, view, err)
	case "сповіщення", "alerts":
		return r.configAlerts(ctx, userID, args[1:])
	case "тихі", "тихий", "dnd":
		return r.configQuiet(ctx, userID, args[1:])
	case "екстрені", "bypass":
		if len(args) != 2 {
			return configUsageText, nil
		}
		enabled, ok := parseOnOff(args[1])
		if !ok {
			return "Вкажіть увімк або вимк, наприклад /config екстрені увімк.", nil
		}
		view, err := r.writeWithMenuExpiry(ctx, userID, func(profiles Profiles) (ProfileView, error) {
			return profiles.SetEmergencyBypass(ctx, userID, enabled)
		})
		return r.configResult(ctx, userID, view, err)
	case "видалити", "delete":
		status, err := r.requestDeletion(ctx, userID)
		if err != nil {
			return "", err
		}
		if !status.Requested {
			return "Запит на видалення не прийнято. Спробуйте пізніше.", nil
		}
		return "Запит на видалення прийнято. Нові сповіщення не надсилатимуться.", nil
	default:
		return configUsageText, nil
	}
}

// requestDeletion records the deletion request and, when interactive menus are
// wired, removes every menu and handle in the same transaction.
func (r *Router) requestDeletion(ctx context.Context, userID identity.UserID) (DeletionStatus, error) {
	if !r.menuEnabled() {
		return r.profiles.RequestDeletion(ctx, userID)
	}
	profiles, ok := r.profiles.(MenuProfiles)
	if !ok {
		return r.profiles.RequestDeletion(ctx, userID)
	}
	status := DeletionStatus{Requested: true}
	var committedProfiles MenuProfiles
	err := r.menus.menus.Transact(ctx, func(tx *sql.Tx) error {
		committedProfiles = profiles.WithTx(tx)
		got, err := committedProfiles.RequestDeletion(ctx, userID)
		if err != nil {
			return err
		}
		status = got
		return r.menus.menus.RemoveAll(ctx, tx, int64(userID))
	})
	if err != nil {
		return DeletionStatus{}, err
	}
	emitProfileCommit(ctx, committedProfiles)
	return status, nil
}

// menuWriteProfiles is the transaction-capable profile surface a typed
// settings command needs. The composition root's adapter implements both
// Profiles and MenuProfiles, so a bound value implements Profiles again.
type menuWriteProfiles interface {
	Profiles
	WithTx(tx *sql.Tx) MenuProfiles
}

// writeWithMenuExpiry applies one typed settings change. When interactive
// menus are wired, the change and the invalidation of the user's menus commit
// in the same transaction; a failed invalidation rolls the change back.
func (r *Router) writeWithMenuExpiry(ctx context.Context, userID identity.UserID,
	write func(Profiles) (ProfileView, error)) (ProfileView, error) {
	if !r.menuEnabled() {
		return write(r.profiles)
	}
	profiles, ok := r.profiles.(menuWriteProfiles)
	if !ok {
		return ProfileView{}, fmt.Errorf("telegram router: profiles cannot join a menu transaction")
	}
	now := r.clock.Now().UTC()
	var view ProfileView
	var committedProfiles MenuProfiles
	err := r.menus.menus.Transact(ctx, func(tx *sql.Tx) error {
		committedProfiles = profiles.WithTx(tx)
		bound, ok := committedProfiles.(Profiles)
		if !ok {
			return fmt.Errorf("telegram router: transaction-bound profiles do not implement Profiles")
		}
		applied, err := write(bound)
		if err != nil {
			return err
		}
		if err := r.menus.menus.ExpireScoped(ctx, tx, int64(userID), "", sharedSettingsScreens, "", now); err != nil {
			return err
		}
		view = applied
		return nil
	})
	if err != nil {
		return ProfileView{}, err
	}
	emitProfileCommit(ctx, committedProfiles)
	return view, nil
}

func (r *Router) configAlerts(ctx context.Context, userID identity.UserID, args []string) (string, error) {
	view, text, err := r.viewByID(ctx, userID)
	if err != nil || text != "" {
		return text, err
	}
	alerts := view.Alerts
	if len(args) == 1 {
		enabled, ok := parseOnOff(args[0])
		if !ok {
			return "Вкажіть увімк або вимк для всіх сповіщень.", nil
		}
		alerts = AlertToggles{
			PreWarning:          enabled,
			Start:               enabled,
			Change:              enabled,
			Cancellation:        enabled,
			Restoration:         enabled,
			TomorrowPublication: enabled,
			TomorrowRevision:    enabled,
		}
	} else if len(args) == 2 {
		enabled, ok := parseOnOff(args[1])
		if !ok {
			return "Вкажіть увімк або вимк після типу сповіщення.", nil
		}
		switch strings.ToLower(args[0]) {
		case "попередження":
			alerts.PreWarning = enabled
		case "початок":
			alerts.Start = enabled
		case "зміна":
			alerts.Change = enabled
		case "скасування":
			alerts.Cancellation = enabled
		case "відновлення":
			alerts.Restoration = enabled
		case "завтра":
			alerts.TomorrowPublication = enabled
		case "завтра-зміна", "зміни-на-завтра":
			alerts.TomorrowRevision = enabled
		default:
			return "Невідомий тип сповіщення. Доступно: попередження, початок, зміна, скасування, відновлення, завтра, завтра-зміна.", nil
		}
	} else {
		return configUsageText, nil
	}
	updated, err := r.writeWithMenuExpiry(ctx, userID, func(profiles Profiles) (ProfileView, error) {
		return profiles.SetAlerts(ctx, userID, alerts)
	})
	return r.configResult(ctx, userID, updated, err)
}

func (r *Router) configQuiet(ctx context.Context, userID identity.UserID, args []string) (string, error) {
	if len(args) == 0 {
		return configUsageText, nil
	}
	window, clear, ok := parseQuietWindow(args)
	if !ok {
		return dndUsageText, nil
	}
	if clear {
		window = nil
	}
	view, err := r.writeWithMenuExpiry(ctx, userID, func(profiles Profiles) (ProfileView, error) {
		return profiles.SetQuietHours(ctx, userID, window)
	})
	return r.configResult(ctx, userID, view, err)
}

func (r *Router) configResult(ctx context.Context, userID identity.UserID, view ProfileView, err error) (string, error) {
	if err != nil {
		var validation *apperr.ValidationError
		if errors.As(err, &validation) ||
			errors.Is(err, apperr.ErrRegionUnsupported) ||
			errors.Is(err, apperr.ErrUnmappedQueue) ||
			errors.Is(err, apperr.ErrConflict) {
			return r.configRetry(ctx, userID)
		}
		return "", err
	}
	return configText(view), nil
}

func (r *Router) configRetry(ctx context.Context, userID identity.UserID) (string, error) {
	view, err := r.profiles.View(ctx, userID)
	if err != nil {
		return "", err
	}
	return "Не вдалося застосувати зміну. Перевірте код і доступні варіанти.\n\n" + configText(view), nil
}

func (r *Router) view(ctx context.Context, message Message) (ProfileView, string, error) {
	return r.viewByID(ctx, identity.UserID(message.From.ID))
}

func (r *Router) viewByID(ctx context.Context, userID identity.UserID) (ProfileView, string, error) {
	view, err := r.profiles.View(ctx, userID)
	if err != nil {
		if errors.Is(err, apperr.ErrNotFound) {
			return ProfileView{}, "Спочатку надішліть /start, щоб створити профіль.", nil
		}
		return ProfileView{}, "", err
	}
	return view, "", nil
}

func contactFrom(message Message) Contact {
	contact := Contact{ChatID: identity.ChatID(message.Chat.ID)}
	if message.From == nil {
		return contact
	}
	contact.UserID = identity.UserID(message.From.ID)
	contact.Username = message.From.Username
	contact.DisplayName = strings.TrimSpace(strings.TrimSpace(message.From.FirstName + " " + message.From.LastName))
	contact.LanguageCode = message.From.LanguageCode
	return contact
}

// parseQuietWindow parses "23:00-07:00", "23:00 07:00", or an off keyword.
func parseQuietWindow(args []string) (window *QuietWindow, clear bool, ok bool) {
	joined := strings.ToLower(strings.TrimSpace(strings.Join(args, " ")))
	switch joined {
	case "вимк", "вимкнути", "off", "немає":
		return nil, true, true
	}
	normalized := strings.NewReplacer("–", "-", "—", "-", "до", "-").Replace(joined)
	parts := strings.Split(normalized, "-")
	if len(parts) == 1 {
		parts = strings.Fields(normalized)
	}
	if len(parts) != 2 {
		return nil, false, false
	}
	start, okStart := parseClock(parts[0])
	end, okEnd := parseClock(parts[1])
	if !okStart || !okEnd || start == end {
		return nil, false, false
	}
	return &QuietWindow{StartMinute: start, EndMinute: end}, false, true
}

func parseClock(value string) (int, bool) {
	parts := strings.Split(strings.TrimSpace(value), ":")
	if len(parts) != 2 {
		return 0, false
	}
	hour, err := strconv.Atoi(strings.TrimSpace(parts[0]))
	if err != nil {
		return 0, false
	}
	minute, err := strconv.Atoi(strings.TrimSpace(parts[1]))
	if err != nil {
		return 0, false
	}
	if hour < 0 || hour > 23 || minute < 0 || minute > 59 {
		return 0, false
	}
	return hour*60 + minute, true
}

func parseOnOff(value string) (bool, bool) {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "увімк", "увімкнути", "вкл", "on", "так", "1", "true":
		return true, true
	case "вимк", "вимкнути", "викл", "off", "ні", "0", "false":
		return false, true
	default:
		return false, false
	}
}
