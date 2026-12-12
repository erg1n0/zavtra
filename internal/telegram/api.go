package telegram

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"strings"
	"syscall"
	"time"
	"unicode/utf16"
	"unicode/utf8"

	"energy-mk/internal/identity"
	"energy-mk/internal/logging"
)

// DefaultBaseURL is the public Bot API endpoint.
const DefaultBaseURL = "https://api.telegram.org"

// maxResponseBytes bounds a Bot API response body. Updates carry small
// messages; the limit protects the poller from a misbehaving endpoint.
const maxResponseBytes = 8 << 20

// Callback transport limits. The Bot API allows 1-64 bytes of callback data;
// the single-handle envelope below is a fixed 19 ASCII bytes, so a render-time
// guard rejects a bad payload instead of truncating it.
const (
	callbackDataPrefix     = "v1:"
	callbackHandleBytes    = 12
	callbackHandleChars    = 16
	callbackDataBytes      = len(callbackDataPrefix) + callbackHandleChars
	maxCallbackDataBytes   = 64
	maxCallbackQueryIDLen  = 256
	maxCallbackAnswerRunes = 200
	maxEditMessageRunes    = 4096
)

// maxMessageUTF16Units is Telegram's message-length limit in UTF-16 code
// units. The guard counts the escaped HTML text literally with the same rule
// as announcement.MaxBodyLength, so it is deliberately stricter than the Bot
// API's limit counted after entities parsing.
const maxMessageUTF16Units = 4096

// ErrMessageTooLong reports an outbound message whose escaped HTML exceeds
// maxMessageUTF16Units. It is detected before any network call, so callers can
// answer it with fixed copy instead of retrying a message Telegram would never
// accept.
var ErrMessageTooLong = errors.New("telegram: message exceeds the length limit")

// ErrInvalidCallbackData reports callback data that does not match the
// single-handle envelope. It exposes no action, target, or identity.
var ErrInvalidCallbackData = errors.New("telegram: invalid callback data")

// defaultPollHTTPTimeout bounds one getUpdates HTTP exchange. Telegram is
// asked to hold the request for defaultPollTimeout (30s), so the client budget
// must be strictly larger: 30s hold plus 15s for connection setup, request
// upload, and response delivery. A budget equal to the hold leaves no headroom
// and every poll fails with a client timeout.
const defaultPollHTTPTimeout = 45 * time.Second

// APIError is a Bot API response with ok=false. It never carries the bot token.
type APIError struct {
	Method      string
	Code        int
	HTTPStatus  int
	Description string
	RetryAfter  time.Duration
	// CodeFromAPI reports whether Code is the nonzero error_code Telegram sent.
	// Code falls back to the HTTP status when error_code is absent, null, or
	// zero, so diagnostics rely on this flag to distinguish a Bot API code from
	// the status fallback. Valid API codes may equal the HTTP status, so the
	// flag alone carries provenance.
	CodeFromAPI bool
}

// Error renders the Bot API failure without request parameters.
func (e *APIError) Error() string {
	if e.Code == 0 {
		return fmt.Sprintf("telegram %s: %s", e.Method, e.Description)
	}
	return fmt.Sprintf("telegram %s: %d %s", e.Method, e.Code, e.Description)
}

// RetryAfterDuration reports the server-requested wait for a rate limit.
func (e *APIError) RetryAfterDuration() time.Duration { return e.RetryAfter }

// User is the Telegram user identity.
type User struct {
	ID           int64  `json:"id"`
	FirstName    string `json:"first_name"`
	LastName     string `json:"last_name"`
	Username     string `json:"username"`
	LanguageCode string `json:"language_code"`
	IsBot        bool   `json:"is_bot"`
}

// Chat is the Telegram chat identity.
type Chat struct {
	ID   int64  `json:"id"`
	Type string `json:"type"`
}

// Message is the subset of a Telegram message the bot consumes. Callback
// queries reuse it for MaybeInaccessibleMessage: Telegram sends date 0 for an
// inaccessible message, so Accessible reports that case.
type Message struct {
	MessageID int64  `json:"message_id"`
	From      *User  `json:"from"`
	Chat      Chat   `json:"chat"`
	Date      int64  `json:"date"`
	Text      string `json:"text"`
}

// Accessible reports whether a message carries a real message id, chat, and
// date. An inaccessible callback message has date == 0 and must be rejected.
func (m *Message) Accessible() bool {
	return m != nil && m.MessageID != 0 && m.Chat.ID != 0 && m.Date != 0
}

// CallbackQuery is one inline-keyboard callback.
type CallbackQuery struct {
	ID      string   `json:"id"`
	From    *User    `json:"from"`
	Message *Message `json:"message"`
	Data    string   `json:"data"`
}

// AccessibleMessage returns the callback's message only when Telegram reports
// it as accessible.
func (q *CallbackQuery) AccessibleMessage() (*Message, bool) {
	if q == nil || !q.Message.Accessible() {
		return nil, false
	}
	return q.Message, true
}

// Update is one Bot API update. At most one payload field is present, matching
// the Bot API update shape.
type Update struct {
	UpdateID      int64          `json:"update_id"`
	Message       *Message       `json:"message,omitempty"`
	CallbackQuery *CallbackQuery `json:"callback_query,omitempty"`
}

// InlineKeyboardButton is one callback button. CallbackData is the opaque
// server-issued handle; build buttons with NewInlineKeyboardButton so the
// documented 1-64 byte limit and the v1 envelope are enforced.
type InlineKeyboardButton struct {
	Text         string `json:"text"`
	CallbackData string `json:"callback_data"`
}

// InlineKeyboardMarkup is one inline keyboard attached to a message.
type InlineKeyboardMarkup struct {
	InlineKeyboard [][]InlineKeyboardButton `json:"inline_keyboard"`
}

// NewCallbackData returns one opaque v1 callback handle: 12 random bytes as 16
// base64url characters, so the whole payload is 19 ASCII bytes.
func NewCallbackData() (string, error) {
	var raw [callbackHandleBytes]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("telegram callback data: read random handle: %w", err)
	}
	return callbackDataPrefix + base64.RawURLEncoding.EncodeToString(raw[:]), nil
}

// ParseCallbackData validates the single-handle envelope and returns its
// handle. It never interprets the payload as an action, target, or identity.
func ParseCallbackData(data string) (string, error) {
	if err := validateCallbackData(data); err != nil {
		return "", err
	}
	return strings.TrimPrefix(data, callbackDataPrefix), nil
}

// NewInlineKeyboardButton builds one callback button. Invalid callback data is
// rejected without truncation: the payload must be exactly v1:<16 base64url
// characters> and contain no action, target, or identity.
func NewInlineKeyboardButton(text, callbackData string) (InlineKeyboardButton, error) {
	if strings.TrimSpace(text) == "" {
		return InlineKeyboardButton{}, fmt.Errorf("telegram: empty inline keyboard button text")
	}
	if err := validateCallbackData(callbackData); err != nil {
		return InlineKeyboardButton{}, err
	}
	return InlineKeyboardButton{Text: text, CallbackData: callbackData}, nil
}

func validateCallbackData(data string) error {
	if data == "" {
		return fmt.Errorf("%w: empty", ErrInvalidCallbackData)
	}
	if len(data) > maxCallbackDataBytes {
		return fmt.Errorf("%w: %d bytes exceed the %d byte limit", ErrInvalidCallbackData, len(data), maxCallbackDataBytes)
	}
	if len(data) != callbackDataBytes {
		return fmt.Errorf("%w: envelope is %d bytes, want %d", ErrInvalidCallbackData, len(data), callbackDataBytes)
	}
	for i := range len(data) {
		if data[i] < 0x20 || data[i] > 0x7e {
			return fmt.Errorf("%w: payload is not printable ASCII", ErrInvalidCallbackData)
		}
	}
	if !strings.HasPrefix(data, callbackDataPrefix) {
		return fmt.Errorf("%w: missing %q envelope", ErrInvalidCallbackData, callbackDataPrefix)
	}
	handle := data[len(callbackDataPrefix):]
	raw, err := base64.RawURLEncoding.DecodeString(handle)
	if err != nil || len(raw) != callbackHandleBytes {
		return fmt.Errorf("%w: handle is not %d base64url bytes", ErrInvalidCallbackData, callbackHandleBytes)
	}
	if base64.RawURLEncoding.EncodeToString(raw) != handle {
		return fmt.Errorf("%w: handle is not canonical base64url", ErrInvalidCallbackData)
	}
	return nil
}

func validateInlineKeyboard(markup *InlineKeyboardMarkup) error {
	if markup == nil {
		return nil
	}
	for _, row := range markup.InlineKeyboard {
		for _, button := range row {
			if strings.TrimSpace(button.Text) == "" {
				return fmt.Errorf("telegram: empty inline keyboard button text")
			}
			if err := validateCallbackData(button.CallbackData); err != nil {
				return err
			}
		}
	}
	return nil
}

// BotCommand is one command published to the Telegram menu.
type BotCommand struct {
	Command     string `json:"command"`
	Description string `json:"description"`
}

// API is a minimal Telegram Bot API client.
type API struct {
	baseURL string
	token   string
	client  *http.Client
	// pollTimeout bounds only long-polling exchanges; every other call keeps
	// client.Timeout. NewAPI defaults it to defaultPollHTTPTimeout.
	pollTimeout time.Duration
	logger      *slog.Logger
}

// NewAPI builds a client. An empty baseURL uses DefaultBaseURL; a nil HTTP
// client uses a client with a finite overall timeout for non-polling calls.
// The token is required and is never included in returned errors.
func NewAPI(baseURL, token string, client *http.Client, options ...APIOption) (*API, error) {
	if strings.TrimSpace(token) == "" {
		return nil, fmt.Errorf("telegram: empty bot token")
	}
	if baseURL == "" {
		baseURL = DefaultBaseURL
	}
	parsed, err := url.Parse(baseURL)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return nil, fmt.Errorf("telegram: invalid api base url")
	}
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	api := &API{
		baseURL:     strings.TrimSuffix(baseURL, "/"),
		token:       token,
		client:      client,
		pollTimeout: defaultPollHTTPTimeout,
	}
	for _, option := range options {
		if option != nil {
			option(api)
		}
	}
	if api.logger == nil {
		api.logger = slog.New(slog.DiscardHandler)
	}
	return api, nil
}

// GetUpdates performs one long-polling request. offset is the next update id
// the bot expects; timeout bounds how long Telegram may hold the request.
func (a *API) GetUpdates(ctx context.Context, offset int64, limit int, timeout time.Duration) ([]Update, error) {
	body := map[string]any{
		"offset":          offset,
		"limit":           limit,
		"timeout":         int(timeout.Seconds()),
		"allowed_updates": []string{"message", "callback_query"},
	}
	var updates []Update
	if err := a.callWithClient(ctx, a.pollClient(), "getUpdates", body, &updates); err != nil {
		return nil, err
	}
	return updates, nil
}

// SendMessage sends one HTML message. It satisfies Sender and keeps the
// existing visible reply behaviour.
func (a *API) SendMessage(ctx context.Context, chatID identity.ChatID, text string) error {
	_, err := a.SendMessageResult(ctx, chatID, text)
	return err
}

// SendMessageResult sends one HTML message and returns the created message so
// callers can bind its id and chat. The visible request is unchanged.
func (a *API) SendMessageResult(ctx context.Context, chatID identity.ChatID, text string) (Message, error) {
	if units := len(utf16.Encode([]rune(text))); units > maxMessageUTF16Units {
		return Message{}, fmt.Errorf("%w: %d UTF-16 units exceed the %d unit limit", ErrMessageTooLong, units, maxMessageUTF16Units)
	}
	body := map[string]any{
		"chat_id":                  int64(chatID),
		"text":                     text,
		"parse_mode":               "HTML",
		"disable_web_page_preview": true,
	}
	var sent Message
	if err := a.call(ctx, "sendMessage", body, &sent); err != nil {
		return Message{}, err
	}
	return sent, nil
}

// AnswerCallbackQuery answers one callback exactly once. An empty text is
// valid and stops the client progress indicator without a toast.
func (a *API) AnswerCallbackQuery(ctx context.Context, callbackQueryID, text string) error {
	if strings.TrimSpace(callbackQueryID) == "" {
		return fmt.Errorf("telegram answerCallbackQuery: empty callback query id")
	}
	if len(callbackQueryID) > maxCallbackQueryIDLen {
		return fmt.Errorf("telegram answerCallbackQuery: callback query id exceeds %d bytes", maxCallbackQueryIDLen)
	}
	text = strings.TrimSpace(text)
	if utf8.RuneCountInString(text) > maxCallbackAnswerRunes {
		return fmt.Errorf("telegram answerCallbackQuery: text exceeds %d characters", maxCallbackAnswerRunes)
	}
	body := map[string]any{"callback_query_id": callbackQueryID}
	if text != "" {
		body["text"] = text
	}
	return a.call(ctx, "answerCallbackQuery", body, nil)
}

// EditMessageText replaces an existing message in place. Any 400 response,
// including the not-modified description, is an unconfirmed edit and is
// classified by status only.
func (a *API) EditMessageText(ctx context.Context, chatID identity.ChatID, messageID int64, text string, markup *InlineKeyboardMarkup) error {
	if chatID == 0 || messageID == 0 {
		return fmt.Errorf("telegram editMessageText: missing chat or message id")
	}
	if strings.TrimSpace(text) == "" {
		return fmt.Errorf("telegram editMessageText: empty text")
	}
	if utf8.RuneCountInString(text) > maxEditMessageRunes {
		return fmt.Errorf("telegram editMessageText: text exceeds %d characters", maxEditMessageRunes)
	}
	if err := validateInlineKeyboard(markup); err != nil {
		return fmt.Errorf("telegram editMessageText: %w", err)
	}
	body := map[string]any{
		"chat_id":                  int64(chatID),
		"message_id":               messageID,
		"text":                     text,
		"parse_mode":               "HTML",
		"disable_web_page_preview": true,
	}
	if markup != nil {
		body["reply_markup"] = markup
	}
	return a.call(ctx, "editMessageText", body, nil)
}

// EditMessageReplyMarkup replaces or removes the inline keyboard of an existing
// message. A nil markup removes the keyboard with an empty inline keyboard.
func (a *API) EditMessageReplyMarkup(ctx context.Context, chatID identity.ChatID, messageID int64, markup *InlineKeyboardMarkup) error {
	if chatID == 0 || messageID == 0 {
		return fmt.Errorf("telegram editMessageReplyMarkup: missing chat or message id")
	}
	if err := validateInlineKeyboard(markup); err != nil {
		return fmt.Errorf("telegram editMessageReplyMarkup: %w", err)
	}
	if markup == nil {
		markup = &InlineKeyboardMarkup{InlineKeyboard: [][]InlineKeyboardButton{}}
	}
	body := map[string]any{
		"chat_id":      int64(chatID),
		"message_id":   messageID,
		"reply_markup": markup,
	}
	return a.call(ctx, "editMessageReplyMarkup", body, nil)
}

// SetMyCommands publishes the command menu.
func (a *API) SetMyCommands(ctx context.Context, commands []BotCommand) error {
	if len(commands) == 0 {
		return fmt.Errorf("telegram: empty command menu")
	}
	body := map[string]any{"commands": commands}
	return a.call(ctx, "setMyCommands", body, nil)
}

type apiEnvelope struct {
	OK          bool            `json:"ok"`
	Result      json.RawMessage `json:"result"`
	ErrorCode   *int            `json:"error_code"`
	Description string          `json:"description"`
	Parameters  struct {
		RetryAfter int `json:"retry_after"`
	} `json:"parameters"`
}

func (a *API) call(ctx context.Context, method string, payload any, result any) error {
	return a.callWithClient(ctx, a.client, method, payload, result)
}

// pollClient applies the poll budget to a copy of the shared client. The copy
// shares the transport (and its connection pool) while leaving the original
// overall timeout in place for sendMessage, setMyCommands, and friends.
func (a *API) pollClient() *http.Client {
	client := http.Client{}
	if a.client != nil {
		client = *a.client
	}
	client.Timeout = defaultPollHTTPTimeout
	if a.pollTimeout > 0 {
		client.Timeout = a.pollTimeout
	}
	return &client
}

// callWithClient performs one Bot API request with the supplied client, which
// lets getUpdates opt into a longer budget than the shared client's timeout.
func (a *API) callWithClient(ctx context.Context, client *http.Client, method string, payload any, result any) error {
	started := time.Now()
	// A per-call trace keeps connection reuse local to this attempt, so
	// concurrent exchanges never share mutable observation state.
	var reused *bool
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) {
			value := info.Reused
			reused = &value
		},
	})
	encoded, err := json.Marshal(payload)
	if err != nil {
		a.recordAttemptFailure(ctx, method, started, "encode", reused, err)
		return fmt.Errorf("telegram %s: encode request: %w", method, err)
	}
	endpoint := a.baseURL + "/bot" + a.token + "/" + method
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(encoded))
	if err != nil {
		a.recordAttemptFailure(ctx, method, started, "build", reused, err)
		return fmt.Errorf("telegram %s: build request: %s", method, a.redact(err.Error()))
	}
	request.Header.Set("Content-Type", "application/json")

	response, err := client.Do(request)
	if err != nil {
		if ctxErr := ctx.Err(); errors.Is(ctxErr, context.Canceled) {
			return fmt.Errorf("telegram %s: %w", method, ctxErr)
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			a.recordAttemptFailure(ctx, method, started, "transport", reused, ctxErr)
			return fmt.Errorf("telegram %s: %w", method, ctxErr)
		}
		// url.Error embeds the request URL, which contains the token. Keep only
		// a fixed network category; the raw transport error never leaves here.
		transport := &transportError{Method: method, Category: networkErrorClass(err)}
		a.recordAttemptFailure(ctx, method, started, "transport", reused, transport)
		return transport
	}
	defer func() {
		_ = response.Body.Close()
	}()

	limited := io.LimitReader(response.Body, maxResponseBytes)
	decoder := json.NewDecoder(limited)
	var envelope apiEnvelope
	if err := decoder.Decode(&envelope); err != nil {
		// The body may be an HTML error page from a proxy. Keep the numeric
		// status only; decoder text and the body are not diagnostic-safe.
		decodeErr := &responseError{Method: method, Status: response.StatusCode}
		a.recordAttemptFailure(ctx, method, started, "decode", reused, decodeErr)
		return decodeErr
	}
	if !envelope.OK {
		apiErr := a.apiError(method, envelope, response.StatusCode)
		a.recordAttemptFailure(ctx, method, started, "status", reused, apiErr)
		return apiErr
	}
	if result == nil {
		return nil
	}
	if err := json.Unmarshal(envelope.Result, result); err != nil {
		decodeErr := fmt.Errorf("%w: telegram %s: decode result: %s", ErrExchangeDecode, method, a.redact(err.Error()))
		a.recordAttemptFailure(ctx, method, started, "decode", reused, decodeErr)
		return decodeErr
	}
	return nil
}

func (a *API) apiError(method string, envelope apiEnvelope, status int) error {
	code := 0
	if envelope.ErrorCode != nil {
		code = *envelope.ErrorCode
	}
	if code == 0 {
		code = status
	}
	description := strings.TrimSpace(envelope.Description)
	if description == "" {
		description = http.StatusText(code)
	}
	return &APIError{
		Method:      method,
		Code:        code,
		HTTPStatus:  status,
		Description: a.redact(description),
		RetryAfter:  time.Duration(envelope.Parameters.RetryAfter) * time.Second,
		CodeFromAPI: envelope.ErrorCode != nil && *envelope.ErrorCode != 0,
	}
}

// APIOption configures a Bot API client. Zero options leave the client with a
// discard logger, which is correct for fixtures but never for production.
type APIOption func(*API)

// WithLogger injects the process logger that owns the Bot API attempt records.
func WithLogger(logger *slog.Logger) APIOption {
	return func(api *API) {
		if logger != nil {
			api.logger = logger
		}
	}
}

// recordAttemptFailure writes exactly one operational record for a failed Bot
// API attempt. The Bot API exchange owns this record, so callers must never
// repeat it. Only bounded, pre-validated values are emitted: the method,
// failure stage, elapsed time, observed connection reuse, numeric status, and
// the sanitized class plus transport I/O classification. The upstream
// description and raw error text are never read here.
func (a *API) recordAttemptFailure(ctx context.Context, method string, started time.Time, stage string, reused *bool, err error) {
	fields := []logging.Field{
		logging.Component("telegram"),
		logging.Stage(stage),
		logging.Method(method),
		logging.Duration(time.Since(started)),
		logging.ErrorClass(ErrorClass(err)),
	}
	if reused != nil {
		fields = append(fields, logging.ConnectionReused(*reused))
	}
	if status, ok := ErrorStatus(err); ok {
		fields = append(fields, logging.Status(status))
	} else {
		var apiErr *APIError
		if errors.As(err, &apiErr) && plausibleStatus(apiErr.Code) {
			fields = append(fields, logging.Status(apiErr.Code))
		}
	}
	var transportErr *transportError
	if errors.As(err, &transportErr) {
		operation, reason := ioFailure(err)
		fields = append(fields, logging.IOOperation(operation), logging.IOReason(reason))
	}
	logging.EmitContext(ctx, a.logger, slog.LevelWarn, logging.MsgOutboundRequestFailed, fields...)
}

// ioFailure classifies a transport failure into the closed io_operation and
// io_reason sets using typed network errors only.
func ioFailure(err error) (operation, reason string) {
	operation = "other"
	var opErr *net.OpError
	if errors.As(err, &opErr) {
		switch opErr.Op {
		case "read":
			operation = "read"
		case "write":
			operation = "write"
		}
	}
	switch {
	case errors.Is(err, syscall.ECONNRESET):
		reason = "reset"
	case errors.Is(err, syscall.EPIPE):
		reason = "pipe"
	case errors.Is(err, io.ErrUnexpectedEOF):
		reason = "unexpected_eof"
	case errors.Is(err, io.EOF):
		reason = "eof"
	default:
		reason = "other"
	}
	return operation, reason
}

// redact removes the bot token from a trust-boundary message.
func (a *API) redact(value string) string {
	if a.token == "" {
		return value
	}
	return strings.ReplaceAll(value, a.token, "<redacted>")
}

// AsAPIError extracts a Bot API failure.
func AsAPIError(err error) (*APIError, bool) {
	var apiErr *APIError
	if errors.As(err, &apiErr) {
		return apiErr, true
	}
	return nil, false
}

// EditFailure classifies an edit result by HTTP status only. API descriptions
// are never inspected: a not-modified 400 is unconfirmed, not success.
type EditFailure string

const (
	EditFailureNone        EditFailure = ""
	EditFailureUnconfirmed EditFailure = "edit_unconfirmed"
	EditFailureForbidden   EditFailure = "edit_forbidden"
	EditFailureRateLimited EditFailure = "edit_rate_limited"
	EditFailureServer      EditFailure = "edit_server_failure"
	EditFailureTransport   EditFailure = "edit_transport"
)

// ClassifyEdit reports how an edit call failed. Any 400 (including a
// not-modified description), an undecodable response, or an unexpected API
// error is unconfirmed; 403, 429, and 5xx keep their own classes; a transport
// failure or client deadline is edit_transport.
func ClassifyEdit(err error) EditFailure {
	if err == nil {
		return EditFailureNone
	}
	var apiErr *APIError
	if errors.As(err, &apiErr) {
		switch status := apiErr.HTTPStatus; {
		case status == http.StatusForbidden:
			return EditFailureForbidden
		case status == http.StatusTooManyRequests:
			return EditFailureRateLimited
		case status >= 500 && status <= 599:
			return EditFailureServer
		default:
			return EditFailureUnconfirmed
		}
	}
	var transportErr *transportError
	if errors.As(err, &transportErr) {
		return EditFailureTransport
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return EditFailureTransport
	}
	return EditFailureUnconfirmed
}
