package telegram

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"syscall"
)

// transportError is a failed HTTP exchange that never produced a Bot API
// response. The raw transport error embeds the request URL and therefore the
// bot token, so only a fixed network category is retained.
type transportError struct {
	Method    string
	Category  string
	Operation string
	Reason    string
	Deadline  bool
}

func (e *transportError) Is(target error) bool {
	return e.Deadline && target == context.DeadlineExceeded
}

// Error renders the failure without transport text, URL, or token.
func (e *transportError) Error() string {
	return fmt.Sprintf("telegram %s: transport %s failure", e.Method, e.Category)
}

// responseError is an HTTP response that did not decode as a Bot API envelope.
// It keeps only the numeric status; the response body is never retained.
type responseError struct {
	Method string
	Status int
}

// Error renders the failure without decoder text or response data.
func (e *responseError) Error() string {
	return fmt.Sprintf("telegram %s: unexpected response status %d", e.Method, e.Status)
}

// ErrExchangeDecode reports a valid Bot API envelope whose result could not be
// decoded. It marks the failure as owned by the API exchange attempt record, so
// a poll loop must not repeat it. The wrapped message stays redacted and the
// class is bounded by [errorClass].
var ErrExchangeDecode = errors.New("telegram: undecodable result")

// networkErrorClass maps a transport failure to a fixed allowlisted category.
// The categories must stay stable: they are the only network detail allowed in
// diagnostic logs.
func networkErrorClass(err error) string {
	if err == nil {
		return networkClassOther
	}
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return networkClassDNS
	}
	var certErr *tls.CertificateVerificationError
	var unknownAuthority x509.UnknownAuthorityError
	var certInvalid x509.CertificateInvalidError
	var hostname x509.HostnameError
	var recordHeader tls.RecordHeaderError
	if errors.As(err, &certErr) || errors.As(err, &unknownAuthority) ||
		errors.As(err, &certInvalid) || errors.As(err, &hostname) ||
		errors.As(err, &recordHeader) {
		return networkClassTLS
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return networkClassTimeout
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return networkClassTimeout
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) {
		switch opErr.Op {
		case "dial":
			return networkClassConnect
		case "read", "write":
			return networkClassReadWrite
		}
	}
	if errors.Is(err, syscall.ECONNREFUSED) {
		return networkClassConnect
	}
	if errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE) ||
		errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return networkClassReadWrite
	}
	return networkClassOther
}

const (
	networkClassDNS       = "dns"
	networkClassConnect   = "connect"
	networkClassTLS       = "tls"
	networkClassTimeout   = "timeout"
	networkClassReadWrite = "read_write"
	networkClassOther     = "other"
)

// logErrorAttrs builds bounded attributes for a Telegram transport or handler
// failure. It never calls err.Error(): Bot API descriptions, request URLs, and
// wrapped errors can carry message text, identifiers, or the bot token.
func logErrorAttrs(err error) []any {
	attrs := []any{"error_class", errorClass(err)}
	var apiErr *APIError
	if errors.As(err, &apiErr) {
		if plausibleStatus(apiErr.HTTPStatus) {
			attrs = append(attrs, "http_status", apiErr.HTTPStatus)
		}
		// A fallback Code mirrors the HTTP status; only a nonzero code Telegram
		// actually sent is a Bot API code.
		if apiErr.CodeFromAPI && plausibleStatus(apiErr.Code) {
			attrs = append(attrs, "api_code", apiErr.Code)
		}
	}
	var respErr *responseError
	if errors.As(err, &respErr) && plausibleStatus(respErr.Status) {
		attrs = append(attrs, "http_status", respErr.Status)
	}
	return attrs
}

// errorClass maps an error to a small fixed set of diagnostic classes.
func errorClass(err error) string {
	switch {
	case err == nil:
		return "none"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline_exceeded"
	case errors.Is(err, ErrExchangeDecode):
		return "invalid_response"
	}
	var transportErr *transportError
	if errors.As(err, &transportErr) {
		return transportErr.Category
	}
	var respErr *responseError
	if errors.As(err, &respErr) {
		return "invalid_response"
	}
	var apiErr *APIError
	if errors.As(err, &apiErr) {
		return "telegram_api"
	}
	return "internal"
}

// isExchangeFailure reports whether err is a Bot API exchange failure whose
// single attempt record is owned by the API client. A loop or handler boundary
// must not repeat it.
func isExchangeFailure(err error) bool {
	var transportErr *transportError
	var responseErr *responseError
	var apiErr *APIError
	return errors.Is(err, ErrExchangeDecode) ||
		errors.As(err, &transportErr) || errors.As(err, &responseErr) || errors.As(err, &apiErr)
}

// plausibleStatus reports whether code is a valid HTTP or Bot API status.
func plausibleStatus(code int) bool {
	return code >= 100 && code <= 599
}

// botAPIMethods is the closed set of methods this client issues. An accessor
// returns a method only when it belongs to the set, so an arbitrary string in
// an error value can never be surfaced as a method.
var botAPIMethods = map[string]struct{}{
	"getUpdates":             {},
	"sendMessage":            {},
	"answerCallbackQuery":    {},
	"editMessageText":        {},
	"editMessageReplyMarkup": {},
	"setMyCommands":          {},
}

// ErrorClass returns the bounded diagnostic class for err. It never returns
// raw error text or an upstream description, and a sanitized [MenuSetupError]
// keeps the class it was built with.
func ErrorClass(err error) string {
	var setup *MenuSetupError
	if errors.As(err, &setup) && boundedDiagnosticToken(setup.ErrorClass) {
		return setup.ErrorClass
	}
	return errorClass(err)
}

// ErrorStage returns the polling or handler stage recorded on err, or "" when
// the error carries no bounded stage. It never returns raw error text.
func ErrorStage(err error) string {
	var staged *stageError
	if !errors.As(err, &staged) || !boundedDiagnosticToken(staged.stage) {
		return ""
	}
	return staged.stage
}

// ErrorMethod returns the Bot API method recorded on err, or "" when no
// bounded method is present. A sanitized [MenuSetupError] always names
// setMyCommands, the only method that produces it.
func ErrorMethod(err error) string {
	var setup *MenuSetupError
	if errors.As(err, &setup) {
		return "setMyCommands"
	}
	var method string
	var apiErr *APIError
	var transportErr *transportError
	var respErr *responseError
	switch {
	case errors.As(err, &apiErr):
		method = apiErr.Method
	case errors.As(err, &transportErr):
		method = transportErr.Method
	case errors.As(err, &respErr):
		method = respErr.Method
	default:
		return ""
	}
	if _, ok := botAPIMethods[method]; !ok {
		return ""
	}
	return method
}

// ErrorStatus returns the HTTP status observed for err and whether it is a
// plausible status. It reports no status for a transport failure or a
// sanitized [MenuSetupError], which retains only a Bot API code.
func ErrorStatus(err error) (int, bool) {
	var apiErr *APIError
	if errors.As(err, &apiErr) && plausibleStatus(apiErr.HTTPStatus) {
		return apiErr.HTTPStatus, true
	}
	var respErr *responseError
	if errors.As(err, &respErr) && plausibleStatus(respErr.Status) {
		return respErr.Status, true
	}
	return 0, false
}

// maxDiagnosticTokenLen bounds an exposed class or stage value. Every value
// the service uses is far shorter, so a longer value is raw text.
const maxDiagnosticTokenLen = 32

// boundedDiagnosticToken reports whether value is a short lowercase identifier
// suitable for a structured log attribute: 1..maxDiagnosticTokenLen bytes of
// [a-z0-9_-] starting with a letter. Raw error text and identifiers fail.
func boundedDiagnosticToken(value string) bool {
	if len(value) == 0 || len(value) > maxDiagnosticTokenLen {
		return false
	}
	if value[0] < 'a' || value[0] > 'z' {
		return false
	}
	for i := range len(value) {
		switch c := value[i]; {
		case c >= 'a' && c <= 'z', c >= '0' && c <= '9', c == '_', c == '-':
		default:
			return false
		}
	}
	return true
}

// MenuSetupError is the fixed diagnostic for a failed command-menu
// registration. It keeps only a bounded error class and Bot API status code;
// the upstream description, request URL, and token never survive the boundary.
type MenuSetupError struct {
	ErrorClass string
	APICode    int
}

// Error returns a fixed message. It deliberately omits the upstream Bot API
// description so outer fatal and component logging cannot print it.
func (e *MenuSetupError) Error() string {
	return "telegram: command menu registration failed"
}

// Attrs returns bounded log attributes for the failure event. An API code is
// reported only when it is a plausible HTTP status.
func (e *MenuSetupError) Attrs() []any {
	attrs := []any{"error_class", e.ErrorClass}
	if plausibleStatus(e.APICode) {
		attrs = append(attrs, "api_code", e.APICode)
	}
	return attrs
}

// NewMenuSetupError sanitizes a SetMyCommands failure. It does not wrap the
// original error: unwrapping would re-expose the upstream description and
// transport text to any caller that formats the error.
func NewMenuSetupError(err error) *MenuSetupError {
	setup := &MenuSetupError{ErrorClass: errorClass(err)}
	var apiErr *APIError
	if errors.As(err, &apiErr) && plausibleStatus(apiErr.Code) {
		setup.APICode = apiErr.Code
	}
	return setup
}

// stageError records which polling stage failed so the loop boundary can log a
// useful stage without exposing the wrapped error text. Per-update failures
// such as acknowledgements also carry the affected update id, so the top-level
// event can name the update without a second diagnostic log line.
type stageError struct {
	stage       string
	updateID    int64
	hasUpdateID bool
	err         error
}

func (e *stageError) Error() string { return e.err.Error() }

func (e *stageError) Unwrap() error { return e.err }

func withStage(stage string, err error) error {
	if err == nil {
		return nil
	}
	return &stageError{stage: stage, err: err}
}

// withUpdateStage is withStage for a stage that applies to one inbox update.
func withUpdateStage(stage string, updateID int64, err error) error {
	if err == nil {
		return nil
	}
	return &stageError{stage: stage, updateID: updateID, hasUpdateID: true, err: err}
}

func errorStage(err error) string {
	var staged *stageError
	if errors.As(err, &staged) {
		return staged.stage
	}
	return "poll"
}

// errorUpdateID reports the update id attached to a stage failure, if any.
func errorUpdateID(err error) (int64, bool) {
	var staged *stageError
	if errors.As(err, &staged) && staged.hasUpdateID {
		return staged.updateID, true
	}
	return 0, false
}
