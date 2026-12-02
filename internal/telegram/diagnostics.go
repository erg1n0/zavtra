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
	Method   string
	Category string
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

// plausibleStatus reports whether code is a valid HTTP or Bot API status.
func plausibleStatus(code int) bool {
	return code >= 100 && code <= 599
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
