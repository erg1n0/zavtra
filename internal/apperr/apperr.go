// Package apperr defines the service-wide error taxonomy: sentinel errors for
// expected conditions, typed errors that carry context, and classification
// helpers for single-point logging.
package apperr

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
)

// Sentinel errors name expected conditions. Callers match them with errors.Is.
var (
	ErrNotFound            = errors.New("not found")
	ErrConflict            = errors.New("conflict")
	ErrNotPublished        = errors.New("not published")
	ErrUnknownSchedule     = errors.New("schedule unknown")
	ErrSourceUnavailable   = errors.New("source unavailable")
	ErrPayloadIncompatible = errors.New("payload incompatible")
	ErrUnmappedQueue       = errors.New("queue unmapped")
	ErrRegionUnsupported   = errors.New("region unsupported")
	ErrLookupUnsupported   = errors.New("lookup unsupported")
	ErrUnauthorized        = errors.New("unauthorized")
	ErrRateLimited         = errors.New("rate limited")
	ErrRecipientBlocked    = errors.New("recipient blocked")
	ErrExpiredIntent       = errors.New("intent expired")
	ErrRefreshConflict     = errors.New("refresh conflict")
	ErrLeaseLost           = errors.New("lease lost")
)

// SourceError adds source, region, and operation context to a failure.
type SourceError struct {
	Source string
	Region string
	Op     string
	Err    error
}

// Error renders a lowercase, punctuation-free description of the failure.
func (e *SourceError) Error() string {
	if e.Region != "" {
		return fmt.Sprintf("source %s region %s op %s: %v", e.Source, e.Region, e.Op, e.Err)
	}
	return fmt.Sprintf("source %s op %s: %v", e.Source, e.Op, e.Err)
}

// Unwrap exposes the underlying error to errors.Is and errors.As.
func (e *SourceError) Unwrap() error { return e.Err }

// DeliveryError adds delivery attempt context to a failure.
type DeliveryError struct {
	IntentKey string
	Attempt   int
	Class     string
	Err       error
}

// Error renders a lowercase, punctuation-free description of the failure.
func (e *DeliveryError) Error() string {
	if e.Err == nil {
		return fmt.Sprintf("delivery intent %s attempt %d class %s", e.IntentKey, e.Attempt, e.Class)
	}
	return fmt.Sprintf("delivery intent %s attempt %d class %s: %v", e.IntentKey, e.Attempt, e.Class, e.Err)
}

// Unwrap exposes the underlying error to errors.Is and errors.As.
func (e *DeliveryError) Unwrap() error { return e.Err }

// ValidationError names the invalid field and the reason.
type ValidationError struct {
	Field string
	Err   error
}

// Error renders a lowercase, punctuation-free description of the failure.
func (e *ValidationError) Error() string {
	if e.Err == nil {
		return fmt.Sprintf("invalid %s", e.Field)
	}
	return fmt.Sprintf("invalid %s: %v", e.Field, e.Err)
}

// Unwrap exposes the underlying error to errors.Is and errors.As.
func (e *ValidationError) Unwrap() error { return e.Err }

// WrapSource adds source context to err. It returns nil when err is nil.
func WrapSource(source, region, op string, err error) error {
	if err == nil {
		return nil
	}
	return &SourceError{Source: source, Region: region, Op: op, Err: err}
}

// WrapDelivery adds delivery attempt context to err. It returns nil when err
// is nil.
func WrapDelivery(intentKey string, attempt int, class string, err error) error {
	if err == nil {
		return nil
	}
	return &DeliveryError{IntentKey: intentKey, Attempt: attempt, Class: class, Err: err}
}

// WrapValidation names the invalid field. It returns nil when err is nil.
func WrapValidation(field string, err error) error {
	if err == nil {
		return nil
	}
	return &ValidationError{Field: field, Err: err}
}

// Class returns a low-cardinality classification for err, suitable for
// structured logs. It never returns an empty string.
func Class(err error) string {
	if err == nil {
		return "none"
	}
	if errors.Is(err, context.Canceled) {
		return "canceled"
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "deadline_exceeded"
	}

	var validationErr *ValidationError
	if errors.As(err, &validationErr) {
		return "validation"
	}
	var deliveryErr *DeliveryError
	if errors.As(err, &deliveryErr) && deliveryErr.Class != "" {
		return deliveryErr.Class
	}

	for _, entry := range sentinelClasses {
		if errors.Is(err, entry.err) {
			return entry.class
		}
	}

	var sourceErr *SourceError
	if errors.As(err, &sourceErr) {
		return "source"
	}
	if deliveryErr != nil {
		return "delivery"
	}
	return "internal"
}

// ClassAttr returns the classified error as the canonical log attribute.
// Terminating handlers log the error once and include this attribute.
func ClassAttr(err error) slog.Attr {
	return slog.String("error_class", Class(err))
}

// Operation returns the bounded operation recorded by the nearest
// [SourceError], or "" when err carries none. It never returns raw error text:
// a value that is not a short lowercase identifier is dropped.
func Operation(err error) string {
	var sourceErr *SourceError
	if !errors.As(err, &sourceErr) || !boundedToken(sourceErr.Op) {
		return ""
	}
	return sourceErr.Op
}

// maxBoundedTokenLen bounds an exposed operation or stage value. The limit is
// far above every identifier the service uses, so a longer value is raw text.
const maxBoundedTokenLen = 32

// boundedToken reports whether value is a short lowercase identifier suitable
// for a structured log attribute: 1..maxBoundedTokenLen bytes of [a-z0-9_-]
// starting with a letter. Raw error text, paths, and identifiers fail.
func boundedToken(value string) bool {
	if len(value) == 0 || len(value) > maxBoundedTokenLen {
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

var sentinelClasses = []struct {
	err   error
	class string
}{
	{ErrNotFound, "not_found"},
	{ErrConflict, "conflict"},
	{ErrNotPublished, "not_published"},
	{ErrUnknownSchedule, "unknown_schedule"},
	{ErrSourceUnavailable, "source_unavailable"},
	{ErrPayloadIncompatible, "payload_incompatible"},
	{ErrUnmappedQueue, "unmapped_queue"},
	{ErrRegionUnsupported, "region_unsupported"},
	{ErrLookupUnsupported, "lookup_unsupported"},
	{ErrUnauthorized, "unauthorized"},
	{ErrRateLimited, "rate_limited"},
	{ErrRecipientBlocked, "recipient_blocked"},
	{ErrExpiredIntent, "expired_intent"},
	{ErrRefreshConflict, "refresh_conflict"},
	{ErrLeaseLost, "lease_lost"},
}
