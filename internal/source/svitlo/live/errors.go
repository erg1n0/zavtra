package live

import (
	"context"
	"errors"
	"net"

	"energy-mk/internal/apperr"
)

// safeFailure is a closed, static error that never embeds dynamic values,
// URLs, headers, bodies, credentials, or raw transport exception text.
type safeFailure struct {
	msg    string
	causes []error
}

func (e *safeFailure) Error() string   { return e.msg }
func (e *safeFailure) Unwrap() []error { return e.causes }
func (e *safeFailure) safe()           {}

type safeError interface {
	error
	safe()
}

var (
	errSourceUnavailable = &safeFailure{"svitlo source unavailable", []error{apperr.ErrSourceUnavailable}}
	errTimeout           = &safeFailure{"svitlo request timed out", []error{apperr.ErrSourceUnavailable, context.DeadlineExceeded}}
	errCanceled          = &safeFailure{"svitlo request canceled", []error{apperr.ErrSourceUnavailable, context.Canceled}}
	errCloseFailed       = &safeFailure{"svitlo response close failed", []error{apperr.ErrSourceUnavailable}}
	errEndpointRejected  = &safeFailure{"svitlo endpoint rejected", []error{apperr.ErrSourceUnavailable}}
	errAddressRejected   = &safeFailure{"svitlo resolved address rejected", []error{apperr.ErrSourceUnavailable}}
	errUnexpectedStatus  = &safeFailure{"svitlo response status rejected", []error{apperr.ErrSourceUnavailable}}
	errMalformedResponse = &safeFailure{"svitlo response malformed", []error{apperr.ErrPayloadIncompatible}}
	errHeaderBytes       = &safeFailure{"svitlo response header bytes limit exceeded", []error{apperr.ErrPayloadIncompatible}}
	errHeaderFields      = &safeFailure{"svitlo response header field limit exceeded", []error{apperr.ErrPayloadIncompatible}}
	errBodyTooLarge      = &safeFailure{"svitlo response body limit exceeded", []error{apperr.ErrPayloadIncompatible}}
	errMediaType         = &safeFailure{"svitlo response media type rejected", []error{apperr.ErrPayloadIncompatible}}
	errCharset           = &safeFailure{"svitlo response charset rejected", []error{apperr.ErrPayloadIncompatible}}
	errEncoding          = &safeFailure{"svitlo response encoding rejected", []error{apperr.ErrPayloadIncompatible}}
	errInvalidUTF8       = &safeFailure{"svitlo response is not utf-8", []error{apperr.ErrPayloadIncompatible}}
)

// sanitizeFailure maps any error to a closed safe category. It preserves only
// this package's static failures and never copies raw error text.
func sanitizeFailure(err error, fallback error, contexts ...context.Context) error {
	if err == nil {
		return nil
	}
	for _, ctx := range contexts {
		if ctx == nil {
			continue
		}
		if errors.Is(ctx.Err(), context.Canceled) {
			return errCanceled
		}
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return errTimeout
		}
	}
	var safeErr safeError
	if errors.As(err, &safeErr) {
		return err
	}
	if errors.Is(err, context.Canceled) {
		return errCanceled
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return errTimeout
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return errTimeout
	}
	if errors.Is(err, apperr.ErrPayloadIncompatible) {
		return errMalformedResponse
	}
	if fallback != nil {
		return fallback
	}
	return errSourceUnavailable
}
