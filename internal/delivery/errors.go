package delivery

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"strings"
	"syscall"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/schedule/status"
)

// Pre-send schedule failures are distinct from provider parse errors and
// Telegram transport outcomes. Providers may wrap these sentinels so delivery
// can preserve an actionable category without exposing provider details.
var (
	// ErrScheduleRefreshUnavailable means a bounded refresh did not complete.
	ErrScheduleRefreshUnavailable = errors.New("delivery: schedule refresh unavailable")
	// ErrScheduleRefreshDenied means delivery refresh eligibility was denied by
	// durable cooldown, budget, selection ceiling or publication-age rules. No
	// request was issued and freshness is unchanged; a stale send suppresses as
	// the existing stale schedule outcome.
	ErrScheduleRefreshDenied = errors.New("delivery: schedule refresh denied")
	// ErrScheduleRefreshAuthorityChanged means the grant, generation or scope
	// fence changed before or during a refresh. No stale evidence may be used.
	ErrScheduleRefreshAuthorityChanged = errors.New("delivery: schedule refresh authority changed")
	// ErrScheduleRefreshActivationChanged means a higher-priority source was
	// selected before or during a refresh.
	ErrScheduleRefreshActivationChanged = errors.New("delivery: schedule refresh activation changed")
	// ErrScheduleStorage marks a persistence failure at a schedule boundary.
	// Delivery must propagate it without a terminal refusal or transport.
	ErrScheduleStorage = errors.New("delivery: schedule storage failure")
	// ErrSvitloCoverage means the frozen claim is not supported by Svitlo's
	// explicit coverage evidence.
	ErrSvitloCoverage = errors.New("delivery: svitlo coverage does not support claim")
	// ErrScheduleRefreshConflict means another owner held the refresh lease.
	ErrScheduleRefreshConflict = errors.New("delivery: schedule refresh conflict")
	// ErrQualificationNotAllowed means the live qualified decision does not
	// permit this intent kind, date or trigger.
	ErrQualificationNotAllowed = errors.New("delivery: qualification does not permit intent")
	// ErrQualificationEvidence means durable policy evidence is missing or
	// incompatible with the live decision.
	ErrQualificationEvidence = errors.New("delivery: missing or incompatible qualification evidence")
	// ErrQualificationFrame means a frozen body's qualification frame is
	// missing or conflicts with the live decision.
	ErrQualificationFrame = errors.New("delivery: frozen qualification frame incompatible with live decision")
	// ErrMalformedPolicyEvidence means durable policy evidence is corrupt and
	// must keep the interrupted/error treatment rather than become a refusal.
	ErrMalformedPolicyEvidence = errors.New("delivery: malformed policy evidence")
)

// PolicyRefusalError is a deterministic presentation refusal, not a retryable
// transport failure. Callers match its sentinel cause with errors.Is/errors.As.
type PolicyRefusalError struct {
	Mode    status.Mode
	Reason  status.QualificationReason
	Failure ScheduleFailure
	Err     error
}

func (e *PolicyRefusalError) Error() string {
	if e == nil || e.Err == nil {
		return "delivery: presentation refused"
	}
	return "delivery: presentation refused: " + e.Err.Error()
}
func (e *PolicyRefusalError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// Class is the Telegram delivery error classification. It decides whether an
// attempt may be retried and what the terminal delivery state becomes.
type Class string

// Canonical attempt classes. Only rate limits and pre-request transport
// failures are demonstrably undelivered; everything else is terminal.
const (
	// ClassRateLimited is an explicit 429 rejection before delivery.
	ClassRateLimited Class = "rate_limited"
	// ClassUnreachable is a transport failure detected before any request
	// bytes were written, such as connection refusal or name resolution.
	ClassUnreachable Class = "unreachable"
	// ClassRecipientBlocked is a permanent recipient error: the bot was
	// blocked, the user was deactivated, or the chat does not exist.
	ClassRecipientBlocked Class = "recipient_blocked"
	// ClassPermanent is any other permanent request error that must not be
	// retried.
	ClassPermanent Class = "permanent"
	// ClassAmbiguous means Telegram may have accepted the message: a 5xx
	// response, a timeout, a reset after the request was written, or any
	// unclassified failure. It is terminal and never retried.
	ClassAmbiguous Class = "ambiguous"
	// ClassCrashInFlight marks an attempt interrupted by a process stop. The
	// message may have been accepted, so it is terminal uncertain.
	ClassCrashInFlight Class = "crash_in_flight"
)

// Valid reports whether the class is one of the canonical values.
func (c Class) Valid() bool {
	switch c {
	case ClassRateLimited, ClassUnreachable, ClassRecipientBlocked, ClassPermanent, ClassAmbiguous, ClassCrashInFlight:
		return true
	default:
		return false
	}
}

// Retryable reports whether the class is demonstrably undelivered and may be
// retried under the same deduplication key.
func (c Class) Retryable() bool {
	return c == ClassRateLimited || c == ClassUnreachable
}

// SendError classifies one send attempt. The embedded error is preserved for
// logs and errors.Is/errors.As inspection.
type SendError struct {
	Class      Class
	RetryAfter time.Duration
	Err        error
}

// Error renders a lowercase, punctuation-free description of the failure.
func (e *SendError) Error() string {
	if e == nil {
		return "send failed"
	}
	if e.Err == nil {
		return fmt.Sprintf("send failed class %s", e.Class)
	}
	return fmt.Sprintf("send failed class %s: %v", e.Class, e.Err)
}

// Unwrap exposes the underlying transport or API error.
func (e *SendError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// Is maps the class onto the shared error sentinels so consumers can branch on
// apperr.ErrRateLimited and apperr.ErrRecipientBlocked.
func (e *SendError) Is(target error) bool {
	if e == nil || target == nil {
		return false
	}
	switch e.Class {
	case ClassRateLimited:
		return errors.Is(target, apperr.ErrRateLimited)
	case ClassRecipientBlocked:
		return errors.Is(target, apperr.ErrRecipientBlocked)
	default:
		return false
	}
}

// RateLimited builds an explicit 429 rejection.
func RateLimited(retryAfter time.Duration, err error) *SendError {
	if retryAfter < 0 {
		retryAfter = 0
	}
	return &SendError{Class: ClassRateLimited, RetryAfter: retryAfter, Err: err}
}

// RecipientBlocked builds a permanent recipient error.
func RecipientBlocked(err error) *SendError {
	return &SendError{Class: ClassRecipientBlocked, Err: err}
}

// Permanent builds a permanent request error that is not a recipient failure.
func Permanent(err error) *SendError {
	return &SendError{Class: ClassPermanent, Err: err}
}

// Ambiguous builds a terminal, indeterminate outcome.
func Ambiguous(err error) *SendError {
	return &SendError{Class: ClassAmbiguous, Err: err}
}

// Unreachable builds a transport failure detected before request bytes were
// written.
func Unreachable(err error) *SendError {
	return &SendError{Class: ClassUnreachable, Err: err}
}

// FromStatus classifies a Bot API HTTP response. description is Telegram's
// error description when available; it disambiguates blocked/deactivated
// recipients that arrive as a 400 response.
func FromStatus(status int, description string, retryAfter time.Duration, err error) *SendError {
	lower := strings.ToLower(description)
	recipientGone := strings.Contains(lower, "bot was blocked") ||
		strings.Contains(lower, "user is deactivated") ||
		strings.Contains(lower, "chat not found") ||
		strings.Contains(lower, "bot can't initiate conversation") ||
		strings.Contains(lower, "peer_id_invalid")

	switch {
	case status == 429:
		return RateLimited(retryAfter, err)
	case status == 403:
		return RecipientBlocked(err)
	case status == 400 && recipientGone:
		return RecipientBlocked(err)
	case status >= 500 && status <= 599:
		return Ambiguous(err)
	case status >= 400 && status <= 499:
		return Permanent(err)
	default:
		return Ambiguous(err)
	}
}

// Classify returns the attempt class and any retry-after hint. An unclassified
// error is ambiguous because delivery cannot be disproved.
func Classify(err error) (Class, time.Duration) {
	if err == nil {
		return "", 0
	}
	var sendErr *SendError
	if errors.As(err, &sendErr) && sendErr != nil {
		class := sendErr.Class
		if !class.Valid() {
			class = ClassAmbiguous
		}
		return class, sendErr.RetryAfter
	}
	if errors.Is(err, apperr.ErrRateLimited) {
		return ClassRateLimited, 0
	}
	if errors.Is(err, apperr.ErrRecipientBlocked) {
		return ClassRecipientBlocked, 0
	}
	// A send deadline or a shut-down in-flight request may already have been
	// accepted by Telegram, so neither is a safe retry.
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return ClassAmbiguous, 0
	}
	return ClassAmbiguous, 0
}

// ClassifyTransport maps a transport error detected before any request bytes
// were written. Only failures that provably precede the write are retryable.
func ClassifyTransport(err error) *SendError {
	if err == nil {
		return nil
	}
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return Unreachable(err)
	}
	if errors.Is(err, syscall.ECONNREFUSED) ||
		errors.Is(err, syscall.EHOSTUNREACH) ||
		errors.Is(err, syscall.ENETUNREACH) ||
		errors.Is(err, syscall.EADDRNOTAVAIL) {
		return Unreachable(err)
	}
	// A timeout or a reset may have happened after the request was written.
	return Ambiguous(err)
}

// Backoff returns the bounded exponential delay for a retryable attempt,
// centred on half the exponential step and scaled by jitter in [0,1]. attempt
// starts at 1. A nil jitter uses math/rand.
func Backoff(attempt int, base, maximum time.Duration, jitter func() float64) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	if base <= 0 {
		return 0
	}
	if maximum <= 0 || maximum < base {
		maximum = base
	}
	step := base
	for i := 1; i < attempt; i++ {
		if step >= maximum {
			step = maximum
			break
		}
		step *= 2
		if step > maximum {
			step = maximum
		}
	}
	if jitter == nil {
		jitter = rand.Float64
	}
	fraction := jitter()
	if fraction < 0 {
		fraction = 0
	}
	if fraction > 1 {
		fraction = 1
	}
	half := step / 2
	// The floor of half the step keeps repeated retries from collapsing to
	// zero delay once the cap is reached.
	return half + time.Duration(float64(half)*fraction)
}
