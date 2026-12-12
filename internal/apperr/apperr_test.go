package apperr_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"energy-mk/internal/apperr"
)

func TestSentinelsMatchWrappedErrors(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{"not found", apperr.ErrNotFound},
		{"conflict", apperr.ErrConflict},
		{"not published", apperr.ErrNotPublished},
		{"unknown schedule", apperr.ErrUnknownSchedule},
		{"source unavailable", apperr.ErrSourceUnavailable},
		{"payload incompatible", apperr.ErrPayloadIncompatible},
		{"unmapped queue", apperr.ErrUnmappedQueue},
		{"region unsupported", apperr.ErrRegionUnsupported},
		{"lookup unsupported", apperr.ErrLookupUnsupported},
		{"unauthorized", apperr.ErrUnauthorized},
		{"rate limited", apperr.ErrRateLimited},
		{"recipient blocked", apperr.ErrRecipientBlocked},
		{"expired intent", apperr.ErrExpiredIntent},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			wrapped := fmt.Errorf("doing work: %w", tt.err)
			if !errors.Is(wrapped, tt.err) {
				t.Fatalf("errors.Is(%v, %v) = false, want true", wrapped, tt.err)
			}
		})
	}
}

func TestSentinelMessagesAreLowercaseWithoutPunctuation(t *testing.T) {
	tests := map[error]string{
		apperr.ErrNotFound:            "not found",
		apperr.ErrConflict:            "conflict",
		apperr.ErrNotPublished:        "not published",
		apperr.ErrUnknownSchedule:     "schedule unknown",
		apperr.ErrSourceUnavailable:   "source unavailable",
		apperr.ErrPayloadIncompatible: "payload incompatible",
		apperr.ErrUnmappedQueue:       "queue unmapped",
		apperr.ErrRegionUnsupported:   "region unsupported",
		apperr.ErrLookupUnsupported:   "lookup unsupported",
		apperr.ErrUnauthorized:        "unauthorized",
		apperr.ErrRateLimited:         "rate limited",
		apperr.ErrRecipientBlocked:    "recipient blocked",
		apperr.ErrExpiredIntent:       "intent expired",
	}

	for err, want := range tests {
		if got := err.Error(); got != want {
			t.Errorf("error message = %q, want %q", got, want)
		}
	}
}

func TestSourceErrorCarriesContextAndMatchesSentinel(t *testing.T) {
	err := fmt.Errorf("round failed: %w", &apperr.SourceError{
		Source: "ranok",
		Region: "mykolaiv",
		Op:     "poll",
		Err:    apperr.ErrSourceUnavailable,
	})

	var sourceErr *apperr.SourceError
	if !errors.As(err, &sourceErr) {
		t.Fatalf("errors.As(%v, *SourceError) = false, want true", err)
	}
	if sourceErr.Source != "ranok" || sourceErr.Region != "mykolaiv" || sourceErr.Op != "poll" {
		t.Errorf("SourceError = %+v, want source/region/op populated", sourceErr)
	}
	if !errors.Is(err, apperr.ErrSourceUnavailable) {
		t.Errorf("errors.Is(%v, ErrSourceUnavailable) = false, want true", err)
	}
	if got, want := sourceErr.Error(), "source ranok region mykolaiv op poll: source unavailable"; got != want {
		t.Errorf("SourceError.Error() = %q, want %q", got, want)
	}
}

func TestSourceErrorOmitsEmptyRegion(t *testing.T) {
	err := &apperr.SourceError{Source: "ranok", Op: "poll", Err: apperr.ErrSourceUnavailable}
	if got, want := err.Error(), "source ranok op poll: source unavailable"; got != want {
		t.Errorf("SourceError.Error() = %q, want %q", got, want)
	}
}

func TestDeliveryErrorCarriesAttemptAndClass(t *testing.T) {
	err := &apperr.DeliveryError{
		IntentKey: "intent-1",
		Attempt:   2,
		Class:     "rate_limited",
		Err:       apperr.ErrRateLimited,
	}

	var deliveryErr *apperr.DeliveryError
	if !errors.As(err, &deliveryErr) {
		t.Fatalf("errors.As(%v, *DeliveryError) = false, want true", err)
	}
	if deliveryErr.IntentKey != "intent-1" || deliveryErr.Attempt != 2 || deliveryErr.Class != "rate_limited" {
		t.Errorf("DeliveryError = %+v, want intent/attempt/class populated", deliveryErr)
	}
	if !errors.Is(err, apperr.ErrRateLimited) {
		t.Errorf("errors.Is(%v, ErrRateLimited) = false, want true", err)
	}
	if got, want := err.Error(), "delivery intent intent-1 attempt 2 class rate_limited: rate limited"; got != want {
		t.Errorf("DeliveryError.Error() = %q, want %q", got, want)
	}
}

func TestValidationErrorNamesField(t *testing.T) {
	cause := errors.New("must be a positive duration")
	err := &apperr.ValidationError{Field: "poll_interval", Err: cause}

	var validationErr *apperr.ValidationError
	if !errors.As(err, &validationErr) {
		t.Fatalf("errors.As(%v, *ValidationError) = false, want true", err)
	}
	if validationErr.Field != "poll_interval" {
		t.Errorf("ValidationError.Field = %q, want %q", validationErr.Field, "poll_interval")
	}
	if !errors.Is(err, cause) {
		t.Errorf("errors.Is(%v, cause) = false, want true", err)
	}
	if got, want := err.Error(), "invalid poll_interval: must be a positive duration"; got != want {
		t.Errorf("ValidationError.Error() = %q, want %q", got, want)
	}
}

func TestWrappingHelpers(t *testing.T) {
	if got := apperr.WrapSource("ranok", "", "poll", nil); got != nil {
		t.Fatalf("WrapSource(nil) = %v, want nil", got)
	}

	sourceErr := apperr.WrapSource("ranok", "mykolaiv", "poll", apperr.ErrSourceUnavailable)
	if !errors.Is(sourceErr, apperr.ErrSourceUnavailable) {
		t.Errorf("errors.Is(WrapSource(...), ErrSourceUnavailable) = false, want true")
	}
	var typedSource *apperr.SourceError
	if !errors.As(sourceErr, &typedSource) {
		t.Errorf("errors.As(WrapSource(...), *SourceError) = false, want true")
	}

	if got := apperr.WrapDelivery("intent-1", 1, "transport", nil); got != nil {
		t.Fatalf("WrapDelivery(nil) = %v, want nil", got)
	}
	var typedDelivery *apperr.DeliveryError
	if !errors.As(apperr.WrapDelivery("intent-1", 1, "transport", apperr.ErrRateLimited), &typedDelivery) {
		t.Errorf("errors.As(WrapDelivery(...), *DeliveryError) = false, want true")
	}

	if got := apperr.WrapValidation("field", nil); got != nil {
		t.Fatalf("WrapValidation(nil) = %v, want nil", got)
	}
	var typedValidation *apperr.ValidationError
	if !errors.As(apperr.WrapValidation("field", errors.New("bad")), &typedValidation) {
		t.Errorf("errors.As(WrapValidation(...), *ValidationError) = false, want true")
	}
}

func TestClass(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want string
	}{
		{"nil", nil, "none"},
		{"not found", apperr.ErrNotFound, "not_found"},
		{"joined sentinels", errors.Join(apperr.ErrNotFound, apperr.ErrConflict), "not_found"},
		{"canceled", fmt.Errorf("stopping: %w", context.Canceled), "canceled"},
		{"deadline", fmt.Errorf("fetch: %w", context.DeadlineExceeded), "deadline_exceeded"},
		{"validation", &apperr.ValidationError{Field: "x", Err: errors.New("bad")}, "validation"},
		{"delivery class", &apperr.DeliveryError{IntentKey: "k", Class: "transport", Err: apperr.ErrSourceUnavailable}, "transport"},
		{"source sentinel", &apperr.SourceError{Source: "ranok", Err: apperr.ErrSourceUnavailable}, "source_unavailable"},
		{"expired intent", apperr.ErrExpiredIntent, "expired_intent"},
		{"unknown", errors.New("boom"), "internal"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := apperr.Class(tt.err); got != tt.want {
				t.Errorf("Class(%v) = %q, want %q", tt.err, got, tt.want)
			}
		})
	}
}

func TestClassAttr(t *testing.T) {
	attr := apperr.ClassAttr(apperr.ErrNotFound)
	if attr.Key != "error_class" {
		t.Errorf("ClassAttr key = %q, want %q", attr.Key, "error_class")
	}
	if got := attr.Value.Resolve().String(); got != "not_found" {
		t.Errorf("ClassAttr value = %q, want %q", got, "not_found")
	}
	if attr.Value.Kind() != slog.KindString {
		t.Errorf("ClassAttr kind = %v, want string", attr.Value.Kind())
	}
}

func TestOperation(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want string
	}{
		{"nil", nil, ""},
		{"plain", errors.New("boom"), ""},
		{"sentinel", apperr.ErrSourceUnavailable, ""},
		{"source", &apperr.SourceError{Source: "ranok", Op: "fetch", Err: apperr.ErrSourceUnavailable}, "fetch"},
		{"wrapped source", fmt.Errorf("round: %w", &apperr.SourceError{Source: "ranok", Op: "poll", Err: apperr.ErrSourceUnavailable}), "poll"},
		{"empty op", &apperr.SourceError{Source: "ranok", Err: apperr.ErrSourceUnavailable}, ""},
		{"raw text op", &apperr.SourceError{Source: "ranok", Op: "fetch failed: secret-token", Err: apperr.ErrSourceUnavailable}, ""},
		{"newline op", &apperr.SourceError{Source: "ranok", Op: "fetch\ninjected", Err: apperr.ErrSourceUnavailable}, ""},
		{"unbounded op", &apperr.SourceError{Source: "ranok", Op: strings.Repeat("a", 33), Err: apperr.ErrSourceUnavailable}, ""},
		{"delivery only", &apperr.DeliveryError{IntentKey: "intent-1", Attempt: 1, Class: "transport", Err: apperr.ErrRateLimited}, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := apperr.Operation(tt.err)
			if got != tt.want {
				t.Fatalf("Operation(%v) = %q, want %q", tt.err, got, tt.want)
			}
			if strings.Contains(got, "secret") || strings.Contains(got, "\n") {
				t.Fatalf("Operation returned raw text %q", got)
			}
		})
	}
}
