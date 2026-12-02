package delivery_test

import (
	"context"
	"errors"
	"net"
	"syscall"
	"testing"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/delivery"
)

func TestFromStatusClassifiesTelegramResponses(t *testing.T) {
	tests := []struct {
		name        string
		status      int
		description string
		want        delivery.Class
	}{
		{"rate limited", 429, "Too Many Requests: retry after 7", delivery.ClassRateLimited},
		{"bot blocked", 403, "Forbidden: bot was blocked by the user", delivery.ClassRecipientBlocked},
		{"deactivated", 403, "Forbidden: user is deactivated", delivery.ClassRecipientBlocked},
		{"chat not found", 400, "Bad Request: chat not found", delivery.ClassRecipientBlocked},
		{"malformed request", 400, "Bad Request: can't parse entities", delivery.ClassPermanent},
		{"server error", 500, "Internal Server Error", delivery.ClassAmbiguous},
		{"bad gateway", 502, "Bad Gateway", delivery.ClassAmbiguous},
		{"unavailable", 503, "Service Unavailable", delivery.ClassAmbiguous},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			sendErr := delivery.FromStatus(test.status, test.description, 7*time.Second, errors.New("api"))
			if sendErr.Class != test.want {
				t.Fatalf("class = %s, want %s", sendErr.Class, test.want)
			}
			if test.want == delivery.ClassRateLimited && sendErr.RetryAfter != 7*time.Second {
				t.Fatalf("retry after = %s, want 7s", sendErr.RetryAfter)
			}
		})
	}
}

func TestFromStatusRetryAfterIsNeverNegative(t *testing.T) {
	sendErr := delivery.RateLimited(-time.Second, nil)
	if sendErr.RetryAfter != 0 {
		t.Fatalf("retry after = %s, want 0", sendErr.RetryAfter)
	}
}

func TestClassifyOnlyRetriesDemonstrablyUndeliveredOutcomes(t *testing.T) {
	tests := []struct {
		name  string
		err   error
		class delivery.Class
		retry bool
	}{
		{"rate limited", delivery.RateLimited(3*time.Second, errors.New("429")), delivery.ClassRateLimited, true},
		{"unreachable", delivery.Unreachable(errors.New("refused")), delivery.ClassUnreachable, true},
		{"blocked", delivery.RecipientBlocked(errors.New("403")), delivery.ClassRecipientBlocked, false},
		{"permanent", delivery.Permanent(errors.New("400")), delivery.ClassPermanent, false},
		{"ambiguous", delivery.Ambiguous(errors.New("500")), delivery.ClassAmbiguous, false},
		{"timeout", context.DeadlineExceeded, delivery.ClassAmbiguous, false},
		{"canceled", context.Canceled, delivery.ClassAmbiguous, false},
		{"unclassified", errors.New("boom"), delivery.ClassAmbiguous, false},
		{"rate limit sentinel", apperr.ErrRateLimited, delivery.ClassRateLimited, true},
		{"blocked sentinel", apperr.ErrRecipientBlocked, delivery.ClassRecipientBlocked, false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			class, _ := delivery.Classify(test.err)
			if class != test.class {
				t.Fatalf("class = %s, want %s", class, test.class)
			}
			if class.Retryable() != test.retry {
				t.Fatalf("retryable = %v, want %v", class.Retryable(), test.retry)
			}
		})
	}
}

func TestClassifyPreservesRetryAfter(t *testing.T) {
	_, retryAfter := delivery.Classify(delivery.RateLimited(9*time.Second, errors.New("429")))
	if retryAfter != 9*time.Second {
		t.Fatalf("retry after = %s, want 9s", retryAfter)
	}
}

func TestSendErrorMatchesSharedSentinels(t *testing.T) {
	rate := delivery.RateLimited(time.Second, errors.New("429"))
	if !errors.Is(rate, apperr.ErrRateLimited) {
		t.Fatal("rate limited send error does not match apperr.ErrRateLimited")
	}
	blocked := delivery.RecipientBlocked(errors.New("403"))
	if !errors.Is(blocked, apperr.ErrRecipientBlocked) {
		t.Fatal("blocked send error does not match apperr.ErrRecipientBlocked")
	}
	var target *delivery.SendError
	if !errors.As(error(rate), &target) {
		t.Fatal("send error is not discoverable through errors.As")
	}
}

func TestClassifyTransportSeparatesPreWriteFailures(t *testing.T) {
	tests := []struct {
		name  string
		err   error
		class delivery.Class
	}{
		{"connection refused", &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}, delivery.ClassUnreachable},
		{"name resolution", &net.DNSError{Err: "no such host", Name: "api.telegram.org"}, delivery.ClassUnreachable},
		{"network unreachable", syscall.ENETUNREACH, delivery.ClassUnreachable},
		{"write timeout", context.DeadlineExceeded, delivery.ClassAmbiguous},
		{"reset", syscall.ECONNRESET, delivery.ClassAmbiguous},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			sendErr := delivery.ClassifyTransport(test.err)
			if sendErr == nil {
				t.Fatal("nil classification")
			}
			if sendErr.Class != test.class {
				t.Fatalf("class = %s, want %s", sendErr.Class, test.class)
			}
		})
	}
}

func TestBackoffIsBoundedAndJittered(t *testing.T) {
	base := 2 * time.Second
	maximum := 30 * time.Second
	alwaysZero := func() float64 { return 0 }
	alwaysOne := func() float64 { return 1 }

	for attempt := 1; attempt <= 10; attempt++ {
		low := delivery.Backoff(attempt, base, maximum, alwaysZero)
		high := delivery.Backoff(attempt, base, maximum, alwaysOne)
		if low < 0 || high > maximum {
			t.Fatalf("attempt %d backoff out of bounds: %s..%s", attempt, low, high)
		}
		if low > high {
			t.Fatalf("attempt %d jitter range inverted: %s > %s", attempt, low, high)
		}
	}

	first := delivery.Backoff(1, base, maximum, alwaysOne)
	second := delivery.Backoff(2, base, maximum, alwaysOne)
	if !(second > first) {
		t.Fatalf("backoff did not grow: %s then %s", first, second)
	}
	capped := delivery.Backoff(20, base, maximum, alwaysOne)
	if capped > maximum {
		t.Fatalf("capped backoff = %s, want at most %s", capped, maximum)
	}
}
