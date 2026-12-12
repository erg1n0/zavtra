package telegram

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"strings"
	"syscall"
	"testing"
)

func TestNewMenuSetupErrorOmitsUpstreamDescription(t *testing.T) {
	raw := &APIError{
		Method:      "setMyCommands",
		Code:        400,
		Description: "Bad Request: chat not found for secret-token-123",
	}
	safe := NewMenuSetupError(raw)

	for _, text := range []string{
		safe.Error(),
		fmt.Sprintf("%v", safe),
		fmt.Sprintf("%+v", safe),
		fmt.Errorf("app: register telegram menu: %w", safe).Error(),
	} {
		for _, leaked := range []string{"Bad Request", "chat not found", "secret-token-123"} {
			if strings.Contains(text, leaked) {
				t.Fatalf("sanitized error %q exposes upstream text %q", text, leaked)
			}
		}
	}
	if got := safe.Error(); got != "telegram: command menu registration failed" {
		t.Fatalf("sanitized error = %q, want the fixed message", got)
	}
	if errors.Unwrap(safe) != nil {
		t.Fatal("sanitized error unwraps to the raw failure")
	}
	var apiErr *APIError
	if errors.As(safe, &apiErr) {
		t.Fatal("sanitized error still resolves to the raw API error")
	}
}

func TestNewMenuSetupErrorBoundsAPICode(t *testing.T) {
	cases := []struct {
		code int
		want int
	}{
		{code: 0, want: 0},
		{code: 99, want: 0},
		{code: 100, want: 100},
		{code: 400, want: 400},
		{code: 599, want: 599},
		{code: 600, want: 0},
		{code: 1000, want: 0},
	}
	for _, tc := range cases {
		safe := NewMenuSetupError(&APIError{Method: "setMyCommands", Code: tc.code})
		attrs := safe.Attrs()
		if len(attrs)%2 != 0 {
			t.Fatalf("code %d: attrs = %v, want key/value pairs", tc.code, attrs)
		}
		got := 0
		for i := 0; i < len(attrs); i += 2 {
			key, ok := attrs[i].(string)
			if !ok {
				t.Fatalf("code %d: attr key = %v, want string", tc.code, attrs[i])
			}
			switch key {
			case "error_class":
			case "api_code":
				code, ok := attrs[i+1].(int)
				if !ok {
					t.Fatalf("code %d: api_code value = %v, want int", tc.code, attrs[i+1])
				}
				got = code
			default:
				t.Fatalf("code %d: unexpected attr %q", tc.code, key)
			}
		}
		if got != tc.want {
			t.Fatalf("code %d: logged api_code = %d, want %d", tc.code, got, tc.want)
		}
		if safe.ErrorClass != "telegram_api" {
			t.Fatalf("code %d: error_class = %q, want telegram_api", tc.code, safe.ErrorClass)
		}
	}
}

func TestNewMenuSetupErrorClassifiesWithoutLeakingText(t *testing.T) {
	cases := []struct {
		name  string
		err   error
		class string
	}{
		{name: "canceled", err: context.Canceled, class: "canceled"},
		{name: "deadline", err: fmt.Errorf("wrapped: %w", context.DeadlineExceeded), class: "deadline_exceeded"},
		{name: "internal", err: errors.New("dial tcp 10.0.0.1:443: connection refused"), class: "internal"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			safe := NewMenuSetupError(tc.err)
			if safe.ErrorClass != tc.class {
				t.Fatalf("error_class = %q, want %q", safe.ErrorClass, tc.class)
			}
			if strings.Contains(safe.Error(), "10.0.0.1") {
				t.Fatalf("sanitized error %q exposes transport text", safe.Error())
			}
			if strings.Contains(fmt.Sprint(safe.Attrs()), "10.0.0.1") {
				t.Fatalf("attrs %v expose transport text", safe.Attrs())
			}
		})
	}
}

func TestUpdateStageCarriesUpdateID(t *testing.T) {
	raw := errors.New("inbox write failed")
	err := withUpdateStage(ackStage, 42, raw)
	if got := errorStage(err); got != ackStage {
		t.Fatalf("stage = %q, want %q", got, ackStage)
	}
	if updateID, ok := errorUpdateID(err); !ok || updateID != 42 {
		t.Fatalf("update id = %d, %v, want 42, true", updateID, ok)
	}

	wrapped := fmt.Errorf("poller: %w", err)
	if updateID, ok := errorUpdateID(wrapped); !ok || updateID != 42 {
		t.Fatalf("wrapped update id = %d, %v, want 42, true", updateID, ok)
	}

	plain := withStage("offset", raw)
	if updateID, ok := errorUpdateID(plain); ok {
		t.Fatalf("update id = %d, want no update id on a stage-only error", updateID)
	}
}

func TestNetworkErrorClassIsAllowlisted(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want string
	}{
		{
			name: "dns",
			err: &url.Error{
				Op:  "Post",
				URL: "https://api.telegram.org/botsecret/getUpdates",
				Err: &net.OpError{Op: "dial", Err: &net.DNSError{Err: "no such host", Name: "api.telegram.org"}},
			},
			want: networkClassDNS,
		},
		{
			name: "connect",
			err:  &net.OpError{Op: "dial", Err: syscall.ECONNREFUSED},
			want: networkClassConnect,
		},
		{
			name: "tls",
			err:  &url.Error{Op: "Post", URL: "https://api.telegram.org", Err: x509.UnknownAuthorityError{}},
			want: networkClassTLS,
		},
		{
			name: "timeout",
			err:  &net.OpError{Op: "read", Err: os.ErrDeadlineExceeded},
			want: networkClassTimeout,
		},
		{
			name: "read_write",
			err:  &net.OpError{Op: "read", Err: syscall.ECONNRESET},
			want: networkClassReadWrite,
		},
		{
			name: "other",
			err:  errors.New("unclassified"),
			want: networkClassOther,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := networkErrorClass(tc.err); got != tc.want {
				t.Fatalf("network error class = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestLogErrorAttrsReportsBoundedMetadata(t *testing.T) {
	const token = "super-secret-token"
	rawTransport := &url.Error{
		Op:  "Post",
		URL: "https://api.telegram.org/bot" + token + "/getUpdates",
		Err: &net.OpError{Op: "dial", Err: &net.DNSError{Err: "no such host", Name: "api.telegram.org"}},
	}
	transport := &transportError{Method: "getUpdates", Category: networkErrorClass(rawTransport)}
	wrapped := fmt.Errorf("poller: %w", transport)
	if got := errorClass(wrapped); got != networkClassDNS {
		t.Fatalf("error_class = %q, want %q", got, networkClassDNS)
	}
	attrs := attrsMap(t, logErrorAttrs(wrapped))
	if len(attrs) != 1 || attrs["error_class"] != networkClassDNS {
		t.Fatalf("attrs = %v, want only the dns error_class", attrs)
	}

	apiErr := &APIError{Method: "getUpdates", Code: 409, HTTPStatus: 409, CodeFromAPI: true}
	attrs = attrsMap(t, logErrorAttrs(fmt.Errorf("poll: %w", apiErr)))
	if attrs["error_class"] != "telegram_api" || attrs["api_code"] != 409 || attrs["http_status"] != 409 {
		t.Fatalf("attrs = %v, want telegram_api with code and status 409", attrs)
	}

	fallback := &APIError{Method: "getUpdates", Code: 502, HTTPStatus: 502}
	attrs = attrsMap(t, logErrorAttrs(fmt.Errorf("poll: %w", fallback)))
	if attrs["error_class"] != "telegram_api" || attrs["http_status"] != 502 {
		t.Fatalf("attrs = %v, want telegram_api with http_status 502", attrs)
	}
	if _, ok := attrs["api_code"]; ok {
		t.Fatalf("attrs = %v, want no api_code for a status fallback", attrs)
	}

	response := &responseError{Method: "getUpdates", Status: 502}
	attrs = attrsMap(t, logErrorAttrs(response))
	if attrs["error_class"] != "invalid_response" || attrs["http_status"] != 502 {
		t.Fatalf("attrs = %v, want invalid_response with status 502", attrs)
	}
	if _, ok := attrs["api_code"]; ok {
		t.Fatalf("attrs = %v, want no api_code for an undecodable response", attrs)
	}

	for _, rendered := range []string{fmt.Sprint(logErrorAttrs(wrapped)), transport.Error(), response.Error()} {
		for _, leaked := range []string{token, "api.telegram.org", "no such host"} {
			if strings.Contains(rendered, leaked) {
				t.Fatalf("diagnostic %q exposes %q", rendered, leaked)
			}
		}
	}
}

func attrsMap(t *testing.T, attrs []any) map[string]any {
	t.Helper()
	if len(attrs)%2 != 0 {
		t.Fatalf("attrs = %v, want key/value pairs", attrs)
	}
	mapped := make(map[string]any, len(attrs)/2)
	for i := 0; i < len(attrs); i += 2 {
		key, ok := attrs[i].(string)
		if !ok {
			t.Fatalf("attr key = %v, want string", attrs[i])
		}
		mapped[key] = attrs[i+1]
	}
	return mapped
}

func TestErrorClassAccessor(t *testing.T) {
	const token = "super-secret-token"
	cases := []struct {
		name string
		err  error
		want string
	}{
		{name: "nil", err: nil, want: "none"},
		{name: "canceled", err: fmt.Errorf("stop: %w", context.Canceled), want: "canceled"},
		{name: "transport", err: fmt.Errorf("poll: %w", &transportError{Method: "getUpdates", Category: networkClassDNS}), want: networkClassDNS},
		{name: "response", err: &responseError{Method: "getUpdates", Status: 502}, want: "invalid_response"},
		{name: "api", err: &APIError{Method: "sendMessage", Code: 429, HTTPStatus: 429, Description: token}, want: "telegram_api"},
		{name: "menu setup", err: &MenuSetupError{ErrorClass: "telegram_api", APICode: 400}, want: "telegram_api"},
		{name: "internal", err: errors.New("dial tcp: " + token), want: "internal"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := ErrorClass(tc.err)
			if got != tc.want {
				t.Fatalf("ErrorClass = %q, want %q", got, tc.want)
			}
			if strings.Contains(got, token) {
				t.Fatalf("ErrorClass exposes raw text %q", got)
			}
		})
	}
}

func TestErrorStageAccessor(t *testing.T) {
	raw := errors.New("inbox write failed")
	cases := []struct {
		name string
		err  error
		want string
	}{
		{name: "nil", err: nil, want: ""},
		{name: "plain", err: raw, want: ""},
		{name: "poll", err: withStage("poll", raw), want: "poll"},
		{name: "update", err: withUpdateStage(ackStage, 7, raw), want: ackStage},
		{name: "wrapped", err: fmt.Errorf("poller: %w", withStage("commit", raw)), want: "commit"},
		{name: "unbounded", err: withStage("fetch\nsecret-token", raw), want: ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := ErrorStage(tc.err); got != tc.want {
				t.Fatalf("ErrorStage = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestErrorMethodAccessor(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want string
	}{
		{name: "nil", err: nil, want: ""},
		{name: "plain", err: errors.New("boom"), want: ""},
		{name: "api", err: fmt.Errorf("send: %w", &APIError{Method: "sendMessage"}), want: "sendMessage"},
		{name: "transport", err: &transportError{Method: "getUpdates", Category: networkClassTimeout}, want: "getUpdates"},
		{name: "response", err: &responseError{Method: "editMessageText", Status: 500}, want: "editMessageText"},
		{name: "menu setup", err: NewMenuSetupError(&APIError{Method: "setMyCommands", Code: 400}), want: "setMyCommands"},
		{name: "unknown method", err: &APIError{Method: "sendMessage/../../secret"}, want: ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := ErrorMethod(tc.err); got != tc.want {
				t.Fatalf("ErrorMethod = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestErrorStatusAccessor(t *testing.T) {
	cases := []struct {
		name   string
		err    error
		want   int
		wantOK bool
	}{
		{name: "nil", err: nil},
		{name: "plain", err: errors.New("boom")},
		{name: "api status", err: &APIError{Method: "sendMessage", HTTPStatus: 429}, want: 429, wantOK: true},
		{name: "api fallback only", err: &APIError{Method: "sendMessage", Code: 400}},
		{name: "response status", err: &responseError{Method: "getUpdates", Status: 502}, want: 502, wantOK: true},
		{name: "implausible status", err: &responseError{Method: "getUpdates", Status: 1000}},
		{name: "menu setup has no http status", err: &MenuSetupError{ErrorClass: "telegram_api", APICode: 400}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := ErrorStatus(tc.err)
			if got != tc.want || ok != tc.wantOK {
				t.Fatalf("ErrorStatus = (%d, %v), want (%d, %v)", got, ok, tc.want, tc.wantOK)
			}
		})
	}
}
