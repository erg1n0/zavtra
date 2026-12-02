package telegram

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

type capturedRequest struct {
	method string
	path   string
	body   map[string]any
}

func newCaptureServer(t *testing.T, handler func(w http.ResponseWriter, r *http.Request, body map[string]any)) (*httptest.Server, *[]capturedRequest, *sync.Mutex) {
	t.Helper()
	var (
		mu       sync.Mutex
		captured []capturedRequest
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read request body: %v", err)
		}
		body := map[string]any{}
		if len(raw) > 0 {
			if err := json.Unmarshal(raw, &body); err != nil {
				t.Errorf("decode request body: %v", err)
			}
		}
		mu.Lock()
		captured = append(captured, capturedRequest{method: r.Method, path: r.URL.Path, body: body})
		mu.Unlock()
		handler(w, r, body)
	}))
	t.Cleanup(server.Close)
	return server, &captured, &mu
}

func TestAPIRejectsEmptyTokenWithoutEchoingIt(t *testing.T) {
	_, err := NewAPI("", "  ", nil)
	if err == nil {
		t.Fatal("expected an error for an empty bot token")
	}
}

func TestAPIGetUpdatesSendsOffsetAndLongPollTimeout(t *testing.T) {
	server, captured, mu := newCaptureServer(t, func(w http.ResponseWriter, r *http.Request, _ map[string]any) {
		if r.URL.Path != "/botsecret-token/getUpdates" {
			t.Errorf("unexpected path %q", r.URL.Path)
		}
		_, _ = w.Write([]byte(`{"ok":true,"result":[{"update_id":7,"message":{"message_id":1,"from":{"id":42,"first_name":"Оксана"},"chat":{"id":42,"type":"private"},"date":1700000000,"text":"/now"}}]}`))
	})
	api, err := NewAPI(server.URL, "secret-token", server.Client())
	if err != nil {
		t.Fatalf("new api: %v", err)
	}
	updates, err := api.GetUpdates(context.Background(), 5, 50, 20*time.Second)
	if err != nil {
		t.Fatalf("get updates: %v", err)
	}
	if len(updates) != 1 || updates[0].UpdateID != 7 {
		t.Fatalf("unexpected updates %+v", updates)
	}
	if updates[0].Message == nil || updates[0].Message.Text != "/now" {
		t.Fatalf("message not parsed: %+v", updates[0])
	}
	mu.Lock()
	defer mu.Unlock()
	got := (*captured)[0]
	if got.method != http.MethodPost {
		t.Fatalf("method = %s, want POST", got.method)
	}
	if got.body["offset"] != float64(5) {
		t.Fatalf("offset = %v, want 5", got.body["offset"])
	}
	if got.body["timeout"] != float64(20) {
		t.Fatalf("timeout = %v, want 20", got.body["timeout"])
	}
}

func TestAPISendMessageUsesHTMLAndNoPreview(t *testing.T) {
	server, captured, mu := newCaptureServer(t, func(w http.ResponseWriter, _ *http.Request, _ map[string]any) {
		_, _ = w.Write([]byte(`{"ok":true,"result":{"message_id":2}}`))
	})
	api, err := NewAPI(server.URL, "secret-token", server.Client())
	if err != nil {
		t.Fatalf("new api: %v", err)
	}
	if err := api.SendMessage(context.Background(), 42, "<b>Текст</b>"); err != nil {
		t.Fatalf("send message: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	body := (*captured)[0].body
	if body["parse_mode"] != "HTML" {
		t.Fatalf("parse_mode = %v, want HTML", body["parse_mode"])
	}
	if body["disable_web_page_preview"] != true {
		t.Fatalf("disable_web_page_preview = %v, want true", body["disable_web_page_preview"])
	}
	if body["chat_id"] != float64(42) {
		t.Fatalf("chat_id = %v, want 42", body["chat_id"])
	}
}

func TestAPISetMyCommandsPublishesMenu(t *testing.T) {
	server, captured, mu := newCaptureServer(t, func(w http.ResponseWriter, _ *http.Request, _ map[string]any) {
		_, _ = w.Write([]byte(`{"ok":true,"result":true}`))
	})
	api, err := NewAPI(server.URL, "secret-token", server.Client())
	if err != nil {
		t.Fatalf("new api: %v", err)
	}
	if err := api.SetMyCommands(context.Background(), Menu()); err != nil {
		t.Fatalf("set commands: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	commands, ok := (*captured)[0].body["commands"].([]any)
	if !ok || len(commands) != 10 {
		t.Fatalf("commands = %v, want the ten supported commands", (*captured)[0].body["commands"])
	}
}

func TestAPIErrorCarriesRateLimitWait(t *testing.T) {
	server, _, _ := newCaptureServer(t, func(w http.ResponseWriter, _ *http.Request, _ map[string]any) {
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"ok":false,"error_code":429,"description":"Too Many Requests: retry after 5","parameters":{"retry_after":5}}`))
	})
	api, err := NewAPI(server.URL, "secret-token", server.Client())
	if err != nil {
		t.Fatalf("new api: %v", err)
	}
	err = api.SendMessage(context.Background(), 42, "text")
	var apiErr *APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("error = %v, want *APIError", err)
	}
	if apiErr.Code != 429 || apiErr.HTTPStatus != 429 || apiErr.RetryAfter != 5*time.Second || !apiErr.CodeFromAPI {
		t.Fatalf("api error = %+v, want 429 with a five second wait", apiErr)
	}
}

func TestAPIErrorWithoutSuppliedCodeFallsBackToHTTPStatus(t *testing.T) {
	server, _, _ := newCaptureServer(t, func(w http.ResponseWriter, _ *http.Request, _ map[string]any) {
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte(`{"ok":false,"description":"Bad Gateway"}`))
	})
	api, err := NewAPI(server.URL, "secret-token", server.Client())
	if err != nil {
		t.Fatalf("new api: %v", err)
	}
	err = api.SendMessage(context.Background(), 42, "text")
	var apiErr *APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("error = %v, want *APIError", err)
	}
	if apiErr.Code != http.StatusBadGateway || apiErr.HTTPStatus != http.StatusBadGateway || apiErr.CodeFromAPI {
		t.Fatalf("api error = %+v, want status fallback without an API code", apiErr)
	}
	attrs := attrsMap(t, logErrorAttrs(err))
	if attrs["error_class"] != "telegram_api" || attrs["http_status"] != http.StatusBadGateway {
		t.Fatalf("attrs = %v, want telegram_api with http_status %d", attrs, http.StatusBadGateway)
	}
	if _, ok := attrs["api_code"]; ok {
		t.Fatalf("attrs = %v, want no api_code without error_code", attrs)
	}
}

func TestAPIErrorCodeProvenance(t *testing.T) {
	const sentinel = "untrusted-description-sentinel"
	cases := []struct {
		name        string
		httpStatus  int
		payload     string
		wantCode    int
		wantFromAPI bool
		wantAPIAttr bool
	}{
		{
			name:       "absent",
			httpStatus: http.StatusBadGateway,
			payload:    `{"ok":false,"description":"` + sentinel + `"}`,
			wantCode:   http.StatusBadGateway,
		},
		{
			name:       "null",
			httpStatus: http.StatusBadRequest,
			payload:    `{"ok":false,"error_code":null,"description":"` + sentinel + `"}`,
			wantCode:   http.StatusBadRequest,
		},
		{
			name:       "zero",
			httpStatus: http.StatusBadGateway,
			payload:    `{"ok":false,"error_code":0,"description":"` + sentinel + `"}`,
			wantCode:   http.StatusBadGateway,
		},
		{
			name:        "valid differing",
			httpStatus:  http.StatusBadRequest,
			payload:     `{"ok":false,"error_code":429,"description":"` + sentinel + `"}`,
			wantCode:    429,
			wantFromAPI: true,
			wantAPIAttr: true,
		},
		{
			name:        "valid equal to status",
			httpStatus:  http.StatusBadRequest,
			payload:     `{"ok":false,"error_code":400,"description":"` + sentinel + `"}`,
			wantCode:    http.StatusBadRequest,
			wantFromAPI: true,
			wantAPIAttr: true,
		},
		{
			name:        "out of range",
			httpStatus:  http.StatusBadGateway,
			payload:     `{"ok":false,"error_code":1000,"description":"` + sentinel + `"}`,
			wantCode:    1000,
			wantFromAPI: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server, _, _ := newCaptureServer(t, func(w http.ResponseWriter, _ *http.Request, _ map[string]any) {
				w.WriteHeader(tc.httpStatus)
				_, _ = w.Write([]byte(tc.payload))
			})
			api, err := NewAPI(server.URL, "secret-token", server.Client())
			if err != nil {
				t.Fatalf("new api: %v", err)
			}
			err = api.SendMessage(context.Background(), 42, "text")
			var apiErr *APIError
			if !errors.As(err, &apiErr) {
				t.Fatalf("error = %v, want *APIError", err)
			}
			if apiErr.Code != tc.wantCode ||
				apiErr.HTTPStatus != tc.httpStatus ||
				apiErr.CodeFromAPI != tc.wantFromAPI {
				t.Fatalf("api error = %+v, want code %d, http status %d, from api %v",
					apiErr, tc.wantCode, tc.httpStatus, tc.wantFromAPI)
			}
			attrs := attrsMap(t, logErrorAttrs(err))
			if attrs["error_class"] != "telegram_api" || attrs["http_status"] != tc.httpStatus {
				t.Fatalf("attrs = %v, want telegram_api with http_status %d", attrs, tc.httpStatus)
			}
			code, hasCode := attrs["api_code"]
			if tc.wantAPIAttr {
				if !hasCode || code != tc.wantCode {
					t.Fatalf("attrs = %v, want api_code %d", attrs, tc.wantCode)
				}
			} else if hasCode {
				t.Fatalf("attrs = %v, want no api_code", attrs)
			}
			if strings.Contains(fmt.Sprint(attrs), sentinel) {
				t.Fatalf("attrs = %v expose the untrusted description", attrs)
			}
		})
	}
}

func TestAPITransportErrorNeverLeaksToken(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	baseURL := server.URL
	server.Close()

	api, err := NewAPI(baseURL, "super-secret-token", &http.Client{Timeout: time.Second})
	if err != nil {
		t.Fatalf("new api: %v", err)
	}
	_, err = api.GetUpdates(context.Background(), 0, 10, time.Second)
	if err == nil {
		t.Fatal("expected a transport error against a closed server")
	}
	var transportErr *transportError
	if !errors.As(err, &transportErr) {
		t.Fatalf("error = %T, want *transportError", err)
	}
	if transportErr.Category != networkClassConnect {
		t.Fatalf("category = %q, want %q", transportErr.Category, networkClassConnect)
	}
	for _, leaked := range []string{"super-secret-token", server.URL} {
		if strings.Contains(err.Error(), leaked) {
			t.Fatalf("error leaks %q: %q", leaked, err.Error())
		}
	}
}

func TestAPIUndecodableResponseKeepsOnlyHTTPStatus(t *testing.T) {
	const bodyMarker = "proxy-body-secret-9000"
	server, _, _ := newCaptureServer(t, func(w http.ResponseWriter, _ *http.Request, _ map[string]any) {
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte("<html>" + bodyMarker + "</html>"))
	})
	api, err := NewAPI(server.URL, "super-secret-token", server.Client())
	if err != nil {
		t.Fatalf("new api: %v", err)
	}
	_, err = api.GetUpdates(context.Background(), 0, 10, time.Second)
	var respErr *responseError
	if !errors.As(err, &respErr) {
		t.Fatalf("error = %T, want *responseError", err)
	}
	if respErr.Status != http.StatusBadGateway {
		t.Fatalf("status = %d, want %d", respErr.Status, http.StatusBadGateway)
	}
	attrs := attrsMap(t, logErrorAttrs(err))
	if attrs["error_class"] != "invalid_response" || attrs["http_status"] != http.StatusBadGateway {
		t.Fatalf("attrs = %v, want invalid_response with status 502", attrs)
	}
	if _, ok := attrs["api_code"]; ok {
		t.Fatalf("attrs = %v, want no api_code for an undecodable response", attrs)
	}
	for _, rendered := range []string{err.Error(), fmt.Sprint(attrs)} {
		for _, leaked := range []string{"super-secret-token", bodyMarker, server.URL, "/bot"} {
			if strings.Contains(rendered, leaked) {
				t.Fatalf("diagnostic %q exposes %q", rendered, leaked)
			}
		}
	}
}

func TestAPIGetUpdatesHonoursContextTimeout(t *testing.T) {
	server, _, _ := newCaptureServer(t, func(w http.ResponseWriter, _ *http.Request, _ map[string]any) {
		time.Sleep(200 * time.Millisecond)
		_, _ = w.Write([]byte(`{"ok":true,"result":[]}`))
	})
	api, err := NewAPI(server.URL, "secret-token", server.Client())
	if err != nil {
		t.Fatalf("new api: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err = api.GetUpdates(ctx, 0, 10, time.Second)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error = %v, want context.DeadlineExceeded", err)
	}
}

// TestAPIGetUpdatesUsesPollBudget proves getUpdates survives a response slower
// than the shared client timeout while other calls keep that timeout. Telegram
// is advertised a 30s hold, so the poll budget has to be larger; otherwise the
// client deadline expires before the hold ends.
func TestAPIGetUpdatesUsesPollBudget(t *testing.T) {
	const handlerDelay = 600 * time.Millisecond
	server, captured, mu := newCaptureServer(t, func(w http.ResponseWriter, _ *http.Request, _ map[string]any) {
		time.Sleep(handlerDelay)
		_, _ = w.Write([]byte(`{"ok":true,"result":[]}`))
	})
	baseClient := &http.Client{Timeout: 300 * time.Millisecond}
	api, err := NewAPI(server.URL, "secret-token", baseClient)
	if err != nil {
		t.Fatalf("new api: %v", err)
	}
	// Shrink the poll budget to keep the test fast; production defaults to 45s.
	api.pollTimeout = 900 * time.Millisecond

	updates, err := api.GetUpdates(context.Background(), 0, 10, 30*time.Second)
	if err != nil {
		t.Fatalf("get updates with poll budget: %v", err)
	}
	if len(updates) != 0 {
		t.Fatalf("updates = %d, want none", len(updates))
	}

	err = api.SendMessage(context.Background(), 42, "text")
	var transportErr *transportError
	if !errors.As(err, &transportErr) || transportErr.Category != networkClassTimeout {
		t.Fatalf("send message error = %v, want transport category %q", err, networkClassTimeout)
	}

	mu.Lock()
	defer mu.Unlock()
	got := (*captured)[0]
	if got.path != "/botsecret-token/getUpdates" {
		t.Fatalf("first request path = %q, want getUpdates", got.path)
	}
	// The wire timeout is the caller's long-poll value, not the HTTP budget.
	if got.body["timeout"] != float64(30) {
		t.Fatalf("timeout = %v, want 30", got.body["timeout"])
	}
}
