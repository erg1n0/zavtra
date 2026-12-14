package logging_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"energy-mk/internal/logging"
)

func decode(t *testing.T, buf *bytes.Buffer, want int) []map[string]any {
	t.Helper()
	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != want {
		t.Fatalf("log lines = %d, want %d: %q", len(lines), want, buf.String())
	}
	out := make([]map[string]any, 0, len(lines))
	for _, line := range lines {
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatalf("log line is not JSON: %v (%q)", err, line)
		}
		out = append(out, entry)
	}
	return out
}

func TestNewEmitsJSONWithLevelAndMessage(t *testing.T) {
	var buf bytes.Buffer
	log, err := logging.New(&buf, "debug")
	if err != nil {
		t.Fatal(err)
	}
	log.Debug("round started", logging.AttrJobID, "job-1")

	entries := decode(t, &buf, 1)
	if entries[0]["level"] != "DEBUG" || entries[0]["msg"] != "round started" {
		t.Fatalf("entry = %v", entries[0])
	}
	if entries[0][logging.AttrJobID] != "job-1" {
		t.Fatalf("job_id attribute = %v", entries[0][logging.AttrJobID])
	}
}

func TestNewRejectsUnknownLevel(t *testing.T) {
	if _, err := logging.New(&bytes.Buffer{}, "chatty"); err == nil {
		t.Fatal("unknown level accepted")
	}
}

func TestRecoverLogsOnceAndMarksComponentDegraded(t *testing.T) {
	var buf bytes.Buffer
	log, err := logging.New(&buf, "info")
	if err != nil {
		t.Fatal(err)
	}
	health := logging.NewHealth()

	func() {
		defer logging.Recover(log, health, logging.ComponentPoller)
		panic("boom")
	}()

	entries := decode(t, &buf, 1)
	if entries[0]["level"] != "ERROR" {
		t.Fatalf("level = %v, want ERROR", entries[0]["level"])
	}
	if entries[0][logging.AttrComponent] != logging.ComponentPoller {
		t.Fatalf("component = %v", entries[0][logging.AttrComponent])
	}
	if !strings.Contains(entries[0][logging.AttrStack].(string), "logging_test.go") {
		t.Fatalf("stack missing from entry: %v", entries[0])
	}
	if health.Healthy() {
		t.Fatal("component stayed healthy after recovered panic")
	}
	states := health.Degraded()
	if len(states) != 1 || states[0].Component != logging.ComponentPoller {
		t.Fatalf("degraded states = %+v", states)
	}
}

func TestRecoverLeavesHealthyWhenNothingPanics(t *testing.T) {
	var buf bytes.Buffer
	log, err := logging.New(&buf, "info")
	if err != nil {
		t.Fatal(err)
	}
	health := logging.NewHealth()

	func() {
		defer logging.Recover(log, health, logging.ComponentEvaluator)
	}()

	if !health.Healthy() {
		t.Fatal("healthy run marked degraded")
	}
	if buf.Len() != 0 {
		t.Fatalf("unexpected log output: %q", buf.String())
	}
}

func TestMiddlewareCorrelatesRequestAndExposesLogger(t *testing.T) {
	var buf bytes.Buffer
	log, err := logging.New(&buf, "info")
	if err != nil {
		t.Fatal(err)
	}
	health := logging.NewHealth()
	var requestID string
	var fromContext bool
	handler := logging.Middleware(log, health, logging.ComponentHTTP, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestID = logging.RequestIDFromContext(r.Context())
		ctxLog := logging.FromContext(r.Context(), log)
		fromContext = ctxLog != log
		ctxLog.Info("handled")
		w.WriteHeader(http.StatusNoContent)
	}))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))

	if requestID == "" {
		t.Fatal("request id missing from context")
	}
	if rec.Header().Get("X-Request-ID") != requestID {
		t.Fatalf("response request id = %q, want %q", rec.Header().Get("X-Request-ID"), requestID)
	}
	if !fromContext {
		t.Fatal("context logger has no correlation attributes")
	}
	entries := decode(t, &buf, 1)
	if entries[0][logging.AttrRequestID] != requestID {
		t.Fatalf("logged request id = %v, want %s", entries[0][logging.AttrRequestID], requestID)
	}
	if entries[0][logging.AttrComponent] != logging.ComponentHTTP {
		t.Fatalf("component = %v", entries[0][logging.AttrComponent])
	}
}

func TestMiddlewareRecoversPanicWithSingleLogAndServerError(t *testing.T) {
	var buf bytes.Buffer
	log, err := logging.New(&buf, "info")
	if err != nil {
		t.Fatal(err)
	}
	health := logging.NewHealth()
	handler := logging.Middleware(log, health, logging.ComponentHTTP, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic(errors.New("handler exploded"))
	}))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/", nil))

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusInternalServerError)
	}
	entries := decode(t, &buf, 1)
	if entries[0]["level"] != "ERROR" {
		t.Fatalf("level = %v, want ERROR", entries[0]["level"])
	}
	if !strings.Contains(entries[0][logging.AttrStack].(string), "logging_test.go") {
		t.Fatalf("stack missing from entry: %v", entries[0])
	}
	if strings.Contains(rec.Body.String(), "handler exploded") {
		t.Fatalf("panic detail leaked to the client: %q", rec.Body.String())
	}
	if health.Healthy() {
		t.Fatal("HTTP component stayed healthy after recovered panic")
	}
}

func TestHealthDegradeIsStickyAndSorted(t *testing.T) {
	health := logging.NewHealth()
	health.Degrade(logging.ComponentPoller, errors.New("panic recovered"))
	health.Degrade(logging.ComponentEvaluator, errors.New("panic recovered"))

	states := health.Degraded()
	if len(states) != 2 {
		t.Fatalf("degraded count = %d, want 2", len(states))
	}
	if states[0].Component != logging.ComponentEvaluator || states[1].Component != logging.ComponentPoller {
		t.Fatalf("degraded order = %+v", states)
	}

	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			health.Degrade("delivery", errors.New("failed"))
			_ = health.Degraded()
			_ = health.Healthy()
		}()
	}
	wg.Wait()
	if got := len(health.Degraded()); got != 3 {
		t.Fatalf("degraded components after concurrent marking = %d, want 3", got)
	}
}

type fakeRuntimeError struct{ detail string }

func (e fakeRuntimeError) Error() string { return e.detail }
func (e fakeRuntimeError) RuntimeError() {}

func TestRecoverRedactsPanicValue(t *testing.T) {
	const secret = "bot123456:SECRET-TOKEN-value"
	cases := []struct {
		name      string
		recovered any
		class     string
	}{
		{"error", errors.New("upstream failure " + secret), "error"},
		{"string", "token " + secret, "string"},
		{"runtime", fakeRuntimeError{detail: "index out of range " + secret}, "runtime"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			log, err := logging.New(&buf, "info")
			if err != nil {
				t.Fatal(err)
			}
			health := logging.NewHealth()

			func() {
				defer logging.Recover(log, health, logging.ComponentPoller)
				panic(tc.recovered)
			}()

			output := buf.String()
			for _, leaked := range []string{secret, "upstream failure", "token ", "index out of range", "goroutine"} {
				if strings.Contains(output, leaked) {
					t.Fatalf("panic detail %q leaked: %s", leaked, output)
				}
			}
			entries := decode(t, &buf, 1)
			entry := entries[0]
			if entry["level"] != "ERROR" || entry["msg"] != logging.MsgPanicRecovered {
				t.Fatalf("entry = %v", entry)
			}
			if entry[logging.AttrComponent] != logging.ComponentPoller {
				t.Fatalf("component = %v", entry[logging.AttrComponent])
			}
			if entry["panic_class"] != tc.class {
				t.Fatalf("panic_class = %v, want %s", entry["panic_class"], tc.class)
			}
			if _, ok := entry[logging.AttrPanic]; ok {
				t.Fatalf("raw panic value logged: %v", entry)
			}
			stack, ok := entry["stack"].(string)
			if !ok || !strings.Contains(stack, "logging_test.go") {
				t.Fatalf("stack is not frame-only caller evidence: %v", entry["stack"])
			}
			states := health.Degraded()
			if len(states) != 1 || states[0].Reason != "panic:"+tc.class {
				t.Fatalf("degraded reason = %+v, want panic:%s", states, tc.class)
			}
		})
	}
}

// countingResponseWriter records each response write so a recovered panic can
// be proven not to attempt a second status or body after the first response.
type countingResponseWriter struct {
	header           http.Header
	writeHeaderCalls int
	writeCalls       int
	status           int
	body             bytes.Buffer
}

func (w *countingResponseWriter) Header() http.Header { return w.header }

func (w *countingResponseWriter) WriteHeader(status int) {
	w.writeHeaderCalls++
	if w.status == 0 {
		w.status = status
	}
}

func (w *countingResponseWriter) Write(body []byte) (int, error) {
	w.writeCalls++
	return w.body.Write(body)
}

func TestMiddlewarePanicAfterResponseDoesNotWriteSecondResponse(t *testing.T) {
	const secret = "chat-body:SECRET-AFTER-WRITE"
	var buf bytes.Buffer
	log, err := logging.New(&buf, "info")
	if err != nil {
		t.Fatal(err)
	}
	health := logging.NewHealth()
	handler := logging.Middleware(log, health, logging.ComponentHTTP, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte("already accepted"))
		panic(errors.New("handler exploded after write: " + secret))
	}))

	resp := &countingResponseWriter{header: make(http.Header)}
	handler.ServeHTTP(resp, httptest.NewRequest(http.MethodPost, "/admin/", nil))

	if resp.writeHeaderCalls != 1 || resp.status != http.StatusAccepted {
		t.Fatalf("status writes = %d status = %d, want exactly one %d", resp.writeHeaderCalls, resp.status, http.StatusAccepted)
	}
	if resp.writeCalls != 1 || resp.body.String() != "already accepted" {
		t.Fatalf("body writes = %d body = %q, want the original response only", resp.writeCalls, resp.body.String())
	}
	entries := decode(t, &buf, 1)
	if entries[0]["level"] != "ERROR" || entries[0]["msg"] != logging.MsgPanicRecovered {
		t.Fatalf("entry = %v", entries[0])
	}
	if strings.Contains(buf.String(), secret) || strings.Contains(buf.String(), "handler exploded") {
		t.Fatalf("panic detail leaked: %s", buf.String())
	}
	if health.Healthy() {
		t.Fatal("HTTP component stayed healthy after recovered panic")
	}

	// A later successful request neither clears the sticky degradation nor
	// adds an operational record.
	healthy := logging.Middleware(log, health, logging.ComponentHTTP, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	healthy.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/healthz", nil))
	decode(t, &buf, 1)
	if health.Healthy() {
		t.Fatal("a healthy request cleared the sticky degradation")
	}
	states := health.Degraded()
	if len(states) != 1 || states[0].Component != logging.ComponentHTTP || states[0].Reason != "panic:error" {
		t.Fatalf("degraded states = %+v, want sticky http panic:error", states)
	}
}

func TestMiddlewareRedactsPanicValue(t *testing.T) {
	const secret = "chat-body:SECRET-CONTENT"
	var buf bytes.Buffer
	log, err := logging.New(&buf, "info")
	if err != nil {
		t.Fatal(err)
	}
	health := logging.NewHealth()
	handler := logging.Middleware(log, health, logging.ComponentHTTP, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic(errors.New("handler exploded: " + secret))
	}))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/", nil))

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusInternalServerError)
	}
	if strings.Contains(rec.Body.String(), secret) {
		t.Fatalf("panic detail leaked to the client: %q", rec.Body.String())
	}
	output := buf.String()
	for _, leaked := range []string{secret, "handler exploded", "goroutine"} {
		if strings.Contains(output, leaked) {
			t.Fatalf("panic detail %q leaked: %s", leaked, output)
		}
	}
	entries := decode(t, &buf, 1)
	entry := entries[0]
	if entry["level"] != "ERROR" || entry["msg"] != logging.MsgPanicRecovered {
		t.Fatalf("entry = %v", entry)
	}
	if entry["panic_class"] != "error" {
		t.Fatalf("panic_class = %v", entry["panic_class"])
	}
	stack, ok := entry["stack"].(string)
	if !ok || !strings.Contains(stack, "logging_test.go") {
		t.Fatalf("stack is not frame-only caller evidence: %v", entry["stack"])
	}
	states := health.Degraded()
	if len(states) != 1 || states[0].Reason != "panic:error" {
		t.Fatalf("degraded reason = %+v", states)
	}

	// A later healthy request adds no operational record and no raw dump.
	healthy := logging.Middleware(log, health, logging.ComponentHTTP, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	healthy.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/healthz", nil))
	decode(t, &buf, 1)
}
