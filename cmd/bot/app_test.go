package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/config"
	"energy-mk/internal/logging"
	"energy-mk/internal/scheduler"
	"energy-mk/internal/store"
)

type hookJob struct {
	mu   sync.Mutex
	runs []scheduler.Cycle
	ch   chan struct{}
}

func newHookJob() *hookJob { return &hookJob{ch: make(chan struct{}, 8)} }

func (j *hookJob) Run(_ context.Context, cycle scheduler.Cycle) error {
	j.mu.Lock()
	j.runs = append(j.runs, cycle)
	j.mu.Unlock()
	select {
	case j.ch <- struct{}{}:
	default:
	}
	return nil
}

func (j *hookJob) count() int {
	j.mu.Lock()
	defer j.mu.Unlock()
	return len(j.runs)
}

func waitFor(t *testing.T, what string, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !check() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// fakeRuntime stands in for the composed application so the wiring can be
// observed without live Telegram or source traffic.
type fakeRuntime struct {
	mu          sync.Mutex
	db          *sql.DB
	admin       http.Handler
	polls       int
	evals       int
	started     []string
	finished    []string
	contexts    map[string]context.Context
	telegramErr error
}

type targetRuntime struct {
	*fakeRuntime
	next time.Time
}

func (r *targetRuntime) NextScheduledEnd() time.Time { return r.next }

func TestEvaluationJobExposesObservedEnd(t *testing.T) {
	target := time.Date(2026, 11, 23, 19, 0, 0, 0, time.UTC)
	runtime := &targetRuntime{fakeRuntime: newFakeRuntime(t, nil), next: target}
	job := evaluationJob{runtime: runtime}
	if got := job.NextWake(); !got.Equal(target) {
		t.Fatalf("wake=%s, want %s", got, target)
	}
}

func newFakeRuntime(t *testing.T, admin http.Handler) *fakeRuntime {
	t.Helper()
	db, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "runtime.db"))
	if err != nil {
		t.Fatalf("open runtime database: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return &fakeRuntime{db: db, admin: admin, contexts: make(map[string]context.Context)}
}

func (f *fakeRuntime) DB() *sql.DB { return f.db }

func (f *fakeRuntime) Admin() http.Handler { return f.admin }

func (f *fakeRuntime) PollRound(ctx context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.contexts["poll"] = ctx
	f.polls++
	return nil
}

func (f *fakeRuntime) Evaluate(ctx context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.contexts["evaluate"] = ctx
	f.evals++
	return nil
}

func (f *fakeRuntime) RunTelegram(ctx context.Context) error {
	f.mu.Lock()
	f.started = append(f.started, "telegram")
	f.contexts["telegram"] = ctx
	err := f.telegramErr
	f.mu.Unlock()
	if err != nil {
		return err
	}
	<-ctx.Done()
	f.recordFinished("telegram")
	return nil
}

func (f *fakeRuntime) RunDelivery(ctx context.Context) error {
	f.recordStarted("delivery", ctx)
	<-ctx.Done()
	f.recordFinished("delivery")
	return nil
}

func (f *fakeRuntime) RunScheduledJobs(ctx context.Context) error {
	f.recordStarted("scheduled_jobs", ctx)
	<-ctx.Done()
	f.recordFinished("scheduled_jobs")
	return nil
}

func (f *fakeRuntime) recordStarted(name string, ctx context.Context) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.started = append(f.started, name)
	f.contexts[name] = ctx
}

func (f *fakeRuntime) contextFor(name string) context.Context {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.contexts[name]
}

func (f *fakeRuntime) recordFinished(name string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.finished = append(f.finished, name)
}

func (f *fakeRuntime) counts() (polls, evals int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.polls, f.evals
}

func (f *fakeRuntime) lifecycle() (started, finished []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.started...), append([]string(nil), f.finished...)
}

func envLookup(env map[string]string) config.LookupFunc {
	return func(key string) (string, bool) {
		value, ok := env[key]
		return value, ok
	}
}

func baseEnv(t *testing.T) map[string]string {
	return map[string]string{
		config.EnvDBPath:            filepath.Join(t.TempDir(), "bot.db"),
		config.EnvTelegramBotToken:  "test-token",
		config.EnvSessionKey:        "test-session-key",
		config.EnvTOTPEncryptionKey: "test-totp-key",
		config.EnvAdminTransport:    "loopback",
		config.EnvScheduleSource:    config.ScheduleSourceOfficialMiyinvertor,
		config.EnvHTTPAddr:          "127.0.0.1:8080",
	}
}

func TestRunServesHealthAndReadinessAndWiresHooks(t *testing.T) {
	env := baseEnv(t)
	env[config.EnvPollInterval] = "5m"
	env[config.EnvEvalInterval] = "1m"
	poller, evaluator := newHookJob(), newHookJob()
	admin := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "admin console")
	})

	listenerCh := make(chan net.Listener, 1)
	deps := Dependencies{
		Pipeline:  newFakeRuntime(t, admin),
		Poller:    poller,
		Evaluator: evaluator,
		Admin:     admin,
		Listen: func(network, _ string) (net.Listener, error) {
			ln, err := net.Listen(network, "127.0.0.1:0")
			if err != nil {
				return nil, err
			}
			listenerCh <- ln
			return ln, nil
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	var output strings.Builder
	go func() { done <- Run(ctx, envLookup(env), &output, deps) }()

	var addr string
	select {
	case ln := <-listenerCh:
		addr = "http://" + ln.Addr().String()
	case err := <-done:
		t.Fatalf("Run exited early: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("listener was not created")
	}

	waitFor(t, "poller round", func() bool { return poller.count() > 0 })
	waitFor(t, "evaluator round", func() bool { return evaluator.count() > 0 })

	var ready *http.Response
	waitFor(t, "ready endpoint", func() bool {
		resp, err := http.Get(addr + "/readyz")
		if err != nil {
			return false
		}
		ready = resp
		return resp.StatusCode == http.StatusOK
	})
	defer ready.Body.Close()
	var payload map[string]any
	if err := json.NewDecoder(ready.Body).Decode(&payload); err != nil {
		t.Fatalf("readiness body is not JSON: %v", err)
	}
	if payload["status"] != "ready" {
		t.Fatalf("readiness status = %v", payload["status"])
	}

	live, err := http.Get(addr + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	defer live.Body.Close()
	if live.StatusCode != http.StatusOK {
		t.Fatalf("/healthz status = %d", live.StatusCode)
	}

	console, err := http.Get(addr + "/")
	if err != nil {
		t.Fatal(err)
	}
	defer console.Body.Close()
	body, _ := io.ReadAll(console.Body)
	if string(body) != "admin console" {
		t.Fatalf("admin console body = %q", body)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run returned error on shutdown: %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("Run did not stop after cancellation")
	}
	if !strings.Contains(output.String(), `"msg":"service stopped"`) {
		t.Fatalf("shutdown was not logged: %s", output.String())
	}
}

func TestRunDrivesSchedulerAndConsoleFromRuntime(t *testing.T) {
	env := baseEnv(t)
	console := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "runtime console")
	})
	runtime := newFakeRuntime(t, console)

	listenerCh := make(chan net.Listener, 1)
	deps := Dependencies{
		Pipeline: runtime,
		Listen: func(network, _ string) (net.Listener, error) {
			ln, err := net.Listen(network, "127.0.0.1:0")
			if err != nil {
				return nil, err
			}
			listenerCh <- ln
			return ln, nil
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- Run(ctx, envLookup(env), io.Discard, deps) }()

	var addr string
	select {
	case ln := <-listenerCh:
		addr = "http://" + ln.Addr().String()
	case err := <-done:
		t.Fatalf("Run exited early: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("listener was not created")
	}

	waitFor(t, "poller round", func() bool {
		polls, _ := runtime.counts()
		return polls > 0
	})
	waitFor(t, "evaluator round", func() bool {
		_, evals := runtime.counts()
		return evals > 0
	})

	resp, err := http.Get(addr + "/")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if string(body) != "runtime console" {
		t.Fatalf("console body = %q", body)
	}

	waitFor(t, "pipeline components started", func() bool {
		started, _ := runtime.lifecycle()
		return len(started) == 3
	})
	started, _ := runtime.lifecycle()
	for _, want := range []string{"telegram", "delivery", "scheduled_jobs"} {
		if !contains(started, want) {
			t.Fatalf("component %q was not started: %v", want, started)
		}
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run returned error on shutdown: %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("Run did not stop after cancellation")
	}
	waitFor(t, "pipeline components stopped", func() bool {
		_, finished := runtime.lifecycle()
		return len(finished) == 3
	})
}

func TestRunStopsAndReportsRuntimeFailure(t *testing.T) {
	env := baseEnv(t)
	runtime := newFakeRuntime(t, http.NotFoundHandler())
	runtime.telegramErr = errors.New("telegram long poll failed token=SECRET123")

	deps := Dependencies{
		Pipeline: runtime,
		Listen: func(network, _ string) (net.Listener, error) {
			return net.Listen(network, "127.0.0.1:0")
		},
	}

	var output strings.Builder
	done := make(chan error, 1)
	go func() { done <- Run(context.Background(), envLookup(env), &output, deps) }()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("Run reported success after the telegram component failed")
		}
		if !strings.Contains(err.Error(), "telegram") || !strings.Contains(err.Error(), "telegram long poll failed") {
			t.Fatalf("error does not identify the failed component: %v", err)
		}
		assertBoundedRuntimeRecord(t, output.String(), assertRuntimeRecord{level: "ERROR", component: "telegram", stage: "shutdown", operation: "shutdown", class: "internal", msg: logging.MsgServiceFailed})
	case <-time.After(15 * time.Second):
		t.Fatal("Run did not stop after the telegram component failed")
	}
}

// assertRuntimeRecord pins the bounded fields of one operational runtime
// failure record and checks that no raw error text reached the output.
type assertRuntimeRecord struct {
	level     string
	component string
	stage     string
	operation string
	class     string
	msg       string
}

func assertBoundedRuntimeRecord(t *testing.T, output string, want assertRuntimeRecord) {
	t.Helper()
	var matches []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(output), "\n") {
		if line == "" {
			continue
		}
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("log line is not JSON: %v (%s)", err, line)
		}
		if record["level"] != want.level || record["component"] != want.component ||
			record["stage"] != want.stage || record["msg"] != want.msg {
			continue
		}
		matches = append(matches, record)
	}
	if len(matches) != 1 {
		t.Fatalf("bounded runtime records = %d, want 1 (output %s)", len(matches), output)
	}
	record := matches[0]
	if record["operation"] != want.operation || record["error_class"] != want.class {
		t.Fatalf("record fields = %v, want operation=%s class=%s", record, want.operation, want.class)
	}
	for _, field := range []string{"msg", "stage", "operation", "error_class"} {
		if _, ok := record[field]; !ok {
			t.Fatalf("record is missing %q: %v", field, record)
		}
	}
	if strings.Contains(output, "SECRET") || strings.Contains(output, "user:pass") {
		t.Fatalf("raw error text leaked into the log: %s", output)
	}
}

// failingListener fails the HTTP accept loop so Run takes its serve-failure
// path without a real socket.
type failingListener struct{ err error }

func (l *failingListener) Accept() (net.Conn, error) { return nil, l.err }
func (l *failingListener) Close() error              { return nil }
func (l *failingListener) Addr() net.Addr            { return listenerAddr("127.0.0.1:0") }

type listenerAddr string

func (a listenerAddr) Network() string { return "tcp" }
func (a listenerAddr) String() string  { return string(a) }

func TestRunLogsHTTPServeFailureBounded(t *testing.T) {
	env := baseEnv(t)
	sentinel := errors.New("accept failed SECRET token=abc123 http://user:pass@example.invalid")
	deps := Dependencies{
		Pipeline: newFakeRuntime(t, http.NotFoundHandler()),
		Listen: func(string, string) (net.Listener, error) {
			return &failingListener{err: sentinel}, nil
		},
	}
	var output strings.Builder
	err := Run(context.Background(), envLookup(env), &output, deps)
	if err == nil || !strings.Contains(err.Error(), "SECRET token=abc123") {
		t.Fatalf("Run error = %v, want the unchanged wrapped cause", err)
	}
	assertBoundedRuntimeRecord(t, output.String(), assertRuntimeRecord{
		level: "ERROR", component: "http", stage: "serve", operation: "unknown", class: "internal", msg: logging.MsgServiceFailed,
	})
}

func TestRuntimeLifecycleHelpersLogBoundedRecords(t *testing.T) {
	cases := []struct {
		name string
		log  func(*slog.Logger, error)
		want assertRuntimeRecord
	}{
		{
			name: "close application",
			log:  logApplicationCloseFailure,
			want: assertRuntimeRecord{level: "WARN", component: "app", stage: "cleanup", operation: "close", class: "internal", msg: logging.MsgCleanupFailed},
		},
		{
			name: "http shutdown",
			log:  logHTTPShutdownFailure,
			want: assertRuntimeRecord{level: "WARN", component: "http", stage: "shutdown", operation: "shutdown", class: "internal", msg: logging.MsgCleanupFailed},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var output strings.Builder
			log, err := logging.New(&output, "info")
			if err != nil {
				t.Fatal(err)
			}
			tc.log(log, errors.New("SECRET token=abc123 http://user:pass@example.invalid"))
			assertBoundedRuntimeRecord(t, output.String(), tc.want)
		})
	}
}

func contains(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

func TestRunFailsWithoutRequiredConfiguration(t *testing.T) {
	env := baseEnv(t)
	delete(env, config.EnvTelegramBotToken)
	deps := Dependencies{Bootstrap: newBootstrapEmitter(io.Discard)}
	err := Run(context.Background(), envLookup(env), io.Discard, deps)
	if err == nil {
		t.Fatal("Run accepted a configuration without the bot token")
	}
	if !strings.Contains(err.Error(), config.EnvTelegramBotToken) {
		t.Fatalf("error does not name the missing variable: %v", err)
	}
}

func TestReadinessReportsDatabaseMigrationAndComponentState(t *testing.T) {
	ctx := context.Background()
	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "ready.db"))
	if err != nil {
		t.Fatal(err)
	}
	health := logging.NewHealth()
	readiness, err := newReadiness(ctx, db, health, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}

	assertStatus := func(want int) *httptest.ResponseRecorder {
		t.Helper()
		rec := httptest.NewRecorder()
		readiness.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
		if rec.Code != want {
			t.Fatalf("readyz status = %d, want %d (%s)", rec.Code, want, rec.Body.String())
		}
		return rec
	}

	assertStatus(http.StatusOK)

	health.Degrade(logging.ComponentDelivery, errors.New("worker failed"))
	rec := assertStatus(http.StatusServiceUnavailable)
	var payload struct {
		Status string            `json:"status"`
		Checks map[string]string `json:"checks"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatal(err)
	}
	if payload.Status != "not_ready" || payload.Checks["components"] != "degraded" {
		t.Fatalf("readiness payload = %+v", payload)
	}

	if _, err := db.ExecContext(ctx, `DELETE FROM schema_migrations`); err != nil {
		t.Fatal(err)
	}
	rec = assertStatus(http.StatusServiceUnavailable)
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatal(err)
	}
	if payload.Checks["migrations"] != "incomplete" {
		t.Fatalf("migration check = %v", payload.Checks["migrations"])
	}

	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	rec = assertStatus(http.StatusServiceUnavailable)
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatal(err)
	}
	if payload.Checks["database"] != "unavailable" {
		t.Fatalf("database check = %v", payload.Checks["database"])
	}
}
