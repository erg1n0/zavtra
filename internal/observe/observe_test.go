package observe

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

var noncePattern = regexp.MustCompile(`^[A-Za-z0-9._-]{16,64}$`)

const testPolicyFingerprint = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

type fakeRegional struct {
	mu          sync.Mutex
	enabled     int
	min         time.Time
	fingerprint string
	err         error
	block       bool
	calls       int
}

func (f *fakeRegional) RegionalSuccess(ctx context.Context) (int, time.Time, string, error) {
	f.mu.Lock()
	f.calls++
	block := f.block
	enabled, min, fingerprint, err := f.enabled, f.min, f.fingerprint, f.err
	f.mu.Unlock()
	if block {
		<-ctx.Done()
		return 0, time.Time{}, "", ctx.Err()
	}
	return enabled, min, fingerprint, err
}

func (f *fakeRegional) set(enabled int, min time.Time, fingerprint string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.enabled, f.min, f.fingerprint, f.err = enabled, min, fingerprint, err
}

func tempRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "obs-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func unixClient(socketPath string) *http.Client {
	return &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				var dialer net.Dialer
				return dialer.DialContext(ctx, "unix", socketPath)
			},
		},
	}
}

func getObserve(t *testing.T, client *http.Client, method string) (*http.Response, []byte) {
	t.Helper()
	req, err := http.NewRequest(method, "http://localhost/observe", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("request %s: %v", method, err)
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	return resp, body
}

func startTestServer(t *testing.T, proc *Process, socketPath string, opts ServerOptions) *Server {
	t.Helper()
	opts.SocketPath = socketPath
	server, err := Start(proc, opts)
	if err != nil {
		t.Fatalf("start observer: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = server.Close(ctx)
	})
	return server
}

func TestProcessNonceIsProcessBoundAndValidated(t *testing.T) {
	first, err := NewProcess(ProcessOptions{})
	if err != nil {
		t.Fatal(err)
	}
	second, err := NewProcess(ProcessOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !noncePattern.MatchString(first.Nonce()) || !noncePattern.MatchString(second.Nonce()) {
		t.Fatalf("nonces are not bounded tokens: %q %q", first.Nonce(), second.Nonce())
	}
	if first.Nonce() == second.Nonce() {
		t.Fatal("two processes received the same nonce")
	}
	if _, err := NewProcess(ProcessOptions{Nonce: "bad nonce/with space"}); err == nil {
		t.Fatal("invalid custom nonce was accepted")
	}
}

func TestProcessSampleIsBoundedAndFailClosed(t *testing.T) {
	base := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	now := base
	regional := &fakeRegional{enabled: 2, min: base.Add(-30 * time.Second), fingerprint: testPolicyFingerprint}
	proc, err := NewProcess(ProcessOptions{
		Nonce:    "process-nonce-123456",
		Now:      func() time.Time { return now },
		Regional: regional,
	})
	if err != nil {
		t.Fatal(err)
	}
	before, err := proc.Sample(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if before.Nonce != "process-nonce-123456" || before.SampleTime != base.Unix() ||
		before.LastPollSuccess != 0 || before.EnabledOperators != 2 ||
		before.MinOperatorSuccess != base.Add(-30*time.Second).Unix() ||
		before.PolicyFingerprint != testPolicyFingerprint {
		t.Fatalf("initial sample = %+v", before)
	}

	proc.RecordPollSuccess(base.Add(-time.Minute))
	now = base.Add(time.Minute)
	after, err := proc.Sample(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if after.LastPollSuccess != base.Add(-time.Minute).Unix() || after.SampleTime != now.Unix() {
		t.Fatalf("sample after poll = %+v", after)
	}

	// A future success time cannot pass acceptance and is exposed as absent.
	proc.RecordPollSuccess(now.Add(5 * time.Minute))
	regional.set(2, now.Add(5*time.Minute), testPolicyFingerprint, nil)
	future, err := proc.Sample(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if future.LastPollSuccess != 0 || future.MinOperatorSuccess != 0 {
		t.Fatalf("future sample was not fail-closed: %+v", future)
	}

	// Out-of-order older observations do not regress the latest poll success.
	proc.RecordPollSuccess(now.Add(-2 * time.Minute))
	regressed, err := proc.Sample(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if regressed.LastPollSuccess != 0 {
		t.Fatalf("last poll success = %d, want future value not replaced by older", regressed.LastPollSuccess)
	}
	now = base.Add(10 * time.Minute)
	recovered, err := proc.Sample(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if recovered.LastPollSuccess != now.Add(-4*time.Minute).Unix() {
		t.Fatalf("last poll success after clock catch-up = %d, want %d", recovered.LastPollSuccess, now.Add(-4*time.Minute).Unix())
	}

	regional.set(0, base, testPolicyFingerprint, nil)
	empty, err := proc.Sample(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if empty.EnabledOperators != 0 {
		t.Fatalf("enabled operators = %d, want 0", empty.EnabledOperators)
	}

	for _, bad := range []string{"", "ABCDEF", strings.ToUpper(testPolicyFingerprint), testPolicyFingerprint[:63]} {
		regional.set(2, base, bad, nil)
		if _, err := proc.Sample(context.Background()); err == nil {
			t.Fatalf("invalid policy fingerprint %q was accepted", bad)
		}
	}

	regional.set(2, base, testPolicyFingerprint, errors.New("SECRET database path /private/energy.db"))
	if _, err := proc.Sample(context.Background()); err == nil {
		t.Fatal("regional read failure was not propagated")
	}
}

func TestProcessSampleRequiresRegionalReader(t *testing.T) {
	proc, err := NewProcess(ProcessOptions{Nonce: "process-nonce-123456"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := proc.Sample(context.Background()); !errors.Is(err, ErrRegionalUnavailable) {
		t.Fatalf("Sample error = %v, want ErrRegionalUnavailable", err)
	}
}

func TestServerServesExactSanitizedContractWithPrivatePermissions(t *testing.T) {
	base := time.Date(2026, 12, 16, 12, 30, 0, 0, time.UTC)
	regional := &fakeRegional{enabled: 2, min: base.Add(-45 * time.Second), fingerprint: testPolicyFingerprint}
	proc, err := NewProcess(ProcessOptions{
		Nonce:    "process-nonce-abcdef",
		Now:      func() time.Time { return base },
		Regional: regional,
	})
	if err != nil {
		t.Fatal(err)
	}
	proc.RecordPollSuccess(base.Add(-15 * time.Second))
	parent := filepath.Join(tempRoot(t), "run", "energymk-observe")
	socketPath := filepath.Join(parent, "observe.sock")
	server := startTestServer(t, proc, socketPath, ServerOptions{})

	dirInfo, err := os.Lstat(parent)
	if err != nil {
		t.Fatal(err)
	}
	if !dirInfo.IsDir() || dirInfo.Mode().Perm() != 0o700 {
		t.Fatalf("socket directory mode = %v, want directory 0700", dirInfo.Mode())
	}
	assertOwnedByCurrentUser(t, dirInfo, "socket directory")

	socketInfo, err := os.Lstat(socketPath)
	if err != nil {
		t.Fatal(err)
	}
	if socketInfo.Mode().Type() != os.ModeSocket {
		t.Fatalf("socket path type = %v, want socket", socketInfo.Mode().Type())
	}
	if socketInfo.Mode().Perm() != 0o600 {
		t.Fatalf("socket mode = %o, want 0600", socketInfo.Mode().Perm())
	}
	assertOwnedByCurrentUser(t, socketInfo, "socket")

	client := unixClient(socketPath)
	resp, body := getObserve(t, client, http.MethodGet)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d body=%s", resp.StatusCode, body)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Fatalf("Content-Type = %q", ct)
	}
	if resp.Header.Get("X-Request-ID") != "" {
		t.Fatal("private observer added a public middleware header")
	}
	var fields map[string]any
	if err := json.Unmarshal(body, &fields); err != nil {
		t.Fatalf("body is not JSON: %v (%s)", err, body)
	}
	wantKeys := map[string]bool{
		"nonce": true, "sample_time": true, "last_poll_success": true,
		"enabled_operators": true, "min_operator_success": true, "policy_fingerprint": true,
	}
	if len(fields) != len(wantKeys) {
		t.Fatalf("response fields = %v, want only %v", fields, wantKeys)
	}
	for key := range wantKeys {
		if _, ok := fields[key]; !ok {
			t.Fatalf("response missing %q: %v", key, fields)
		}
	}
	if fields["nonce"] != "process-nonce-abcdef" ||
		fields["sample_time"] != float64(base.Unix()) ||
		fields["last_poll_success"] != float64(base.Add(-15*time.Second).Unix()) ||
		fields["enabled_operators"] != float64(2) ||
		fields["min_operator_success"] != float64(base.Add(-45*time.Second).Unix()) ||
		fields["policy_fingerprint"] != testPolicyFingerprint {
		t.Fatalf("response values = %v", fields)
	}
	for _, forbidden := range []string{"password", "token", "user", "chat", "path", "error"} {
		if strings.Contains(strings.ToLower(string(body)), forbidden) {
			t.Fatalf("response leaked %q: %s", forbidden, body)
		}
	}

	postResp, postBody := getObserve(t, client, http.MethodPost)
	if postResp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("POST status = %d body=%s", postResp.StatusCode, postBody)
	}
	if postResp.Header.Get("Allow") != http.MethodGet {
		t.Fatalf("POST Allow = %q, want GET", postResp.Header.Get("Allow"))
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := server.Close(ctx); err != nil {
		t.Fatalf("close: %v", err)
	}
	if _, err := os.Lstat(socketPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("socket still exists after close: %v", err)
	}
}

func assertOwnedByCurrentUser(t *testing.T, info os.FileInfo, what string) {
	t.Helper()
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatalf("%s has no stat identity", what)
	}
	if int(st.Uid) != os.Geteuid() {
		t.Fatalf("%s owner uid = %d, want %d", what, st.Uid, os.Geteuid())
	}
}

func TestServerRejectsUnsafePathsAndPreservesForeignEntries(t *testing.T) {
	proc, err := NewProcess(ProcessOptions{Nonce: "process-nonce-123456", Regional: &fakeRegional{enabled: 1, fingerprint: testPolicyFingerprint}})
	if err != nil {
		t.Fatal(err)
	}
	base := tempRoot(t)

	t.Run("relative", func(t *testing.T) {
		if _, err := Start(proc, ServerOptions{SocketPath: "observe.sock"}); err == nil {
			t.Fatal("relative socket path accepted")
		}
	})
	t.Run("unclean", func(t *testing.T) {
		if _, err := Start(proc, ServerOptions{SocketPath: base + "/x/../observe.sock"}); err == nil {
			t.Fatal("unclean socket path accepted")
		}
	})
	t.Run("symlink parent", func(t *testing.T) {
		realDir := filepath.Join(base, "real")
		if err := os.Mkdir(realDir, 0o700); err != nil {
			t.Fatal(err)
		}
		link := filepath.Join(base, "link")
		if err := os.Symlink(realDir, link); err != nil {
			t.Fatal(err)
		}
		if _, err := Start(proc, ServerOptions{SocketPath: filepath.Join(link, "observe.sock")}); err == nil {
			t.Fatal("symlink parent accepted")
		}
		if _, err := os.Lstat(filepath.Join(realDir, "observe.sock")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("symlink target was modified: %v", err)
		}
	})
	t.Run("wrong directory mode", func(t *testing.T) {
		dir := filepath.Join(base, "loose")
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if _, err := Start(proc, ServerOptions{SocketPath: filepath.Join(dir, "observe.sock")}); err == nil {
			t.Fatal("0755 directory accepted")
		}
	})
	t.Run("regular file at socket path", func(t *testing.T) {
		dir := filepath.Join(base, "file-socket")
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, "observe.sock")
		if err := os.WriteFile(path, []byte("keep"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := Start(proc, ServerOptions{SocketPath: path}); err == nil {
			t.Fatal("regular file accepted as socket")
		}
		if got, err := os.ReadFile(path); err != nil || string(got) != "keep" {
			t.Fatalf("foreign file changed: %q %v", got, err)
		}
	})
	t.Run("symlink at socket path", func(t *testing.T) {
		dir := filepath.Join(base, "symlink-socket")
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		target := filepath.Join(dir, "target")
		if err := os.WriteFile(target, []byte("target"), 0o600); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, "observe.sock")
		if err := os.Symlink(target, path); err != nil {
			t.Fatal(err)
		}
		if _, err := Start(proc, ServerOptions{SocketPath: path}); err == nil {
			t.Fatal("symlink socket path accepted")
		}
		if got, err := os.ReadFile(target); err != nil || string(got) != "target" {
			t.Fatalf("symlink target changed: %q %v", got, err)
		}
	})
	t.Run("owned stale socket", func(t *testing.T) {
		dir := filepath.Join(base, "stale")
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, "observe.sock")
		addr := &net.UnixAddr{Name: path, Net: "unix"}
		ln, err := net.ListenUnix("unix", addr)
		if err != nil {
			t.Fatal(err)
		}
		ln.SetUnlinkOnClose(false)
		if err := ln.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Lstat(path); err != nil {
			t.Fatalf("stale socket was not created: %v", err)
		}
		server, err := Start(proc, ServerOptions{SocketPath: path})
		if err != nil {
			t.Fatalf("owned stale socket was not replaced: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := server.Close(ctx); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("active socket", func(t *testing.T) {
		dir := filepath.Join(base, "active")
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, "observe.sock")
		first, err := Start(proc, ServerOptions{SocketPath: path})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_ = first.Close(ctx)
		})
		if _, err := Start(proc, ServerOptions{SocketPath: path}); err == nil {
			t.Fatal("active observer socket was replaced")
		}
		resp, body := getObserve(t, unixClient(path), http.MethodGet)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("active server was disturbed: %d %s", resp.StatusCode, body)
		}
	})
}

func TestServerTimeoutAndErrorsAreSanitized(t *testing.T) {
	base := time.Date(2026, 12, 16, 13, 0, 0, 0, time.UTC)
	secretErr := errors.New("SECRET token=abc123 database=/private/energy.db")
	t.Run("regional error", func(t *testing.T) {
		regional := &fakeRegional{enabled: 2, min: base, fingerprint: testPolicyFingerprint, err: secretErr}
		proc, err := NewProcess(ProcessOptions{Nonce: "process-nonce-123456", Now: func() time.Time { return base }, Regional: regional})
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(tempRoot(t), "observe", "observe.sock")
		startTestServer(t, proc, path, ServerOptions{RequestTimeout: time.Second})
		resp, body := getObserve(t, unixClient(path), http.MethodGet)
		if resp.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("status = %d body=%s", resp.StatusCode, body)
		}
		if strings.TrimSpace(string(body)) != `{"error":"unavailable"}` {
			t.Fatalf("error body = %q", body)
		}
		for _, leak := range []string{"SECRET", "abc123", "/private", "energy.db"} {
			if strings.Contains(string(body), leak) {
				t.Fatalf("error leaked %q: %s", leak, body)
			}
		}
	})
	t.Run("request timeout", func(t *testing.T) {
		regional := &fakeRegional{block: true}
		proc, err := NewProcess(ProcessOptions{Nonce: "process-nonce-123456", Now: func() time.Time { return base }, Regional: regional})
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(tempRoot(t), "observe", "observe.sock")
		startTestServer(t, proc, path, ServerOptions{RequestTimeout: 40 * time.Millisecond})
		start := time.Now()
		resp, body := getObserve(t, unixClient(path), http.MethodGet)
		elapsed := time.Since(start)
		if resp.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("status = %d body=%s", resp.StatusCode, body)
		}
		if elapsed > time.Second {
			t.Fatalf("request took %s, want bounded timeout", elapsed)
		}
		if strings.TrimSpace(string(body)) != `{"error":"unavailable"}` {
			t.Fatalf("timeout body = %q", body)
		}
	})
}

func TestServerHandlesConcurrentReadOnlyAccess(t *testing.T) {
	base := time.Date(2026, 12, 16, 14, 0, 0, 0, time.UTC)
	regional := &fakeRegional{enabled: 2, min: base.Add(-time.Minute), fingerprint: testPolicyFingerprint}
	proc, err := NewProcess(ProcessOptions{Nonce: "process-nonce-concurrent", Now: func() time.Time { return base }, Regional: regional})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(tempRoot(t), "observe", "observe.sock")
	startTestServer(t, proc, path, ServerOptions{RequestTimeout: time.Second})
	client := unixClient(path)

	var wg sync.WaitGroup
	var failures atomic.Int64
	for worker := 0; worker < 16; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 8; i++ {
				resp, body := getObserve(t, client, http.MethodGet)
				if resp.StatusCode != http.StatusOK {
					failures.Add(1)
					return
				}
				var sample Sample
				if err := json.Unmarshal(body, &sample); err != nil {
					failures.Add(1)
					return
				}
				if sample.Nonce != "process-nonce-concurrent" || sample.EnabledOperators != 2 ||
					sample.SampleTime != base.Unix() || sample.MinOperatorSuccess != base.Add(-time.Minute).Unix() ||
					sample.PolicyFingerprint != testPolicyFingerprint {
					failures.Add(1)
					return
				}
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 1; i <= 50; i++ {
			proc.RecordPollSuccess(base.Add(-time.Duration(i) * time.Second))
		}
	}()
	wg.Wait()
	if failures.Load() != 0 {
		t.Fatalf("concurrent access failures = %d", failures.Load())
	}
}

func TestServerListenerFailureLeavesNoOwnedSocket(t *testing.T) {
	proc, err := NewProcess(ProcessOptions{Nonce: "process-nonce-123456", Regional: &fakeRegional{enabled: 1, fingerprint: testPolicyFingerprint}})
	if err != nil {
		t.Fatal(err)
	}
	parentFile := filepath.Join(tempRoot(t), "not-a-dir")
	if err := os.WriteFile(parentFile, []byte("file"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Start(proc, ServerOptions{SocketPath: filepath.Join(parentFile, "observe.sock")}); err == nil {
		t.Fatal("listener started under a regular file")
	}
}

func TestServerCleanupPreservesReplacedSocketEntry(t *testing.T) {
	proc, err := NewProcess(ProcessOptions{Nonce: "process-nonce-123456", Regional: &fakeRegional{enabled: 1, fingerprint: testPolicyFingerprint}})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(tempRoot(t), "observe", "observe.sock")
	server, err := Start(proc, ServerOptions{SocketPath: path})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("foreign"), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := server.Close(ctx); err != nil {
		t.Fatalf("close: %v", err)
	}
	got, err := os.ReadFile(path)
	if err != nil || string(got) != "foreign" {
		t.Fatalf("replaced path was modified: %q %v", got, err)
	}
}
