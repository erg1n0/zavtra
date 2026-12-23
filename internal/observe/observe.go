// Package observe exposes the bot's private, process-bound acceptance
// observation over a read-only Unix socket. It never records user data,
// secrets, or database history, and a failure in observation never alters
// scheduling, delivery, or public readiness.
package observe

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	// DefaultSocketPath is the private socket in the dedicated 0700
	// directory on the container layer. There is no TCP route or bind mount.
	DefaultSocketPath = "/home/energymk/run/energymk-observe/observe.sock"
	// DefaultHTTPPath is the only read-only route served on the Unix socket.
	DefaultHTTPPath = "/observe"

	defaultRequestTimeout = 2 * time.Second
)

// ErrRegionalUnavailable reports that the application-owned regional read is
// not wired. Acceptance must fail closed instead of treating it as zero.
var ErrRegionalUnavailable = errors.New("observe: regional observation unavailable")

// RegionalReader is the application-owned bounded, consistent read of
// committed ingestion health. It must not open a second database handle, write
// to the database, or ignore ctx cancellation.
//
// The count is the number of enabled operators in the policy snapshot. The
// minimum success time is zero when any enabled operator lacks qualifying
// committed evidence. The fingerprint identifies that same policy snapshot so
// incompatible samples cannot be combined.
type RegionalReader interface {
	RegionalSuccess(ctx context.Context) (enabledOperators int, minSuccessAt time.Time, policyFingerprint string, err error)
}

// RegionalReaderFunc adapts a function to RegionalReader.
type RegionalReaderFunc func(ctx context.Context) (enabledOperators int, minSuccessAt time.Time, policyFingerprint string, err error)

// RegionalSuccess calls f.
func (f RegionalReaderFunc) RegionalSuccess(ctx context.Context) (int, time.Time, string, error) {
	return f(ctx)
}

// ProcessOptions configures one process-bound observer. Nonce is optional for
// deterministic tests; production always generates a random process nonce.
type ProcessOptions struct {
	Now      func() time.Time
	Regional RegionalReader
	Nonce    string
}

// Process holds observation state owned by one running bot process.
type Process struct {
	nonce    string
	now      func() time.Time
	regional RegionalReader
	lastPoll atomic.Int64
}

// Sample is the bounded response contract. All times are UTC Unix seconds;
// zero means no qualifying success has been observed.
type Sample struct {
	Nonce              string `json:"nonce"`
	SampleTime         int64  `json:"sample_time"`
	LastPollSuccess    int64  `json:"last_poll_success"`
	EnabledOperators   int    `json:"enabled_operators"`
	MinOperatorSuccess int64  `json:"min_operator_success"`
	PolicyFingerprint  string `json:"policy_fingerprint"`
}

// NewProcess creates process-bound observation state with a random nonce.
func NewProcess(options ProcessOptions) (*Process, error) {
	now := options.Now
	if now == nil {
		now = time.Now
	}
	nonce := options.Nonce
	if nonce == "" {
		var raw [16]byte
		if _, err := rand.Read(raw[:]); err != nil {
			return nil, fmt.Errorf("observe: generate process nonce: %w", err)
		}
		nonce = hex.EncodeToString(raw[:])
	}
	if !validNonce(nonce) {
		return nil, fmt.Errorf("observe: invalid process nonce")
	}
	return &Process{nonce: nonce, now: now, regional: options.Regional}, nil
}

func validPolicyFingerprint(value string) bool {
	if len(value) != 64 {
		return false
	}
	for _, r := range value {
		if (r >= '0' && r <= '9') || (r >= 'a' && r <= 'f') {
			continue
		}
		return false
	}
	return true
}

func validNonce(value string) bool {
	if len(value) == 0 || len(value) > 64 {
		return false
	}
	for _, r := range value {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') ||
			r == '.' || r == '_' || r == '-' {
			continue
		}
		return false
	}
	return true
}

// Nonce returns the process-bound nonce.
func (p *Process) Nonce() string {
	if p == nil {
		return ""
	}
	return p.nonce
}

// RecordPollSuccess records one successful natural getUpdates boundary. It is
// called only by the poller after the empty success or durable inbox commit;
// it never regresses to an older timestamp.
func (p *Process) RecordPollSuccess(at time.Time) {
	if p == nil || at.IsZero() {
		return
	}
	ns := at.UTC().UnixNano()
	if ns <= 0 {
		return
	}
	for {
		old := p.lastPoll.Load()
		if old >= ns {
			return
		}
		if p.lastPoll.CompareAndSwap(old, ns) {
			return
		}
	}
}

// Sample builds one bounded observation. Future timestamps relative to the
// sample time are exposed as absent so stale or skewed clocks cannot pass.
func (p *Process) Sample(ctx context.Context) (Sample, error) {
	if p == nil {
		return Sample{}, fmt.Errorf("observe: nil process")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return Sample{}, err
	}
	now := p.now().UTC()
	sample := Sample{Nonce: p.nonce, SampleTime: now.Unix()}
	if ns := p.lastPoll.Load(); ns > 0 {
		at := time.Unix(0, ns).UTC()
		if !at.After(now) {
			sample.LastPollSuccess = at.Unix()
		}
	}
	if p.regional == nil {
		return Sample{}, ErrRegionalUnavailable
	}
	enabled, minSuccess, fingerprint, err := p.regional.RegionalSuccess(ctx)
	if err != nil {
		return Sample{}, err
	}
	if enabled < 0 {
		return Sample{}, fmt.Errorf("observe: invalid enabled operator count")
	}
	if !validPolicyFingerprint(fingerprint) {
		return Sample{}, fmt.Errorf("observe: invalid policy fingerprint")
	}
	sample.EnabledOperators = enabled
	sample.PolicyFingerprint = fingerprint
	if enabled > 0 && !minSuccess.IsZero() {
		minSuccess = minSuccess.UTC()
		if !minSuccess.After(now) && minSuccess.Unix() > 0 {
			sample.MinOperatorSuccess = minSuccess.Unix()
		}
	}
	return sample, nil
}

// ServerOptions configures the private Unix socket HTTP surface.
type ServerOptions struct {
	SocketPath     string
	Path           string
	RequestTimeout time.Duration
}

// Server owns one private Unix listener and its read-only HTTP handler.
type Server struct {
	process    *Process
	path       string
	socketPath string
	socketID   fileIdentity
	listener   net.Listener
	httpServer *http.Server
	done       chan struct{}
	serveErr   error
	closeOnce  sync.Once
	closeErr   error
}

type fileIdentity struct {
	dev uint64
	ino uint64
	uid uint32
}

// Start validates the private path, refuses unsafe or active entries, removes
// only an owned stale socket, binds with mode 0600, and serves read-only GET.
func Start(process *Process, options ServerOptions) (*Server, error) {
	if process == nil {
		return nil, fmt.Errorf("observe: missing process")
	}
	socketPath := options.SocketPath
	if socketPath == "" {
		socketPath = DefaultSocketPath
	}
	if err := validateSocketPath(socketPath); err != nil {
		return nil, err
	}
	httpPath := options.Path
	if httpPath == "" {
		httpPath = DefaultHTTPPath
	}
	if err := validateHTTPPath(httpPath); err != nil {
		return nil, err
	}
	timeout := options.RequestTimeout
	if timeout <= 0 {
		timeout = defaultRequestTimeout
	}
	if err := ensurePrivateDir(filepath.Dir(socketPath)); err != nil {
		return nil, err
	}
	if err := clearStaleSocket(socketPath); err != nil {
		return nil, err
	}
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: socketPath, Net: "unix"})
	if err != nil {
		return nil, fmt.Errorf("observe: listen unix socket: %w", err)
	}
	// We remove the socket explicitly only when its identity still matches.
	listener.SetUnlinkOnClose(false)
	if err := os.Chmod(socketPath, 0o600); err != nil {
		_ = listener.Close()
		_ = os.Remove(socketPath)
		return nil, fmt.Errorf("observe: set socket permissions: %w", err)
	}
	info, err := os.Lstat(socketPath)
	if err != nil {
		_ = listener.Close()
		_ = os.Remove(socketPath)
		return nil, fmt.Errorf("observe: inspect socket: %w", err)
	}
	if info.Mode().Type() != os.ModeSocket || info.Mode().Perm() != 0o600 {
		_ = listener.Close()
		_ = os.Remove(socketPath)
		return nil, fmt.Errorf("observe: socket is not a private socket")
	}
	identity, err := identityOf(info)
	if err != nil {
		_ = listener.Close()
		_ = os.Remove(socketPath)
		return nil, err
	}
	if int(identity.uid) != os.Geteuid() {
		_ = listener.Close()
		_ = os.Remove(socketPath)
		return nil, fmt.Errorf("observe: socket owner is not the process user")
	}
	server := &Server{
		process:    process,
		path:       httpPath,
		socketPath: socketPath,
		socketID:   identity,
		listener:   listener,
		done:       make(chan struct{}),
	}
	server.httpServer = &http.Server{
		Handler:           server.handler(timeout),
		ReadHeaderTimeout: 2 * time.Second,
		ReadTimeout:       5 * time.Second,
		WriteTimeout:      5 * time.Second,
		IdleTimeout:       15 * time.Second,
		MaxHeaderBytes:    8 << 10,
		ErrorLog:          log.New(io.Discard, "", 0),
	}
	go func() {
		err := server.httpServer.Serve(listener)
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		server.serveErr = err
		close(server.done)
	}()
	return server, nil
}

func validateSocketPath(path string) error {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return fmt.Errorf("observe: unsafe socket path")
	}
	if strings.ContainsRune(path, 0) || len(path) > 107 {
		return fmt.Errorf("observe: unsafe socket path")
	}
	base := filepath.Base(path)
	if base == "." || base == string(filepath.Separator) || base == "" {
		return fmt.Errorf("observe: unsafe socket path")
	}
	return nil
}

func validateHTTPPath(path string) error {
	if !strings.HasPrefix(path, "/") || filepath.Clean(path) != path || path == "/" ||
		strings.ContainsAny(path, " \t\r\n?#") {
		return fmt.Errorf("observe: unsafe observation path")
	}
	return nil
}

func ensurePrivateDir(dir string) error {
	if dir == "" || !filepath.IsAbs(dir) || filepath.Clean(dir) != dir {
		return fmt.Errorf("observe: unsafe socket directory")
	}
	current := string(filepath.Separator)
	for _, part := range strings.Split(strings.TrimPrefix(dir, current), current) {
		if part == "" {
			continue
		}
		current = filepath.Join(current, part)
		info, err := os.Lstat(current)
		if errors.Is(err, os.ErrNotExist) {
			if err := os.Mkdir(current, 0o700); err != nil {
				return fmt.Errorf("observe: create socket directory: %w", err)
			}
			info, err = os.Lstat(current)
		}
		if err != nil {
			return fmt.Errorf("observe: inspect socket directory: %w", err)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("observe: socket directory component is a symlink")
		}
		if !info.IsDir() {
			return fmt.Errorf("observe: socket directory component is not a directory")
		}
		if current == dir {
			if info.Mode().Perm() != 0o700 {
				return fmt.Errorf("observe: socket directory mode is not 0700")
			}
			identity, err := identityOf(info)
			if err != nil {
				return err
			}
			if int(identity.uid) != os.Geteuid() {
				return fmt.Errorf("observe: socket directory owner is not the process user")
			}
		}
	}
	return nil
}

func identityOf(info os.FileInfo) (fileIdentity, error) {
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return fileIdentity{}, fmt.Errorf("observe: unsupported file identity")
	}
	return fileIdentity{dev: uint64(stat.Dev), ino: stat.Ino, uid: stat.Uid}, nil
}

func clearStaleSocket(path string) error {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("observe: inspect socket path: %w", err)
	}
	if info.Mode()&os.ModeSymlink != 0 || info.Mode().Type() != os.ModeSocket {
		return fmt.Errorf("observe: socket path is not a socket")
	}
	identity, err := identityOf(info)
	if err != nil {
		return err
	}
	if int(identity.uid) != os.Geteuid() {
		return fmt.Errorf("observe: socket path is not owned by the process user")
	}
	conn, dialErr := net.DialTimeout("unix", path, 100*time.Millisecond)
	if dialErr == nil {
		_ = conn.Close()
		return fmt.Errorf("observe: socket is already active")
	}
	if !errors.Is(dialErr, syscall.ECONNREFUSED) && !errors.Is(dialErr, syscall.ENOENT) {
		return fmt.Errorf("observe: socket is not provably stale")
	}
	currentInfo, err := os.Lstat(path)
	if err != nil {
		return fmt.Errorf("observe: recheck socket path: %w", err)
	}
	current, err := identityOf(currentInfo)
	if err != nil {
		return err
	}
	if currentInfo.Mode().Type() != os.ModeSocket || current != identity {
		return fmt.Errorf("observe: socket path changed during cleanup")
	}
	if err := os.Remove(path); err != nil {
		return fmt.Errorf("observe: remove stale socket: %w", err)
	}
	return nil
}

func (s *Server) handler(timeout time.Duration) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != s.path {
			writeFixed(w, http.StatusNotFound, `{"error":"not_found"}`)
			return
		}
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			writeFixed(w, http.StatusMethodNotAllowed, `{"error":"method_not_allowed"}`)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		sample, err := s.process.Sample(ctx)
		if err != nil {
			writeFixed(w, http.StatusServiceUnavailable, `{"error":"unavailable"}`)
			return
		}
		body, err := json.Marshal(sample)
		if err != nil {
			writeFixed(w, http.StatusServiceUnavailable, `{"error":"unavailable"}`)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(append(body, '\n'))
	})
}

func writeFixed(w http.ResponseWriter, status int, body string) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_, _ = w.Write([]byte(body + "\n"))
}

// Wait blocks until the serve loop exits and returns its unexpected error, if
// any. A normal Close produces a nil result.
func (s *Server) Wait() error {
	if s == nil {
		return nil
	}
	<-s.done
	return s.serveErr
}

// Close stops accepting requests, waits for active requests up to ctx, and
// removes only the socket entry created by this server.
func (s *Server) Close(ctx context.Context) error {
	if s == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	s.closeOnce.Do(func() {
		shutdownErr := s.httpServer.Shutdown(ctx)
		if shutdownErr != nil {
			_ = s.httpServer.Close()
		}
		_ = s.listener.Close()
		<-s.done
		cleanupErr := removeOwnedSocket(s.socketPath, s.socketID)
		s.closeErr = errors.Join(shutdownErr, cleanupErr)
	})
	return s.closeErr
}

func removeOwnedSocket(path string, expected fileIdentity) error {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("observe: inspect socket during cleanup: %w", err)
	}
	current, err := identityOf(info)
	if err != nil {
		return err
	}
	if info.Mode().Type() != os.ModeSocket || current != expected {
		// Another entry replaced our socket; leave it untouched.
		return nil
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("observe: remove socket: %w", err)
	}
	return nil
}
