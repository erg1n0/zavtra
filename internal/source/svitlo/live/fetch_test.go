package live

import (
	"bufio"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/source/svitlo"
)

func TestFetchSuccessUsesApprovedEndpointAndReturnsBodyMetadata(t *testing.T) {
	const body = "<!doctype html><html><body>ok</body></html>"
	server := startTestServer(t, func(conn net.Conn, _ *bufio.Reader, _ string) {
		writeRawResponse(conn, htmlResponse(body))
	})
	client, resolver, dialer := newTestClient(t, "mykolaiv", validLimits(), server)
	before := time.Now().UTC()
	result, err := client.Fetch(t.Context())
	after := time.Now().UTC()
	if err != nil {
		t.Fatalf("Fetch error = %v", err)
	}
	if string(result.Body) != body {
		t.Fatalf("Body = %q, want %q", result.Body, body)
	}
	if result.Bytes != len(body) {
		t.Fatalf("Bytes = %d, want %d", result.Bytes, len(body))
	}
	if result.StatusCode != http.StatusOK {
		t.Fatalf("StatusCode = %d, want 200", result.StatusCode)
	}
	if result.FetchedAt.Location() != time.UTC || result.FetchedAt.Before(before) || result.FetchedAt.After(after) {
		t.Fatalf("FetchedAt = %v, want UTC within [%v, %v]", result.FetchedAt, before, after)
	}

	resolverCalls, hosts := resolver.snapshot()
	if resolverCalls != 1 {
		t.Fatalf("resolver calls = %d, want 1", resolverCalls)
	}
	if len(hosts) != 1 || hosts[0] != "svitlo.day" {
		t.Fatalf("resolver hosts = %v, want [svitlo.day]", hosts)
	}
	dialCalls, addresses := dialer.snapshot()
	if dialCalls != 1 {
		t.Fatalf("dialer calls = %d, want 1", dialCalls)
	}
	if len(addresses) != 1 || addresses[0] != approvedTestIP+":443" {
		t.Fatalf("dialer addresses = %v, want [%s:443]", addresses, approvedTestIP)
	}

	requests := server.requestSnapshot()
	if len(requests) != 1 {
		t.Fatalf("server requests = %d, want 1", len(requests))
	}
	req := requests[0]
	if !strings.HasPrefix(req, "GET /oblast/mykolaivska HTTP/1.1\r\n") {
		t.Fatalf("request line = %q, want exact approved path", strings.SplitN(req, "\r\n", 2)[0])
	}
	headers := http.Header{}
	lines := strings.Split(req, "\r\n")
	for _, line := range lines[1:] {
		if line == "" {
			continue
		}
		name, value, ok := strings.Cut(line, ":")
		if !ok {
			t.Fatalf("malformed request header %q", line)
		}
		headers.Add(name, strings.TrimSpace(value))
	}
	if got := headers.Get("Host"); got != "svitlo.day" {
		t.Fatalf("Host header = %q, want svitlo.day", got)
	}
	if got := headers.Get("Accept-Encoding"); got != "identity" {
		t.Fatalf("Accept-Encoding = %q, want identity", got)
	}
	if got := headers.Get("Accept"); got != "text/html" {
		t.Fatalf("Accept = %q, want text/html", got)
	}
	snis := server.sniSnapshot()
	if len(snis) != 1 || snis[0] != "svitlo.day" {
		t.Fatalf("server SNI = %v, want [svitlo.day]", snis)
	}
}

func TestFetchApprovedPathsForEveryProfile(t *testing.T) {
	for id, profile := range svitlo.ApprovedProfiles() {
		t.Run(id, func(t *testing.T) {
			server := startTestServer(t, func(conn net.Conn, _ *bufio.Reader, _ string) {
				writeRawResponse(conn, htmlResponse("ok"))
			})
			client, _, _ := newTestClient(t, id, validLimits(), server)
			if _, err := client.Fetch(t.Context()); err != nil {
				t.Fatalf("Fetch error = %v", err)
			}
			requests := server.requestSnapshot()
			if len(requests) != 1 {
				t.Fatalf("requests = %d, want 1", len(requests))
			}
			parsed, err := url.Parse(profile.Endpoint)
			if err != nil {
				t.Fatalf("parse endpoint: %v", err)
			}
			wantLine := "GET " + parsed.EscapedPath() + " HTTP/1.1\r\n"
			if !strings.HasPrefix(requests[0], wantLine) {
				t.Fatalf("request = %q, want prefix %q", strings.SplitN(requests[0], "\r\n", 2)[0], wantLine)
			}
		})
	}
}

func TestFetchIgnoresProxyEnvironment(t *testing.T) {
	proxy := startCountingListener(t)
	t.Setenv("HTTP_PROXY", "http://"+proxy.addr)
	t.Setenv("HTTPS_PROXY", "http://"+proxy.addr)
	t.Setenv("ALL_PROXY", "http://"+proxy.addr)
	t.Setenv("NO_PROXY", "")
	t.Setenv("http_proxy", "http://"+proxy.addr)
	t.Setenv("https_proxy", "http://"+proxy.addr)
	t.Setenv("all_proxy", "http://"+proxy.addr)

	server := startTestServer(t, func(conn net.Conn, _ *bufio.Reader, _ string) {
		writeRawResponse(conn, htmlResponse("ok"))
	})
	client, _, _ := newTestClient(t, "mykolaiv", validLimits(), server)
	if _, err := client.Fetch(t.Context()); err != nil {
		t.Fatalf("Fetch error = %v", err)
	}
	if got := proxy.count(); got != 0 {
		t.Fatalf("proxy accepted %d connections, want 0", got)
	}
	if got := server.connectionCount(); got != 1 {
		t.Fatalf("server connections = %d, want 1", got)
	}
}

type countingListener struct {
	addr  string
	mu    sync.Mutex
	total int
	ln    net.Listener
}

func startCountingListener(t *testing.T) *countingListener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	cl := &countingListener{addr: ln.Addr().String(), ln: ln}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			cl.mu.Lock()
			cl.total++
			cl.mu.Unlock()
			_ = conn.Close()
		}
	}()
	return cl
}

func (c *countingListener) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.total
}
