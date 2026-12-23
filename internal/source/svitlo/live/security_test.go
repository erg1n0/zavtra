package live

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/apperr"
)

type funcResolver func(context.Context, string) ([]net.IPAddr, error)

func (f funcResolver) LookupIPAddr(ctx context.Context, host string) ([]net.IPAddr, error) {
	return f(ctx, host)
}

type blockingDialer struct {
	mu    sync.Mutex
	calls int
}

func (d *blockingDialer) DialContext(ctx context.Context, _, _ string) (net.Conn, error) {
	d.mu.Lock()
	d.calls++
	d.mu.Unlock()
	<-ctx.Done()
	return nil, ctx.Err()
}

func (d *blockingDialer) callCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.calls
}

type errorRoundTripper struct{ err error }

func (e errorRoundTripper) RoundTrip(*http.Request) (*http.Response, error) { return nil, e.err }

type closeErrorBody struct{ err error }

func (b closeErrorBody) Read([]byte) (int, error) { return 0, io.EOF }
func (b closeErrorBody) Close() error             { return b.err }

type staticRoundTripper struct{ resp *http.Response }

func (s staticRoundTripper) RoundTrip(*http.Request) (*http.Response, error) { return s.resp, nil }

func TestFetchRejectsNonGlobalResolvedAddresses(t *testing.T) {
	tests := []struct {
		name  string
		addrs []net.IPAddr
	}{
		{"loopback v4", []net.IPAddr{{IP: net.ParseIP("127.0.0.1")}}},
		{"loopback v6", []net.IPAddr{{IP: net.ParseIP("::1")}}},
		{"private v4", []net.IPAddr{{IP: net.ParseIP("10.1.2.3")}}},
		{"private 172", []net.IPAddr{{IP: net.ParseIP("172.16.5.4")}}},
		{"private 192", []net.IPAddr{{IP: net.ParseIP("192.168.1.1")}}},
		{"link local v4", []net.IPAddr{{IP: net.ParseIP("169.254.10.20")}}},
		{"link local v6", []net.IPAddr{{IP: net.ParseIP("fe80::1")}}},
		{"multicast v4", []net.IPAddr{{IP: net.ParseIP("224.0.0.1")}}},
		{"multicast v6", []net.IPAddr{{IP: net.ParseIP("ff02::1")}}},
		{"unspecified v4", []net.IPAddr{{IP: net.ParseIP("0.0.0.0")}}},
		{"unspecified v6", []net.IPAddr{{IP: net.ParseIP("::")}}},
		{"unique local", []net.IPAddr{{IP: net.ParseIP("fd00::1")}}},
		{"cgnat", []net.IPAddr{{IP: net.ParseIP("100.64.0.1")}}},
		{"documentation", []net.IPAddr{{IP: net.ParseIP("192.0.2.10")}}},
		{"benchmark", []net.IPAddr{{IP: net.ParseIP("198.18.0.1")}}},
		{"broadcast", []net.IPAddr{{IP: net.ParseIP("255.255.255.255")}}},
		{"mixed public and private", []net.IPAddr{{IP: net.ParseIP("93.184.216.34")}, {IP: net.ParseIP("10.0.0.5")}}},
		{"empty resolution", nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dialer := &blockingDialer{}
			client, err := NewClient(approvedProfile(t, "mykolaiv"), validLimits(),
				WithResolver(funcResolver(func(context.Context, string) ([]net.IPAddr, error) {
					return tc.addrs, nil
				})),
				WithDialer(dialer),
			)
			if err != nil {
				t.Fatalf("NewClient: %v", err)
			}
			result, err := client.Fetch(t.Context())
			if err == nil || !errors.Is(err, apperr.ErrSourceUnavailable) {
				t.Fatalf("Fetch error = %v, want source unavailable", err)
			}
			if dialer.callCount() != 0 {
				t.Fatalf("dialer called %d times, want 0", dialer.callCount())
			}
			if len(result.Body) != 0 {
				t.Fatalf("unexpected body %q", result.Body)
			}
		})
	}
}

func TestFetchResolvesOnceAndDialsOnlyValidatedAddress(t *testing.T) {
	server := startTestServer(t, func(conn net.Conn, _ *bufio.Reader, _ string) {
		writeRawResponse(conn, htmlResponse("ok"))
	})
	var calls int
	var mu sync.Mutex
	resolver := funcResolver(func(context.Context, string) ([]net.IPAddr, error) {
		mu.Lock()
		calls++
		call := calls
		mu.Unlock()
		if call == 1 {
			return []net.IPAddr{{IP: net.ParseIP(approvedTestIP)}}, nil
		}
		return []net.IPAddr{{IP: net.ParseIP("10.0.0.9")}}, nil
	})
	dialer := &recordingDialer{target: server.addr}
	client, err := NewClient(approvedProfile(t, "odesa"), validLimits(),
		WithResolver(resolver), WithDialer(dialer), withRootCAs(server.roots))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	if _, err := client.Fetch(t.Context()); err != nil {
		t.Fatalf("Fetch error = %v", err)
	}
	mu.Lock()
	gotCalls := calls
	mu.Unlock()
	if gotCalls != 1 {
		t.Fatalf("resolver calls = %d, want 1", gotCalls)
	}
	dialCalls, addresses := dialer.snapshot()
	if dialCalls != 1 || len(addresses) != 1 || addresses[0] != approvedTestIP+":443" {
		t.Fatalf("dial calls=%d addresses=%v, want one validated dial", dialCalls, addresses)
	}
	if sniff := server.sniSnapshot(); len(sniff) != 1 || sniff[0] != "svitlo.day" {
		t.Fatalf("SNI = %v, want svitlo.day", sniff)
	}
}

func TestFetchRejectsUntrustedCertificateRetainingServerName(t *testing.T) {
	server := startTestServer(t, func(conn net.Conn, _ *bufio.Reader, _ string) {
		writeRawResponse(conn, htmlResponse("ok"))
	})
	dialer := &recordingDialer{target: server.addr}
	client, err := NewClient(approvedProfile(t, "mykolaiv"), validLimits(),
		WithResolver(&fixedResolver{addrs: []net.IPAddr{{IP: net.ParseIP(approvedTestIP)}}}),
		WithDialer(dialer),
	)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	_, err = client.Fetch(t.Context())
	if err == nil || !errors.Is(err, apperr.ErrSourceUnavailable) {
		t.Fatalf("Fetch error = %v, want source unavailable", err)
	}
	if strings.Contains(err.Error(), "svitlo.day") || strings.Contains(err.Error(), "/oblast/") {
		t.Fatalf("error discloses endpoint details: %q", err.Error())
	}
	if sniff := server.sniSnapshot(); len(sniff) != 1 || sniff[0] != "svitlo.day" {
		t.Fatalf("TLS SNI = %v, want svitlo.day", sniff)
	}
	if got := server.connectionCount(); got != 1 {
		t.Fatalf("server connections = %d, want 1", got)
	}
}

func TestFetchDialPhaseTimeoutAndNoRetry(t *testing.T) {
	dialer := &blockingDialer{}
	limits := validLimits()
	limits.DialTimeoutMS = 30
	client, err := NewClient(approvedProfile(t, "mykolaiv"), limits,
		WithResolver(&fixedResolver{addrs: []net.IPAddr{{IP: net.ParseIP(approvedTestIP)}}}),
		WithDialer(dialer),
	)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	start := time.Now()
	_, err = client.Fetch(t.Context())
	elapsed := time.Since(start)
	if err == nil || !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, apperr.ErrSourceUnavailable) {
		t.Fatalf("error = %v, want deadline exceeded source unavailable", err)
	}
	if elapsed > time.Second {
		t.Fatalf("dial timeout took %v", elapsed)
	}
	if dialer.callCount() != 1 {
		t.Fatalf("dial calls = %d, want 1", dialer.callCount())
	}
}

func TestFetchTLSPhaseTimeout(t *testing.T) {
	addr, stop := startStallListener(t)
	defer stop()
	limits := validLimits()
	limits.DialTimeoutMS = 1000
	limits.TLSTimeoutMS = 40
	limits.HeadersTimeoutMS = 1000
	limits.BodyTimeoutMS = 1000
	limits.TotalTimeoutMS = 2000
	dialer := &recordingDialer{target: addr}
	client, err := NewClient(approvedProfile(t, "mykolaiv"), limits,
		WithResolver(&fixedResolver{addrs: []net.IPAddr{{IP: net.ParseIP(approvedTestIP)}}}),
		WithDialer(dialer),
	)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	start := time.Now()
	_, err = client.Fetch(t.Context())
	if err == nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error = %v, want timeout", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("TLS timeout took %v", elapsed)
	}
}

func startStallListener(t *testing.T) (string, func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	var mu sync.Mutex
	var conns []net.Conn
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, conn)
			mu.Unlock()
		}
	}()
	stop := func() {
		_ = ln.Close()
		mu.Lock()
		for _, conn := range conns {
			_ = conn.Close()
		}
		mu.Unlock()
	}
	t.Cleanup(stop)
	return ln.Addr().String(), stop
}

func TestFetchHeadersPhaseTimeout(t *testing.T) {
	server := startTestServer(t, func(net.Conn, *bufio.Reader, string) {
		time.Sleep(300 * time.Millisecond)
	})
	limits := validLimits()
	limits.DialTimeoutMS = 1000
	limits.TLSTimeoutMS = 1000
	limits.HeadersTimeoutMS = 40
	limits.BodyTimeoutMS = 1000
	limits.TotalTimeoutMS = 2000
	client, _, _ := newTestClient(t, "mykolaiv", limits, server)
	start := time.Now()
	_, err := client.Fetch(t.Context())
	if err == nil || !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, apperr.ErrSourceUnavailable) {
		t.Fatalf("error = %v, want timeout", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("headers timeout took %v", elapsed)
	}
}

func TestFetchBodyPhaseTimeout(t *testing.T) {
	responseHead := "HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: 100\r\n\r\nhello"
	server := startTestServer(t, func(conn net.Conn, _ *bufio.Reader, _ string) {
		writeRawResponse(conn, responseHead)
		time.Sleep(300 * time.Millisecond)
	})
	limits := validLimits()
	limits.DialTimeoutMS = 1000
	limits.TLSTimeoutMS = 1000
	limits.HeadersTimeoutMS = 1000
	limits.BodyTimeoutMS = 40
	limits.TotalTimeoutMS = 2000
	client, _, _ := newTestClient(t, "mykolaiv", limits, server)
	start := time.Now()
	_, err := client.Fetch(t.Context())
	if err == nil || !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, apperr.ErrSourceUnavailable) {
		t.Fatalf("error = %v, want timeout", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("body timeout took %v", elapsed)
	}
}

func TestFetchTotalTimeoutBeatsPhaseMaxima(t *testing.T) {
	server := startTestServer(t, func(net.Conn, *bufio.Reader, string) {
		time.Sleep(300 * time.Millisecond)
	})
	limits := validLimits()
	limits.DialTimeoutMS = 1000
	limits.TLSTimeoutMS = 1000
	limits.HeadersTimeoutMS = 1000
	limits.BodyTimeoutMS = 1000
	limits.TotalTimeoutMS = 60
	client, _, _ := newTestClient(t, "mykolaiv", limits, server)
	start := time.Now()
	_, err := client.Fetch(t.Context())
	if err == nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error = %v, want total timeout", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("total timeout took %v", elapsed)
	}
}

func TestFetchCallerCancellation(t *testing.T) {
	server := startTestServer(t, func(net.Conn, *bufio.Reader, string) {
		time.Sleep(300 * time.Millisecond)
	})
	client, _, _ := newTestClient(t, "mykolaiv", validLimits(), server)
	ctx, cancel := context.WithCancel(t.Context())
	go func() {
		time.Sleep(20 * time.Millisecond)
		cancel()
	}()
	_, err := client.Fetch(ctx)
	if err == nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want canceled", err)
	}
	if strings.Contains(err.Error(), "svitlo.day") {
		t.Fatalf("cancellation error discloses endpoint: %q", err.Error())
	}
}

func TestFetchMapsCloseErrorsWithoutRawDetails(t *testing.T) {
	secret := "SECRET-CLOSE-DETAIL"
	rt := staticRoundTripper{resp: &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"text/html; charset=utf-8"}},
		Body:       closeErrorBody{err: errors.New(secret)},
	}}
	client, err := NewClient(approvedProfile(t, "mykolaiv"), validLimits(), WithRoundTripper(rt))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	_, err = client.Fetch(t.Context())
	if err == nil || !errors.Is(err, apperr.ErrSourceUnavailable) {
		t.Fatalf("error = %v, want source unavailable close error", err)
	}
	if strings.Contains(err.Error(), secret) || !strings.Contains(err.Error(), "close failed") {
		t.Fatalf("error = %q, want safe distinct close error", err.Error())
	}
}

func TestFetchSanitizesInjectedTransportAndContentDetails(t *testing.T) {
	secret := "SECRET-TOKEN-BODY-URL"
	client, err := NewClient(approvedProfile(t, "mykolaiv"), validLimits(),
		WithRoundTripper(errorRoundTripper{err: errors.New("GET https://svitlo.day/oblast/mykolaivska " + secret)}),
	)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	_, err = client.Fetch(t.Context())
	if err == nil || !errors.Is(err, apperr.ErrSourceUnavailable) {
		t.Fatalf("error = %v, want source unavailable", err)
	}
	if strings.Contains(err.Error(), secret) || strings.Contains(err.Error(), "svitlo.day") {
		t.Fatalf("error discloses raw transport detail: %q", err.Error())
	}

	response := "HTTP/1.1 200 OK\r\nContent-Type: text/SECRET-HEADER-MARKER\r\nContent-Length: 17\r\n\r\nSECRET-BODY-MARKER"
	_, err, _ = fetchWithResponse(t, response, nil)
	if err == nil || !errors.Is(err, apperr.ErrPayloadIncompatible) {
		t.Fatalf("error = %v, want payload incompatible", err)
	}
	if strings.Contains(err.Error(), "SECRET") || strings.Contains(err.Error(), "svitlo.day") || strings.Contains(err.Error(), "/oblast/") {
		t.Fatalf("error discloses content detail: %q", err.Error())
	}
}
