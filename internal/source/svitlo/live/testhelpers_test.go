package live

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/svitloauth"
)

type fixedResolver struct {
	mu    sync.Mutex
	addrs []net.IPAddr
	err   error
	calls int
	hosts []string
}

func (r *fixedResolver) LookupIPAddr(_ context.Context, host string) ([]net.IPAddr, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls++
	r.hosts = append(r.hosts, host)
	if r.err != nil {
		return nil, r.err
	}
	return append([]net.IPAddr(nil), r.addrs...), nil
}

func (r *fixedResolver) snapshot() (calls int, hosts []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls, append([]string(nil), r.hosts...)
}

type recordingDialer struct {
	target string

	mu        sync.Mutex
	calls     int
	addresses []string
	networks  []string
}

func (d *recordingDialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	d.mu.Lock()
	d.calls++
	d.addresses = append(d.addresses, address)
	d.networks = append(d.networks, network)
	d.mu.Unlock()
	return (&net.Dialer{}).DialContext(ctx, network, d.target)
}

func (d *recordingDialer) snapshot() (calls int, addresses []string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.calls, append([]string(nil), d.addresses...)
}

type testServer struct {
	t         *testing.T
	listener  net.Listener
	addr      string
	roots     *x509.CertPool
	closed    chan struct{}
	closeOnce sync.Once
	wg        sync.WaitGroup

	mu          sync.Mutex
	connections int
	requests    []string
	snis        []string
	active      []net.Conn
}

func startTestServer(t *testing.T, handler func(conn net.Conn, br *bufio.Reader, req string)) *testServer {
	t.Helper()
	cert, roots := newTestCert(t, "svitlo.day")
	s := &testServer{t: t, roots: roots, closed: make(chan struct{})}
	tlsConfig := &tls.Config{
		Certificates: []tls.Certificate{cert},
		GetConfigForClient: func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			s.mu.Lock()
			s.snis = append(s.snis, hello.ServerName)
			s.mu.Unlock()
			return nil, nil
		},
	}
	listener, err := tls.Listen("tcp", "127.0.0.1:0", tlsConfig)
	if err != nil {
		t.Fatalf("tls.Listen: %v", err)
	}
	s.listener = listener
	s.addr = listener.Addr().String()
	s.wg.Add(1)
	go s.acceptLoop(handler)
	t.Cleanup(s.close)
	return s
}

func (s *testServer) acceptLoop(handler func(net.Conn, *bufio.Reader, string)) {
	defer s.wg.Done()
	for {
		conn, err := s.listener.Accept()
		if err != nil {
			select {
			case <-s.closed:
				return
			default:
				continue
			}
		}
		s.mu.Lock()
		s.connections++
		s.active = append(s.active, conn)
		s.mu.Unlock()
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			defer conn.Close()
			br := bufio.NewReader(conn)
			req, err := readHTTPRequest(br)
			if err != nil {
				if errors.Is(err, io.EOF) {
					return
				}
				return
			}
			s.mu.Lock()
			s.requests = append(s.requests, req)
			s.mu.Unlock()
			handler(conn, br, req)
		}()
	}
}

func (s *testServer) close() {
	s.closeOnce.Do(func() {
		close(s.closed)
		_ = s.listener.Close()
		s.mu.Lock()
		for _, conn := range s.active {
			_ = conn.Close()
		}
		s.mu.Unlock()
	})
	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		s.t.Errorf("test server handlers did not stop in time")
	}
}

func (s *testServer) connectionCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.connections
}

func (s *testServer) requestSnapshot() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.requests...)
}

func (s *testServer) sniSnapshot() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.snis...)
}

func readHTTPRequest(br *bufio.Reader) (string, error) {
	var b strings.Builder
	for {
		line, err := br.ReadString('\n')
		if line != "" {
			b.WriteString(line)
		}
		if err != nil {
			return "", err
		}
		if line == "\r\n" || line == "\n" {
			return b.String(), nil
		}
		if b.Len() > 64*1024 {
			return "", errors.New("request too large")
		}
	}
}

func writeRawResponse(conn net.Conn, response string) {
	_, _ = io.WriteString(conn, response)
}

func htmlResponse(body string) string {
	return "HTTP/1.1 200 OK\r\n" +
		"Content-Type: text/html; charset=utf-8\r\n" +
		"Content-Length: " + itoa(len(body)) + "\r\n" +
		"\r\n" + body
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var digits [20]byte
	i := len(digits)
	for n > 0 {
		i--
		digits[i] = byte('0' + n%10)
		n /= 10
	}
	return string(digits[i:])
}

func newTestCert(t *testing.T, dnsName string) (tls.Certificate, *x509.CertPool) {
	t.Helper()
	now := time.Now().UTC()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate CA key: %v", err)
	}
	caTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "svitlo live test CA"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create CA cert: %v", err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatalf("parse CA cert: %v", err)
	}
	serverKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate server key: %v", err)
	}
	serverTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: dnsName},
		DNSNames:     []string{dnsName},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	serverDER, err := x509.CreateCertificate(rand.Reader, serverTemplate, caCert, &serverKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create server cert: %v", err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: serverDER})
	keyDER, err := x509.MarshalECPrivateKey(serverKey)
	if err != nil {
		t.Fatalf("marshal server key: %v", err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatalf("X509KeyPair: %v", err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(caCert)
	return cert, pool
}

func withRootCAs(pool *x509.CertPool) Option {
	return func(c *Client) { c.roots = pool }
}

const approvedTestIP = "93.184.216.34"

func newTestClient(t *testing.T, profileID string, limits svitloauth.Limits, server *testServer, extra ...Option) (*Client, *fixedResolver, *recordingDialer) {
	t.Helper()
	resolver := &fixedResolver{addrs: []net.IPAddr{{IP: net.ParseIP(approvedTestIP)}}}
	dialer := &recordingDialer{target: server.addr}
	opts := []Option{
		WithResolver(resolver),
		WithDialer(dialer),
		withRootCAs(server.roots),
	}
	opts = append(opts, extra...)
	client, err := NewClient(approvedProfile(t, profileID), limits, opts...)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	return client, resolver, dialer
}
