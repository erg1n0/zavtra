package live

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"net/netip"
	"strconv"
	"strings"
	"sync"
	"time"
)

type secureTransport struct {
	endpoint  endpoint
	limits    effectiveLimits
	resolver  Resolver
	dialer    Dialer
	tlsConfig *tls.Config
}

func newSecureTransport(c *Client) *secureTransport {
	return &secureTransport{
		endpoint: c.endpoint,
		limits:   c.limits,
		resolver: c.resolver,
		dialer:   c.dialer,
		tlsConfig: &tls.Config{
			ServerName: c.endpoint.host,
			MinVersion: tls.VersionTLS12,
			RootCAs:    c.roots,
			NextProtos: []string{"http/1.1"},
		},
	}
}

func (t *secureTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if err := t.validateRequest(req); err != nil {
		return nil, err
	}
	ctx := req.Context()

	dialCtx, dialCancel := context.WithTimeout(ctx, t.limits.dialTimeout)
	addrs, err := lookupOnce(dialCtx, t.resolver, t.endpoint.host)
	if err != nil {
		phaseErr := dialCtx.Err()
		dialCancel()
		return nil, classifyPhaseFailure(ctx, phaseErr, err)
	}
	if len(addrs) == 0 {
		dialCancel()
		return nil, errAddressRejected
	}
	var dialIP net.IP
	for _, addr := range addrs {
		if addr.Zone != "" || !isGlobalIP(addr.IP) {
			dialCancel()
			return nil, errAddressRejected
		}
		if dialIP == nil {
			if v4 := addr.IP.To4(); v4 != nil {
				dialIP = append(net.IP(nil), v4...)
			} else {
				dialIP = append(net.IP(nil), addr.IP...)
			}
		}
	}
	address := net.JoinHostPort(dialIP.String(), t.endpoint.port)
	conn, err := dialOnce(dialCtx, t.dialer, "tcp", address)
	if err != nil {
		phaseErr := dialCtx.Err()
		dialCancel()
		if conn != nil {
			_ = conn.Close()
		}
		return nil, classifyPhaseFailure(ctx, phaseErr, err)
	}
	phaseErr := dialCtx.Err()
	dialCancel()
	if phaseErr != nil || conn == nil {
		if conn != nil {
			_ = conn.Close()
		}
		if phaseErr != nil {
			return nil, classifyPhaseFailure(ctx, phaseErr, phaseErr)
		}
		return nil, errSourceUnavailable
	}

	stopWatch := context.AfterFunc(ctx, func() { _ = conn.Close() })

	tlsCtx, tlsCancel := context.WithTimeout(ctx, t.limits.tlsTimeout)
	if deadline, ok := tlsCtx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}
	tlsConn := tls.Client(conn, t.tlsConfig.Clone())
	handshakeErr := tlsConn.HandshakeContext(tlsCtx)
	phaseErr = tlsCtx.Err()
	tlsCancel()
	if handshakeErr != nil {
		stopWatch()
		_ = tlsConn.Close()
		return nil, classifyPhaseFailure(ctx, phaseErr, handshakeErr)
	}
	_ = tlsConn.SetDeadline(time.Time{})

	headersCtx, headersCancel := context.WithTimeout(ctx, t.limits.headersTimeout)
	if deadline, ok := headersCtx.Deadline(); ok {
		_ = tlsConn.SetDeadline(deadline)
	}
	if _, err := io.WriteString(tlsConn, buildRequest(t.endpoint)); err != nil {
		phaseErr = headersCtx.Err()
		headersCancel()
		stopWatch()
		_ = tlsConn.Close()
		return nil, classifyPhaseFailure(ctx, phaseErr, err)
	}
	br := bufio.NewReaderSize(tlsConn, 4096)
	head, err := readResponseHeaders(br, t.limits.headerBytes, t.limits.headerFields)
	phaseErr = headersCtx.Err()
	headersCancel()
	if err != nil {
		stopWatch()
		_ = tlsConn.Close()
		return nil, classifyPhaseFailure(ctx, phaseErr, err)
	}

	chunked, contentLength, err := responseFraming(head.headers, t.limits.bodyCap)
	if err != nil {
		stopWatch()
		_ = tlsConn.Close()
		return nil, err
	}

	bodyDeadline := time.Now().Add(t.limits.bodyTimeout)
	if deadline, ok := ctx.Deadline(); ok && deadline.Before(bodyDeadline) {
		bodyDeadline = deadline
	}
	_ = tlsConn.SetReadDeadline(bodyDeadline)

	var src io.Reader = br
	if chunked {
		src = httputil.NewChunkedReader(br)
	}
	remaining := int64(0)
	if contentLength >= 0 {
		remaining = contentLength
	}
	body := &responseBody{
		src:           src,
		conn:          tlsConn,
		stop:          stopWatch,
		cap:           t.limits.bodyCap,
		contentLength: contentLength,
		remaining:     remaining,
		chunked:       chunked,
	}
	state := tlsConn.ConnectionState()
	var transferEncoding []string
	if chunked {
		transferEncoding = []string{"chunked"}
	}
	return &http.Response{
		Status:           head.statusLine,
		StatusCode:       head.code,
		Proto:            head.proto,
		ProtoMajor:       head.major,
		ProtoMinor:       head.minor,
		Header:           head.headers.toHeader(),
		Body:             body,
		ContentLength:    contentLength,
		TransferEncoding: transferEncoding,
		Close:            true,
		Request:          req,
		TLS:              &state,
	}, nil
}

func (t *secureTransport) validateRequest(req *http.Request) error {
	if req == nil || req.Method != http.MethodGet || req.URL == nil {
		return errEndpointRejected
	}
	u := req.URL
	if u.Scheme != "https" || u.Host != t.endpoint.host || u.Hostname() != t.endpoint.host || u.Port() != "" ||
		u.User != nil || u.RawQuery != "" || u.ForceQuery ||
		u.Fragment != "" || u.RawFragment != "" || u.RawPath != "" ||
		u.Path != t.endpoint.path {
		return errEndpointRejected
	}
	return nil
}

func classifyPhaseFailure(parent context.Context, phaseErr error, err error) error {
	if parent != nil {
		if errors.Is(parent.Err(), context.Canceled) {
			return errCanceled
		}
		if errors.Is(parent.Err(), context.DeadlineExceeded) {
			return errTimeout
		}
	}
	if phaseErr != nil {
		if errors.Is(phaseErr, context.Canceled) {
			return errCanceled
		}
		if errors.Is(phaseErr, context.DeadlineExceeded) {
			return errTimeout
		}
	}
	return sanitizeFailure(err, errSourceUnavailable)
}

func lookupOnce(ctx context.Context, resolver Resolver, host string) ([]net.IPAddr, error) {
	type result struct {
		addrs []net.IPAddr
		err   error
	}
	ch := make(chan result, 1)
	go func() {
		addrs, err := resolver.LookupIPAddr(ctx, host)
		ch <- result{addrs: addrs, err: err}
	}()
	select {
	case res := <-ch:
		return res.addrs, res.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func dialOnce(ctx context.Context, dialer Dialer, network, address string) (net.Conn, error) {
	type result struct {
		conn net.Conn
		err  error
	}
	ch := make(chan result, 1)
	go func() {
		conn, err := dialer.DialContext(ctx, network, address)
		ch <- result{conn: conn, err: err}
	}()
	select {
	case res := <-ch:
		return res.conn, res.err
	case <-ctx.Done():
		go func() {
			res := <-ch
			if res.conn != nil {
				_ = res.conn.Close()
			}
		}()
		return nil, ctx.Err()
	}
}

func buildRequest(ep endpoint) string {
	return "GET " + ep.path + " HTTP/1.1\r\n" +
		"Host: " + ep.host + "\r\n" +
		"User-Agent: energy-mk-svitlo-fallback/1\r\n" +
		"Accept: text/html\r\n" +
		"Accept-Encoding: identity\r\n" +
		"Connection: close\r\n\r\n"
}

type headerField struct {
	name  string
	value string
}

type headerList []headerField

func (h headerList) values(name string) []string {
	var out []string
	for _, field := range h {
		if strings.EqualFold(field.name, name) {
			out = append(out, field.value)
		}
	}
	return out
}

func (h headerList) toHeader() http.Header {
	out := make(http.Header, len(h))
	for _, field := range h {
		out.Add(field.name, field.value)
	}
	return out
}

type responseHead struct {
	statusLine string
	proto      string
	major      int
	minor      int
	code       int
	headers    headerList
}

func readResponseHeaders(br *bufio.Reader, maxBytes, maxFields int) (responseHead, error) {
	head := responseHead{}
	budget := maxBytes
	line, err := readHeaderLine(br, &budget)
	if err != nil {
		return head, err
	}
	proto, rest, ok := strings.Cut(line, " ")
	if !ok {
		return responseHead{}, errMalformedResponse
	}
	switch proto {
	case "HTTP/1.1":
		head.proto, head.major, head.minor = "HTTP/1.1", 1, 1
	case "HTTP/1.0":
		head.proto, head.major, head.minor = "HTTP/1.0", 1, 0
	default:
		return responseHead{}, errMalformedResponse
	}
	codeText, reason, _ := strings.Cut(rest, " ")
	if len(codeText) != 3 || !allDigits(codeText) {
		return responseHead{}, errMalformedResponse
	}
	code, convErr := strconv.Atoi(codeText)
	if convErr != nil || code < 100 || code > 599 {
		return responseHead{}, errMalformedResponse
	}
	if strings.ContainsAny(reason, "\x00\r\n") {
		return responseHead{}, errMalformedResponse
	}
	head.statusLine = strings.TrimSpace(proto + " " + codeText + " " + reason)
	head.code = code
	fields := 0
	for {
		line, err := readHeaderLine(br, &budget)
		if err != nil {
			return responseHead{}, err
		}
		if line == "" {
			break
		}
		if line[0] == ' ' || line[0] == '\t' {
			return responseHead{}, errMalformedResponse
		}
		fields++
		if fields > maxFields {
			return responseHead{}, errHeaderFields
		}
		idx := strings.IndexByte(line, ':')
		if idx <= 0 {
			return responseHead{}, errMalformedResponse
		}
		name := line[:idx]
		value := strings.Trim(line[idx+1:], " \t")
		if !validHeaderName(name) || strings.ContainsAny(value, "\x00\r\n") {
			return responseHead{}, errMalformedResponse
		}
		head.headers = append(head.headers, headerField{name: name, value: value})
	}
	return head, nil
}

func readHeaderLine(br *bufio.Reader, budget *int) (string, error) {
	if *budget <= 0 {
		return "", errHeaderBytes
	}
	line := make([]byte, 0, 64)
	for {
		b, err := br.ReadByte()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return "", errSourceUnavailable
			}
			return "", err
		}
		*budget = *budget - 1
		if *budget < 0 {
			return "", errHeaderBytes
		}
		if b == '\n' {
			if n := len(line); n > 0 && line[n-1] == '\r' {
				line = line[:n-1]
			}
			return string(line), nil
		}
		if len(line) >= 64*1024 {
			return "", errHeaderBytes
		}
		line = append(line, b)
	}
}

func responseFraming(headers headerList, bodyCap int) (chunked bool, contentLength int64, err error) {
	transferEncodings := headers.values("Transfer-Encoding")
	contentLengths := headers.values("Content-Length")
	if len(transferEncodings) > 0 && len(contentLengths) > 0 {
		return false, -1, errMalformedResponse
	}
	if len(transferEncodings) > 0 {
		if len(transferEncodings) != 1 {
			return false, -1, errMalformedResponse
		}
		tokens := strings.Split(transferEncodings[0], ",")
		if len(tokens) != 1 || !strings.EqualFold(strings.TrimSpace(tokens[0]), "chunked") {
			return false, -1, errEncoding
		}
		return true, -1, nil
	}
	if len(contentLengths) > 0 {
		if len(contentLengths) != 1 {
			return false, -1, errMalformedResponse
		}
		text := strings.TrimSpace(contentLengths[0])
		if !allDigits(text) {
			return false, -1, errMalformedResponse
		}
		n, parseErr := strconv.ParseUint(text, 10, 63)
		if parseErr != nil {
			return false, -1, errMalformedResponse
		}
		if n > uint64(bodyCap) {
			return false, -1, errBodyTooLarge
		}
		return false, int64(n), nil
	}
	return false, -1, nil
}

func validHeaderName(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') {
			continue
		}
		switch c {
		case '!', '#', '$', '%', '&', '\'', '*', '+', '-', '.', '^', '_', '`', '|', '~':
			continue
		}
		return false
	}
	return true
}

func allDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

type responseBody struct {
	src           io.Reader
	conn          net.Conn
	stop          func() bool
	cap           int
	contentLength int64
	chunked       bool

	read      int
	remaining int64
	done      bool

	closeOnce sync.Once
	closeErr  error
}

func (b *responseBody) Read(p []byte) (int, error) {
	if b.done {
		return 0, io.EOF
	}
	if b.contentLength >= 0 && b.remaining == 0 {
		b.done = true
		return 0, io.EOF
	}
	maxRead := len(p)
	capBudget := b.cap - b.read + 1
	if capBudget < maxRead {
		maxRead = capBudget
	}
	if b.contentLength >= 0 && int64(maxRead) > b.remaining {
		maxRead = int(b.remaining)
	}
	if maxRead <= 0 {
		return 0, errBodyTooLarge
	}
	if len(p) == 0 {
		return 0, nil
	}
	n, err := b.src.Read(p[:maxRead])
	if n > 0 {
		b.read += n
		if b.contentLength >= 0 {
			b.remaining -= int64(n)
		}
		if b.read > b.cap {
			return 0, errBodyTooLarge
		}
	}
	if err != nil {
		if errors.Is(err, io.EOF) {
			if b.contentLength >= 0 && b.remaining > 0 {
				return 0, errSourceUnavailable
			}
			b.done = true
			return n, nil
		}
		if b.chunked {
			var netErr net.Error
			if !errors.As(err, &netErr) || !netErr.Timeout() {
				if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
					return n, errMalformedResponse
				}
			}
		}
		return n, err
	}
	if b.contentLength >= 0 && b.remaining == 0 {
		b.done = true
	}
	return n, nil
}

func (b *responseBody) Close() error {
	b.closeOnce.Do(func() {
		if b.stop != nil {
			b.stop()
		}
		b.closeErr = b.conn.Close()
	})
	return b.closeErr
}

var nonGlobalPrefixes = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("10.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("127.0.0.0/8"),
	netip.MustParsePrefix("169.254.0.0/16"),
	netip.MustParsePrefix("172.16.0.0/12"),
	netip.MustParsePrefix("192.0.0.0/24"),
	netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("192.88.99.0/24"),
	netip.MustParsePrefix("192.168.0.0/16"),
	netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("198.51.100.0/24"),
	netip.MustParsePrefix("203.0.113.0/24"),
	netip.MustParsePrefix("224.0.0.0/4"),
	netip.MustParsePrefix("240.0.0.0/4"),
	netip.MustParsePrefix("255.255.255.255/32"),
	netip.MustParsePrefix("::/128"),
	netip.MustParsePrefix("::1/128"),
	netip.MustParsePrefix("::ffff:0:0/96"),
	netip.MustParsePrefix("64:ff9b::/96"),
	netip.MustParsePrefix("100::/64"),
	netip.MustParsePrefix("2001:db8::/32"),
	netip.MustParsePrefix("2001:10::/28"),
	netip.MustParsePrefix("2001:20::/28"),
	netip.MustParsePrefix("fc00::/7"),
	netip.MustParsePrefix("fe80::/10"),
	netip.MustParsePrefix("ff00::/8"),
}

func isGlobalIP(ip net.IP) bool {
	if ip == nil {
		return false
	}
	var addr netip.Addr
	var ok bool
	if v4 := ip.To4(); v4 != nil {
		addr, ok = netip.AddrFromSlice(v4)
	} else {
		addr, ok = netip.AddrFromSlice(ip)
	}
	if !ok || !addr.IsValid() || addr.Zone() != "" {
		return false
	}
	addr = addr.Unmap()
	if !addr.IsGlobalUnicast() ||
		addr.IsPrivate() ||
		addr.IsLoopback() ||
		addr.IsLinkLocalUnicast() ||
		addr.IsLinkLocalMulticast() ||
		addr.IsInterfaceLocalMulticast() ||
		addr.IsMulticast() ||
		addr.IsUnspecified() {
		return false
	}
	for _, prefix := range nonGlobalPrefixes {
		if prefix.Contains(addr) {
			return false
		}
	}
	return true
}
