package auth

import (
	"fmt"
	"net"
	"net/http"
	"strings"
)

// TransportMode mirrors the supported console access paths.
type TransportMode string

const (
	// TransportProxy trusts an https assertion from a configured TLS proxy.
	TransportProxy TransportMode = "proxy"
	// TransportLoopback serves only loopback peers, reached via a local tunnel.
	TransportLoopback TransportMode = "loopback"
)

// ErrTransportRejected is returned as an HTTP status, never as a page body.
var ErrTransportRejected = fmt.Errorf("console transport is not permitted")

// TransportConfig describes the configured access path.
type TransportConfig struct {
	Mode              TransportMode
	TrustedProxyCIDRs []string
}

// Transport enforces the console access policy.
type Transport struct {
	mode    TransportMode
	trusted []*net.IPNet
}

// NewTransport validates the policy. Proxy mode requires at least one trusted
// CIDR; an empty list would let any peer assert the forwarded scheme.
func NewTransport(cfg TransportConfig) (*Transport, error) {
	switch cfg.Mode {
	case TransportProxy:
		if len(cfg.TrustedProxyCIDRs) == 0 {
			return nil, fmt.Errorf("proxy transport requires ENERGYMK_TRUSTED_PROXY_CIDR")
		}
		trusted := make([]*net.IPNet, 0, len(cfg.TrustedProxyCIDRs))
		for _, cidr := range cfg.TrustedProxyCIDRs {
			cidr = strings.TrimSpace(cidr)
			if cidr == "" {
				continue
			}
			_, network, err := net.ParseCIDR(cidr)
			if err != nil {
				return nil, fmt.Errorf("invalid trusted proxy cidr %q: %w", cidr, err)
			}
			trusted = append(trusted, network)
		}
		if len(trusted) == 0 {
			return nil, fmt.Errorf("proxy transport requires ENERGYMK_TRUSTED_PROXY_CIDR")
		}
		return &Transport{mode: TransportProxy, trusted: trusted}, nil
	case TransportLoopback:
		return &Transport{mode: TransportLoopback}, nil
	default:
		return nil, fmt.Errorf("unsupported console transport %q", cfg.Mode)
	}
}

// Middleware refuses any request that did not arrive over a supported secure
// path: a trusted proxy asserting https, or a loopback peer. A remote plaintext
// request is rejected before any handler or session is served.
func (t *Transport) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		peer := remoteIP(r)
		if peer == nil {
			http.Error(w, "misdirected request", http.StatusMisdirectedRequest)
			return
		}
		switch t.mode {
		case TransportLoopback:
			if !peer.IsLoopback() {
				http.Error(w, "misdirected request", http.StatusMisdirectedRequest)
				return
			}
		case TransportProxy:
			if !t.trustedPeer(peer) {
				http.Error(w, "misdirected request", http.StatusMisdirectedRequest)
				return
			}
			if !strings.EqualFold(strings.TrimSpace(r.Header.Get("X-Forwarded-Proto")), "https") {
				http.Error(w, "misdirected request", http.StatusMisdirectedRequest)
				return
			}
		default:
			http.Error(w, "misdirected request", http.StatusMisdirectedRequest)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (t *Transport) trustedPeer(ip net.IP) bool {
	for _, network := range t.trusted {
		if network.Contains(ip) {
			return true
		}
	}
	return false
}

func remoteIP(r *http.Request) net.IP {
	host, _, err := net.SplitHostPort(strings.TrimSpace(r.RemoteAddr))
	if err != nil {
		host = strings.TrimSpace(r.RemoteAddr)
	}
	return net.ParseIP(strings.Trim(host, "[]"))
}
