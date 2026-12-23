package live

import (
	"bufio"
	"errors"
	"net"
	"strings"
	"testing"

	"energy-mk/internal/apperr"
	"energy-mk/internal/svitloauth"
)

func staticResponseServer(t *testing.T, response string) *testServer {
	t.Helper()
	return startTestServer(t, func(conn net.Conn, _ *bufio.Reader, _ string) {
		writeRawResponse(conn, response)
	})
}

func fetchWithResponse(t *testing.T, response string, mutate func(*svitloauth.Limits)) (Result, error, *testServer) {
	t.Helper()
	server := staticResponseServer(t, response)
	limits := validLimits()
	if mutate != nil {
		mutate(&limits)
	}
	client, _, _ := newTestClient(t, "mykolaiv", limits, server)
	result, err := client.Fetch(t.Context())
	return result, err, server
}

func TestFetchAcceptsApprovedMediaTypes(t *testing.T) {
	tests := []string{
		"text/html; charset=utf-8",
		"text/html; charset=UTF-8",
		`text/html; charset="utf-8"`,
	}
	for _, contentType := range tests {
		t.Run(contentType, func(t *testing.T) {
			response := "HTTP/1.1 200 OK\r\nContent-Type: " + contentType + "\r\nContent-Length: 2\r\n\r\nok"
			result, err, server := fetchWithResponse(t, response, nil)
			if err != nil {
				t.Fatalf("Fetch error = %v", err)
			}
			if string(result.Body) != "ok" {
				t.Fatalf("Body = %q, want ok", result.Body)
			}
			if got := server.connectionCount(); got != 1 {
				t.Fatalf("connections = %d, want 1", got)
			}
		})
	}
}

func TestFetchAcceptsIdentityContentEncoding(t *testing.T) {
	response := "HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\nContent-Encoding: identity\r\nContent-Length: 2\r\n\r\nok"
	if _, err, _ := fetchWithResponse(t, response, nil); err != nil {
		t.Fatalf("Fetch error = %v", err)
	}
}

func TestFetchRejectsContentPolicyViolations(t *testing.T) {
	tests := []struct {
		name     string
		response string
		want     error
	}{
		{
			name:     "wrong media type",
			response: "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 2\r\n\r\n{}",
			want:     apperr.ErrPayloadIncompatible,
		},
		{
			name:     "missing content type",
			response: "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok",
			want:     apperr.ErrPayloadIncompatible,
		},
		{
			name:     "missing charset",
			response: "HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Length: 2\r\n\r\nok",
			want:     apperr.ErrPayloadIncompatible,
		},
		{
			name:     "wrong charset",
			response: "HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=windows-1251\r\nContent-Length: 2\r\n\r\nok",
			want:     apperr.ErrPayloadIncompatible,
		},
		{
			name:     "malformed charset",
			response: "HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=\r\nContent-Length: 2\r\n\r\nok",
			want:     apperr.ErrPayloadIncompatible,
		},
		{
			name:     "extra media parameter",
			response: "HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8; boundary=x\r\nContent-Length: 2\r\n\r\nok",
			want:     apperr.ErrPayloadIncompatible,
		},
		{
			name:     "gzip content encoding",
			response: "HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\nContent-Encoding: gzip\r\nContent-Length: 2\r\n\r\nok",
			want:     apperr.ErrPayloadIncompatible,
		},
		{
			name:     "br content encoding",
			response: "HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\nContent-Encoding: br\r\nContent-Length: 2\r\n\r\nok",
			want:     apperr.ErrPayloadIncompatible,
		},
		{
			name:     "duplicate content type",
			response: "HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: 2\r\n\r\nok",
			want:     apperr.ErrPayloadIncompatible,
		},
		{
			name:     "gzip transfer encoding",
			response: "HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\nTransfer-Encoding: gzip\r\n\r\nok",
			want:     apperr.ErrPayloadIncompatible,
		},
		{
			name:     "conflicting transfer encoding and length",
			response: "HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\nTransfer-Encoding: chunked\r\nContent-Length: 2\r\n\r\n0\r\n\r\n",
			want:     apperr.ErrPayloadIncompatible,
		},
		{
			name:     "invalid utf8 body",
			response: "HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: 2\r\n\r\n\xff\xfe",
			want:     apperr.ErrPayloadIncompatible,
		},
		{
			name:     "malformed status line",
			response: "NOTHTTP 200 OK\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: 2\r\n\r\nok",
			want:     apperr.ErrPayloadIncompatible,
		},
		{
			name:     "obs fold header",
			response: "HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\n folded\r\nContent-Length: 2\r\n\r\nok",
			want:     apperr.ErrPayloadIncompatible,
		},
		{
			name:     "http error status",
			response: "HTTP/1.1 503 Service Unavailable\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: 2\r\n\r\nok",
			want:     apperr.ErrSourceUnavailable,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			result, err, server := fetchWithResponse(t, tc.response, nil)
			if err == nil {
				t.Fatalf("Fetch succeeded, want rejection")
			}
			if !errors.Is(err, tc.want) {
				t.Fatalf("error = %v, want errors.Is(%v)", err, tc.want)
			}
			if len(result.Body) != 0 || result.Bytes != 0 || result.StatusCode != 0 || !result.FetchedAt.IsZero() {
				t.Fatalf("result = %+v, want zero result on error", result)
			}
			if got := server.connectionCount(); got != 1 {
				t.Fatalf("connections = %d, want no internal retry (1)", got)
			}
		})
	}
}

func TestFetchRejectsRedirectWithoutContactingTarget(t *testing.T) {
	target := startCountingListener(t)
	response := "HTTP/1.1 302 Found\r\nLocation: http://" + target.addr + "/evil\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: 0\r\n\r\n"
	result, err, server := fetchWithResponse(t, response, nil)
	if err == nil || !errors.Is(err, apperr.ErrSourceUnavailable) {
		t.Fatalf("error = %v, want source unavailable", err)
	}
	if !errors.Is(err, apperr.ErrSourceUnavailable) || result.StatusCode != 0 {
		t.Fatalf("result = %+v, want zero result", result)
	}
	if got := target.count(); got != 0 {
		t.Fatalf("redirect target accepted %d connections, want 0", got)
	}
	if got := server.connectionCount(); got != 1 {
		t.Fatalf("origin connections = %d, want 1", got)
	}
}

func TestFetchEnforcesHeaderByteCap(t *testing.T) {
	t.Run("narrowed cap", func(t *testing.T) {
		response := "HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\nX-Fill: " + strings.Repeat("a", 200) + "\r\nContent-Length: 2\r\n\r\nok"
		_, err, _ := fetchWithResponse(t, response, func(l *svitloauth.Limits) {
			l.MaxResponseHeaderBytes = 120
		})
		if err == nil || !errors.Is(err, apperr.ErrPayloadIncompatible) {
			t.Fatalf("error = %v, want payload incompatible header cap", err)
		}
	})
	t.Run("hard 32 KiB ceiling", func(t *testing.T) {
		response := "HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\nX-Fill: " + strings.Repeat("b", 33*1024) + "\r\nContent-Length: 2\r\n\r\nok"
		_, err, _ := fetchWithResponse(t, response, nil)
		if err == nil || !errors.Is(err, apperr.ErrPayloadIncompatible) {
			t.Fatalf("error = %v, want payload incompatible header cap", err)
		}
	})
}

func TestFetchEnforcesHeaderFieldCap(t *testing.T) {
	headerLines := func(count int) string {
		var b strings.Builder
		b.WriteString("HTTP/1.1 200 OK\r\n")
		b.WriteString("Content-Type: text/html; charset=utf-8\r\n")
		b.WriteString("Content-Length: 2\r\n")
		for i := 0; i < count-2; i++ {
			b.WriteString("X-Field-")
			b.WriteString(itoa(i))
			b.WriteString(": v\r\n")
		}
		b.WriteString("\r\nok")
		return b.String()
	}
	t.Run("exact hard ceiling accepted", func(t *testing.T) {
		if _, err, _ := fetchWithResponse(t, headerLines(64), nil); err != nil {
			t.Fatalf("64 header fields rejected: %v", err)
		}
	})
	t.Run("over hard 64 fields rejected", func(t *testing.T) {
		_, err, _ := fetchWithResponse(t, headerLines(65), nil)
		if err == nil || !errors.Is(err, apperr.ErrPayloadIncompatible) {
			t.Fatalf("error = %v, want payload incompatible field cap", err)
		}
	})
	t.Run("narrowed field cap rejected", func(t *testing.T) {
		_, err, _ := fetchWithResponse(t, headerLines(4), func(l *svitloauth.Limits) {
			l.MaxResponseHeaderFields = 3
		})
		if err == nil || !errors.Is(err, apperr.ErrPayloadIncompatible) {
			t.Fatalf("error = %v, want payload incompatible field cap", err)
		}
	})
}

func TestFetchEnforcesBodyCap(t *testing.T) {
	t.Run("narrowed cap accepts exact size", func(t *testing.T) {
		response := "HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: 10\r\n\r\n0123456789"
		result, err, _ := fetchWithResponse(t, response, func(l *svitloauth.Limits) { l.BodyCapBytes = 10 })
		if err != nil {
			t.Fatalf("Fetch error = %v", err)
		}
		if string(result.Body) != "0123456789" {
			t.Fatalf("Body = %q", result.Body)
		}
	})
	t.Run("narrowed cap rejects content length over cap", func(t *testing.T) {
		response := "HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: 11\r\n\r\n0123456789X"
		_, err, _ := fetchWithResponse(t, response, func(l *svitloauth.Limits) { l.BodyCapBytes = 10 })
		if err == nil || !errors.Is(err, apperr.ErrPayloadIncompatible) {
			t.Fatalf("error = %v, want payload incompatible body cap", err)
		}
	})
	t.Run("narrowed cap rejects streaming body over cap", func(t *testing.T) {
		response := "HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\n\r\n0123456789X"
		_, err, _ := fetchWithResponse(t, response, func(l *svitloauth.Limits) { l.BodyCapBytes = 10 })
		if err == nil || !errors.Is(err, apperr.ErrPayloadIncompatible) {
			t.Fatalf("error = %v, want payload incompatible body cap", err)
		}
	})
	t.Run("hard 2 MiB ceiling", func(t *testing.T) {
		response := "HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: " + itoa(svitloauth.MaxBodyCapBytes+1) + "\r\n\r\n"
		_, err, _ := fetchWithResponse(t, response, nil)
		if err == nil || !errors.Is(err, apperr.ErrPayloadIncompatible) {
			t.Fatalf("error = %v, want payload incompatible body cap", err)
		}
	})
}

func TestFetchRejectsPartialBody(t *testing.T) {
	response := "HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: 100\r\n\r\npartial"
	result, err, _ := fetchWithResponse(t, response, nil)
	if err == nil || !errors.Is(err, apperr.ErrSourceUnavailable) {
		t.Fatalf("error = %v, want source unavailable", err)
	}
	if len(result.Body) != 0 {
		t.Fatalf("returned partial body %q", result.Body)
	}
}

func TestFetchSupportsChunkedIdentityBody(t *testing.T) {
	response := "HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n"
	result, err, _ := fetchWithResponse(t, response, nil)
	if err != nil {
		t.Fatalf("Fetch error = %v", err)
	}
	if string(result.Body) != "hello world" {
		t.Fatalf("Body = %q, want hello world", result.Body)
	}
}
