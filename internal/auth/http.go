package auth

import (
	"context"
	"net/http"
	"strings"
	"time"
)

// Session cookie and CSRF field names shared with the admin console.
const (
	// SessionCookieName is host-prefixed: browsers only accept it over HTTPS,
	// with Path=/, and without a Domain attribute.
	SessionCookieName = "__Host-energy_admin"
	CSRFHeader        = "X-CSRF-Token"
	CSRFPostField     = "csrf_token"
	LoginPath         = "/admin/login"
)

type sessionContextKey struct{}

// SetSessionCookie writes the session cookie with every protection applied.
// Secure is unconditional: no transport mode weakens it.
func (s *Service) SetSessionCookie(w http.ResponseWriter, token string, expires time.Time) {
	http.SetCookie(w, &http.Cookie{
		Name:     SessionCookieName,
		Value:    token,
		Path:     "/",
		Secure:   true,
		HttpOnly: true,
		SameSite: http.SameSiteLaxMode,
		Expires:  expires.UTC(),
		MaxAge:   int(time.Until(expires).Seconds()),
	})
}

// ClearSessionCookie expires the cookie. Attributes mirror SetSessionCookie so
// browsers replace the stored value.
func (s *Service) ClearSessionCookie(w http.ResponseWriter) {
	http.SetCookie(w, &http.Cookie{
		Name:     SessionCookieName,
		Value:    "",
		Path:     "/",
		Secure:   true,
		HttpOnly: true,
		SameSite: http.SameSiteLaxMode,
		Expires:  time.Unix(1, 0).UTC(),
		MaxAge:   -1,
	})
}

// SessionCookie returns the raw session token presented by r.
func SessionCookie(r *http.Request) string {
	cookie, err := r.Cookie(SessionCookieName)
	if err != nil {
		return ""
	}
	return cookie.Value
}

// RequireSession rejects unauthenticated requests before any handler data is
// produced. Navigations are redirected to the login page; other requests get a
// generic 403 without administrative data.
func (s *Service) RequireSession(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		session, err := s.ValidateSession(r.Context(), SessionCookie(r))
		if err != nil {
			if r.Method == http.MethodGet || r.Method == http.MethodHead {
				s.ClearSessionCookie(w)
				http.Redirect(w, r, LoginPath, http.StatusSeeOther)
				return
			}
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r.WithContext(WithSession(r.Context(), session)))
	})
}

// RequireCSRF rejects state-changing requests without the session's CSRF token.
// It must run after RequireSession.
func (s *Service) RequireCSRF(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet || r.Method == http.MethodHead || r.Method == http.MethodOptions {
			next.ServeHTTP(w, r)
			return
		}
		session, ok := SessionFromContext(r.Context())
		if !ok {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		presented := r.Header.Get(CSRFHeader)
		if presented == "" {
			presented = r.PostFormValue(CSRFPostField)
		}
		if err := s.VerifyCSRF(session, presented); err != nil {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// WithSession attaches a validated session to the request context.
func WithSession(ctx context.Context, session Session) context.Context {
	return context.WithValue(ctx, sessionContextKey{}, session)
}

// SessionFromContext returns the session installed by RequireSession.
func SessionFromContext(ctx context.Context) (Session, bool) {
	session, ok := ctx.Value(sessionContextKey{}).(Session)
	return session, ok
}

// CSRFOriginMismatch reports whether a state-changing request carries an
// Origin/Referer from another host. Handlers may treat a mismatch as a CSRF
// failure in addition to the token check.
func CSRFOriginMismatch(r *http.Request, host string) bool {
	if r.Method == http.MethodGet || r.Method == http.MethodHead {
		return false
	}
	origin := r.Header.Get("Origin")
	if origin == "" {
		origin = r.Referer()
	}
	if origin == "" {
		return false
	}
	trimmed := strings.TrimPrefix(strings.TrimPrefix(origin, "https://"), "http://")
	if slash := strings.IndexByte(trimmed, '/'); slash >= 0 {
		trimmed = trimmed[:slash]
	}
	return !strings.EqualFold(trimmed, host)
}
