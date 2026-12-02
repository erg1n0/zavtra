package auth_test

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"energy-mk/internal/auth"
)

// TestRefreshRouteRequiresSessionAndCurrentCSRF verifies the real session and
// CSRF middleware that guards the administrative immediate-refresh POST.
func TestRefreshRouteRequiresSessionAndCurrentCSRF(t *testing.T) {
	h := newHarness(t)
	first := h.enroll(t, "operator")
	// A second login must use a later TOTP step; reusing the enrollment step
	// would be a replay.
	h.clock.Advance(auth.TOTPPeriod)
	second, err := h.login(t, "operator", testPassword)
	if err != nil {
		t.Fatal(err)
	}
	reached := 0
	handler := h.service.RequireSession(h.service.RequireCSRF(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reached++
		w.Header().Set("X-Refresh-Outcome", "accepted")
		w.WriteHeader(http.StatusAccepted)
	})))
	post := func(sessionToken, csrf string) *httptest.ResponseRecorder {
		form := url.Values{"scope": {"all"}}
		if csrf != "" {
			form.Set(auth.CSRFPostField, csrf)
		}
		request := httptest.NewRequest(http.MethodPost, "/admin/refresh", strings.NewReader(form.Encode()))
		request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		if sessionToken != "" {
			request.AddCookie(&http.Cookie{Name: auth.SessionCookieName, Value: sessionToken})
		}
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, request)
		return recorder
	}

	anonymous := post("", "")
	if anonymous.Code != http.StatusForbidden {
		t.Fatalf("anonymous status = %d", anonymous.Code)
	}
	if strings.Contains(anonymous.Body.String(), "Оновлення") || anonymous.Header().Get("X-Refresh-Outcome") != "" {
		t.Fatal("anonymous response disclosed refresh state")
	}
	if code := post(second.SessionToken, "").Code; code != http.StatusForbidden {
		t.Fatalf("missing csrf status = %d", code)
	}
	if code := post(second.SessionToken, "forged").Code; code != http.StatusForbidden {
		t.Fatalf("forged csrf status = %d", code)
	}
	// A token issued to another session is a replay and must not authorize.
	if code := post(second.SessionToken, first.CSRFToken).Code; code != http.StatusForbidden {
		t.Fatalf("replayed csrf status = %d", code)
	}
	if reached != 0 {
		t.Fatalf("refresh handler reached %d times before authorization", reached)
	}

	valid := post(second.SessionToken, second.CSRFToken)
	if valid.Code != http.StatusAccepted {
		t.Fatalf("valid request status = %d", valid.Code)
	}
	if reached != 1 {
		t.Fatalf("refresh handler reached %d times, want 1", reached)
	}
	if got := valid.Header().Get("X-Refresh-Outcome"); got != "accepted" {
		t.Fatalf("X-Refresh-Outcome = %q", got)
	}
}
