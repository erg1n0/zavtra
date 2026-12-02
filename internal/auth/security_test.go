package auth_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/auth"
)

// enroll provisions username and completes enrollment via the login flow.
func (h *harness) enroll(t *testing.T, username string) auth.LoginResult {
	t.Helper()
	h.provision(t, username)
	return h.completeEnrollment(t, username)
}

// completeEnrollment logs in an already provisioned administrator to confirm
// the TOTP secret, and asserts the one-time enrollment outcome.
func (h *harness) completeEnrollment(t *testing.T, username string) auth.LoginResult {
	t.Helper()
	result, err := h.login(t, username, testPassword)
	if err != nil {
		t.Fatalf("enroll login: %v", err)
	}
	if !result.EnrolledNow {
		t.Fatal("first login did not complete enrollment")
	}
	if len(result.RecoveryCodes) != auth.DefaultRecoveryCodes {
		t.Fatalf("recovery codes = %d, want %d", len(result.RecoveryCodes), auth.DefaultRecoveryCodes)
	}
	return result
}

func TestPasswordAloneNeverCreatesASession(t *testing.T) {
	h := newHarness(t)
	h.provision(t, "operator")
	_, err := h.service.Authenticate(context.Background(), auth.Credentials{
		Username: "operator", Password: []byte(testPassword),
	})
	if !errors.Is(err, auth.ErrInvalidCredentials) {
		t.Fatalf("password-only login = %v", err)
	}
	var sessions int
	if err := h.db.QueryRow(`SELECT COUNT(*) FROM sessions`).Scan(&sessions); err != nil {
		t.Fatal(err)
	}
	if sessions != 0 {
		t.Fatalf("sessions = %d after a password-only attempt", sessions)
	}
}

func TestTOTPEnrollmentRequiresACurrentCodeAndRejectsReplay(t *testing.T) {
	h := newHarness(t)
	enrollment := h.provision(t, "operator")
	wrong, err := auth.TOTPCodeAt(enrollment.TOTPSecret, testNow.Add(-5*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.service.Authenticate(context.Background(), auth.Credentials{
		Username: "operator", Password: []byte(testPassword), TOTPCode: wrong,
	}); !errors.Is(err, auth.ErrInvalidCredentials) {
		t.Fatalf("stale code enrolled the account: %v", err)
	}
	result := h.completeEnrollment(t, "operator")
	code, err := auth.TOTPCodeAt(enrollment.TOTPSecret, testNow)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.service.Authenticate(context.Background(), auth.Credentials{
		Username: "operator", Password: []byte(testPassword), TOTPCode: code,
	}); !errors.Is(err, auth.ErrInvalidCredentials) {
		t.Fatalf("replayed code authenticated: %v", err)
	}
	if _, err := h.service.ValidateSession(context.Background(), result.SessionToken); err != nil {
		t.Fatalf("session invalid: %v", err)
	}
}

func TestRecoveryCodesWorkOnceAndAreStoredHashed(t *testing.T) {
	h := newHarness(t)
	result := h.enroll(t, "operator")
	code := result.RecoveryCodes[0]

	var stored string
	if err := h.db.QueryRow(`SELECT code_hash FROM recovery_codes LIMIT 1`).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if stored == code || strings.Contains(stored, code) {
		t.Fatal("recovery code stored in recoverable form")
	}

	second, err := h.service.Authenticate(context.Background(), auth.Credentials{
		Username: "operator", Password: []byte(testPassword), RecoveryCode: strings.ToLower(code),
	})
	if err != nil {
		t.Fatalf("recovery login: %v", err)
	}
	if second.SessionToken == "" {
		t.Fatal("no session from recovery login")
	}
	if _, err := h.service.Authenticate(context.Background(), auth.Credentials{
		Username: "operator", Password: []byte(testPassword), RecoveryCode: code,
	}); !errors.Is(err, auth.ErrInvalidCredentials) {
		t.Fatalf("reused recovery code = %v", err)
	}
	remaining, err := h.service.RemainingRecoveryCodes(context.Background(), second.SessionToken)
	if err != nil {
		t.Fatal(err)
	}
	if remaining != auth.DefaultRecoveryCodes-1 {
		t.Fatalf("remaining = %d", remaining)
	}
}

func TestRecoveryCodeRegenerationInvalidatesOldCodes(t *testing.T) {
	h := newHarness(t)
	result := h.enroll(t, "operator")
	old := result.RecoveryCodes[0]
	fresh, err := h.service.RegenerateRecoveryCodes(context.Background(), result.SessionToken)
	if err != nil {
		t.Fatalf("regenerate: %v", err)
	}
	if len(fresh) != auth.DefaultRecoveryCodes {
		t.Fatalf("fresh codes = %d", len(fresh))
	}
	if _, err := h.service.Authenticate(context.Background(), auth.Credentials{
		Username: "operator", Password: []byte(testPassword), RecoveryCode: old,
	}); !errors.Is(err, auth.ErrInvalidCredentials) {
		t.Fatalf("old recovery code still works: %v", err)
	}
}

func TestLockoutAppliesToPasswordAndRecoveryAttempts(t *testing.T) {
	h := newHarness(t)
	h.enroll(t, "operator")
	for range 3 {
		h.clock.Advance(time.Second)
		if _, err := h.service.Authenticate(context.Background(), auth.Credentials{
			Username: "operator", Password: []byte("wrong-password-value"),
		}); err == nil {
			t.Fatal("wrong password accepted")
		}
	}
	if _, err := h.login(t, "operator", testPassword); !errors.Is(err, auth.ErrLocked) {
		t.Fatalf("correct credentials during lockout = %v", err)
	}
	h.clock.Advance(11 * time.Minute)
	if _, err := h.login(t, "operator", testPassword); err != nil {
		t.Fatalf("login after lockout expiry = %v", err)
	}
}

func TestUnknownAccountIsIndistinguishableFromAWrongPassword(t *testing.T) {
	h := newHarness(t)
	h.enroll(t, "operator")
	known, errKnown := h.service.Authenticate(context.Background(), auth.Credentials{
		Username: "operator", Password: []byte("wrong-password-value"),
	})
	unknown, errUnknown := h.service.Authenticate(context.Background(), auth.Credentials{
		Username: "nobody", Password: []byte("wrong-password-value"),
	})
	if !errors.Is(errKnown, auth.ErrInvalidCredentials) || !errors.Is(errUnknown, auth.ErrInvalidCredentials) {
		t.Fatalf("errors: known=%v unknown=%v", errKnown, errUnknown)
	}
	if errKnown.Error() != errUnknown.Error() || known.SessionToken != unknown.SessionToken || known.CSRFToken != unknown.CSRFToken {
		t.Fatalf("responses differ: %v / %v", errKnown, errUnknown)
	}
}

// TestLockoutAuditMatchesKnownAndUnknownAccounts pins the audit footprint of
// repeated failures. Every attempt records exactly one login failure, and the
// lockout event is recorded only when a lockout begins, never again while it is
// still in force. Known and unknown usernames must leave the same footprint so
// audit volume cannot reveal whether an account exists.
func TestLockoutAuditMatchesKnownAndUnknownAccounts(t *testing.T) {
	h := newHarness(t)
	h.enroll(t, "operator")
	ctx := context.Background()

	var knownActor string
	if err := h.db.QueryRow(`SELECT id FROM admin_users WHERE username = 'operator'`).Scan(&knownActor); err != nil {
		t.Fatalf("read administrator id: %v", err)
	}

	auditCounts := func(actor string) (loginFailures, lockouts, transitions int) {
		t.Helper()
		if err := h.db.QueryRow(
			`SELECT COUNT(*) FROM audit_log WHERE actor = ? AND action = 'auth.login_failure'`, actor,
		).Scan(&loginFailures); err != nil {
			t.Fatalf("count login failures for %q: %v", actor, err)
		}
		if err := h.db.QueryRow(
			`SELECT COUNT(*) FROM audit_log WHERE actor = ? AND action = 'auth.lockout'`, actor,
		).Scan(&lockouts); err != nil {
			t.Fatalf("count lockouts for %q: %v", actor, err)
		}
		if err := h.db.QueryRow(
			`SELECT COUNT(*) FROM audit_log WHERE actor = ? AND action = 'auth.lockout' AND outcome = 'threshold_reached'`, actor,
		).Scan(&transitions); err != nil {
			t.Fatalf("count lockout transitions for %q: %v", actor, err)
		}
		return loginFailures, lockouts, transitions
	}

	// The harness threshold is three and its lockout lasts ten minutes. Attempt
	// six follows an eleven-minute advance, so it starts a fresh failure cycle
	// that locks again on attempt eight. The internal sentinel differs on a
	// threshold attempt: the known path runs the password verification and
	// reports ErrInvalidCredentials, while the unknown path short-circuits and
	// reports ErrLocked. Both render the same generic rejection to callers.
	scenario := func(name, actor string, attempt func() error, wantErr func(step int) error) {
		t.Helper()
		for step := 1; step <= 8; step++ {
			if step == 6 {
				h.clock.Advance(11 * time.Minute)
			}
			want := wantErr(step)
			if err := attempt(); !errors.Is(err, want) {
				t.Fatalf("%s attempt %d = %v, want %v", name, step, err, want)
			}

			wantLockouts := 0
			switch {
			case step >= 3 && step <= 7:
				wantLockouts = 1
			case step == 8:
				wantLockouts = 2
			}
			failures, lockouts, transitions := auditCounts(actor)
			if failures != step || lockouts != wantLockouts || transitions != wantLockouts {
				t.Fatalf("%s after attempt %d: login failures=%d lockouts=%d transitions=%d, want %d/%d/%d",
					name, step, failures, lockouts, transitions, step, wantLockouts, wantLockouts)
			}
		}
	}

	scenario("unknown", "unknown", func() error {
		_, err := h.service.Authenticate(ctx, auth.Credentials{
			Username: "nobody", Password: []byte("wrong-password-value"),
		})
		return err
	}, func(step int) error {
		switch step {
		case 3, 4, 5, 8:
			return auth.ErrLocked
		default:
			return auth.ErrInvalidCredentials
		}
	})
	scenario("known", knownActor, func() error {
		_, err := h.service.Authenticate(ctx, auth.Credentials{
			Username: "operator", Password: []byte("wrong-password-value"),
		})
		return err
	}, func(step int) error {
		// The threshold attempts (three and eight) count and record the lockout
		// but still report the credential failure; only later attempts observe
		// the locked state.
		switch step {
		case 4, 5:
			return auth.ErrLocked
		default:
			return auth.ErrInvalidCredentials
		}
	})
}

func TestSessionCookieIsSecureHttpOnlyAndSameSite(t *testing.T) {
	h := newHarness(t)
	result := h.enroll(t, "operator")
	recorder := httptest.NewRecorder()
	h.service.SetSessionCookie(recorder, result.SessionToken, result.ExpiresAt)
	cookies := recorder.Result().Cookies()
	if len(cookies) != 1 {
		t.Fatalf("cookies = %d", len(cookies))
	}
	cookie := cookies[0]
	if cookie.Name != auth.SessionCookieName || !cookie.Secure || !cookie.HttpOnly {
		t.Fatalf("cookie = %+v", cookie)
	}
	if cookie.SameSite != http.SameSiteLaxMode {
		t.Fatalf("same-site = %v", cookie.SameSite)
	}
	if cookie.Path != "/" {
		t.Fatalf("path = %q", cookie.Path)
	}
}

func TestIdleAndAbsoluteExpiryAndLogout(t *testing.T) {
	h := newHarness(t)
	result := h.enroll(t, "operator")
	ctx := context.Background()
	h.clock.Advance(31 * time.Minute)
	if _, err := h.service.ValidateSession(ctx, result.SessionToken); !errors.Is(err, auth.ErrSessionExpired) {
		t.Fatalf("idle session accepted: %v", err)
	}

	second, err := h.login(t, "operator", testPassword)
	if err != nil {
		t.Fatal(err)
	}
	// The idle timeout is far shorter than the absolute lifetime, so the
	// session must see activity the way real requests would; advancing the
	// clock in one jump would trip idle expiry first.
	h.advanceWithActivity(t, second.SessionToken, 11*time.Hour+59*time.Minute)
	// Absolute expiry is fixed when the session is issued.
	h.clock.Set(second.ExpiresAt.Add(time.Minute))
	if _, err := h.service.ValidateSession(ctx, second.SessionToken); !errors.Is(err, auth.ErrSessionExpired) {
		t.Fatalf("absolute expiry not enforced: %v", err)
	}

	third, err := h.login(t, "operator", testPassword)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.service.Logout(ctx, third.SessionToken); err != nil {
		t.Fatal(err)
	}
	if _, err := h.service.ValidateSession(ctx, third.SessionToken); !errors.Is(err, auth.ErrNoSession) {
		t.Fatalf("session valid after logout: %v", err)
	}
}

func TestMalformedStoredHashIsAccountedAndLocksTheAccount(t *testing.T) {
	h := newHarness(t)
	h.enroll(t, "operator")
	ctx := context.Background()
	if _, err := h.db.Exec(`UPDATE admin_users SET password_hash = 'not-a-phc-hash' WHERE username = 'operator'`); err != nil {
		t.Fatalf("corrupt password hash: %v", err)
	}
	code, err := auth.TOTPCodeAt(h.provisionedSecret(t, "operator"), h.clock.Now())
	if err != nil {
		t.Fatal(err)
	}
	attempt := func() error {
		_, err := h.service.Authenticate(ctx, auth.Credentials{
			Username: "operator", Password: []byte(testPassword), TOTPCode: code,
		})
		return err
	}
	readState := func() (failures int, locked bool) {
		var lockedFlag int
		if err := h.db.QueryRow(
			`SELECT failed_attempts, locked_until IS NOT NULL FROM admin_users WHERE username = 'operator'`,
		).Scan(&failures, &lockedFlag); err != nil {
			t.Fatalf("read attempt state: %v", err)
		}
		return failures, lockedFlag != 0
	}
	var sessionsBefore int
	if err := h.db.QueryRow(`SELECT COUNT(*) FROM sessions`).Scan(&sessionsBefore); err != nil {
		t.Fatal(err)
	}

	// The harness lockout threshold is three. A malformed stored hash is an
	// internal fault, but every rejection must still be counted exactly like
	// a wrong password so the two accounts cannot be told apart.
	for want := 1; want < 3; want++ {
		err := attempt()
		if err == nil {
			t.Fatalf("malformed hash attempt %d authenticated", want)
		}
		if errors.Is(err, auth.ErrInvalidCredentials) || errors.Is(err, auth.ErrLocked) {
			t.Fatalf("malformed hash attempt %d = %v, want an internal fault", want, err)
		}
		if failures, locked := readState(); failures != want || locked {
			t.Fatalf("after attempt %d: failures = %d locked = %v", want, failures, locked)
		}
	}
	thresholdErr := attempt()
	if thresholdErr == nil || errors.Is(thresholdErr, auth.ErrInvalidCredentials) || errors.Is(thresholdErr, auth.ErrLocked) {
		t.Fatalf("threshold malformed hash attempt = %v, want an internal fault", thresholdErr)
	}
	if failures, locked := readState(); failures != 3 || !locked {
		t.Fatalf("after threshold: failures = %d locked = %v", failures, locked)
	}

	// Once locked, even the correct password is rejected without a session.
	if err := attempt(); !errors.Is(err, auth.ErrLocked) {
		t.Fatalf("locked account error = %v, want lockout", err)
	}
	var sessionsAfter int
	if err := h.db.QueryRow(`SELECT COUNT(*) FROM sessions`).Scan(&sessionsAfter); err != nil {
		t.Fatal(err)
	}
	if sessionsAfter != sessionsBefore {
		t.Fatalf("sessions = %d after malformed hash rejections, want %d", sessionsAfter, sessionsBefore)
	}
}

func TestCSRFRequiredForStateChangesAndPasswordChangeRevokesOthers(t *testing.T) {
	h := newHarness(t)
	first := h.enroll(t, "operator")
	// A second login must use a later TOTP step; reusing the enrollment step is
	// a replay and is rejected.
	h.clock.Advance(auth.TOTPPeriod)
	second, err := h.login(t, "operator", testPassword)
	if err != nil {
		t.Fatal(err)
	}
	session, err := h.service.ValidateSession(context.Background(), second.SessionToken)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.service.VerifyCSRF(session, ""); !errors.Is(err, auth.ErrCSRF) {
		t.Fatalf("empty csrf = %v", err)
	}
	if err := h.service.VerifyCSRF(session, "forged"); !errors.Is(err, auth.ErrCSRF) {
		t.Fatalf("forged csrf = %v", err)
	}
	if err := h.service.VerifyCSRF(session, second.CSRFToken); err != nil {
		t.Fatalf("valid csrf rejected: %v", err)
	}

	handler := h.service.RequireSession(h.service.RequireCSRF(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})))
	post := func(csrf string) int {
		request := httptest.NewRequest(http.MethodPost, "/admin/settings", strings.NewReader(url.Values{auth.CSRFPostField: {csrf}}.Encode()))
		request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		request.AddCookie(&http.Cookie{Name: auth.SessionCookieName, Value: second.SessionToken})
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, request)
		return recorder.Code
	}
	if code := post(""); code != http.StatusForbidden {
		t.Fatalf("missing csrf status = %d", code)
	}
	if code := post(second.CSRFToken); code != http.StatusNoContent {
		t.Fatalf("valid csrf status = %d", code)
	}

	if err := h.service.ChangePassword(context.Background(), second.SessionToken,
		[]byte(testPassword), []byte("a-brand-new-administrator-password")); err != nil {
		t.Fatalf("change password: %v", err)
	}
	if _, err := h.service.ValidateSession(context.Background(), first.SessionToken); !errors.Is(err, auth.ErrNoSession) {
		t.Fatalf("other session survived credential change: %v", err)
	}
	if _, err := h.service.ValidateSession(context.Background(), second.SessionToken); err != nil {
		t.Fatalf("current session revoked: %v", err)
	}
}

func TestUnauthenticatedRequestGetsNoAdministrativeData(t *testing.T) {
	h := newHarness(t)
	handler := h.service.RequireSession(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("secret dashboard"))
	}))
	request := httptest.NewRequest(http.MethodGet, "/admin/", nil)
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	if recorder.Code != http.StatusSeeOther || recorder.Header().Get("Location") != auth.LoginPath {
		t.Fatalf("status=%d location=%q", recorder.Code, recorder.Header().Get("Location"))
	}
	if strings.Contains(recorder.Body.String(), "secret dashboard") {
		t.Fatal("unauthenticated response leaked administrative data")
	}
}

func TestAuditEventsRecordedWithoutSecrets(t *testing.T) {
	h := newHarness(t)
	result := h.enroll(t, "operator")
	if _, err := h.service.RemainingRecoveryCodes(context.Background(), result.SessionToken); err != nil {
		t.Fatal(err)
	}
	if _, err := h.service.Authenticate(context.Background(), auth.Credentials{
		Username: "operator", Password: []byte(testPassword), RecoveryCode: result.RecoveryCodes[1],
	}); err != nil {
		t.Fatal(err)
	}
	rows, err := h.db.Query(`SELECT actor, action, outcome FROM audit_log`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	seen := map[string]bool{}
	for rows.Next() {
		var actor, action, outcome string
		if err := rows.Scan(&actor, &action, &outcome); err != nil {
			t.Fatal(err)
		}
		seen[action] = true
		for _, value := range []string{actor, action, outcome} {
			for _, secret := range append([]string{testPassword, result.SessionToken, result.CSRFToken, result.RecoveryCodes[0]}, result.RecoveryCodes...) {
				if secret != "" && strings.Contains(value, secret) {
					t.Fatalf("audit column %q leaks a secret", value)
				}
			}
		}
	}
	for _, want := range []string{"auth.bootstrap", "auth.login_success", "auth.mfa_enrolled", "auth.recovery_code_used", "auth.recovery_codes_viewed"} {
		if !seen[want] {
			t.Errorf("missing audit action %q", want)
		}
	}
}

func TestTransportRejectsRemotePlaintextInBothModes(t *testing.T) {
	ok := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNoContent) })

	loopback, err := auth.NewTransport(auth.TransportConfig{Mode: auth.TransportLoopback})
	if err != nil {
		t.Fatal(err)
	}
	serve := func(handler http.Handler, remote string, headers map[string]string) int {
		request := httptest.NewRequest(http.MethodGet, "/admin/", nil)
		request.RemoteAddr = remote
		for key, value := range headers {
			request.Header.Set(key, value)
		}
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, request)
		return recorder.Code
	}
	if code := serve(loopback.Middleware(ok), "127.0.0.1:5000", nil); code != http.StatusNoContent {
		t.Fatalf("loopback status = %d", code)
	}
	if code := serve(loopback.Middleware(ok), "203.0.113.9:5000", nil); code != http.StatusMisdirectedRequest {
		t.Fatalf("remote plaintext status = %d", code)
	}

	proxy, err := auth.NewTransport(auth.TransportConfig{
		Mode: auth.TransportProxy, TrustedProxyCIDRs: []string{"10.0.0.0/8"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if code := serve(proxy.Middleware(ok), "10.1.2.3:5000", map[string]string{"X-Forwarded-Proto": "https"}); code != http.StatusNoContent {
		t.Fatalf("trusted proxy https status = %d", code)
	}
	if code := serve(proxy.Middleware(ok), "10.1.2.3:5000", map[string]string{"X-Forwarded-Proto": "http"}); code != http.StatusMisdirectedRequest {
		t.Fatalf("proxy plaintext status = %d", code)
	}
	if code := serve(proxy.Middleware(ok), "198.51.100.7:5000", map[string]string{"X-Forwarded-Proto": "https"}); code != http.StatusMisdirectedRequest {
		t.Fatalf("untrusted proxy status = %d", code)
	}
	if _, err := auth.NewTransport(auth.TransportConfig{Mode: auth.TransportProxy}); err == nil {
		t.Fatal("proxy mode accepted without a trusted CIDR")
	}
}
