package admin_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"

	"energy-mk/internal/admin"
	"energy-mk/internal/apperr"
)

type fakeRefresh struct {
	mu       sync.Mutex
	outcomes []admin.RefreshOutcome
	err      error
	calls    []string
}

func newFakeRefresh() *fakeRefresh { return &fakeRefresh{} }

func (f *fakeRefresh) Refresh(_ context.Context, scope string) (admin.RefreshOutcome, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, scope)
	if f.err != nil {
		return "", f.err
	}
	if len(f.outcomes) == 0 {
		return admin.RefreshAccepted, nil
	}
	outcome := f.outcomes[0]
	f.outcomes = f.outcomes[1:]
	return outcome, nil
}

func (f *fakeRefresh) Calls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.calls...)
}

type fakeRefreshAudit struct {
	mu      sync.Mutex
	entries []admin.RefreshAuditEntry
	err     error
}

func (f *fakeRefreshAudit) AppendRefresh(_ context.Context, entry admin.RefreshAuditEntry) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return f.err
	}
	f.entries = append(f.entries, entry)
	return nil
}

func (f *fakeRefreshAudit) Entries() []admin.RefreshAuditEntry {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]admin.RefreshAuditEntry(nil), f.entries...)
}

func TestRefreshRejectsAnonymousAndInvalidCSRF(t *testing.T) {
	env := newTestEnv(t)
	// Unknown or replayed tokens are treated as invalid: rotate the session's
	// current token so the previously issued value no longer matches.
	env.auth.sessions[testPasswordSession] = admin.Session{
		AdminUserID: "admin-1", Username: testActor, CSRFToken: "rotated-token",
	}

	anonymous := httptest.NewRequest(http.MethodPost, "/admin/refresh", strings.NewReader("scope=all"))
	anonymous.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	recorder := httptest.NewRecorder()
	env.server.ServeHTTP(recorder, anonymous)
	requireStatus(t, recorder, http.StatusForbidden)
	requireAbsent(t, recorder.Body.String(), "Оновлення")
	requireAbsent(t, recorder.Body.String(), string(admin.RefreshAccepted))

	missing := env.post(t, "/admin/refresh", url.Values{"scope": {"all"}}, false)
	requireStatus(t, missing, http.StatusForbidden)

	forged := url.Values{"scope": {"all"}, "csrf_token": {"forged"}}
	recorder = env.post(t, "/admin/refresh", forged, false)
	requireStatus(t, recorder, http.StatusForbidden)

	replayed := url.Values{"scope": {"all"}, "csrf_token": {testCSRF}}
	recorder = env.post(t, "/admin/refresh", replayed, false)
	requireStatus(t, recorder, http.StatusForbidden)

	if calls := env.refresh.Calls(); len(calls) != 0 {
		t.Fatalf("refresh started for unauthorized request: %v", calls)
	}
	if entries := env.refreshAudit.Entries(); len(entries) != 0 {
		t.Fatalf("unauthorized request was audited: %+v", entries)
	}
}

func TestRefreshRejectsUnknownScope(t *testing.T) {
	env := newTestEnv(t)
	recorder := env.post(t, "/admin/refresh", url.Values{"scope": {"../owner"}}, true)
	requireStatus(t, recorder, http.StatusBadRequest)
	if calls := env.refresh.Calls(); len(calls) != 0 {
		t.Fatalf("invalid scope started a refresh: %v", calls)
	}
	if entries := env.refreshAudit.Entries(); len(entries) != 0 {
		t.Fatalf("invalid scope was audited: %+v", entries)
	}
}

func TestAuthorizedRefreshReturnsOutcomeAndAudits(t *testing.T) {
	cases := []struct {
		name    string
		outcome admin.RefreshOutcome
		err     error
		status  int
		header  admin.RefreshOutcome
	}{
		{name: "accepted", outcome: admin.RefreshAccepted, status: http.StatusAccepted, header: admin.RefreshAccepted},
		{name: "skipped", outcome: admin.RefreshSkipped, status: http.StatusOK, header: admin.RefreshSkipped},
		{name: "conflict outcome", outcome: admin.RefreshConflict, status: http.StatusConflict, header: admin.RefreshConflict},
		{name: "conflict error", err: fmt.Errorf("poll lease held: %w", apperr.ErrConflict), status: http.StatusConflict, header: admin.RefreshConflict},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := newTestEnv(t)
			env.refresh.outcomes = []admin.RefreshOutcome{tc.outcome}
			env.refresh.err = tc.err

			recorder := env.post(t, "/admin/refresh", url.Values{"scope": {"mykolaiv"}}, true)
			requireStatus(t, recorder, tc.status)
			if got := recorder.Header().Get("X-Refresh-Outcome"); got != string(tc.header) {
				t.Fatalf("X-Refresh-Outcome = %q, want %q", got, tc.header)
			}
			if calls := env.refresh.Calls(); len(calls) != 1 || calls[0] != "mykolaiv" {
				t.Fatalf("refresh calls = %v, want [mykolaiv]", calls)
			}
			entries := env.refreshAudit.Entries()
			if len(entries) != 1 {
				t.Fatalf("audit entries = %+v, want one", entries)
			}
			entry := entries[0]
			if entry.Actor != testActor || entry.Scope != "mykolaiv" || entry.Outcome != tc.header {
				t.Fatalf("audit entry = %+v", entry)
			}
			if !entry.At.Equal(testNow) {
				t.Fatalf("audit time = %v, want %v", entry.At, testNow)
			}
			if entry.Action() != "refresh.immediate.mykolaiv" {
				t.Fatalf("audit action = %q", entry.Action())
			}
			serialized := fmt.Sprintf("%+v", entry)
			for _, secret := range []string{testCSRF, testPasswordSession, "admin-1"} {
				if strings.Contains(serialized, secret) {
					t.Fatalf("audit entry contains secret %q: %s", secret, serialized)
				}
			}
			requireAbsent(t, recorder.Body.String(), "admin-1")
			if tc.err != nil {
				requireAbsent(t, recorder.Body.String(), "poll lease")
			}
		})
	}
}
