package app

import (
	"context"
	"errors"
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

type fakePipelineRefresh struct {
	mu     sync.Mutex
	scopes []RefreshScope
	err    error
}

func (f *fakePipelineRefresh) Refresh(_ context.Context, scope RefreshScope) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.scopes = append(f.scopes, scope)
	return f.err
}

func (f *fakePipelineRefresh) Calls() []RefreshScope {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]RefreshScope(nil), f.scopes...)
}

func TestConsoleRefreshAuthorizedReachesServiceAndAudits(t *testing.T) {
	fake := &fakePipelineRefresh{}
	fixture := newConsoleFixtureWithRefresh(t, &pipelineRefresh{runner: fake})
	fixture.login()

	recorder := fixture.do(http.MethodPost, "/admin/refresh", url.Values{"scope": {"mykolaiv"}}, "127.0.0.1:40000")
	if recorder.Code != http.StatusAccepted {
		t.Fatalf("refresh status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	if got := recorder.Header().Get("X-Refresh-Outcome"); got != string(admin.RefreshAccepted) {
		t.Fatalf("X-Refresh-Outcome = %q, want %q", got, admin.RefreshAccepted)
	}
	calls := fake.Calls()
	if len(calls) != 1 || calls[0] != (RefreshScope{Region: "mykolaiv"}) {
		t.Fatalf("refresh calls = %+v, want one mykolaiv region scope", calls)
	}

	rows, err := fixture.db.QueryContext(context.Background(),
		`SELECT actor, action, outcome, COALESCE(subject_ref,'') FROM audit_log WHERE action = ?`,
		"refresh.immediate.mykolaiv")
	if err != nil {
		t.Fatalf("read refresh audit: %v", err)
	}
	defer rows.Close()
	var entries int
	for rows.Next() {
		var actor, action, outcome, subject string
		if err := rows.Scan(&actor, &action, &outcome, &subject); err != nil {
			t.Fatalf("scan refresh audit: %v", err)
		}
		entries++
		if actor != "operator" || outcome != string(admin.RefreshAccepted) || subject != "" {
			t.Fatalf("audit entry = actor %q action %q outcome %q subject %q", actor, action, outcome, subject)
		}
		for _, secret := range []string{fakeRefreshPassword, fixture.csrf, fixture.cookie.Value} {
			if secret != "" && strings.Contains(actor+action+outcome+subject, secret) {
				t.Fatalf("audit entry contains a credential")
			}
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate refresh audit: %v", err)
	}
	if entries != 1 {
		t.Fatalf("refresh audit entries = %d, want 1", entries)
	}
}

func TestConsoleRefreshRejectsUnauthorizedBeforeService(t *testing.T) {
	fake := &fakePipelineRefresh{}
	fixture := newConsoleFixtureWithRefresh(t, &pipelineRefresh{runner: fake})

	anonymous := fixture.do(http.MethodPost, "/admin/refresh", url.Values{"scope": {"all"}}, "127.0.0.1:40000")
	if anonymous.Code != http.StatusForbidden {
		t.Fatalf("anonymous refresh status = %d, want %d", anonymous.Code, http.StatusForbidden)
	}

	fixture.login()
	for _, token := range []string{"", "forged-token"} {
		request := httptest.NewRequest(http.MethodPost, "/admin/refresh", strings.NewReader("scope=all"))
		request.RemoteAddr = "127.0.0.1:40000"
		request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		request.AddCookie(fixture.cookie)
		if token != "" {
			request.Header.Set("X-CSRF-Token", token)
		}
		recorder := httptest.NewRecorder()
		fixture.handler.ServeHTTP(recorder, request)
		if recorder.Code != http.StatusForbidden {
			t.Fatalf("csrf %q status = %d, want %d", token, recorder.Code, http.StatusForbidden)
		}
	}

	if calls := fake.Calls(); len(calls) != 0 {
		t.Fatalf("unauthorized request reached the refresh service: %+v", calls)
	}
	var entries int
	if err := fixture.db.QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM audit_log WHERE action LIKE 'refresh.immediate.%'`).Scan(&entries); err != nil {
		t.Fatalf("count refresh audit: %v", err)
	}
	if entries != 0 {
		t.Fatalf("unauthorized request was audited %d time(s)", entries)
	}
}

func TestPipelineRefreshMapsOutcomes(t *testing.T) {
	cases := []struct {
		name    string
		err     error
		outcome admin.RefreshOutcome
		wantErr bool
	}{
		{name: "started", outcome: admin.RefreshAccepted},
		{name: "conflict", err: fmt.Errorf("refresh already running: %w", apperr.ErrRefreshConflict), outcome: admin.RefreshConflict},
		{name: "conflict sentinel", err: fmt.Errorf("poll lease held: %w", apperr.ErrConflict), outcome: admin.RefreshConflict},
		{name: "failure", err: errors.New("fetch failed"), wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakePipelineRefresh{err: tc.err}
			outcome, err := (&pipelineRefresh{runner: fake}).Refresh(context.Background(), "dnipro")
			if tc.wantErr {
				if err == nil {
					t.Fatal("expected an error")
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if outcome != tc.outcome {
				t.Fatalf("outcome = %q, want %q", outcome, tc.outcome)
			}
			calls := fake.Calls()
			if len(calls) != 1 || calls[0] != (RefreshScope{Region: "dnipro"}) {
				t.Fatalf("refresh calls = %+v, want one dnipro region scope", calls)
			}
		})
	}

	fake := &fakePipelineRefresh{}
	adapter := &pipelineRefresh{runner: fake}
	for _, scope := range []string{"all", ""} {
		if _, err := adapter.Refresh(context.Background(), scope); err != nil {
			t.Fatalf("refresh scope %q: %v", scope, err)
		}
	}
	for _, call := range fake.Calls() {
		if call != (RefreshScope{}) {
			t.Fatalf("all scope mapped to %+v, want every region", call)
		}
	}
}

const fakeRefreshPassword = "a-strong-password-123"
