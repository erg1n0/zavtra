package admin_test

import (
	"net/http"
	"net/url"
	"strings"
	"testing"
)

func TestCorePagesRenderServerSideHTML(t *testing.T) {
	env := newTestEnv(t)
	pages := []struct {
		name string
		path string
		want string
	}{
		{"dashboard", "/admin/", "Панель"},
		{"sources", "/admin/sources", "Джерела"},
		{"announcements", "/admin/announcements", "Оголошення"},
		{"new announcement", "/admin/announcements/new", "Нове оголошення"},
		{"announcement detail", "/admin/announcements/a1", "Планове відключення"},
		{"edit announcement", "/admin/announcements/a1/edit", "Редагувати"},
		{"duplicate confirmation", "/admin/announcements/a1/duplicate", "Дублювати"},
		{"support search", "/admin/support", "Підтримка"},
		{"support user", "/admin/support/1", "Олена"},
		{"deletions", "/admin/deletions", "Видалення"},
		{"retention", "/admin/retention", "Збереження"},
		{"analytics", "/admin/analytics", "Аналітика"},
		{"audit", "/admin/audit", "Журнал"},
	}
	for _, page := range pages {
		t.Run(page.name, func(t *testing.T) {
			recorder := env.get(t, page.path)
			requireStatus(t, recorder, http.StatusOK)
			if got := recorder.Header().Get("Content-Type"); !strings.HasPrefix(got, "text/html") {
				t.Fatalf("content type = %q, want text/html", got)
			}
			body := recorder.Body.String()
			requireContains(t, body, "<!DOCTYPE html>")
			requireContains(t, body, page.want)
			// The console is server-rendered and must work with JavaScript
			// disabled, so it ships no script or inline event handlers.
			requireAbsent(t, body, "<script")
			requireAbsent(t, body, "onclick=")
			requireContains(t, body, `href="/admin/static/admin.css"`)
		})
	}
}

func TestNavigationRedirectsWithoutSession(t *testing.T) {
	env := newTestEnv(t)
	request := newRequest(t, http.MethodGet, "/admin/announcements", nil)
	recorder := serve(env, request)
	requireStatus(t, recorder, http.StatusSeeOther)
	if location := recorder.Header().Get("Location"); location != "/admin/login" {
		t.Fatalf("redirect = %q, want /admin/login", location)
	}
}

func TestStateChangingActionWithoutCSRFIsRejected(t *testing.T) {
	cases := []struct {
		name string
		path string
		form url.Values
	}{
		{"create announcement", "/admin/announcements", url.Values{"body": {"тест"}, "audience": {"all"}}},
		{"schedule announcement", "/admin/announcements/a1/schedule", url.Values{"scheduled_at": {"2026-11-18T10:00"}, "confirm": {"yes"}}},
		{"cancel announcement", "/admin/announcements/a1/cancel", url.Values{"confirm": {"yes"}}},
		{"duplicate announcement", "/admin/announcements/a1/duplicate", url.Values{"confirm": {"yes"}}},
		{"retention", "/admin/retention", url.Values{"delivery_days": {"30"}, "aggregate_days": {"730"}, "min_group": {"5"}}},
		{"complete deletion", "/admin/deletions/7/complete", url.Values{"confirm": {"yes"}}},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			env := newTestEnv(t)
			recorder := env.post(t, test.path, test.form, false)
			requireStatus(t, recorder, http.StatusForbidden)
			if calls := env.announcements.Calls(); len(calls) != 0 {
				t.Fatalf("announcement actions applied without csrf: %v", calls)
			}
			if len(env.retention.saved) != 0 {
				t.Fatalf("retention saved without csrf: %v", env.retention.saved)
			}
			if len(env.deletions.completed) != 0 {
				t.Fatalf("deletion completed without csrf: %v", env.deletions.completed)
			}
		})
	}
}

func TestStateChangingFormSubmitsWithCSRFOnly(t *testing.T) {
	env := newTestEnv(t)
	recorder := env.post(t, "/admin/announcements", url.Values{
		"body":     {"Тестове оголошення"},
		"audience": {"all"},
	}, true)
	requireStatus(t, recorder, http.StatusSeeOther)
	if location := recorder.Header().Get("Location"); location != "/admin/announcements/a2" {
		t.Fatalf("redirect = %q, want /admin/announcements/a2", location)
	}
	if calls := env.announcements.Calls(); len(calls) != 1 || calls[0] != "create" {
		t.Fatalf("announcement calls = %v, want [create]", calls)
	}
}

func TestStylesheetIsServedFromTheBuild(t *testing.T) {
	env := newTestEnv(t)
	recorder := env.get(t, "/admin/static/admin.css")
	requireStatus(t, recorder, http.StatusOK)
	requireContains(t, recorder.Body.String(), ".degraded")
	if got := recorder.Header().Get("Content-Type"); !strings.HasPrefix(got, "text/css") {
		t.Fatalf("content type = %q, want text/css", got)
	}
}

func TestUntrustedProfileValueIsContextuallyEscaped(t *testing.T) {
	env := newTestEnv(t)
	env.support.view.User.DisplayName = `<script>alert("x")</script>`
	recorder := env.get(t, "/admin/support/1")
	requireStatus(t, recorder, http.StatusOK)
	body := recorder.Body.String()
	requireContains(t, body, "&lt;script&gt;")
	requireAbsent(t, body, "<script>")
	requireAbsent(t, body, `alert("x")`)
	requireContains(t, body, "alert(&#34;x&#34;)")
}

func TestAnnouncementBodyIsNeverRenderedAsMarkup(t *testing.T) {
	env := newTestEnv(t)
	env.announcements.items[0].Body = `<img src=x onerror="alert(1)">`
	recorder := env.get(t, "/admin/announcements/a1")
	requireStatus(t, recorder, http.StatusOK)
	body := recorder.Body.String()
	requireContains(t, body, "&lt;img src=x onerror=")
	requireAbsent(t, body, "<img src=x")
}

func TestSecurityHeadersAreSet(t *testing.T) {
	env := newTestEnv(t)
	recorder := env.get(t, "/admin/")
	requireStatus(t, recorder, http.StatusOK)
	for header, want := range map[string]string{
		"X-Content-Type-Options": "nosniff",
		"X-Frame-Options":        "DENY",
		"Referrer-Policy":        "no-referrer",
		"Cache-Control":          "no-store",
	} {
		if got := recorder.Header().Get(header); got != want {
			t.Errorf("%s = %q, want %q", header, got, want)
		}
	}
	if csp := recorder.Header().Get("Content-Security-Policy"); !strings.Contains(csp, "default-src 'none'") {
		t.Errorf("content security policy = %q", csp)
	}
}
