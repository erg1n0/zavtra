package admin

import (
	"bytes"
	"context"
	"errors"
	"html/template"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// TestRenderFaultLogsOnceAndKeepsGenericResponse drives the render boundary
// with a fixture template that fails after emitting text, so the test proves
// the partial buffer is discarded and neither template text nor page data
// reaches the response or the operational record.
func TestRenderFaultLogsOnceAndKeepsGenericResponse(t *testing.T) {
	const (
		templateSentinel = "template-body-sentinel"
		userSentinel     = "user-data-sentinel"
		secretSentinel   = "operator-secret-sentinel"
	)
	var logs bytes.Buffer
	server := &Server{
		logger: slog.New(slog.NewJSONHandler(&logs, nil)),
		templates: map[string]*template.Template{
			"broken.html": template.Must(template.New("layout").Parse(
				`{{.Title}}` + templateSentinel + `{{template "missing-template" .}}`)),
		},
	}
	recorder := httptest.NewRecorder()
	server.render(recorder, "broken.html", http.StatusOK, Page{Title: userSentinel, Error: secretSentinel})

	if recorder.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusInternalServerError)
	}
	body := recorder.Body.String()
	if body != "internal error\n" {
		t.Fatalf("body = %q, want the existing generic 500 text", body)
	}
	raw := logs.String()
	lines := strings.Split(strings.TrimSpace(raw), "\n")
	if len(lines) != 1 {
		t.Fatalf("render records = %d, want exactly 1: %q", len(lines), raw)
	}
	for _, want := range []string{
		`"msg":"internal storage failure"`,
		`"component":"render"`,
		`"stage":"render"`,
		`"reason":"template_fault"`,
		`"error_class":"internal"`,
	} {
		if !strings.Contains(raw, want) {
			t.Fatalf("render record missing %s: %q", want, raw)
		}
	}
	for _, forbidden := range []string{templateSentinel, userSentinel, secretSentinel, "missing-template"} {
		if strings.Contains(body, forbidden) {
			t.Fatalf("response leaked %q: %q", forbidden, body)
		}
		if strings.Contains(raw, forbidden) {
			t.Fatalf("render record leaked %q: %q", forbidden, raw)
		}
	}
}

type failingRenderHandler struct{}

func (failingRenderHandler) Enabled(context.Context, slog.Level) bool { return true }
func (failingRenderHandler) Handle(context.Context, slog.Record) error {
	return errors.New("sink failure")
}
func (h failingRenderHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h failingRenderHandler) WithGroup(string) slog.Handler      { return h }

func TestRenderFailureResponseIndependentOfDiagnosticSink(t *testing.T) {
	for name, logger := range map[string]*slog.Logger{
		"error-only": slog.New(slog.NewJSONHandler(&bytes.Buffer{}, &slog.HandlerOptions{Level: slog.LevelError})),
		"broken":     slog.New(failingRenderHandler{}),
	} {
		t.Run(name, func(t *testing.T) {
			server := &Server{
				logger: logger,
				templates: map[string]*template.Template{
					"broken.html": template.Must(template.New("layout").Parse(`partial {{template "missing" .}}`)),
				},
			}
			recorder := httptest.NewRecorder()
			server.render(recorder, "broken.html", http.StatusOK, Page{Title: "private"})
			if recorder.Code != http.StatusInternalServerError || recorder.Body.String() != "internal error\n" {
				t.Fatalf("response = %d %q", recorder.Code, recorder.Body.String())
			}
		})
	}
}

func TestRenderMissingPageLogsOnceAndKeepsGenericResponse(t *testing.T) {
	var logs bytes.Buffer
	server := &Server{
		logger:    slog.New(slog.NewJSONHandler(&logs, nil)),
		templates: map[string]*template.Template{},
	}
	recorder := httptest.NewRecorder()
	server.render(recorder, "absent-page-sentinel", http.StatusOK, Page{Title: "user-data-sentinel"})

	if recorder.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusInternalServerError)
	}
	if body := recorder.Body.String(); body != "internal error\n" {
		t.Fatalf("body = %q, want the existing generic 500 text", body)
	}
	raw := logs.String()
	if got := strings.Count(raw, `"msg":"internal storage failure"`); got != 1 {
		t.Fatalf("render records = %d, want exactly 1: %q", got, raw)
	}
	if strings.Contains(raw, "absent-page-sentinel") || strings.Contains(raw, "user-data-sentinel") {
		t.Fatalf("render record leaked an identifier: %q", raw)
	}
}
