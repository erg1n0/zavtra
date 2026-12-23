// Package admin serves the server-rendered administration console. Pages are
// produced with html/template and hand-written CSS; there is no client-side
// application, so core operations work with JavaScript disabled. Every dynamic
// value is contextually escaped, every state-changing form is CSRF-protected,
// and destructive or broadcast actions require an explicit confirmation step.
package admin

import (
	"bytes"
	"context"
	"embed"
	"energy-mk/internal/logging"
	"errors"
	"fmt"
	"html/template"
	"io/fs"
	"log/slog"
	"net/http"
	"strings"

	"energy-mk/internal/apperr"
	"energy-mk/internal/clock"
)

// Console paths. The console is mounted at /admin/; the authentication slice
// serves LoginPath.
const (
	rootPath  = "/admin/"
	loginPath = LoginPath
)

const maxFormBytes = 1 << 20

const internalErrorEvent = "admin.internal_error"

//go:embed templates/*.html static/*.css
var assets embed.FS

var pageTemplates = []string{
	"dashboard.html",
	"sources.html",
	"announcements.html",
	"announcement_form.html",
	"announcement_detail.html",
	"announcement_duplicate.html",
	"support_search.html",
	"support_view.html",
	"deletions.html",
	"retention.html",
	"audit.html",
	"analytics.html",
	"refresh.html",
	"error.html",
}

type sessionContextKey struct{}

// Server renders the administration console.
type Server struct {
	auth          Authenticator
	health        SourceHealthProvider
	announcements AnnouncementService
	support       SupportService
	deletions     DeletionService
	retention     RetentionService
	analytics     AnalyticsProvider
	audit         AuditLog
	refresh       RefreshService
	refreshAudit  RefreshAudit
	policy        PolicyService
	fallbackDB    FallbackReader
	fallbackGate  FallbackGate
	clock         clock.Clock
	logger        *slog.Logger

	templates map[string]*template.Template
	handler   http.Handler
}

// New validates the console dependencies and compiles its templates once.
func New(opts Options) (*Server, error) {
	switch {
	case opts.Auth == nil:
		return nil, errors.New("admin: authenticator is required")
	case opts.Health == nil:
		return nil, errors.New("admin: source health provider is required")
	case opts.Announcements == nil:
		return nil, errors.New("admin: announcement service is required")
	case opts.Support == nil:
		return nil, errors.New("admin: support service is required")
	case opts.Deletions == nil:
		return nil, errors.New("admin: deletion service is required")
	case opts.Retention == nil:
		return nil, errors.New("admin: retention service is required")
	case opts.Analytics == nil:
		return nil, errors.New("admin: analytics provider is required")
	case opts.Audit == nil:
		return nil, errors.New("admin: audit log is required")
	case (opts.Refresh == nil) != (opts.RefreshAudit == nil):
		return nil, errors.New("admin: refresh service and refresh audit must be wired together")
	case opts.Policy == nil:
		return nil, errors.New("admin: regional policy service is required")
	}
	serverClock := opts.Clock
	if serverClock == nil {
		serverClock = clock.SystemClock{}
	}
	serverLogger := opts.Logger
	if serverLogger == nil {
		serverLogger = slog.Default()
	}
	server := &Server{
		auth:          opts.Auth,
		health:        opts.Health,
		announcements: opts.Announcements,
		support:       opts.Support,
		deletions:     opts.Deletions,
		retention:     opts.Retention,
		analytics:     opts.Analytics,
		audit:         opts.Audit,
		refresh:       opts.Refresh,
		refreshAudit:  opts.RefreshAudit,
		policy:        opts.Policy,
		fallbackDB:    opts.FallbackDB,
		fallbackGate:  opts.FallbackGate,
		clock:         serverClock,
		logger:        serverLogger,
	}
	templates, err := loadTemplates()
	if err != nil {
		return nil, err
	}
	server.templates = templates

	mux := http.NewServeMux()
	server.routes(mux)
	server.handler = securityHeaders(server.requireSession(server.requireCSRF(mux)))
	return server, nil
}

func loadTemplates() (map[string]*template.Template, error) {
	compiled := make(map[string]*template.Template, len(pageTemplates))
	for _, page := range pageTemplates {
		tmpl, err := template.New("layout").ParseFS(assets, "templates/layout.html", "templates/"+page)
		if err != nil {
			return nil, fmt.Errorf("admin: parse page %s: %w", page, err)
		}
		compiled[page] = tmpl
	}
	return compiled, nil
}

// ServeHTTP serves the console behind session and CSRF checks.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.handler.ServeHTTP(w, r)
}

// SessionFrom returns the administrator session installed by the middleware.
func SessionFrom(ctx context.Context) (Session, bool) {
	session, ok := ctx.Value(sessionContextKey{}).(Session)
	return session, ok
}

func (s *Server) requireSession(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		session, err := s.auth.Authenticate(r.Context(), r)
		if err != nil {
			if r.Method == http.MethodGet || r.Method == http.MethodHead {
				http.Redirect(w, r, loginPath, http.StatusSeeOther)
				return
			}
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), sessionContextKey{}, session)))
	})
}

func (s *Server) requireCSRF(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet || r.Method == http.MethodHead || r.Method == http.MethodOptions {
			next.ServeHTTP(w, r)
			return
		}
		session, ok := SessionFrom(r.Context())
		if !ok {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, maxFormBytes)
		if err := r.ParseForm(); err != nil {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		presented := r.Header.Get("X-CSRF-Token")
		if presented == "" {
			presented = r.PostFormValue("csrf_token")
		}
		if err := s.auth.VerifyCSRF(session, presented); err != nil {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func securityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		header := w.Header()
		header.Set("Content-Security-Policy", "default-src 'none'; style-src 'self'; img-src 'self'; form-action 'self'; base-uri 'none'; frame-ancestors 'none'")
		header.Set("X-Content-Type-Options", "nosniff")
		header.Set("X-Frame-Options", "DENY")
		header.Set("Referrer-Policy", "no-referrer")
		header.Set("Cache-Control", "no-store")
		next.ServeHTTP(w, r)
	})
}

func (s *Server) routes(mux *http.ServeMux) {
	mux.HandleFunc("GET /", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		http.Redirect(w, r, rootPath, http.StatusSeeOther)
	})
	mux.HandleFunc("GET /admin", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, rootPath, http.StatusSeeOther)
	})
	mux.HandleFunc("GET /admin/static/admin.css", s.stylesheet)

	mux.HandleFunc("GET /admin/{$}", s.dashboard)
	mux.HandleFunc("GET /admin/sources", s.sources)
	mux.HandleFunc("POST /admin/sources", s.saveSources)

	mux.HandleFunc("POST /admin/refresh", s.refreshNow)

	mux.HandleFunc("GET /admin/announcements", s.announcementList)
	mux.HandleFunc("POST /admin/announcements/templates/{id}/delete", s.templateDelete)
	mux.HandleFunc("GET /admin/announcements/new", s.announcementNew)
	mux.HandleFunc("POST /admin/announcements", s.announcementCreate)
	mux.HandleFunc("GET /admin/announcements/{id}", s.announcementDetail)
	mux.HandleFunc("POST /admin/announcements/{id}", s.announcementUpdate)
	mux.HandleFunc("GET /admin/announcements/{id}/edit", s.announcementEdit)
	mux.HandleFunc("POST /admin/announcements/{id}/preview", s.announcementPreview)
	mux.HandleFunc("POST /admin/announcements/{id}/schedule", s.announcementSchedule)
	mux.HandleFunc("POST /admin/announcements/{id}/cancel", s.announcementCancel)
	mux.HandleFunc("GET /admin/announcements/{id}/duplicate", s.announcementDuplicateConfirm)
	mux.HandleFunc("POST /admin/announcements/{id}/duplicate", s.announcementDuplicate)

	mux.HandleFunc("GET /admin/support", s.supportSearch)
	mux.HandleFunc("GET /admin/support/{userID}", s.supportView)
	mux.HandleFunc("GET /admin/support/{userID}/photo", s.supportPhoto)

	mux.HandleFunc("GET /admin/deletions", s.deletionQueue)
	mux.HandleFunc("POST /admin/deletions/{userID}/complete", s.deletionComplete)

	mux.HandleFunc("GET /admin/retention", s.retentionPage)
	mux.HandleFunc("POST /admin/retention", s.retentionSave)

	mux.HandleFunc("GET /admin/analytics", s.analyticsPage)
	mux.HandleFunc("GET /admin/audit", s.auditPage)
}

func (s *Server) stylesheet(w http.ResponseWriter, r *http.Request) {
	data, err := fs.ReadFile(assets, "static/admin.css")
	if err != nil {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/css; charset=utf-8")
	_, _ = w.Write(data)
}

func (s *Server) render(w http.ResponseWriter, pageName string, status int, page Page) {
	tmpl, ok := s.templates[pageName]
	if !ok {
		s.renderFault()
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	var buffer bytes.Buffer
	if err := tmpl.ExecuteTemplate(&buffer, "layout", page); err != nil {
		s.renderFault()
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(status)
	_, _ = buffer.WriteTo(w)
}

// renderFault writes one classified rendering record. The record carries no
// template text, page data, or error text: template failures are internal.
func (s *Server) renderFault() {
	logging.Emit(s.logger, slog.LevelError, logging.MsgInternalStorageFault,
		logging.Component("render"),
		logging.Stage("render"),
		logging.Reason("template_fault"),
		logging.ErrorClass("internal"),
	)
}

// fail renders a truthful error page without exposing internal details.
func (s *Server) fail(w http.ResponseWriter, r *http.Request, err error) {
	page := s.newPage(r, "Помилка", "")
	status := http.StatusInternalServerError
	switch {
	case errors.Is(err, apperr.ErrNotFound):
		status = http.StatusNotFound
		page.Error = "Запис не знайдено."
	case errors.Is(err, apperr.ErrConflict):
		status = http.StatusConflict
		page.Error = "Дію відхилено через конфлікт стану."
	default:
		if message, ok := validationMessage(err); ok {
			status = http.StatusBadRequest
			page.Error = message
		} else {
			page.Error = "Внутрішня помилка. Дію не виконано."
			action, stage := adminFaultContext(r)
			attributes := []any{"event", internalErrorEvent, "status", status, "error_class", apperr.Class(err)}
			if action != "" {
				attributes = append(attributes, "action", action, "stage", stage)
			}
			s.logger.Error("admin internal failure", attributes...)
		}
	}
	s.render(w, "error.html", status, page)
}

// adminFaultContext returns the bounded action and stage for the console route
// that reached fail. Values are fixed per route; no request value is logged.
func adminFaultContext(r *http.Request) (string, string) {
	path := r.URL.Path
	switch {
	case strings.HasPrefix(path, "/admin/support"):
		if strings.HasSuffix(path, "/photo") {
			return "support.photo", "read"
		}
		return "support.view", "query"
	case strings.HasPrefix(path, "/admin/deletions"):
		if r.Method == http.MethodPost {
			return "deletions.complete", "delete"
		}
		return "deletions.pending", "query"
	case path == "/admin/retention":
		if r.Method == http.MethodPost {
			return "retention.save", "persist"
		}
		return "retention.settings", "read"
	case path == "/admin/refresh":
		return "refresh.immediate", "audit"
	case path == "/admin/audit":
		return "audit.query", "query"
	case path == "/admin/":
		return "dashboard.read", "query"
	case path == "/admin/sources":
		if r.Method == http.MethodPost {
			return "sources.save", "persist"
		}
		return "sources.read", "health"
	}
	return "", ""
}

func formValue(r *http.Request, name string) string {
	return strings.TrimSpace(r.PostFormValue(name))
}

func confirmed(r *http.Request) bool {
	return r.PostFormValue("confirm") == "yes" || r.PostFormValue("confirm_duplicate") == "yes"
}
