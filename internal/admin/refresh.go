package admin

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"energy-mk/internal/apperr"
)

// RefreshOutcome is the administrator-visible result of an immediate refresh
// request. It is not the outcome of the underlying fetch; the refresh service
// reports accepted (started), skipped (coalesced onto a running refresh), or
// conflict (another owner holds the poll lease).
type RefreshOutcome string

const (
	RefreshAccepted RefreshOutcome = "accepted"
	RefreshSkipped  RefreshOutcome = "skipped"
	RefreshConflict RefreshOutcome = "conflict"
)

func (o RefreshOutcome) valid() bool {
	switch o {
	case RefreshAccepted, RefreshSkipped, RefreshConflict:
		return true
	default:
		return false
	}
}

// RefreshService is the narrow entry point the console uses for a privileged
// out-of-band poll. Scope "all" means every enabled scope; any other value
// names one administrative scope. Implementations must not change the poll
// cadence. A lease held elsewhere is reported as RefreshConflict or an error
// wrapping apperr.ErrConflict.
type RefreshService interface {
	Refresh(ctx context.Context, scope string) (RefreshOutcome, error)
}

// RefreshAuditEntry is the secret-free record of one authorized refresh
// request. It carries no session token, CSRF token, or credential material.
type RefreshAuditEntry struct {
	Actor   string
	Scope   string
	Outcome RefreshOutcome
	At      time.Time
}

// Action is the stable append-only audit action for the entry. The scope is
// part of the action so the audit view can show and filter it.
func (e RefreshAuditEntry) Action() string {
	return "refresh.immediate." + e.Scope
}

// RefreshAudit appends the privileged-refresh audit event. It offers no update
// or delete operation.
type RefreshAudit interface {
	AppendRefresh(ctx context.Context, entry RefreshAuditEntry) error
}

// refreshScope reports whether a requested scope is a safe audit token.
func refreshScope(raw string) (string, bool) {
	scope := strings.TrimSpace(raw)
	if scope == "" {
		return "all", true
	}
	if len(scope) > 64 {
		return "", false
	}
	for _, r := range scope {
		switch {
		case r >= 'a' && r <= 'z':
		case r >= '0' && r <= '9':
		case r == '-', r == '_', r == '.':
		default:
			return "", false
		}
	}
	return scope, true
}

// refreshNow is the session- and CSRF-protected immediate-refresh action. It
// only runs after the console middleware has authenticated the administrator
// and verified the CSRF token, so anonymous requests never reach this handler
// and never learn refresh state.
func (s *Server) refreshNow(w http.ResponseWriter, r *http.Request) {
	session, ok := SessionFrom(r.Context())
	if !ok {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	if s.refresh == nil || s.refreshAudit == nil {
		s.renderRefresh(w, r, http.StatusServiceUnavailable, "", "Оновлення недоступне",
			"Службу позачергового оновлення не підключено.")
		return
	}
	scope, ok := refreshScope(r.PostFormValue("scope"))
	if !ok {
		s.renderRefresh(w, r, http.StatusBadRequest, "", "Некоректна область",
			"Область оновлення має містити лише малі латинські літери, цифри, «-», «_» або «.».")
		return
	}
	outcome, err := s.refresh.Refresh(r.Context(), scope)
	if err != nil {
		if !errors.Is(err, apperr.ErrConflict) {
			s.fail(w, r, err)
			return
		}
		outcome = RefreshConflict
	}
	if !outcome.valid() {
		s.fail(w, r, errors.New("admin: refresh service returned an unknown outcome"))
		return
	}
	entry := RefreshAuditEntry{
		Actor:   session.Username,
		Scope:   scope,
		Outcome: outcome,
		At:      s.clock.Now().UTC(),
	}
	if err := s.refreshAudit.AppendRefresh(context.WithoutCancel(r.Context()), entry); err != nil {
		s.fail(w, r, err)
		return
	}
	status, heading, message := refreshPresentation(outcome)
	s.renderRefresh(w, r, status, outcome, heading, message)
}

func refreshPresentation(outcome RefreshOutcome) (int, string, string) {
	switch outcome {
	case RefreshSkipped:
		return http.StatusOK, "Оновлення вже виконується",
			"Для цієї області вже виконується оновлення; повторний запуск не створено. Частота опитування не змінюється."
	case RefreshConflict:
		return http.StatusConflict, "Оновлення не запущено",
			"Оновлення вже виконується під іншим власником; повторний запуск не створено. Частота опитування не змінюється."
	default:
		return http.StatusAccepted, "Оновлення прийнято",
			"Запит на позачергове оновлення прийнято. Частота опитування не змінюється."
	}
}

func (s *Server) renderRefresh(w http.ResponseWriter, r *http.Request, status int, outcome RefreshOutcome, heading, message string) {
	if outcome.valid() {
		w.Header().Set("X-Refresh-Outcome", string(outcome))
	}
	page := s.newPage(r, "Оновлення", "dashboard")
	page.Refresh = &RefreshView{StateKey: string(outcome), Heading: heading, Message: message}
	s.render(w, "refresh.html", status, page)
}
