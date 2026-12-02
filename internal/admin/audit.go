package admin

import (
	"errors"
	"net/http"
	"sort"
	"strings"
	"time"

	"energy-mk/internal/apperr"
)

func (s *Server) auditPage(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	filter := AuditFilter{
		Actor:  strings.TrimSpace(query.Get("actor")),
		Action: strings.TrimSpace(query.Get("action")),
	}
	fromRaw := strings.TrimSpace(query.Get("from"))
	toRaw := strings.TrimSpace(query.Get("to"))
	var parseErr error
	if filter.From, parseErr = parseDateBoundary(fromRaw, false); parseErr != nil {
		s.auditFilterError(w, r, "Некоректна початкова дата. Використовуйте РРРР-ММ-ДД.")
		return
	}
	if filter.To, parseErr = parseDateBoundary(toRaw, true); parseErr != nil {
		s.auditFilterError(w, r, "Некоректна кінцева дата. Використовуйте РРРР-ММ-ДД.")
		return
	}
	if filter.From != nil && filter.To != nil && filter.From.After(*filter.To) {
		s.auditFilterError(w, r, "Початкова дата не може бути пізнішою за кінцеву.")
		return
	}
	entries, err := s.audit.Query(r.Context(), filter)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	sort.SliceStable(entries, func(i, j int) bool {
		if entries[i].CreatedAt.Equal(entries[j].CreatedAt) {
			return entries[i].ID > entries[j].ID
		}
		return entries[i].CreatedAt.After(entries[j].CreatedAt)
	})
	view := &AuditView{Actor: filter.Actor, Action: filter.Action, From: fromRaw, To: toRaw}
	for _, entry := range entries {
		view.Rows = append(view.Rows, AuditRow{
			ID:         entry.ID,
			CreatedAt:  formatDateTime(entry.CreatedAt),
			Actor:      entry.Actor,
			Action:     entry.Action,
			Outcome:    entry.Outcome,
			SubjectRef: entry.SubjectRef,
		})
	}
	page := s.newPage(r, "Журнал", "audit")
	page.Audit = view
	s.render(w, "audit.html", http.StatusOK, page)
}

func (s *Server) auditFilterError(w http.ResponseWriter, r *http.Request, message string) {
	page := s.newPage(r, "Журнал", "audit")
	page.Error = message
	page.Audit = &AuditView{
		Actor:  strings.TrimSpace(r.URL.Query().Get("actor")),
		Action: strings.TrimSpace(r.URL.Query().Get("action")),
		From:   strings.TrimSpace(r.URL.Query().Get("from")),
		To:     strings.TrimSpace(r.URL.Query().Get("to")),
	}
	s.render(w, "audit.html", http.StatusBadRequest, page)
}

func parseDateBoundary(raw string, endOfDay bool) (*time.Time, error) {
	if raw == "" {
		return nil, nil
	}
	parsed, err := time.ParseInLocation("2006-01-02", raw, kyivLocation)
	if err != nil {
		return nil, &apperr.ValidationError{Field: "date", Err: errors.New("use YYYY-MM-DD")}
	}
	if endOfDay {
		parsed = parsed.Add(24*time.Hour - time.Nanosecond)
	}
	return &parsed, nil
}
