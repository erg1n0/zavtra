package admin

import (
	"errors"
	"net/http"
	"strconv"

	"energy-mk/internal/apperr"
)

func (s *Server) deletionQueue(w http.ResponseWriter, r *http.Request) {
	s.renderDeletions(w, r, http.StatusOK, "")
}

func (s *Server) renderDeletions(w http.ResponseWriter, r *http.Request, status int, notice string) {
	session, _ := SessionFrom(r.Context())
	requests, err := s.deletions.Pending(r.Context(), session.Username)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	view := &DeletionsView{}
	for _, request := range requests {
		view.Requests = append(view.Requests, DeletionRow{
			ID:          request.ID,
			UserID:      int64(request.UserID),
			RequestedAt: formatDateTime(request.RequestedAt),
			State:       request.State,
		})
	}
	page := s.newPage(r, "Видалення", "deletions")
	page.Notice = notice
	page.Deletions = view
	s.render(w, "deletions.html", status, page)
}

func (s *Server) deletionComplete(w http.ResponseWriter, r *http.Request) {
	userID, err := parseUserID(r.PathValue("userID"))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	if !confirmed(r) {
		s.renderDeletions(w, r, http.StatusBadRequest, "Завершення видалення потребує підтвердження.")
		return
	}
	session, _ := SessionFrom(r.Context())
	completion, err := s.deletions.Complete(r.Context(), session.Username, userID)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	notice := "Видалення завершено. Підтвердження надіслано користувачу."
	if !completion.ConfirmationSent {
		notice = "Видалення завершено, але підтвердження не надіслано."
		if completion.ConfirmationError != "" {
			notice += " " + completion.ConfirmationError
		}
	}
	s.renderDeletions(w, r, http.StatusOK, notice)
}

func (s *Server) retentionPage(w http.ResponseWriter, r *http.Request) {
	s.renderRetention(w, r, http.StatusOK, "", RetentionSettings{})
}

func (s *Server) retentionSave(w http.ResponseWriter, r *http.Request) {
	delivery, err := strconv.Atoi(formValue(r, "delivery_days"))
	if err != nil {
		s.renderRetention(w, r, http.StatusBadRequest, "Термін зберігання доставок має бути цілим числом днів.", RetentionSettings{})
		return
	}
	aggregate, err := strconv.Atoi(formValue(r, "aggregate_days"))
	if err != nil {
		s.renderRetention(w, r, http.StatusBadRequest, "Термін зберігання агрегатів має бути цілим числом днів.", RetentionSettings{})
		return
	}
	minGroup, err := strconv.Atoi(formValue(r, "min_group"))
	if err != nil {
		s.renderRetention(w, r, http.StatusBadRequest, "Мінімальна група має бути цілим числом.", RetentionSettings{})
		return
	}
	settings := RetentionSettings{DeliveryDays: delivery, AggregateDays: aggregate, MinGroup: minGroup}
	if err := validateRetention(settings); err != nil {
		message, _ := validationMessage(err)
		s.renderRetention(w, r, http.StatusBadRequest, message, RetentionSettings{})
		return
	}
	session, _ := SessionFrom(r.Context())
	if err := s.retention.SaveSettings(r.Context(), session.Username, settings); err != nil {
		var validation *apperr.ValidationError
		if errors.As(err, &validation) {
			message, _ := validationMessage(err)
			s.renderRetention(w, r, http.StatusBadRequest, message, RetentionSettings{})
			return
		}
		s.fail(w, r, err)
		return
	}
	s.renderRetention(w, r, http.StatusOK, "Налаштування збережено. Наступне очищення використає нові значення.", settings)
}

func (s *Server) renderRetention(w http.ResponseWriter, r *http.Request, status int, notice string, submitted RetentionSettings) {
	settings, err := s.retention.Settings(r.Context())
	if err != nil {
		s.fail(w, r, err)
		return
	}
	view := &RetentionView{DeliveryDays: settings.DeliveryDays, AggregateDays: settings.AggregateDays, MinGroup: settings.MinGroup}
	if submitted.DeliveryDays != 0 || submitted.AggregateDays != 0 || submitted.MinGroup != 0 {
		view = &RetentionView{DeliveryDays: submitted.DeliveryDays, AggregateDays: submitted.AggregateDays, MinGroup: submitted.MinGroup}
	}
	page := s.newPage(r, "Збереження", "retention")
	page.Notice = notice
	page.Retention = view
	s.render(w, "retention.html", status, page)
}
