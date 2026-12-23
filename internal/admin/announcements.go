package admin

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"sort"

	"energy-mk/internal/apperr"
	"energy-mk/internal/logging"
)

// snapshotOrEmpty keeps announcement pages usable during a source outage: only
// audience labels and options are affected.
func (s *Server) snapshotOrEmpty(ctx context.Context) HealthSnapshot {
	snapshot, err := s.health.Health(ctx)
	if err != nil {
		return HealthSnapshot{}
	}
	return snapshot
}

func (s *Server) announcementList(w http.ResponseWriter, r *http.Request) {
	snapshot := s.snapshotOrEmpty(r.Context())
	items, err := s.announcements.List(r.Context())
	if err != nil {
		s.fail(w, r, err)
		return
	}
	sort.SliceStable(items, func(i, j int) bool { return items[i].CreatedAt.After(items[j].CreatedAt) })
	rows := make([]AnnouncementRow, 0, len(items))
	for _, item := range items {
		row := announcementRow(item)
		row.Audience = audienceLabel(item.Audience, snapshot)
		rows = append(rows, row)
	}
	templates, err := s.announcements.Templates(r.Context())
	if err != nil {
		s.fail(w, r, err)
		return
	}
	page := s.newPage(r, "Оголошення", "announcements")
	page.Announcements = &AnnouncementsView{Items: rows, Templates: templates}
	s.render(w, "announcements.html", http.StatusOK, page)
}

func (s *Server) templateDelete(w http.ResponseWriter, r *http.Request) {
	if err := s.announcements.DeleteTemplate(r.Context(), r.PathValue("id")); err != nil {
		s.fail(w, r, err)
		return
	}
	logging.EmitContext(r.Context(), s.logger, slog.LevelInfo, logging.MsgAnnouncementCommitted,
		logging.Component("admin"), logging.Action("announcement.template.delete"))
	http.Redirect(w, r, "/admin/announcements", http.StatusSeeOther)
}

func (s *Server) announcementNew(w http.ResponseWriter, r *http.Request) {
	snapshot := s.snapshotOrEmpty(r.Context())
	page := s.newPage(r, "Нове оголошення", "announcements")
	page.AnnouncementForm = s.announcementForm("/admin/announcements", AnnouncementDraft{Audience: "all"}, snapshot, false)
	s.render(w, "announcement_form.html", http.StatusOK, page)
}

func (s *Server) announcementCreate(w http.ResponseWriter, r *http.Request) {
	snapshot := s.snapshotOrEmpty(r.Context())
	draft, form, err := parseAnnouncementForm(r, snapshot)
	form.Action, form.IsEdit = "/admin/announcements", false
	if err == nil {
		err = validateDraft(draft)
	}
	if err != nil {
		page := s.newPage(r, "Нове оголошення", "announcements")
		page.Error, _ = validationMessage(err)
		page.AnnouncementForm = form
		s.render(w, "announcement_form.html", http.StatusBadRequest, page)
		return
	}
	if r.PostFormValue("confirm_duplicate") != "yes" {
		match, found, matchErr := s.announcements.FindActiveMatch(r.Context(), draft)
		if matchErr != nil {
			s.fail(w, r, matchErr)
			return
		}
		if found {
			row := announcementRow(match)
			row.Audience = audienceLabel(match.Audience, snapshot)
			form.Duplicate = &row
			page := s.newPage(r, "Нове оголошення", "announcements")
			page.Error = "Існує ідентичне активне оголошення. Підтвердьте створення, щоб надіслати його ще раз."
			page.AnnouncementForm = form
			s.render(w, "announcement_form.html", http.StatusConflict, page)
			return
		}
	}
	created, err := s.announcements.Create(r.Context(), draft)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	logging.EmitContext(r.Context(), s.logger, slog.LevelInfo, logging.MsgAnnouncementCommitted,
		logging.Component("admin"), logging.Action("announcement.create"))
	http.Redirect(w, r, "/admin/announcements/"+created.ID, http.StatusSeeOther)
}

func (s *Server) announcementDetail(w http.ResponseWriter, r *http.Request) {
	snapshot := s.snapshotOrEmpty(r.Context())
	item, err := s.announcements.Get(r.Context(), r.PathValue("id"))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	view := announcementView(item)
	view.Audience = audienceLabel(item.Audience, snapshot)
	page := s.newPage(r, item.ID, "announcements")
	page.Announcement = &view
	s.render(w, "announcement_detail.html", http.StatusOK, page)
}

func (s *Server) announcementEdit(w http.ResponseWriter, r *http.Request) {
	snapshot := s.snapshotOrEmpty(r.Context())
	item, err := s.announcements.Get(r.Context(), r.PathValue("id"))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	if item.State != "draft" && item.State != "scheduled" {
		s.fail(w, r, apperr.ErrConflict)
		return
	}
	draft := AnnouncementDraft{
		Body:        item.Body,
		Audience:    item.Audience,
		Emergency:   item.Emergency,
		ScheduledAt: item.ScheduledAt,
		ExpiresAt:   item.ExpiresAt,
	}
	page := s.newPage(r, "Редагувати оголошення", "announcements")
	page.AnnouncementForm = s.announcementForm("/admin/announcements/"+item.ID, draft, snapshot, true)
	s.render(w, "announcement_form.html", http.StatusOK, page)
}

func (s *Server) announcementUpdate(w http.ResponseWriter, r *http.Request) {
	snapshot := s.snapshotOrEmpty(r.Context())
	item, err := s.announcements.Get(r.Context(), r.PathValue("id"))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	draft, form, parseErr := parseAnnouncementForm(r, snapshot)
	form.Action, form.IsEdit = "/admin/announcements/"+item.ID, true
	if parseErr == nil {
		parseErr = validateDraft(draft)
	}
	if parseErr != nil {
		page := s.newPage(r, "Редагувати оголошення", "announcements")
		page.Error, _ = validationMessage(parseErr)
		page.AnnouncementForm = form
		s.render(w, "announcement_form.html", http.StatusBadRequest, page)
		return
	}
	if _, err := s.announcements.Update(r.Context(), item.ID, draft); err != nil {
		s.fail(w, r, err)
		return
	}
	http.Redirect(w, r, "/admin/announcements/"+item.ID, http.StatusSeeOther)
}

func (s *Server) announcementPreview(w http.ResponseWriter, r *http.Request) {
	snapshot := s.snapshotOrEmpty(r.Context())
	id := r.PathValue("id")
	preview, err := s.announcements.Preview(r.Context(), id)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	item, err := s.announcements.Get(r.Context(), id)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	view := announcementView(item)
	view.Audience = audienceLabel(item.Audience, snapshot)
	view.PreviewText, view.PreviewShown = preview.Text, true
	page := s.newPage(r, id, "announcements")
	page.Notice = "Попередній перегляд записано. Надсилання використає саме цей текст."
	page.Announcement = &view
	s.render(w, "announcement_detail.html", http.StatusOK, page)
}

func (s *Server) announcementSchedule(w http.ResponseWriter, r *http.Request) {
	snapshot := s.snapshotOrEmpty(r.Context())
	id := r.PathValue("id")
	item, err := s.announcements.Get(r.Context(), id)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	if !confirmed(r) {
		view := announcementView(item)
		view.Audience = audienceLabel(item.Audience, snapshot)
		page := s.newPage(r, id, "announcements")
		page.Error = "Підтвердьте планування розсилки, перш ніж продовжити."
		page.Announcement = &view
		s.render(w, "announcement_detail.html", http.StatusBadRequest, page)
		return
	}
	at, parseErr := parseScheduledAt(r.PostFormValue("scheduled_at"))
	if parseErr != nil || at == nil {
		view := announcementView(item)
		view.Audience = audienceLabel(item.Audience, snapshot)
		page := s.newPage(r, id, "announcements")
		page.Error = "Вкажіть час надсилання."
		page.Announcement = &view
		s.render(w, "announcement_detail.html", http.StatusBadRequest, page)
		return
	}
	if r.PostFormValue("confirm_duplicate") != "yes" {
		match, found, matchErr := s.announcements.FindActiveMatch(r.Context(), AnnouncementDraft{
			Body: item.Body, Audience: item.Audience, Emergency: item.Emergency,
		})
		if matchErr != nil {
			s.fail(w, r, matchErr)
			return
		}
		if found && match.ID != item.ID {
			view := announcementView(item)
			view.Audience = audienceLabel(item.Audience, snapshot)
			page := s.newPage(r, id, "announcements")
			page.Error = "Існує ідентичне активне оголошення. Підтвердьте дубль перед плануванням."
			page.Announcement = &view
			s.render(w, "announcement_detail.html", http.StatusConflict, page)
			return
		}
	}
	scheduled, err := s.announcements.Schedule(r.Context(), id, *at)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	if scheduled.State == "scheduled" && (item.State != scheduled.State || item.ScheduledAt == nil || scheduled.ScheduledAt == nil || !item.ScheduledAt.Equal(*scheduled.ScheduledAt)) {
		logging.EmitContext(r.Context(), s.logger, slog.LevelInfo, logging.MsgAnnouncementCommitted,
			logging.Component("admin"), logging.Action("announcement.schedule"))
	}
	http.Redirect(w, r, "/admin/announcements/"+id, http.StatusSeeOther)
}

func (s *Server) announcementCancel(w http.ResponseWriter, r *http.Request) {
	snapshot := s.snapshotOrEmpty(r.Context())
	id := r.PathValue("id")
	item, err := s.announcements.Get(r.Context(), id)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	if !confirmed(r) {
		view := announcementView(item)
		view.Audience = audienceLabel(item.Audience, snapshot)
		page := s.newPage(r, id, "announcements")
		page.Error = "Скасування розсилки потребує підтвердження."
		page.Announcement = &view
		s.render(w, "announcement_detail.html", http.StatusBadRequest, page)
		return
	}
	cancelled, err := s.announcements.Cancel(r.Context(), id)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	if item.State != "cancelled" && cancelled.State == "cancelled" {
		logging.EmitContext(r.Context(), s.logger, slog.LevelInfo, logging.MsgAnnouncementCommitted,
			logging.Component("admin"), logging.Action("announcement.cancel"))
	}
	http.Redirect(w, r, "/admin/announcements/"+id, http.StatusSeeOther)
}

func (s *Server) announcementDuplicateConfirm(w http.ResponseWriter, r *http.Request) {
	snapshot := s.snapshotOrEmpty(r.Context())
	item, err := s.announcements.Get(r.Context(), r.PathValue("id"))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	row := announcementRow(item)
	row.Audience = audienceLabel(item.Audience, snapshot)
	page := s.newPage(r, "Дублювати оголошення", "announcements")
	page.Duplicate = &DuplicateView{Announcement: row}
	s.render(w, "announcement_duplicate.html", http.StatusOK, page)
}

func (s *Server) announcementDuplicate(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !confirmed(r) {
		s.fail(w, r, &apperr.ValidationError{Field: "confirm", Err: errors.New("confirmation is required")})
		return
	}
	created, err := s.announcements.Duplicate(r.Context(), id)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	logging.EmitContext(r.Context(), s.logger, slog.LevelInfo, logging.MsgAnnouncementCommitted,
		logging.Component("admin"), logging.Action("announcement.create"))
	http.Redirect(w, r, "/admin/announcements/"+created.ID, http.StatusSeeOther)
}

func (s *Server) announcementForm(action string, draft AnnouncementDraft, snapshot HealthSnapshot, edit bool) *AnnouncementFormView {
	form := &AnnouncementFormView{
		Action:        action,
		IsEdit:        edit,
		Body:          draft.Body,
		Audience:      draft.Audience,
		AudienceLabel: audienceLabel(draft.Audience, snapshot),
		Options:       audienceOptions(snapshot, draft.Audience),
		Emergency:     draft.Emergency,
		ScheduledAt:   formatLocalInput(derefTime(draft.ScheduledAt)),
		ExpiresAt:     formatLocalInput(derefTime(draft.ExpiresAt)),
	}
	return form
}

func parseAnnouncementForm(r *http.Request, snapshot HealthSnapshot) (AnnouncementDraft, *AnnouncementFormView, error) {
	body := r.PostFormValue("body")
	audience := formValue(r, "audience")
	if audience == "" {
		audience = "all"
	}
	scheduledAt, err := parseScheduledAt(r.PostFormValue("scheduled_at"))
	if err != nil {
		return AnnouncementDraft{}, formFromValues(body, audience, r, snapshot), &apperr.ValidationError{Field: "scheduled_at", Err: err}
	}
	expiresAt, err := parseScheduledAt(r.PostFormValue("expires_at"))
	if err != nil {
		return AnnouncementDraft{}, formFromValues(body, audience, r, snapshot), &apperr.ValidationError{Field: "expires_at", Err: err}
	}
	if !validAudience(audience, snapshot) {
		return AnnouncementDraft{}, formFromValues(body, audience, r, snapshot), &apperr.ValidationError{Field: "audience", Err: errors.New("select a declared, enabled audience")}
	}
	draft := AnnouncementDraft{
		Body:        body,
		Audience:    audience,
		Emergency:   r.PostFormValue("emergency") != "",
		ScheduledAt: scheduledAt,
		ExpiresAt:   expiresAt,
	}
	form := formFromValues(body, audience, r, snapshot)
	form.ScheduledAt = formatLocalInput(derefTime(scheduledAt))
	form.ExpiresAt = formatLocalInput(derefTime(expiresAt))
	return draft, form, nil
}

func formFromValues(body, audience string, r *http.Request, snapshot HealthSnapshot) *AnnouncementFormView {
	return &AnnouncementFormView{
		Body:          body,
		Audience:      audience,
		AudienceLabel: audienceLabel(audience, snapshot),
		Options:       audienceOptions(snapshot, audience),
		Emergency:     r.PostFormValue("emergency") != "",
	}
}

func validateDraft(draft AnnouncementDraft) error {
	if draft.Body == "" {
		return &apperr.ValidationError{Field: "body", Err: errors.New("text is required")}
	}
	if draft.ScheduledAt != nil && draft.ExpiresAt != nil && !draft.ExpiresAt.After(*draft.ScheduledAt) {
		return &apperr.ValidationError{Field: "expires_at", Err: errors.New("must be after the send time")}
	}
	return nil
}
