package admin

import (
	"net/http"
	"strings"

	"energy-mk/internal/apperr"
)

func (s *Server) supportSearch(w http.ResponseWriter, r *http.Request) {
	query := strings.TrimSpace(r.URL.Query().Get("q"))
	page := s.newPage(r, "Підтримка", "support")
	view := &SupportSearchView{Query: query}
	if query != "" {
		session, _ := SessionFrom(r.Context())
		matches, err := s.support.Search(r.Context(), session.Username, query)
		if err != nil {
			s.fail(w, r, err)
			return
		}
		for _, match := range matches {
			view.Matches = append(view.Matches, SupportMatchRow{
				ID:          int64(match.UserID),
				Username:    match.Username,
				DisplayName: match.DisplayName,
			})
		}
		view.Searched = true
	}
	page.SupportSearch = view
	s.render(w, "support_search.html", http.StatusOK, page)
}

func (s *Server) supportView(w http.ResponseWriter, r *http.Request) {
	userID, err := parseUserID(r.PathValue("userID"))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	session, _ := SessionFrom(r.Context())
	view, err := s.support.View(r.Context(), userID)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	// The lookup is audited before any data is rendered. If the audit write
	// fails, the console fails closed rather than showing unaudited data.
	if err := s.support.AuditAccess(r.Context(), session.Username, userID); err != nil {
		s.fail(w, r, err)
		return
	}
	page := s.newPage(r, "Користувач", "support")
	page.Support = supportViewData(view)
	s.render(w, "support_view.html", http.StatusOK, page)
}

func (s *Server) supportPhoto(w http.ResponseWriter, r *http.Request) {
	userID, err := parseUserID(r.PathValue("userID"))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	session, _ := SessionFrom(r.Context())
	view, err := s.support.View(r.Context(), userID)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	if !view.User.HasPhoto || view.User.PhotoFileRef == "" {
		s.fail(w, r, apperr.ErrNotFound)
		return
	}
	if err := s.support.AuditAccess(r.Context(), session.Username, userID); err != nil {
		s.fail(w, r, err)
		return
	}
	photo, err := s.support.Photo(r.Context(), view.User.PhotoFileRef)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	contentType := photo.ContentType
	if contentType == "" {
		contentType = "image/jpeg"
	}
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(photo.Data)
}

func supportViewData(view SupportView) *SupportViewData {
	data := &SupportViewData{User: SupportUserView{
		ID:                int64(view.User.ID),
		ChatID:            int64(view.User.ChatID),
		Username:          view.User.Username,
		DisplayName:       view.User.DisplayName,
		LanguageCode:      view.User.LanguageCode,
		Blocked:           view.User.Blocked,
		DeletionRequested: view.User.DeletionRequested,
		HasPhoto:          view.User.HasPhoto,
		CreatedAt:         formatDateTime(view.User.CreatedAt),
		UpdatedAt:         formatDateTime(view.User.UpdatedAt),
	}}
	switch {
	case view.User.DeletionRequested:
		data.User.Status = "очікує видалення"
	case view.User.Blocked:
		data.User.Status = "заблокований ботом"
	default:
		data.User.Status = "активний"
	}
	if view.User.HasPhoto {
		data.User.PhotoURL = "/admin/support/" + itoa64(int64(view.User.ID)) + "/photo"
	}
	for _, profile := range view.Profiles {
		localities := "—"
		if len(profile.Localities) > 0 {
			localities = strings.Join(profile.Localities, ", ")
		}
		alerts := "—"
		if len(profile.Alerts) > 0 {
			alerts = strings.Join(profile.Alerts, ", ")
		}
		quiet := profile.QuietHours
		if quiet == "" {
			quiet = "не задано"
		}
		data.Profiles = append(data.Profiles, SupportProfileView{
			Name:            profileNameLabel(profile.Name),
			Region:          profile.Region,
			Operator:        profile.Operator,
			Queue:           profile.Queue,
			Localities:      localities,
			LeadMinutes:     profile.LeadMinutes,
			Alerts:          alerts,
			EmergencyBypass: yesNo(profile.EmergencyBypass),
			QuietHours:      quiet,
			Silenced:        yesNo(profile.Silenced),
			CreatedAt:       formatDateTime(profile.CreatedAt),
			UpdatedAt:       formatDateTime(profile.UpdatedAt),
		})
	}
	return data
}

func yesNo(value bool) string {
	if value {
		return "так"
	}
	return "ні"
}

// profileNameLabel renders one fixed profile slot name.
func profileNameLabel(name string) string {
	switch name {
	case "work":
		return "Work"
	case "family":
		return "Family"
	case "home":
		return "Home"
	}
	return name
}

func itoa64(value int64) string {
	if value == 0 {
		return "0"
	}
	var digits [20]byte
	position := len(digits)
	for value > 0 {
		position--
		digits[position] = byte('0' + value%10)
		value /= 10
	}
	return string(digits[position:])
}
