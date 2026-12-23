package admin

import (
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"energy-mk/internal/apperr"
)

// Policy failure sentinels are the boundary vocabulary translated once by the
// application adapter from store classifications. An uncertain outcome is not
// a conflict: it forbids both success claims and automatic retry.
var (
	ErrPolicyUncertain   = errors.New("policy outcome uncertain")
	ErrPolicyConflict    = errors.New("policy revision conflict")
	ErrPolicyInvalid     = errors.New("invalid policy")
	ErrPolicyUnsupported = errors.New("unsupported policy")
	ErrPolicyLastEnabled = errors.New("last enabled region")
)

const maxPolicyRevision = int64(1) << 62

type policySubmission struct {
	edit PolicyEdit
}

func liveRoutes(routes []PolicyRoute) []PolicyRoute {
	reserved := func(route PolicyRoute) bool { return route.Source == "svitlo" }
	if !slices.ContainsFunc(routes, reserved) {
		return routes
	}
	return slices.DeleteFunc(slices.Clone(routes), reserved)
}

// policyKeySet returns the exact scalar field names accepted for the supplied
// supported region. Every key has exactly one value in a valid submission.
func policyKeySet(region PolicyRegion) map[string]bool {
	keys := map[string]bool{"csrf_token": true, "region_id": true, "revision": true, "enabled": true}
	for _, operator := range region.Operators {
		for rank := 1; rank <= len(operator.Choices); rank++ {
			keys[fmt.Sprintf("route_%s_%d", operator.ID, rank)] = true
		}
	}
	return keys
}

func parsePolicySubmission(r *http.Request, snapshot PolicySnapshot, session Session) (policySubmission, error) {
	var result policySubmission
	// Only the authenticated actor reference from the freshly validated session
	// is used; no request field may supply or override it.
	if session.AdminUserID == "" {
		return result, apperr.WrapValidation("actor", errors.New("missing administrator"))
	}
	regionID := r.PostFormValue("region_id")
	var region *PolicyRegion
	for index := range snapshot.Regions {
		if snapshot.Regions[index].ID == regionID && snapshot.Regions[index].Supported {
			region = &snapshot.Regions[index]
			break
		}
	}
	if region == nil {
		return result, apperr.WrapValidation("region_id", errors.New("unsupported region"))
	}
	allowed := policyKeySet(*region)
	if len(r.PostForm) != len(allowed) {
		return result, apperr.WrapValidation("form", errors.New("unexpected or duplicate field"))
	}
	for key, values := range r.PostForm {
		if !allowed[key] || len(values) != 1 {
			return result, apperr.WrapValidation("form", errors.New("unexpected or duplicate field"))
		}
	}
	revision, err := strconv.ParseInt(r.PostFormValue("revision"), 10, 64)
	if err != nil || revision < 0 || revision > maxPolicyRevision {
		return result, apperr.WrapValidation("revision", errors.New("invalid revision"))
	}
	enabled := r.PostFormValue("enabled")
	if enabled != "on" && enabled != "off" {
		return result, apperr.WrapValidation("enabled", errors.New("invalid region state"))
	}
	edit := PolicyEdit{RegionID: region.ID, Revision: revision, Enabled: enabled == "on", Actor: session.AdminUserID}
	choices := make(map[string]map[string]bool, len(region.Operators))
	for _, operator := range region.Operators {
		available := make(map[string]bool, len(operator.Choices))
		for _, route := range operator.Choices {
			if route.Source != "svitlo" {
				available[route.Source+":"+route.Endpoint] = true
			}
		}
		choices[operator.ID] = available
	}
	for _, operator := range region.Operators {
		used := make(map[string]bool, len(operator.Choices))
		var order []PolicyRoute
		for rank := 1; rank <= len(operator.Choices); rank++ {
			value := r.PostFormValue(fmt.Sprintf("route_%s_%d", operator.ID, rank))
			if !choices[operator.ID][value] || used[value] {
				return result, apperr.WrapValidation(fmt.Sprintf("route_%s_%d", operator.ID, rank), errors.New("invalid priority order"))
			}
			used[value] = true
			parts := strings.SplitN(value, ":", 2)
			order = append(order, PolicyRoute{Source: parts[0], Endpoint: parts[1]})
		}
		if len(order) != len(operator.Choices) {
			return result, apperr.WrapValidation(operator.ID, errors.New("incomplete priority order"))
		}
		edit.Operators = append(edit.Operators, PolicyOperatorEdit{OperatorID: operator.ID, Routes: order})
	}
	result.edit = edit
	return result, nil
}

// saveSources is the only mutation route of the sources workspace. Session and
// CSRF were freshly checked by the console middleware; the scalar form is
// validated against a consistent policy read and committed with a revision
// compare-and-swap and its audit record in one transaction.
func (s *Server) saveSources(w http.ResponseWriter, r *http.Request) {
	session, ok := SessionFrom(r.Context())
	if !ok || session.AdminUserID == "" {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	snapshot, err := s.policy.Policy(r.Context())
	if err != nil {
		s.fail(w, r, err)
		return
	}
	submission, err := parsePolicySubmission(r, snapshot, session)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	err = s.policy.Replace(r.Context(), submission.edit)
	switch {
	case err == nil:
		http.Redirect(w, r, "/admin/sources#region-"+submission.edit.RegionID, http.StatusSeeOther)
	case errors.Is(err, ErrPolicyUncertain):
		s.policyMessage(w, r, http.StatusConflict,
			"Не вдалося підтвердити збереження. Відкрийте сторінку джерел заново й перевірте поточну ревізію перед повторною спробою.")
	case errors.Is(err, ErrPolicyConflict):
		s.policyMessage(w, r, http.StatusConflict,
			"Налаштування вже змінено. Завантажте актуальну версію сторінки джерел.")
	case errors.Is(err, ErrPolicyLastEnabled):
		s.policyMessage(w, r, http.StatusConflict,
			"Не можна вимкнути останній увімкнений регіон.")
	case errors.Is(err, ErrPolicyInvalid), errors.Is(err, ErrPolicyUnsupported):
		s.fail(w, r, err)
	default:
		s.fail(w, r, err)
	}
}

// policyMessage renders a bounded, specific correction without reflecting any
// submitted value or internal error text.
func (s *Server) policyMessage(w http.ResponseWriter, r *http.Request, status int, message string) {
	page := s.newPage(r, "Помилка", "")
	page.Error = message
	s.render(w, "error.html", status, page)
}
