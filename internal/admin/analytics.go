package admin

import (
	"fmt"
	"net/http"
)

const defaultMinGroup = 5

func (s *Server) analyticsPage(w http.ResponseWriter, r *http.Request) {
	report, err := s.analytics.Analytics(r.Context())
	if err != nil {
		s.fail(w, r, err)
		return
	}
	minGroup := report.MinGroup
	if minGroup <= 0 {
		minGroup = defaultMinGroup
	}
	view := &AnalyticsView{MinGroup: minGroup, SourceFailures: report.SourceFailures}
	if report.ActiveProfiles < minGroup {
		view.ActiveProfiles, view.ProfilesSuppressed = "приховано", true
	} else {
		view.ActiveProfiles = fmt.Sprint(report.ActiveProfiles)
	}
	// Every user-derived metric is suppressed by the number of distinct people
	// behind it, so repeated deliveries never reveal a small group.
	if report.AlertUsers < minGroup {
		view.AlertsSent, view.AlertsSuppressed = "приховано", true
	} else {
		view.AlertsSent = fmt.Sprint(report.AlertsSent)
	}
	if report.DeliveryUsers < minGroup {
		view.SuccessRate, view.RateSuppressed = "приховано", true
	} else {
		rate := 0
		if report.Deliveries > 0 {
			rate = report.Delivered * 100 / report.Deliveries
		}
		view.SuccessRate = fmt.Sprintf("%d%%", rate)
	}
	for _, region := range report.Regions {
		row := AnalyticsRegionRow{Region: region.Region}
		if region.Profiles < minGroup {
			row.Profiles, row.Suppressed = "приховано", true
		} else {
			row.Profiles = fmt.Sprint(region.Profiles)
		}
		view.Regions = append(view.Regions, row)
	}
	page := s.newPage(r, "Аналітика", "analytics")
	page.Analytics = view
	s.render(w, "analytics.html", http.StatusOK, page)
}
