package admin

import (
	"net/http"
	"sort"
)

func (s *Server) dashboard(w http.ResponseWriter, r *http.Request) {
	snapshot, err := s.health.Health(r.Context())
	if err != nil {
		s.fail(w, r, err)
		return
	}
	session, _ := SessionFrom(r.Context())
	requests, err := s.deletions.Pending(r.Context(), session.Username)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	announcements, err := s.announcements.List(r.Context())
	if err != nil {
		s.fail(w, r, err)
		return
	}
	regions, _, _, healthy, degradedCount, disabled := s.regionViews(snapshot)
	sort.SliceStable(announcements, func(i, j int) bool {
		return announcements[i].CreatedAt.After(announcements[j].CreatedAt)
	})
	items := make([]AnnouncementRow, 0, len(announcements))
	for index, item := range announcements {
		if index >= 5 {
			break
		}
		row := announcementRow(item)
		row.Audience = audienceLabel(item.Audience, snapshot)
		items = append(items, row)
	}
	page := s.newPage(r, "Панель", "dashboard")
	page.Dashboard = &DashboardView{
		Regions:          regions,
		Healthy:          healthy,
		Degraded:         degradedCount,
		Disabled:         disabled,
		PendingDeletions: len(requests),
		Announcements:    items,
		CheckedAt:        formatDateTime(s.clock.Now()),
		RefreshAvailable: s.refresh != nil && s.refreshAudit != nil,
	}
	if page.Dashboard.RefreshAvailable {
		page.Dashboard.RefreshScopes = append(page.Dashboard.RefreshScopes,
			RefreshScopeOption{Value: "all", Label: "Усі увімкнені регіони"})
		for _, region := range snapshot.Regions {
			if region.Enabled {
				page.Dashboard.RefreshScopes = append(page.Dashboard.RefreshScopes,
					RefreshScopeOption{Value: string(region.ID), Label: region.Name})
			}
		}
	}
	s.render(w, "dashboard.html", http.StatusOK, page)
}

func (s *Server) sources(w http.ResponseWriter, r *http.Request) {
	snapshot, err := s.health.Health(r.Context())
	if err != nil {
		s.fail(w, r, err)
		return
	}
	regions, sources, gaps, _, _, _ := s.regionViews(snapshot)
	page := s.newPage(r, "Джерела", "sources")
	page.Sources = &SourcesView{
		Regions:   regions,
		Sources:   sources,
		Gaps:      gaps,
		CheckedAt: formatDateTime(s.clock.Now()),
	}
	s.render(w, "sources.html", http.StatusOK, page)
}
