package admin

import (
	"net/http"
	"slices"
	"sort"

	"energy-mk/internal/schedule/model"
)

const dashboardAnnouncementLimit = 5

func (s *Server) dashboard(w http.ResponseWriter, r *http.Request) {
	snapshot, err := s.diagnosticHealth(r.Context())
	if err != nil {
		s.fail(w, r, err)
		return
	}
	pendingDeletions, err := s.deletions.PendingCount(r.Context())
	if err != nil {
		s.fail(w, r, err)
		return
	}
	announcements, err := s.announcements.Recent(r.Context(), dashboardAnnouncementLimit)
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
		if index >= dashboardAnnouncementLimit {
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
		PendingDeletions: pendingDeletions,
		Announcements:    items,
		CheckedAt:        formatDateTime(s.clock.Now()),
		RefreshAvailable: s.refresh != nil && s.refreshAudit != nil,
	}
	if page.Dashboard.RefreshAvailable {
		page.Dashboard.RefreshScopes = append(page.Dashboard.RefreshScopes,
			RefreshScopeOption{Value: "all", Label: "Усі увімкнені регіони"})
		for _, region := range snapshot.Regions {
			if region.EnabledKnown && region.Enabled {
				page.Dashboard.RefreshScopes = append(page.Dashboard.RefreshScopes,
					RefreshScopeOption{Value: string(region.ID), Label: region.Name})
			}
		}
	}
	s.render(w, "dashboard.html", http.StatusOK, page)
}

func (s *Server) sources(w http.ResponseWriter, r *http.Request) {
	snapshot, err := s.diagnosticHealth(r.Context())
	if err != nil {
		s.fail(w, r, err)
		return
	}
	policy, err := s.policy.Policy(r.Context())
	if err != nil {
		s.fail(w, r, err)
		return
	}
	policy.Regions = slices.Clone(policy.Regions)
	for i, region := range policy.Regions {
		policy.Regions[i].Operators = slices.Clone(region.Operators)
		for j, op := range region.Operators {
			op.Choices, op.Order, op.Offline = liveRoutes(op.Choices), liveRoutes(op.Order), liveRoutes(op.Offline)
			if snapshot.ActiveByOperator[model.RegionID(region.ID)][model.OperatorID(op.ID)] == "svitlo" {
				op.SelectedKnown = true
				op.Selected = PolicyRoute{Source: "svitlo", Label: "Svitlo"}
			}
			policy.Regions[i].Operators[j] = op
		}
	}
	regions, sources, gaps, _, _, _ := s.regionViews(snapshot)
	page := s.newPage(r, "Джерела", "sources")
	page.Sources = &SourcesView{
		Policy:    &policy,
		Regions:   regions,
		Sources:   sources,
		Groups:    sourceRegionGroups(regions, sources),
		Gaps:      gaps,
		CheckedAt: formatDateTime(s.clock.Now()),
	}
	s.render(w, "sources.html", http.StatusOK, page)
}
