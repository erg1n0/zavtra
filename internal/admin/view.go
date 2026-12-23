package admin

import (
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/identity"
	"energy-mk/internal/schedule/model"
)

// kyivLocation is the presentation time zone. The service stores UTC; the
// console renders Kyiv time, matching the bot's Kyiv-default behaviour.
var kyivLocation = func() *time.Location {
	location, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		return time.FixedZone("EET", 2*60*60)
	}
	return location
}()

// Page is the data shared by every rendered console page. Exactly one page
// payload field is populated per response.
type Page struct {
	Title     string
	Nav       string
	Username  string
	CSRFToken string
	Error     string
	Notice    string

	Refresh *RefreshView

	Dashboard        *DashboardView
	Sources          *SourcesView
	Policy           *PolicySnapshot
	Announcements    *AnnouncementsView
	Announcement     *AnnouncementView
	AnnouncementForm *AnnouncementFormView
	Duplicate        *DuplicateView
	SupportSearch    *SupportSearchView
	Support          *SupportViewData
	Deletions        *DeletionsView
	Retention        *RetentionView
	Analytics        *AnalyticsView
	Audit            *AuditView
}

// FallbackReasonView is the safe presentation of one persisted fallback
// reason. Only exact producer-shaped values recognized by the fixed allowlist
// keep their text; every other value is replaced by an unknown label.
type FallbackReasonView struct {
	Scope       string
	Explanation string
	Class       string
	Exact       string
	Recognized  bool
}

// RegionOperatorRow is one operator's current selection and health inside a
// region. It never includes historical observations or another operator's
// timing: missing evidence stays unknown instead of becoming a zero or a
// fabricated success.
type RegionOperatorRow struct {
	ID              string
	Name            string
	SelectionKnown  bool
	SelectedSource  string
	Role            string
	StateKey        string
	State           string
	HasObservations bool
	LastSuccess     string
	Age             string
	Failures        int
	ErrorClass      string
	Reason          FallbackReasonView
}

type RegionRow struct {
	Reserved          []reservedStatus
	ID                string
	Name              string
	EnabledKnown      bool
	Enabled           bool
	StateKey          string
	State             string
	ActiveSource      string
	ActiveSourceKnown bool
	Role              string
	HasObservations   bool
	Reasons           []FallbackReasonView
	LastSuccess       string
	Age               string
	Failures          int
	ErrorClass        string
	PayloadVersion    string
	MappingGaps       []string
	// Operators carries per-operator current state when the producer supplies
	// operator-level authority; it is empty when only a regional view exists.
	Operators   []RegionOperatorRow
	CoverageKey string
	Coverage    string
}

// SourceRow is one source/region/operator health record. SelectionKnown and
// SelectionKey/SelectionLabel identify the region's resolved selection
// separately from the row's own health state; non-selected rows are history.
type SourceRow struct {
	Source            string
	Region            string
	RegionName        string
	Operator          string
	OperatorName      string
	OperatorDisplay   string
	Role              string
	HasFallback       bool
	Fallback          FallbackReasonView
	SelectionKnown    bool
	SelectionKey      string
	SelectionLabel    string
	Enabled           bool
	StateKey          string
	State             string
	LastSuccess       string
	Age               string
	Failures          int
	ErrorClass        string
	PayloadVersion    string
	Stale             bool
	Incompatible      bool
	IncompatibleCount int
	Reason            string
	MappingGaps       []string
	EmergencyState    string
	GAVState          string
	GAVFetched        string
	GAVAge            string
	SGAVState         string
	SGAVFetched       string
	SGAVAge           string
}

// GapRow is one unmapped source identifier for an enabled region.
type GapRow struct {
	Region     string
	RegionName string
	Gap        string
}

// SourceRegionGroup is one declared region's diagnostic section on the
// sources page. Unknown evidence is grouped separately without an anchor or
// invented activation.
type SourceRegionGroup struct {
	ID      string
	Name    string
	Anchor  string
	Unknown bool
	Region  RegionRow
	Rows    []SourceRow
}

// SourcesView is the source-health page.
type SourcesView struct {
	Policy    *PolicySnapshot
	Regions   []RegionRow
	Sources   []SourceRow
	Groups    []SourceRegionGroup
	Gaps      []GapRow
	CheckedAt string
}

// DashboardView is the overview page.
type DashboardView struct {
	Regions          []RegionRow
	Healthy          int
	Degraded         int
	Disabled         int
	PendingDeletions int
	Announcements    []AnnouncementRow
	CheckedAt        string
	RefreshAvailable bool
	RefreshScopes    []RefreshScopeOption
}

// RefreshScopeOption is one selectable immediate-refresh scope.
type RefreshScopeOption struct {
	Value string
	Label string
}

// RefreshView is the immediate-refresh result page.
type RefreshView struct {
	StateKey string
	Heading  string
	Message  string
}

// AnnouncementRow is one announcement in a list.
type AnnouncementRow struct {
	ID          string
	Body        string
	Audience    string
	Emergency   bool
	StateKey    string
	State       string
	ScheduledAt string
	ExpiresAt   string
	Progress    string
	Total       int
	Sent        int
	Failed      int
	Uncertain   int
	Pending     int
}

// AnnouncementsView is the announcement list page.
type AnnouncementsView struct {
	Items     []AnnouncementRow
	Templates []AnnouncementTemplate
}

// AnnouncementView is the detail page.
type AnnouncementView struct {
	ID              string
	Body            string
	Audience        string
	AudienceCount   int
	Emergency       bool
	StateKey        string
	State           string
	ScheduledAt     string
	ExpiresAt       string
	CreatedAt       string
	UpdatedAt       string
	PreviewRecorded bool
	Total           int
	Sent            int
	Failed          int
	Uncertain       int
	Pending         int
	Progress        string
	CanEdit         bool
	CanSchedule     bool
	CanCancel       bool
	DefaultSchedule string
	PreviewText     string
	PreviewShown    bool
}

// AudienceOption is one selectable announcement audience.
type AudienceOption struct {
	Value    string
	Label    string
	Selected bool
}

// AnnouncementFormView is the create/edit form.
type AnnouncementFormView struct {
	Action           string
	IsEdit           bool
	Body             string
	Audience         string
	AudienceLabel    string
	Options          []AudienceOption
	Emergency        bool
	ScheduledAt      string
	ExpiresAt        string
	Duplicate        *AnnouncementRow
	ConfirmDuplicate bool
}

// DuplicateView is the duplicate confirmation page.
type DuplicateView struct {
	Announcement AnnouncementRow
}

// SupportMatchRow is one lookup result.
type SupportMatchRow struct {
	ID          int64
	Username    string
	DisplayName string
}

// SupportSearchView is the support search page.
type SupportSearchView struct {
	Query    string
	Searched bool
	Matches  []SupportMatchRow
}

// SupportUserView is the allowed user metadata shown to support.
type SupportUserView struct {
	ID                int64
	ChatID            int64
	Username          string
	DisplayName       string
	LanguageCode      string
	Status            string
	Blocked           bool
	DeletionRequested bool
	HasPhoto          bool
	PhotoURL          string
	CreatedAt         string
	UpdatedAt         string
}

// SupportProfileView is one named profile's settings for support.
type SupportProfileView struct {
	Name            string
	Region          string
	Operator        string
	Queue           string
	Localities      string
	LeadMinutes     int
	Alerts          string
	EmergencyBypass string
	QuietHours      string
	Silenced        string
	CreatedAt       string
	UpdatedAt       string
}

// SupportViewData is the audited support page.
type SupportViewData struct {
	User     SupportUserView
	Profiles []SupportProfileView
}

// DeletionRow is one pending deletion request.
type DeletionRow struct {
	ID          string
	UserID      int64
	RequestedAt string
	State       string
}

// DeletionsView is the deletion queue page.
type DeletionsView struct {
	Requests []DeletionRow
}

// RetentionView is the retention settings page.
type RetentionView struct {
	DeliveryDays  int
	AggregateDays int
	MinGroup      int
}

// AnalyticsRegionRow is one anonymized regional count.
type AnalyticsRegionRow struct {
	Region     string
	Profiles   string
	Suppressed bool
}

// AnalyticsView is the aggregate analytics page.
type AnalyticsView struct {
	ActiveProfiles     string
	ProfilesSuppressed bool
	AlertsSent         string
	AlertsSuppressed   bool
	SuccessRate        string
	RateSuppressed     bool
	SourceFailures     int
	Regions            []AnalyticsRegionRow
	MinGroup           int
}

// AuditRow is one immutable audit entry.
type AuditRow struct {
	ID         string
	CreatedAt  string
	Actor      string
	Action     string
	Outcome    string
	SubjectRef string
}

// AuditView is the read-only audit page.
type AuditView struct {
	Actor  string
	Action string
	From   string
	To     string
	Rows   []AuditRow
}

func (s *Server) newPage(r *http.Request, title, nav string) Page {
	session, _ := SessionFrom(r.Context())
	return Page{Title: title, Nav: nav, Username: session.Username, CSRFToken: session.CSRFToken}
}

func formatDateTime(t time.Time) string {
	if t.IsZero() {
		return "—"
	}
	return t.In(kyivLocation).Format("02.01.2006 15:04")
}

func formatDate(t time.Time) string {
	if t.IsZero() {
		return "—"
	}
	return t.In(kyivLocation).Format("02.01.2006")
}

func formatLocalInput(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.In(kyivLocation).Format("2006-01-02T15:04")
}

func formatAge(now, t time.Time) string {
	if t.IsZero() {
		return "—"
	}
	age := now.Sub(t)
	if age < 0 {
		age = 0
	}
	switch {
	case age < time.Minute:
		return "щойно"
	case age < time.Hour:
		return fmt.Sprintf("%d хв тому", int(age.Minutes()))
	case age < 24*time.Hour:
		return fmt.Sprintf("%d год тому", int(age.Hours()))
	default:
		return fmt.Sprintf("%d дн тому", int(age.Hours()/24))
	}
}

// healthState classifies a health record for display. Stale, incompatible, or
// failing data is never healthy, and a disabled region is never shown as
// failed or stale because it is not polled. A suspension or other explicit
// unavailability reason outranks staleness because the source declared the
// schedule unusable.
func healthState(health model.SourceHealth, enabled bool, declared bool) (string, string) {
	switch {
	case !declared:
		return "unknown", "не оголошено"
	case !enabled:
		return "disabled", "вимкнено"
	case health.UnavailableReason == "suspended":
		return "suspended", "призупинено"
	case health.UnavailableReason != "":
		return "unavailable", "недоступно"
	case health.Incompatible:
		return "incompatible", "несумісний"
	case health.Stale:
		return "stale", "застарілий"
	case health.ConsecutiveFailures > 0 || health.ErrorClass != "":
		return "failing", "збій"
	case health.LastSuccessAt.IsZero():
		return "never", "немає даних"
	default:
		return "healthy", "здоровий"
	}
}

func degraded(key string) bool {
	switch key {
	case "stale", "failing", "incompatible", "never", "unknown", "suspended", "unavailable":
		return true
	default:
		return false
	}
}

// stateSeverity orders region states so an aggregate row reports the most
// actionable operator condition rather than the first record encountered.
func stateSeverity(key string) int {
	switch key {
	case "incompatible":
		return 6
	case "suspended", "unavailable":
		return 5
	case "stale":
		return 4
	case "failing":
		return 3
	case "never", "unknown":
		return 2
	default:
		return 0
	}
}

func appendUnique(values []string, value string) []string {
	if value == "" {
		return values
	}
	for _, existing := range values {
		if existing == value {
			return values
		}
	}
	return append(values, value)
}

// fallbackPrimaryIDs and fallbackReasonClasses are the fixed producer allowlist
// for persisted fallback_reason values. The producer formats the configured
// primary source and an apperr.Class literal; anything else is unknown and its
// text is withheld.
var fallbackPrimaryIDs = map[string]bool{
	"official":    true,
	"miyinvertor": true,
}

var fallbackReasonClasses = map[string]bool{
	"source_unavailable": true,
	"source":             true,
	"deadline_exceeded":  true,
	"validation":         true,
	"internal":           true,
	"none":               true,
}

func unknownFallbackReason() FallbackReasonView {
	return FallbackReasonView{Explanation: "Причина невідома"}
}

func parseFallbackReason(raw string) FallbackReasonView {
	const (
		prefix = "primary "
		marker = " unusable: "
	)
	if !strings.HasPrefix(raw, prefix) {
		return unknownFallbackReason()
	}
	rest := raw[len(prefix):]
	index := strings.Index(rest, marker)
	if index <= 0 {
		return unknownFallbackReason()
	}
	primary := rest[:index]
	class := rest[index+len(marker):]
	if !fallbackPrimaryIDs[primary] || !fallbackReasonClasses[class] {
		return unknownFallbackReason()
	}
	view := FallbackReasonView{
		Class:      class,
		Exact:      raw,
		Recognized: true,
	}
	switch class {
	case "source_unavailable":
		view.Explanation = "Основне джерело недоступне"
	case "none":
		view.Explanation = "Дані основного джерела непридатні"
	default:
		view.Explanation = "Основне джерело непридатне"
	}
	return view
}

func fallbackReasonView(raw, scope string) FallbackReasonView {
	view := parseFallbackReason(raw)
	view.Scope = scope
	return view
}

// operatorDisplayName keeps the operator identity visible even when the
// friendly catalogue name is missing.
func operatorDisplayName(name, id string) string {
	switch {
	case name != "":
		return name
	case id != "":
		return id
	default:
		return "—"
	}
}

// aggregateRegionHealth combines the active source's operator records for one
// region. Operators remain independently visible in the source table; the
// region row only summarizes the worst condition.
func aggregateRegionHealth(rows []model.SourceHealth) (string, string, time.Time, int, string, string, []string) {
	stateKey, state := "healthy", "здоровий"
	var last time.Time
	failures := 0
	var classes, versions, gaps []string
	for index, health := range rows {
		key, label := healthState(health, true, true)
		if stateSeverity(key) > stateSeverity(stateKey) {
			stateKey, state = key, label
		}
		if index == 0 {
			last = health.LastSuccessAt
		} else if health.LastSuccessAt.IsZero() {
			last = time.Time{}
		} else if !last.IsZero() && health.LastSuccessAt.Before(last) {
			last = health.LastSuccessAt
		}
		failures += health.ConsecutiveFailures
		classes = appendUnique(classes, health.ErrorClass)
		versions = appendUnique(versions, health.PayloadVersion)
		for _, gap := range health.MappingGaps {
			gaps = appendUnique(gaps, gap)
		}
	}
	return stateKey, state, last, failures, strings.Join(classes, ", "), strings.Join(versions, ", "), gaps
}

func (s *Server) regionViews(snapshot HealthSnapshot) ([]RegionRow, []SourceRow, []GapRow, int, int, int) {
	now := s.clock.Now()
	declared := make(map[model.RegionID]RegionCoverage, len(snapshot.Regions))
	operatorNames := make(map[model.RegionID]map[model.OperatorID]string, len(snapshot.Regions))
	for _, region := range snapshot.Regions {
		declared[region.ID] = region
		names := make(map[model.OperatorID]string, len(region.Operators))
		for _, operator := range region.Operators {
			names[operator.ID] = operator.Name
		}
		operatorNames[region.ID] = names
	}
	selectedByRegion := snapshot.ActiveByRegion
	selectedByOperator := snapshot.ActiveByOperator
	regions := make([]RegionRow, 0, len(snapshot.Regions))
	healthy, degradedCount, disabled := 0, 0, 0
	for _, region := range snapshot.Regions {
		selected, known := selectedByRegion[region.ID]
		name := region.Name
		if name == "" {
			name = string(region.ID)
		}
		row := RegionRow{
			ID:                string(region.ID),
			Name:              name,
			EnabledKnown:      region.EnabledKnown,
			Enabled:           region.Enabled,
			ActiveSource:      string(selected),
			ActiveSourceKnown: known,
		}
		for _, operator := range region.Operators {
			if reservedScope(region.ID, operator.ID) {
				status := snapshot.reserved[scopeKey{region.ID, operator.ID}]
				if status.State == "" {
					status.State = "Резерв вимкнено"
				}
				status.Operator = operatorDisplayName(operator.Name, string(operator.ID))
				row.Reserved = append(row.Reserved, status)
			}
		}
		selection, operatorKnown := selectedByOperator[region.ID]
		if operatorKnown {
			row.Operators = s.operatorRows(region, selection, snapshot.Sources, now)
			for i := range row.Operators {
				op := &row.Operators[i]
				reserved := snapshot.reserved[scopeKey{region.ID, model.OperatorID(op.ID)}]
				if reserved.Selected {
					op.Role, op.State, op.StateKey = "фіксований резерв", reserved.State, "unavailable"
					if reserved.usable {
						op.StateKey = "active"
					}
				}
			}
			row.CoverageKey, row.Coverage = coverageView(row.Operators)
		}
		if !region.EnabledKnown {
			// No durable policy row: enablement is unknown, not a decision to
			// disable. It is neither counted as disabled nor as degraded, and
			// no operator or regional evidence is presented as current.
			row.StateKey, row.State = "unknown", "не визначено"
			row.Operators = nil
			row.CoverageKey, row.Coverage = "", ""
			regions = append(regions, row)
			continue
		}
		if !region.Enabled {
			row.StateKey, row.State = "disabled", "вимкнено"
			disabled++
			regions = append(regions, row)
			continue
		}
		if operatorKnown {
			// Per-operator authority is the current projection. Only the row
			// matching each operator's confirmed selection contributes state,
			// timing, counters, and reasons; historical primaries are excluded.
			var current []model.SourceHealth
			for _, operatorRow := range row.Operators {
				if !operatorRow.SelectionKnown {
					continue
				}
				for _, health := range snapshot.Sources {
					if health.Region == region.ID && string(health.Operator) == operatorRow.ID &&
						string(health.Source) == operatorRow.SelectedSource {
						current = append(current, health)
					}
				}
			}
			if len(current) == 0 {
				row.StateKey, row.State = "unknown", "не визначено"
				if len(row.Operators) > 0 && row.Operators[0].StateKey == "active" && row.CoverageKey == "" {
					row.StateKey, row.State = "active", "Активний дозволений резерв"
				}
				degradedCount++
				regions = append(regions, row)
				continue
			}
			row.HasObservations = true
			var roles []string
			for _, health := range current {
				roles = appendUnique(roles, health.Role)
				if health.Role != "fallback" {
					continue
				}
				scope := "Регіон: " + name
				if health.Operator != "" {
					scope = "Оператор: " + operatorDisplayName(operatorNames[region.ID][health.Operator], string(health.Operator))
				}
				row.Reasons = append(row.Reasons, fallbackReasonView(health.FallbackReason, scope))
			}
			row.Role = strings.Join(roles, ", ")
			stateKey, state, last, failures, classes, versions, gaps := aggregateRegionHealth(current)
			row.StateKey, row.State = stateKey, state
			row.LastSuccess = formatDateTime(last)
			row.Age = formatAge(now, last)
			row.Failures = failures
			row.ErrorClass = classes
			row.PayloadVersion = versions
			row.MappingGaps = gaps
			if row.StateKey == "healthy" && row.CoverageKey == "" {
				healthy++
			} else {
				degradedCount++
			}
			regions = append(regions, row)
			continue
		}
		if !known {
			row.StateKey, row.State = "unknown", "не визначено"
			degradedCount++
			regions = append(regions, row)
			continue
		}
		var selectedRows []model.SourceHealth
		for _, health := range snapshot.Sources {
			if health.Region != region.ID || health.Source != selected {
				continue
			}
			selectedRows = append(selectedRows, health)
		}
		if len(selectedRows) == 0 {
			row.StateKey, row.State = "never", "немає даних"
			degradedCount++
			regions = append(regions, row)
			continue
		}
		row.HasObservations = true
		var roles []string
		for _, health := range selectedRows {
			roles = appendUnique(roles, health.Role)
			if health.Role != "fallback" {
				continue
			}
			scope := "Регіон: " + name
			if health.Operator != "" {
				operatorName := operatorNames[region.ID][health.Operator]
				scope = "Оператор: " + operatorDisplayName(operatorName, string(health.Operator))
			}
			row.Reasons = append(row.Reasons, fallbackReasonView(health.FallbackReason, scope))
		}
		row.Role = strings.Join(roles, ", ")
		stateKey, state, last, failures, classes, versions, gaps := aggregateRegionHealth(selectedRows)
		row.StateKey, row.State = stateKey, state
		row.LastSuccess = formatDateTime(last)
		row.Age = formatAge(now, last)
		row.Failures = failures
		row.ErrorClass = classes
		row.PayloadVersion = versions
		row.MappingGaps = gaps
		if row.StateKey == "healthy" {
			healthy++
		} else {
			degradedCount++
		}
		regions = append(regions, row)
	}

	sources := make([]SourceRow, 0, len(snapshot.Sources))
	var gaps []GapRow
	for _, health := range snapshot.Sources {
		coverage, known := declared[health.Region]
		enabledKnown := known && coverage.EnabledKnown
		enabled := enabledKnown && coverage.Enabled
		selected, selectionKnown := selectedByRegion[health.Region]
		selectionKnown = selectionKnown && known
		if operatorSelection, operatorAuthority := selectedByOperator[health.Region]; operatorAuthority {
			// Confirmed per-operator selections supersede the regional
			// projection; a stale regional value cannot relabel a row.
			sourceID, confirmed := operatorSelection[health.Operator]
			selected, selectionKnown = sourceID, confirmed && sourceID != ""
		}
		selectionKey, selectionLabel := "selection_unknown", "невідомо"
		if selectionKnown {
			if health.Source == selected {
				selectionKey, selectionLabel = "active", "активне"
			} else {
				selectionKey, selectionLabel = "history", "історія"
			}
		}
		regionName := coverage.Name
		if regionName == "" {
			regionName = string(health.Region)
		}
		operatorName := operatorNames[health.Region][health.Operator]
		reasonScope := "Регіон: " + regionName
		if health.Operator != "" {
			reasonScope = "Оператор: " + operatorDisplayName(operatorName, string(health.Operator))
		}
		row := SourceRow{
			Source:            string(health.Source),
			Region:            string(health.Region),
			RegionName:        regionName,
			Operator:          string(health.Operator),
			OperatorName:      operatorName,
			OperatorDisplay:   operatorDisplayName(operatorName, string(health.Operator)),
			Role:              health.Role,
			HasFallback:       health.FallbackReason != "" || health.Role == "fallback",
			Fallback:          fallbackReasonView(health.FallbackReason, reasonScope),
			SelectionKnown:    selectionKnown,
			SelectionKey:      selectionKey,
			SelectionLabel:    selectionLabel,
			Enabled:           enabled,
			Failures:          health.ConsecutiveFailures,
			ErrorClass:        health.ErrorClass,
			PayloadVersion:    health.PayloadVersion,
			Stale:             health.Stale,
			Incompatible:      health.Incompatible,
			IncompatibleCount: health.IncompatibleCount,
			Reason:            health.UnavailableReason,
			EmergencyState:    health.EmergencyState,
			GAVState:          health.GAVState,
			SGAVState:         health.SGAVState,
		}
		if enabledKnown {
			row.StateKey, row.State = healthState(health, enabled, health.Declared)
		} else {
			row.StateKey, row.State = "unknown", "не визначено"
		}
		if enabled {
			row.LastSuccess = formatDateTime(health.LastSuccessAt)
			row.Age = formatAge(now, health.LastSuccessAt)
			row.MappingGaps = append([]string(nil), health.MappingGaps...)
			row.GAVFetched = formatDateTime(health.GAVFetchedAt)
			row.GAVAge = formatAge(now, health.GAVFetchedAt)
			row.SGAVFetched = formatDateTime(health.SGAVFetchedAt)
			row.SGAVAge = formatAge(now, health.SGAVFetchedAt)
			if row.SelectionKey == "active" {
				for _, gap := range health.MappingGaps {
					gaps = append(gaps, GapRow{Region: string(health.Region), RegionName: coverage.Name, Gap: gap})
				}
			}
		}
		sources = append(sources, row)
	}
	regionOrder := make(map[model.RegionID]int, len(snapshot.Regions))
	for index, region := range snapshot.Regions {
		regionOrder[region.ID] = index
	}
	sort.SliceStable(sources, func(i, j int) bool {
		leftOrder, leftKnown := regionOrder[model.RegionID(sources[i].Region)]
		rightOrder, rightKnown := regionOrder[model.RegionID(sources[j].Region)]
		if leftKnown != rightKnown {
			return leftKnown
		}
		if leftKnown && leftOrder != rightOrder {
			return leftOrder < rightOrder
		}
		return selectionRank(sources[i].SelectionKey) < selectionRank(sources[j].SelectionKey)
	})
	return regions, sources, gaps, healthy, degradedCount, disabled
}

// operatorRows resolves each declared operator against its own confirmed
// selection. Only rows for that exact source contribute health, so a newer
// historical primary never becomes the current operator's evidence.
func (s *Server) operatorRows(region RegionCoverage, selected map[model.OperatorID]model.SourceID, sources []model.SourceHealth, now time.Time) []RegionOperatorRow {
	rows := make([]RegionOperatorRow, 0, len(region.Operators))
	for _, operator := range region.Operators {
		source, known := selected[operator.ID]
		row := RegionOperatorRow{
			ID:             string(operator.ID),
			Name:           operatorDisplayName(operator.Name, string(operator.ID)),
			SelectionKnown: known && source != "",
			SelectedSource: string(source),
			StateKey:       "unknown",
			State:          "не визначено",
		}
		if !row.SelectionKnown {
			rows = append(rows, row)
			continue
		}
		var current []model.SourceHealth
		for _, health := range sources {
			if health.Region == region.ID && health.Operator == operator.ID && health.Source == source {
				current = append(current, health)
			}
		}
		if len(current) == 0 {
			row.StateKey, row.State = "never", "немає даних"
			rows = append(rows, row)
			continue
		}
		row.HasObservations = true
		row.Role = current[0].Role
		key, label, last, failures, classes, _, _ := aggregateRegionHealth(current)
		row.StateKey, row.State = key, label
		row.LastSuccess = formatDateTime(last)
		row.Age = formatAge(now, last)
		row.Failures = failures
		row.ErrorClass = classes
		if row.Role == "fallback" {
			row.Reason = fallbackReasonView(current[0].FallbackReason,
				"Оператор: "+operatorDisplayName(operator.Name, string(operator.ID)))
		}
		rows = append(rows, row)
	}
	return rows
}

// coverageView marks mixed current operator conditions as partial coverage so
// one healthy operator cannot imply a healthy region or a shared success time.
func coverageView(rows []RegionOperatorRow) (string, string) {
	if len(rows) < 2 {
		return "", ""
	}
	healthy, other := false, false
	for _, row := range rows {
		if row.StateKey == "healthy" || row.StateKey == "active" {
			healthy = true
		} else {
			other = true
		}
	}
	if healthy && other {
		return "partial", "часткове покриття"
	}
	return "", ""
}

func selectionRank(key string) int {
	switch key {
	case "active":
		return 0
	case "selection_unknown":
		return 1
	default:
		return 2
	}
}

// sourceRegionGroups buckets the ordered source rows into declared regional
// sections in catalogue order, retaining unmatched evidence in a separate
// unknown-region group without an anchor or invented activation.
func sourceRegionGroups(regions []RegionRow, sources []SourceRow) []SourceRegionGroup {
	groups := make([]SourceRegionGroup, 0, len(regions)+1)
	indexByRegion := make(map[string]int, len(regions))
	for _, region := range regions {
		if region.ID == "" {
			continue
		}
		if _, seen := indexByRegion[region.ID]; seen {
			continue
		}
		indexByRegion[region.ID] = len(groups)
		groups = append(groups, SourceRegionGroup{
			ID:     region.ID,
			Name:   region.Name,
			Anchor: "region-" + region.ID,
			Region: region,
		})
	}
	var unknown []SourceRow
	for _, row := range sources {
		index, ok := indexByRegion[row.Region]
		if !ok {
			unknown = append(unknown, row)
			continue
		}
		groups[index].Rows = append(groups[index].Rows, row)
	}
	if len(unknown) > 0 {
		groups = append(groups, SourceRegionGroup{
			Name:    "Невідомі регіони",
			Unknown: true,
			Rows:    unknown,
		})
	}
	return groups
}

func announcementStateLabel(state string) (string, string) {
	switch state {
	case "draft":
		return "draft", "чернетка"
	case "scheduled":
		return "scheduled", "заплановано"
	case "dispatching":
		return "dispatching", "надсилається"
	case "completed":
		return "completed", "завершено"
	case "cancelled":
		return "cancelled", "скасовано"
	default:
		return "unknown", "невідомо"
	}
}

func progressText(sent, failed, uncertain, pending, total int) string {
	return fmt.Sprintf("Прогрес оголошень: надіслано %d, збоїв %d, невизначено %d, очікує %d із %d", sent, failed, uncertain, pending, total)
}

func announcementRow(item Announcement) AnnouncementRow {
	key, label := announcementStateLabel(item.State)
	return AnnouncementRow{
		ID:          item.ID,
		Body:        item.Body,
		Audience:    item.Audience,
		Emergency:   item.Emergency,
		StateKey:    key,
		State:       label,
		ScheduledAt: formatDateTime(derefTime(item.ScheduledAt)),
		ExpiresAt:   formatDateTime(derefTime(item.ExpiresAt)),
		Progress:    progressText(item.Sent, item.Failed, item.Uncertain, item.Pending, item.Total),
		Total:       item.Total,
		Sent:        item.Sent,
		Failed:      item.Failed,
		Uncertain:   item.Uncertain,
		Pending:     item.Pending,
	}
}

func announcementView(item Announcement) AnnouncementView {
	row := announcementRow(item)
	view := AnnouncementView{
		ID:              item.ID,
		Body:            item.Body,
		Audience:        item.Audience,
		AudienceCount:   item.AudienceCount,
		Emergency:       item.Emergency,
		StateKey:        row.StateKey,
		State:           row.State,
		ScheduledAt:     row.ScheduledAt,
		ExpiresAt:       row.ExpiresAt,
		CreatedAt:       formatDateTime(item.CreatedAt),
		UpdatedAt:       formatDateTime(item.UpdatedAt),
		PreviewRecorded: item.PreviewRecorded,
		Total:           item.Total,
		Sent:            item.Sent,
		Failed:          item.Failed,
		Uncertain:       item.Uncertain,
		Pending:         item.Pending,
		Progress:        row.Progress,
		DefaultSchedule: formatLocalInput(derefTime(item.ScheduledAt)),
	}
	switch item.State {
	case "draft":
		view.CanEdit, view.CanSchedule = true, true
	case "scheduled":
		view.CanEdit, view.CanSchedule, view.CanCancel = true, false, true
	case "dispatching":
		view.CanCancel = true
	}
	if view.DefaultSchedule == "" {
		view.DefaultSchedule = formatLocalInput(time.Time{})
	}
	return view
}

func derefTime(t *time.Time) time.Time {
	if t == nil {
		return time.Time{}
	}
	return *t
}

func audienceLabel(value string, snapshot HealthSnapshot) string {
	if value == "all" || value == "" {
		return "усі користувачі"
	}
	parts := strings.Split(value, ":")
	for _, region := range snapshot.Regions {
		switch parts[0] {
		case "region":
			if len(parts) == 2 && string(region.ID) == parts[1] {
				return "регіон: " + region.Name
			}
		case "operator":
			if len(parts) != 3 || string(region.ID) != parts[1] {
				continue
			}
			for _, operator := range region.Operators {
				if string(operator.ID) == parts[2] {
					return "оператор: " + region.Name + " / " + operator.Name
				}
			}
		case "queue":
			if len(parts) != 4 || string(region.ID) != parts[1] {
				continue
			}
			for _, operator := range region.Operators {
				if string(operator.ID) != parts[2] {
					continue
				}
				for _, queue := range operator.Queues {
					if queue == parts[3] {
						return "черга: " + region.Name + " / " + operator.Name + " / " + queue
					}
				}
			}
		}
	}
	return value
}

func audienceOptions(snapshot HealthSnapshot, selected string) []AudienceOption {
	options := []AudienceOption{{Value: "all", Label: "усі користувачі"}}
	for _, region := range snapshot.Regions {
		if !region.Enabled {
			continue
		}
		options = append(options, AudienceOption{
			Value: "region:" + string(region.ID),
			Label: "регіон: " + region.Name,
		})
		for _, operator := range region.Operators {
			options = append(options, AudienceOption{
				Value: "operator:" + string(region.ID) + ":" + string(operator.ID),
				Label: "оператор: " + region.Name + " / " + operator.Name,
			})
			for _, queue := range operator.Queues {
				options = append(options, AudienceOption{
					Value: "queue:" + string(region.ID) + ":" + string(operator.ID) + ":" + queue,
					Label: "черга: " + region.Name + " / " + operator.Name + " / " + queue,
				})
			}
		}
	}
	for index := range options {
		options[index].Selected = options[index].Value == selected
	}
	if selected != "" && !hasSelected(options) {
		options = append(options, AudienceOption{Value: selected, Label: selected + " (невідома аудиторія)", Selected: true})
	}
	return options
}

func hasSelected(options []AudienceOption) bool {
	for _, option := range options {
		if option.Selected {
			return true
		}
	}
	return false
}

// validAudience accepts only the four supported audience shapes, and only for
// enabled regions and verified operators/queues.
func validAudience(value string, snapshot HealthSnapshot) bool {
	if value == "all" {
		return true
	}
	parts := strings.Split(value, ":")
	for _, region := range snapshot.Regions {
		if !region.Enabled {
			continue
		}
		switch parts[0] {
		case "region":
			if len(parts) == 2 && string(region.ID) == parts[1] {
				return true
			}
		case "operator":
			if len(parts) != 3 || string(region.ID) != parts[1] {
				continue
			}
			for _, operator := range region.Operators {
				if string(operator.ID) == parts[2] {
					return true
				}
			}
		case "queue":
			if len(parts) != 4 || string(region.ID) != parts[1] {
				continue
			}
			for _, operator := range region.Operators {
				if string(operator.ID) != parts[2] {
					continue
				}
				for _, queue := range operator.Queues {
					if queue == parts[3] {
						return true
					}
				}
			}
		}
	}
	return false
}

func parseScheduledAt(raw string) (*time.Time, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	parsed, err := time.ParseInLocation("2006-01-02T15:04", raw, kyivLocation)
	if err != nil {
		return nil, fmt.Errorf("очікується формат дати й часу")
	}
	return &parsed, nil
}

func parseUserID(raw string) (identity.UserID, error) {
	id, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || id <= 0 {
		return 0, apperr.ErrNotFound
	}
	return identity.UserID(id), nil
}

func validateRetention(settings RetentionSettings) error {
	switch {
	case settings.DeliveryDays < MinRetentionDays || settings.DeliveryDays > MaxRetentionDays:
		return &apperr.ValidationError{Field: "delivery_days", Err: fmt.Errorf("must be between %d and %d days", MinRetentionDays, MaxRetentionDays)}
	case settings.AggregateDays < MinAggregateRetentionDays || settings.AggregateDays > MaxAggregateRetentionDays:
		return &apperr.ValidationError{Field: "aggregate_days", Err: fmt.Errorf("must be between %d and %d days", MinAggregateRetentionDays, MaxAggregateRetentionDays)}
	case settings.MinGroup < MinGroupFloor || settings.MinGroup > MinGroupCeiling:
		return &apperr.ValidationError{Field: "min_group", Err: fmt.Errorf("must be between %d and %d", MinGroupFloor, MinGroupCeiling)}
	}
	return nil
}

func validationMessage(err error) (string, bool) {
	var validation *apperr.ValidationError
	if !errors.As(err, &validation) {
		return "", false
	}
	return fmt.Sprintf("Поле «%s»: %v", validation.Field, validation.Err), true
}
