package app

import (
	"context"
	"errors"
	"log/slog"
	"sort"
	"sync"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/clock"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
)

// Freshness transition memory is bounded twice: only date labels within the
// Kyiv calendar day window around the evaluated instant are retained, and the
// map never exceeds a hard entry cap regardless of registry size.
const (
	freshnessScopeWindowDays = 1
	freshnessScopeMaxEntries = 4096
)

// Fixed diagnostic messages. Only these strings are ever written by the
// observer.
const (
	msgPollRound              = "schedule poll round completed"
	msgOperatorOutcomeChanged = "schedule operator outcome changed"
	msgSelectionChanged       = "schedule source selection changed"
	msgSelectionUnavailable   = "selection_commit_unavailable"
	msgFreshnessChanged       = "schedule freshness changed"
	msgEvidenceChanged        = "schedule emergency evidence changed"
)

// diagKey is the closed set of attribute names the observer may write. Every
// attribute is added through a diagRecord, which rejects keys outside the
// allowlist, so call sites cannot widen the emitted surface.
type diagKey string

const (
	attrSource                 diagKey = "source"
	attrRegion                 diagKey = "region"
	attrOperator               diagKey = "operator"
	attrQueue                  diagKey = "queue"
	attrDateLabel              diagKey = "date_label"
	attrRole                   diagKey = "role"
	attrOutcome                diagKey = "outcome"
	attrErrorClass             diagKey = "error_class"
	attrReason                 diagKey = "reason"
	attrEpoch                  diagKey = "epoch"
	attrAccepted               diagKey = "accepted"
	attrFailed                 diagKey = "failed"
	attrSuspended              diagKey = "suspended"
	attrUnusable               diagKey = "unusable"
	attrUsable                 diagKey = "usable"
	attrFirstObservation       diagKey = "first_observation"
	attrObservedEmergencyState diagKey = "observed_emergency_state"
	attrObservedReason         diagKey = "observed_reason"
	attrGAVState               diagKey = "gav_state"
	attrGAVReason              diagKey = "gav_reason"
	attrSGAVState              diagKey = "sgav_state"
	attrSGAVReason             diagKey = "sgav_reason"
	attrRetainedEmergencyState diagKey = "retained_emergency_state"
	attrRetainedStateKnown     diagKey = "retained_state_known"
	attrStartedAt              diagKey = "started_at"
	attrStartedAtKnown         diagKey = "started_at_known"
	attrDurationMS             diagKey = "duration_ms"
	attrCounts                 diagKey = "counts"
	attrEvaluatedAt            diagKey = "evaluated_at"
	attrEvaluatedAtKnown       diagKey = "evaluated_at_known"
	attrLastSuccessAt          diagKey = "last_success_at"
	attrLastSuccessAtKnown     diagKey = "last_success_at_known"
	attrAgeMS                  diagKey = "age_ms"
	attrFetchRecencyMS         diagKey = "fetch_recency_ms"
	attrMaxAgeMS               diagKey = "max_age_ms"
	attrGAVObservedAt          diagKey = "gav_observed_at"
	attrGAVObservedAtKnown     diagKey = "gav_observed_at_known"
	attrSGAVObservedAt         diagKey = "sgav_observed_at"
	attrSGAVObservedAtKnown    diagKey = "sgav_observed_at_known"
	attrPreviousSource         diagKey = "previous_source"
)

// diagnosticAttributeKeys is the fixed attribute allowlist. Records are
// constructed only through diagRecord, which drops anything else.
var diagnosticAttributeKeys = map[diagKey]struct{}{
	attrSource:                 {},
	attrRegion:                 {},
	attrOperator:               {},
	attrQueue:                  {},
	attrDateLabel:              {},
	attrRole:                   {},
	attrOutcome:                {},
	attrErrorClass:             {},
	attrReason:                 {},
	attrEpoch:                  {},
	attrAccepted:               {},
	attrFailed:                 {},
	attrSuspended:              {},
	attrUnusable:               {},
	attrUsable:                 {},
	attrFirstObservation:       {},
	attrObservedEmergencyState: {},
	attrObservedReason:         {},
	attrGAVState:               {},
	attrGAVReason:              {},
	attrSGAVState:              {},
	attrSGAVReason:             {},
	attrRetainedEmergencyState: {},
	attrRetainedStateKnown:     {},
	attrStartedAt:              {},
	attrStartedAtKnown:         {},
	attrDurationMS:             {},
	attrCounts:                 {},
	attrEvaluatedAt:            {},
	attrEvaluatedAtKnown:       {},
	attrLastSuccessAt:          {},
	attrLastSuccessAtKnown:     {},
	attrAgeMS:                  {},
	attrFetchRecencyMS:         {},
	attrMaxAgeMS:               {},
	attrGAVObservedAt:          {},
	attrGAVObservedAtKnown:     {},
	attrSGAVObservedAt:         {},
	attrSGAVObservedAtKnown:    {},
	attrPreviousSource:         {},
}

// Fixed reason-code sets. A caller value outside its set is never written, so
// raw problem text or payload-derived strings cannot leak through a reason
// field.
var (
	freshnessReasons = map[string]struct{}{
		"fetch_recency":         {},
		"no_success":            {},
		"incompatible":          {},
		"observation_age":       {},
		"unavailable_timestamp": {},
	}
	observedEvidenceReasons = map[string]struct{}{
		"active":       {},
		"clear":        {},
		"gav_invalid":  {},
		"sgav_invalid": {},
		"gav_stale":    {},
		"sgav_stale":   {},
		"unresolved":   {},
	}
	catalogueReasons = map[string]struct{}{
		"fresh_valid": {},
		"invalid":     {},
		"stale":       {},
	}
	selectionReasons = map[string]struct{}{
		"startup_primary_activation":      {},
		"primary_selected":                {},
		"fallback_after_primary_failure":  {},
		"fallback_after_primary_unusable": {},
	}
	emergencyStates = map[string]struct{}{
		"active":  {},
		"clear":   {},
		"unknown": {},
	}
	operatorRoles = map[string]struct{}{
		string(source.OperatorRolePrimary):  {},
		string(source.OperatorRoleFallback): {},
	}
	operatorOutcomes = map[string]struct{}{
		"accepted":  {},
		"suspended": {},
		"unusable":  {},
		"failed":    {},
	}
	errorClasses = map[string]struct{}{
		"none":                 {},
		"canceled":             {},
		"deadline_exceeded":    {},
		"validation":           {},
		"delivery":             {},
		"source":               {},
		"internal":             {},
		"not_found":            {},
		"conflict":             {},
		"not_published":        {},
		"unknown_schedule":     {},
		"source_unavailable":   {},
		"payload_incompatible": {},
		"unmapped_queue":       {},
		"region_unsupported":   {},
		"lookup_unsupported":   {},
		"unauthorized":         {},
		"rate_limited":         {},
		"recipient_blocked":    {},
		"expired_intent":       {},
		"refresh_conflict":     {},
		"lease_lost":           {},
	}
)

// diagRecord accumulates allowlisted attributes for one event.
type diagRecord struct {
	attrs []slog.Attr
}

func (r *diagRecord) add(key diagKey, value slog.Value) {
	if _, ok := diagnosticAttributeKeys[key]; !ok {
		return
	}
	r.attrs = append(r.attrs, slog.Attr{Key: string(key), Value: value})
}

func (r *diagRecord) str(key diagKey, value string) {
	if value == "" {
		return
	}
	r.add(key, slog.StringValue(value))
}

func (r *diagRecord) integer(key diagKey, value int) {
	r.add(key, slog.IntValue(value))
}

func (r *diagRecord) integer64(key diagKey, value int64) {
	r.add(key, slog.Int64Value(value))
}

func (r *diagRecord) boolean(key diagKey, value bool) {
	r.add(key, slog.BoolValue(value))
}

func (r *diagRecord) millis(key diagKey, value time.Duration) {
	r.add(key, slog.Int64Value(value.Milliseconds()))
}

// timestamp writes a credible instant, or omits it and records the companion
// known=false flag. A zero time.Time is never marshaled.
func (r *diagRecord) timestamp(key, knownKey diagKey, value time.Time) {
	if value.IsZero() {
		r.boolean(knownKey, false)
		return
	}
	r.add(key, slog.TimeValue(value.UTC()))
}

// code writes a fixed reason code only when it belongs to the supplied closed
// set.
func (r *diagRecord) code(key diagKey, value string, allowed map[string]struct{}) {
	if _, ok := allowed[value]; !ok {
		return
	}
	r.add(key, slog.StringValue(value))
}

func (r *diagRecord) role(value source.OperatorRole) {
	r.code(attrRole, string(value), operatorRoles)
}

// emergencyState writes a recognized emergency state; anything unrecognized is
// fail-closed as unknown so an observed or retained state is never rendered as
// clear by accident.
func (r *diagRecord) emergencyState(key diagKey, value string) {
	if _, ok := emergencyStates[value]; !ok {
		value = "unknown"
	}
	r.add(key, slog.StringValue(value))
}

// sourceDiagnostics owns transition memory and emits the fixed debug event set.
// All methods are safe on a nil receiver, with a nil logger, and with a nil
// clock. No work is done when debug logging is disabled.
type sourceDiagnostics struct {
	log *slog.Logger
	clk clock.Clock
	loc *time.Location

	mu        sync.Mutex
	outcomes  map[diagnosticsScope]outcomeState
	evidence  map[diagnosticsScope]evidenceState
	freshness map[freshnessScope]freshnessState
}

type diagnosticsScope struct {
	source   model.SourceID
	region   model.RegionID
	operator model.OperatorID
}

type outcomeState struct {
	outcome    string
	errorClass string
	role       string
}

type evidenceState struct {
	observed       string
	observedReason string
	gavState       string
	gavReason      string
	sgavState      string
	sgavReason     string
	retained       string
	retainedKnown  bool
}

type freshnessScope struct {
	source    model.SourceID
	region    model.RegionID
	operator  model.OperatorID
	queue     model.QueueKey
	dateLabel string
}

type freshnessState struct {
	usable   bool
	reason   string
	lastSeen time.Time
}

// freshnessObservation is one read-time freshness verdict for a scope.
type freshnessObservation struct {
	Source         model.SourceID
	Region         model.RegionID
	Operator       model.OperatorID
	Queue          model.QueueKey
	DateLabel      string
	Usable         bool
	Reason         string
	EvaluatedAt    time.Time
	LastSuccessAt  time.Time
	HasLastSuccess bool
	Age            time.Duration
	HasAge         bool
	FetchRecency   time.Duration
	MaxAge         time.Duration
}

// evidenceObservation is the observed GAV/SGAV diagnostic tuple for one
// official poll, including the retained episode state only when a successful
// durable write returned it.
type evidenceObservation struct {
	Source            model.SourceID
	Region            model.RegionID
	Operator          model.OperatorID
	ObservedState     string
	ObservedReason    string
	GAVState          string
	SGAVState         string
	GAVReason         string
	SGAVReason        string
	RetainedState     string
	RetainedKnown     bool
	FetchRecency      time.Duration
	GAVObservedAt     time.Time
	GAVHasObservedAt  bool
	SGAVObservedAt    time.Time
	SGAVHasObservedAt bool
	EvaluatedAt       time.Time
}

// newSourceDiagnostics builds the observer. A nil logger discards output and a
// nil clock uses wall-clock time; Europe/Kyiv is loaded once for the freshness
// date window.
func newSourceDiagnostics(log *slog.Logger, clk clock.Clock) *sourceDiagnostics {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	if clk == nil {
		clk = clock.SystemClock{}
	}
	loc, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		loc = time.UTC
	}
	return &sourceDiagnostics{
		log:       log,
		clk:       clk,
		loc:       loc,
		outcomes:  make(map[diagnosticsScope]outcomeState),
		evidence:  make(map[diagnosticsScope]evidenceState),
		freshness: make(map[freshnessScope]freshnessState),
	}
}

func (d *sourceDiagnostics) enabled() bool {
	return d != nil && d.log != nil && d.log.Enabled(context.Background(), slog.LevelDebug)
}

func (d *sourceDiagnostics) emit(msg string, record diagRecord) {
	d.log.LogAttrs(context.Background(), slog.LevelDebug, msg, record.attrs...)
}

// PollRound emits exactly one completion summary carrying the round's
// accepted, failed, suspended, and unusable outcome counts per declared region
// and role.
func (d *sourceDiagnostics) PollRound(round OperatorPollRound, duration time.Duration) {
	if !d.enabled() {
		return
	}
	var record diagRecord
	record.timestamp(attrStartedAt, attrStartedAtKnown, round.StartedAt)
	record.millis(attrDurationMS, duration)
	record.add(attrCounts, pollRoundCounts(round))
	d.emit(msgPollRound, record)
}

type pollScopeCounts struct {
	accepted  int
	failed    int
	suspended int
	unusable  int
}

type pollScopeKey struct {
	region model.RegionID
	role   source.OperatorRole
}

// pollRoundCounts builds the nested region/role count group. Region and role
// keys come only from declared outcome fields, and only allowlisted operator
// roles are rendered, so a caller cannot inject arbitrary group keys.
func pollRoundCounts(round OperatorPollRound) slog.Value {
	byScope := make(map[pollScopeKey]*pollScopeCounts)
	get := func(region model.RegionID, role source.OperatorRole) *pollScopeCounts {
		if _, ok := operatorRoles[string(role)]; !ok {
			return nil
		}
		key := pollScopeKey{region: region, role: role}
		scope, ok := byScope[key]
		if !ok {
			scope = &pollScopeCounts{}
			byScope[key] = scope
		}
		return scope
	}
	for _, result := range round.Results {
		scope := get(result.Region, result.Role)
		if scope == nil {
			continue
		}
		scope.accepted++
		if result.Suspended {
			scope.suspended++
		}
		if !operatorResultsUsable([]OperatorResult{result}) {
			scope.unusable++
		}
	}
	for _, failure := range round.Failures {
		if scope := get(failure.Region, failure.Role); scope != nil {
			scope.failed++
		}
	}

	regions := make([]model.RegionID, 0, len(byScope))
	seen := make(map[model.RegionID]struct{}, len(byScope))
	for key := range byScope {
		if _, ok := seen[key.region]; ok {
			continue
		}
		seen[key.region] = struct{}{}
		regions = append(regions, key.region)
	}
	sort.Slice(regions, func(i, j int) bool { return regions[i] < regions[j] })

	regionAttrs := make([]slog.Attr, 0, len(regions))
	for _, region := range regions {
		var roleAttrs []slog.Attr
		for _, role := range []source.OperatorRole{source.OperatorRoleFallback, source.OperatorRolePrimary} {
			scope, ok := byScope[pollScopeKey{region: region, role: role}]
			if !ok {
				continue
			}
			roleAttrs = append(roleAttrs, slog.Attr{
				Key: string(role),
				Value: slog.GroupValue(
					slog.Int(string(attrAccepted), scope.accepted),
					slog.Int(string(attrFailed), scope.failed),
					slog.Int(string(attrSuspended), scope.suspended),
					slog.Int(string(attrUnusable), scope.unusable),
				),
			})
		}
		regionAttrs = append(regionAttrs, slog.Attr{Key: string(region), Value: slog.GroupValue(roleAttrs...)})
	}
	if len(regionAttrs) == 0 {
		// slog's JSON handler omits empty groups entirely. Return an explicit
		// empty JSON object so an outcome-free round still carries `counts`.
		return slog.AnyValue(struct{}{})
	}
	return slog.GroupValue(regionAttrs...)
}

// OperatorOutcome records one operator scope's outcome and emits only when the
// outcome, error class, or role differs from the last recorded one.
func (d *sourceDiagnostics) OperatorOutcome(result OperatorResult) {
	if !d.enabled() {
		return
	}
	state := outcomeState{
		outcome: operatorOutcome(result),
		role:    string(result.Role),
	}
	d.emitOutcomeChange(diagnosticsScope{
		source:   result.Source,
		region:   result.Region,
		operator: result.Operator,
	}, state)
}

// OperatorFailure records a failed operator scope with its classified error.
func (d *sourceDiagnostics) OperatorFailure(failure OperatorFailure) {
	if !d.enabled() {
		return
	}
	state := outcomeState{
		outcome:    "failed",
		errorClass: apperr.Class(failure.Err),
		role:       string(failure.Role),
	}
	d.emitOutcomeChange(diagnosticsScope{
		source:   failure.Source,
		region:   failure.Region,
		operator: failure.Operator,
	}, state)
}

func (d *sourceDiagnostics) emitOutcomeChange(scope diagnosticsScope, state outcomeState) {
	d.mu.Lock()
	previous, ok := d.outcomes[scope]
	if ok && previous == state {
		d.mu.Unlock()
		return
	}
	d.outcomes[scope] = state
	d.mu.Unlock()

	var record diagRecord
	record.str(attrSource, string(scope.source))
	record.str(attrRegion, string(scope.region))
	record.str(attrOperator, string(scope.operator))
	record.role(source.OperatorRole(state.role))
	record.code(attrOutcome, state.outcome, operatorOutcomes)
	if state.errorClass != "" {
		record.code(attrErrorClass, state.errorClass, errorClasses)
	}
	d.emit(msgOperatorOutcomeChanged, record)
}

func operatorOutcome(result OperatorResult) string {
	if result.Suspended {
		return "suspended"
	}
	if !operatorResultsUsable([]OperatorResult{result}) {
		return "unusable"
	}
	return "accepted"
}

// Selection emits one event for a committed effective source change. It is
// never emitted for a same-target activation.
func (d *sourceDiagnostics) Selection(region model.RegionID, previous, selected model.SourceID, role source.OperatorRole, epoch int64, reason, errorClass string) {
	if !d.enabled() {
		return
	}
	if previous == selected {
		return
	}
	var record diagRecord
	record.str(attrRegion, string(region))
	record.str(attrPreviousSource, string(previous))
	record.str(attrSource, string(selected))
	record.role(role)
	record.integer64(attrEpoch, epoch)
	record.code(attrReason, reason, selectionReasons)
	if errorClass != "" {
		record.code(attrErrorClass, errorClass, errorClasses)
	}
	d.emit(msgSelectionChanged, record)
}

// SelectionUnavailable emits at most one class-only record when a selection
// commit outcome is not attributable. Cancellation emits nothing.
func (d *sourceDiagnostics) SelectionUnavailable(err error) {
	if err == nil || errors.Is(err, context.Canceled) {
		return
	}
	if !d.enabled() {
		return
	}
	var record diagRecord
	record.code(attrErrorClass, apperr.Class(err), errorClasses)
	d.emit(msgSelectionUnavailable, record)
}

// FreshnessSweep drops out-of-window date labels and then the
// least-recently-seen entries above the hard cap.
func (d *sourceDiagnostics) FreshnessSweep(now time.Time) {
	if !d.enabled() {
		return
	}
	if now.IsZero() {
		now = d.clk.Now()
	}
	d.mu.Lock()
	d.sweepLocked(now)
	d.mu.Unlock()
}

// Freshness records one scope's usability verdict. Out-of-window labels are
// ignored entirely; a miss inside the window is an explicit first observation.
func (d *sourceDiagnostics) Freshness(obs freshnessObservation) {
	if !d.enabled() {
		return
	}
	now := obs.EvaluatedAt
	if now.IsZero() {
		now = d.clk.Now()
	}
	scope := freshnessScope{
		source:    obs.Source,
		region:    obs.Region,
		operator:  obs.Operator,
		queue:     obs.Queue,
		dateLabel: obs.DateLabel,
	}
	if !d.inWindow(scope.dateLabel, now) {
		return
	}
	state := freshnessState{
		usable: obs.Usable,
		reason: fixedCode(obs.Reason, freshnessReasons),
	}

	d.mu.Lock()
	d.sweepLocked(now)
	previous, ok := d.freshness[scope]
	first := !ok
	changed := first || previous.usable != state.usable || previous.reason != state.reason
	state.lastSeen = now
	d.freshness[scope] = state
	for len(d.freshness) > freshnessScopeMaxEntries {
		d.evictOldestLocked()
	}
	d.mu.Unlock()

	if !changed {
		return
	}
	var record diagRecord
	record.str(attrSource, string(obs.Source))
	record.str(attrRegion, string(obs.Region))
	record.str(attrOperator, string(obs.Operator))
	record.str(attrQueue, string(obs.Queue))
	record.str(attrDateLabel, obs.DateLabel)
	record.boolean(attrUsable, obs.Usable)
	record.boolean(attrFirstObservation, first)
	if state.reason != "" {
		record.code(attrReason, state.reason, freshnessReasons)
	}
	record.timestamp(attrEvaluatedAt, attrEvaluatedAtKnown, obs.EvaluatedAt)
	if obs.HasLastSuccess {
		record.timestamp(attrLastSuccessAt, attrLastSuccessAtKnown, obs.LastSuccessAt)
	} else {
		record.boolean(attrLastSuccessAtKnown, false)
	}
	if obs.HasAge {
		record.millis(attrAgeMS, obs.Age)
	}
	if obs.FetchRecency > 0 {
		record.millis(attrFetchRecencyMS, obs.FetchRecency)
	}
	if obs.MaxAge > 0 {
		record.millis(attrMaxAgeMS, obs.MaxAge)
	}
	d.emit(msgFreshnessChanged, record)
}

// Evidence emits when the observed GAV/SGAV tuple or retained episode state
// changes. The observed verdict and retained state are always distinct fields.
func (d *sourceDiagnostics) Evidence(obs evidenceObservation) {
	if !d.enabled() {
		return
	}
	state := evidenceState{
		observed:       emergencyStateCode(obs.ObservedState),
		observedReason: fixedCode(obs.ObservedReason, observedEvidenceReasons),
		gavState:       emergencyStateCode(obs.GAVState),
		gavReason:      fixedCode(obs.GAVReason, catalogueReasons),
		sgavState:      emergencyStateCode(obs.SGAVState),
		sgavReason:     fixedCode(obs.SGAVReason, catalogueReasons),
		retainedKnown:  obs.RetainedKnown,
	}
	if obs.RetainedKnown {
		state.retained = emergencyStateCode(obs.RetainedState)
	}
	scope := diagnosticsScope{
		source:   obs.Source,
		region:   obs.Region,
		operator: obs.Operator,
	}

	d.mu.Lock()
	previous, ok := d.evidence[scope]
	if ok && previous == state {
		d.mu.Unlock()
		return
	}
	d.evidence[scope] = state
	d.mu.Unlock()

	var record diagRecord
	record.str(attrSource, string(scope.source))
	record.str(attrRegion, string(scope.region))
	record.str(attrOperator, string(scope.operator))
	record.emergencyState(attrObservedEmergencyState, state.observed)
	if state.observedReason != "" {
		record.code(attrObservedReason, state.observedReason, observedEvidenceReasons)
	}
	record.emergencyState(attrGAVState, state.gavState)
	if state.gavReason != "" {
		record.code(attrGAVReason, state.gavReason, catalogueReasons)
	}
	record.emergencyState(attrSGAVState, state.sgavState)
	if state.sgavReason != "" {
		record.code(attrSGAVReason, state.sgavReason, catalogueReasons)
	}
	if state.retainedKnown {
		record.emergencyState(attrRetainedEmergencyState, state.retained)
	}
	record.boolean(attrRetainedStateKnown, state.retainedKnown)
	if obs.FetchRecency > 0 {
		record.millis(attrFetchRecencyMS, obs.FetchRecency)
	}
	if obs.GAVHasObservedAt {
		record.timestamp(attrGAVObservedAt, attrGAVObservedAtKnown, obs.GAVObservedAt)
	} else {
		record.boolean(attrGAVObservedAtKnown, false)
	}
	if obs.SGAVHasObservedAt {
		record.timestamp(attrSGAVObservedAt, attrSGAVObservedAtKnown, obs.SGAVObservedAt)
	} else {
		record.boolean(attrSGAVObservedAtKnown, false)
	}
	record.timestamp(attrEvaluatedAt, attrEvaluatedAtKnown, obs.EvaluatedAt)
	d.emit(msgEvidenceChanged, record)
}

func fixedCode(value string, allowed map[string]struct{}) string {
	if _, ok := allowed[value]; !ok {
		return ""
	}
	return value
}

func emergencyStateCode(value string) string {
	if _, ok := emergencyStates[value]; !ok {
		return "unknown"
	}
	return value
}

// inWindow reports whether the literal YYYY-MM-DD label falls inside
// [Kyiv date-1, Kyiv date+1] for the evaluated instant.
func (d *sourceDiagnostics) inWindow(label string, now time.Time) bool {
	if label == "" {
		return false
	}
	day, err := time.ParseInLocation(time.DateOnly, label, d.loc)
	if err != nil {
		return false
	}
	local := now.In(d.loc)
	today := time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, d.loc)
	low := today.AddDate(0, 0, -freshnessScopeWindowDays)
	high := today.AddDate(0, 0, freshnessScopeWindowDays)
	return !day.Before(low) && !day.After(high)
}

func (d *sourceDiagnostics) sweepLocked(now time.Time) {
	for scope := range d.freshness {
		if !d.inWindow(scope.dateLabel, now) {
			delete(d.freshness, scope)
		}
	}
	for len(d.freshness) > freshnessScopeMaxEntries {
		d.evictOldestLocked()
	}
}

// evictOldestLocked removes the least-recently-seen entry, breaking ties on the
// scope tuple so eviction is deterministic.
func (d *sourceDiagnostics) evictOldestLocked() {
	var (
		found     bool
		oldestKey freshnessScope
		oldest    time.Time
	)
	for scope, state := range d.freshness {
		if !found || state.lastSeen.Before(oldest) || (state.lastSeen.Equal(oldest) && freshnessScopeLess(scope, oldestKey)) {
			found = true
			oldestKey = scope
			oldest = state.lastSeen
		}
	}
	if found {
		delete(d.freshness, oldestKey)
	}
}

func freshnessScopeLess(a, b freshnessScope) bool {
	switch {
	case a.source != b.source:
		return a.source < b.source
	case a.region != b.region:
		return a.region < b.region
	case a.operator != b.operator:
		return a.operator < b.operator
	case a.queue != b.queue:
		return a.queue < b.queue
	default:
		return a.dateLabel < b.dateLabel
	}
}
