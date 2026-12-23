package live

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"log/slog"
	"strings"
	"time"

	"energy-mk/internal/logging"
	"energy-mk/internal/source/svitlo"
	"energy-mk/internal/store"
)

var (
	// ErrHistoryGap identifies an ancillary metadata history failure. The
	// underlying regional request may proceed under its authoritative budget.
	ErrHistoryGap = errors.New("svitlo metadata history unavailable")
	// ErrHistoryInvalid identifies a caller-supplied history record that was
	// rejected before persistence.
	ErrHistoryInvalid = errors.New("svitlo metadata history input invalid")
)

// HistoryOption configures a HistoryRecorder.
type HistoryOption func(*HistoryRecorder)

// WithHistoryClock injects a deterministic clock.
func WithHistoryClock(now func() time.Time) HistoryOption {
	if now == nil {
		return func(*HistoryRecorder) {}
	}
	return func(r *HistoryRecorder) { r.now = now }
}

// WithHistoryLogger injects the structured logger used for closed Svitlo
// diagnostic records. A nil logger disables logging.
func WithHistoryLogger(log *slog.Logger) HistoryOption {
	return func(r *HistoryRecorder) { r.log = log }
}

// WithHistoryIDGenerator injects the generator for bounded attempt, group and
// result identifiers. The kind argument is "attempt", "group" or "result" and
// the returned value must have the form "svitlo-<kind>-<32 lowercase hex>".
func WithHistoryIDGenerator(next func(kind string) string) HistoryOption {
	if next == nil {
		return func(*HistoryRecorder) {}
	}
	return func(r *HistoryRecorder) { r.newID = next }
}

// HistoryRecorder records metadata-only Svitlo attempts and linked per-operator
// results through the reserved store APIs. It never admits raw bodies or
// creates publication-body links.
type HistoryRecorder struct {
	db    *sql.DB
	now   func() time.Time
	newID func(kind string) string
	log   *slog.Logger
}

// NewHistoryRecorder constructs a metadata-only Svitlo history recorder.
func NewHistoryRecorder(db *sql.DB, opts ...HistoryOption) (*HistoryRecorder, error) {
	if db == nil {
		return nil, ErrHistoryInvalid
	}
	r := &HistoryRecorder{
		db:    db,
		now:   time.Now,
		newID: randomHistoryID,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(r)
		}
	}
	if r.now == nil {
		r.now = time.Now
	}
	if r.newID == nil {
		r.newID = randomHistoryID
	}
	return r, nil
}

func randomHistoryID(kind string) string {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return ""
	}
	return "svitlo-" + kind + "-" + hex.EncodeToString(raw[:])
}

func validHistoryGeneratedID(kind, id string) bool {
	prefix := "svitlo-" + kind + "-"
	if len(id) != len(prefix)+32 || !strings.HasPrefix(id, prefix) {
		return false
	}
	for _, r := range id[len(prefix):] {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
			return false
		}
	}
	return true
}

func validHistoryRegionEndpoint(region, endpoint string) bool {
	return (region == "mykolaiv" && endpoint == "mykolaiv") ||
		(region == "dnipro" && (endpoint == "dnipro" || endpoint == "dnipro-cek")) ||
		(region == "odesa" && endpoint == "odesa")
}

func validHistoryRegionOperatorEndpoint(region, operator, endpoint string) bool {
	return (region == "mykolaiv" && operator == "mykolaivoblenergo" && endpoint == "mykolaiv") ||
		(region == "dnipro" && operator == "dnem" && endpoint == "dnipro") ||
		(region == "dnipro" && operator == "tsek" && endpoint == "dnipro-cek") ||
		(region == "odesa" && operator == "dtek-odesa" && endpoint == "odesa")
}

func validHistoryToken(raw string, max int) bool {
	return raw != "" && len(raw) <= max && strings.TrimSpace(raw) == raw
}

// AttemptSpec describes one metadata-only regional request attempt.
type AttemptSpec struct {
	GrantGeneration int64
	Region          string
	Endpoint        string
	PolicyRevision  int64
	Ordinal         int
	StartedAt       time.Time
}

// AttemptHandle identifies a recorded regional attempt and its group.
type AttemptHandle struct {
	AttemptID       string
	GroupID         string
	Region          string
	Endpoint        string
	GrantGeneration int64
	Persisted       bool
}

// AttemptCompletion carries bounded transport metadata for one attempt.
type AttemptCompletion struct {
	TransportClass   string
	HTTPSucceeded    bool
	HTTPStatus       int
	ElapsedMS        int64
	ReceivedBytes    int64
	ConnectionReused *bool
}

// StartAttempt reserves one metadata-only regional attempt as the coordinator
// of a new group. A history failure is an ancillary local gap: the returned
// handle is not persisted and the caller may still issue the budgeted request.
func (r *HistoryRecorder) StartAttempt(ctx context.Context, spec AttemptSpec) (AttemptHandle, error) {
	if r == nil || r.db == nil {
		return AttemptHandle{}, ErrHistoryInvalid
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if spec.GrantGeneration <= 0 || spec.PolicyRevision <= 0 ||
		!validHistoryRegionEndpoint(spec.Region, spec.Endpoint) {
		return AttemptHandle{}, ErrHistoryInvalid
	}
	if spec.Ordinal == 0 {
		spec.Ordinal = 1
	}
	if spec.Ordinal < 1 || spec.Ordinal > 64 {
		return AttemptHandle{}, ErrHistoryInvalid
	}
	started := spec.StartedAt
	if started.IsZero() {
		started = r.now()
	}
	started = started.UTC()

	attemptID := r.newID("attempt")
	groupID := r.newID("group")
	if !validHistoryGeneratedID("attempt", attemptID) || !validHistoryGeneratedID("group", groupID) {
		return AttemptHandle{}, ErrHistoryInvalid
	}
	handle := AttemptHandle{
		AttemptID:       attemptID,
		GroupID:         groupID,
		Region:          spec.Region,
		Endpoint:        spec.Endpoint,
		GrantGeneration: spec.GrantGeneration,
	}
	err := store.ReserveSvitloSourceAttempt(ctx, r.db, store.SvitloSourceAttempt{
		ID:              attemptID,
		GroupID:         groupID,
		GrantGeneration: spec.GrantGeneration,
		RegionID:        spec.Region,
		EndpointID:      spec.Endpoint,
		PolicyRevision:  spec.PolicyRevision,
		Ordinal:         spec.Ordinal,
		StartedAt:       started,
		Coordinator:     true,
	})
	if err != nil {
		r.emitGap(ctx, handle, "", "reserve", err)
		return handle, ErrHistoryGap
	}
	handle.Persisted = true
	r.emitAttempt(ctx, slog.LevelDebug, logging.MsgSvitloAttempt, handle, "ok", 1)
	return handle, nil
}

// CompleteAttempt records bounded transport metadata for a persisted attempt.
// A previously reported gap handle is a no-op returning ErrHistoryGap without
// emitting a duplicate gap record.
func (r *HistoryRecorder) CompleteAttempt(ctx context.Context, handle AttemptHandle, c AttemptCompletion) error {
	if r == nil || r.db == nil {
		return ErrHistoryInvalid
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if !handle.Persisted {
		return ErrHistoryGap
	}
	if !validAttemptTransportClass(c.TransportClass) ||
		c.ElapsedMS < 0 || c.ReceivedBytes < 0 ||
		(c.HTTPStatus != 0 && (c.HTTPStatus < 100 || c.HTTPStatus > 599)) {
		return ErrHistoryInvalid
	}
	err := store.CompleteSvitloSourceAttempt(ctx, r.db, handle.AttemptID, store.SvitloSourceAttemptCompletion{
		TransportClass:   c.TransportClass,
		HTTPSucceeded:    c.HTTPSucceeded,
		HTTPStatus:       c.HTTPStatus,
		ElapsedMS:        c.ElapsedMS,
		ReceivedBytes:    c.ReceivedBytes,
		ConnectionReused: c.ConnectionReused,
	})
	if err != nil {
		r.emitGap(ctx, handle, "", "complete", err)
		return ErrHistoryGap
	}
	r.emitAttempt(ctx, slog.LevelDebug, logging.MsgSvitloAttempt, handle, c.TransportClass, 1)
	return nil
}

func validAttemptTransportClass(class string) bool {
	switch class {
	case "ok", "transport", "read", "cancelled", "status", "timeout", "unknown":
		return true
	default:
		return false
	}
}

// ResultSpec describes one per-operator result sharing an attempt.
type ResultSpec struct {
	Operator      string
	Endpoint      string
	ParserVersion string
	StartedAt     time.Time
}

// ResultHandle identifies a recorded per-operator metadata result.
type ResultHandle struct {
	ResultID        string
	Operator        string
	Endpoint        string
	AttemptID       string
	GroupID         string
	Region          string
	GrantGeneration int64
	Persisted       bool
}

// BeginResult records a pending per-operator result and its consumption link to
// the shared attempt. Ineligible or healthy sibling operators never call it.
func (r *HistoryRecorder) BeginResult(ctx context.Context, handle AttemptHandle, spec ResultSpec) (ResultHandle, error) {
	if r == nil || r.db == nil {
		return ResultHandle{}, ErrHistoryInvalid
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if !handle.Persisted {
		return ResultHandle{Operator: spec.Operator, Endpoint: spec.Endpoint}, ErrHistoryGap
	}
	if !validHistoryRegionOperatorEndpoint(handle.Region, spec.Operator, spec.Endpoint) {
		return ResultHandle{}, ErrHistoryInvalid
	}
	if spec.ParserVersion == "" {
		spec.ParserVersion = svitlo.PageContractVersion
	}
	if !validHistoryToken(spec.ParserVersion, 128) {
		return ResultHandle{}, ErrHistoryInvalid
	}
	started := spec.StartedAt
	if started.IsZero() {
		started = r.now()
	}
	started = started.UTC()
	resultID := r.newID("result")
	if !validHistoryGeneratedID("result", resultID) {
		return ResultHandle{}, ErrHistoryInvalid
	}
	result := ResultHandle{
		ResultID:        resultID,
		Operator:        spec.Operator,
		Endpoint:        spec.Endpoint,
		AttemptID:       handle.AttemptID,
		GroupID:         handle.GroupID,
		Region:          handle.Region,
		GrantGeneration: handle.GrantGeneration,
	}
	err := store.BeginSvitloSourceResult(ctx, r.db, store.SvitloSourceResult{
		ID:              resultID,
		GroupID:         handle.GroupID,
		CoordinatorID:   handle.AttemptID,
		GrantGeneration: handle.GrantGeneration,
		RegionID:        handle.Region,
		OperatorID:      spec.Operator,
		EndpointID:      spec.Endpoint,
		RoundID:         handle.GroupID,
		ParserVersion:   spec.ParserVersion,
		StartedAt:       started,
	}, []string{handle.AttemptID})
	if err != nil {
		r.emitResultGap(ctx, result, "begin_result", err)
		return result, ErrHistoryGap
	}
	result.Persisted = true
	r.emitResult(ctx, slog.LevelDebug, logging.MsgSvitloOperatorResult, result, "pending", 1)
	return result, nil
}

// ResultCompletion records one terminal per-operator outcome.
type ResultCompletion struct {
	CompletedAt   time.Time
	ParseOutcome  string
	CommitOutcome string
	FailureStage  string
	FailureClass  string
	Changed       *bool
}

// FinalizeResult records one terminal per-operator metadata outcome. It never
// infers confirmed commit or a changed result.
func (r *HistoryRecorder) FinalizeResult(ctx context.Context, result ResultHandle, c ResultCompletion) error {
	if r == nil || r.db == nil {
		return ErrHistoryInvalid
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if !result.Persisted {
		return ErrHistoryGap
	}
	if c.CompletedAt.IsZero() {
		c.CompletedAt = r.now()
	}
	if !validParseOutcome(c.ParseOutcome) || !validCommitOutcome(c.CommitOutcome) ||
		!validFailureStage(c.FailureStage) || !validFailureClass(c.FailureClass) {
		return ErrHistoryInvalid
	}
	if c.Changed != nil && (c.ParseOutcome != "accepted" || c.CommitOutcome != "confirmed") {
		return ErrHistoryInvalid
	}
	var changed *bool
	if c.Changed != nil {
		v := *c.Changed
		changed = &v
	}
	err := store.FinalizeSvitloSourceResult(ctx, r.db, result.ResultID, store.SvitloSourceResultFinalization{
		CompletedAt:   c.CompletedAt.UTC(),
		ParseOutcome:  c.ParseOutcome,
		CommitOutcome: c.CommitOutcome,
		FailureStage:  c.FailureStage,
		FailureClass:  c.FailureClass,
		Changed:       changed,
	})
	if err != nil {
		r.emitResultGap(ctx, result, "finalize_result", err)
		return ErrHistoryGap
	}
	r.emitResult(ctx, slog.LevelDebug, logging.MsgSvitloOperatorResult, result, resultLogClass(c), 1)
	return nil
}

func validParseOutcome(outcome string) bool {
	switch outcome {
	case "accepted", "rejected", "failed":
		return true
	default:
		return false
	}
}

func validCommitOutcome(outcome string) bool {
	switch outcome {
	case "confirmed", "failed", "unknown", "unattempted":
		return true
	default:
		return false
	}
}

func validFailureStage(stage string) bool {
	switch stage {
	case "", "fetch", "parse", "validation", "commit", "lease", "cancelled", "storage":
		return true
	default:
		return false
	}
}

func validFailureClass(class string) bool {
	switch class {
	case "", "transport", "read", "status", "parse", "validation", "lease", "cancelled", "unknown", "storage", "capacity":
		return true
	default:
		return false
	}
}

func resultLogClass(c ResultCompletion) string {
	switch {
	case c.ParseOutcome == "rejected":
		return "rejected"
	case c.ParseOutcome == "failed":
		return "failed"
	case c.CommitOutcome == "unknown":
		return "unknown"
	case c.CommitOutcome == "failed":
		return "failed"
	case c.CommitOutcome == "unattempted":
		return "unattempted"
	case c.CommitOutcome == "confirmed":
		return "confirmed"
	default:
		return "accepted"
	}
}

// SealGroup freezes the expected per-operator result count for the group.
func (r *HistoryRecorder) SealGroup(ctx context.Context, handle AttemptHandle, expected int) error {
	if r == nil || r.db == nil {
		return ErrHistoryInvalid
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if !handle.Persisted {
		return ErrHistoryGap
	}
	if expected < 0 || expected > 16 {
		return ErrHistoryInvalid
	}
	if err := store.SealSvitloSourceGroup(ctx, r.db, handle.GroupID, expected); err != nil {
		r.emitGap(ctx, handle, "", "seal", err)
		return ErrHistoryGap
	}
	r.emitAttempt(ctx, slog.LevelDebug, logging.MsgSvitloAttempt, handle, "ok", int64(expected))
	return nil
}

// GroupOutcome returns the sealed shared-attempt outcome: accepted, failed or
// unknown. An unsealed or incomplete group is reported as an ancillary gap.
func (r *HistoryRecorder) GroupOutcome(ctx context.Context, handle AttemptHandle) (string, error) {
	if r == nil || r.db == nil {
		return "", ErrHistoryInvalid
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if !handle.Persisted {
		return "", ErrHistoryGap
	}
	outcome, err := store.SvitloSourceGroupOutcome(ctx, r.db, handle.GroupID)
	if err != nil {
		r.emitGap(ctx, handle, "", "group_outcome", err)
		return "", ErrHistoryGap
	}
	return outcome, nil
}

// LinkPublication records metadata-only correlation between a confirmed
// changed result and a Svitlo publication journal revision.
func (r *HistoryRecorder) LinkPublication(ctx context.Context, result ResultHandle, journalSeq int64) error {
	if r == nil || r.db == nil {
		return ErrHistoryInvalid
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if !result.Persisted {
		return ErrHistoryGap
	}
	if journalSeq <= 0 {
		return ErrHistoryInvalid
	}
	if err := store.LinkSvitloSourcePublication(ctx, r.db, result.ResultID, journalSeq); err != nil {
		r.emitResultGap(ctx, result, "link_publication", err)
		return ErrHistoryGap
	}
	r.emitResult(ctx, slog.LevelDebug, logging.MsgSvitloOperatorResult, result, "confirmed", 1)
	return nil
}

// Cleanup removes expired Svitlo metadata only. Other providers' history and
// evidence are untouched.
func (r *HistoryRecorder) Cleanup(ctx context.Context, now time.Time) (int, error) {
	if r == nil || r.db == nil {
		return 0, ErrHistoryInvalid
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if now.IsZero() {
		now = r.now()
	}
	removed, err := store.CleanupSvitloSourceHistory(ctx, r.db, now)
	if err != nil {
		r.emitGap(ctx, AttemptHandle{}, "", "cleanup", err)
		return 0, ErrHistoryGap
	}
	if removed > 0 {
		r.emitCleanup(ctx, int64(removed))
	}
	return removed, nil
}

func historyFailureClass(err error) string {
	switch {
	case errors.Is(err, context.Canceled):
		return "cancelled"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, store.ErrSvitloFence), errors.Is(err, store.ErrSvitloScope):
		return "fenced"
	default:
		var conflict *store.Conflict
		if errors.As(err, &conflict) {
			return "capacity"
		}
		return "history_gap"
	}
}

func (r *HistoryRecorder) emitGap(ctx context.Context, handle AttemptHandle, operator, operation string, err error) {
	if r.log == nil {
		return
	}
	_ = operation // operation names stay off the record; class carries the bounded cause.
	fields := append(attemptLogFields(handle, operator), logging.SvitloClass(historyFailureClass(err)))
	logging.EmitSvitloContext(ctx, r.log, slog.LevelWarn, logging.MsgSvitloHistoryGap, fields...)
}

func (r *HistoryRecorder) emitResultGap(ctx context.Context, result ResultHandle, operation string, err error) {
	if r.log == nil {
		return
	}
	_ = operation
	fields := append(resultLogFields(result), logging.SvitloClass(historyFailureClass(err)))
	logging.EmitSvitloContext(ctx, r.log, slog.LevelWarn, logging.MsgSvitloHistoryGap, fields...)
}

func (r *HistoryRecorder) emitAttempt(ctx context.Context, level slog.Level, msg string, handle AttemptHandle, class string, count int64) {
	if r.log == nil {
		return
	}
	fields := append(attemptLogFields(handle, ""), logging.SvitloClass(class), logging.SvitloCount(count))
	logging.EmitSvitloContext(ctx, r.log, level, msg, fields...)
}

func (r *HistoryRecorder) emitResult(ctx context.Context, level slog.Level, msg string, result ResultHandle, class string, count int64) {
	if r.log == nil {
		return
	}
	fields := append(resultLogFields(result), logging.SvitloClass(class), logging.SvitloCount(count))
	logging.EmitSvitloContext(ctx, r.log, level, msg, fields...)
}

func (r *HistoryRecorder) emitCleanup(ctx context.Context, count int64) {
	if r.log == nil {
		return
	}
	logging.EmitSvitloContext(ctx, r.log, slog.LevelDebug, logging.MsgSvitloCleanup,
		logging.SvitloComponent("source"),
		logging.SvitloSource("svitlo"),
		logging.SvitloClass("ok"),
		logging.SvitloCount(count),
	)
}

func attemptLogFields(handle AttemptHandle, operator string) []logging.SvitloField {
	return []logging.SvitloField{
		logging.SvitloComponent("source"),
		logging.SvitloSource("svitlo"),
		logging.SvitloRegion(handle.Region),
		logging.SvitloOperator(operator),
		logging.SvitloEndpoint(handle.Endpoint),
		logging.SvitloGrantGeneration(handle.GrantGeneration),
		logging.SvitloAttemptID(handle.AttemptID),
		logging.SvitloGroupID(handle.GroupID),
	}
}

func resultLogFields(result ResultHandle) []logging.SvitloField {
	return []logging.SvitloField{
		logging.SvitloComponent("source"),
		logging.SvitloSource("svitlo"),
		logging.SvitloRegion(result.Region),
		logging.SvitloOperator(result.Operator),
		logging.SvitloEndpoint(result.Endpoint),
		logging.SvitloGrantGeneration(result.GrantGeneration),
		logging.SvitloAttemptID(result.AttemptID),
		logging.SvitloGroupID(result.GroupID),
	}
}
