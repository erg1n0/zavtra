package app

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
	"energy-mk/internal/source/miyinvertor"
	"energy-mk/internal/source/offenergy"
	"energy-mk/internal/store"
)

// historyGroup serializes admissions so exactly one successful reservation owns
// the coordinator and every concurrent request receives a distinct ordinal.
type historyGroup struct {
	db              *sql.DB
	logger          *slog.Logger
	mu              sync.Mutex
	id, coordinator string
	ordinal         int
	attempts        []historyAttempt
	resultAttempts  map[string][]historyAttempt
	incomplete      bool
}

type historyAttempt struct {
	id, endpoint string
	body         []byte
	availability string
	succeeded    bool
}

func newHistoryGroup(db *sql.DB, logger *slog.Logger) *historyGroup {
	return &historyGroup{db: db, logger: logger}
}

func historyID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

func (g *historyGroup) Reserve(ctx context.Context, sourceID, region, endpoint string) (string, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	id, err := historyID()
	if err != nil {
		return "", err
	}
	if g.id == "" {
		g.id, err = historyID()
		if err != nil {
			return "", err
		}
	}
	ordinal := g.ordinal + 1
	err = store.ReserveSourceHistoryAttempt(ctx, g.db, store.SourceHistoryAttempt{ID: id, GroupID: g.id, Source: sourceID, Region: region, Endpoint: endpoint, Ordinal: ordinal, StartedAt: time.Now(), Coordinator: g.coordinator == ""})
	if err != nil {
		g.incomplete = true
		g.logGap(ctx, "reserve")
		return "", err
	}
	g.ordinal = ordinal
	if g.coordinator == "" {
		g.coordinator = id
	}
	g.attempts = append(g.attempts, historyAttempt{id: id, endpoint: endpoint})
	return id, nil
}

// CaptureBody borrows the endpoint input until the round completes. Oversized
// inputs are classified without retaining their backing allocation.
func (g *historyGroup) CaptureBody(_ context.Context, id string, body []byte) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for i := range g.attempts {
		if g.attempts[i].id != id {
			continue
		}
		if len(body) > 4194304 {
			g.attempts[i].availability = "raw_too_large"
		} else {
			g.attempts[i].body = body
			g.attempts[i].availability = "available"
		}
		return
	}
}

func (g *historyGroup) Finish(ctx context.Context, id string, f source.AttemptFacts) error {
	var status any
	if f.Status >= 100 && f.Status <= 599 {
		status = f.Status
	}
	elapsed := f.Elapsed.Milliseconds()
	if elapsed < 0 {
		elapsed = 0
	}
	if elapsed > 2592000000 {
		elapsed = 2592000000
	}
	bytes := f.Bytes
	if bytes < 0 {
		bytes = 0
	}
	if bytes > 1099511627776 {
		bytes = 1099511627776
	}
	class := f.Class
	if class == "" && f.Succeeded {
		class = "ok"
	}
	// The durable transport catalogue has no size class. Pair read with the
	// result's fetch/capacity classification to retain this distinct outcome.
	if class == "size" {
		class = "read"
	}
	switch class {
	case "ok", "transport", "read", "cancelled", "status", "timeout", "unknown":
	default:
		class = "unknown"
	}
	err := store.WithTx(ctx, g.db, func(tx *sql.Tx) error {
		result, err := tx.ExecContext(ctx, `UPDATE source_attempts SET http_succeeded=?,http_status=?,elapsed_ms=?,received_bytes=?,transport_class=?,connection_reused=? WHERE attempt_id=? AND fetch_group_id=? AND transport_class='pending'`, f.Succeeded, status, elapsed, bytes, class, f.Reused, id, g.id)
		if err != nil {
			return err
		}
		n, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if n != 1 {
			return fmt.Errorf("history attempt unavailable")
		}
		return nil
	})
	g.mu.Lock()
	for i := range g.attempts {
		if g.attempts[i].id == id {
			g.attempts[i].succeeded = f.Succeeded
			if !f.Succeeded {
				g.attempts[i].availability = "failed"
			}
			break
		}
	}
	g.mu.Unlock()
	if err != nil {
		g.logGap(ctx, "finish")
	}
	return err
}

func (g *historyGroup) logGap(ctx context.Context, operation string) {
	if g.logger != nil {
		g.logger.WarnContext(ctx, "source history unavailable", "component", "source_history", "operation", operation)
	}
}

func (g *historyGroup) beginResult(ctx context.Context, sourceID, region, operator string, catalogueOnly ...bool) string {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.coordinator == "" || len(g.attempts) == 0 {
		return ""
	}
	id, err := historyID()
	if err != nil {
		g.logGap(ctx, "result_id")
		return ""
	}
	version := miyinvertor.PayloadStructureVersion
	if sourceID == "official" {
		version = offenergy.PayloadVersion
	}
	successful := make(map[string]bool, len(g.attempts))
	for _, attempt := range g.attempts {
		if attempt.succeeded {
			successful[attempt.endpoint] = true
		}
	}
	attempts := make([]string, 0, len(g.attempts))
	for _, attempt := range g.attempts {
		if len(catalogueOnly) != 0 && catalogueOnly[0] && attempt.endpoint != "gav" && attempt.endpoint != "sgav" {
			continue
		}
		if sourceID == string(miyinvertor.SourceID) {
			scope, err := miyinvertor.ScopeForPage(miyinvertor.Page(attempt.endpoint))
			if err != nil || scope.Operator != model.OperatorID(operator) {
				continue
			}
		}
		if successful[attempt.endpoint] && !attempt.succeeded {
			continue
		}
		attempts = append(attempts, attempt.id)
	}
	err = store.BeginSourceHistoryResult(ctx, g.db, store.SourceHistoryResult{ID: id, GroupID: g.id, CoordinatorID: g.coordinator, Source: sourceID, Region: region, Operator: operator, RoundID: g.id, ParserVersion: version, StartedAt: time.Now()}, attempts)
	if err != nil {
		g.logGap(ctx, "result")
		return ""
	}
	if g.resultAttempts == nil {
		g.resultAttempts = make(map[string][]historyAttempt)
	}
	for _, attempt := range g.attempts {
		for _, selectedID := range attempts {
			if attempt.id == selectedID {
				g.resultAttempts[id] = append(g.resultAttempts[id], attempt)
				break
			}
		}
	}
	return id
}

type historyResultKey struct{}
type catalogueHistoryResultKey struct{}

type historyResultState struct {
	group                       *historyGroup
	id                          string
	parse, commit, stage, class string
}

func (s *historyResultState) finish(ctx context.Context) {
	if s == nil || s.id == "" || s.commit == "confirmed" {
		return
	}
	if err := store.FinalizeSourceHistoryResult(ctx, s.group.db, s.id, store.SourceHistoryFinalization{
		CompletedAt: time.Now(), ParseOutcome: s.parse, CommitOutcome: s.commit,
		FailureStage: s.stage, FailureClass: s.class,
	}); err != nil {
		s.group.logGap(ctx, "finalize")
	}
	if s.parse == "rejected" {
		s.group.admitBodies(ctx, s.id, "parser_rejection", nil)
	}
}

func (g *historyGroup) seal(ctx context.Context, expected int) {
	if g.coordinator == "" || g.incomplete {
		return
	}
	if err := store.SealSourceHistoryGroup(ctx, g.db, g.id, expected); err != nil {
		g.logGap(ctx, "seal")
	}
}

func (g *historyGroup) accept(ctx context.Context, id string, changed bool, revisions ...store.PublicationRevision) {
	if id == "" {
		return
	}
	if err := store.FinalizeAcceptedSourceHistory(ctx, g.db, id, time.Now(), &changed); err != nil {
		g.logGap(ctx, "accept")
		return
	}
	if changed {
		g.admitBodies(ctx, id, "changed_publication", revisions)
	}
}

// admitBodies chooses the last successful captured attempt for each endpoint.
// Admission and compression happen after the authoritative round transaction.
func (g *historyGroup) admitBodies(ctx context.Context, id, purpose string, revisions []store.PublicationRevision) {
	selected := make(map[string]historyAttempt)
	for _, attempt := range g.resultAttempts[id] {
		_, ok := selected[attempt.endpoint]
		if !ok || attempt.succeeded {
			selected[attempt.endpoint] = attempt
		}
	}
	for endpoint, attempt := range selected {
		var selectedID string
		availability := attempt.availability
		if attempt.succeeded {
			selectedID = attempt.id
			if availability == "" {
				availability = "missing"
			}
		} else if availability == "" {
			availability = "missing"
		} else if availability != "raw_too_large" && availability != "compressed_too_large" && availability != "capacity" && availability != "storage_failure" && availability != "unavailable" {
			availability = "failed"
		}
		format := "html"
		if endpoint == "gpv" || endpoint == "time_series" || endpoint == "active" || endpoint == "gav" || endpoint == "sgav" {
			format = "json"
		}
		body := store.SourceHistoryBody{ResultID: id, Endpoint: endpoint, Purpose: purpose, Format: format, CreatedAt: time.Now(), SelectedAttemptID: selectedID}
		if availability == "available" {
			body.Raw = attempt.body
		} else {
			body.Availability = availability
		}
		availability, err := store.AdmitSourceHistoryBody(ctx, g.db, body)
		if err != nil {
			g.logGap(ctx, "body")
			continue
		}
		if purpose != "changed_publication" || availability != "available" {
			continue
		}
		for _, revision := range revisions {
			if revision.Appended {
				if err := store.LinkSourceHistoryPublicationBody(ctx, g.db, id, endpoint, revision.Seq); err != nil {
					g.logGap(ctx, "body_link")
				}
			}
		}
	}
}

func (s *historyResultState) finalizeCatalogue(ctx context.Context) {
	if s.id == "" {
		return
	}
	if err := store.FinalizeSourceHistoryResult(ctx, s.group.db, s.id, store.SourceHistoryFinalization{
		CompletedAt: time.Now(), ParseOutcome: "catalogue_only", CommitOutcome: "confirmed",
	}); err != nil {
		s.group.logGap(ctx, "finalize")
		return
	}
	s.commit = "confirmed"
}
