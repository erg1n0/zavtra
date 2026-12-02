package app

import (
	"context"
	"database/sql"
	"fmt"
	"sort"
	"strings"

	"energy-mk/internal/schedule/model"
	"energy-mk/internal/store"
)

// regionActivation resolves the durable selected source and activation epoch
// per region. The legacy global activation row (empty region) covers every
// region without its own row, so the legacy single-source policy keeps the
// unchanged global path and a composite policy activates per region.
type regionActivation struct {
	legacy      model.SourceID
	legacyEpoch int64
	byRegion    map[model.RegionID]model.SourceID
	epochs      map[model.RegionID]int64
}

// selected returns the durable source of one region, falling back to the
// legacy global row.
func (r regionActivation) selected(region model.RegionID) model.SourceID {
	if source, ok := r.byRegion[region]; ok {
		return source
	}
	return r.legacy
}

// sourceCaseExpr renders a SQL expression that maps a region column onto the
// selected source for every activated region and the legacy row otherwise.
func (r regionActivation) sourceCaseExpr(regionCol string) (string, []any) {
	if len(r.byRegion) == 0 {
		return "?", []any{string(r.legacy)}
	}
	regions := make([]string, 0, len(r.byRegion))
	for region := range r.byRegion {
		regions = append(regions, string(region))
	}
	sort.Strings(regions)
	whens := make([]string, 0, len(regions))
	args := make([]any, 0, 2*len(regions)+1)
	for _, region := range regions {
		whens = append(whens, "WHEN ? THEN ?")
		args = append(args, region, string(r.byRegion[model.RegionID(region)]))
	}
	args = append(args, string(r.legacy))
	return "CASE " + regionCol + " " + strings.Join(whens, " ") + " ELSE ? END", args
}

// regionActivationQuerier is satisfied by *sql.DB and *sql.Tx.
type regionActivationQuerier interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

// loadRegionActivation reads the activation rows through any database/sql
// querier so both the pipeline cache and per-call readers resolve the same
// durable selection.
func loadRegionActivation(ctx context.Context, q regionActivationQuerier) (regionActivation, error) {
	rows, err := q.QueryContext(ctx, `SELECT COALESCE(region_id,''), source_id, epoch FROM source_activation`)
	if err != nil {
		return regionActivation{}, fmt.Errorf("app: read source activation: %w", store.Translate(err))
	}
	defer rows.Close()
	activation := regionActivation{
		byRegion: make(map[model.RegionID]model.SourceID),
		epochs:   make(map[model.RegionID]int64),
	}
	for rows.Next() {
		var region, source string
		var epoch int64
		if err := rows.Scan(&region, &source, &epoch); err != nil {
			return regionActivation{}, fmt.Errorf("app: scan source activation: %w", err)
		}
		if region == "" {
			activation.legacy = model.SourceID(source)
			activation.legacyEpoch = epoch
			continue
		}
		activation.byRegion[model.RegionID(region)] = model.SourceID(source)
		activation.epochs[model.RegionID(region)] = epoch
	}
	if err := rows.Err(); err != nil {
		return regionActivation{}, fmt.Errorf("app: read source activation: %w", err)
	}
	return activation, nil
}

// regionActivation reads the durable activation rows. The result is cached
// once a composite activation has committed region rows; the legacy path
// always resolves through the current global row and is never cached, so a
// process started before its first activation still sees the row when it
// appears. A failed read returns an error and leaves the cache untouched.
func (p *Pipeline) regionActivation(ctx context.Context) (regionActivation, error) {
	// Read the durable selection on each lookup so a cutover performed by
	// another process is observed immediately; the lease already serializes
	// writers, and reads are cheap enough for status and evaluation paths.
	return loadRegionActivation(ctx, p.db)
}

// selectedSource resolves the active publication source for one region and is
// the evaluator's RegionSource callback. A read failure keeps the legacy
// global source so evaluation never mixes sources silently.
func (p *Pipeline) selectedSource(region model.RegionID) model.SourceID {
	activation, err := p.regionActivation(context.Background())
	if err != nil {
		return p.source
	}
	return activation.selected(region)
}

// invalidateRegionActivation drops the cached source map after a source switch
// so subsequent reads observe the new durable selection.
func (p *Pipeline) invalidateRegionActivation() {
	p.regionsMu.Lock()
	p.regionsCache = nil
	p.regionsMu.Unlock()
}
