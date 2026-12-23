package app

import (
	"context"
	"database/sql"
	"os"
	"strings"
	"time"

	"energy-mk/internal/config"
	"energy-mk/internal/store"
	"energy-mk/internal/svitloauth"
)

type svitloReadGate struct {
	allowed    bool
	generation int64
}

type svitloReadGateKey struct{}

func withSvitloReadGate(ctx context.Context, allowed bool, generation int64) context.Context {
	return context.WithValue(ctx, svitloReadGateKey{}, svitloReadGate{allowed: allowed, generation: generation})
}

func svitloReadGateFromContext(ctx context.Context) (bool, int64) {
	gate, ok := ctx.Value(svitloReadGateKey{}).(svitloReadGate)
	if !ok || !gate.allowed || gate.generation <= 0 {
		return false, 0
	}
	return true, gate.generation
}

// gateSvitloRead enforces the current deployment manifest before any
// production read of reserved Svitlo selection evidence. Writable boundaries
// persist a fence through Enforce; caller transactions only verify read-only
// and suppress reserved evidence without unsafe writes.
func (p *Pipeline) gateSvitloRead(ctx context.Context, reader appSQLReader) context.Context {
	if p == nil || p.svitlo == nil {
		return withSvitloReadGate(ctx, false, 0)
	}
	if _, isTx := reader.(*sql.Tx); isTx {
		allowed, generation := p.readOnlySvitloGate(ctx, reader)
		return withSvitloReadGate(ctx, allowed, generation)
	}
	state, err := p.svitlo.Enforce(ctx)
	if err != nil || !state.Active || state.ManifestDigest == "" || state.Generation <= 0 {
		return withSvitloReadGate(ctx, false, 0)
	}
	snapshot, present, err := p.svitlo.provider.Current()
	if err != nil || !present || snapshot.Digest != state.ManifestDigest {
		return withSvitloReadGate(ctx, false, 0)
	}
	at := p.svitlo.now().UTC()
	if at.Before(snapshot.Grant.NotBefore) || !at.Before(snapshot.Grant.ExpiresAt) {
		return withSvitloReadGate(ctx, false, 0)
	}
	return withSvitloReadGate(ctx, true, state.Generation)
}

func (p *Pipeline) readOnlySvitloGate(ctx context.Context, reader appSQLReader) (bool, int64) {
	if p == nil || p.svitlo == nil {
		return false, 0
	}
	snapshot, present, err := p.svitlo.provider.Current()
	if err != nil || !present || snapshot.Digest == "" {
		return false, 0
	}
	at := p.svitlo.now().UTC()
	if at.Before(snapshot.Grant.NotBefore) || !at.Before(snapshot.Grant.ExpiresAt) {
		return false, 0
	}
	var generation int64
	var state, digest string
	err = reader.QueryRowContext(ctx, `
SELECT h.generation,g.state,g.manifest_digest
FROM svitlo_authorization_head h
JOIN svitlo_authorization_generations g ON g.generation=h.generation
WHERE h.id=1`).Scan(&generation, &state, &digest)
	if err != nil || generation <= 0 || state != store.SvitloStateActive || digest != snapshot.Digest {
		return false, 0
	}
	return true, generation
}

// previewSvitloReadGeneration enforces the configured deployment manifest
// read-only for the standalone preview reader, which has no writable Pipeline.
func previewSvitloReadGeneration(ctx context.Context, conn *sql.Conn, now time.Time) int64 {
	path := strings.TrimSpace(os.Getenv(config.EnvSvitloFallbackManifest))
	if path == "" {
		return 0
	}
	provider := svitloauth.NewProviderWithClock(path, func() time.Time { return now })
	snapshot, present, err := provider.Current()
	if err != nil || !present || snapshot.Digest == "" {
		return 0
	}
	var generation int64
	var state, digest string
	err = conn.QueryRowContext(ctx, `
SELECT h.generation,g.state,g.manifest_digest
FROM svitlo_authorization_head h
JOIN svitlo_authorization_generations g ON g.generation=h.generation
WHERE h.id=1`).Scan(&generation, &state, &digest)
	if err != nil || generation <= 0 || state != store.SvitloStateActive || digest != snapshot.Digest {
		return 0
	}
	return generation
}
