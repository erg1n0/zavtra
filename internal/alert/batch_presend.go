package alert

import (
	"context"
	"time"

	"energy-mk/internal/schedule/model"
)

// ConsumeScope routes the scope's unseen journal revisions and promotes newly
// urgent events using the engine's ordinary routing path. The caller supplies
// a BatchSource/BatchStore bound to one transaction, so revision routing,
// generation open, and the watermark advance commit together (the outbox
// final-pre-send transaction).
func (b *BatchEngine) ConsumeScope(ctx context.Context, profile Profile, scope BatchScope, now time.Time) error {
	return b.consumeScope(ctx, profile, scope, now)
}

// DigestAtPreSend re-runs the final digest check for a reserved generation and
// renders its parts from the given authoritative usable today snapshot and the
// same attempt's previous-day read (nil when missing or untrusted), both read
// in the caller's pre-send transaction. A false result means the generation
// must be suppressed with the returned reason without sending and without
// fallback text.
func DigestAtPreSend(profile Profile, generation BatchGeneration, state BatchState, today model.Snapshot, previous *model.Snapshot, now time.Time) ([]string, CloseReason, bool, error) {
	immediate := immediateWindows(state.Events)
	netEdits, digestEdits := netDigestWindows(generation.Baseline, state.Windows, immediate, now, profile.Settings.Lead)
	if netEdits == 0 {
		return nil, CloseNoop, false, nil
	}
	if digestEdits == 0 {
		return nil, CloseUrgentOnly, false, nil
	}
	parts, err := RenderDigest(profile, today, previous, now)
	if err != nil {
		return nil, "", false, err
	}
	return parts, "", true, nil
}
