package delivery

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"energy-mk/internal/identity"
	"energy-mk/internal/store"
)

// TimelinePrepareRequest is the final pre-send context for a timeline root.
// RawPayload is intentionally passed through: delivery never rewrites the
// frozen text or infers presentation from translated copy.
type TimelinePrepareRequest struct {
	IntentKey, RootKey, Kind, ProfileID, SourceID, RawPayload string
	UserID                                                    identity.UserID
	ChatID                                                    identity.ChatID
	Now                                                       time.Time
}

// TimelinePrepare is an attempt-local rendered root and its ordered tails.
// Tails are persisted only inside the transaction that accepts the root.
type TimelinePrepare struct {
	Text     string
	Group    string
	Tail     []store.FrozenIntent
	Suppress bool
	Reason   string
}

// FrozenTimelineRequest is the frozen identity and context of one tail at
// its own send-start. The app re-renders from the same evidence and compares
// complete output, not merely a snapshot digest.
type FrozenTimelineRequest struct {
	IntentKey, RootKey, Group, Kind, ProfileID, SourceID, RawPayload string
	UserID                                                           identity.UserID
	ChatID                                                           identity.ChatID
	Now                                                              time.Time
}

// FrozenTimelineVerdict reports whether the frozen attempt still holds.
// Unavailable covers required evidence that cannot be trusted or read.
type FrozenTimelineVerdict struct {
	Changed     bool
	Unavailable bool
}

// TimelineHook is implemented by the app layer, which owns schedule
// rendering and evidence. It is invoked inside delivery's claim-fenced
// transactions and performs no transport work.
type TimelineHook interface {
	PrepareTimeline(context.Context, *sql.Tx, TimelinePrepareRequest) (TimelinePrepare, error)
	CheckFrozenTimeline(context.Context, *sql.Tx, FrozenTimelineRequest) (FrozenTimelineVerdict, error)
}

// FrozenTimelineGroup derives a deterministic, root-scoped frozen group.
// Change-timeline variants share a prefix distinct from digest, publication,
// quiet and tomorrow-revision groups; the variant keeps two roots of one
// intent from colliding.
func FrozenTimelineGroup(rootKey, variant string) string {
	switch variant {
	case "timing_today", "upgrade_current":
		return changeTimelineGroupPrefix + variant + "|" + rootKey
	case "tomorrow_revision":
		return tomrevTimelineGroupPrefix + rootKey
	default:
		return ""
	}
}

func isTimelineGroup(group string) bool {
	return strings.HasPrefix(group, changeTimelineGroupPrefix) || strings.HasPrefix(group, tomrevTimelineGroupPrefix)
}

func timelinePresentationVariant(raw string) (variant string, valid bool) {
	var decoded struct {
		Presentation *struct {
			Version             int    `json:"version"`
			Variant             string `json:"variant"`
			RevisionID          string `json:"revision_id"`
			RevisionPublishedAt string `json:"revision_published_at"`
			FooterKnown         bool   `json:"footer_known"`
		} `json:"presentation"`
	}
	if err := json.Unmarshal([]byte(raw), &decoded); err != nil {
		return "", false
	}
	if decoded.Presentation == nil {
		return "", false
	}
	if decoded.Presentation.Version != 1 || decoded.Presentation.Variant == "" {
		return "", false
	}
	return decoded.Presentation.Variant, true
}

func isTimelineRoot(key, raw string) bool {
	variant, valid := timelinePresentationVariant(raw)
	if strings.HasPrefix(key, "chg|") {
		if valid && variant == "upgrade_future" {
			// A proven future-upgrade claim keeps the approaching path and is
			// semantically revalidated there.
			return false
		}
		if valid && (variant == "timing_today" || variant == "upgrade_current") {
			return true
		}
		// Missing or malformed persistent evidence on a change root must go
		// through the timeline hook, which fails closed without compact text.
		var legacy struct {
			Change      string `json:"change"`
			CertaintyTo string `json:"certainty_to"`
			Primary     *struct {
				Certainty string `json:"certainty"`
			} `json:"primary"`
		}
		_ = json.Unmarshal([]byte(raw), &legacy)
		if legacy.Change == "added" || legacy.CertaintyTo == "possible" ||
			(legacy.Primary != nil && legacy.Primary.Certainty == "possible") {
			// Ordinary added, downgrade and unrelated change paths remain
			// compact and unchanged.
			return false
		}
		return true
	}
	if strings.HasPrefix(key, "tomrev|") {
		// Every tomorrow revision needs structured evidence; missing or
		// malformed evidence is suppressed by the hook, never sent compact.
		return true
	}
	return false
}

// prepareTimelineTx renders a timeline root inside the caller's guarded
// send-start transaction, at the post-lock decision instant, after the claim
// and every other final fence have been validated. It persists nothing: the
// attempt-local text and tails are returned to the send-start decision and
// tails become durable only when root acceptance settles in finishSent.
func (o *Outbox) prepareTimelineTx(ctx context.Context, tx *sql.Tx, item claimed, profileID, sourceID, kind, rawPayload string, now time.Time) (TimelinePrepare, error) {
	if o.timelines == nil {
		return TimelinePrepare{Suppress: true, Reason: "timeline_hook_missing"}, nil
	}
	next, err := o.timelines.PrepareTimeline(ctx, tx, TimelinePrepareRequest{
		IntentKey: item.Key, RootKey: item.Key, Kind: kind,
		ProfileID: profileID, SourceID: sourceID, RawPayload: rawPayload,
		UserID: item.UserID, ChatID: item.ChatID, Now: now,
	})
	if err != nil {
		return TimelinePrepare{}, err
	}
	if len(next.Tail) > 0 && !isTimelineGroup(next.Group) {
		return TimelinePrepare{}, fmt.Errorf("delivery: timeline tail without timeline group")
	}
	return next, nil
}
