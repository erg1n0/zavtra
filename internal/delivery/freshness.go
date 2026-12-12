package delivery

import (
	"context"
	"database/sql"
	"errors"
)

// ErrPublicationUnavailable reports that no authoritative usable snapshot
// remains for a publication identity, so a frozen publication part cannot be
// sent as current. The PublicationFreshness implementation returns it wrapped
// from Superseded; commitSendStart cancels the part as publication_unavailable
// instead of treating the attempt as superseded or as a read failure.
var ErrPublicationUnavailable = errors.New("delivery: publication unavailable")

// DigestIdentity is the scope of one digest root and its frozen continuation
// parts. ProfileID and SourceID come from the claimed intent row; the rest is
// decoded from the part payload.
type DigestIdentity struct {
	ProfileID, SourceID, RegionID, OperatorID, QueueKey, DateLabel string
}

// DigestFreshness reports whether a newer digest root for the same scope has
// already begun or completed delivery. It is implemented in the app layer and
// consulted inside the send-start transaction.
type DigestFreshness interface {
	// SupersededByNewerDigest reports whether a digest root other than
	// rootIntentID for the same profile/scope/date has begun or completed
	// delivery after the root's creation. A query failure must be returned
	// as an error: a failed read sends nothing.
	SupersededByNewerDigest(ctx context.Context, tx *sql.Tx, identity DigestIdentity, rootIntentID string) (superseded bool, err error)
}

// PublicationIdentity is the scope of one frozen tomorrow-publication part.
// ProfileID and SourceID come from the claimed intent row; the rest is decoded
// from the part payload.
type PublicationIdentity struct {
	ProfileID, SourceID, RegionID, OperatorID, QueueKey, DateLabel, SnapshotDigest string
}

// PublicationFreshness reports whether a frozen publication part still
// carries the latest authoritative revision. It is implemented in the app
// layer and consulted inside the send-start transaction.
type PublicationFreshness interface {
	// Superseded reports whether SnapshotDigest is no longer the latest
	// authoritative published revision for the identity's source/scope/date.
	// It returns an error wrapping ErrPublicationUnavailable when no
	// authoritative usable snapshot remains, and any other failure as a
	// plain error: a failed read sends nothing.
	Superseded(ctx context.Context, tx *sql.Tx, identity PublicationIdentity) (superseded bool, err error)
}
