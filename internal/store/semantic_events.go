package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// SemanticEventKey identifies one source-neutral schedule event for re-key
// safety. Subject must be the exact semantic_subject already persisted for the
// event (alert.EventSubject output), not a dedup key, adapter interval id or
// revision identity.
type SemanticEventKey struct {
	ProfileID string
	Kind      string
	Subject   string
}

func (k SemanticEventKey) validate() error {
	if k.ProfileID == "" || !safeFact(k.ProfileID, 128) {
		return &DecisionMappingError{Field: "semantic event profile"}
	}
	if k.Kind == "" || !safeFact(k.Kind, 64) {
		return &DecisionMappingError{Field: "semantic event kind"}
	}
	if k.Subject == "" || len(k.Subject) > 512 {
		return &DecisionMappingError{Field: "semantic event subject"}
	}
	for _, c := range k.Subject {
		if c < 0x20 || c == 0x7f {
			return &DecisionMappingError{Field: "semantic event subject"}
		}
	}
	return nil
}

// SemanticEventOutcome reports an already committed accepted (sent) or
// uncertain outcome for a semantic event. It is deliberately independent of
// dedup_key, adapter interval id, source_id, source_epoch, revision and trigger
// instant, so a re-keyed warning cannot replay an event whose earlier key was
// accepted or may have been accepted. A genuinely moved interval has a
// different Subject and is therefore not reserved.
//
// Pending, held and sending work is not reported: existing dedup, held-blocker
// and send-start guards remain responsible for that concurrency. This read does
// not replace outbox send-start/settlement guards.
type SemanticEventOutcome struct {
	Reserved bool
	// State is "sent" or "uncertain" when Reserved; empty otherwise.
	State string
	// IntentID is the private identity of the strongest matching committed row.
	IntentID string
}

// SemanticEventReservationTx answers the reservation question inside the
// caller's transaction, so re-key cancellation/insertion can share one atomic
// decision. It issues one bounded SELECT (LIMIT 1) and never writes; a lost or
// concurrent commit is observed by the caller's normal transaction semantics.
func SemanticEventReservationTx(ctx context.Context, tx *sql.Tx, key SemanticEventKey) (SemanticEventOutcome, error) {
	if tx == nil {
		return SemanticEventOutcome{}, errors.New("semantic event reservation: nil transaction")
	}
	if err := key.validate(); err != nil {
		return SemanticEventOutcome{}, err
	}
	var reserved SemanticEventOutcome
	var state string
	err := tx.QueryRowContext(ctx, `
SELECT id,state FROM intents
WHERE profile_id=? AND kind=? AND semantic_subject=?
 AND state IN ('sent','uncertain')
ORDER BY CASE state WHEN 'sent' THEN 0 ELSE 1 END, updated_at DESC, id DESC
LIMIT 1`, key.ProfileID, key.Kind, key.Subject).Scan(&reserved.IntentID, &state)
	if errors.Is(err, sql.ErrNoRows) {
		return SemanticEventOutcome{}, nil
	}
	if err != nil {
		return SemanticEventOutcome{}, fmt.Errorf("read semantic event reservation: %w", Translate(err))
	}
	reserved.Reserved, reserved.State = true, state
	return reserved, nil
}

// SemanticEventReservation runs the bounded SELECT in a short transaction for
// callers without an existing transaction. It never writes; callers that also
// mutate notification state must use SemanticEventReservationTx in their own
// transaction instead.
func SemanticEventReservation(ctx context.Context, db *sql.DB, key SemanticEventKey) (reservation SemanticEventOutcome, err error) {
	if err := key.validate(); err != nil {
		return SemanticEventOutcome{}, err
	}
	err = WithTx(ctx, db, func(tx *sql.Tx) error {
		reservation, err = SemanticEventReservationTx(ctx, tx, key)
		return err
	})
	if err != nil {
		return SemanticEventOutcome{}, err
	}
	return reservation, nil
}
