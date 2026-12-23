package delivery

import (
	"context"
	"database/sql/driver"
	"errors"

	"energy-mk/internal/apperr"
	"energy-mk/internal/store"
)

// itemFailure is a failure attributable to one claimed delivery while the
// durable store remains usable. It carries the exact claim so the pass can
// settle that item with the existing token-conditional transaction, exclude it
// for the remainder of the pass, and keep unrelated due work moving. Every
// wrapped cause remains matchable with errors.Is/errors.As.
type itemFailure struct {
	item      claimed
	cause     error
	reason    string
	claimOnly bool
}

func (e *itemFailure) Error() string {
	if e == nil {
		return "delivery: item failure"
	}
	return "delivery: item " + e.item.Key + ": " + e.cause.Error()
}

func (e *itemFailure) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

// IsItemScopedFailure reports whether an error carries a delivery-item failure
// boundary. Global callers use it to continue service operation without
// treating the error as a worker-ending fault.
func IsItemScopedFailure(err error) bool {
	var failure *itemFailure
	return errors.As(err, &failure)
}

// failClosedCause identifies failures that are never item-scoped: an
// uncertain commit, an invariant violation, a lost fencing lease, a cancelled
// operation, or a broken database connection. Those must propagate without a
// disposition, transport call, or recovery/replay inference.
func failClosedCause(err error) bool {
	if err == nil {
		return false
	}
	var mapping *store.DecisionMappingError
	var storage interface{ DiagnosticStorageFailure() }
	var settlement interface{ SettlementFailure() }
	switch {
	case errors.Is(err, store.ErrUncertainCommit),
		errors.Is(err, apperr.ErrLeaseLost),
		errors.Is(err, context.Canceled),
		errors.Is(err, context.DeadlineExceeded),
		errors.Is(err, driver.ErrBadConn),
		errors.As(err, &mapping),
		errors.As(err, &storage),
		errors.As(err, &settlement):
		return true
	default:
		return false
	}
}

// newItemFailure marks a failure while the item is still claimed. claimOnly
// records a candidate that failed before its claim mutation committed: it can
// be excluded from this pass but has no claim to settle.
func newItemFailure(item claimed, reason string, cause error, claimOnly bool) error {
	if cause == nil {
		return nil
	}
	if reason == "" {
		reason = "validation_error"
	}
	if failClosedCause(cause) {
		return cause
	}
	return &itemFailure{item: item, cause: cause, reason: reason, claimOnly: claimOnly}
}

// settleItemFailure resolves an identifiable item failure under the existing
// token-conditional preflight transaction. It creates no attempt, contacts no
// transport, and does nothing when another writer already settled the claim.
func (o *Outbox) settleItemFailure(ctx context.Context, failure *itemFailure) error {
	if failure == nil || failure.claimOnly || failure.item.DeliveryID == "" {
		return nil
	}
	return o.finishPreflight(ctx, failure.item, "skipped", 0, failure.reason)
}

// itemFailureReason names the bounded catalogue reason for a pre-send failure
// that remains attributable to one item. Unknown causes use validation_error;
// no raw error text is persisted or logged by this mapping.
func itemFailureReason(err error) string {
	switch {
	case errors.Is(err, ErrSvitloCoverage):
		return "scope_mismatch"
	case errors.Is(err, ErrScheduleRefreshAuthorityChanged), errors.Is(err, ErrScheduleRefreshActivationChanged):
		return "source_epoch_changed"
	default:
		return "validation_error"
	}
}
