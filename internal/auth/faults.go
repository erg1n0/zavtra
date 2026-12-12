package auth

import (
	"context"
	"errors"
	"log/slog"

	"energy-mk/internal/apperr"
	"energy-mk/internal/logging"
)

// ErrInternalFault identifies a session-store or audit failure. It is
// deliberately separate from ErrNoSession, ErrSessionExpired, and ErrCSRF so
// callers can keep the ordinary denial paths silent while still failing closed.
var ErrInternalFault = errors.New("authentication internal fault")

// InternalFault is a typed internal authentication failure. Its message is
// fixed so no backend error text can reach a caller or a response; the
// underlying error stays reachable through errors.Is/errors.As. Stage is one
// of the bounded logging stage values ("session", "audit", "transaction").
type InternalFault struct {
	Stage string
	Err   error
}

// Error returns the fixed public text.
func (e *InternalFault) Error() string { return ErrInternalFault.Error() }

// Unwrap exposes the underlying failure for error classification.
func (e *InternalFault) Unwrap() error { return e.Err }

// Is reports membership of the ErrInternalFault sentinel.
func (e *InternalFault) Is(target error) bool { return target == ErrInternalFault }

const (
	actionSessionValidate = "session.validate"
	actionSessionLogout   = "session.logout"
)

// sessionFault classifies one session-store or audit failure, writes exactly
// one operational record, and returns the typed error. A fault already wrapped
// by an inner call is returned unchanged, so a transaction rollback never
// produces a second record.
func (s *Service) sessionFault(ctx context.Context, action, stage string, err error) error {
	if err == nil {
		return nil
	}
	var existing *InternalFault
	if errors.As(err, &existing) {
		return err
	}
	message := logging.MsgInternalAuthFault
	if stage == "audit" {
		message = logging.MsgInternalStorageFault
	}
	logging.EmitContext(ctx, s.logger, slog.LevelError, message,
		logging.Component("auth"),
		logging.Stage(stage),
		logging.Action(action),
		logging.ErrorClass(apperr.Class(err)),
	)
	return &InternalFault{Stage: stage, Err: err}
}
