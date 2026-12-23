package store

import "errors"

var (
	// ErrSvitloAuthorization identifies an invalid grant manifest or reconciliation request.
	ErrSvitloAuthorization = errors.New("invalid svitlo authorization")
	// ErrSvitloFence identifies a changed authorization, policy or operator generation.
	ErrSvitloFence = errors.New("svitlo authorization or policy fence changed")
	// ErrSvitloScope identifies an unauthorized reserved scope or binding.
	ErrSvitloScope = errors.New("svitlo reserved scope not authorized")
	// ErrSvitloBudget identifies a request-budget, cooldown or concurrency refusal.
	ErrSvitloBudget = errors.New("svitlo request budget denied")
	// ErrSvitloReservation identifies an invalid or unavailable request reservation.
	ErrSvitloReservation = errors.New("svitlo request reservation invalid")
	// ErrSvitloReservationStarted identifies a started reservation that cannot be released.
	ErrSvitloReservationStarted = errors.New("svitlo request reservation already started")
	// ErrSvitloCoverage identifies missing, corrupt or invalid Svitlo coverage.
	ErrSvitloCoverage = errors.New("invalid svitlo snapshot coverage")
	// ErrSvitloCoverageMissing identifies a Svitlo snapshot without explicit coverage.
	ErrSvitloCoverageMissing = errors.New("missing svitlo snapshot coverage")
	// ErrSvitloObservation identifies an invalid, missing or fenced observation.
	ErrSvitloObservation = errors.New("invalid svitlo observation")
	// ErrSvitloHistory identifies an invalid or unavailable Svitlo history record.
	ErrSvitloHistory = errors.New("svitlo source history unavailable")
)
