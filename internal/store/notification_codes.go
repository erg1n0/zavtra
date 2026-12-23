package store

import (
	"context"
	"database/sql"
	"fmt"
)

// ReasonCode admits only version-one catalogue tokens, never descriptions.
type ReasonCode string

func (v ReasonCode) Validate() error {
	return closed("reason", string(v), "expired expired_before_window_end quiet_hours manual_pause notifications_disabled all_profiles_silenced emergency_active snapshot_absent snapshot_stale snapshot_unpublished snapshot_unknown wrong_target_date scope_changed scope_mismatch source_epoch_changed activation_changed source_unusable applicability_unknown stale_schedule incompatible_source missing_fetch future_fetch validation_error refresh_unavailable refresh_conflict refresh_lease_lost profile_missing profile_changed profile_deleted recipient_missing recipient_blocked deletion_requested boundary_expired_during_pacing boundary_timing_invalid boundary_revision_missing boundary_revision_changed boundary_source_unhealthy boundary_stale boundary_ineligible boundary_superseded prewindow_retired summary_not_relevant shutdown cancelled_at_dispatch announcement_cancelled announcement_recipient_ineligible malformed_payload pacing_gate batch_reserved batch_hook_missing batch_settings_off batch_closed batch_no_network urgent_only predecessor_terminal predecessor_uncertain superseded digest_superseded digest_no_net_changes publication_superseded publication_unavailable retry_exhausted delivery_rejected permanent_failure send_outcome_uncertain restart_unknown transport_network transport_timeout transport_permanent")
}

// ReasonDescription returns only the immutable catalogue sentence. Callers cannot
// supply or override either the description or its version.
func ReasonDescription(ctx context.Context, tx *sql.Tx, code ReasonCode) (string, int, error) {
	if err := code.Validate(); err != nil {
		return "", 0, err
	}
	var description string
	if err := tx.QueryRowContext(ctx, `SELECT description FROM notification_reason_catalogue WHERE code=? AND description_version=1`, string(code)).Scan(&description); err != nil {
		return "", 0, fmt.Errorf("read notification reason: %w", Translate(err))
	}
	return description, 1, nil
}

type TransportStage string

func (v TransportStage) Validate() error {
	return closed("stage", string(v), "claim preflight send_start pacing transport response settlement recovery")
}

type TransportClass string

func (v TransportClass) Validate() error {
	return closed("transport class", string(v), "none network_unavailable timeout connection_reset http_response api_rejection unknown")
}

type TransmissionKnowledge string

func (v TransmissionKnowledge) Validate() error {
	return closed("transmission", string(v), "not_attempted pre_transmission_failure response_received acceptance_unknown restart_unknown")
}

type RetryDisposition string

func (v RetryDisposition) Validate() error {
	return closed("retry", string(v), "retry_scheduled no_retry_known_failure no_retry_possible_acceptance not_retryable_before_send not_applicable")
}

// AttemptFacts holds bounded observed transport facts. Zero status means NULL;
// no exception, provider description, body, or request data is accepted.
type AttemptFacts struct {
	Stage                 TransportStage
	Class                 TransportClass
	Transmission          TransmissionKnowledge
	Retry                 RetryDisposition
	HTTPStatus, APIStatus int
}

func (f AttemptFacts) Validate() error {
	for _, err := range []error{f.Stage.Validate(), f.Class.Validate(), f.Transmission.Validate(), f.Retry.Validate()} {
		if err != nil {
			return err
		}
	}
	for _, n := range []int{f.HTTPStatus, f.APIStatus} {
		if n != 0 && (n < 100 || n > 599) {
			return &DecisionMappingError{Field: "status"}
		}
	}
	if (f.HTTPStatus != 0 || f.APIStatus != 0) && f.Transmission != "response_received" {
		return &DecisionMappingError{Field: "response status"}
	}
	return nil
}
