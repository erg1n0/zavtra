-- Extend the immutable catalogue without changing historical migration 018.
DROP TRIGGER notification_reasons_no_insert;
INSERT INTO notification_reason_catalogue VALUES('digest_no_net_changes',1,'No schedule changes remain for this digest.');
CREATE TRIGGER notification_reasons_no_insert BEFORE INSERT ON notification_reason_catalogue BEGIN SELECT RAISE(ABORT,'reason catalogue is closed'); END;

-- Preserve existing version facts while replacing the closed terminal-code CHECK.
DROP TRIGGER deliveries_diagnostic_insert;
DROP TRIGGER deliveries_diagnostic_update;
ALTER TABLE deliveries ADD COLUMN terminal_description_version_021 INTEGER CHECK((terminal_reason_code IS NULL AND terminal_description_version_021 IS NULL) OR (terminal_reason_code IS NOT NULL AND terminal_description_version_021 IS NOT NULL AND terminal_description_version_021=1 AND terminal_reason_code IN ('expired','expired_before_window_end','quiet_hours','manual_pause','notifications_disabled','all_profiles_silenced','emergency_active','scope_changed','scope_mismatch','source_epoch_changed','activation_changed','source_unusable','applicability_unknown','stale_schedule','incompatible_source','missing_fetch','future_fetch','validation_error','refresh_unavailable','refresh_conflict','refresh_lease_lost','profile_missing','profile_changed','profile_deleted','recipient_missing','recipient_blocked','deletion_requested','boundary_timing_invalid','boundary_revision_missing','boundary_revision_changed','boundary_source_unhealthy','boundary_stale','boundary_ineligible','boundary_superseded','shutdown','cancelled_at_dispatch','announcement_cancelled','announcement_recipient_ineligible','malformed_payload','pacing_gate','batch_reserved','batch_hook_missing','batch_settings_off','batch_closed','batch_no_network','urgent_only','predecessor_terminal','predecessor_uncertain','superseded','digest_superseded','digest_no_net_changes','publication_superseded','publication_unavailable','retry_exhausted','delivery_rejected','permanent_failure','send_outcome_uncertain','restart_unknown','transport_network','transport_timeout','transport_permanent')));
UPDATE deliveries SET terminal_description_version_021=terminal_description_version;
ALTER TABLE deliveries DROP COLUMN terminal_description_version;
ALTER TABLE deliveries RENAME COLUMN terminal_description_version_021 TO terminal_description_version;

CREATE TRIGGER deliveries_diagnostic_insert BEFORE INSERT ON deliveries WHEN NEW.diagnostic_version=1 BEGIN
 SELECT CASE
 WHEN NEW.state IN ('sent','failed','uncertain','cancelled','skipped','blocked') AND NEW.terminal_at IS NULL THEN RAISE(ABORT,'terminal timestamp required')
 WHEN NEW.state IN ('failed','uncertain','cancelled','skipped','blocked') AND (NEW.terminal_reason_code IS NULL OR NEW.terminal_description_version IS NULL OR NEW.retry_disposition IS NULL) THEN RAISE(ABORT,'terminal reason required')
 WHEN NEW.state IN ('pending','in_flight','sent') AND (NEW.terminal_reason_code IS NOT NULL OR NEW.terminal_description_version IS NOT NULL OR NEW.terminal_attempt IS NOT NULL) THEN RAISE(ABORT,'unexpected terminal reason')
 WHEN NEW.state IN ('pending','in_flight') AND NEW.terminal_at IS NOT NULL THEN RAISE(ABORT,'nonterminal timestamp')
 END;
END;
CREATE TRIGGER deliveries_diagnostic_update BEFORE UPDATE ON deliveries WHEN NEW.diagnostic_version=1 BEGIN
 SELECT CASE
 WHEN NEW.state IN ('sent','failed','uncertain','cancelled','skipped','blocked') AND NEW.terminal_at IS NULL THEN RAISE(ABORT,'terminal timestamp required')
 WHEN NEW.state IN ('failed','uncertain','cancelled','skipped','blocked') AND (NEW.terminal_reason_code IS NULL OR NEW.terminal_description_version IS NULL OR NEW.retry_disposition IS NULL) THEN RAISE(ABORT,'terminal reason required')
 WHEN NEW.state IN ('pending','in_flight','sent') AND (NEW.terminal_reason_code IS NOT NULL OR NEW.terminal_description_version IS NOT NULL OR NEW.terminal_attempt IS NOT NULL) THEN RAISE(ABORT,'unexpected terminal reason')
 WHEN NEW.state IN ('pending','in_flight') AND NEW.terminal_at IS NOT NULL THEN RAISE(ABORT,'nonterminal timestamp')
 END;
END;
