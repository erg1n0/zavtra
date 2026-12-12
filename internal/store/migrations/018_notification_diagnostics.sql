-- Additive only: version zero preserves unknown facts for existing and old writers.
CREATE TABLE notification_reason_catalogue (
 code TEXT NOT NULL,
 description_version INTEGER NOT NULL CHECK(description_version=1),
 description TEXT NOT NULL,
 PRIMARY KEY(code,description_version)
);
INSERT INTO notification_reason_catalogue VALUES
('expired',1,'Delivery expired before dispatch.'),
('expired_before_window_end',1,'Delivery expired before its relevant window ended.'),
('quiet_hours',1,'Quiet hours suppressed this notification.'),
('manual_pause',1,'Notifications are paused for this recipient.'),
('notifications_disabled',1,'Notifications are disabled for this profile.'),
('all_profiles_silenced',1,'All profiles for this recipient are silenced.'),
('emergency_active',1,'Active emergency conditions suppress this notification.'),
('snapshot_absent',1,'Required schedule snapshot is unavailable.'),
('snapshot_stale',1,'Required schedule snapshot is stale.'),
('snapshot_unpublished',1,'Required schedule snapshot has not been published.'),
('snapshot_unknown',1,'Schedule snapshot state cannot be determined.'),
('wrong_target_date',1,'Available schedule does not match the requested summary date.'),
('scope_changed',1,'Notification scope changed before dispatch.'),
('scope_mismatch',1,'Current schedule scope differs from the planned scope.'),
('source_epoch_changed',1,'Schedule source activation changed before dispatch.'),
('activation_changed',1,'Source activation changed before dispatch.'),
('source_unusable',1,'Current schedule source is not usable.'),
('applicability_unknown',1,'Current schedule applicability is unknown.'),
('stale_schedule',1,'Current schedule evidence is not usable.'),
('incompatible_source',1,'Current schedule source is incompatible with this notification.'),
('missing_fetch',1,'Required schedule evidence is unavailable.'),
('future_fetch',1,'Schedule evidence is not yet valid.'),
('validation_error',1,'Current schedule evidence failed validation.'),
('refresh_unavailable',1,'Current schedule evidence could not be refreshed.'),
('refresh_conflict',1,'Schedule evidence changed during refresh.'),
('refresh_lease_lost',1,'Schedule refresh ownership changed before validation.'),
('profile_missing',1,'Notification profile is unavailable.'),
('profile_changed',1,'Profile settings changed before dispatch.'),
('profile_deleted',1,'Profile deletion prevents delivery.'),
('recipient_missing',1,'Recipient profile is unavailable for this notification.'),
('recipient_blocked',1,'Recipient cannot receive messages from the bot.'),
('deletion_requested',1,'Recipient deletion prevents delivery.'),
('boundary_expired_during_pacing',1,'Quiet-boundary opportunity expired while awaiting delivery capacity.'),
('boundary_timing_invalid',1,'Quiet-boundary opportunity no longer matches the configured boundary.'),
('boundary_revision_missing',1,'Schedule evidence captured for the summary is no longer available.'),
('boundary_revision_changed',1,'New schedule evidence superseded this frozen summary.'),
('boundary_source_unhealthy',1,'Schedule source is not healthy enough for this summary.'),
('boundary_stale',1,'Current schedule evidence is too stale for this summary.'),
('boundary_ineligible',1,'Quiet-boundary summary is no longer eligible.'),
('boundary_superseded',1,'New schedule evidence superseded this frozen summary.'),
('summary_not_relevant',1,'The summary opportunity contains no relevant notification content.'),
('shutdown',1,'Shutdown prevented delivery before send start.'),
('cancelled_at_dispatch',1,'Notification was cancelled before dispatch.'),
('announcement_cancelled',1,'Announcement was cancelled before delivery.'),
('announcement_recipient_ineligible',1,'Recipient was ineligible for this announcement.'),
('malformed_payload',1,'Stored notification could not be safely decoded.'),
('pacing_gate',1,'Delivery could not pass the pacing gate before send start.'),
('batch_reserved',1,'A reserved delivery batch could not be dispatched.'),
('batch_hook_missing',1,'Required batch delivery handler is unavailable.'),
('batch_settings_off',1,'Notification settings disabled this batch.'),
('batch_closed',1,'The notification batch was already closed.'),
('batch_no_network',1,'Batch policy did not permit an individual delivery.'),
('urgent_only',1,'Batch policy retained only urgent notifications.'),
('predecessor_terminal',1,'An earlier multipart notification ended before this part could be sent.'),
('predecessor_uncertain',1,'An earlier multipart notification has an uncertain outcome; later parts will not be sent.'),
('superseded',1,'Newer schedule evidence superseded this notification.'),
('digest_superseded',1,'Newer schedule changes superseded this digest.'),
('publication_superseded',1,'Newer schedule publication superseded this notification.'),
('publication_unavailable',1,'Required schedule publication is unavailable.'),
('retry_exhausted',1,'Retry limit was reached after a known failure.'),
('delivery_rejected',1,'Delivery service returned a known non-acceptance response.'),
('permanent_failure',1,'Delivery service established a permanent non-acceptance failure.'),
('send_outcome_uncertain',1,'Delivery may have been accepted; it will not be retried.'),
('restart_unknown',1,'Process stopped after send start; acceptance cannot be established, so this notification will not be retried.'),
('transport_network',1,'Transport failed before acceptance could be established.'),
('transport_timeout',1,'Transport timed out; acceptance may be unknown.'),
('transport_permanent',1,'Transport established a permanent non-acceptance failure.');
CREATE TRIGGER notification_reasons_no_insert BEFORE INSERT ON notification_reason_catalogue BEGIN SELECT RAISE(ABORT,'reason catalogue is closed'); END;
CREATE TRIGGER notification_reasons_no_update BEFORE UPDATE ON notification_reason_catalogue BEGIN SELECT RAISE(ABORT,'reason catalogue is immutable'); END;
CREATE TRIGGER notification_reasons_no_delete BEFORE DELETE ON notification_reason_catalogue BEGIN SELECT RAISE(ABORT,'reason catalogue is immutable'); END;

ALTER TABLE intents ADD COLUMN diagnostic_version INTEGER NOT NULL DEFAULT 0 CHECK(diagnostic_version IN (0,1));
ALTER TABLE intents ADD COLUMN planned_at TEXT;
ALTER TABLE intents ADD COLUMN schedule_source TEXT;
ALTER TABLE intents ADD COLUMN schedule_region TEXT;
ALTER TABLE intents ADD COLUMN schedule_operator TEXT;
ALTER TABLE intents ADD COLUMN schedule_queue TEXT;
ALTER TABLE intents ADD COLUMN schedule_date TEXT;
ALTER TABLE intents ADD COLUMN trigger_code TEXT CHECK(trigger_code IN ('prewarning','late_warning','start','change','digest','cancellation','restoration','tomorrow_publication','tomorrow_revision','quiet_prewindow','quiet_postwindow','resume_summary','emergency_warning','announcement_dispatch'));
ALTER TABLE intents ADD COLUMN trigger_basis TEXT CHECK(trigger_basis IN ('configured_lead','yellow_plus_five','interval_start','interval_end','publication_observed','quiet_boundary','batch_deadline','resume_observed','emergency_observed','dispatch_now'));
ALTER TABLE intents ADD COLUMN trigger_at TEXT;
ALTER TABLE intents ADD COLUMN event_start_at TEXT;
ALTER TABLE intents ADD COLUMN event_end_at TEXT;
ALTER TABLE intents ADD COLUMN revision_id TEXT;
ALTER TABLE intents ADD COLUMN part_index INTEGER;
ALTER TABLE intents ADD COLUMN part_count INTEGER CHECK((part_count IS NULL AND part_index IS NULL) OR (part_count IS NOT NULL AND part_index IS NOT NULL AND part_index>=1 AND part_index<=part_count));
ALTER TABLE intents ADD COLUMN predecessor_intent_id TEXT REFERENCES intents(id);
CREATE INDEX intents_diagnostic_page ON intents(planned_at,id);
CREATE INDEX intents_diagnostic_scope_page ON intents(schedule_region,schedule_operator,schedule_queue,planned_at,id);
CREATE INDEX intents_diagnostic_predecessor ON intents(predecessor_intent_id) WHERE predecessor_intent_id IS NOT NULL;
CREATE TRIGGER intents_diagnostic_admission BEFORE INSERT ON intents WHEN NEW.diagnostic_version=1 BEGIN
 SELECT CASE WHEN NEW.planned_at IS NULL OR NEW.trigger_code IS NULL OR NEW.trigger_basis IS NULL OR NEW.trigger_at IS NULL THEN RAISE(ABORT,'incomplete planned facts') END;
 SELECT CASE WHEN NEW.trigger_code='announcement_dispatch' AND (NEW.schedule_source IS NOT NULL OR NEW.schedule_region IS NOT NULL OR NEW.schedule_operator IS NOT NULL OR NEW.schedule_queue IS NOT NULL OR NEW.schedule_date IS NOT NULL OR NEW.revision_id IS NOT NULL OR NEW.event_start_at IS NOT NULL OR NEW.event_end_at IS NOT NULL) THEN RAISE(ABORT,'announcement has schedule facts') END;
END;
CREATE TRIGGER intents_diagnostic_immutable BEFORE UPDATE OF diagnostic_version,planned_at,schedule_source,schedule_region,schedule_operator,schedule_queue,schedule_date,trigger_code,trigger_basis,trigger_at,event_start_at,event_end_at,revision_id,part_index,part_count,predecessor_intent_id ON intents
WHEN OLD.diagnostic_version=1 AND (NEW.diagnostic_version IS NOT OLD.diagnostic_version OR NEW.planned_at IS NOT OLD.planned_at OR NEW.schedule_source IS NOT OLD.schedule_source OR NEW.schedule_region IS NOT OLD.schedule_region OR NEW.schedule_operator IS NOT OLD.schedule_operator OR NEW.schedule_queue IS NOT OLD.schedule_queue OR NEW.schedule_date IS NOT OLD.schedule_date OR NEW.trigger_code IS NOT OLD.trigger_code OR NEW.trigger_basis IS NOT OLD.trigger_basis OR NEW.trigger_at IS NOT OLD.trigger_at OR NEW.event_start_at IS NOT OLD.event_start_at OR NEW.event_end_at IS NOT OLD.event_end_at OR NEW.revision_id IS NOT OLD.revision_id OR NEW.part_index IS NOT OLD.part_index OR NEW.part_count IS NOT OLD.part_count OR NEW.predecessor_intent_id IS NOT OLD.predecessor_intent_id)
BEGIN SELECT RAISE(ABORT,'planned facts are immutable'); END;

ALTER TABLE deliveries ADD COLUMN diagnostic_version INTEGER NOT NULL DEFAULT 0 CHECK(diagnostic_version IN (0,1));
ALTER TABLE deliveries ADD COLUMN terminal_at TEXT;
ALTER TABLE deliveries ADD COLUMN terminal_reason_code TEXT;
ALTER TABLE deliveries ADD COLUMN terminal_description_version INTEGER CHECK((terminal_reason_code IS NULL AND terminal_description_version IS NULL) OR (terminal_reason_code IS NOT NULL AND terminal_description_version IS NOT NULL AND terminal_description_version=1 AND terminal_reason_code IN ('expired','expired_before_window_end','quiet_hours','manual_pause','notifications_disabled','all_profiles_silenced','emergency_active','scope_changed','scope_mismatch','source_epoch_changed','activation_changed','source_unusable','applicability_unknown','stale_schedule','incompatible_source','missing_fetch','future_fetch','validation_error','refresh_unavailable','refresh_conflict','refresh_lease_lost','profile_missing','profile_changed','profile_deleted','recipient_missing','recipient_blocked','deletion_requested','boundary_timing_invalid','boundary_revision_missing','boundary_revision_changed','boundary_source_unhealthy','boundary_stale','boundary_ineligible','boundary_superseded','shutdown','cancelled_at_dispatch','announcement_cancelled','announcement_recipient_ineligible','malformed_payload','pacing_gate','batch_reserved','batch_hook_missing','batch_settings_off','batch_closed','batch_no_network','urgent_only','predecessor_terminal','predecessor_uncertain','superseded','digest_superseded','publication_superseded','publication_unavailable','retry_exhausted','delivery_rejected','permanent_failure','send_outcome_uncertain','restart_unknown','transport_network','transport_timeout','transport_permanent')));
ALTER TABLE deliveries ADD COLUMN terminal_attempt INTEGER CHECK(terminal_attempt>0);
ALTER TABLE deliveries ADD COLUMN retry_disposition TEXT CHECK(retry_disposition IN ('retry_scheduled','no_retry_known_failure','no_retry_possible_acceptance','not_retryable_before_send','not_applicable'));
CREATE INDEX deliveries_diagnostic_terminal ON deliveries(terminal_at,id);

ALTER TABLE delivery_attempts ADD COLUMN diagnostic_version INTEGER NOT NULL DEFAULT 0 CHECK(diagnostic_version IN (0,1));
ALTER TABLE delivery_attempts ADD COLUMN transport_stage TEXT CHECK(transport_stage IN ('claim','preflight','send_start','pacing','transport','response','settlement','recovery'));
ALTER TABLE delivery_attempts ADD COLUMN transport_class TEXT CHECK(transport_class IN ('none','network_unavailable','timeout','connection_reset','http_response','api_rejection','unknown'));
ALTER TABLE delivery_attempts ADD COLUMN http_status INTEGER CHECK(typeof(http_status)='integer' AND http_status BETWEEN 100 AND 599 OR http_status IS NULL);
ALTER TABLE delivery_attempts ADD COLUMN api_status INTEGER CHECK(typeof(api_status)='integer' AND api_status BETWEEN 100 AND 599 OR api_status IS NULL);
ALTER TABLE delivery_attempts ADD COLUMN transmission_knowledge TEXT CHECK(transmission_knowledge IN ('not_attempted','pre_transmission_failure','response_received','acceptance_unknown','restart_unknown'));
ALTER TABLE delivery_attempts ADD COLUMN retry_disposition TEXT CHECK(retry_disposition IN ('retry_scheduled','no_retry_known_failure','no_retry_possible_acceptance','not_retryable_before_send','not_applicable'));

-- Only version-one writers opt into completeness; old writers remain valid.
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
