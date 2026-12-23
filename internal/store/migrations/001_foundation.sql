CREATE TABLE schema_migrations (position INTEGER PRIMARY KEY CHECK (position > 0), version TEXT NOT NULL UNIQUE, sha256 TEXT NOT NULL CHECK (length(sha256)=64 AND sha256 NOT GLOB '*[^0-9a-f]*'), applied_at TEXT NOT NULL DEFAULT (strftime ('%Y-%m-%dT%H:%M:%fZ', 'now')));

CREATE TABLE users (id INTEGER PRIMARY KEY, chat_id INTEGER NOT NULL UNIQUE, username TEXT, display_name TEXT NOT NULL DEFAULT '', photo_file_id TEXT, timezone TEXT NOT NULL DEFAULT 'Europe/Kyiv', blocked INTEGER NOT NULL DEFAULT 0 CHECK(blocked IN (0,1)), deletion_requested INTEGER NOT NULL DEFAULT 0 CHECK(deletion_requested IN (0,1)), created_at TEXT NOT NULL, updated_at TEXT NOT NULL, language_code TEXT NOT NULL DEFAULT '');

CREATE TABLE regions (id TEXT PRIMARY KEY, name TEXT NOT NULL, enabled INTEGER NOT NULL DEFAULT 0 CHECK (enabled IN (0,1)));

CREATE TABLE operators (id TEXT NOT NULL, region_id TEXT NOT NULL REFERENCES regions (id), name TEXT NOT NULL, PRIMARY KEY (region_id, id));

CREATE TABLE queues (region_id TEXT NOT NULL, operator_id TEXT NOT NULL, queue_key TEXT NOT NULL, name TEXT NOT NULL DEFAULT '', PRIMARY KEY (region_id, operator_id, queue_key), FOREIGN KEY (region_id, operator_id) REFERENCES operators (region_id, id));

CREATE TABLE profiles (id TEXT PRIMARY KEY, user_id INTEGER NOT NULL, region_id TEXT NOT NULL, operator_id TEXT NOT NULL, queue_key TEXT NOT NULL, active INTEGER NOT NULL DEFAULT 1 CHECK(active IN (0,1)), deletion_requested INTEGER NOT NULL DEFAULT 0 CHECK(deletion_requested IN (0,1)), dnd_start TEXT, dnd_end TEXT, paused_until TEXT, notifications_enabled INTEGER NOT NULL DEFAULT 1 CHECK(notifications_enabled IN (0,1)), created_at TEXT NOT NULL, updated_at TEXT NOT NULL, lead_minutes INTEGER NOT NULL DEFAULT 15, alert_prewarning INTEGER NOT NULL DEFAULT 1 CHECK(alert_prewarning IN (0,1)), alert_start INTEGER NOT NULL DEFAULT 1 CHECK(alert_start IN (0,1)), alert_change INTEGER NOT NULL DEFAULT 1 CHECK(alert_change IN (0,1)), alert_cancel INTEGER NOT NULL DEFAULT 1 CHECK(alert_cancel IN (0,1)), alert_restoration INTEGER NOT NULL DEFAULT 1 CHECK(alert_restoration IN (0,1)), alert_tomorrow_publication INTEGER NOT NULL DEFAULT 1 CHECK(alert_tomorrow_publication IN (0,1)), alert_tomorrow_revision INTEGER NOT NULL DEFAULT 1 CHECK(alert_tomorrow_revision IN (0,1)), emergency_bypass INTEGER NOT NULL DEFAULT 0 CHECK(emergency_bypass IN (0,1)), localities TEXT NOT NULL DEFAULT '[]', pause_cleared_at TEXT, profile_name TEXT NOT NULL DEFAULT 'home' CHECK(profile_name IN ('home','work','family')), FOREIGN KEY (region_id, operator_id, queue_key) REFERENCES queues(region_id, operator_id, queue_key), FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE);

CREATE TABLE queue_mappings (source_id TEXT NOT NULL, region_id TEXT NOT NULL, operator_id TEXT NOT NULL, external_id TEXT NOT NULL, queue_key TEXT NOT NULL, verified_at TEXT, PRIMARY KEY (source_id, region_id, operator_id, external_id), FOREIGN KEY (region_id, operator_id, queue_key) REFERENCES queues (region_id, operator_id, queue_key));

CREATE TABLE snapshots (id TEXT PRIMARY KEY, source_id TEXT NOT NULL, region_id TEXT NOT NULL, operator_id TEXT NOT NULL, queue_key TEXT NOT NULL, date_label TEXT NOT NULL CHECK(length(date_label)=10 AND date_label GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]'), publication_state TEXT NOT NULL CHECK(publication_state IN ('scheduled','no_scheduled_outages','unpublished','unknown')), fetched_at TEXT NOT NULL, published_at TEXT, has_published_at INTEGER NOT NULL DEFAULT 0 CHECK(has_published_at IN (0,1)), first_observed_at TEXT NOT NULL, payload_version TEXT NOT NULL, canonical_digest TEXT NOT NULL, offset_mismatch INTEGER NOT NULL DEFAULT 0 CHECK(offset_mismatch IN (0,1)), stale INTEGER NOT NULL DEFAULT 0 CHECK(stale IN (0,1)), unavailable_reason TEXT NOT NULL DEFAULT '', source_role TEXT NOT NULL DEFAULT '', FOREIGN KEY (region_id, operator_id, queue_key) REFERENCES queues(region_id, operator_id, queue_key), CHECK((has_published_at=0 AND published_at IS NULL) OR (has_published_at=1 AND published_at IS NOT NULL)), UNIQUE (source_id, region_id, operator_id, queue_key, date_label));

CREATE TABLE intervals (snapshot_id TEXT NOT NULL REFERENCES snapshots (id) ON DELETE CASCADE, interval_id TEXT NOT NULL, queue_key TEXT NOT NULL, date_label TEXT NOT NULL, start_utc TEXT NOT NULL CHECK (length(start_utc)>=20 AND substr(start_utc,11,1)='T' AND substr(start_utc,-1)='Z' AND julianday(start_utc) IS NOT NULL), end_utc TEXT NOT NULL CHECK (length(end_utc)>=20 AND substr(end_utc,11,1)='T' AND substr(end_utc,-1)='Z' AND julianday(end_utc) IS NOT NULL), certainty TEXT NOT NULL CHECK (certainty IN ('definite','possible')), CHECK (julianday(end_utc)>julianday(start_utc)), PRIMARY KEY (snapshot_id, interval_id));

CREATE TABLE scheduler_leases (name TEXT PRIMARY KEY, owner TEXT NOT NULL, expires_at TEXT NOT NULL, generation INTEGER NOT NULL DEFAULT 0);

CREATE TABLE admin_users (id TEXT PRIMARY KEY, username TEXT NOT NULL UNIQUE, password_hash TEXT NOT NULL, totp_secret_encrypted BLOB NOT NULL, last_totp_step INTEGER, failed_attempts INTEGER NOT NULL DEFAULT 0 CHECK (failed_attempts>=0), locked_until TEXT, disabled INTEGER NOT NULL DEFAULT 0 CHECK (disabled IN (0,1)), created_at TEXT NOT NULL, updated_at TEXT NOT NULL);

CREATE TABLE recovery_codes (id TEXT PRIMARY KEY, admin_user_id TEXT NOT NULL REFERENCES admin_users (id) ON DELETE CASCADE, code_hash TEXT NOT NULL UNIQUE, used_at TEXT, created_at TEXT NOT NULL);

CREATE TABLE sessions (token_hash TEXT PRIMARY KEY, admin_user_id TEXT NOT NULL REFERENCES admin_users (id) ON DELETE CASCADE, csrf_token_hash TEXT NOT NULL, created_at TEXT NOT NULL, last_seen_at TEXT NOT NULL, expires_at TEXT NOT NULL, revoked_at TEXT);

CREATE TABLE announcement_templates (id TEXT PRIMARY KEY, name TEXT NOT NULL, body TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL, deleted_at TEXT DEFAULT NULL);

CREATE TABLE announcements (id TEXT PRIMARY KEY, body TEXT NOT NULL, audience TEXT NOT NULL, emergency INTEGER NOT NULL DEFAULT 0 CHECK(emergency IN (0,1)), state TEXT NOT NULL DEFAULT 'draft' CHECK(state IN ('draft','scheduled','dispatching','completed','cancelled')), scheduled_at TEXT, confirmed_at TEXT, dispatch_started_at TEXT, created_by TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL, content_hash TEXT NOT NULL DEFAULT '', previewed_at TEXT, expires_at TEXT, FOREIGN KEY (created_by) REFERENCES admin_users(id));

CREATE TABLE audit_log (id TEXT PRIMARY KEY, actor TEXT NOT NULL, "action" TEXT NOT NULL, outcome TEXT NOT NULL, subject_ref TEXT, created_at TEXT NOT NULL, content_hash TEXT, audience TEXT, delivered_count INTEGER NOT NULL DEFAULT 0, failed_count INTEGER NOT NULL DEFAULT 0, skipped_count INTEGER NOT NULL DEFAULT 0, cancelled_count INTEGER NOT NULL DEFAULT 0, previous_content_hash TEXT);

CREATE TABLE audit_subject_map (subject_ref TEXT PRIMARY KEY, user_id INTEGER NOT NULL UNIQUE REFERENCES users (id) ON DELETE CASCADE);

CREATE TABLE deletion_requests (id TEXT PRIMARY KEY, user_id INTEGER NOT NULL UNIQUE REFERENCES users (id) ON DELETE CASCADE, requested_at TEXT NOT NULL, state TEXT NOT NULL DEFAULT 'pending' CHECK (state IN ('pending','processing')), confirmation_chat_id INTEGER, confirmation_expires_at TEXT);

CREATE TABLE settings ("key" TEXT PRIMARY KEY, value TEXT NOT NULL, updated_at TEXT NOT NULL);

CREATE TABLE aggregates (period TEXT NOT NULL, metric TEXT NOT NULL, region_id TEXT NOT NULL DEFAULT '', operator_id TEXT NOT NULL DEFAULT '', queue_key TEXT NOT NULL DEFAULT '', count INTEGER NOT NULL CHECK(count>=0), expires_at TEXT, PRIMARY KEY (period, metric, region_id, operator_id, queue_key));

CREATE TABLE inbox_updates (update_id INTEGER PRIMARY KEY, payload TEXT NOT NULL, received_at TEXT NOT NULL, processed_at TEXT, failed_at TEXT, failure_reason TEXT);

CREATE TABLE telegram_offset (id INTEGER PRIMARY KEY CHECK (id=1), next_update_id INTEGER NOT NULL);

CREATE TABLE transient_confirmations (chat_id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL, expires_at TEXT NOT NULL);

CREATE TABLE telegram_menus (token TEXT NOT NULL PRIMARY KEY CHECK (length(token) = 22), user_id INTEGER NOT NULL REFERENCES users (id) ON DELETE CASCADE, chat_id INTEGER NOT NULL, message_id INTEGER CHECK (message_id > 0), screen TEXT NOT NULL, stack TEXT NOT NULL, draft TEXT NOT NULL, revision INTEGER NOT NULL CHECK (revision >= 1), expires_at TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL);

CREATE TABLE publication_journal (seq INTEGER PRIMARY KEY AUTOINCREMENT, source TEXT NOT NULL, region TEXT NOT NULL, operator TEXT NOT NULL, queue TEXT NOT NULL, date_label TEXT NOT NULL, state TEXT NOT NULL CHECK(state IN ('scheduled','no_scheduled_outages','unpublished','unknown')), stale INTEGER NOT NULL DEFAULT 0 CHECK(stale IN (0,1)), intervals_json TEXT NOT NULL, digest TEXT NOT NULL, fetched_at TEXT NOT NULL, published_at TEXT, last_seen_at TEXT NOT NULL, created_at TEXT NOT NULL, unavailable_reason TEXT NOT NULL DEFAULT '');


CREATE TABLE profile_policy_history (id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL REFERENCES users (id) ON DELETE CASCADE, kind TEXT NOT NULL CHECK (kind IN ('quiet','pause')), effective_from TEXT NOT NULL, effective_to TEXT, payload TEXT NOT NULL, captured_at TEXT NOT NULL);

CREATE TABLE change_batches (id INTEGER PRIMARY KEY AUTOINCREMENT, profile_id TEXT NOT NULL REFERENCES profiles (id) ON DELETE CASCADE, region TEXT NOT NULL, operator TEXT NOT NULL, queue TEXT NOT NULL, date_label TEXT NOT NULL, source TEXT NOT NULL, state TEXT NOT NULL CHECK (state IN ('open','reserved','closed')), baseline_seq INTEGER NOT NULL, baseline_windows TEXT NOT NULL, first_edit_at TEXT NOT NULL, deadline TEXT NOT NULL, reserved_seq INTEGER, reserved_windows TEXT, close_reason TEXT, suppressed_at TEXT, suppress_reason TEXT);


CREATE TABLE batch_events (profile_id TEXT NOT NULL REFERENCES profiles (id) ON DELETE CASCADE, region TEXT NOT NULL, operator TEXT NOT NULL, queue TEXT NOT NULL, date_label TEXT NOT NULL, event_key TEXT NOT NULL, observed_at TEXT NOT NULL, source_revision INTEGER NOT NULL, kind TEXT NOT NULL, old_window TEXT, new_window TEXT, route TEXT NOT NULL CHECK (route IN ('immediate','queued','held')), routed_intent_key TEXT, consumed_by INTEGER, PRIMARY KEY (profile_id, region, operator, queue, date_label, event_key));

CREATE TABLE snapshot_observations (source_id TEXT, region_id TEXT, operator_id TEXT NOT NULL, queue_key TEXT, date_label TEXT, digest TEXT, first_observed_at TEXT NOT NULL, last_observed_at TEXT, PRIMARY KEY (source_id, region_id, operator_id, queue_key, date_label, digest));

CREATE TABLE source_health (source_id TEXT NOT NULL, region_id TEXT NOT NULL, operator_id TEXT NOT NULL DEFAULT 'unattributed', last_success_at TEXT, consecutive_failures INTEGER NOT NULL DEFAULT 0 CHECK(consecutive_failures >= 0), error_class TEXT NOT NULL DEFAULT '', payload_version TEXT NOT NULL DEFAULT '', declared INTEGER NOT NULL DEFAULT 0 CHECK(declared IN (0, 1)), enabled INTEGER NOT NULL DEFAULT 0 CHECK(enabled IN (0, 1)), mapping_gaps TEXT NOT NULL DEFAULT '[]', stale INTEGER NOT NULL DEFAULT 1 CHECK(stale IN (0, 1)), incompatible INTEGER NOT NULL DEFAULT 0 CHECK(incompatible IN (0, 1)), incompatible_count INTEGER NOT NULL DEFAULT 0 CHECK(incompatible_count >= 0), unavailable_reason TEXT NOT NULL DEFAULT '', source_role TEXT NOT NULL DEFAULT '', fallback_reason TEXT NOT NULL DEFAULT '', emergency_state TEXT NOT NULL DEFAULT '', gav_state TEXT NOT NULL DEFAULT '', sgav_state TEXT NOT NULL DEFAULT '', gav_fetched_at TEXT, gav_first_observed_at TEXT, sgav_fetched_at TEXT, sgav_first_observed_at TEXT, PRIMARY KEY (source_id, region_id, operator_id), FOREIGN KEY (region_id) REFERENCES regions(id));

CREATE TABLE scope_watermarks (profile_id TEXT NOT NULL, source TEXT NOT NULL, region TEXT NOT NULL, operator TEXT NOT NULL, queue TEXT NOT NULL, date_label TEXT NOT NULL, journal_seq INTEGER NOT NULL, windows_json TEXT NOT NULL, baseline_seq INTEGER NOT NULL, updated_at TEXT NOT NULL, baseline_at TEXT NOT NULL DEFAULT '', PRIMARY KEY (profile_id, source, region, operator, queue, date_label), FOREIGN KEY (profile_id) REFERENCES profiles(id) ON DELETE CASCADE);

CREATE TABLE intents (id TEXT PRIMARY KEY, dedup_key TEXT NOT NULL UNIQUE, user_id INTEGER NOT NULL, profile_id TEXT, kind TEXT NOT NULL, payload TEXT NOT NULL, payload_hash TEXT NOT NULL DEFAULT '', state TEXT NOT NULL DEFAULT 'pending' CHECK(state IN ('pending', 'processing', 'sending', 'held', 'sent', 'cancelled', 'expired', 'failed', 'uncertain', 'skipped', 'blocked')), not_before TEXT NOT NULL, expires_at TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL, source_id TEXT NOT NULL DEFAULT '', source_epoch INTEGER NOT NULL DEFAULT 0 CHECK(source_epoch >= 0), semantic_subject TEXT, send_started_at TEXT, provenance_origin TEXT NOT NULL DEFAULT 'unknown' CHECK(provenance_origin IN ('payload', 'batch', 'inferred', 'unknown')), blocking_intent_id TEXT, diagnostic_version INTEGER NOT NULL DEFAULT 0 CHECK(diagnostic_version IN (0,1)), planned_at TEXT, schedule_source TEXT, schedule_region TEXT, schedule_operator TEXT, schedule_queue TEXT, schedule_date TEXT, trigger_code TEXT CHECK(trigger_code IN ('prewarning','late_warning','start','change','digest','cancellation','restoration','tomorrow_publication','tomorrow_revision','quiet_prewindow','quiet_postwindow','resume_summary','emergency_warning','announcement_dispatch')), trigger_basis TEXT CHECK(trigger_basis IN ('configured_lead','yellow_plus_five','interval_start','interval_end','publication_observed','quiet_boundary','batch_deadline','resume_observed','emergency_observed','dispatch_now')), trigger_at TEXT, event_start_at TEXT, event_end_at TEXT, revision_id TEXT, part_index INTEGER, part_count INTEGER CHECK((part_count IS NULL AND part_index IS NULL) OR (part_count IS NOT NULL AND part_index IS NOT NULL AND part_index>=1 AND part_index<=part_count)), predecessor_intent_id TEXT, FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE, FOREIGN KEY (profile_id) REFERENCES profiles(id) ON DELETE CASCADE, FOREIGN KEY (predecessor_intent_id) REFERENCES intents(id));

CREATE TABLE deliveries (id TEXT PRIMARY KEY, intent_id TEXT NOT NULL UNIQUE, user_id INTEGER NOT NULL, chat_id INTEGER NOT NULL, state TEXT NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'in_flight', 'sent', 'failed', 'uncertain', 'cancelled', 'skipped', 'blocked')), telegram_message_id INTEGER, claimed_by TEXT, claimed_until TEXT, next_attempt_at TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL, sent_at TEXT, diagnostic_version INTEGER NOT NULL DEFAULT 0 CHECK (diagnostic_version IN (0, 1)), terminal_at TEXT, terminal_reason_code TEXT, terminal_attempt INTEGER CHECK (terminal_attempt > 0), retry_disposition TEXT CHECK (retry_disposition IN ('retry_scheduled', 'no_retry_known_failure', 'no_retry_possible_acceptance', 'not_retryable_before_send', 'not_applicable')), terminal_description_version INTEGER CHECK ((terminal_reason_code IS NULL AND terminal_description_version IS NULL) OR (terminal_reason_code IS NOT NULL AND terminal_description_version IS NOT NULL AND terminal_description_version = 1 AND terminal_reason_code IN ('expired', 'expired_before_window_end', 'quiet_hours', 'manual_pause', 'notifications_disabled', 'all_profiles_silenced', 'emergency_active', 'scope_changed', 'scope_mismatch', 'source_epoch_changed', 'activation_changed', 'source_unusable', 'applicability_unknown', 'stale_schedule', 'incompatible_source', 'missing_fetch', 'future_fetch', 'validation_error', 'refresh_unavailable', 'refresh_conflict', 'refresh_lease_lost', 'profile_missing', 'profile_changed', 'profile_deleted', 'recipient_missing', 'recipient_blocked', 'deletion_requested', 'boundary_timing_invalid', 'boundary_revision_missing', 'boundary_revision_changed', 'boundary_source_unhealthy', 'boundary_stale', 'boundary_ineligible', 'boundary_superseded', 'shutdown', 'cancelled_at_dispatch', 'announcement_cancelled', 'announcement_recipient_ineligible', 'malformed_payload', 'pacing_gate', 'batch_reserved', 'batch_hook_missing', 'batch_settings_off', 'batch_closed', 'batch_no_network', 'urgent_only', 'predecessor_terminal', 'predecessor_uncertain', 'superseded', 'digest_superseded', 'digest_no_net_changes', 'publication_superseded', 'publication_unavailable', 'retry_exhausted', 'delivery_rejected', 'permanent_failure', 'send_outcome_uncertain', 'restart_unknown', 'transport_network', 'transport_timeout', 'transport_permanent'))), FOREIGN KEY (intent_id) REFERENCES intents (id) ON DELETE CASCADE, FOREIGN KEY (user_id) REFERENCES users (id) ON DELETE CASCADE);

CREATE TABLE delivery_attempts (id TEXT PRIMARY KEY, delivery_id TEXT NOT NULL, attempt INTEGER NOT NULL CHECK(attempt > 0), started_at TEXT NOT NULL, finished_at TEXT, outcome TEXT NOT NULL, error_class TEXT NOT NULL DEFAULT '', retry_after_seconds INTEGER, diagnostic_version INTEGER NOT NULL DEFAULT 0 CHECK(diagnostic_version IN (0,1)), transport_stage TEXT CHECK(transport_stage IN ('claim','preflight','send_start','pacing','transport','response','settlement','recovery')), transport_class TEXT CHECK(transport_class IN ('none','network_unavailable','timeout','connection_reset','http_response','api_rejection','unknown')), http_status INTEGER CHECK(typeof(http_status)='integer' AND http_status BETWEEN 100 AND 599 OR http_status IS NULL), api_status INTEGER CHECK(typeof(api_status)='integer' AND api_status BETWEEN 100 AND 599 OR api_status IS NULL), transmission_knowledge TEXT CHECK(transmission_knowledge IN ('not_attempted','pre_transmission_failure','response_received','acceptance_unknown','restart_unknown')), retry_disposition TEXT CHECK(retry_disposition IN ('retry_scheduled','no_retry_known_failure','no_retry_possible_acceptance','not_retryable_before_send','not_applicable')), FOREIGN KEY (delivery_id) REFERENCES deliveries(id) ON DELETE CASCADE, UNIQUE (delivery_id, attempt));

CREATE TABLE announcement_recipients (announcement_id TEXT NOT NULL REFERENCES announcements (id) ON DELETE CASCADE, user_id INTEGER NOT NULL REFERENCES users (id) ON DELETE CASCADE, intent_id TEXT UNIQUE REFERENCES intents (id) ON DELETE SET NULL, state TEXT NOT NULL DEFAULT 'pending', updated_at TEXT NOT NULL, PRIMARY KEY (announcement_id, user_id));

CREATE TABLE telegram_menu_buttons (handle TEXT NOT NULL PRIMARY KEY CHECK (length(handle) = 16), menu_token TEXT NOT NULL REFERENCES telegram_menus (token) ON DELETE CASCADE, "action" TEXT NOT NULL CHECK (action IN (
  'navigate','set_region','set_operator','set_queue','toggle_alert','set_all_alerts',
  'step_lead','set_lead','set_quiet_hour','set_quiet_minute','clear_quiet',
  'set_emergency','delete_request','delete_confirm','back','cancel',
  'select_profile','add_profile','set_profile_silence'
 )), target TEXT NOT NULL CHECK (length(target) BETWEEN 1 AND 73), issued_revision INTEGER NOT NULL CHECK (issued_revision >= 1), created_at TEXT NOT NULL);

CREATE TABLE source_activation (id INTEGER PRIMARY KEY, region_id TEXT NOT NULL DEFAULT '', source_id TEXT NOT NULL CHECK (source_id != ''), activated_at TEXT NOT NULL, epoch INTEGER NOT NULL CHECK (epoch > 0));

CREATE TABLE emergency_evidence (seq INTEGER PRIMARY KEY AUTOINCREMENT, source_id TEXT NOT NULL CHECK (source_id<>''), region_id TEXT NOT NULL CHECK (region_id<>''), operator_id TEXT NOT NULL CHECK (operator_id<>''), state TEXT NOT NULL CHECK (state IN ('active','clear','unknown')), gav_state TEXT NOT NULL CHECK (gav_state IN ('active','clear','unknown')), sgav_state TEXT NOT NULL CHECK (sgav_state IN ('active','clear','unknown')), gav_digest TEXT NOT NULL CHECK (gav_digest<>''), sgav_digest TEXT NOT NULL CHECK (sgav_digest<>''), evidence_digest TEXT NOT NULL CHECK (evidence_digest<>''), observed_at TEXT NOT NULL, first_observed_at TEXT NOT NULL, recorded_at TEXT NOT NULL, UNIQUE (source_id, region_id, operator_id, evidence_digest));


CREATE TABLE emergency_episodes (source_id TEXT NOT NULL, region_id TEXT NOT NULL, operator_id TEXT NOT NULL, state TEXT NOT NULL CHECK (state IN ('active','clear','unknown')), episode_id TEXT NOT NULL DEFAULT '', evidence_digest TEXT NOT NULL DEFAULT '', active_since TEXT, cleared_at TEXT, version INTEGER NOT NULL DEFAULT 0 CHECK (version>=0), updated_at TEXT NOT NULL, PRIMARY KEY (source_id, region_id, operator_id));

CREATE TABLE dnem_publication (source_id TEXT NOT NULL CHECK (source_id='miyinvertor'), region_id TEXT NOT NULL CHECK (region_id='dnipro'), operator_id TEXT NOT NULL CHECK (operator_id='dnem'), digest TEXT NOT NULL CHECK (length(digest)>0), fetched_at TEXT NOT NULL CHECK (length(fetched_at)>0), PRIMARY KEY (source_id, region_id, operator_id), FOREIGN KEY (region_id, operator_id) REFERENCES operators (region_id, id));

CREATE TABLE dnem_publication_queues (source_id TEXT NOT NULL, region_id TEXT NOT NULL, operator_id TEXT NOT NULL, queue_key TEXT NOT NULL CHECK (length(CAST(queue_key AS BLOB)) BETWEEN 3 AND 32
  AND queue_key NOT GLOB '*[^0-9.]*'
  AND instr(queue_key,'.')>1
  AND instr(queue_key,'.')<length(queue_key)
  AND length(queue_key)-length(replace(queue_key,'.',''))=1), PRIMARY KEY (source_id, region_id, operator_id, queue_key), FOREIGN KEY (source_id, region_id, operator_id) REFERENCES dnem_publication (source_id, region_id, operator_id) ON DELETE CASCADE, FOREIGN KEY (region_id, operator_id, queue_key) REFERENCES queues (region_id, operator_id, queue_key));

CREATE TABLE source_storage_usage (id INTEGER PRIMARY KEY CHECK (id=1), attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts BETWEEN 0 AND 100000), results INTEGER NOT NULL DEFAULT 0 CHECK (results BETWEEN 0 AND 100000), consumption_links INTEGER NOT NULL DEFAULT 0 CHECK (consumption_links BETWEEN 0 AND 200000), result_bodies INTEGER NOT NULL DEFAULT 0 CHECK (result_bodies BETWEEN 0 AND 1000000), publication_links INTEGER NOT NULL DEFAULT 0 CHECK (publication_links BETWEEN 0 AND 200000), bodies INTEGER NOT NULL DEFAULT 0 CHECK (bodies BETWEEN 0 AND 100000), compressed_bytes INTEGER NOT NULL DEFAULT 0 CHECK (compressed_bytes BETWEEN 0 AND 67108864), cleanup_group TEXT, cleanup_digest BLOB, cleanup_reason TEXT CHECK (cleanup_reason IN ('expired','evicted')), CHECK (cleanup_group IS NULL OR cleanup_digest IS NULL));

CREATE TABLE source_attempts (attempt_id TEXT PRIMARY KEY CHECK (length(attempt_id) BETWEEN 1 AND 128), fetch_group_id TEXT NOT NULL CHECK (length(fetch_group_id) BETWEEN 1 AND 128), source_id TEXT NOT NULL CHECK (source_id IN ('official','miyinvertor','ranok')), region_id TEXT NOT NULL CHECK (region_id IN ('mykolaiv','dnipro')), endpoint_id TEXT NOT NULL CHECK (endpoint_id IN ('gpv','time_series','active','gav','sgav','page','mykolaiv','dnipro','dnipro-cek')), ordinal INTEGER NOT NULL CHECK (ordinal BETWEEN 1 AND 64), started_at INTEGER NOT NULL CHECK (started_at BETWEEN 0 AND 253402300799999), expires_at INTEGER NOT NULL CHECK (expires_at=started_at+2592000000), protected_until INTEGER NOT NULL CHECK (protected_until BETWEEN started_at AND started_at+300000), coordinator INTEGER NOT NULL DEFAULT 0 CHECK (coordinator IN (0,1)), sealed INTEGER NOT NULL DEFAULT 0 CHECK (sealed IN (0,1)), expected_results INTEGER CHECK (expected_results BETWEEN 0 AND 16), evicting INTEGER NOT NULL DEFAULT 0 CHECK (evicting IN (0,1)), http_succeeded INTEGER CHECK (http_succeeded IN (0,1)), http_status INTEGER CHECK (http_status BETWEEN 100 AND 599), changed INTEGER CHECK (changed IN (0,1)), elapsed_ms INTEGER CHECK (elapsed_ms BETWEEN 0 AND 2592000000), received_bytes INTEGER CHECK (received_bytes BETWEEN 0 AND 1099511627776), transport_class TEXT NOT NULL DEFAULT 'pending' CHECK (transport_class IN ('pending','ok','transport','read','cancelled','status','timeout','unknown')), connection_reused INTEGER CHECK (connection_reused IN (0,1)), CHECK ((source_id='official' AND region_id='mykolaiv' AND endpoint_id IN ('gpv','time_series','active','gav','sgav')) OR (source_id='ranok' AND region_id='mykolaiv' AND endpoint_id='page') OR (source_id='miyinvertor' AND ((region_id='mykolaiv' AND endpoint_id='mykolaiv') OR (region_id='dnipro' AND endpoint_id IN ('dnipro','dnipro-cek'))))), UNIQUE (fetch_group_id, ordinal));

CREATE TABLE source_results (result_id TEXT PRIMARY KEY CHECK (length(result_id) BETWEEN 1 AND 128), fetch_group_id TEXT NOT NULL CHECK (length(fetch_group_id) BETWEEN 1 AND 128), coordinator_id TEXT NOT NULL REFERENCES source_attempts (attempt_id) ON DELETE RESTRICT, source_id TEXT NOT NULL CHECK (source_id IN ('official','miyinvertor','ranok')), region_id TEXT NOT NULL CHECK (region_id IN ('mykolaiv','dnipro')), operator_id TEXT NOT NULL CHECK (operator_id IN ('mykolaivoblenergo','dnem','tsek')), round_id TEXT NOT NULL CHECK (length(round_id) BETWEEN 1 AND 128), parser_version TEXT NOT NULL CHECK (length(parser_version) BETWEEN 1 AND 128), started_at INTEGER NOT NULL CHECK (started_at BETWEEN 0 AND 253402300799999), completed_at INTEGER CHECK (completed_at BETWEEN started_at AND 253402300799999), expires_at INTEGER NOT NULL CHECK (expires_at=started_at+2592000000), parse_outcome TEXT NOT NULL DEFAULT 'pending' CHECK (parse_outcome IN ('pending','accepted','rejected','failed','catalogue_only')), commit_outcome TEXT NOT NULL DEFAULT 'pending' CHECK (commit_outcome IN ('pending','confirmed','failed','unknown','unattempted')), changed INTEGER CHECK (changed IN (0,1)), failure_stage TEXT NOT NULL DEFAULT '' CHECK (failure_stage IN ('','fetch','parse','validation','commit','lease','cancelled','storage')), failure_class TEXT NOT NULL DEFAULT '' CHECK (failure_class IN ('','transport','read','status','parse','validation','lease','cancelled','unknown','storage','capacity')), CHECK (changed IS NULL OR (parse_outcome='accepted' AND commit_outcome='confirmed')), CHECK ((region_id='mykolaiv' AND operator_id='mykolaivoblenergo') OR (region_id='dnipro' AND source_id='miyinvertor' AND operator_id IN ('dnem','tsek'))));

CREATE TABLE source_result_attempts (result_id TEXT NOT NULL REFERENCES source_results (result_id) ON DELETE RESTRICT, attempt_id TEXT NOT NULL REFERENCES source_attempts (attempt_id) ON DELETE RESTRICT, PRIMARY KEY (result_id, attempt_id));

CREATE TABLE source_bodies (digest BLOB PRIMARY KEY CHECK (typeof(digest)='blob' AND length(digest)=32), format TEXT NOT NULL CHECK (format IN ('html','json')), raw_bytes INTEGER NOT NULL CHECK (raw_bytes BETWEEN 0 AND 4194304), gzip_bytes INTEGER NOT NULL CHECK (gzip_bytes BETWEEN 0 AND 4194304), gzip BLOB NOT NULL CHECK (typeof(gzip)='blob' AND length(gzip)=gzip_bytes), created_at INTEGER NOT NULL CHECK (created_at BETWEEN 0 AND 253402300799999), expires_at INTEGER NOT NULL CHECK (expires_at>created_at AND expires_at<=created_at+604800000), evicting INTEGER NOT NULL DEFAULT 0 CHECK (evicting IN (0,1)));

CREATE TABLE source_result_bodies (result_id TEXT NOT NULL REFERENCES source_results (result_id) ON DELETE RESTRICT, endpoint_id TEXT NOT NULL CHECK (endpoint_id IN ('gpv','time_series','active','gav','sgav','page','mykolaiv','dnipro','dnipro-cek')), purpose TEXT NOT NULL CHECK (purpose IN ('changed_publication','parser_rejection')), selected_attempt_id TEXT REFERENCES source_attempts (attempt_id) ON DELETE RESTRICT, digest BLOB REFERENCES source_bodies (digest) ON DELETE RESTRICT, availability TEXT NOT NULL CHECK (availability IN ('available','missing','failed','raw_too_large','compressed_too_large','capacity','storage_failure','unavailable','expired','evicted')), CHECK ((digest IS NOT NULL AND availability='available') OR (digest IS NULL AND availability<>'available')), PRIMARY KEY (result_id, endpoint_id, purpose));

CREATE TABLE source_publication_bodies (result_id TEXT NOT NULL REFERENCES source_results (result_id) ON DELETE RESTRICT, journal_seq INTEGER NOT NULL REFERENCES publication_journal (seq) ON DELETE RESTRICT, endpoint_id TEXT NOT NULL, purpose TEXT NOT NULL DEFAULT 'changed_publication' CHECK (purpose='changed_publication'), selected_attempt_id TEXT NOT NULL REFERENCES source_attempts (attempt_id) ON DELETE RESTRICT, digest BLOB NOT NULL REFERENCES source_bodies (digest) ON DELETE RESTRICT, PRIMARY KEY (result_id, journal_seq, endpoint_id), FOREIGN KEY (result_id, endpoint_id, purpose) REFERENCES source_result_bodies (result_id, endpoint_id, purpose) ON DELETE RESTRICT);

CREATE TABLE notification_reason_catalogue (code TEXT NOT NULL, description_version INTEGER NOT NULL CHECK (description_version=1), description TEXT NOT NULL, PRIMARY KEY (code, description_version));

CREATE TABLE notification_suppressions (id TEXT PRIMARY KEY CHECK (length(id)=32 AND id NOT GLOB '*[^0-9a-f]*'), user_id INTEGER NOT NULL REFERENCES users (id) ON DELETE CASCADE, profile_id TEXT NOT NULL REFERENCES profiles (id) ON DELETE CASCADE, kind TEXT NOT NULL CHECK (kind IN ('quiet_prewindow','quiet_postwindow')), boundary_kind TEXT NOT NULL CHECK ((kind='quiet_prewindow' AND boundary_kind='pre') OR (kind='quiet_postwindow' AND boundary_kind='end')), target_date TEXT NOT NULL CHECK (length(target_date)=10 AND date(target_date,'+0 days') IS NOT NULL AND date(target_date,'+0 days')=target_date), trigger_slot TEXT NOT NULL CHECK (length(trigger_slot)=20 AND strftime('%Y-%m-%dT%H:%M:00Z',trigger_slot) IS NOT NULL AND strftime('%Y-%m-%dT%H:%M:00Z',trigger_slot)=trigger_slot), source_id TEXT NOT NULL CHECK (length(source_id) BETWEEN 1 AND 64 AND source_id NOT GLOB '*[^a-zA-Z0-9._:-]*'), region_id TEXT NOT NULL CHECK (length(region_id) BETWEEN 1 AND 64 AND region_id NOT GLOB '*[^a-zA-Z0-9._:-]*'), operator_id TEXT NOT NULL CHECK (length(operator_id) BETWEEN 1 AND 64 AND operator_id NOT GLOB '*[^a-zA-Z0-9._:-]*'), queue_key TEXT NOT NULL CHECK (length(queue_key) BETWEEN 1 AND 64 AND queue_key NOT GLOB '*[^a-zA-Z0-9._:-]*'), source_epoch INTEGER NOT NULL CHECK (source_epoch>=1), reason_code TEXT NOT NULL CHECK (reason_code IN ('quiet_hours','manual_pause','notifications_disabled','all_profiles_silenced','emergency_active','snapshot_absent','snapshot_stale','snapshot_unpublished','snapshot_unknown','wrong_target_date','scope_changed','scope_mismatch','source_epoch_changed','source_unusable','applicability_unknown','profile_missing','profile_changed','recipient_blocked','deletion_requested','boundary_expired_during_pacing','boundary_timing_invalid','boundary_revision_missing','boundary_revision_changed','boundary_source_unhealthy','boundary_stale','boundary_ineligible','summary_not_relevant','urgent_only')), description_version INTEGER NOT NULL DEFAULT 1 CHECK (description_version=1), decided_at TEXT NOT NULL, expires_at TEXT NOT NULL CHECK (expires_at>decided_at), diagnostic_version INTEGER NOT NULL DEFAULT 1 CHECK (diagnostic_version=1), UNIQUE (profile_id, kind, boundary_kind, target_date, trigger_slot), FOREIGN KEY (reason_code, description_version) REFERENCES notification_reason_catalogue (code, description_version));

CREATE TABLE notification_suppression_totals (singleton INTEGER PRIMARY KEY CHECK (singleton=1), row_count INTEGER NOT NULL CHECK (row_count BETWEEN 0 AND 100000));

CREATE TABLE notification_suppression_profile_counts (profile_id TEXT PRIMARY KEY REFERENCES profiles (id) ON DELETE CASCADE, row_count INTEGER NOT NULL CHECK (row_count BETWEEN 0 AND 512));

CREATE TABLE notification_suppression_day_counts (profile_id TEXT NOT NULL REFERENCES profiles (id) ON DELETE CASCADE, target_date TEXT NOT NULL, row_count INTEGER NOT NULL CHECK (row_count BETWEEN 0 AND 16), PRIMARY KEY (profile_id, target_date));

CREATE TABLE notification_qualified_aggregates (id INTEGER PRIMARY KEY, cohort_id TEXT NOT NULL, period TEXT NOT NULL, metric TEXT NOT NULL, region_id TEXT NOT NULL, operator_id TEXT NOT NULL, queue_key TEXT NOT NULL, count INTEGER NOT NULL CHECK (count>=anonymity_floor), anonymity_floor INTEGER NOT NULL CHECK (anonymity_floor>=2), aggregation_version INTEGER NOT NULL CHECK (aggregation_version=1), expires_at TEXT NOT NULL, UNIQUE (cohort_id, period, metric, region_id, operator_id, queue_key));

CREATE INDEX telegram_menus_user_chat ON telegram_menus (user_id, chat_id);

CREATE UNIQUE INDEX telegram_menus_bound_message ON telegram_menus (chat_id, message_id) WHERE message_id IS NOT NULL;

CREATE INDEX telegram_menus_expiry ON telegram_menus (expires_at, token);

CREATE INDEX publication_journal_stream_seq ON publication_journal (source, region, operator, queue, date_label, seq);

CREATE INDEX publication_journal_scope_date_seq ON publication_journal (region, operator, queue, date_label, seq);

CREATE INDEX profile_policy_history_as_of ON profile_policy_history (user_id, kind, effective_from);

CREATE INDEX change_batches_due ON change_batches (state, deadline);

CREATE INDEX intents_dispatch ON intents (state, not_before);

CREATE INDEX deliveries_dispatch ON deliveries (state, next_attempt_at);

CREATE INDEX intents_semantic_subject ON intents (profile_id, kind, semantic_subject, state) WHERE semantic_subject IS NOT NULL;

CREATE INDEX intents_blocking_intent ON intents (blocking_intent_id) WHERE blocking_intent_id IS NOT NULL;

CREATE UNIQUE INDEX change_batches_unresolved_scope ON change_batches (profile_id, source, region, operator, queue, date_label) WHERE state != 'closed';

CREATE UNIQUE INDEX profiles_one_active_per_name ON profiles (user_id, profile_name) WHERE active = 1;

CREATE UNIQUE INDEX profiles_one_active_scope ON profiles (user_id, region_id, operator_id, queue_key) WHERE active = 1;

CREATE INDEX telegram_menu_buttons_menu_token ON telegram_menu_buttons (menu_token);

CREATE UNIQUE INDEX source_activation_region ON source_activation (region_id);

CREATE INDEX emergency_evidence_scope ON emergency_evidence (source_id, region_id, operator_id, seq);

CREATE UNIQUE INDEX source_group_coordinator ON source_attempts (fetch_group_id) WHERE coordinator = 1;

CREATE INDEX source_attempt_expiry ON source_attempts (expires_at, protected_until) WHERE coordinator = 1;

CREATE INDEX source_attempt_group ON source_attempts (fetch_group_id, coordinator);

CREATE INDEX source_attempt_tombstone ON source_attempts (evicting, started_at) WHERE coordinator = 1;

CREATE INDEX source_result_group ON source_results (fetch_group_id, result_id);

CREATE INDEX source_result_expiry ON source_results (expires_at);

CREATE INDEX source_consumption_reverse ON source_result_attempts (attempt_id, result_id);

CREATE INDEX source_body_expiry ON source_bodies (expires_at);

CREATE INDEX source_body_oldest ON source_bodies (created_at);

CREATE INDEX source_result_body_digest ON source_result_bodies (digest);

CREATE INDEX source_result_body_attempt ON source_result_bodies (selected_attempt_id);

CREATE INDEX source_publication_revision ON source_publication_bodies (journal_seq);

CREATE INDEX source_publication_digest ON source_publication_bodies (digest);

CREATE INDEX source_publication_attempt ON source_publication_bodies (selected_attempt_id);

CREATE INDEX source_group_oldest ON source_attempts (started_at, protected_until) WHERE coordinator = 1;

CREATE INDEX intents_diagnostic_page ON intents (planned_at, id);

CREATE INDEX intents_diagnostic_scope_page ON intents (schedule_region, schedule_operator, schedule_queue, planned_at, id);

CREATE INDEX intents_diagnostic_predecessor ON intents (predecessor_intent_id) WHERE predecessor_intent_id IS NOT NULL;

CREATE INDEX deliveries_diagnostic_terminal ON deliveries (terminal_at, id);

CREATE INDEX notification_suppressions_user ON notification_suppressions (user_id);

CREATE INDEX notification_suppressions_profile_date ON notification_suppressions (profile_id, target_date);

CREATE INDEX notification_suppressions_expiry ON notification_suppressions (expires_at, id);

CREATE INDEX notification_suppressions_decision ON notification_suppressions (decided_at, id);

CREATE INDEX notification_qualified_expiry ON notification_qualified_aggregates (expires_at, id);

CREATE INDEX notification_retention_roots ON intents (updated_at, id);

CREATE TRIGGER announcements_immutable_dispatch_content BEFORE UPDATE OF body, audience, emergency ON announcements WHEN OLD.dispatch_started_at IS NOT NULL AND (NEW.body IS NOT OLD.body OR NEW.audience IS NOT OLD.audience OR NEW.emergency IS NOT OLD.emergency) BEGIN
SELECT RAISE (ABORT, 'announcement content immutable after dispatch');
END;

CREATE TRIGGER audit_log_no_update BEFORE UPDATE ON audit_log BEGIN
SELECT RAISE (ABORT, 'audit log is append-only');
END;

CREATE TRIGGER audit_log_no_delete BEFORE DELETE ON audit_log BEGIN
SELECT RAISE (ABORT, 'audit log is append-only');
END;

CREATE VIEW active_usable_publications AS SELECT j.* FROM publication_journal j WHERE j.state = 'scheduled' AND j.stale = 0 AND j.unavailable_reason = '' AND j.source = COALESCE ((SELECT a.source_id FROM source_activation a WHERE a.region_id = j.region), (SELECT a.source_id FROM source_activation a WHERE a.region_id = '')) AND j.seq = (SELECT max (s.seq) FROM publication_journal s WHERE s.source = j.source AND s.region = j.region AND s.operator = j.operator AND s.queue = j.queue AND s.date_label = j.date_label);

CREATE TRIGGER scope_watermarks_source_insert AFTER INSERT ON source_activation BEGIN DELETE FROM scope_watermarks WHERE source = NEW.source_id AND (region = NEW.region_id OR (NEW.region_id = '' AND NOT EXISTS (SELECT 1 FROM source_activation a WHERE a.region_id = scope_watermarks.region))); INSERT INTO scope_watermarks (profile_id, source, region, operator, queue, date_label, journal_seq, windows_json, baseline_seq, updated_at, baseline_at) SELECT p.id, j.source, j.region, j.operator, j.queue, j.date_label, j.seq, j.intervals_json, j.seq, NEW.activated_at, NEW.activated_at FROM active_usable_publications j JOIN profiles p ON (p.region_id, p.operator_id, p.queue_key) = (j.region, j.operator, j.queue) WHERE p.active = 1 AND p.deletion_requested = 0 AND j.source = NEW.source_id AND (j.region = NEW.region_id OR (NEW.region_id = '' AND NOT EXISTS (SELECT 1 FROM source_activation a WHERE a.region_id = j.region))); END;

CREATE TRIGGER scope_watermarks_source_switch AFTER UPDATE OF source_id ON source_activation WHEN OLD.source_id != NEW.source_id BEGIN DELETE FROM scope_watermarks WHERE source = NEW.source_id AND (region = NEW.region_id OR (NEW.region_id = '' AND NOT EXISTS (SELECT 1 FROM source_activation a WHERE a.region_id = scope_watermarks.region))); INSERT INTO scope_watermarks (profile_id, source, region, operator, queue, date_label, journal_seq, windows_json, baseline_seq, updated_at, baseline_at) SELECT p.id, j.source, j.region, j.operator, j.queue, j.date_label, j.seq, j.intervals_json, j.seq, NEW.activated_at, NEW.activated_at FROM active_usable_publications j JOIN profiles p ON (p.region_id, p.operator_id, p.queue_key) = (j.region, j.operator, j.queue) WHERE p.active = 1 AND p.deletion_requested = 0 AND j.source = NEW.source_id AND (j.region = NEW.region_id OR (NEW.region_id = '' AND NOT EXISTS (SELECT 1 FROM source_activation a WHERE a.region_id = j.region))); END;

CREATE TRIGGER scope_watermarks_reactivate AFTER UPDATE OF region_id, operator_id, queue_key, active, deletion_requested ON profiles WHEN OLD.region_id != NEW.region_id OR OLD.operator_id != NEW.operator_id OR OLD.queue_key != NEW.queue_key OR OLD.active != NEW.active OR OLD.deletion_requested != NEW.deletion_requested BEGIN DELETE FROM scope_watermarks WHERE profile_id = NEW.id AND source = COALESCE ((SELECT source_id FROM source_activation WHERE region_id = NEW.region_id), (SELECT source_id FROM source_activation WHERE region_id = '')); INSERT INTO scope_watermarks (profile_id, source, region, operator, queue, date_label, journal_seq, windows_json, baseline_seq, updated_at, baseline_at) SELECT NEW.id, j.source, j.region, j.operator, j.queue, j.date_label, j.seq, j.intervals_json, j.seq, NEW.updated_at, NEW.updated_at FROM active_usable_publications j WHERE NEW.active = 1 AND NEW.deletion_requested = 0 AND (j.region, j.operator, j.queue) = (NEW.region_id, NEW.operator_id, NEW.queue_key); END;

CREATE TRIGGER scope_watermarks_suspend AFTER INSERT ON publication_journal WHEN NEW.unavailable_reason = 'suspended' AND NEW.source = COALESCE ((SELECT source_id FROM source_activation WHERE region_id = NEW.region), (SELECT source_id FROM source_activation WHERE region_id = '')) AND NEW.seq = (SELECT max (j.seq) FROM publication_journal j WHERE (j.source, j.region, j.operator, j.queue, j.date_label) = (NEW.source, NEW.region, NEW.operator, NEW.queue, NEW.date_label)) BEGIN DELETE FROM scope_watermarks WHERE (source, region, operator, queue, date_label) = (NEW.source, NEW.region, NEW.operator, NEW.queue, NEW.date_label); UPDATE change_batches SET state = 'closed', close_reason = 'suspended' WHERE state != 'closed' AND (source, region, operator, queue, date_label) = (NEW.source, NEW.region, NEW.operator, NEW.queue, NEW.date_label); END;

CREATE TRIGGER scope_watermarks_first_publication AFTER INSERT ON publication_journal WHEN NEW.state = 'scheduled' AND NEW.stale = 0 AND NEW.unavailable_reason = '' BEGIN INSERT INTO scope_watermarks (profile_id, source, region, operator, queue, date_label, journal_seq, windows_json, baseline_seq, updated_at, baseline_at) SELECT p.id, j.source, j.region, j.operator, j.queue, j.date_label, j.seq, j.intervals_json, j.seq, j.created_at, j.created_at FROM active_usable_publications j JOIN profiles p ON (p.region_id, p.operator_id, p.queue_key) = (j.region, j.operator, j.queue) WHERE j.seq = NEW.seq AND p.active = 1 AND p.deletion_requested = 0 ON CONFLICT (profile_id, source, region, operator, queue, date_label) DO NOTHING; END;

CREATE TRIGGER scope_watermarks_first_refresh AFTER UPDATE OF stale ON publication_journal WHEN OLD.stale = 1 AND NEW.stale = 0 AND NEW.state = 'scheduled' AND NEW.unavailable_reason = '' BEGIN INSERT INTO scope_watermarks (profile_id, source, region, operator, queue, date_label, journal_seq, windows_json, baseline_seq, updated_at, baseline_at) SELECT p.id, j.source, j.region, j.operator, j.queue, j.date_label, j.seq, j.intervals_json, j.seq, j.last_seen_at, j.last_seen_at FROM active_usable_publications j JOIN profiles p ON (p.region_id, p.operator_id, p.queue_key) = (j.region, j.operator, j.queue) WHERE j.seq = NEW.seq AND p.active = 1 AND p.deletion_requested = 0 ON CONFLICT (profile_id, source, region, operator, queue, date_label) DO NOTHING; END;

CREATE TRIGGER scope_watermarks_activate AFTER INSERT ON profiles WHEN NEW.active = 1 AND NEW.deletion_requested = 0 BEGIN INSERT INTO scope_watermarks (profile_id, source, region, operator, queue, date_label, journal_seq, windows_json, baseline_seq, updated_at, baseline_at) SELECT NEW.id, j.source, j.region, j.operator, j.queue, j.date_label, j.seq, j.intervals_json, j.seq, NEW.updated_at, NEW.updated_at FROM active_usable_publications j WHERE (j.region, j.operator, j.queue) = (NEW.region_id, NEW.operator_id, NEW.queue_key); END;

CREATE TRIGGER dnem_publication_queue_bound BEFORE INSERT ON dnem_publication_queues WHEN (SELECT count (*) FROM dnem_publication_queues) >= 256 BEGIN SELECT RAISE (ABORT, 'dnem catalogue exceeds queue bound'); END;

CREATE TRIGGER source_attempt_admit BEFORE INSERT ON source_attempts BEGIN SELECT CASE WHEN (SELECT count (*) FROM source_attempts WHERE fetch_group_id = NEW.fetch_group_id) >= 64 OR EXISTS (SELECT 1 FROM source_attempts WHERE fetch_group_id = NEW.fetch_group_id AND coordinator = 1 AND (sealed = 1 OR evicting = 1)) THEN RAISE (ABORT, 'history group unavailable') END; END;

CREATE TRIGGER source_result_admit BEFORE INSERT ON source_results BEGIN SELECT CASE WHEN NOT EXISTS (SELECT 1 FROM source_attempts WHERE attempt_id = NEW.coordinator_id AND fetch_group_id = NEW.fetch_group_id AND source_id = NEW.source_id AND region_id = NEW.region_id AND coordinator = 1 AND sealed = 0 AND evicting = 0) OR (SELECT count (*) FROM source_results WHERE fetch_group_id = NEW.fetch_group_id) >= 16 THEN RAISE (ABORT, 'history group unavailable') END; END;

CREATE TRIGGER source_consumption_admit BEFORE INSERT ON source_result_attempts BEGIN SELECT CASE WHEN NOT EXISTS (SELECT 1 FROM source_results r JOIN source_attempts a ON a.fetch_group_id = r.fetch_group_id JOIN source_attempts c ON c.attempt_id = r.coordinator_id WHERE r.result_id = NEW.result_id AND a.attempt_id = NEW.attempt_id AND c.sealed = 0 AND c.evicting = 0) OR (SELECT count (*) FROM source_result_attempts l JOIN source_results r ON r.result_id = l.result_id WHERE r.fetch_group_id = (SELECT fetch_group_id FROM source_results WHERE result_id = NEW.result_id)) >= 128 THEN RAISE (ABORT, 'history consumption unavailable') END; END;

CREATE TRIGGER source_body_admit AFTER INSERT ON source_bodies BEGIN UPDATE source_storage_usage SET bodies = bodies + 1, compressed_bytes = compressed_bytes + NEW.gzip_bytes WHERE id = 1; END;

CREATE TRIGGER source_result_body_admit BEFORE INSERT ON source_result_bodies BEGIN SELECT CASE WHEN NOT EXISTS (SELECT 1 FROM source_results r JOIN source_attempts c ON c.attempt_id = r.coordinator_id WHERE r.result_id = NEW.result_id AND c.evicting = 0 AND ((r.source_id = 'official' AND NEW.endpoint_id IN ('gpv', 'time_series', 'active', 'gav', 'sgav')) OR (r.source_id = 'ranok' AND NEW.endpoint_id = 'page') OR (r.source_id = 'miyinvertor' AND ((r.operator_id = 'mykolaivoblenergo' AND NEW.endpoint_id = 'mykolaiv') OR (r.operator_id = 'dnem' AND NEW.endpoint_id = 'dnipro') OR (r.operator_id = 'tsek' AND NEW.endpoint_id = 'dnipro-cek'))))) OR (SELECT count (*) FROM source_result_bodies WHERE result_id = NEW.result_id) >= 10 OR (NEW.digest IS NOT NULL AND NOT EXISTS (SELECT 1 FROM source_bodies WHERE digest = NEW.digest AND evicting = 0)) OR (NEW.selected_attempt_id IS NOT NULL AND NOT EXISTS (SELECT 1 FROM source_result_attempts l JOIN source_attempts a ON a.attempt_id = l.attempt_id WHERE l.result_id = NEW.result_id AND a.attempt_id = NEW.selected_attempt_id AND a.endpoint_id = NEW.endpoint_id AND a.http_succeeded = 1)) THEN RAISE (ABORT, 'history evidence unavailable') END; END;

CREATE TRIGGER source_publication_body_admit BEFORE INSERT ON source_publication_bodies BEGIN SELECT CASE WHEN (SELECT count (*) FROM source_publication_bodies WHERE journal_seq = NEW.journal_seq) >= 10 OR NOT EXISTS (SELECT 1 FROM source_result_bodies b JOIN source_results r ON r.result_id = b.result_id JOIN source_attempts c ON c.attempt_id = r.coordinator_id JOIN source_bodies d ON d.digest = b.digest WHERE b.result_id = NEW.result_id AND b.endpoint_id = NEW.endpoint_id AND b.purpose = NEW.purpose AND b.digest = NEW.digest AND b.selected_attempt_id = NEW.selected_attempt_id AND r.changed = 1 AND r.commit_outcome = 'confirmed' AND c.evicting = 0 AND d.evicting = 0) THEN RAISE (ABORT, 'history publication unavailable') END; END;

CREATE TRIGGER source_attempt_count AFTER INSERT ON source_attempts BEGIN UPDATE source_storage_usage SET attempts = attempts + 1 WHERE id = 1; END;

CREATE TRIGGER source_result_count AFTER INSERT ON source_results BEGIN UPDATE source_storage_usage SET results = results + 1 WHERE id = 1; END;

CREATE TRIGGER source_consumption_count AFTER INSERT ON source_result_attempts BEGIN UPDATE source_storage_usage SET consumption_links = consumption_links + 1 WHERE id = 1; END;

CREATE TRIGGER source_result_body_count AFTER INSERT ON source_result_bodies BEGIN UPDATE source_storage_usage SET result_bodies = result_bodies + 1 WHERE id = 1; END;

CREATE TRIGGER source_publication_body_count AFTER INSERT ON source_publication_bodies BEGIN UPDATE source_storage_usage SET publication_links = publication_links + 1 WHERE id = 1; END;

CREATE TRIGGER source_result_body_no_reattach BEFORE UPDATE ON source_result_bodies WHEN NEW.result_id != OLD.result_id OR NEW.endpoint_id != OLD.endpoint_id OR NEW.purpose != OLD.purpose OR NEW.selected_attempt_id IS NOT OLD.selected_attempt_id OR (NEW.digest IS NOT OLD.digest AND NEW.digest IS NOT NULL) BEGIN SELECT RAISE (ABORT, 'history association immutable'); END;

CREATE TRIGGER source_body_immutable BEFORE UPDATE ON source_bodies WHEN NEW.digest IS NOT OLD.digest OR NEW.gzip IS NOT OLD.gzip OR NEW.raw_bytes != OLD.raw_bytes OR NEW.gzip_bytes != OLD.gzip_bytes OR NEW.created_at != OLD.created_at OR NEW.expires_at != OLD.expires_at OR NEW.format != OLD.format OR NEW.evicting < OLD.evicting BEGIN SELECT RAISE (ABORT, 'history body immutable'); END;

CREATE TRIGGER source_attempt_capacity BEFORE INSERT ON source_attempts WHEN (SELECT attempts FROM source_storage_usage WHERE id = 1) >= 100000 BEGIN SELECT RAISE (ABORT, 'history capacity'); END;

CREATE TRIGGER source_result_capacity BEFORE INSERT ON source_results WHEN (SELECT results FROM source_storage_usage WHERE id = 1) >= 100000 BEGIN SELECT RAISE (ABORT, 'history capacity'); END;

CREATE TRIGGER source_consumption_capacity BEFORE INSERT ON source_result_attempts WHEN (SELECT consumption_links FROM source_storage_usage WHERE id = 1) >= 200000 BEGIN SELECT RAISE (ABORT, 'history capacity'); END;

CREATE TRIGGER source_result_body_capacity BEFORE INSERT ON source_result_bodies WHEN (SELECT result_bodies FROM source_storage_usage WHERE id = 1) >= 1000000 BEGIN SELECT RAISE (ABORT, 'history capacity'); END;

CREATE TRIGGER source_publication_capacity BEFORE INSERT ON source_publication_bodies WHEN (SELECT publication_links FROM source_storage_usage WHERE id = 1) >= 200000 BEGIN SELECT RAISE (ABORT, 'history capacity'); END;

CREATE TRIGGER source_body_capacity BEFORE INSERT ON source_bodies WHEN (SELECT bodies >= 100000 OR compressed_bytes + NEW.gzip_bytes > 67108864 FROM source_storage_usage WHERE id = 1) BEGIN SELECT RAISE (ABORT, 'history capacity'); END;

CREATE TRIGGER source_attempt_immutable BEFORE UPDATE ON source_attempts WHEN NEW.attempt_id IS NOT OLD.attempt_id OR NEW.fetch_group_id IS NOT OLD.fetch_group_id OR NEW.source_id IS NOT OLD.source_id OR NEW.region_id IS NOT OLD.region_id OR NEW.endpoint_id IS NOT OLD.endpoint_id OR NEW.ordinal != OLD.ordinal OR NEW.started_at != OLD.started_at OR NEW.expires_at != OLD.expires_at OR NEW.protected_until != OLD.protected_until OR NEW.coordinator != OLD.coordinator OR NEW.sealed < OLD.sealed OR NEW.evicting < OLD.evicting BEGIN SELECT RAISE (ABORT, 'history attempt immutable'); END;

CREATE TRIGGER source_result_immutable BEFORE UPDATE ON source_results WHEN NEW.result_id IS NOT OLD.result_id OR NEW.fetch_group_id IS NOT OLD.fetch_group_id OR NEW.coordinator_id IS NOT OLD.coordinator_id OR NEW.source_id IS NOT OLD.source_id OR NEW.region_id IS NOT OLD.region_id OR NEW.operator_id IS NOT OLD.operator_id OR NEW.round_id IS NOT OLD.round_id OR NEW.parser_version IS NOT OLD.parser_version OR NEW.started_at != OLD.started_at OR NEW.expires_at != OLD.expires_at BEGIN SELECT RAISE (ABORT, 'history result immutable'); END;

CREATE TRIGGER source_consumption_immutable BEFORE UPDATE ON source_result_attempts WHEN NEW.result_id IS NOT OLD.result_id OR NEW.attempt_id IS NOT OLD.attempt_id BEGIN SELECT RAISE (ABORT, 'history consumption immutable'); END;

CREATE TRIGGER source_publication_immutable BEFORE UPDATE ON source_publication_bodies BEGIN SELECT RAISE (ABORT, 'history publication immutable'); END;

CREATE TRIGGER notification_reasons_no_update BEFORE UPDATE ON notification_reason_catalogue BEGIN SELECT RAISE (ABORT, 'reason catalogue is immutable'); END;

CREATE TRIGGER notification_reasons_no_delete BEFORE DELETE ON notification_reason_catalogue BEGIN SELECT RAISE (ABORT, 'reason catalogue is immutable'); END;

CREATE TRIGGER intents_diagnostic_admission BEFORE INSERT ON intents WHEN NEW.diagnostic_version = 1 BEGIN SELECT CASE WHEN NEW.planned_at IS NULL OR NEW.trigger_code IS NULL OR NEW.trigger_basis IS NULL OR NEW.trigger_at IS NULL THEN RAISE (ABORT, 'incomplete planned facts') END; SELECT CASE WHEN NEW.trigger_code = 'announcement_dispatch' AND (NEW.schedule_source IS NOT NULL OR NEW.schedule_region IS NOT NULL OR NEW.schedule_operator IS NOT NULL OR NEW.schedule_queue IS NOT NULL OR NEW.schedule_date IS NOT NULL OR NEW.revision_id IS NOT NULL OR NEW.event_start_at IS NOT NULL OR NEW.event_end_at IS NOT NULL) THEN RAISE (ABORT, 'announcement has schedule facts') END; END;

CREATE TRIGGER intents_diagnostic_immutable BEFORE UPDATE OF diagnostic_version, planned_at, schedule_source, schedule_region, schedule_operator, schedule_queue, schedule_date, trigger_code, trigger_basis, trigger_at, event_start_at, event_end_at, revision_id, part_index, part_count, predecessor_intent_id ON intents WHEN OLD.diagnostic_version = 1 AND (NEW.diagnostic_version IS NOT OLD.diagnostic_version OR NEW.planned_at IS NOT OLD.planned_at OR NEW.schedule_source IS NOT OLD.schedule_source OR NEW.schedule_region IS NOT OLD.schedule_region OR NEW.schedule_operator IS NOT OLD.schedule_operator OR NEW.schedule_queue IS NOT OLD.schedule_queue OR NEW.schedule_date IS NOT OLD.schedule_date OR NEW.trigger_code IS NOT OLD.trigger_code OR NEW.trigger_basis IS NOT OLD.trigger_basis OR NEW.trigger_at IS NOT OLD.trigger_at OR NEW.event_start_at IS NOT OLD.event_start_at OR NEW.event_end_at IS NOT OLD.event_end_at OR NEW.revision_id IS NOT OLD.revision_id OR NEW.part_index IS NOT OLD.part_index OR NEW.part_count IS NOT OLD.part_count OR NEW.predecessor_intent_id IS NOT OLD.predecessor_intent_id) BEGIN SELECT RAISE (ABORT, 'planned facts are immutable'); END;

CREATE TRIGGER notification_suppressions_owner BEFORE INSERT ON notification_suppressions WHEN NOT EXISTS (SELECT 1 FROM profiles p JOIN users u ON u.id = p.user_id WHERE p.id = NEW.profile_id AND p.user_id = NEW.user_id AND p.deletion_requested = 0 AND u.deletion_requested = 0) BEGIN SELECT RAISE (ABORT, 'suppression_admission_lost'); END;

CREATE TRIGGER notification_suppressions_immutable BEFORE UPDATE ON notification_suppressions BEGIN SELECT RAISE (ABORT, 'suppression_immutable'); END;

CREATE TRIGGER notification_suppressions_capacity BEFORE INSERT ON notification_suppressions BEGIN SELECT CASE WHEN COALESCE ((SELECT row_count FROM notification_suppression_day_counts WHERE profile_id = NEW.profile_id AND target_date = NEW.target_date), 0) >= 16 THEN RAISE (ABORT, 'suppression_capacity_profile_day') END; SELECT CASE WHEN COALESCE ((SELECT row_count FROM notification_suppression_profile_counts WHERE profile_id = NEW.profile_id), 0) >= 512 THEN RAISE (ABORT, 'suppression_capacity_profile') END; SELECT CASE WHEN (SELECT row_count FROM notification_suppression_totals WHERE singleton = 1) >= 100000 THEN RAISE (ABORT, 'suppression_capacity_global') END; END;

CREATE TRIGGER notification_suppressions_count_insert AFTER INSERT ON notification_suppressions BEGIN UPDATE notification_suppression_totals SET row_count = row_count + 1 WHERE singleton = 1; INSERT INTO notification_suppression_profile_counts VALUES (NEW.profile_id, 1) ON CONFLICT (profile_id) DO UPDATE SET row_count = row_count + 1; INSERT INTO notification_suppression_day_counts VALUES (NEW.profile_id, NEW.target_date, 1) ON CONFLICT (profile_id, target_date) DO UPDATE SET row_count = row_count + 1; END;

CREATE TRIGGER notification_suppressions_count_delete AFTER DELETE ON notification_suppressions BEGIN UPDATE notification_suppression_totals SET row_count = row_count - 1 WHERE singleton = 1; UPDATE notification_suppression_profile_counts SET row_count = row_count - 1 WHERE profile_id = OLD.profile_id; DELETE FROM notification_suppression_profile_counts WHERE profile_id = OLD.profile_id AND row_count = 0; UPDATE notification_suppression_day_counts SET row_count = row_count - 1 WHERE profile_id = OLD.profile_id AND target_date = OLD.target_date; DELETE FROM notification_suppression_day_counts WHERE profile_id = OLD.profile_id AND target_date = OLD.target_date AND row_count = 0; END;


CREATE TRIGGER deliveries_diagnostic_insert BEFORE INSERT ON deliveries WHEN NEW.diagnostic_version = 1 BEGIN SELECT CASE WHEN NEW.state IN ('sent', 'failed', 'uncertain', 'cancelled', 'skipped', 'blocked') AND NEW.terminal_at IS NULL THEN RAISE (ABORT, 'terminal timestamp required') WHEN NEW.state IN ('failed', 'uncertain', 'cancelled', 'skipped', 'blocked') AND (NEW.terminal_reason_code IS NULL OR NEW.terminal_description_version IS NULL OR NEW.retry_disposition IS NULL) THEN RAISE (ABORT, 'terminal reason required') WHEN NEW.state IN ('pending', 'in_flight', 'sent') AND (NEW.terminal_reason_code IS NOT NULL OR NEW.terminal_description_version IS NOT NULL OR NEW.terminal_attempt IS NOT NULL) THEN RAISE (ABORT, 'unexpected terminal reason') WHEN NEW.state IN ('pending', 'in_flight') AND NEW.terminal_at IS NOT NULL THEN RAISE (ABORT, 'nonterminal timestamp') END; END;

CREATE TRIGGER deliveries_diagnostic_update BEFORE UPDATE ON deliveries WHEN NEW.diagnostic_version = 1 BEGIN SELECT CASE WHEN NEW.state IN ('sent', 'failed', 'uncertain', 'cancelled', 'skipped', 'blocked') AND NEW.terminal_at IS NULL THEN RAISE (ABORT, 'terminal timestamp required') WHEN NEW.state IN ('failed', 'uncertain', 'cancelled', 'skipped', 'blocked') AND (NEW.terminal_reason_code IS NULL OR NEW.terminal_description_version IS NULL OR NEW.retry_disposition IS NULL) THEN RAISE (ABORT, 'terminal reason required') WHEN NEW.state IN ('pending', 'in_flight', 'sent') AND (NEW.terminal_reason_code IS NOT NULL OR NEW.terminal_description_version IS NOT NULL OR NEW.terminal_attempt IS NOT NULL) THEN RAISE (ABORT, 'unexpected terminal reason') WHEN NEW.state IN ('pending', 'in_flight') AND NEW.terminal_at IS NOT NULL THEN RAISE (ABORT, 'nonterminal timestamp') END; END;

CREATE UNIQUE INDEX announcement_templates_live_name ON announcement_templates(name) WHERE deleted_at IS NULL;
CREATE INDEX announcement_templates_purge ON announcement_templates(deleted_at,id) WHERE deleted_at IS NOT NULL;
CREATE TRIGGER announcement_templates_immutable BEFORE UPDATE ON announcement_templates
WHEN OLD.created_at IS NOT NEW.created_at OR OLD.deleted_at IS NOT NULL
BEGIN SELECT RAISE(ABORT,'immutable template'); END;

INSERT INTO telegram_offset(id,next_update_id) VALUES (1,0);
INSERT INTO source_storage_usage(id) VALUES(1);
INSERT INTO notification_suppression_totals VALUES(1,0);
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
INSERT INTO notification_reason_catalogue VALUES('digest_no_net_changes',1,'No schedule changes remain for this digest.');
CREATE TRIGGER notification_reasons_no_insert BEFORE INSERT ON notification_reason_catalogue BEGIN SELECT RAISE(ABORT,'reason catalogue is closed'); END;
