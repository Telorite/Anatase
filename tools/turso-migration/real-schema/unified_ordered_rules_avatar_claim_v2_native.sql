CREATE TABLE admin_events (
 id INTEGER PRIMARY KEY AUTOINCREMENT, telegram_user_id INTEGER, telegram_chat_id INTEGER,
 event_type TEXT NOT NULL, payload TEXT NOT NULL DEFAULT '{}' CHECK(json_valid(payload)), created_at TEXT NOT NULL
);
CREATE TABLE ask_conversation_memory (
 instance_id TEXT NOT NULL CHECK(length(trim(instance_id))>0),
 profile_key TEXT NOT NULL CHECK(length(trim(profile_key))>0),
 chat_id INTEGER NOT NULL CHECK(typeof(chat_id)='integer' AND chat_id<>0),
 thread_root_message_id INTEGER NOT NULL CHECK(typeof(thread_root_message_id)='integer' AND thread_root_message_id BETWEEN 0 AND 2147483647),
 participant_user_id INTEGER NOT NULL CHECK(typeof(participant_user_id)='integer' AND participant_user_id>0),
 command_message_id INTEGER NOT NULL CHECK(typeof(command_message_id)='integer' AND command_message_id BETWEEN 1 AND 2147483647),
 reply_to_message_id INTEGER CHECK(reply_to_message_id IS NULL OR (typeof(reply_to_message_id)='integer' AND reply_to_message_id BETWEEN -2147483648 AND 2147483647)),
 user_text TEXT NOT NULL CHECK(length(user_text)>0),assistant_text TEXT NOT NULL CHECK(length(assistant_text)>0),
 source_message_ids TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(source_message_ids) AND json_type(source_message_ids)='array'),
 source_urls TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(source_urls) AND json_type(source_urls)='array'),
 created_at TEXT NOT NULL, expires_at TEXT NOT NULL,
 PRIMARY KEY(instance_id,profile_key,chat_id,thread_root_message_id,participant_user_id,command_message_id)
);
CREATE TABLE ask_conversation_memory_epochs (
 instance_id TEXT NOT NULL, profile_key TEXT NOT NULL, chat_id INTEGER NOT NULL CHECK(typeof(chat_id)='integer'),
 thread_root_message_id INTEGER NOT NULL CHECK(typeof(thread_root_message_id)='integer' AND thread_root_message_id BETWEEN -2147483648 AND 2147483647),
 participant_user_id INTEGER NOT NULL CHECK(typeof(participant_user_id)='integer'), epoch INTEGER NOT NULL DEFAULT 0 CHECK(typeof(epoch)='integer' AND epoch>=0),
 updated_at TEXT NOT NULL, PRIMARY KEY(instance_id,profile_key,chat_id,thread_root_message_id,participant_user_id)
);
CREATE TABLE ask_gateway_invocations (
 instance_id TEXT NOT NULL, chat_id INTEGER NOT NULL CHECK(typeof(chat_id)='integer'),
 message_id INTEGER NOT NULL CHECK(typeof(message_id)='integer' AND message_id BETWEEN -2147483648 AND 2147483647),
 claim_token TEXT NOT NULL CHECK(length(claim_token)=36), lease_until TEXT NOT NULL,
 completed_at TEXT, created_at TEXT NOT NULL,
 PRIMARY KEY(instance_id,chat_id,message_id));
CREATE TABLE ask_runs (
 id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL,
 command_message_id INTEGER NOT NULL, requester_user_id INTEGER NOT NULL,
 question TEXT NOT NULL, reply_to_message_id INTEGER, provider TEXT, model TEXT,
 status TEXT NOT NULL, error_kind TEXT, step_count INTEGER NOT NULL DEFAULT 0,
 tool_call_count INTEGER NOT NULL DEFAULT 0, answer_markdown TEXT, created_at TEXT NOT NULL,
 completed_at TEXT, render_captured_now TEXT, render_dialect TEXT, render_version TEXT,
 render_timezone TEXT, renderer_revision TEXT, rendered_markdown TEXT, delivery_certainty TEXT,
 delivery_outcome TEXT);
CREATE TABLE avatar_image_analyses (
 profile_photo_file_unique_id TEXT NOT NULL,prompt_version TEXT NOT NULL,provider TEXT NOT NULL,model TEXT NOT NULL,input_hash TEXT NOT NULL,
 observation_json TEXT NOT NULL CHECK(json_valid(observation_json)),response_json TEXT NOT NULL CHECK(json_valid(response_json)),analyzed_at TEXT NOT NULL,
 PRIMARY KEY(profile_photo_file_unique_id,prompt_version)
);
CREATE TABLE bot_settings (
 "key" TEXT NOT NULL PRIMARY KEY, value TEXT NOT NULL, updated_at TEXT NOT NULL
);
CREATE TABLE first_message_spam_analysis_jobs (
 id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL, telegram_user_id INTEGER NOT NULL,
 status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','processing','retry_wait','succeeded','failed')),
 attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts BETWEEN -2147483648 AND 2147483647),
 next_attempt_at TEXT NOT NULL, processing_started_at TEXT, lease_expires_at TEXT,error_kind TEXT,
 created_at TEXT NOT NULL,updated_at TEXT NOT NULL, UNIQUE(chat_id,telegram_user_id)
);
CREATE TABLE manual_moderation_batches (
 id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL, actor_user_id INTEGER NOT NULL,
 source_message_id INTEGER NOT NULL CHECK(source_message_id BETWEEN -2147483648 AND 2147483647),
 command TEXT NOT NULL, created_at TEXT NOT NULL, request_json TEXT NOT NULL DEFAULT '{}' CHECK(json_valid(request_json)),
 status TEXT NOT NULL DEFAULT 'completed' CHECK(status IN ('accepted','prepared','running','completed','unknown')),
 result_text TEXT, processing_lease_expires_at TEXT, updated_at TEXT NOT NULL,
 UNIQUE(chat_id,source_message_id)
);
CREATE TABLE manual_sender_chat_operations (
 id INTEGER PRIMARY KEY AUTOINCREMENT,chat_id INTEGER NOT NULL,
 command_message_id INTEGER NOT NULL CHECK(command_message_id BETWEEN -2147483648 AND 2147483647),
 sender_chat_id INTEGER NOT NULL CHECK(sender_chat_id < 0 AND sender_chat_id <> chat_id),
 actor_user_id INTEGER NOT NULL CHECK(actor_user_id > 0),
 "action" TEXT NOT NULL CHECK(action IN ('ban','unban')),reason TEXT,
 status TEXT NOT NULL CHECK(status IN ('started','succeeded','unknown','failed')),
 created_at TEXT NOT NULL,completed_at TEXT,reconciled_at TEXT,
 reconciled_by INTEGER CHECK(reconciled_by > 0),
 resolution TEXT CHECK(resolution IN ('applied','not_applied')),
 reconciliation_note TEXT,
 CHECK((reconciled_at IS NULL)=(reconciled_by IS NULL) AND (reconciled_at IS NULL)=(resolution IS NULL) AND (reconciled_at IS NOT NULL OR reconciliation_note IS NULL) AND (reconciled_at IS NULL OR (status='succeeded' AND resolution='applied') OR (status='failed' AND resolution='not_applied'))),
 UNIQUE(chat_id,command_message_id)
);
CREATE TABLE moderation_decision_budget (
 instance_id TEXT NOT NULL, window_start TEXT NOT NULL,
 calls INTEGER NOT NULL CHECK(calls >= 0) CHECK(calls <= 2147483647),
 PRIMARY KEY(instance_id,window_start)
);
CREATE TABLE moderation_decision_jobs (
 id INTEGER PRIMARY KEY AUTOINCREMENT, instance_id TEXT NOT NULL,
 chat_id INTEGER NOT NULL, message_id INTEGER NOT NULL CHECK(message_id BETWEEN -2147483648 AND 2147483647),
 user_id INTEGER NOT NULL, snapshot_hash TEXT NOT NULL, source_hash TEXT NOT NULL,
 source_edited_at TEXT, label_event_id INTEGER NOT NULL, question_version TEXT NOT NULL,
 normalization_version TEXT NOT NULL, policy_version TEXT NOT NULL, model TEXT NOT NULL,
 input_json TEXT NOT NULL CHECK(json_valid(input_json)), avatar_file_id TEXT, avatar_unique_id TEXT,
 status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','processing','retry_wait','succeeded','failed','stale')),
 attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts >= 0) CHECK(attempts <= 2147483647),
 fence INTEGER NOT NULL DEFAULT 0, next_attempt_at TEXT NOT NULL, lease_expires_at TEXT,
 error_kind TEXT, assessment_json TEXT CHECK(assessment_json IS NULL OR json_valid(assessment_json)),
 shadow_verdict TEXT CHECK(shadow_verdict IN ('review_candidate','no_signal','abstain')),
 api_latency_ms INTEGER, created_at TEXT NOT NULL, completed_at TEXT,
 action_status TEXT NOT NULL DEFAULT 'not_requested' CHECK(action_status IN ('not_requested','pending','processing','retry_wait','done','skipped','failed')),
 action_attempts INTEGER NOT NULL DEFAULT 0 CHECK(action_attempts >= 0) CHECK(action_attempts <= 2147483647),
 action_fence INTEGER NOT NULL DEFAULT 0, action_next_attempt_at TEXT NOT NULL,
 action_lease_expires_at TEXT, action_error_kind TEXT,
 metrics_json TEXT CHECK(metrics_json IS NULL OR json_valid(metrics_json)),
 UNIQUE(instance_id,chat_id,message_id,snapshot_hash)
);
CREATE TABLE moderation_text_observations (
 instance_id TEXT NOT NULL,chat_id INTEGER NOT NULL,
 message_id INTEGER NOT NULL CHECK(message_id BETWEEN -2147483648 AND 2147483647),
 user_id INTEGER NOT NULL, source_hash TEXT NOT NULL,
 eligible INTEGER NOT NULL CHECK(eligible IN (0,1)), reason TEXT NOT NULL,
 local_candidate INTEGER NOT NULL CHECK(local_candidate IN (0,1)),
 features TEXT NOT NULL CHECK(json_valid(features)),observed_at TEXT NOT NULL,
 PRIMARY KEY(instance_id,chat_id,message_id)
);
CREATE TABLE new_user_audit_jobs (
 id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL, telegram_user_id INTEGER NOT NULL,
 snapshot_hash TEXT NOT NULL, prompt_version TEXT NOT NULL, input_json TEXT NOT NULL CHECK(json_valid(input_json)),
 status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','processing','retry_wait','succeeded','failed')),
 attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts >= 0) CHECK(attempts <= 2147483647),
 next_attempt_at TEXT NOT NULL, processing_started_at TEXT, lease_expires_at TEXT, error_kind TEXT,
 created_at TEXT NOT NULL, updated_at TEXT NOT NULL, avatar_file_id TEXT, avatar_file_unique_id TEXT,
 assessment_json TEXT CHECK(assessment_json IS NULL OR json_valid(assessment_json)), provider TEXT, model TEXT, completed_at TEXT,
 materialization_version TEXT NOT NULL DEFAULT 'unified-audit-materialization-v1',
 materialization_status TEXT NOT NULL DEFAULT 'pending' CHECK(materialization_status IN ('pending','processing','retry_wait','succeeded','stale')),
 materialized_at TEXT, materialization_error_kind TEXT,
 materialization_attempts INTEGER NOT NULL DEFAULT 0 CHECK(materialization_attempts >= 0) CHECK(materialization_attempts <= 2147483647),
 materialization_next_attempt_at TEXT NOT NULL, materialization_processing_started_at TEXT, materialization_lease_expires_at TEXT,
 review_threshold INTEGER NOT NULL DEFAULT 70 CHECK(review_threshold BETWEEN -2147483648 AND 2147483647),
 generation_fence INTEGER NOT NULL DEFAULT 0 CHECK(generation_fence >= 0),
 materialization_fence INTEGER NOT NULL DEFAULT 0 CHECK(materialization_fence >= 0),
 audit_generation INTEGER NOT NULL DEFAULT 0 CHECK(audit_generation >= 0),
 UNIQUE(chat_id,telegram_user_id,snapshot_hash,prompt_version)
);
CREATE TABLE post_comment_jobs (
 id INTEGER PRIMARY KEY AUTOINCREMENT, discussion_chat_id INTEGER NOT NULL,
 discussion_message_id INTEGER NOT NULL CHECK(discussion_message_id BETWEEN -2147483648 AND 2147483647),
 source_channel_id INTEGER NOT NULL,
 source_message_id INTEGER NOT NULL CHECK(source_message_id BETWEEN -2147483648 AND 2147483647),
 cleaned_post_text TEXT NOT NULL,
 status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','retry_wait','processing','sending','sent','failed','delivery_unknown')),
 error TEXT, bot_comment_message_id INTEGER CHECK(bot_comment_message_id BETWEEN -2147483648 AND 2147483647),
 created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
 attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts >= 0) CHECK(attempts <= 2147483647),
 next_attempt_at TEXT NOT NULL, processing_started_at TEXT, lease_expires_at TEXT,
 error_kind TEXT, image_file_id TEXT, image_file_unique_id TEXT, sent_at TEXT,
 sending_started_at TEXT, operator_retry_only INTEGER NOT NULL DEFAULT 0 CHECK(operator_retry_only IN (0,1)),
 lease_reclaim_count INTEGER NOT NULL DEFAULT 0 CHECK(lease_reclaim_count >= 0) CHECK(lease_reclaim_count <= 2147483647),
 CHECK(status <> 'sent' OR sent_at IS NOT NULL),
 UNIQUE(discussion_chat_id,discussion_message_id), UNIQUE(source_channel_id,source_message_id)
);
CREATE TABLE shared_spam_reputation (
 telegram_user_id INTEGER NOT NULL,source_instance_id TEXT NOT NULL,synced_at TEXT NOT NULL,
 PRIMARY KEY(telegram_user_id,source_instance_id)
);
CREATE TABLE spam_label_events (
 id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL,
 telegram_user_id INTEGER NOT NULL, label TEXT NOT NULL CHECK(label IN ('spam','not_spam')),
 subtype TEXT, source TEXT NOT NULL CHECK(source IN ('owner_review','owner_manual','legacy_backfill','system')),
 reason TEXT NOT NULL, evidence TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(evidence)),
 operator_telegram_user_id INTEGER, created_at TEXT NOT NULL
);
CREATE TABLE spam_review_requests (
 id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL,telegram_user_id INTEGER NOT NULL,
 risk_score INTEGER NOT NULL CHECK(risk_score BETWEEN -2147483648 AND 2147483647),
 risk_signals TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(risk_signals)),
 status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','confirmed_spam','confirmed_not_spam')),
 notified_at TEXT NOT NULL,reviewed_at TEXT,reviewed_by_user_id INTEGER,
 notification_status TEXT NOT NULL DEFAULT 'pending' CHECK(notification_status IN ('pending','processing','retry_wait','sent','failed')),
 notification_attempts INTEGER NOT NULL DEFAULT 0 CHECK(notification_attempts BETWEEN -2147483648 AND 2147483647),
 notification_next_attempt_at TEXT NOT NULL, notification_processing_started_at TEXT,notification_lease_expires_at TEXT,
 notification_error_kind TEXT,notification_message_id INTEGER CHECK(notification_message_id BETWEEN -2147483648 AND 2147483647),
 notified_risk_score INTEGER CHECK(notified_risk_score BETWEEN -2147483648 AND 2147483647),
 notified_risk_signals TEXT CHECK(notified_risk_signals IS NULL OR json_valid(notified_risk_signals)),
 notification_consecutive_failures INTEGER NOT NULL DEFAULT 0 CHECK(notification_consecutive_failures BETWEEN -2147483648 AND 2147483647),
 notification_lease_reclaim_count INTEGER NOT NULL DEFAULT 0 CHECK(notification_lease_reclaim_count >= 0) CHECK(notification_lease_reclaim_count <= 2147483647),
 notification_delivery_risk_score INTEGER CHECK(notification_delivery_risk_score BETWEEN -2147483648 AND 2147483647),
 notification_delivery_risk_signals TEXT CHECK(notification_delivery_risk_signals IS NULL OR json_valid(notification_delivery_risk_signals)),
 review_threshold INTEGER NOT NULL DEFAULT 70 CHECK(review_threshold BETWEEN -2147483648 AND 2147483647),
 notification_delivery_review_threshold INTEGER CHECK(notification_delivery_review_threshold BETWEEN -2147483648 AND 2147483647),
 UNIQUE(chat_id,telegram_user_id)
);
CREATE TABLE telegram_chat_member_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL,
    telegram_user_id INTEGER NOT NULL, actor_user_id INTEGER, old_status TEXT NOT NULL,
    new_status TEXT NOT NULL, invite_link TEXT, via_chat_folder_invite_link INTEGER NOT NULL,
    raw_json TEXT NOT NULL, event_at TEXT NOT NULL, created_at TEXT NOT NULL
);
CREATE TABLE telegram_chat_member_snapshots (
    chat_id INTEGER NOT NULL, telegram_user_id INTEGER NOT NULL, status TEXT NOT NULL,
    is_admin INTEGER NOT NULL, is_present INTEGER NOT NULL, raw_json TEXT NOT NULL,
    observed_at TEXT NOT NULL, PRIMARY KEY(chat_id,telegram_user_id)
);
CREATE TABLE telegram_chat_users (
    chat_id INTEGER NOT NULL, telegram_user_id INTEGER NOT NULL,
    first_seen_at TEXT, last_seen_at TEXT, first_message_id INTEGER, last_message_id INTEGER,
    message_count INTEGER NOT NULL, reply_count INTEGER NOT NULL, link_count INTEGER NOT NULL, media_count INTEGER NOT NULL,
    reply_to_channel_post_count INTEGER NOT NULL, reply_to_bot_count INTEGER NOT NULL,
    member_status TEXT, is_admin INTEGER NOT NULL, is_present INTEGER, member_observed_at TEXT,
    first_joined_at TEXT, last_joined_at TEXT, last_left_at TEXT, last_invite_link TEXT,
    via_chat_folder_invite_link INTEGER NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
    is_spammer INTEGER NOT NULL, spam_score INTEGER NOT NULL, spam_message_count INTEGER NOT NULL,
    spam_last_marked_at TEXT, spam_reason TEXT, spam_type TEXT, spam_types TEXT NOT NULL,
    spam_profile_labels TEXT NOT NULL, spam_profile_note TEXT,
    membership_first_confirmed_at TEXT, membership_last_confirmed_at TEXT,
    CHECK ((membership_first_confirmed_at IS NULL AND membership_last_confirmed_at IS NULL) OR
      (membership_first_confirmed_at IS NOT NULL AND membership_last_confirmed_at IS NOT NULL AND membership_first_confirmed_at <= membership_last_confirmed_at)),
    PRIMARY KEY (chat_id,telegram_user_id)
);
CREATE TABLE telegram_chats (
 id INTEGER PRIMARY KEY AUTOINCREMENT, telegram_chat_id INTEGER NOT NULL UNIQUE,
 title TEXT, kind TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL
);
CREATE TABLE telegram_linked_chat_cache (
 source_channel_id INTEGER NOT NULL PRIMARY KEY, linked_chat_id INTEGER,
 observed_at TEXT NOT NULL, checked_at TEXT NOT NULL
);
CREATE TABLE telegram_message_edits (
    id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL, message_id INTEGER NOT NULL,
    user_id INTEGER, old_text TEXT, new_text TEXT, old_raw_json TEXT,
    new_raw_json TEXT NOT NULL, edited_at TEXT NOT NULL, observed_at TEXT NOT NULL
);
CREATE TABLE telegram_message_reaction_counts(
 chat_id INTEGER NOT NULL,message_id INTEGER NOT NULL,reactions TEXT NOT NULL,total_count INTEGER NOT NULL,
 raw_json TEXT NOT NULL,event_at TEXT NOT NULL,updated_at TEXT NOT NULL,
 reaction_bot_id INTEGER,reaction_update_id INTEGER,PRIMARY KEY(chat_id,message_id),
 CHECK((reaction_bot_id IS NULL AND reaction_update_id IS NULL) OR
 (reaction_bot_id IS NOT NULL AND reaction_update_id IS NOT NULL AND reaction_bot_id>0 AND reaction_update_id>=0)));
CREATE TABLE telegram_message_reactions (
 id INTEGER PRIMARY KEY AUTOINCREMENT,chat_id INTEGER NOT NULL,message_id INTEGER NOT NULL,
 user_id INTEGER,actor_chat_id INTEGER,old_reactions TEXT NOT NULL,new_reactions TEXT NOT NULL,
 raw_json TEXT NOT NULL,event_at TEXT NOT NULL,created_at TEXT NOT NULL,
 reaction_bot_id INTEGER,reaction_update_id INTEGER,
 CHECK((reaction_bot_id IS NULL AND reaction_update_id IS NULL) OR
 (reaction_bot_id IS NOT NULL AND reaction_update_id IS NOT NULL AND reaction_bot_id>0 AND reaction_update_id>=0)));
CREATE TABLE telegram_messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    chat_id INTEGER NOT NULL, message_id INTEGER NOT NULL,
    user_id INTEGER, source_channel_id INTEGER, source_message_id INTEGER,
    is_automatic_forward INTEGER NOT NULL, text TEXT, raw_json TEXT NOT NULL,
    reply_to_message_id INTEGER, reply_to_user_id INTEGER, sender_chat_id INTEGER, via_bot_id INTEGER,
    has_photo INTEGER NOT NULL, has_video INTEGER NOT NULL, has_document INTEGER NOT NULL,
    has_audio INTEGER NOT NULL, has_voice INTEGER NOT NULL, has_sticker INTEGER NOT NULL,
    has_animation INTEGER NOT NULL, has_links INTEGER NOT NULL, is_forwarded INTEGER NOT NULL,
    created_at TEXT NOT NULL, updated_at TEXT NOT NULL, edited_at TEXT,
    edit_count INTEGER NOT NULL, deleted_by_bot_at TEXT, deleted_by_bot_reason TEXT,
    deleted_by_bot_actor_id INTEGER, spam_marked_at TEXT, spam_reason TEXT, spam_source TEXT,
    spam_marked_by_user_id INTEGER, spam_type TEXT, poll_previous_text TEXT, poll_options TEXT,
    poll_snapshot_at TEXT, poll_update_id INTEGER, poll_origin TEXT, poll_delta_at TEXT,
    UNIQUE (chat_id, message_id)
);
CREATE TABLE telegram_poll_inbox (
            target TEXT NOT NULL, seq INTEGER NOT NULL, bot_id INTEGER,
            event TEXT NOT NULL CHECK(json_valid(event)),
            expires_at TEXT NOT NULL, rejected_at TEXT,
            PRIMARY KEY(target,seq));
CREATE TABLE telegram_profile_refresh_intents (
    instance_id TEXT NOT NULL, chat_id INTEGER NOT NULL, telegram_user_id INTEGER NOT NULL,
    revision INTEGER NOT NULL, attempts INTEGER NOT NULL, next_attempt_at TEXT NOT NULL,
    completed_revision INTEGER, failed_at TEXT, last_error TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
    PRIMARY KEY (instance_id,chat_id,telegram_user_id)
);
CREATE TABLE telegram_reports (
 id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL,message_id INTEGER NOT NULL CHECK(message_id BETWEEN -2147483648 AND 2147483647),
 reporter_user_id INTEGER NOT NULL,reported_user_id INTEGER NOT NULL,reason TEXT NOT NULL DEFAULT '',target_text TEXT,
 target_media TEXT NOT NULL DEFAULT 'text', target_reply_to_message_id INTEGER CHECK(target_reply_to_message_id BETWEEN -2147483648 AND 2147483647),
 target_created_at TEXT NOT NULL,reporter_snapshot TEXT NOT NULL DEFAULT '{}' CHECK(json_valid(reporter_snapshot)),
 target_snapshot TEXT NOT NULL DEFAULT '{}' CHECK(json_valid(target_snapshot)),
 status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','sent','partial','failed')),
 resolution TEXT NOT NULL DEFAULT 'pending' CHECK(resolution IN ('pending','accepted','rejected')),
 resolved_by_user_id INTEGER,resolved_at TEXT,created_at TEXT NOT NULL,updated_at TEXT NOT NULL,
 UNIQUE(chat_id,message_id)
);
CREATE TABLE telegram_update_inbox (
            bot_id INTEGER NOT NULL, update_id INTEGER NOT NULL,
            kind TEXT NOT NULL CHECK (kind IN ('message','edited_message','message_reaction','message_reaction_count','chat_member')),
            payload TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','done','dead')),
            attempts INTEGER NOT NULL DEFAULT 0, last_error TEXT,
            received_at TEXT NOT NULL, processed_at TEXT,
            admission_version INTEGER, source_lineage_id TEXT, source_epoch INTEGER,
            admitted_owner_generation INTEGER, admitted_chat_id INTEGER, rule_disposition TEXT,
            admitted_rule_revision_id INTEGER, rule_disposition_reason TEXT,
            constraint telegram_update_inbox_provenance_shape check ((
        (admission_version is null
            and source_lineage_id is null and source_epoch is null
            and admitted_owner_generation is null and admitted_chat_id is null
            and rule_disposition is null and admitted_rule_revision_id is null
            and rule_disposition_reason is null)
        or (admission_version = 1
            and source_lineage_id is not null and source_lineage_id <> ''
            and source_epoch > 0 and admitted_owner_generation > 0
            and admitted_chat_id is not null
            and ((rule_disposition = 'pinned' and admitted_rule_revision_id > 0
                    and rule_disposition_reason is null)
                 or (rule_disposition = 'authoritative_disabled'
                    and admitted_rule_revision_id is null
                    and rule_disposition_reason = 'rules_disabled')))
    ) is true),
            PRIMARY KEY (bot_id,update_id)
        );
CREATE TABLE telegram_url_shadow_observations (
 chat_id INTEGER NOT NULL, telegram_user_id INTEGER NOT NULL, source_fingerprint TEXT NOT NULL,
 observed_at TEXT NOT NULL, shadow_score INTEGER NOT NULL CHECK(shadow_score BETWEEN -32768 AND 32767),
 evidence TEXT NOT NULL CHECK(json_valid(evidence)) CHECK(json_type(evidence)='object'),
 PRIMARY KEY(chat_id,telegram_user_id)
);
CREATE TABLE telegram_url_shadow_refresh_jobs (
 id INTEGER PRIMARY KEY AUTOINCREMENT, instance_id TEXT NOT NULL CHECK(length(instance_id) BETWEEN 1 AND 96),
 chat_id INTEGER NOT NULL, telegram_user_id INTEGER NOT NULL, evidence_revision TEXT NOT NULL,
 status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','leased','completed','failed')),
 attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts >= 0) CHECK(attempts <= 2147483647),
 lease_generation INTEGER NOT NULL DEFAULT 0 CHECK(lease_generation >= 0) CHECK(lease_generation <= 2147483647),
 lease_expires_at TEXT, retry_at TEXT NOT NULL, error_kind TEXT,
 created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
 UNIQUE(instance_id,chat_id,telegram_user_id,evidence_revision)
);
CREATE TABLE telegram_user_profiles (
    telegram_user_id INTEGER PRIMARY KEY, username TEXT, first_name TEXT, last_name TEXT,
    is_bot INTEGER NOT NULL, is_premium INTEGER, language_code TEXT, last_seen_at TEXT NOT NULL, updated_at TEXT NOT NULL,
    bio TEXT, profile_photo_small_file_id TEXT, profile_photo_small_file_unique_id TEXT, profile_photo_big_file_id TEXT,
    profile_photo_big_file_unique_id TEXT, profile_photo_file_id TEXT, profile_photo_file_unique_id TEXT,
    profile_photo_width INTEGER, profile_photo_height INTEGER, profile_photo_count INTEGER,
    emoji_status_custom_emoji_id TEXT, profile_accent_color_id INTEGER, profile_raw_json TEXT,
    profile_refreshed_at TEXT, profile_refresh_error TEXT, personal_channel_chat_id INTEGER,
    personal_channel_title TEXT, personal_channel_username TEXT, personal_channel_message_count INTEGER,
    personal_channel_last_message_id INTEGER, personal_channel_last_message_at TEXT, personal_channel_last_text TEXT,
    personal_channel_has_adult_links INTEGER NOT NULL, personal_channel_raw_json TEXT, personal_channel_refreshed_at TEXT,
    personal_channel_fetch_error TEXT, profile_refresh_failure_count INTEGER NOT NULL, profile_refresh_retry_at TEXT
);
CREATE TABLE telegram_username_aliases (
    username_normalized TEXT NOT NULL, telegram_peer_id INTEGER NOT NULL,
    peer_type TEXT NOT NULL CHECK (peer_type IN ('user','bot','private_chat','group','supergroup','channel')),
    source TEXT NOT NULL CHECK (source IN ('user_update','profile_refresh','configured_chat_refresh','known_bot_refresh')),
    observed_at TEXT NOT NULL, is_active INTEGER NOT NULL,
    PRIMARY KEY (username_normalized,telegram_peer_id,peer_type,source)
);
CREATE TABLE telegram_users (
 id INTEGER PRIMARY KEY AUTOINCREMENT, telegram_user_id INTEGER NOT NULL UNIQUE,
 username TEXT, first_name TEXT, last_name TEXT,
 is_admin INTEGER NOT NULL DEFAULT 0 CHECK(is_admin IN (0,1)),
 created_at TEXT NOT NULL, updated_at TEXT NOT NULL
);
CREATE TABLE voice_transcription_jobs (
 id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL,
 message_id INTEGER NOT NULL CHECK(message_id BETWEEN -2147483648 AND 2147483647),
 user_id INTEGER, file_id TEXT NOT NULL, file_unique_id TEXT, media_kind TEXT NOT NULL,
 duration_sec INTEGER CHECK(duration_sec IS NULL OR duration_sec BETWEEN -2147483648 AND 2147483647),
 file_size INTEGER, mime_type TEXT, status TEXT NOT NULL DEFAULT 'pending'
 CHECK(status IN ('pending','retry_wait','processing','preview_sending','downloading','transcribing','cleaning','delivering','delivery_unknown','sent','failed','skipped')),
 error TEXT, asr_provider TEXT, asr_model TEXT, asr_request_id TEXT,
 cleanup_provider TEXT, cleanup_model TEXT, raw_transcript TEXT, cleaned_text TEXT, render_mode TEXT,
 chapters_json TEXT CHECK(chapters_json IS NULL OR json_valid(chapters_json)),
 segments_json TEXT CHECK(segments_json IS NULL OR json_valid(segments_json)),
 raw_asr_json TEXT CHECK(raw_asr_json IS NULL OR json_valid(raw_asr_json)),
 final_html TEXT, full_text_file_id TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
 attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts BETWEEN 0 AND 2147483647),
 next_attempt_at TEXT NOT NULL, processing_started_at TEXT, lease_expires_at TEXT, error_kind TEXT,
 progress_message_id INTEGER CHECK(progress_message_id IS NULL OR progress_message_id BETWEEN -2147483648 AND 2147483647),
 asr_alternatives_json TEXT CHECK(asr_alternatives_json IS NULL OR json_valid(asr_alternatives_json)),
 failure_count INTEGER NOT NULL DEFAULT 0 CHECK(failure_count BETWEEN 0 AND 2147483647),
 full_text_delivery_state TEXT, full_text_message_id INTEGER,
 UNIQUE(chat_id,message_id),
 CHECK((full_text_delivery_state IS NULL AND full_text_message_id IS NULL) OR (full_text_delivery_state IS NOT NULL AND full_text_delivery_state IN ('sending','rejected','unknown') AND full_text_message_id IS NULL AND full_text_file_id IS NULL) OR (full_text_delivery_state IS NOT NULL AND full_text_delivery_state='confirmed' AND full_text_message_id IS NOT NULL AND full_text_message_id BETWEEN 1 AND 2147483647 AND full_text_file_id IS NOT NULL AND length(full_text_file_id)>0)),
 CHECK(full_text_delivery_state IS NULL OR (full_text_delivery_state='sending' AND status='delivering') OR (full_text_delivery_state='confirmed' AND status IN ('delivering','sent','delivery_unknown')) OR (full_text_delivery_state IN ('rejected','unknown') AND status IN ('delivering','delivery_unknown')))
);
CREATE TABLE ask_tool_calls (
 id INTEGER PRIMARY KEY AUTOINCREMENT, ask_run_id INTEGER NOT NULL REFERENCES ask_runs(id) ON DELETE CASCADE,
 step_number INTEGER NOT NULL CHECK(step_number BETWEEN -2147483648 AND 2147483647),
 tool_name TEXT NOT NULL, arguments TEXT NOT NULL DEFAULT '{}' CHECK(json_valid(arguments)),
 status TEXT NOT NULL, result_count INTEGER CHECK(result_count BETWEEN -2147483648 AND 2147483647),
 latency_ms INTEGER,error_kind TEXT,created_at TEXT NOT NULL
);
CREATE TABLE avatar_analysis_jobs (
 id INTEGER PRIMARY KEY AUTOINCREMENT, telegram_user_id INTEGER NOT NULL REFERENCES telegram_user_profiles(telegram_user_id) ON DELETE CASCADE,
 profile_photo_file_id TEXT NOT NULL, profile_photo_file_unique_id TEXT NOT NULL,
 features_snapshot_hash TEXT NOT NULL,prompt_version TEXT NOT NULL,
 status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','processing','retry_wait','succeeded','failed')),
 attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts >= 0) CHECK(attempts <= 2147483647),
 next_attempt_at TEXT NOT NULL,processing_started_at TEXT,lease_expires_at TEXT,provider TEXT,model TEXT,error_kind TEXT,
 created_at TEXT NOT NULL,updated_at TEXT NOT NULL, features_json TEXT NOT NULL DEFAULT '{}' CHECK(json_valid(features_json)),
 UNIQUE(telegram_user_id,profile_photo_file_unique_id,features_snapshot_hash,prompt_version)
);
CREATE TABLE avatar_profile_assessments (
 telegram_user_id INTEGER NOT NULL REFERENCES telegram_user_profiles(telegram_user_id) ON DELETE CASCADE,
 profile_photo_file_unique_id TEXT NOT NULL,features_snapshot_hash TEXT NOT NULL,prompt_version TEXT NOT NULL,
 provider TEXT NOT NULL,model TEXT NOT NULL,input_hash TEXT NOT NULL,assessment_json TEXT NOT NULL CHECK(json_valid(assessment_json)),
 response_json TEXT NOT NULL CHECK(json_valid(response_json)),analyzed_at TEXT NOT NULL,
 PRIMARY KEY(telegram_user_id,profile_photo_file_unique_id,features_snapshot_hash,prompt_version)
);
CREATE TABLE chat_research_runs (
 id INTEGER PRIMARY KEY AUTOINCREMENT,post_comment_job_id INTEGER REFERENCES post_comment_jobs(id) ON DELETE CASCADE,
 "plan" TEXT CHECK(plan IS NULL OR json_valid(plan)),retrieval_candidates TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(retrieval_candidates)),
 expanded_contexts TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(expanded_contexts)),
 used_chat_message_ids TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(used_chat_message_ids) AND json_type(used_chat_message_ids)='array'),
 evidence_rejection_reason TEXT,created_at TEXT NOT NULL,updated_at TEXT NOT NULL,
 UNIQUE(post_comment_job_id)
);
CREATE TABLE llm_generations (
 id INTEGER PRIMARY KEY AUTOINCREMENT,
 post_comment_job_id INTEGER REFERENCES post_comment_jobs(id) ON DELETE CASCADE,
 provider TEXT NOT NULL, model TEXT NOT NULL, prompt TEXT NOT NULL,
 image_used INTEGER NOT NULL DEFAULT 0 CHECK(image_used IN (0,1)),
 response TEXT, final_html TEXT, created_at TEXT NOT NULL,
 attempts TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(attempts)),
 used_search_result_id INTEGER CHECK(used_search_result_id BETWEEN -2147483648 AND 2147483647),
 used_chat_message_ids TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(used_chat_message_ids) AND json_type(used_chat_message_ids)='array')
);
CREATE TABLE manual_moderation_actions (
 id INTEGER PRIMARY KEY AUTOINCREMENT,
 batch_id INTEGER NOT NULL REFERENCES manual_moderation_batches(id),
 chat_id INTEGER NOT NULL,target_user_id INTEGER NOT NULL,actor_user_id INTEGER NOT NULL,
 "action" TEXT NOT NULL CHECK(action IN ('mute','ban','warn','auto_mute')), reason TEXT,
 status TEXT NOT NULL CHECK(status IN ('pending','processing','applied','failed','unknown','revoked','superseded','expired')),
 created_at TEXT NOT NULL, expires_at TEXT, processing_lease_expires_at TEXT,
 supersedes_action_id INTEGER REFERENCES manual_moderation_actions(id),
 automatic INTEGER NOT NULL DEFAULT 0 CHECK(automatic IN (0,1)),
 CHECK(expires_at IS NULL OR expires_at > created_at)
);
CREATE TABLE post_comment_job_operator_audit (
 id INTEGER PRIMARY KEY AUTOINCREMENT,
 post_comment_job_id INTEGER NOT NULL REFERENCES post_comment_jobs(id) ON DELETE RESTRICT,
 "action" TEXT NOT NULL CHECK(action IN ('mark_delivered','mark_failed','retry')),
 actor TEXT NOT NULL CHECK(length(actor) >= 1 AND length(actor) <= 128),
 reason TEXT NOT NULL CHECK(length(reason) >= 1 AND length(reason) <= 1000),
 previous_status TEXT NOT NULL, resulting_status TEXT NOT NULL, created_at TEXT NOT NULL
);
CREATE TABLE post_history_entries (
 id INTEGER PRIMARY KEY AUTOINCREMENT,
 post_comment_job_id INTEGER NOT NULL REFERENCES post_comment_jobs(id) ON DELETE CASCADE,
 source_channel_id INTEGER NOT NULL, source_message_id INTEGER NOT NULL CHECK(source_message_id BETWEEN -2147483648 AND 2147483647),
 post_text TEXT NOT NULL, bot_comment TEXT NOT NULL,
 used_search_result TEXT CHECK(used_search_result IS NULL OR json_valid(used_search_result)),
 summary TEXT, entities TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(entities) AND json_type(entities)='array'),
 used_angle TEXT, external_fact TEXT, external_source_url TEXT, skip_reason TEXT,
 status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','processing','ready','ignored','retry','failed')),
 attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts BETWEEN -2147483648 AND 2147483647),
 next_attempt_at TEXT NOT NULL, processing_started_at TEXT, provider TEXT, model TEXT,
 embedding TEXT, embedding_model TEXT, error_kind TEXT,
 created_at TEXT NOT NULL, updated_at TEXT NOT NULL, lease_expires_at TEXT,
 lease_reclaim_count INTEGER NOT NULL DEFAULT 0 CHECK(lease_reclaim_count >= 0) CHECK(lease_reclaim_count <= 2147483647),
 embedding_gemma2 TEXT, embedding_gemma2_model TEXT,
 CHECK(status <> 'ignored' OR summary IS NULL),
 CHECK((status='ready')=(summary IS NOT NULL AND (embedding IS NOT NULL OR embedding_gemma2 IS NOT NULL))),
 UNIQUE(post_comment_job_id), UNIQUE(source_channel_id,source_message_id)
);

CREATE TABLE search_runs (
 id INTEGER PRIMARY KEY AUTOINCREMENT,post_comment_job_id INTEGER NOT NULL REFERENCES post_comment_jobs(id) ON DELETE CASCADE,
 status TEXT NOT NULL,skipped_reason TEXT,latency_ms INTEGER NOT NULL DEFAULT 0,
 queries TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(queries)),results TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(results)),created_at TEXT NOT NULL
);
CREATE TABLE spammer_avatar_embeddings (
 chat_id INTEGER NOT NULL,telegram_user_id INTEGER NOT NULL,avatar_file_unique_id TEXT NOT NULL,
 avatar_file_id TEXT,embedding TEXT,embedding_model TEXT,
 status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','processing','retry_wait','ready','failed','ignored')),
 attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts BETWEEN -2147483648 AND 2147483647),
 next_attempt_at TEXT NOT NULL,processing_started_at TEXT,lease_expires_at TEXT,error_kind TEXT,
 lease_reclaim_count INTEGER NOT NULL DEFAULT 0 CHECK(lease_reclaim_count >= 0) CHECK(lease_reclaim_count <= 2147483647),
 confirmed_at TEXT NOT NULL,created_at TEXT NOT NULL,updated_at TEXT NOT NULL,dataset_avatar_file_id TEXT,
 claim_token TEXT CHECK(claim_token IS NULL OR (
    status='processing' AND length(claim_token)=36
    AND substr(claim_token,9,1)='-' AND substr(claim_token,14,1)='-'
    AND substr(claim_token,19,1)='-' AND substr(claim_token,24,1)='-'
    AND length(replace(claim_token,'-',''))=32
    AND replace(claim_token,'-','') NOT GLOB '*[^0-9a-f]*'
 )),
 CHECK((status='ready')=(embedding IS NOT NULL AND embedding_model IS NOT NULL)),
 CHECK(status='ready' OR avatar_file_id IS NOT NULL),
 CHECK(status<>'ready' OR avatar_file_id IS NULL),
 PRIMARY KEY(chat_id,telegram_user_id,avatar_file_unique_id),
 FOREIGN KEY(chat_id,telegram_user_id) REFERENCES telegram_chat_users(chat_id,telegram_user_id) ON DELETE CASCADE
);
CREATE TABLE sticker_message_embeddings (
 chat_id INTEGER NOT NULL, telegram_user_id INTEGER NOT NULL, message_id INTEGER NOT NULL CHECK(message_id BETWEEN -2147483648 AND 2147483647),
 sticker_file_unique_id TEXT NOT NULL, sticker_file_id TEXT NOT NULL, pack_name TEXT, embedding TEXT, embedding_model TEXT,
 status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','processing','retry_wait','ready','failed')),
 attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts BETWEEN -2147483648 AND 2147483647),
 next_attempt_at TEXT NOT NULL, processing_started_at TEXT, lease_expires_at TEXT, error_kind TEXT,
 created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
 lease_reclaim_count INTEGER NOT NULL DEFAULT 0 CHECK(lease_reclaim_count >= 0) CHECK(lease_reclaim_count <= 2147483647),
 CHECK((status='ready')=(embedding IS NOT NULL AND embedding_model IS NOT NULL)),
 PRIMARY KEY(chat_id,message_id,sticker_file_unique_id),
 FOREIGN KEY(chat_id,message_id) REFERENCES telegram_messages(chat_id,message_id) ON DELETE CASCADE
);
CREATE TABLE telegram_chat_notes (
 id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL, note TEXT NOT NULL,
 created_by_user_id INTEGER NOT NULL, source_ask_run_id INTEGER REFERENCES ask_runs(id) ON DELETE SET NULL,
 status TEXT NOT NULL DEFAULT 'active' CHECK(status IN ('active','retracted')),
 created_at TEXT NOT NULL, retracted_at TEXT, retracted_by_user_id INTEGER);
CREATE TABLE telegram_message_embeddings (
 chat_id INTEGER NOT NULL, message_id INTEGER NOT NULL CHECK(message_id BETWEEN -2147483648 AND 2147483647),
 embedding TEXT, embedding_model TEXT,
 status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','processing','retry_wait','ready','failed','ignored')),
 attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts BETWEEN -2147483648 AND 2147483647),
 next_attempt_at TEXT NOT NULL, processing_started_at TEXT, lease_expires_at TEXT, error_kind TEXT,
 created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
 lease_reclaim_count INTEGER NOT NULL DEFAULT 0 CHECK(lease_reclaim_count >= 0) CHECK(lease_reclaim_count <= 2147483647),
 CHECK((status='ready')=(embedding IS NOT NULL AND embedding_model IS NOT NULL)),
 PRIMARY KEY(chat_id,message_id),
 FOREIGN KEY(chat_id,message_id) REFERENCES telegram_messages(chat_id,message_id) ON DELETE CASCADE
);
CREATE TABLE telegram_message_embeddings_gemma (
 chat_id INTEGER NOT NULL, message_id INTEGER NOT NULL CHECK(message_id BETWEEN -2147483648 AND 2147483647),
 embedding TEXT, embedding_model TEXT,
 status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','processing','retry_wait','ready','failed','ignored')),
 attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts BETWEEN -2147483648 AND 2147483647),
 next_attempt_at TEXT NOT NULL, processing_started_at TEXT, lease_expires_at TEXT, error_kind TEXT,
 created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
 lease_reclaim_count INTEGER NOT NULL DEFAULT 0 CHECK(lease_reclaim_count >= 0) CHECK(lease_reclaim_count <= 2147483647),
 CHECK((status='ready')=(embedding IS NOT NULL AND embedding_model IS NOT NULL)),
 PRIMARY KEY(chat_id,message_id),
 FOREIGN KEY(chat_id,message_id) REFERENCES telegram_messages(chat_id,message_id) ON DELETE CASCADE
);
CREATE TABLE telegram_message_embeddings_gemma2 (
 chat_id INTEGER NOT NULL, message_id INTEGER NOT NULL CHECK(message_id BETWEEN -2147483648 AND 2147483647),
 embedding TEXT, embedding_model TEXT,
 status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','processing','retry_wait','ready','failed','ignored')),
 attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts BETWEEN -2147483648 AND 2147483647),
 next_attempt_at TEXT NOT NULL, processing_started_at TEXT, lease_expires_at TEXT, error_kind TEXT,
 created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
 lease_reclaim_count INTEGER NOT NULL DEFAULT 0 CHECK(lease_reclaim_count >= 0) CHECK(lease_reclaim_count <= 2147483647),
 claim_generation INTEGER NOT NULL DEFAULT 0 CHECK(claim_generation>=0),
 CHECK((status='ready')=(embedding IS NOT NULL AND embedding_model IS NOT NULL)),
 PRIMARY KEY(chat_id,message_id),
 FOREIGN KEY(chat_id,message_id) REFERENCES telegram_messages(chat_id,message_id) ON DELETE CASCADE
);
CREATE TABLE telegram_message_url_evidence (
    chat_id INTEGER NOT NULL, message_id INTEGER NOT NULL, parser_version INTEGER NOT NULL,
    item_index INTEGER NOT NULL, kind TEXT NOT NULL CHECK (kind IN ('url','mention','user_id','hashtag','cashtag','bot_command')),
    source TEXT NOT NULL CHECK (source IN ('visible_text','telegram_entity','rich_message','qr')),
    target_sha256 TEXT NOT NULL, host TEXT, display_hint TEXT NOT NULL,
    privacy_sensitive INTEGER NOT NULL CHECK (privacy_sensitive IN (0,1)), created_at TEXT NOT NULL,
    qr_relation TEXT CHECK (qr_relation IS NULL OR qr_relation IN ('affiliated','external','unresolved')),
    CHECK (qr_relation IS NULL OR (source='qr' AND kind='url')),
    PRIMARY KEY (chat_id,message_id,parser_version,source,item_index),
    FOREIGN KEY (chat_id,message_id) REFERENCES telegram_messages(chat_id,message_id) ON DELETE CASCADE
);
CREATE TABLE telegram_message_url_evidence_runs (
    chat_id INTEGER NOT NULL, message_id INTEGER NOT NULL, parser_version INTEGER NOT NULL,
    source_fingerprint TEXT NOT NULL, target_count INTEGER NOT NULL CHECK (target_count BETWEEN 0 AND 128),
    processed_at TEXT NOT NULL, PRIMARY KEY (chat_id,message_id,parser_version),
    FOREIGN KEY (chat_id,message_id) REFERENCES telegram_messages(chat_id,message_id) ON DELETE CASCADE
);
CREATE TABLE telegram_new_user_profile_audits (
 chat_id INTEGER NOT NULL,
 telegram_user_id INTEGER NOT NULL,
 analyzed_at TEXT NOT NULL,
 first_seen_at TEXT,
 last_seen_at TEXT,
 account_seen_age_sec INTEGER,
 chat_age_sec INTEGER,
 first_message_id INTEGER CHECK(first_message_id BETWEEN -2147483648 AND 2147483647),
 last_message_id INTEGER CHECK(last_message_id BETWEEN -2147483648 AND 2147483647),
 message_count INTEGER NOT NULL DEFAULT 0,
 reply_count INTEGER NOT NULL DEFAULT 0,
 link_count INTEGER NOT NULL DEFAULT 0,
 media_count INTEGER NOT NULL DEFAULT 0,
 voice_count INTEGER NOT NULL DEFAULT 0,
 reply_to_channel_post_count INTEGER NOT NULL DEFAULT 0,
 reply_to_bot_count INTEGER NOT NULL DEFAULT 0,
 top_level_message_count INTEGER NOT NULL DEFAULT 0,
 reply_to_comment_count INTEGER NOT NULL DEFAULT 0,
 only_replies_or_comments INTEGER NOT NULL DEFAULT 0 CHECK(only_replies_or_comments IN (0,1)),
 only_channel_post_comments INTEGER NOT NULL DEFAULT 0 CHECK(only_channel_post_comments IN (0,1)),
 message_count_24h INTEGER NOT NULL DEFAULT 0,
 link_count_24h INTEGER NOT NULL DEFAULT 0,
 burst_messages_per_min TEXT,
 first_message_text TEXT,
 first_message_len INTEGER CHECK(first_message_len BETWEEN -2147483648 AND 2147483647),
 last_message_text TEXT,
 last_message_len INTEGER CHECK(last_message_len BETWEEN -2147483648 AND 2147483647),
 normalized_message_count INTEGER NOT NULL DEFAULT 0,
 distinct_normalized_message_count INTEGER NOT NULL DEFAULT 0,
 duplicate_normalized_message_count INTEGER NOT NULL DEFAULT 0,
 max_normalized_message_reuse_count INTEGER NOT NULL DEFAULT 0,
 max_pairwise_message_similarity TEXT,
 avg_message_len TEXT,
 repetitive_message_pattern INTEGER NOT NULL DEFAULT 0 CHECK(repetitive_message_pattern IN (0,1)),
 telegram_user_id_bucket TEXT,
 telegram_user_id_rank_ratio TEXT,
 telegram_user_id_is_recent INTEGER NOT NULL DEFAULT 0 CHECK(telegram_user_id_is_recent IN (0,1)),
 username TEXT,
 username_len INTEGER CHECK(username_len BETWEEN -2147483648 AND 2147483647),
 username_has_digits INTEGER NOT NULL DEFAULT 0 CHECK(username_has_digits IN (0,1)),
 username_digit_count INTEGER NOT NULL DEFAULT 0 CHECK(username_digit_count BETWEEN -2147483648 AND 2147483647),
 username_has_random_suffix INTEGER NOT NULL DEFAULT 0 CHECK(username_has_random_suffix IN (0,1)),
 username_pattern TEXT,
 first_name TEXT,
 last_name TEXT,
 display_name TEXT,
 first_name_feminine_pattern INTEGER NOT NULL DEFAULT 0 CHECK(first_name_feminine_pattern IN (0,1)),
 display_name_reuse_count INTEGER NOT NULL DEFAULT 0,
 display_name_reuse_spammer_count INTEGER NOT NULL DEFAULT 0,
 display_name_reused_by_spammers INTEGER NOT NULL DEFAULT 0 CHECK(display_name_reused_by_spammers IN (0,1)),
 is_bot INTEGER NOT NULL DEFAULT 0 CHECK(is_bot IN (0,1)),
 is_premium INTEGER CHECK(is_premium IN (0,1)),
 language_code TEXT,
 bio TEXT,
 bio_len INTEGER CHECK(bio_len BETWEEN -2147483648 AND 2147483647),
 has_profile_photo INTEGER NOT NULL DEFAULT 0 CHECK(has_profile_photo IN (0,1)),
 profile_photo_count INTEGER CHECK(profile_photo_count BETWEEN -2147483648 AND 2147483647),
 profile_photo_reuse_count INTEGER NOT NULL DEFAULT 0,
 profile_photo_file_unique_id TEXT,
 profile_photo_dc_id INTEGER CHECK(profile_photo_dc_id BETWEEN -2147483648 AND 2147483647),
 profile_photo_dc_source TEXT,
 profile_photo_width INTEGER CHECK(profile_photo_width BETWEEN -2147483648 AND 2147483647),
 profile_photo_height INTEGER CHECK(profile_photo_height BETWEEN -2147483648 AND 2147483647),
 has_emoji_status INTEGER NOT NULL DEFAULT 0 CHECK(has_emoji_status IN (0,1)),
 profile_accent_color_id INTEGER CHECK(profile_accent_color_id BETWEEN -32768 AND 32767),
 personal_channel_chat_id INTEGER,
 personal_channel_title TEXT,
 personal_channel_username TEXT,
 personal_channel_message_count INTEGER CHECK(personal_channel_message_count BETWEEN -2147483648 AND 2147483647),
 personal_channel_last_message_id INTEGER CHECK(personal_channel_last_message_id BETWEEN -2147483648 AND 2147483647),
 personal_channel_last_message_at TEXT,
 personal_channel_last_text TEXT,
 personal_channel_has_adult_links INTEGER NOT NULL DEFAULT 0 CHECK(personal_channel_has_adult_links IN (0,1)),
 personal_channel_has_invite_link INTEGER NOT NULL DEFAULT 0 CHECK(personal_channel_has_invite_link IN (0,1)),
 personal_channel_has_external_link INTEGER NOT NULL DEFAULT 0 CHECK(personal_channel_has_external_link IN (0,1)),
 personal_channel_title_len INTEGER CHECK(personal_channel_title_len BETWEEN -2147483648 AND 2147483647),
 personal_channel_last_text_len INTEGER CHECK(personal_channel_last_text_len BETWEEN -2147483648 AND 2147483647),
 personal_channel_refreshed_at TEXT,
 personal_channel_fetch_error TEXT,
 member_status TEXT,
 member_is_present INTEGER CHECK(member_is_present IN (0,1)),
 member_is_admin INTEGER CHECK(member_is_admin IN (0,1)),
 join_event_seen INTEGER NOT NULL DEFAULT 0 CHECK(join_event_seen IN (0,1)),
 invite_link TEXT,
 via_chat_folder_invite_link INTEGER NOT NULL DEFAULT 0 CHECK(via_chat_folder_invite_link IN (0,1)),
 risk_score INTEGER NOT NULL DEFAULT 0 CHECK(risk_score BETWEEN -2147483648 AND 2147483647),
 risk_level TEXT NOT NULL DEFAULT 'low',
 primary_risk_class TEXT,
 risk_class_scores TEXT NOT NULL DEFAULT '{}' CHECK(json_valid(risk_class_scores)),
 risk_labels TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(risk_labels)),
 risk_reasons TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(risk_reasons)),
 raw_features TEXT NOT NULL DEFAULT '{}' CHECK(json_valid(raw_features)),
 risk_signal_breakdown TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(risk_signal_breakdown)),
 first_message_marker_assessment TEXT CHECK(first_message_marker_assessment IS NULL OR json_valid(first_message_marker_assessment)),
 first_message_embedding TEXT,
 first_message_embedding_model TEXT,
 first_message_spam_similarity TEXT,
 first_message_template_matches INTEGER NOT NULL DEFAULT 0 CHECK(first_message_template_matches BETWEEN -2147483648 AND 2147483647),
 first_message_analysis_at TEXT,
 risk_baseline_score INTEGER NOT NULL DEFAULT 0 CHECK(risk_baseline_score BETWEEN -2147483648 AND 2147483647),
 risk_baseline_signals TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(risk_baseline_signals)),
 risk_first_message_score INTEGER NOT NULL DEFAULT 0 CHECK(risk_first_message_score BETWEEN -2147483648 AND 2147483647),
 risk_first_message_signals TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(risk_first_message_signals)),
 risk_avatar_score INTEGER NOT NULL DEFAULT 0 CHECK(risk_avatar_score BETWEEN -2147483648 AND 2147483647),
 risk_avatar_signals TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(risk_avatar_signals)),
 unified_audit_snapshot_hash TEXT,
 unified_audit_generation INTEGER NOT NULL DEFAULT 0,
 telegram_user_id_spam_probability TEXT,
 telegram_user_id_risk_model_version TEXT,
 risk_profile TEXT,
 risk_profile_version TEXT,
 telegram_id_model_version TEXT,
 risk_personal_channel_score INTEGER NOT NULL DEFAULT 0 CHECK(risk_personal_channel_score BETWEEN -2147483648 AND 2147483647),
 risk_personal_channel_signals TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(risk_personal_channel_signals)),
 personal_channel_title_reuse_count INTEGER NOT NULL DEFAULT 0,
 personal_channel_title_reuse_spammer_count INTEGER NOT NULL DEFAULT 0,
 personal_channel_title_reused_by_spammers INTEGER NOT NULL DEFAULT 0 CHECK(personal_channel_title_reused_by_spammers IN (0,1)),
 first_message_embedding_gemma2 TEXT,
 first_message_embedding_gemma2_model TEXT,
 risk_external_score INTEGER NOT NULL DEFAULT 0 CHECK(risk_external_score BETWEEN -2147483648 AND 2147483647),
 risk_external_signals TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(risk_external_signals)),
 risk_decision_job_id INTEGER REFERENCES moderation_decision_jobs(id) ON DELETE SET NULL,
 risk_decision_message_id INTEGER CHECK(risk_decision_message_id BETWEEN -2147483648 AND 2147483647),
 risk_decision_score INTEGER NOT NULL DEFAULT 0 CHECK(risk_decision_score BETWEEN -2147483648 AND 2147483647),
 risk_decision_signals TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(risk_decision_signals)),
 risk_contact_score INTEGER NOT NULL DEFAULT 0 CHECK(risk_contact_score BETWEEN -2147483648 AND 2147483647),
 risk_contact_signals TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(risk_contact_signals)),
 CHECK(risk_personal_channel_score >= 0),
 CHECK(risk_avatar_score >= 0),
 CHECK(risk_baseline_score >= 0),
 CHECK(risk_external_score >= 0),
 CHECK(risk_first_message_score >= 0),
 CHECK(risk_contact_score BETWEEN 0 AND 15),
 CHECK(risk_decision_score BETWEEN 0 AND 100),
 CHECK(json_type(risk_contact_signals)='array'),
 CHECK(json_type(risk_decision_signals)='array'),
 CHECK(telegram_user_id_spam_probability IS NULL OR (json_valid(telegram_user_id_spam_probability) AND json_type(telegram_user_id_spam_probability) IN ('integer','real') AND CAST(telegram_user_id_spam_probability AS REAL) BETWEEN 0 AND 1)),
 PRIMARY KEY(chat_id,telegram_user_id)
);
CREATE TABLE telegram_poll_answers (
            chat_id INTEGER NOT NULL,message_id INTEGER NOT NULL,actor_kind TEXT NOT NULL,
            actor_id INTEGER NOT NULL,update_id INTEGER NOT NULL,
            option_ids TEXT NOT NULL,persistent_ids TEXT NOT NULL,
            PRIMARY KEY(chat_id,message_id,actor_kind,actor_id),
            FOREIGN KEY(chat_id,message_id) REFERENCES telegram_messages(chat_id,message_id) ON DELETE CASCADE
        );
CREATE TABLE telegram_poll_option_events (
        chat_id INTEGER NOT NULL,message_id INTEGER NOT NULL,persistent_id TEXT NOT NULL,service_id INTEGER NOT NULL,
        update_id INTEGER,option_data TEXT,PRIMARY KEY(chat_id,message_id,persistent_id),
        FOREIGN KEY(chat_id,message_id) REFERENCES telegram_messages(chat_id,message_id) ON DELETE CASCADE
    );
CREATE TABLE telegram_profile_identity_observations (
 telegram_user_id INTEGER NOT NULL REFERENCES telegram_user_profiles(telegram_user_id) ON DELETE CASCADE,
 snapshot_key TEXT NOT NULL, username_normalized TEXT, display_name_normalized TEXT,
 profile_photo_file_unique_id TEXT, first_seen_at TEXT NOT NULL,last_seen_at TEXT NOT NULL,
 observation_id INTEGER NOT NULL, PRIMARY KEY(telegram_user_id,snapshot_key)
);
CREATE TABLE telegram_qr_scan_jobs (
 id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL,
 message_id INTEGER NOT NULL CHECK(message_id BETWEEN -2147483648 AND 2147483647),
 file_id TEXT NOT NULL, file_unique_id TEXT NOT NULL,
 status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','leased','succeeded','failed')),
 attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts >= 0) CHECK(attempts <= 2147483647),
 lease_generation INTEGER NOT NULL DEFAULT 0 CHECK(lease_generation >= 0) CHECK(lease_generation <= 2147483647),
 lease_expires_at TEXT, retry_at TEXT NOT NULL,
 reference_count INTEGER NOT NULL DEFAULT 0 CHECK(reference_count BETWEEN 0 AND 64),
 error_kind TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
 UNIQUE(chat_id,message_id,file_unique_id),
 FOREIGN KEY(chat_id,message_id) REFERENCES telegram_messages(chat_id,message_id) ON DELETE CASCADE
);
CREATE TABLE telegram_report_deliveries (
 report_id INTEGER NOT NULL REFERENCES telegram_reports(id) ON DELETE CASCADE,
 admin_user_id INTEGER NOT NULL,status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','processing','sending','sent','unreachable','failed','delivery_unknown','accepted_unaddressable')),
 attempt_count INTEGER NOT NULL DEFAULT 0 CHECK(attempt_count BETWEEN -2147483648 AND 2147483647),
 next_attempt_at TEXT NOT NULL,lease_expires_at TEXT,telegram_message_id INTEGER CHECK(telegram_message_id BETWEEN -2147483648 AND 2147483647),
 error_kind TEXT,created_at TEXT NOT NULL,updated_at TEXT NOT NULL,
 PRIMARY KEY(report_id,admin_user_id)
);
CREATE TABLE telegram_risk_captcha_challenges (
 id TEXT NOT NULL PRIMARY KEY, chat_id INTEGER NOT NULL, telegram_user_id INTEGER NOT NULL,
 audit_job_id INTEGER, risk_score INTEGER NOT NULL CHECK(risk_score BETWEEN 0 AND 100),
 question TEXT NOT NULL, options TEXT NOT NULL CHECK(json_valid(options)) CHECK(json_type(options)='array'),
 correct_option INTEGER NOT NULL CHECK(correct_option BETWEEN 0 AND 3),
 restore_permissions TEXT NOT NULL CHECK(json_valid(restore_permissions)) CHECK(json_type(restore_permissions)='object'),
 restriction_applied_at TEXT, message_id INTEGER CHECK(message_id BETWEEN -2147483648 AND 2147483647),
 status TEXT NOT NULL DEFAULT 'preparing' CHECK(status IN ('preparing','setting_up','pending','solving','expiring','passed','failed','overridden','setup_failed','expired')),
 attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts >= 0) CHECK(attempts <= 2147483647),
 setup_attempts INTEGER NOT NULL DEFAULT 0 CHECK(setup_attempts >= 0) CHECK(setup_attempts <= 2147483647),
 setup_next_attempt_at TEXT NOT NULL, setup_lease_expires_at TEXT, setup_error_kind TEXT,
 created_at TEXT NOT NULL, updated_at TEXT NOT NULL, solved_at TEXT, expires_at TEXT,
 ephemeral_message_id INTEGER CHECK(ephemeral_message_id BETWEEN -2147483648 AND 2147483647),
 decision_job_id INTEGER REFERENCES moderation_decision_jobs(id),
 ban_on_failure INTEGER NOT NULL DEFAULT 0 CHECK(ban_on_failure IN (0,1)),
 CHECK((audit_job_id IS NOT NULL)+(decision_job_id IS NOT NULL)=1),
 UNIQUE(chat_id,telegram_user_id)
);
CREATE TABLE telegram_user_notes (
 id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL,
 telegram_user_id INTEGER NOT NULL REFERENCES telegram_user_profiles(telegram_user_id) ON DELETE CASCADE,
 note TEXT NOT NULL, created_by_user_id INTEGER NOT NULL,
 source_ask_run_id INTEGER REFERENCES ask_runs(id) ON DELETE SET NULL,
 status TEXT NOT NULL DEFAULT 'active' CHECK(status IN ('active','retracted')),
 created_at TEXT NOT NULL, retracted_at TEXT, retracted_by_user_id INTEGER,
 source_message_ids TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(source_message_ids)));
CREATE TABLE manual_moderation_events (
 id INTEGER PRIMARY KEY AUTOINCREMENT,
 batch_id INTEGER NOT NULL REFERENCES manual_moderation_batches(id),
 action_id INTEGER REFERENCES manual_moderation_actions(id),
 chat_id INTEGER NOT NULL,target_user_id INTEGER,actor_user_id INTEGER NOT NULL,
 event TEXT NOT NULL CHECK(event IN ('requested','applied','failed','unknown','revoked','superseded','undo_skipped')),
 reason TEXT,details TEXT,created_at TEXT NOT NULL
);
CREATE TABLE manual_moderation_operations (
 id INTEGER PRIMARY KEY AUTOINCREMENT,
 batch_id INTEGER NOT NULL REFERENCES manual_moderation_batches(id) ON DELETE CASCADE,
 action_id INTEGER NOT NULL REFERENCES manual_moderation_actions(id) ON DELETE CASCADE,
 chat_id INTEGER NOT NULL,target_user_id INTEGER NOT NULL,actor_user_id INTEGER NOT NULL,
 operation_kind TEXT NOT NULL CHECK(operation_kind IN ('apply','revoke','undo','restore','legacy')),
 status TEXT NOT NULL CHECK(status IN ('pending','processing','succeeded','failed','unknown')),
 lease_expires_at TEXT,details TEXT,created_at TEXT NOT NULL,updated_at TEXT NOT NULL,
 UNIQUE(batch_id,action_id,operation_kind)
);
CREATE INDEX ask_conversation_memory_epochs_updated_idx ON ask_conversation_memory_epochs(updated_at);
CREATE INDEX ask_conversation_memory_expiry_idx ON ask_conversation_memory(expires_at);
CREATE INDEX ask_conversation_memory_recent_idx ON ask_conversation_memory(instance_id,profile_key,chat_id,thread_root_message_id,participant_user_id,created_at DESC,command_message_id DESC);
CREATE INDEX ask_gateway_invocations_expired_lease_idx ON ask_gateway_invocations(lease_until) WHERE completed_at IS NULL;
CREATE INDEX ask_runs_chat_created_idx ON ask_runs(chat_id,created_at DESC);
CREATE INDEX ask_tool_calls_run_idx ON ask_tool_calls(ask_run_id,step_number);
CREATE INDEX avatar_analysis_jobs_lease_idx ON avatar_analysis_jobs(lease_expires_at) WHERE status='processing';
CREATE INDEX avatar_analysis_jobs_ready_idx ON avatar_analysis_jobs(next_attempt_at,id) WHERE status IN ('pending','retry_wait');
CREATE INDEX avatar_profile_assessments_user_idx ON avatar_profile_assessments(telegram_user_id,analyzed_at DESC);
CREATE INDEX first_message_spam_analysis_jobs_ready_idx ON first_message_spam_analysis_jobs(next_attempt_at,id) WHERE status IN ('pending','retry_wait');
CREATE UNIQUE INDEX llm_generations_post_comment_job_id_unique ON llm_generations(post_comment_job_id) WHERE post_comment_job_id IS NOT NULL;
CREATE INDEX manual_moderation_actions_target_idx ON manual_moderation_actions(chat_id,target_user_id,created_at DESC);
CREATE INDEX manual_moderation_active_warns_idx ON manual_moderation_actions(chat_id,target_user_id,expires_at) WHERE "action"='warn' AND status='applied';
CREATE INDEX manual_moderation_batches_recovery_idx ON manual_moderation_batches(status,processing_lease_expires_at) WHERE status IN ('accepted','prepared','running','unknown');
CREATE INDEX manual_moderation_events_target_idx ON manual_moderation_events(chat_id,target_user_id,created_at DESC);
CREATE UNIQUE INDEX manual_moderation_one_applied_restriction_idx ON manual_moderation_actions(chat_id,target_user_id) WHERE status='applied' AND "action" IN ('mute','ban','auto_mute');
CREATE UNIQUE INDEX manual_moderation_one_inflight_action_idx ON manual_moderation_actions(chat_id,target_user_id) WHERE status IN ('pending','processing');
CREATE UNIQUE INDEX manual_moderation_one_inflight_operation_idx ON manual_moderation_operations(chat_id,target_user_id) WHERE status IN ('pending','processing');
CREATE UNIQUE INDEX manual_moderation_one_restriction_per_batch_target_idx ON manual_moderation_actions(batch_id,target_user_id,"action") WHERE "action" IN ('mute','ban','auto_mute');
CREATE UNIQUE INDEX manual_moderation_one_warning_per_batch_target_idx ON manual_moderation_actions(batch_id,target_user_id) WHERE "action"='warn';
CREATE INDEX manual_moderation_operations_recovery_idx ON manual_moderation_operations(batch_id,status,lease_expires_at) WHERE status IN ('pending','processing','unknown');
CREATE INDEX manual_sender_chat_operations_chat_id_sender_chat_id_idx ON manual_sender_chat_operations(chat_id,sender_chat_id);
CREATE INDEX manual_sender_chat_operations_pending_idx ON manual_sender_chat_operations(chat_id,id) WHERE status IN ('started','unknown');
CREATE INDEX moderation_decision_action_ready_idx ON moderation_decision_jobs(instance_id,action_next_attempt_at,id) WHERE action_status IN ('pending','retry_wait','processing');
CREATE INDEX moderation_decision_ready_idx ON moderation_decision_jobs(instance_id,next_attempt_at,id) WHERE status IN ('pending','retry_wait','processing');
CREATE INDEX new_user_audit_jobs_lease_idx ON new_user_audit_jobs(lease_expires_at,id) WHERE status='processing';
CREATE INDEX new_user_audit_jobs_materialization_idx ON new_user_audit_jobs(materialization_status,materialization_version,id) WHERE status='succeeded';
CREATE INDEX new_user_audit_jobs_materialization_lease_idx ON new_user_audit_jobs(materialization_lease_expires_at,id) WHERE status='succeeded' AND materialization_status='processing';
CREATE INDEX new_user_audit_jobs_materialization_ready_idx ON new_user_audit_jobs(materialization_next_attempt_at,id) WHERE status='succeeded' AND materialization_status IN ('pending','retry_wait');
CREATE INDEX new_user_audit_jobs_ready_idx ON new_user_audit_jobs(next_attempt_at,id) WHERE status IN ('pending','retry_wait');
CREATE INDEX post_comment_job_operator_audit_job_created_idx ON post_comment_job_operator_audit(post_comment_job_id,created_at DESC);
CREATE INDEX post_comment_jobs_delivery_unknown_idx ON post_comment_jobs(updated_at,id) WHERE status='delivery_unknown';
CREATE INDEX post_comment_jobs_operator_retry_processing_idx ON post_comment_jobs(lease_expires_at) WHERE status='processing' AND operator_retry_only=1;
CREATE INDEX post_comment_jobs_processing_lease_idx ON post_comment_jobs(lease_expires_at) WHERE status='processing';
CREATE INDEX post_comment_jobs_ready_idx ON post_comment_jobs(next_attempt_at,id) WHERE status IN ('pending','retry_wait');
CREATE INDEX post_comment_jobs_sending_lease_idx ON post_comment_jobs(lease_expires_at) WHERE status='sending';
CREATE INDEX post_comment_jobs_sent_at_idx ON post_comment_jobs(discussion_chat_id,sent_at) WHERE status='sent';
CREATE INDEX post_history_entries_claim_idx ON post_history_entries(next_attempt_at,created_at) WHERE status IN ('pending','retry');
CREATE INDEX post_history_entries_processing_lease_idx ON post_history_entries(lease_expires_at,id) WHERE status='processing';
CREATE INDEX post_history_entries_ready_idx ON post_history_entries(created_at DESC) WHERE status='ready';
CREATE INDEX search_runs_created_at_idx ON search_runs(created_at DESC);
CREATE INDEX search_runs_post_comment_job_id_idx ON search_runs(post_comment_job_id);
CREATE INDEX search_runs_status_idx ON search_runs(status);
CREATE INDEX shared_spam_reputation_source_idx ON shared_spam_reputation(source_instance_id,telegram_user_id);
CREATE INDEX spam_label_events_label_idx ON spam_label_events(chat_id,label,subtype,created_at DESC);
CREATE INDEX spam_label_events_subject_idx ON spam_label_events(chat_id,telegram_user_id,created_at DESC,id DESC);
CREATE INDEX spam_review_requests_notification_ready_idx ON spam_review_requests(notification_next_attempt_at,id) WHERE status='pending' AND risk_score>=review_threshold AND notification_status IN ('pending','retry_wait');
CREATE INDEX spam_review_requests_pending_idx ON spam_review_requests(notified_at DESC) WHERE status='pending';
CREATE INDEX spammer_avatar_embeddings_claim_idx ON spammer_avatar_embeddings(next_attempt_at,created_at) WHERE status IN ('pending','retry_wait');
CREATE INDEX sticker_message_embeddings_claim_idx ON sticker_message_embeddings(next_attempt_at,created_at) WHERE status IN ('pending','retry_wait');
CREATE INDEX sticker_message_embeddings_ready_model_created_idx ON sticker_message_embeddings(embedding_model,created_at) WHERE status='ready';
CREATE INDEX telegram_chat_member_events_chat_idx ON telegram_chat_member_events(chat_id,event_at DESC);
CREATE INDEX telegram_chat_member_events_dedup_idx ON telegram_chat_member_events(chat_id,telegram_user_id,event_at);
CREATE INDEX telegram_chat_member_events_user_idx ON telegram_chat_member_events(telegram_user_id,event_at DESC);
CREATE INDEX telegram_chat_notes_active_idx ON telegram_chat_notes(chat_id,created_at DESC) WHERE status='active';
CREATE INDEX telegram_linked_chat_cache_fresh_idx ON telegram_linked_chat_cache(observed_at DESC) WHERE linked_chat_id IS NOT NULL;
CREATE INDEX telegram_message_embeddings_claim_idx ON telegram_message_embeddings(next_attempt_at,created_at) WHERE status IN ('pending','retry_wait');
CREATE INDEX telegram_message_embeddings_gemma2_claim_idx ON telegram_message_embeddings_gemma2(next_attempt_at,created_at) WHERE status IN ('pending','retry_wait');
CREATE INDEX telegram_message_embeddings_gemma_claim_idx ON telegram_message_embeddings_gemma(next_attempt_at,created_at) WHERE status IN ('pending','retry_wait');
CREATE INDEX telegram_message_reactions_message_idx ON telegram_message_reactions(chat_id,message_id,event_at DESC);
CREATE UNIQUE INDEX telegram_message_reactions_unique_event_idx
 ON telegram_message_reactions(chat_id,message_id,coalesce(user_id,0),coalesce(actor_chat_id,0),event_at,new_reactions)
 WHERE reaction_bot_id IS NULL;
CREATE UNIQUE INDEX telegram_message_reactions_update_idx
 ON telegram_message_reactions(reaction_bot_id,reaction_update_id,event_at) WHERE reaction_bot_id IS NOT NULL;
CREATE INDEX telegram_message_reactions_user_idx ON telegram_message_reactions(user_id,event_at DESC);
CREATE INDEX telegram_message_url_evidence_chat_created_idx ON telegram_message_url_evidence(chat_id,created_at DESC);
CREATE INDEX telegram_message_url_evidence_external_qr_idx ON telegram_message_url_evidence(chat_id,message_id) WHERE source='qr' AND kind='url' AND qr_relation='external';
CREATE INDEX telegram_message_url_evidence_runs_pending_idx ON telegram_message_url_evidence_runs(chat_id,message_id);
CREATE INDEX telegram_message_url_evidence_target_sha256_idx ON telegram_message_url_evidence(target_sha256);
CREATE INDEX telegram_new_user_profile_audits_analyzed_idx ON telegram_new_user_profile_audits(chat_id,analyzed_at DESC);
CREATE INDEX telegram_new_user_profile_audits_channel_idx ON telegram_new_user_profile_audits(personal_channel_chat_id) WHERE personal_channel_chat_id IS NOT NULL;
CREATE INDEX telegram_new_user_profile_audits_class_idx ON telegram_new_user_profile_audits(chat_id,primary_risk_class,risk_score DESC) WHERE primary_risk_class IS NOT NULL;
CREATE INDEX telegram_new_user_profile_audits_recent_id_idx ON telegram_new_user_profile_audits(chat_id,telegram_user_id_is_recent,risk_score DESC) WHERE telegram_user_id_is_recent=1;
CREATE INDEX telegram_new_user_profile_audits_risk_idx ON telegram_new_user_profile_audits(chat_id,risk_score DESC,analyzed_at DESC);
CREATE INDEX IF NOT EXISTS telegram_poll_inbox_expiry
                      ON telegram_poll_inbox(expires_at);
CREATE INDEX telegram_profile_identity_observations_avatar_idx ON telegram_profile_identity_observations(profile_photo_file_unique_id) WHERE profile_photo_file_unique_id IS NOT NULL;
CREATE INDEX telegram_profile_identity_observations_display_name_idx ON telegram_profile_identity_observations(display_name_normalized) WHERE display_name_normalized IS NOT NULL;
CREATE UNIQUE INDEX telegram_profile_identity_observations_public_id_idx ON telegram_profile_identity_observations(observation_id);
CREATE INDEX telegram_profile_identity_observations_username_idx ON telegram_profile_identity_observations(username_normalized) WHERE username_normalized IS NOT NULL;
CREATE INDEX telegram_qr_scan_jobs_ready_idx ON telegram_qr_scan_jobs(retry_at,id) WHERE status IN ('pending','leased');
CREATE INDEX telegram_report_deliveries_claim_idx ON telegram_report_deliveries(status,next_attempt_at,report_id);
CREATE INDEX telegram_reports_reporter_created_idx ON telegram_reports(reporter_user_id,created_at DESC);
CREATE INDEX telegram_reports_status_idx ON telegram_reports(status,created_at DESC);
CREATE INDEX telegram_risk_captcha_active_idx ON telegram_risk_captcha_challenges(chat_id,status,created_at DESC) WHERE status IN ('preparing','setting_up','pending','solving');
CREATE INDEX telegram_risk_captcha_expiry_lease_idx ON telegram_risk_captcha_challenges(setup_lease_expires_at,created_at) WHERE status='expiring';
CREATE INDEX telegram_risk_captcha_expiry_ready_idx ON telegram_risk_captcha_challenges(expires_at,created_at) WHERE status IN ('pending','failed');
CREATE INDEX telegram_risk_captcha_setup_lease_idx ON telegram_risk_captcha_challenges(setup_lease_expires_at,created_at) WHERE status='setting_up';
CREATE INDEX telegram_risk_captcha_setup_ready_idx ON telegram_risk_captcha_challenges(setup_next_attempt_at,created_at) WHERE status='preparing';
CREATE INDEX IF NOT EXISTS telegram_update_inbox_pending_idx ON telegram_update_inbox(bot_id,update_id) WHERE status = 'pending';
CREATE INDEX telegram_url_shadow_observations_recent_idx ON telegram_url_shadow_observations(chat_id,observed_at DESC);
CREATE INDEX telegram_url_shadow_refresh_jobs_ready_idx ON telegram_url_shadow_refresh_jobs(instance_id,retry_at,id) WHERE status IN ('pending','leased');
CREATE INDEX telegram_user_notes_active_idx ON telegram_user_notes(chat_id,telegram_user_id,created_at DESC) WHERE status='active';
CREATE INDEX voice_transcription_jobs_claim_idx ON voice_transcription_jobs(status,next_attempt_at,lease_expires_at,id);
CREATE INDEX voice_transcription_jobs_created_at_idx ON voice_transcription_jobs(created_at DESC);
CREATE INDEX voice_transcription_jobs_delivery_lease_idx ON voice_transcription_jobs(lease_expires_at,id) WHERE status IN ('delivering','preview_sending');
CREATE INDEX voice_transcription_jobs_status_idx ON voice_transcription_jobs(status);
CREATE TABLE telegram_gemma2_claim_clock (
 singleton INTEGER PRIMARY KEY CHECK(singleton=1),
 generation INTEGER NOT NULL CHECK(generation>=0)
);
CREATE TABLE ask_gateway_delivery (
    instance_id TEXT NOT NULL,
    chat_id INTEGER NOT NULL,
    message_id INTEGER NOT NULL CHECK (message_id BETWEEN -2147483648 AND 2147483647),
    claim_token TEXT NOT NULL CHECK (length(claim_token)=36),
    requester_user_id INTEGER NOT NULL CHECK (requester_user_id > 0),
    preview_mode TEXT NOT NULL CHECK (preview_mode IN ('public_edit', 'private_draft')),
    preview_state TEXT NOT NULL CHECK (preview_state IN ('sending','private_acknowledged','public_addressable','accepted_without_id','unknown','rejected','not_attempted')),
    preview_message_id INTEGER CHECK (preview_message_id BETWEEN 1 AND 2147483647),
    preview_started_at TEXT NOT NULL,
    preview_finished_at TEXT,
    ask_run_id INTEGER,
    answer_status TEXT CHECK (answer_status IN ('completed','failed')),
    rich_state TEXT CHECK (rich_state IN ('sending','confirmed','accepted_without_id','unknown','rejected','not_attempted')),
    rich_message_id INTEGER CHECK (rich_message_id BETWEEN 1 AND 2147483647),
    rich_started_at TEXT,
    rich_finished_at TEXT,
    fallback_state TEXT CHECK (fallback_state IN ('sending','confirmed','accepted_without_id','unknown','rejected','not_attempted')),
    fallback_message_id INTEGER CHECK (fallback_message_id BETWEEN 1 AND 2147483647),
    fallback_started_at TEXT,
    fallback_finished_at TEXT,
    PRIMARY KEY (instance_id, chat_id, message_id),
    FOREIGN KEY (instance_id, chat_id, message_id) REFERENCES ask_gateway_invocations ON DELETE RESTRICT,
    CHECK ((preview_state = 'public_addressable') = (preview_message_id IS NOT NULL)),
    CHECK (preview_state <> 'public_addressable' OR preview_mode = 'public_edit'),
    CHECK (preview_state <> 'private_acknowledged' OR preview_mode = 'private_draft'),
    CHECK ((preview_state = 'sending') = (preview_finished_at IS NULL)),
    CHECK ((rich_state IS NULL) = (rich_started_at IS NULL)),
    CHECK ((rich_state IS NULL) = (answer_status IS NULL)),
    CHECK (answer_status IS NULL OR answer_status = 'failed' OR ask_run_id IS NOT NULL),
    CHECK ((rich_state IS NULL OR rich_state = 'sending') = (rich_finished_at IS NULL)),
    CHECK (COALESCE(rich_state = 'confirmed', 0) = (rich_message_id IS NOT NULL)),
    CHECK ((fallback_state IS NULL) = (fallback_started_at IS NULL)),
    CHECK (fallback_state IS NULL OR COALESCE(rich_state IN ('rejected','not_attempted'), 0)),
    CHECK ((fallback_state IS NULL OR fallback_state = 'sending') = (fallback_finished_at IS NULL)),
    CHECK (COALESCE(fallback_state = 'confirmed', 0) = (fallback_message_id IS NOT NULL))
);

-- Ordered reactions v1: canonical current state, no test epoch marker or derived views.
CREATE TABLE telegram_message_reaction_state(
 chat_id INTEGER NOT NULL,message_id INTEGER NOT NULL,
 actor_kind INTEGER NOT NULL,actor_id INTEGER NOT NULL,
 event_at TEXT NOT NULL,origin INTEGER NOT NULL,bot_id INTEGER NOT NULL,source_id INTEGER NOT NULL,
 reactions TEXT NOT NULL CHECK(json_valid(reactions) AND json_type(reactions)='array'),
 total_count INTEGER NOT NULL CHECK(typeof(total_count)='integer' AND total_count>=0),
 PRIMARY KEY(chat_id,message_id,actor_kind,actor_id),
 CHECK((actor_kind=0 AND actor_id=0) OR (actor_kind IN (1,2) AND actor_id<>0 AND total_count=json_array_length(reactions))),
 CHECK((origin=0 AND bot_id=0 AND source_id>=0) OR (origin=1 AND bot_id>0 AND source_id>=0)));

create table rule_revisions (
                bot_id integer not null, chat_id integer not null, revision_id integer not null,
                content_hash text not null, snapshot_json text not null check(json_valid(snapshot_json)),
                accepted_at text not null default (strftime('%Y-%m-%d %H:%M:%f+00:00','now')),
                is_pinned integer not null default 0, is_active integer not null default 0,
                primary key (bot_id, chat_id, revision_id));
create unique index rule_active on rule_revisions(bot_id,chat_id) where is_active=1;
create table rule_scope_state (
                bot_id integer not null, chat_id integer not null, rule_id text not null,
                state_key text not null, value_json text check(value_json is null or json_valid(value_json)), version integer not null default 1,
                updated_at text not null default (strftime('%Y-%m-%d %H:%M:%f+00:00','now')),
                primary key (bot_id, chat_id, rule_id, state_key));
create table rule_event_progress (
                bot_id integer not null, chat_id integer not null, event_id text not null,
                revision_id integer not null, stopped_by_rule_id text,
                status text not null check (status in ('running','completed','halted')),
                updated_at text not null default (strftime('%Y-%m-%d %H:%M:%f+00:00','now')),
                primary key (bot_id, chat_id, event_id));
create table rule_event_dedup (
                bot_id integer not null, chat_id integer not null, event_id text not null,
                rule_id text not null, revision_id integer not null, outcome text not null,
                committed_at text not null default (strftime('%Y-%m-%d %H:%M:%f+00:00','now')),
                primary key (bot_id, chat_id, event_id, rule_id));
create table rule_rewards (
                id integer primary key autoincrement, bot_id integer not null, chat_id integer not null,
                rule_id text not null, user_id text not null, delta integer not null,
                business_key text not null, reason text not null, compensates_id integer references rule_rewards(id),
                created_at text not null default (strftime('%Y-%m-%d %H:%M:%f+00:00','now')),
                unique (bot_id, chat_id, business_key));
create table rule_timers (
                bot_id integer not null, chat_id integer not null, rule_id text not null,
                job_key text not null, generation integer not null default 1,
                rule_revision integer not null, due_at integer not null, payload_json text not null check(json_valid(payload_json)),
                status text not null check (status in ('pending','fired','cancelled')),
                updated_at text not null default (strftime('%Y-%m-%d %H:%M:%f+00:00','now')),
                primary key (bot_id, chat_id, rule_id, job_key));
create table rule_outbox (
                id integer primary key autoincrement, bot_id integer not null, chat_id integer not null,
                rule_id text not null, revision_id integer not null, event_id text not null,
                action_index integer not null, idempotency_key text not null,
                effect_kind text not null, payload_json text not null check(json_valid(payload_json)),
                timer_job_key text, timer_generation integer,
                status text not null default 'pending'
                    check (status in ('pending','sent','rejected','unknown','cancelled','retry_wait')),
                attempts integer not null default 0, next_attempt_at integer not null default 0,
                last_error_kind text,
                created_at text not null default (strftime('%Y-%m-%d %H:%M:%f+00:00','now')), updated_at text not null default (strftime('%Y-%m-%d %H:%M:%f+00:00','now')),
                unique (bot_id, chat_id, idempotency_key));
create table rule_reaction_events(bot_id integer not null,chat_id integer not null,event_id text not null,primary key(bot_id,chat_id,event_id));
create table rule_message_likes (
                bot_id integer not null, chat_id integer not null, message_id integer not null,
                user_id text not null, created_at text not null default (strftime('%Y-%m-%d %H:%M:%f+00:00','now')), primary key (bot_id, chat_id, message_id, user_id));
create table rule_flood_events (
                bot_id integer not null, chat_id integer not null, user_id text not null,
                message_id integer not null, occurred_at integer not null,
                primary key (bot_id, chat_id, message_id));
create index rule_window on rule_flood_events(bot_id,chat_id,user_id,occurred_at);
create table rule_first_text_claims (
                bot_id integer not null, chat_id integer not null, user_id text not null,
                message_id integer not null, claimed_at integer not null,
                primary key (bot_id, chat_id, user_id));
create table rule_audit_log (
                id integer primary key autoincrement, bot_id integer not null, chat_id integer not null,
                event_id text not null, rule_id text not null, revision_id integer not null,
                outcome text not null, reason text, trace_json text not null check(json_valid(trace_json)),
                fuel_used integer, duration_us integer, created_at text not null default (strftime('%Y-%m-%d %H:%M:%f+00:00','now')));
create index rule_outbox_event on rule_outbox(bot_id,chat_id,event_id,id);
create index rule_audit_event on rule_audit_log(bot_id,chat_id,event_id,id);
create index rule_due on rule_timers(bot_id,chat_id,status,due_at);
create index rule_outbox_due on rule_outbox(status,next_attempt_at,id);
