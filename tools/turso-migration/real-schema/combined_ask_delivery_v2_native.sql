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
CREATE TABLE telegram_message_edits (
    id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL, message_id INTEGER NOT NULL,
    user_id INTEGER, old_text TEXT, new_text TEXT, old_raw_json TEXT,
    new_raw_json TEXT NOT NULL, edited_at TEXT NOT NULL, observed_at TEXT NOT NULL
);
CREATE TABLE telegram_message_reaction_counts (
    chat_id INTEGER NOT NULL, message_id INTEGER NOT NULL, reactions TEXT NOT NULL,
    total_count INTEGER NOT NULL, raw_json TEXT NOT NULL, event_at TEXT NOT NULL,
    updated_at TEXT NOT NULL, PRIMARY KEY(chat_id,message_id)
);
CREATE TABLE telegram_message_reactions (
    id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL,
    message_id INTEGER NOT NULL, user_id INTEGER, actor_chat_id INTEGER,
    old_reactions TEXT NOT NULL, new_reactions TEXT NOT NULL, raw_json TEXT NOT NULL,
    event_at TEXT NOT NULL, created_at TEXT NOT NULL
);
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
CREATE TABLE telegram_update_inbox (
            bot_id INTEGER NOT NULL, update_id INTEGER NOT NULL,
            kind TEXT NOT NULL CHECK (kind IN ('message','edited_message','message_reaction','message_reaction_count','chat_member')),
            payload TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','done','dead')),
            attempts INTEGER NOT NULL DEFAULT 0, last_error TEXT,
            received_at TEXT NOT NULL, processed_at TEXT,
            PRIMARY KEY (bot_id,update_id)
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
 UNIQUE(chat_id,message_id)
);
CREATE TABLE ask_tool_calls (
 id INTEGER PRIMARY KEY AUTOINCREMENT, ask_run_id INTEGER NOT NULL REFERENCES ask_runs(id) ON DELETE CASCADE,
 step_number INTEGER NOT NULL CHECK(step_number BETWEEN -2147483648 AND 2147483647),
 tool_name TEXT NOT NULL, arguments TEXT NOT NULL DEFAULT '{}' CHECK(json_valid(arguments)),
 status TEXT NOT NULL, result_count INTEGER CHECK(result_count BETWEEN -2147483648 AND 2147483647),
 latency_ms INTEGER,error_kind TEXT,created_at TEXT NOT NULL
);
CREATE TABLE telegram_chat_notes (
 id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL, note TEXT NOT NULL,
 created_by_user_id INTEGER NOT NULL, source_ask_run_id INTEGER REFERENCES ask_runs(id) ON DELETE SET NULL,
 status TEXT NOT NULL DEFAULT 'active' CHECK(status IN ('active','retracted')),
 created_at TEXT NOT NULL, retracted_at TEXT, retracted_by_user_id INTEGER);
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
CREATE TABLE telegram_user_notes (
 id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL,
 telegram_user_id INTEGER NOT NULL REFERENCES telegram_user_profiles(telegram_user_id) ON DELETE CASCADE,
 note TEXT NOT NULL, created_by_user_id INTEGER NOT NULL,
 source_ask_run_id INTEGER REFERENCES ask_runs(id) ON DELETE SET NULL,
 status TEXT NOT NULL DEFAULT 'active' CHECK(status IN ('active','retracted')),
 created_at TEXT NOT NULL, retracted_at TEXT, retracted_by_user_id INTEGER,
 source_message_ids TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(source_message_ids)));
CREATE INDEX ask_conversation_memory_epochs_updated_idx ON ask_conversation_memory_epochs(updated_at);
CREATE INDEX ask_conversation_memory_expiry_idx ON ask_conversation_memory(expires_at);
CREATE INDEX ask_conversation_memory_recent_idx ON ask_conversation_memory(instance_id,profile_key,chat_id,thread_root_message_id,participant_user_id,created_at DESC,command_message_id DESC);
CREATE INDEX ask_gateway_invocations_expired_lease_idx ON ask_gateway_invocations(lease_until) WHERE completed_at IS NULL;
CREATE INDEX ask_runs_chat_created_idx ON ask_runs(chat_id,created_at DESC);
CREATE INDEX ask_tool_calls_run_idx ON ask_tool_calls(ask_run_id,step_number);
CREATE INDEX post_comment_jobs_delivery_unknown_idx ON post_comment_jobs(updated_at,id) WHERE status='delivery_unknown';
CREATE INDEX post_comment_jobs_operator_retry_processing_idx ON post_comment_jobs(lease_expires_at) WHERE status='processing' AND operator_retry_only=1;
CREATE INDEX post_comment_jobs_processing_lease_idx ON post_comment_jobs(lease_expires_at) WHERE status='processing';
CREATE INDEX post_comment_jobs_ready_idx ON post_comment_jobs(next_attempt_at,id) WHERE status IN ('pending','retry_wait');
CREATE INDEX post_comment_jobs_sending_lease_idx ON post_comment_jobs(lease_expires_at) WHERE status='sending';
CREATE INDEX post_comment_jobs_sent_at_idx ON post_comment_jobs(discussion_chat_id,sent_at) WHERE status='sent';
CREATE INDEX telegram_chat_member_events_chat_idx ON telegram_chat_member_events(chat_id,event_at DESC);
CREATE INDEX telegram_chat_member_events_dedup_idx ON telegram_chat_member_events(chat_id,telegram_user_id,event_at);
CREATE INDEX telegram_chat_member_events_user_idx ON telegram_chat_member_events(telegram_user_id,event_at DESC);
CREATE INDEX telegram_chat_notes_active_idx ON telegram_chat_notes(chat_id,created_at DESC) WHERE status='active';
CREATE INDEX telegram_message_reactions_message_idx ON telegram_message_reactions(chat_id,message_id,event_at DESC);
CREATE UNIQUE INDEX telegram_message_reactions_unique_event_idx
    ON telegram_message_reactions(chat_id,message_id,coalesce(user_id,0),coalesce(actor_chat_id,0),event_at,new_reactions);
CREATE INDEX telegram_message_reactions_user_idx ON telegram_message_reactions(user_id,event_at DESC);
CREATE INDEX telegram_message_url_evidence_chat_created_idx ON telegram_message_url_evidence(chat_id,created_at DESC);
CREATE INDEX telegram_message_url_evidence_external_qr_idx ON telegram_message_url_evidence(chat_id,message_id) WHERE source='qr' AND kind='url' AND qr_relation='external';
CREATE INDEX telegram_message_url_evidence_runs_pending_idx ON telegram_message_url_evidence_runs(chat_id,message_id);
CREATE INDEX telegram_message_url_evidence_target_sha256_idx ON telegram_message_url_evidence(target_sha256);
CREATE INDEX IF NOT EXISTS telegram_poll_inbox_expiry
                      ON telegram_poll_inbox(expires_at);
CREATE INDEX IF NOT EXISTS telegram_update_inbox_pending_idx ON telegram_update_inbox(bot_id,update_id) WHERE status = 'pending';
CREATE INDEX telegram_user_notes_active_idx ON telegram_user_notes(chat_id,telegram_user_id,created_at DESC) WHERE status='active';
CREATE INDEX voice_transcription_jobs_claim_idx ON voice_transcription_jobs(status,next_attempt_at,lease_expires_at,id);
CREATE INDEX voice_transcription_jobs_created_at_idx ON voice_transcription_jobs(created_at DESC);
CREATE INDEX voice_transcription_jobs_delivery_lease_idx ON voice_transcription_jobs(lease_expires_at,id) WHERE status IN ('delivering','preview_sending');
CREATE INDEX voice_transcription_jobs_status_idx ON voice_transcription_jobs(status);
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
