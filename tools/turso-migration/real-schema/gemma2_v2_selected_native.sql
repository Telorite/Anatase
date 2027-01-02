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
CREATE INDEX post_comment_jobs_delivery_unknown_idx ON post_comment_jobs(updated_at,id) WHERE status='delivery_unknown';
CREATE INDEX post_comment_jobs_operator_retry_processing_idx ON post_comment_jobs(lease_expires_at) WHERE status='processing' AND operator_retry_only=1;
CREATE INDEX post_comment_jobs_processing_lease_idx ON post_comment_jobs(lease_expires_at) WHERE status='processing';
CREATE INDEX post_comment_jobs_ready_idx ON post_comment_jobs(next_attempt_at,id) WHERE status IN ('pending','retry_wait');
CREATE INDEX post_comment_jobs_sending_lease_idx ON post_comment_jobs(lease_expires_at) WHERE status='sending';
CREATE INDEX post_comment_jobs_sent_at_idx ON post_comment_jobs(discussion_chat_id,sent_at) WHERE status='sent';
CREATE INDEX telegram_chat_member_events_chat_idx ON telegram_chat_member_events(chat_id,event_at DESC);
CREATE INDEX telegram_chat_member_events_dedup_idx ON telegram_chat_member_events(chat_id,telegram_user_id,event_at);
CREATE INDEX telegram_chat_member_events_user_idx ON telegram_chat_member_events(telegram_user_id,event_at DESC);
CREATE INDEX telegram_message_embeddings_gemma2_claim_idx ON telegram_message_embeddings_gemma2(next_attempt_at,created_at) WHERE status IN ('pending','retry_wait');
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
CREATE INDEX telegram_qr_scan_jobs_ready_idx ON telegram_qr_scan_jobs(retry_at,id) WHERE status IN ('pending','leased');
CREATE INDEX IF NOT EXISTS telegram_update_inbox_pending_idx ON telegram_update_inbox(bot_id,update_id) WHERE status = 'pending';
CREATE TABLE telegram_gemma2_claim_clock (
 singleton INTEGER PRIMARY KEY CHECK(singleton=1),
 generation INTEGER NOT NULL CHECK(generation>=0)
);
