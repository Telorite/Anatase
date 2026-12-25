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
-- Storage-only avatar queues and recorded assessments. Never call providers.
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
CREATE TABLE avatar_image_analyses (
 profile_photo_file_unique_id TEXT NOT NULL,prompt_version TEXT NOT NULL,provider TEXT NOT NULL,model TEXT NOT NULL,input_hash TEXT NOT NULL,
 observation_json TEXT NOT NULL CHECK(json_valid(observation_json)),response_json TEXT NOT NULL CHECK(json_valid(response_json)),analyzed_at TEXT NOT NULL,
 PRIMARY KEY(profile_photo_file_unique_id,prompt_version)
);
CREATE TABLE avatar_profile_assessments (
 telegram_user_id INTEGER NOT NULL REFERENCES telegram_user_profiles(telegram_user_id) ON DELETE CASCADE,
 profile_photo_file_unique_id TEXT NOT NULL,features_snapshot_hash TEXT NOT NULL,prompt_version TEXT NOT NULL,
 provider TEXT NOT NULL,model TEXT NOT NULL,input_hash TEXT NOT NULL,assessment_json TEXT NOT NULL CHECK(json_valid(assessment_json)),
 response_json TEXT NOT NULL CHECK(json_valid(response_json)),analyzed_at TEXT NOT NULL,
 PRIMARY KEY(telegram_user_id,profile_photo_file_unique_id,features_snapshot_hash,prompt_version)
);
CREATE TABLE spammer_avatar_embeddings (
 chat_id INTEGER NOT NULL,telegram_user_id INTEGER NOT NULL,avatar_file_unique_id TEXT NOT NULL,
 avatar_file_id TEXT,embedding TEXT,embedding_model TEXT,
 status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','processing','retry_wait','ready','failed','ignored')),
 attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts BETWEEN -2147483648 AND 2147483647),
 next_attempt_at TEXT NOT NULL,processing_started_at TEXT,lease_expires_at TEXT,error_kind TEXT,
 lease_reclaim_count INTEGER NOT NULL DEFAULT 0 CHECK(lease_reclaim_count >= 0) CHECK(lease_reclaim_count <= 2147483647),
 confirmed_at TEXT NOT NULL,created_at TEXT NOT NULL,updated_at TEXT NOT NULL,dataset_avatar_file_id TEXT,
 CHECK((status='ready')=(embedding IS NOT NULL AND embedding_model IS NOT NULL)),
 CHECK(status='ready' OR avatar_file_id IS NOT NULL),
 CHECK(status<>'ready' OR avatar_file_id IS NULL),
 PRIMARY KEY(chat_id,telegram_user_id,avatar_file_unique_id),
 FOREIGN KEY(chat_id,telegram_user_id) REFERENCES telegram_chat_users(chat_id,telegram_user_id) ON DELETE CASCADE
);
CREATE INDEX avatar_analysis_jobs_lease_idx ON avatar_analysis_jobs(lease_expires_at) WHERE status='processing';
CREATE INDEX avatar_analysis_jobs_ready_idx ON avatar_analysis_jobs(next_attempt_at,id) WHERE status IN ('pending','retry_wait');
CREATE INDEX avatar_profile_assessments_user_idx ON avatar_profile_assessments(telegram_user_id,analyzed_at DESC);
CREATE INDEX spammer_avatar_embeddings_claim_idx ON spammer_avatar_embeddings(next_attempt_at,created_at) WHERE status IN ('pending','retry_wait');
