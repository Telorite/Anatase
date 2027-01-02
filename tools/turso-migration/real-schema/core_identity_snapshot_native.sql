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
-- Authored storage-only identity/configuration. Public non-PK observation
-- identity must be explicitly supplied; no allocator implied.
CREATE TABLE bot_settings (
 "key" TEXT NOT NULL PRIMARY KEY, value TEXT NOT NULL, updated_at TEXT NOT NULL
);
CREATE TABLE telegram_chats (
 id INTEGER PRIMARY KEY AUTOINCREMENT, telegram_chat_id INTEGER NOT NULL UNIQUE,
 title TEXT, kind TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL
);
CREATE TABLE telegram_users (
 id INTEGER PRIMARY KEY AUTOINCREMENT, telegram_user_id INTEGER NOT NULL UNIQUE,
 username TEXT, first_name TEXT, last_name TEXT,
 is_admin INTEGER NOT NULL DEFAULT 0 CHECK(is_admin IN (0,1)),
 created_at TEXT NOT NULL, updated_at TEXT NOT NULL
);
CREATE TABLE telegram_profile_identity_observations (
 telegram_user_id INTEGER NOT NULL REFERENCES telegram_user_profiles(telegram_user_id) ON DELETE CASCADE,
 snapshot_key TEXT NOT NULL, username_normalized TEXT, display_name_normalized TEXT,
 profile_photo_file_unique_id TEXT, first_seen_at TEXT NOT NULL,last_seen_at TEXT NOT NULL,
 observation_id INTEGER NOT NULL, PRIMARY KEY(telegram_user_id,snapshot_key)
);
CREATE INDEX telegram_profile_identity_observations_avatar_idx ON telegram_profile_identity_observations(profile_photo_file_unique_id) WHERE profile_photo_file_unique_id IS NOT NULL;
CREATE INDEX telegram_profile_identity_observations_display_name_idx ON telegram_profile_identity_observations(display_name_normalized) WHERE display_name_normalized IS NOT NULL;
CREATE UNIQUE INDEX telegram_profile_identity_observations_public_id_idx ON telegram_profile_identity_observations(observation_id);
CREATE INDEX telegram_profile_identity_observations_username_idx ON telegram_profile_identity_observations(username_normalized) WHERE username_normalized IS NOT NULL;
