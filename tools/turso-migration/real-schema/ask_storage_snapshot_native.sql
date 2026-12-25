-- Staged native memory/gateway/notes DDL; tool calls storage-only.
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
CREATE TABLE telegram_chat_notes (
 id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL, note TEXT NOT NULL,
 created_by_user_id INTEGER NOT NULL, source_ask_run_id INTEGER REFERENCES ask_runs(id) ON DELETE SET NULL,
 status TEXT NOT NULL DEFAULT 'active' CHECK(status IN ('active','retracted')),
 created_at TEXT NOT NULL, retracted_at TEXT, retracted_by_user_id INTEGER);
CREATE TABLE telegram_user_notes (
 id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL,
 telegram_user_id INTEGER NOT NULL REFERENCES telegram_user_profiles(telegram_user_id) ON DELETE CASCADE,
 note TEXT NOT NULL, created_by_user_id INTEGER NOT NULL,
 source_ask_run_id INTEGER REFERENCES ask_runs(id) ON DELETE SET NULL,
 status TEXT NOT NULL DEFAULT 'active' CHECK(status IN ('active','retracted')),
 created_at TEXT NOT NULL, retracted_at TEXT, retracted_by_user_id INTEGER,
 source_message_ids TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(source_message_ids)));
CREATE TABLE ask_tool_calls (
 id INTEGER PRIMARY KEY AUTOINCREMENT, ask_run_id INTEGER NOT NULL REFERENCES ask_runs(id) ON DELETE CASCADE,
 step_number INTEGER NOT NULL CHECK(step_number BETWEEN -2147483648 AND 2147483647),
 tool_name TEXT NOT NULL, arguments TEXT NOT NULL DEFAULT '{}' CHECK(json_valid(arguments)),
 status TEXT NOT NULL, result_count INTEGER CHECK(result_count BETWEEN -2147483648 AND 2147483647),
 latency_ms INTEGER,error_kind TEXT,created_at TEXT NOT NULL
);
CREATE INDEX ask_conversation_memory_recent_idx ON ask_conversation_memory(instance_id,profile_key,chat_id,thread_root_message_id,participant_user_id,created_at DESC,command_message_id DESC);
CREATE INDEX ask_conversation_memory_expiry_idx ON ask_conversation_memory(expires_at);
CREATE INDEX ask_conversation_memory_epochs_updated_idx ON ask_conversation_memory_epochs(updated_at);
CREATE INDEX ask_gateway_invocations_expired_lease_idx ON ask_gateway_invocations(lease_until) WHERE completed_at IS NULL;
CREATE INDEX ask_runs_chat_created_idx ON ask_runs(chat_id,created_at DESC);
CREATE INDEX telegram_chat_notes_active_idx ON telegram_chat_notes(chat_id,created_at DESC) WHERE status='active';
CREATE INDEX telegram_user_notes_active_idx ON telegram_user_notes(chat_id,telegram_user_id,created_at DESC) WHERE status='active';
CREATE INDEX ask_tool_calls_run_idx ON ask_tool_calls(ask_run_id,step_number);
