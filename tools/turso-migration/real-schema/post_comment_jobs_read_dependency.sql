-- Actual b1327e8b PostgreSQL catalog, explicitly authored for the staged
-- activity reader. This preserves all columns, PK, uniqueness and CHECKs.
-- It is NOT a native PostCommentJobs writer; dynamic PG defaults and the
-- remaining scheduling indexes are intentionally not claimed as ported.
CREATE TABLE post_comment_jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    discussion_chat_id INTEGER NOT NULL,
    discussion_message_id INTEGER NOT NULL,
    source_channel_id INTEGER NOT NULL,
    source_message_id INTEGER NOT NULL,
    cleaned_post_text TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('pending','retry_wait','processing','sending','sent','failed','delivery_unknown')),
    error TEXT,
    bot_comment_message_id INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    attempts INTEGER NOT NULL CHECK(attempts >= 0),
    next_attempt_at TEXT NOT NULL,
    processing_started_at TEXT,
    lease_expires_at TEXT,
    error_kind TEXT,
    image_file_id TEXT,
    image_file_unique_id TEXT,
    sent_at TEXT,
    sending_started_at TEXT,
    operator_retry_only INTEGER NOT NULL,
    lease_reclaim_count INTEGER NOT NULL CHECK(lease_reclaim_count >= 0),
    CHECK(status <> 'sent' OR sent_at IS NOT NULL),
    UNIQUE(discussion_chat_id,discussion_message_id),
    UNIQUE(source_channel_id,source_message_id)
);
