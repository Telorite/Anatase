CREATE TABLE native_stats_reply_pages (
    bot_id INTEGER NOT NULL, update_id INTEGER NOT NULL,
    ordinal INTEGER NOT NULL CHECK(ordinal>=0), html TEXT NOT NULL CHECK(length(html)>0),
    payload_sha256 TEXT NOT NULL CHECK(length(payload_sha256)=64),
    state TEXT NOT NULL CHECK(state IN ('prepared','sending','confirmed','unknown','rejected','accepted_unaddressable')),
    attempts INTEGER NOT NULL CHECK(attempts>=0), next_attempt_at TEXT NOT NULL,
    started_at TEXT, completed_at TEXT, telegram_message_id INTEGER CHECK(telegram_message_id>0), error_kind TEXT,
    PRIMARY KEY(bot_id,update_id,ordinal), UNIQUE(bot_id,update_id,telegram_message_id),
    FOREIGN KEY(bot_id,update_id) REFERENCES native_stats_reply_batches(bot_id,update_id) ON DELETE CASCADE,
    CHECK((state='confirmed')=(telegram_message_id IS NOT NULL)),
    CHECK((state IN ('confirmed','unknown','rejected','accepted_unaddressable'))=(completed_at IS NOT NULL)),
    CHECK(state<>'sending' OR started_at IS NOT NULL)
);
