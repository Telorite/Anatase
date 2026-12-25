CREATE TABLE native_topword_reply_intents (
    bot_id INTEGER NOT NULL, update_id INTEGER NOT NULL,
    chat_id INTEGER NOT NULL CHECK(chat_id<0), message_id INTEGER NOT NULL CHECK(message_id>0),
    requester_user_id INTEGER NOT NULL CHECK(requester_user_id>0),
    request_sha256 TEXT NOT NULL CHECK(length(request_sha256)=64),
    state TEXT NOT NULL CHECK(state IN ('prepared','sending','confirmed','unknown','rejected','accepted_unaddressable')),
    attempts INTEGER NOT NULL CHECK(attempts>=0), next_attempt_at TEXT NOT NULL,
    started_at TEXT, completed_at TEXT,
    telegram_message_id INTEGER CHECK(telegram_message_id>0), error_kind TEXT,
    PRIMARY KEY(bot_id,update_id),
    FOREIGN KEY(bot_id,update_id) REFERENCES telegram_update_inbox(bot_id,update_id) ON DELETE CASCADE,
    CHECK((state='confirmed')=(telegram_message_id IS NOT NULL)),
    CHECK((state IN ('confirmed','unknown','rejected','accepted_unaddressable'))=(completed_at IS NOT NULL)),
    CHECK(state<>'sending' OR started_at IS NOT NULL)
);
