CREATE TABLE native_stats_reply_batches (
    bot_id INTEGER NOT NULL, update_id INTEGER NOT NULL,
    page_count INTEGER NOT NULL CHECK(page_count BETWEEN 1 AND 20),
    vector_sha256 TEXT NOT NULL CHECK(length(vector_sha256)=64),
    PRIMARY KEY(bot_id,update_id),
    FOREIGN KEY(bot_id,update_id) REFERENCES native_topword_reply_intents(bot_id,update_id) ON DELETE CASCADE
);
