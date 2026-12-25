-- Exact staged URL pair plus source lookup indexes only.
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
CREATE INDEX telegram_message_url_evidence_chat_created_idx ON telegram_message_url_evidence(chat_id,created_at DESC);
CREATE INDEX telegram_message_url_evidence_external_qr_idx ON telegram_message_url_evidence(chat_id,message_id) WHERE source='qr' AND kind='url' AND qr_relation='external';
CREATE INDEX telegram_message_url_evidence_target_sha256_idx ON telegram_message_url_evidence(target_sha256);
CREATE INDEX telegram_message_url_evidence_runs_pending_idx ON telegram_message_url_evidence_runs(chat_id,message_id);
