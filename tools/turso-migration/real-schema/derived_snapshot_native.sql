-- Storage-only authored direct-final draft. No vector or worker activation.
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

CREATE TABLE telegram_url_shadow_refresh_jobs (
 id INTEGER PRIMARY KEY AUTOINCREMENT, instance_id TEXT NOT NULL CHECK(length(instance_id) BETWEEN 1 AND 96),
 chat_id INTEGER NOT NULL, telegram_user_id INTEGER NOT NULL, evidence_revision TEXT NOT NULL,
 status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','leased','completed','failed')),
 attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts >= 0) CHECK(attempts <= 2147483647),
 lease_generation INTEGER NOT NULL DEFAULT 0 CHECK(lease_generation >= 0) CHECK(lease_generation <= 2147483647),
 lease_expires_at TEXT, retry_at TEXT NOT NULL, error_kind TEXT,
 created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
 UNIQUE(instance_id,chat_id,telegram_user_id,evidence_revision)
);

CREATE TABLE telegram_url_shadow_observations (
 chat_id INTEGER NOT NULL, telegram_user_id INTEGER NOT NULL, source_fingerprint TEXT NOT NULL,
 observed_at TEXT NOT NULL, shadow_score INTEGER NOT NULL CHECK(shadow_score BETWEEN -32768 AND 32767),
 evidence TEXT NOT NULL CHECK(json_valid(evidence)) CHECK(json_type(evidence)='object'),
 PRIMARY KEY(chat_id,telegram_user_id)
);

CREATE TABLE telegram_linked_chat_cache (
 source_channel_id INTEGER NOT NULL PRIMARY KEY, linked_chat_id INTEGER,
 observed_at TEXT NOT NULL, checked_at TEXT NOT NULL
);

CREATE TABLE telegram_message_embeddings (
 chat_id INTEGER NOT NULL, message_id INTEGER NOT NULL CHECK(message_id BETWEEN -2147483648 AND 2147483647),
 embedding TEXT, embedding_model TEXT,
 status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','processing','retry_wait','ready','failed','ignored')),
 attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts BETWEEN -2147483648 AND 2147483647),
 next_attempt_at TEXT NOT NULL, processing_started_at TEXT, lease_expires_at TEXT, error_kind TEXT,
 created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
 lease_reclaim_count INTEGER NOT NULL DEFAULT 0 CHECK(lease_reclaim_count >= 0) CHECK(lease_reclaim_count <= 2147483647),
 CHECK((status='ready')=(embedding IS NOT NULL AND embedding_model IS NOT NULL)),
 PRIMARY KEY(chat_id,message_id),
 FOREIGN KEY(chat_id,message_id) REFERENCES telegram_messages(chat_id,message_id) ON DELETE CASCADE
);

CREATE TABLE telegram_message_embeddings_gemma (
 chat_id INTEGER NOT NULL, message_id INTEGER NOT NULL CHECK(message_id BETWEEN -2147483648 AND 2147483647),
 embedding TEXT, embedding_model TEXT,
 status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','processing','retry_wait','ready','failed','ignored')),
 attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts BETWEEN -2147483648 AND 2147483647),
 next_attempt_at TEXT NOT NULL, processing_started_at TEXT, lease_expires_at TEXT, error_kind TEXT,
 created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
 lease_reclaim_count INTEGER NOT NULL DEFAULT 0 CHECK(lease_reclaim_count >= 0) CHECK(lease_reclaim_count <= 2147483647),
 CHECK((status='ready')=(embedding IS NOT NULL AND embedding_model IS NOT NULL)),
 PRIMARY KEY(chat_id,message_id),
 FOREIGN KEY(chat_id,message_id) REFERENCES telegram_messages(chat_id,message_id) ON DELETE CASCADE
);

CREATE TABLE telegram_message_embeddings_gemma2 (
 chat_id INTEGER NOT NULL, message_id INTEGER NOT NULL CHECK(message_id BETWEEN -2147483648 AND 2147483647),
 embedding TEXT, embedding_model TEXT,
 status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','processing','retry_wait','ready','failed','ignored')),
 attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts BETWEEN -2147483648 AND 2147483647),
 next_attempt_at TEXT NOT NULL, processing_started_at TEXT, lease_expires_at TEXT, error_kind TEXT,
 created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
 lease_reclaim_count INTEGER NOT NULL DEFAULT 0 CHECK(lease_reclaim_count >= 0) CHECK(lease_reclaim_count <= 2147483647),
 CHECK((status='ready')=(embedding IS NOT NULL AND embedding_model IS NOT NULL)),
 PRIMARY KEY(chat_id,message_id),
 FOREIGN KEY(chat_id,message_id) REFERENCES telegram_messages(chat_id,message_id) ON DELETE CASCADE
);

CREATE TABLE sticker_message_embeddings (
 chat_id INTEGER NOT NULL, telegram_user_id INTEGER NOT NULL, message_id INTEGER NOT NULL CHECK(message_id BETWEEN -2147483648 AND 2147483647),
 sticker_file_unique_id TEXT NOT NULL, sticker_file_id TEXT NOT NULL, pack_name TEXT, embedding TEXT, embedding_model TEXT,
 status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','processing','retry_wait','ready','failed')),
 attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts BETWEEN -2147483648 AND 2147483647),
 next_attempt_at TEXT NOT NULL, processing_started_at TEXT, lease_expires_at TEXT, error_kind TEXT,
 created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
 lease_reclaim_count INTEGER NOT NULL DEFAULT 0 CHECK(lease_reclaim_count >= 0) CHECK(lease_reclaim_count <= 2147483647),
 CHECK((status='ready')=(embedding IS NOT NULL AND embedding_model IS NOT NULL)),
 PRIMARY KEY(chat_id,message_id,sticker_file_unique_id),
 FOREIGN KEY(chat_id,message_id) REFERENCES telegram_messages(chat_id,message_id) ON DELETE CASCADE
);

CREATE INDEX telegram_message_url_evidence_chat_created_idx ON telegram_message_url_evidence(chat_id,created_at DESC);

CREATE INDEX telegram_message_url_evidence_external_qr_idx ON telegram_message_url_evidence(chat_id,message_id) WHERE source='qr' AND kind='url' AND qr_relation='external';

CREATE INDEX telegram_message_url_evidence_target_sha256_idx ON telegram_message_url_evidence(target_sha256);

CREATE INDEX telegram_message_url_evidence_runs_pending_idx ON telegram_message_url_evidence_runs(chat_id,message_id);

CREATE INDEX telegram_qr_scan_jobs_ready_idx ON telegram_qr_scan_jobs(retry_at,id) WHERE status IN ('pending','leased');

CREATE INDEX telegram_url_shadow_refresh_jobs_ready_idx ON telegram_url_shadow_refresh_jobs(instance_id,retry_at,id) WHERE status IN ('pending','leased');

CREATE INDEX telegram_url_shadow_observations_recent_idx ON telegram_url_shadow_observations(chat_id,observed_at DESC);

CREATE INDEX telegram_linked_chat_cache_fresh_idx ON telegram_linked_chat_cache(observed_at DESC) WHERE linked_chat_id IS NOT NULL;

CREATE INDEX sticker_message_embeddings_ready_model_created_idx ON sticker_message_embeddings(embedding_model,created_at) WHERE status='ready';

CREATE INDEX telegram_message_embeddings_claim_idx ON telegram_message_embeddings(next_attempt_at,created_at) WHERE status IN ('pending','retry_wait');

CREATE INDEX telegram_message_embeddings_gemma_claim_idx ON telegram_message_embeddings_gemma(next_attempt_at,created_at) WHERE status IN ('pending','retry_wait');

CREATE INDEX telegram_message_embeddings_gemma2_claim_idx ON telegram_message_embeddings_gemma2(next_attempt_at,created_at) WHERE status IN ('pending','retry_wait');

CREATE INDEX sticker_message_embeddings_claim_idx ON sticker_message_embeddings(next_attempt_at,created_at) WHERE status IN ('pending','retry_wait');
