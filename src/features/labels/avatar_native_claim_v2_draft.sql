CREATE TABLE spammer_avatar_embeddings (
 chat_id INTEGER NOT NULL,telegram_user_id INTEGER NOT NULL,avatar_file_unique_id TEXT NOT NULL,
 avatar_file_id TEXT,embedding TEXT,embedding_model TEXT,
 status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','processing','retry_wait','ready','failed','ignored')),
 attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts BETWEEN -2147483648 AND 2147483647),
 next_attempt_at TEXT NOT NULL,processing_started_at TEXT,lease_expires_at TEXT,error_kind TEXT,
 lease_reclaim_count INTEGER NOT NULL DEFAULT 0 CHECK(lease_reclaim_count >= 0) CHECK(lease_reclaim_count <= 2147483647),
 confirmed_at TEXT NOT NULL,created_at TEXT NOT NULL,updated_at TEXT NOT NULL,dataset_avatar_file_id TEXT,
 claim_token TEXT CHECK(claim_token IS NULL OR (
    status='processing' AND length(claim_token)=36
    AND substr(claim_token,9,1)='-' AND substr(claim_token,14,1)='-'
    AND substr(claim_token,19,1)='-' AND substr(claim_token,24,1)='-'
    AND length(replace(claim_token,'-',''))=32
    AND replace(claim_token,'-','') NOT GLOB '*[^0-9a-f]*'
 )),
 CHECK((status='ready')=(embedding IS NOT NULL AND embedding_model IS NOT NULL)),
 CHECK(status='ready' OR avatar_file_id IS NOT NULL),
 CHECK(status<>'ready' OR avatar_file_id IS NULL),
 PRIMARY KEY(chat_id,telegram_user_id,avatar_file_unique_id),
 FOREIGN KEY(chat_id,telegram_user_id) REFERENCES telegram_chat_users(chat_id,telegram_user_id) ON DELETE CASCADE
);
