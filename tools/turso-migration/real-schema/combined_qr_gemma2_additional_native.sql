-- Staged exact QR jobs + Gemma2; source lookup indexes only.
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
CREATE INDEX telegram_qr_scan_jobs_ready_idx ON telegram_qr_scan_jobs(retry_at,id) WHERE status IN ('pending','leased');
CREATE INDEX telegram_message_embeddings_gemma2_claim_idx ON telegram_message_embeddings_gemma2(next_attempt_at,created_at) WHERE status IN ('pending','retry_wait');
