-- Authored storage-only direct-final reference, exact source b1327e8b.
-- NOT a first-comment worker or native vector search implementation.
CREATE TABLE post_comment_jobs (
 id INTEGER PRIMARY KEY AUTOINCREMENT, discussion_chat_id INTEGER NOT NULL,
 discussion_message_id INTEGER NOT NULL CHECK(discussion_message_id BETWEEN -2147483648 AND 2147483647),
 source_channel_id INTEGER NOT NULL,
 source_message_id INTEGER NOT NULL CHECK(source_message_id BETWEEN -2147483648 AND 2147483647),
 cleaned_post_text TEXT NOT NULL,
 status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','retry_wait','processing','sending','sent','failed','delivery_unknown')),
 error TEXT, bot_comment_message_id INTEGER CHECK(bot_comment_message_id BETWEEN -2147483648 AND 2147483647),
 created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
 attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts >= 0) CHECK(attempts <= 2147483647),
 next_attempt_at TEXT NOT NULL, processing_started_at TEXT, lease_expires_at TEXT,
 error_kind TEXT, image_file_id TEXT, image_file_unique_id TEXT, sent_at TEXT,
 sending_started_at TEXT, operator_retry_only INTEGER NOT NULL DEFAULT 0 CHECK(operator_retry_only IN (0,1)),
 lease_reclaim_count INTEGER NOT NULL DEFAULT 0 CHECK(lease_reclaim_count >= 0) CHECK(lease_reclaim_count <= 2147483647),
 CHECK(status <> 'sent' OR sent_at IS NOT NULL),
 UNIQUE(discussion_chat_id,discussion_message_id), UNIQUE(source_channel_id,source_message_id)
);
CREATE INDEX post_comment_jobs_delivery_unknown_idx ON post_comment_jobs(updated_at,id) WHERE status='delivery_unknown';
CREATE INDEX post_comment_jobs_operator_retry_processing_idx ON post_comment_jobs(lease_expires_at) WHERE status='processing' AND operator_retry_only=1;
CREATE INDEX post_comment_jobs_processing_lease_idx ON post_comment_jobs(lease_expires_at) WHERE status='processing';
CREATE INDEX post_comment_jobs_ready_idx ON post_comment_jobs(next_attempt_at,id) WHERE status IN ('pending','retry_wait');
CREATE INDEX post_comment_jobs_sending_lease_idx ON post_comment_jobs(lease_expires_at) WHERE status='sending';
CREATE INDEX post_comment_jobs_sent_at_idx ON post_comment_jobs(discussion_chat_id,sent_at) WHERE status='sent';
CREATE TABLE post_comment_job_operator_audit (
 id INTEGER PRIMARY KEY AUTOINCREMENT,
 post_comment_job_id INTEGER NOT NULL REFERENCES post_comment_jobs(id) ON DELETE RESTRICT,
 "action" TEXT NOT NULL CHECK(action IN ('mark_delivered','mark_failed','retry')),
 actor TEXT NOT NULL CHECK(length(actor) >= 1 AND length(actor) <= 128),
 reason TEXT NOT NULL CHECK(length(reason) >= 1 AND length(reason) <= 1000),
 previous_status TEXT NOT NULL, resulting_status TEXT NOT NULL, created_at TEXT NOT NULL
);
CREATE INDEX post_comment_job_operator_audit_job_created_idx ON post_comment_job_operator_audit(post_comment_job_id,created_at DESC);
CREATE TABLE llm_generations (
 id INTEGER PRIMARY KEY AUTOINCREMENT,
 post_comment_job_id INTEGER REFERENCES post_comment_jobs(id) ON DELETE CASCADE,
 provider TEXT NOT NULL, model TEXT NOT NULL, prompt TEXT NOT NULL,
 image_used INTEGER NOT NULL DEFAULT 0 CHECK(image_used IN (0,1)),
 response TEXT, final_html TEXT, created_at TEXT NOT NULL,
 attempts TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(attempts)),
 used_search_result_id INTEGER CHECK(used_search_result_id BETWEEN -2147483648 AND 2147483647),
 used_chat_message_ids TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(used_chat_message_ids) AND json_type(used_chat_message_ids)='array')
);
CREATE UNIQUE INDEX llm_generations_post_comment_job_id_unique ON llm_generations(post_comment_job_id) WHERE post_comment_job_id IS NOT NULL;
CREATE TABLE post_history_entries (
 id INTEGER PRIMARY KEY AUTOINCREMENT,
 post_comment_job_id INTEGER NOT NULL REFERENCES post_comment_jobs(id) ON DELETE CASCADE,
 source_channel_id INTEGER NOT NULL, source_message_id INTEGER NOT NULL CHECK(source_message_id BETWEEN -2147483648 AND 2147483647),
 post_text TEXT NOT NULL, bot_comment TEXT NOT NULL,
 used_search_result TEXT CHECK(used_search_result IS NULL OR json_valid(used_search_result)),
 summary TEXT, entities TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(entities) AND json_type(entities)='array'),
 used_angle TEXT, external_fact TEXT, external_source_url TEXT, skip_reason TEXT,
 status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','processing','ready','ignored','retry','failed')),
 attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts BETWEEN -2147483648 AND 2147483647),
 next_attempt_at TEXT NOT NULL, processing_started_at TEXT, provider TEXT, model TEXT,
 embedding TEXT, embedding_model TEXT, error_kind TEXT,
 created_at TEXT NOT NULL, updated_at TEXT NOT NULL, lease_expires_at TEXT,
 lease_reclaim_count INTEGER NOT NULL DEFAULT 0 CHECK(lease_reclaim_count >= 0) CHECK(lease_reclaim_count <= 2147483647),
 embedding_gemma2 TEXT, embedding_gemma2_model TEXT,
 CHECK(status <> 'ignored' OR summary IS NULL),
 CHECK((status='ready')=(summary IS NOT NULL AND (embedding IS NOT NULL OR embedding_gemma2 IS NOT NULL))),
 UNIQUE(post_comment_job_id), UNIQUE(source_channel_id,source_message_id)
);
CREATE INDEX post_history_entries_claim_idx ON post_history_entries(next_attempt_at,created_at) WHERE status IN ('pending','retry');
CREATE INDEX post_history_entries_processing_lease_idx ON post_history_entries(lease_expires_at,id) WHERE status='processing';
CREATE INDEX post_history_entries_ready_idx ON post_history_entries(created_at DESC) WHERE status='ready';
-- PG partial HNSW on vector(512) deliberately unported: vectors are TEXT
-- literals here, source dimensions/finiteness verified by the fixture only.

-- Source research/search history storage only, no retrieval or providers.
CREATE TABLE search_runs (
 id INTEGER PRIMARY KEY AUTOINCREMENT,post_comment_job_id INTEGER NOT NULL REFERENCES post_comment_jobs(id) ON DELETE CASCADE,
 status TEXT NOT NULL,skipped_reason TEXT,latency_ms INTEGER NOT NULL DEFAULT 0,
 queries TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(queries)),results TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(results)),created_at TEXT NOT NULL
);
CREATE TABLE chat_research_runs (
 id INTEGER PRIMARY KEY AUTOINCREMENT,post_comment_job_id INTEGER REFERENCES post_comment_jobs(id) ON DELETE CASCADE,
 "plan" TEXT CHECK(plan IS NULL OR json_valid(plan)),retrieval_candidates TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(retrieval_candidates)),
 expanded_contexts TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(expanded_contexts)),
 used_chat_message_ids TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(used_chat_message_ids) AND json_type(used_chat_message_ids)='array'),
 evidence_rejection_reason TEXT,created_at TEXT NOT NULL,updated_at TEXT NOT NULL,
 UNIQUE(post_comment_job_id)
);
CREATE INDEX search_runs_created_at_idx ON search_runs(created_at DESC);
CREATE INDEX search_runs_post_comment_job_id_idx ON search_runs(post_comment_job_id);
CREATE INDEX search_runs_status_idx ON search_runs(status);
