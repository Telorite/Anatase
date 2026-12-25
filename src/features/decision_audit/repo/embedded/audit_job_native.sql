CREATE TABLE new_user_audit_jobs (
 id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL, telegram_user_id INTEGER NOT NULL,
 snapshot_hash TEXT NOT NULL, prompt_version TEXT NOT NULL, input_json TEXT NOT NULL CHECK(json_valid(input_json)),
 status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','processing','retry_wait','succeeded','failed')),
 attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts >= 0) CHECK(attempts <= 2147483647),
 next_attempt_at TEXT NOT NULL, processing_started_at TEXT, lease_expires_at TEXT, error_kind TEXT,
 created_at TEXT NOT NULL, updated_at TEXT NOT NULL, avatar_file_id TEXT, avatar_file_unique_id TEXT,
 assessment_json TEXT CHECK(assessment_json IS NULL OR json_valid(assessment_json)), provider TEXT, model TEXT, completed_at TEXT,
 materialization_version TEXT NOT NULL DEFAULT 'unified-audit-materialization-v1',
 materialization_status TEXT NOT NULL DEFAULT 'pending' CHECK(materialization_status IN ('pending','processing','retry_wait','succeeded','stale')),
 materialized_at TEXT, materialization_error_kind TEXT,
 materialization_attempts INTEGER NOT NULL DEFAULT 0 CHECK(materialization_attempts >= 0) CHECK(materialization_attempts <= 2147483647),
 materialization_next_attempt_at TEXT NOT NULL, materialization_processing_started_at TEXT, materialization_lease_expires_at TEXT,
 review_threshold INTEGER NOT NULL DEFAULT 70 CHECK(review_threshold BETWEEN -2147483648 AND 2147483647),
 generation_fence INTEGER NOT NULL DEFAULT 0 CHECK(generation_fence >= 0),
 materialization_fence INTEGER NOT NULL DEFAULT 0 CHECK(materialization_fence >= 0),
 audit_generation INTEGER NOT NULL DEFAULT 0 CHECK(audit_generation >= 0),
 UNIQUE(chat_id,telegram_user_id,snapshot_hash,prompt_version)
);
