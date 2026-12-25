-- Authored storage-only direct-final reference for three exact b1327e8b tables.
-- Exact migration contract c4a8748ecb41454361aca993afa0a6795480d7b4.
-- Staging queue only: source/action dependencies are independently gated.
CREATE TABLE moderation_decision_budget (
 instance_id TEXT NOT NULL, window_start TEXT NOT NULL,
 calls INTEGER NOT NULL CHECK(calls >= 0) CHECK(calls <= 2147483647),
 PRIMARY KEY(instance_id,window_start)
);
CREATE TABLE moderation_decision_jobs (
 id INTEGER PRIMARY KEY AUTOINCREMENT, instance_id TEXT NOT NULL,
 chat_id INTEGER NOT NULL, message_id INTEGER NOT NULL CHECK(message_id BETWEEN -2147483648 AND 2147483647),
 user_id INTEGER NOT NULL, snapshot_hash TEXT NOT NULL, source_hash TEXT NOT NULL,
 source_edited_at TEXT, label_event_id INTEGER NOT NULL, question_version TEXT NOT NULL,
 normalization_version TEXT NOT NULL, policy_version TEXT NOT NULL, model TEXT NOT NULL,
 input_json TEXT NOT NULL CHECK(json_valid(input_json)), avatar_file_id TEXT, avatar_unique_id TEXT,
 status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','processing','retry_wait','succeeded','failed','stale')),
 attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts >= 0) CHECK(attempts <= 2147483647),
 fence INTEGER NOT NULL DEFAULT 0, next_attempt_at TEXT NOT NULL, lease_expires_at TEXT,
 error_kind TEXT, assessment_json TEXT CHECK(assessment_json IS NULL OR json_valid(assessment_json)),
 shadow_verdict TEXT CHECK(shadow_verdict IN ('review_candidate','no_signal','abstain')),
 api_latency_ms INTEGER, created_at TEXT NOT NULL, completed_at TEXT,
 action_status TEXT NOT NULL DEFAULT 'not_requested' CHECK(action_status IN ('not_requested','pending','processing','retry_wait','done','skipped','failed')),
 action_attempts INTEGER NOT NULL DEFAULT 0 CHECK(action_attempts >= 0) CHECK(action_attempts <= 2147483647),
 action_fence INTEGER NOT NULL DEFAULT 0, action_next_attempt_at TEXT NOT NULL,
 action_lease_expires_at TEXT, action_error_kind TEXT,
 metrics_json TEXT CHECK(metrics_json IS NULL OR json_valid(metrics_json)),
 UNIQUE(instance_id,chat_id,message_id,snapshot_hash)
);
CREATE INDEX moderation_decision_ready_idx ON moderation_decision_jobs(instance_id,next_attempt_at,id) WHERE status IN ('pending','retry_wait','processing');
CREATE INDEX moderation_decision_action_ready_idx ON moderation_decision_jobs(instance_id,action_next_attempt_at,id) WHERE action_status IN ('pending','retry_wait','processing');
CREATE TABLE moderation_text_observations (
 instance_id TEXT NOT NULL,chat_id INTEGER NOT NULL,
 message_id INTEGER NOT NULL CHECK(message_id BETWEEN -2147483648 AND 2147483647),
 user_id INTEGER NOT NULL, source_hash TEXT NOT NULL,
 eligible INTEGER NOT NULL CHECK(eligible IN (0,1)), reason TEXT NOT NULL,
 local_candidate INTEGER NOT NULL CHECK(local_candidate IN (0,1)),
 features TEXT NOT NULL CHECK(json_valid(features)),observed_at TEXT NOT NULL,
 PRIMARY KEY(instance_id,chat_id,message_id)
);
