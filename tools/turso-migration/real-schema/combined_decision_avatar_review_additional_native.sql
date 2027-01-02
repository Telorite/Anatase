-- Exact authored independently verified avatar+moderation additions; no duplicate parents.
CREATE TABLE avatar_analysis_jobs (
 id INTEGER PRIMARY KEY AUTOINCREMENT, telegram_user_id INTEGER NOT NULL REFERENCES telegram_user_profiles(telegram_user_id) ON DELETE CASCADE,
 profile_photo_file_id TEXT NOT NULL, profile_photo_file_unique_id TEXT NOT NULL,
 features_snapshot_hash TEXT NOT NULL,prompt_version TEXT NOT NULL,
 status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','processing','retry_wait','succeeded','failed')),
 attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts >= 0) CHECK(attempts <= 2147483647),
 next_attempt_at TEXT NOT NULL,processing_started_at TEXT,lease_expires_at TEXT,provider TEXT,model TEXT,error_kind TEXT,
 created_at TEXT NOT NULL,updated_at TEXT NOT NULL, features_json TEXT NOT NULL DEFAULT '{}' CHECK(json_valid(features_json)),
 UNIQUE(telegram_user_id,profile_photo_file_unique_id,features_snapshot_hash,prompt_version)
);
CREATE TABLE avatar_image_analyses (
 profile_photo_file_unique_id TEXT NOT NULL,prompt_version TEXT NOT NULL,provider TEXT NOT NULL,model TEXT NOT NULL,input_hash TEXT NOT NULL,
 observation_json TEXT NOT NULL CHECK(json_valid(observation_json)),response_json TEXT NOT NULL CHECK(json_valid(response_json)),analyzed_at TEXT NOT NULL,
 PRIMARY KEY(profile_photo_file_unique_id,prompt_version)
);
CREATE TABLE avatar_profile_assessments (
 telegram_user_id INTEGER NOT NULL REFERENCES telegram_user_profiles(telegram_user_id) ON DELETE CASCADE,
 profile_photo_file_unique_id TEXT NOT NULL,features_snapshot_hash TEXT NOT NULL,prompt_version TEXT NOT NULL,
 provider TEXT NOT NULL,model TEXT NOT NULL,input_hash TEXT NOT NULL,assessment_json TEXT NOT NULL CHECK(json_valid(assessment_json)),
 response_json TEXT NOT NULL CHECK(json_valid(response_json)),analyzed_at TEXT NOT NULL,
 PRIMARY KEY(telegram_user_id,profile_photo_file_unique_id,features_snapshot_hash,prompt_version)
);
CREATE TABLE spammer_avatar_embeddings (
 chat_id INTEGER NOT NULL,telegram_user_id INTEGER NOT NULL,avatar_file_unique_id TEXT NOT NULL,
 avatar_file_id TEXT,embedding TEXT,embedding_model TEXT,
 status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','processing','retry_wait','ready','failed','ignored')),
 attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts BETWEEN -2147483648 AND 2147483647),
 next_attempt_at TEXT NOT NULL,processing_started_at TEXT,lease_expires_at TEXT,error_kind TEXT,
 lease_reclaim_count INTEGER NOT NULL DEFAULT 0 CHECK(lease_reclaim_count >= 0) CHECK(lease_reclaim_count <= 2147483647),
 confirmed_at TEXT NOT NULL,created_at TEXT NOT NULL,updated_at TEXT NOT NULL,dataset_avatar_file_id TEXT,
 CHECK((status='ready')=(embedding IS NOT NULL AND embedding_model IS NOT NULL)),
 CHECK(status='ready' OR avatar_file_id IS NOT NULL),
 CHECK(status<>'ready' OR avatar_file_id IS NULL),
 PRIMARY KEY(chat_id,telegram_user_id,avatar_file_unique_id),
 FOREIGN KEY(chat_id,telegram_user_id) REFERENCES telegram_chat_users(chat_id,telegram_user_id) ON DELETE CASCADE
);
CREATE INDEX avatar_analysis_jobs_lease_idx ON avatar_analysis_jobs(lease_expires_at) WHERE status='processing';
CREATE INDEX avatar_analysis_jobs_ready_idx ON avatar_analysis_jobs(next_attempt_at,id) WHERE status IN ('pending','retry_wait');
CREATE INDEX avatar_profile_assessments_user_idx ON avatar_profile_assessments(telegram_user_id,analyzed_at DESC);
CREATE INDEX spammer_avatar_embeddings_claim_idx ON spammer_avatar_embeddings(next_attempt_at,created_at) WHERE status IN ('pending','retry_wait');

-- Authored storage-only report/review/reputation/legacy moderation schema.
CREATE TABLE admin_events (
 id INTEGER PRIMARY KEY AUTOINCREMENT, telegram_user_id INTEGER, telegram_chat_id INTEGER,
 event_type TEXT NOT NULL, payload TEXT NOT NULL DEFAULT '{}' CHECK(json_valid(payload)), created_at TEXT NOT NULL
);
CREATE TABLE first_message_spam_analysis_jobs (
 id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL, telegram_user_id INTEGER NOT NULL,
 status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','processing','retry_wait','succeeded','failed')),
 attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts BETWEEN -2147483648 AND 2147483647),
 next_attempt_at TEXT NOT NULL, processing_started_at TEXT, lease_expires_at TEXT,error_kind TEXT,
 created_at TEXT NOT NULL,updated_at TEXT NOT NULL, UNIQUE(chat_id,telegram_user_id)
);
CREATE TABLE shared_spam_reputation (
 telegram_user_id INTEGER NOT NULL,source_instance_id TEXT NOT NULL,synced_at TEXT NOT NULL,
 PRIMARY KEY(telegram_user_id,source_instance_id)
);
CREATE TABLE spam_review_requests (
 id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL,telegram_user_id INTEGER NOT NULL,
 risk_score INTEGER NOT NULL CHECK(risk_score BETWEEN -2147483648 AND 2147483647),
 risk_signals TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(risk_signals)),
 status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','confirmed_spam','confirmed_not_spam')),
 notified_at TEXT NOT NULL,reviewed_at TEXT,reviewed_by_user_id INTEGER,
 notification_status TEXT NOT NULL DEFAULT 'pending' CHECK(notification_status IN ('pending','processing','retry_wait','sent','failed')),
 notification_attempts INTEGER NOT NULL DEFAULT 0 CHECK(notification_attempts BETWEEN -2147483648 AND 2147483647),
 notification_next_attempt_at TEXT NOT NULL, notification_processing_started_at TEXT,notification_lease_expires_at TEXT,
 notification_error_kind TEXT,notification_message_id INTEGER CHECK(notification_message_id BETWEEN -2147483648 AND 2147483647),
 notified_risk_score INTEGER CHECK(notified_risk_score BETWEEN -2147483648 AND 2147483647),
 notified_risk_signals TEXT CHECK(notified_risk_signals IS NULL OR json_valid(notified_risk_signals)),
 notification_consecutive_failures INTEGER NOT NULL DEFAULT 0 CHECK(notification_consecutive_failures BETWEEN -2147483648 AND 2147483647),
 notification_lease_reclaim_count INTEGER NOT NULL DEFAULT 0 CHECK(notification_lease_reclaim_count >= 0) CHECK(notification_lease_reclaim_count <= 2147483647),
 notification_delivery_risk_score INTEGER CHECK(notification_delivery_risk_score BETWEEN -2147483648 AND 2147483647),
 notification_delivery_risk_signals TEXT CHECK(notification_delivery_risk_signals IS NULL OR json_valid(notification_delivery_risk_signals)),
 review_threshold INTEGER NOT NULL DEFAULT 70 CHECK(review_threshold BETWEEN -2147483648 AND 2147483647),
 notification_delivery_review_threshold INTEGER CHECK(notification_delivery_review_threshold BETWEEN -2147483648 AND 2147483647),
 UNIQUE(chat_id,telegram_user_id)
);
CREATE TABLE telegram_reports (
 id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL,message_id INTEGER NOT NULL CHECK(message_id BETWEEN -2147483648 AND 2147483647),
 reporter_user_id INTEGER NOT NULL,reported_user_id INTEGER NOT NULL,reason TEXT NOT NULL DEFAULT '',target_text TEXT,
 target_media TEXT NOT NULL DEFAULT 'text', target_reply_to_message_id INTEGER CHECK(target_reply_to_message_id BETWEEN -2147483648 AND 2147483647),
 target_created_at TEXT NOT NULL,reporter_snapshot TEXT NOT NULL DEFAULT '{}' CHECK(json_valid(reporter_snapshot)),
 target_snapshot TEXT NOT NULL DEFAULT '{}' CHECK(json_valid(target_snapshot)),
 status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','sent','partial','failed')),
 resolution TEXT NOT NULL DEFAULT 'pending' CHECK(resolution IN ('pending','accepted','rejected')),
 resolved_by_user_id INTEGER,resolved_at TEXT,created_at TEXT NOT NULL,updated_at TEXT NOT NULL,
 UNIQUE(chat_id,message_id)
);
CREATE TABLE telegram_report_deliveries (
 report_id INTEGER NOT NULL REFERENCES telegram_reports(id) ON DELETE CASCADE,
 admin_user_id INTEGER NOT NULL,status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','processing','sent','unreachable','failed')),
 attempt_count INTEGER NOT NULL DEFAULT 0 CHECK(attempt_count BETWEEN -2147483648 AND 2147483647),
 next_attempt_at TEXT NOT NULL,lease_expires_at TEXT,telegram_message_id INTEGER CHECK(telegram_message_id BETWEEN -2147483648 AND 2147483647),
 error_kind TEXT,created_at TEXT NOT NULL,updated_at TEXT NOT NULL,
 PRIMARY KEY(report_id,admin_user_id)
);
CREATE INDEX first_message_spam_analysis_jobs_ready_idx ON first_message_spam_analysis_jobs(next_attempt_at,id) WHERE status IN ('pending','retry_wait');
CREATE INDEX shared_spam_reputation_source_idx ON shared_spam_reputation(source_instance_id,telegram_user_id);
CREATE INDEX spam_review_requests_notification_ready_idx ON spam_review_requests(notification_next_attempt_at,id) WHERE status='pending' AND risk_score>=review_threshold AND notification_status IN ('pending','retry_wait');
CREATE INDEX spam_review_requests_pending_idx ON spam_review_requests(notified_at DESC) WHERE status='pending';
CREATE INDEX telegram_reports_reporter_created_idx ON telegram_reports(reporter_user_id,created_at DESC);
CREATE INDEX telegram_reports_status_idx ON telegram_reports(status,created_at DESC);
CREATE INDEX telegram_report_deliveries_claim_idx ON telegram_report_deliveries(status,next_attempt_at,report_id);
