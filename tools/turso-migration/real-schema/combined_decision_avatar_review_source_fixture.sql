-- One coherent synthetic source database, after combined22 source fixture.
SET timezone='Europe/Helsinki';
UPDATE telegram_user_profiles SET profile_photo_file_id='synthetic-current-avatar-file',profile_photo_file_unique_id='synthetic-current-avatar-unique' WHERE telegram_user_id=7001;
INSERT INTO telegram_chat_users(chat_id,telegram_user_id,first_seen_at,last_seen_at,message_count,is_admin)
VALUES(-1004243,7001,'2026-01-01 02:00:00+02','2026-01-01 02:00:00+02',0,false);
INSERT INTO avatar_analysis_jobs(telegram_user_id,profile_photo_file_id,profile_photo_file_unique_id,features_snapshot_hash,prompt_version,status,attempts,next_attempt_at,processing_started_at,lease_expires_at,provider,model,error_kind,created_at,updated_at,features_json)
VALUES(7001,'synthetic-avatar-file','synthetic-avatar-unique','fixture-snapshot-a','prompt-a','processing',2,'2026-01-01 02:00:00+02','2026-01-01 02:00:00+02','2026-01-01 02:10:00+02',NULL,NULL,NULL,'2026-01-01 02:00:00+02','2026-01-01 02:00:01+02','{"exact":9007199254740993}'),
(7001,'synthetic-avatar-file','synthetic-avatar-unique','fixture-snapshot-b','prompt-b','succeeded',1,'2026-01-01 02:00:00+02',NULL,NULL,'fixture','fixture',NULL,'2026-01-01 02:00:00+02','2026-01-01 02:00:02+02','{}'),
(7002,'synthetic-other-file','synthetic-other-unique','fixture-other','prompt-a','pending',0,'2026-01-01 02:00:01+02',NULL,NULL,NULL,NULL,NULL,'2026-01-01 02:00:01+02','2026-01-01 02:00:01+02','{}');
INSERT INTO avatar_analysis_jobs(telegram_user_id,profile_photo_file_id,profile_photo_file_unique_id,features_snapshot_hash,prompt_version) VALUES(7002,'deleted','deleted','deleted','deleted');
DELETE FROM avatar_analysis_jobs WHERE features_snapshot_hash='deleted';
BEGIN;
INSERT INTO avatar_analysis_jobs(telegram_user_id,profile_photo_file_id,profile_photo_file_unique_id,features_snapshot_hash,prompt_version) VALUES(7002,'rollback','rollback','rollback','rollback');
ROLLBACK;
INSERT INTO avatar_image_analyses(profile_photo_file_unique_id,prompt_version,provider,model,input_hash,observation_json,response_json,analyzed_at)
VALUES('synthetic-avatar-unique','prompt-a','fixture','fixture','hash-a','{"fixture":"old"}','[]','2026-01-01 02:00:00+02'),
('synthetic-avatar-unique','prompt-b','fixture','fixture','hash-b','{"fixture":"new"}','{"exact":9007199254740993}','2026-01-01 02:00:01+02');
INSERT INTO avatar_profile_assessments(telegram_user_id,profile_photo_file_unique_id,features_snapshot_hash,prompt_version,provider,model,input_hash,assessment_json,response_json,analyzed_at)
VALUES(7001,'synthetic-avatar-unique','fixture-snapshot-a','prompt-a','fixture','fixture','hash-a','{}','[]','2026-01-01 02:00:00+02'),
(7001,'synthetic-avatar-unique','fixture-snapshot-b','prompt-b','fixture','fixture','hash-b','{"fixture":"new"}','{}','2026-01-01 02:00:01+02');
INSERT INTO spammer_avatar_embeddings(chat_id,telegram_user_id,avatar_file_unique_id,avatar_file_id,embedding,embedding_model,status,attempts,next_attempt_at,processing_started_at,lease_expires_at,error_kind,lease_reclaim_count,confirmed_at,created_at,updated_at,dataset_avatar_file_id)
VALUES(-1004242,7001,'synthetic-ready',NULL,array_fill(0.125::real,ARRAY[512])::vector(512),'fixture-model','ready',1,'2026-01-01 02:00:00+02',NULL,NULL,NULL,0,'2026-01-01 02:00:00+02','2026-01-01 02:00:00+02','2026-01-01 02:00:01+02','synthetic-dataset-file'),
(-1004242,7001,'synthetic-running','synthetic-running-file',NULL,NULL,'processing',3,'2026-01-01 02:00:00+02','2026-01-01 02:00:00+02','2026-01-01 02:10:00+02',NULL,2,'2026-01-01 02:00:00+02','2026-01-01 02:00:00+02','2026-01-01 02:00:01+02',NULL),
(-1004242,7002,'synthetic-failed','synthetic-failed-file',NULL,NULL,'failed',4,'2026-01-01 02:00:01+02',NULL,NULL,'fixture_failure',1,'2026-01-01 02:00:01+02','2026-01-01 02:00:01+02','2026-01-01 02:00:02+02',NULL);

-- Same user in another chat must not lose corpus data when primary label is normal.
INSERT INTO spammer_avatar_embeddings(chat_id,telegram_user_id,avatar_file_unique_id,avatar_file_id,status,next_attempt_at,confirmed_at,created_at,updated_at)
VALUES(-1004243,7001,'synthetic-other-chat-avatar','synthetic-other-chat-file','pending','2026-01-01 02:00:00+02','2026-01-01 02:00:00+02','2026-01-01 02:00:00+02','2026-01-01 02:00:00+02');
-- Source review notification history for existing audit job2/user7002.
-- The standalone moderation fixture already exercised low-risk new claim
-- refusal. This later accepted history is distinct from a new notification.
UPDATE spam_review_requests SET notification_status='sent',notification_attempts=1,
notification_message_id=9202,notified_risk_score=85,notified_risk_signals='["historic notification"]',
notification_delivery_risk_score=85,notification_delivery_risk_signals='["historic delivery"]',
notification_delivery_review_threshold=50,notification_processing_started_at=NULL,notification_lease_expires_at=NULL
WHERE chat_id=-1004242 AND telegram_user_id=7002;
DO $$
BEGIN
 IF NOT EXISTS(SELECT 1 FROM spam_review_requests WHERE chat_id=-1004242 AND telegram_user_id=7002 AND status='pending' AND notification_status='sent' AND risk_score=30 AND notified_risk_score=85 AND notification_message_id=9202) THEN
  RAISE EXCEPTION 'synthetic review notification history not preserved';
 END IF;
 IF EXISTS(SELECT 1 FROM spam_review_requests WHERE chat_id=-1004242 AND telegram_user_id=7101) THEN
  RAISE EXCEPTION 'synthetic clean subject already has review';
 END IF;
END $$;
