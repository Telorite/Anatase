-- Synthetic source facts only; no image files, providers, worker jobs or Telegram.
SET timezone='Europe/Helsinki';
INSERT INTO telegram_user_profiles(telegram_user_id,username,first_name,last_seen_at,updated_at,is_bot)
VALUES(7001,'avatar_fixture','Fixture','2026-01-01 02:00:00+02','2026-01-01 02:00:00+02',false),
(7002,'avatar_other','Other','2026-01-01 02:00:01+02','2026-01-01 02:00:01+02',false);
INSERT INTO telegram_chat_users(chat_id,telegram_user_id,first_seen_at,last_seen_at,first_message_id,last_message_id,message_count,is_admin)
VALUES(-1004242,7001,'2026-01-01 02:00:00+02','2026-01-01 02:00:00+02',101,101,1,false),
(-1004242,7002,'2026-01-01 02:00:01+02','2026-01-01 02:00:01+02',102,102,1,false);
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
