-- All identifiers, prompts, outcomes and permissions are synthetic facts.
-- Run after decision_source_fixture.sql. Never activate any queue.
SET timezone = 'Europe/Helsinki';
-- Give the unchallenged Decision record a distinct synthetic subject.
UPDATE moderation_decision_jobs SET user_id=7002 WHERE id=4;
INSERT INTO new_user_audit_jobs(
 chat_id,telegram_user_id,snapshot_hash,prompt_version,input_json,status,attempts,next_attempt_at,
 processing_started_at,lease_expires_at,created_at,updated_at,assessment_json,provider,model,completed_at,
 materialization_status,materialization_attempts,materialization_next_attempt_at,
 materialization_processing_started_at,materialization_lease_expires_at,review_threshold,
 generation_fence,materialization_fence,audit_generation)
VALUES
(-1004242,7001,'g1','fixture','{"audit_trigger_fingerprint":"fixture"}','processing',2,'2026-01-01 02:00:00+02','2026-01-01 02:00:00+02','2026-01-01 02:10:00+02','2026-01-01 02:00:00+02','2026-01-01 02:00:01+02',NULL,NULL,NULL,NULL,'pending',0,'2026-01-01 02:00:00+02',NULL,NULL,70,7,0,2),
(-1004242,7002,'g2','fixture','{"audit_trigger_fingerprint":"fixture-2","exact":9007199254740993}','succeeded',1,'2026-01-01 02:00:00+02',NULL,NULL,'2026-01-01 02:00:00+02','2026-01-01 02:00:02+02','{"result":"synthetic"}','local-fixture','fixture','2026-01-01 02:00:01+02','processing',2,'2026-01-01 02:00:01+02','2026-01-01 02:00:01+02','2026-01-01 02:10:00+02',80,8,4,3),
(-1004242,7003,'g3','fixture','{}','succeeded',1,'2026-01-01 02:00:00+02',NULL,NULL,'2026-01-01 02:00:00+02','2026-01-01 02:00:03+02','{"result":"synthetic"}','local-fixture','fixture','2026-01-01 02:00:02+02','stale',1,'2026-01-01 02:00:01+02',NULL,NULL,75,5,6,1),
(-1004242,7004,'g4','fixture','{}','failed',4,'2026-01-01 02:00:00+02',NULL,NULL,'2026-01-01 02:00:00+02','2026-01-01 02:00:04+02',NULL,NULL,NULL,'2026-01-01 02:00:03+02','pending',0,'2026-01-01 02:00:01+02',NULL,NULL,70,4,0,1);
INSERT INTO new_user_audit_jobs(chat_id,telegram_user_id,snapshot_hash,prompt_version,input_json) VALUES(-1004242,7005,'deleted','fixture','{}');
DELETE FROM new_user_audit_jobs WHERE snapshot_hash='deleted';
BEGIN;
INSERT INTO new_user_audit_jobs(chat_id,telegram_user_id,snapshot_hash,prompt_version,input_json) VALUES(-1004242,7005,'rollback','fixture','{}');
ROLLBACK;

INSERT INTO telegram_new_user_profile_audits(
 chat_id,telegram_user_id,analyzed_at,first_seen_at,first_message_id,message_count,avg_message_len,
 telegram_user_id_spam_probability,risk_score,risk_level,risk_decision_job_id,risk_decision_message_id,
 risk_decision_score,risk_decision_signals,risk_contact_score,risk_contact_signals,
 first_message_embedding,first_message_embedding_model,first_message_embedding_gemma2,first_message_embedding_gemma2_model,
 risk_labels,raw_features,unified_audit_snapshot_hash,unified_audit_generation)
VALUES
(-1004242,7001,'2026-01-01 02:00:02.123456+02','2026-01-01 02:00:00+02',105,9007199254740993,12.25,0.875,81,'high',5,105,82,'["synthetic decision"]',15,'["synthetic contact"]',array_fill(0.125::real,ARRAY[312])::vector(312),'synthetic-312',array_fill(-0.25::real,ARRAY[512])::vector(512),'synthetic-512','["fixture"]','{"exact":9007199254740993}','g1',2),
(-1004242,7002,'2026-01-01 02:00:03+02',NULL,104,2,'NaN'::double precision,0.0,12,'low',4,104,0,'[]',0,'[]',NULL,NULL,NULL,NULL,'[]','{}','g2',3),
(-1004242,7003,'2026-01-01 02:00:04+02',NULL,NULL,0,NULL,NULL,0,'low',NULL,NULL,0,'[]',0,'[]',NULL,NULL,NULL,NULL,'[]','{}','g3',1);

INSERT INTO telegram_risk_captcha_challenges(
 id,chat_id,telegram_user_id,audit_job_id,decision_job_id,risk_score,question,options,correct_option,restore_permissions,
 restriction_applied_at,message_id,status,attempts,setup_attempts,setup_next_attempt_at,setup_lease_expires_at,setup_error_kind,
 created_at,updated_at,solved_at,expires_at,ephemeral_message_id,ban_on_failure)
VALUES
('00000000-0000-0000-0000-000000000001',-1004242,7001,NULL,5,82,'synthetic placeholder','["a","b","c","d"]',1,'{"can_send_messages":true}','2026-01-01 02:00:01+02',9201,'pending',1,2,'2026-01-01 02:00:01+02',NULL,NULL,'2026-01-01 02:00:00+02','2026-01-01 02:00:01+02',NULL,'2026-01-01 02:10:00+02',NULL,true),
('00000000-0000-0000-0000-000000000002',-1004242,7002,2,NULL,70,'synthetic placeholder','["a","b","c","d"]',2,'{}',NULL,NULL,'setting_up',0,1,'2026-01-01 02:00:02+02','2026-01-01 02:10:00+02',NULL,'2026-01-01 02:00:00+02','2026-01-01 02:00:02+02',NULL,NULL,NULL,false),
('00000000-0000-0000-0000-000000000003',-1004242,7003,3,NULL,90,'synthetic placeholder','["a","b","c","d"]',0,'{}',NULL,NULL,'setup_failed',0,3,'2026-01-01 02:00:03+02',NULL,'synthetic setup failure','2026-01-01 02:00:00+02','2026-01-01 02:00:03+02',NULL,NULL,NULL,false);
