-- Synthetic source moderation records only: no bot, notification or Telegram delivery.
SET timezone='Europe/Helsinki';
INSERT INTO admin_events(telegram_user_id,telegram_chat_id,event_type,payload,created_at)
VALUES(9001,-1004242,'fixture_note','{"exact":9007199254740993}','2026-01-01 02:00:00+02'),
(NULL,NULL,'fixture_legacy','[]','2026-01-01 02:00:01+02');
INSERT INTO admin_events(event_type) VALUES('deleted reservation'); DELETE FROM admin_events WHERE event_type='deleted reservation';
BEGIN;INSERT INTO admin_events(event_type) VALUES('rolled back reservation');ROLLBACK;
INSERT INTO first_message_spam_analysis_jobs(chat_id,telegram_user_id,status,attempts,next_attempt_at,processing_started_at,lease_expires_at,error_kind,created_at,updated_at)
VALUES(-1004242,7001,'pending',0,'2026-01-01 02:00:00+02',NULL,NULL,NULL,'2026-01-01 02:00:00+02','2026-01-01 02:00:00+02'),
(-1004242,7002,'failed',3,'2026-01-01 02:00:00+02',NULL,NULL,'fixture','2026-01-01 02:00:00+02','2026-01-01 02:00:02+02');
INSERT INTO first_message_spam_analysis_jobs(chat_id,telegram_user_id) VALUES(-1004242,7999);DELETE FROM first_message_spam_analysis_jobs WHERE telegram_user_id=7999;
BEGIN;INSERT INTO first_message_spam_analysis_jobs(chat_id,telegram_user_id) VALUES(-1004242,7998);ROLLBACK;
INSERT INTO shared_spam_reputation(telegram_user_id,source_instance_id,synced_at)
VALUES(7001,'fixture-a','2026-01-01 02:00:00+02'),(7001,'fixture-b','2026-01-01 02:00:01+02'),(7002,'fixture-a','2026-01-01 02:00:02+02');
INSERT INTO spam_review_requests(chat_id,telegram_user_id,risk_score,risk_signals,status,notified_at,notification_status,notification_attempts,notification_next_attempt_at,notification_processing_started_at,notification_lease_expires_at,notification_message_id,notification_delivery_risk_score,notification_delivery_risk_signals,review_threshold,notification_delivery_review_threshold,reviewed_at,reviewed_by_user_id)
VALUES
(-1004242,7001,80,'["fixture"]','pending','2026-01-01 02:00:00+02','pending',0,'2026-01-01 02:00:00+02',NULL,NULL,NULL,NULL,NULL,75,NULL,NULL,NULL),
(-1004242,7002,30,'[]','pending','2026-01-01 02:00:00+02','pending',0,'2026-01-01 02:00:00+02',NULL,NULL,NULL,NULL,NULL,50,NULL,NULL,NULL),
(-1004242,7003,20,'[]','confirmed_not_spam','2026-01-01 02:00:00+02','sent',1,'2026-01-01 02:00:00+02',NULL,NULL,9001,85,'["older"]',70,70,'2026-01-01 02:00:02+02',9002),
(-1004242,7004,65,'[]','pending','2026-01-01 02:00:00+02','retry_wait',2,'2026-01-01 02:01:00+02',NULL,NULL,NULL,NULL,NULL,60,NULL,NULL,NULL);
-- Real source trigger guard checks transition threshold only, not a blanket
-- processing/current-risk invariant. Preserve historical lowered-risk claim.
UPDATE spam_review_requests SET notification_status='processing',notification_attempts=1,
notification_processing_started_at='2026-01-01 02:00:00+02',notification_lease_expires_at='2026-01-01 02:10:00+02',
notification_delivery_risk_score=80,notification_delivery_risk_signals='["fixture"]',notification_delivery_review_threshold=75 WHERE telegram_user_id=7001;
UPDATE spam_review_requests SET risk_score=20 WHERE telegram_user_id=7001;
DO $$
BEGIN
 BEGIN
  UPDATE spam_review_requests SET notification_status='processing' WHERE telegram_user_id=7002;
  RAISE EXCEPTION 'low risk processing guard absent';
 EXCEPTION WHEN check_violation THEN NULL;
 END;
 IF NOT EXISTS(SELECT 1 FROM spam_review_requests WHERE telegram_user_id=7001 AND risk_score=20 AND notification_status='processing' AND notification_delivery_risk_score=80 AND notification_delivery_review_threshold=75) THEN
  RAISE EXCEPTION 'source historical claim was rewritten';
 END IF;
END $$;
INSERT INTO spam_review_requests(chat_id,telegram_user_id,risk_score) VALUES(-1004242,7999,0);DELETE FROM spam_review_requests WHERE telegram_user_id=7999;
BEGIN;INSERT INTO spam_review_requests(chat_id,telegram_user_id,risk_score) VALUES(-1004242,7998,0);ROLLBACK;
INSERT INTO telegram_reports(chat_id,message_id,reporter_user_id,reported_user_id,reason,target_text,target_media,target_reply_to_message_id,target_created_at,reporter_snapshot,target_snapshot,status,resolution,resolved_by_user_id,resolved_at,created_at,updated_at)
VALUES(-1004242,101,7001,7002,'fixture pending','synthetic text','text',NULL,'2026-01-01 02:00:00+02','{"exact":9007199254740993}','{}','pending','pending',NULL,NULL,'2026-01-01 02:00:01+02','2026-01-01 02:00:01+02'),
(-1004242,102,7001,7003,'fixture partial','synthetic other','photo',101,'2026-01-01 02:00:00+02','{}','{}','partial','accepted',9001,'2026-01-01 02:00:03+02','2026-01-01 02:00:01+02','2026-01-01 02:00:03+02'),
(-1004242,103,7002,7003,'fixture rejected',NULL,'text',NULL,'2026-01-01 02:00:00+02','{}','{}','failed','rejected',9002,'2026-01-01 02:00:04+02','2026-01-01 02:00:01+02','2026-01-01 02:00:04+02');
INSERT INTO telegram_reports(chat_id,message_id,reporter_user_id,reported_user_id,target_created_at) VALUES(-1004242,104,7001,7002,'2026-01-01 02:00:00+02');
DELETE FROM telegram_reports WHERE message_id=104;
BEGIN;INSERT INTO telegram_reports(chat_id,message_id,reporter_user_id,reported_user_id,target_created_at) VALUES(-1004242,105,7001,7002,'2026-01-01 02:00:00+02');ROLLBACK;
INSERT INTO telegram_report_deliveries(report_id,admin_user_id,status,attempt_count,next_attempt_at,lease_expires_at,telegram_message_id,error_kind,created_at,updated_at)
VALUES(1,9001,'processing',1,'2026-01-01 02:00:01+02','2026-01-01 02:10:00+02',NULL,NULL,'2026-01-01 02:00:01+02','2026-01-01 02:00:02+02'),
(1,9002,'pending',0,'2026-01-01 02:00:01+02',NULL,NULL,NULL,'2026-01-01 02:00:01+02','2026-01-01 02:00:01+02'),
(2,9001,'sent',1,'2026-01-01 02:00:01+02',NULL,9201,NULL,'2026-01-01 02:00:01+02','2026-01-01 02:00:02+02'),
(2,9002,'unreachable',2,'2026-01-01 02:00:01+02',NULL,NULL,'fixture_unreachable','2026-01-01 02:00:01+02','2026-01-01 02:00:02+02'),
(3,9002,'failed',3,'2026-01-01 02:00:01+02',NULL,NULL,'fixture_failure','2026-01-01 02:00:01+02','2026-01-01 02:00:03+02');
