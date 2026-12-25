-- Synthetic source only. No moderation workers/provider calls/Telegram I/O.
SET timezone='Europe/Helsinki';
INSERT INTO public.moderation_decision_jobs(
 instance_id,chat_id,message_id,user_id,snapshot_hash,source_hash,source_edited_at,label_event_id,
 question_version,normalization_version,policy_version,model,input_json,status,attempts,fence,
 next_attempt_at,lease_expires_at,error_kind,assessment_json,shadow_verdict,api_latency_ms,
 created_at,completed_at,action_status,action_attempts,action_fence,action_next_attempt_at,
 action_lease_expires_at,action_error_kind,metrics_json)
VALUES
 ('synthetic',-1004242,101,7001,'s1','h1',NULL,101,'q1','n1','p1','synthetic-model','{"configuration_hash":"cfg1"}','pending',0,0,'2026-01-01 02:00:00+02',NULL,NULL,NULL,NULL,NULL,'2026-01-01 02:00:00+02',NULL,'not_requested',0,0,'2026-01-01 02:00:00+02',NULL,NULL,NULL),
 ('synthetic',-1004242,102,7001,'s2','h2','2026-01-01 02:00:00.123456+02',102,'q1','n1','p1','synthetic-model','{"configuration_hash":"cfg1"}','retry_wait',2,3,'2026-01-01 02:20:00+02',NULL,'budget',NULL,NULL,NULL,'2026-01-01 02:00:00+02',NULL,'not_requested',0,0,'2026-01-01 02:00:00+02',NULL,NULL,NULL),
 ('synthetic',-1004242,103,7001,'s3','h3',NULL,103,'q1','n1','p1','synthetic-model','{"configuration_hash":"cfg1"}','processing',3,4,'2026-01-01 02:00:00+02','2026-01-01 02:05:00+02',NULL,NULL,NULL,NULL,'2026-01-01 02:00:00+02',NULL,'not_requested',0,0,'2026-01-01 02:00:00+02',NULL,NULL,NULL),
 ('synthetic',-1004242,104,7001,'s4','h4',NULL,104,'q1','n1','p1','synthetic-model','{"configuration_hash":"cfg1"}','succeeded',1,1,'2026-01-01 02:00:00+02',NULL,NULL,'{"synthetic":true}','review_candidate',42,'2026-01-01 02:00:00+02','2026-01-01 02:01:00+02','pending',0,0,'2026-01-01 02:01:00+02',NULL,NULL,'{"captcha_authorized":false}'),
 ('synthetic',-1004242,105,7001,'s5','h5',NULL,105,'q1','n1','p1','synthetic-model','{"configuration_hash":"cfg1"}','succeeded',2,5,'2026-01-01 02:00:00+02',NULL,NULL,'{"synthetic":true}','review_candidate',43,'2026-01-01 02:00:00+02','2026-01-01 02:01:00+02','processing',3,9,'2026-01-01 02:01:00+02','2026-01-01 02:02:00+02',NULL,'{"captcha_authorized":true,"fixture":"recorded authorization, no action executed"}'),
 ('synthetic',-1004242,106,7001,'s6','h6',NULL,106,'q0','n1','p0','synthetic-model','{"configuration_hash":"old"}','stale',1,1,'2026-01-01 02:00:00+02',NULL,'obsolete_version',NULL,NULL,NULL,'2026-01-01 02:00:00+02','2026-01-01 02:01:00+02','skipped',0,0,'2026-01-01 02:00:00+02',NULL,'obsolete_policy',NULL),
 ('synthetic',-1004242,107,7001,'s7','h7',NULL,107,'q1','n1','p1','synthetic-model','{"configuration_hash":"cfg1"}','failed',4,4,'2026-01-01 02:00:00+02',NULL,'synthetic_error',NULL,'abstain',NULL,'2026-01-01 02:00:00+02','2026-01-01 02:01:00+02','failed',2,3,'2026-01-01 02:00:00+02',NULL,'synthetic_action_error',NULL);
INSERT INTO public.moderation_decision_jobs(instance_id,chat_id,message_id,user_id,snapshot_hash,source_hash,label_event_id,question_version,normalization_version,policy_version,model,input_json)
VALUES('synthetic',-1004242,101,7001,'s1','dup',101,'q1','n1','p1','synthetic-model','{}') ON CONFLICT DO NOTHING;
INSERT INTO public.moderation_decision_jobs(instance_id,chat_id,message_id,user_id,snapshot_hash,source_hash,label_event_id,question_version,normalization_version,policy_version,model,input_json)
VALUES('synthetic',-1004242,108,7001,'deleted','h',108,'q1','n1','p1','synthetic-model','{}');
DELETE FROM public.moderation_decision_jobs WHERE message_id=108;
BEGIN;
INSERT INTO public.moderation_decision_jobs(instance_id,chat_id,message_id,user_id,snapshot_hash,source_hash,label_event_id,question_version,normalization_version,policy_version,model,input_json)
VALUES('synthetic',-1004242,109,7001,'rolled-back','h',109,'q1','n1','p1','synthetic-model','{}');
ROLLBACK;
INSERT INTO public.moderation_decision_budget(instance_id,window_start,calls)
VALUES('synthetic','2026-01-01 02:00:00+02',120),('synthetic-other','2026-01-01 02:00:00+02',0);
INSERT INTO public.moderation_text_observations(instance_id,chat_id,message_id,user_id,source_hash,eligible,reason,local_candidate,features,observed_at)
VALUES('synthetic',-1004242,101,7001,'h1',true,'synthetic_local',true,'{"n":9007199254740993,"fixture":"synthetic"}','2026-01-01 02:00:00.123456+02'),
 ('synthetic',-1004242,102,7001,'h2',false,'synthetic_ineligible',false,'{}','2026-01-01 02:00:01+02');
