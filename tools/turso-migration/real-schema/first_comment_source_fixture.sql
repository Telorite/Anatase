-- Actual source schema; entirely synthetic state. Nothing is sent or claimed.
SET timezone='Europe/Helsinki';
INSERT INTO public.post_comment_jobs(discussion_chat_id,discussion_message_id,source_channel_id,source_message_id,cleaned_post_text,
 status,attempts,lease_reclaim_count,operator_retry_only,created_at,updated_at,next_attempt_at,processing_started_at,lease_expires_at,sending_started_at,sent_at,bot_comment_message_id,error_kind,error)
SELECT -1004242,msg,-1005252,1000+msg,format('synthetic post %s',msg),status,attempts,reclaims,op,
 '2026-01-01 02:00:00.123456+02','2026-01-01 02:01:00+02','2026-01-01 02:00:00+02',
 CASE WHEN status IN('processing','sending') THEN '2026-01-01 02:00:00+02'::timestamptz END,
 lease::timestamptz,
 CASE WHEN status IN('sending','delivery_unknown') THEN '2026-01-01 02:00:30+02'::timestamptz END,
 CASE WHEN status='sent' THEN '2026-01-01 02:01:00+02'::timestamptz END,
 CASE WHEN status='sent' THEN 2000+msg END,
 CASE WHEN status='delivery_unknown' THEN 'delivery_unknown' WHEN status='retry_wait' THEN 'synthetic_retry' WHEN status='failed' THEN 'synthetic_failed' END,
 CASE WHEN status='delivery_unknown' THEN 'synthetic recorded uncertainty; do not retry' END
FROM (VALUES
 (101,'pending',0,0,false,NULL), (102,'retry_wait',2,0,false,NULL),
 (103,'processing',1,0,false,'2026-01-01 03:00:00+02'),(104,'processing',2,1,false,'2026-01-01 02:02:00+02'),
 (105,'sending',1,0,false,'2026-01-01 03:00:00+02'),(106,'sending',1,0,false,'2026-01-01 02:02:00+02'),
 (107,'delivery_unknown',1,0,false,NULL),(108,'sent',1,0,false,NULL),(109,'failed',3,1,false,NULL),
 (110,'processing',4,1,true,'2026-01-01 02:02:00+02'),(111,'sending',4,1,true,'2026-01-01 02:02:00+02'),
 (112,'delivery_unknown',4,1,true,NULL),(113,'sent',2,0,false,NULL)
) AS rows(msg,status,attempts,reclaims,op,lease) ORDER BY msg;
-- Source unique collision consumes an ID. Deleted and rolled-back allocations
-- raise the source floor beyond the maximum retained ID in every sequence.
INSERT INTO public.post_comment_jobs(discussion_chat_id,discussion_message_id,source_channel_id,source_message_id,cleaned_post_text)
VALUES(-1004242,101,-1005252,1101,'duplicate') ON CONFLICT DO NOTHING;
INSERT INTO public.post_comment_jobs(discussion_chat_id,discussion_message_id,source_channel_id,source_message_id,cleaned_post_text)
VALUES(-1004242,114,-1005252,1114,'deleted');
DELETE FROM public.post_comment_jobs WHERE discussion_message_id=114;
BEGIN;
INSERT INTO public.post_comment_jobs(discussion_chat_id,discussion_message_id,source_channel_id,source_message_id,cleaned_post_text)
VALUES(-1004242,115,-1005252,1115,'rolled back');
ROLLBACK;

INSERT INTO public.post_comment_job_operator_audit(post_comment_job_id,action,actor,reason,previous_status,resulting_status,created_at)
VALUES(8,'mark_delivered','синтетический оператор','подтверждена условная доставка','delivery_unknown','sent','2026-01-01 02:01:00+02'),
 (9,'mark_failed','synthetic','manual resolution fixture','delivery_unknown','failed','2026-01-01 02:01:00+02'),
 (10,'retry','synthetic','authorized retry fixture','delivery_unknown','processing','2026-01-01 02:00:00+02'),
 (11,'retry','synthetic','authorized retry fixture','delivery_unknown','processing','2026-01-01 02:00:00+02'),
 (12,'retry','synthetic','authorized retry fixture','delivery_unknown','processing','2026-01-01 02:00:00+02'),
 (12,'retry','operator-retry','recorded expiry fixture; never send','sending','delivery_unknown','2026-01-01 02:01:00+02');
INSERT INTO public.post_comment_job_operator_audit(post_comment_job_id,action,actor,reason,previous_status,resulting_status)
VALUES(12,'retry','synthetic','deleted','sending','delivery_unknown');
DELETE FROM public.post_comment_job_operator_audit WHERE reason='deleted';
BEGIN;
INSERT INTO public.post_comment_job_operator_audit(post_comment_job_id,action,actor,reason,previous_status,resulting_status)
VALUES(12,'retry','synthetic','rolled back','sending','delivery_unknown');
ROLLBACK;

INSERT INTO public.llm_generations(post_comment_job_id,provider,model,prompt,image_used,response,final_html,created_at,attempts,used_search_result_id,used_chat_message_ids)
VALUES(1,'synthetic','synthetic','synthetic prompt',false,'recorded result',NULL,'2026-01-01 02:01:00+02','[{"attempt":1}]',NULL,ARRAY[101,-2147483648,2147483647]),
 (6,'synthetic','synthetic','synthetic prompt',true,'recorded result','<b>synthetic</b>','2026-01-01 02:01:00+02','[]',1,ARRAY[]::integer[]),
 (7,'synthetic','synthetic','synthetic prompt',false,'uncertain delivery payload','recorded only','2026-01-01 02:01:00+02','[]',NULL,ARRAY[107]),
 (8,'synthetic','synthetic','synthetic prompt',false,'sent payload','recorded sent','2026-01-01 02:01:00+02','[]',NULL,ARRAY[108]),
 (NULL,'synthetic','synthetic','independent generation one',false,NULL,NULL,'2026-01-01 02:01:00+02','[]',NULL,ARRAY[]::integer[]),
 (NULL,'synthetic','synthetic','independent generation two',false,NULL,NULL,'2026-01-01 02:01:00+02','[]',NULL,ARRAY[]::integer[]);
INSERT INTO public.llm_generations(post_comment_job_id,provider,model,prompt)
VALUES(1,'synthetic','synthetic','duplicate') ON CONFLICT DO NOTHING;
INSERT INTO public.llm_generations(provider,model,prompt) VALUES('synthetic','synthetic','deleted');
DELETE FROM public.llm_generations WHERE prompt='deleted';
BEGIN;
INSERT INTO public.llm_generations(provider,model,prompt) VALUES('synthetic','synthetic','rolled back');
ROLLBACK;

INSERT INTO public.post_history_entries(post_comment_job_id,source_channel_id,source_message_id,post_text,bot_comment,used_search_result,summary,entities,status,attempts,next_attempt_at,processing_started_at,embedding,embedding_model,created_at,updated_at,lease_expires_at,lease_reclaim_count,embedding_gemma2,embedding_gemma2_model)
VALUES(1,-1005252,1101,'synthetic','synthetic',NULL,NULL,ARRAY[]::text[],'pending',0,'2026-01-01 02:00:00+02',NULL,NULL,NULL,'2026-01-01 02:00:00+02','2026-01-01 02:01:00+02',NULL,0,NULL,NULL),
 (3,-1005252,1103,'synthetic','synthetic',NULL,NULL,ARRAY['entity'],'processing',2,'2026-01-01 02:00:00+02','2026-01-01 02:01:00+02',NULL,NULL,'2026-01-01 02:00:00+02','2026-01-01 02:01:00+02','2026-01-01 03:00:00+02',1,NULL,NULL),
 (9,-1005252,1109,'synthetic','synthetic',NULL,NULL,ARRAY[]::text[],'ignored',1,'2026-01-01 02:00:00+02',NULL,NULL,NULL,'2026-01-01 02:00:00+02','2026-01-01 02:01:00+02',NULL,0,NULL,NULL),
 (8,-1005252,1108,'synthetic','synthetic','{"fixture":9007199254740993}','summary',ARRAY['синтетика','ordered'],'ready',1,'2026-01-01 02:00:00+02',NULL,array_fill(0.125::real,ARRAY[312])::vector(312),'synthetic-312','2026-01-01 02:00:00+02','2026-01-01 02:01:00+02',NULL,0,array_fill(-0.25::real,ARRAY[512])::vector(512),'synthetic-512'),
 (13,-1005252,1113,'synthetic','synthetic',NULL,'second summary',ARRAY[]::text[],'ready',1,'2026-01-01 02:00:00+02',NULL,NULL,NULL,'2026-01-01 02:00:00+02','2026-01-01 02:01:00+02',NULL,0,array_fill(0.5::real,ARRAY[512])::vector(512),'synthetic-512'),
 (2,-1005252,1102,'synthetic','synthetic',NULL,NULL,ARRAY[]::text[],'retry',2,'2026-01-01 02:20:00+02',NULL,NULL,NULL,'2026-01-01 02:00:00+02','2026-01-01 02:01:00+02',NULL,1,NULL,NULL),
 (4,-1005252,1104,'synthetic','synthetic',NULL,NULL,ARRAY[]::text[],'failed',4,'2026-01-01 02:00:00+02',NULL,NULL,NULL,'2026-01-01 02:00:00+02','2026-01-01 02:01:00+02',NULL,1,NULL,NULL);
INSERT INTO public.post_history_entries(post_comment_job_id,source_channel_id,source_message_id,post_text,bot_comment)
VALUES(1,-1005252,1101,'duplicate','duplicate') ON CONFLICT DO NOTHING;
INSERT INTO public.post_history_entries(post_comment_job_id,source_channel_id,source_message_id,post_text,bot_comment)
VALUES(5,-1005252,1105,'deleted','deleted');
DELETE FROM public.post_history_entries WHERE post_text='deleted';
BEGIN;
INSERT INTO public.post_history_entries(post_comment_job_id,source_channel_id,source_message_id,post_text,bot_comment)
VALUES(6,-1005252,1106,'rolled back','rolled back');
ROLLBACK;
