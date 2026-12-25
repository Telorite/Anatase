-- Synthetic unified source fixture; fresh disposable actual source only.

-- Unified fixture part: source_fixture.sql
-- Synthetic source rows only, after the actual b1327e8b migrator.
SET timezone = 'Europe/Helsinki';
INSERT INTO public.telegram_update_inbox(bot_id,update_id,kind,payload,status,attempts,last_error,received_at,processed_at)
VALUES
 (7001,21,'message','{"update_id":21,"message":{"message_id":101},"id":9007199254740993}','pending',2,NULL,'2026-01-01 02:00:00.123456+02',NULL),
 (7001,22,'edited_message','{"update_id":22,"edited_message":{"message_id":101}}','done',0,NULL,'2026-01-01 00:01:00+00','2026-01-01 00:01:00.01+00'),
 (7002,21,'chat_member','{"update_id":21,"chat_member":{}}','dead',10,'synthetic failure','2026-01-01 00:02:00+00','2026-01-01 00:03:00+00');
INSERT INTO public.telegram_poll_inbox(target,seq,bot_id,event,expires_at,rejected_at)
VALUES ('poll:fixture',31,7001,'{"kind":"answer","option_ids":[0]}','2026-01-03 02:00:00.000001+02',NULL),
 ('message:-1004242:101',32,NULL,'{"kind":"option_added","option_data":{"text":"синтетика"}}','2026-01-04 00:00:00+00','2026-01-02 00:00:00.100001+00');

INSERT INTO public.telegram_messages(chat_id,message_id,user_id,text,raw_json,created_at,updated_at,poll_options,poll_snapshot_at,poll_update_id,poll_origin,poll_delta_at)
VALUES
 (-1004242,101,7001,'Which?', '{"message_id":101,"date":1767225600,"chat":{"id":-1004242,"type":"supergroup","title":"Synthetic"},"from":{"id":7001,"is_bot":true,"first_name":"Demo"},"poll":{"id":"fixture-poll","question":"Which?","options":[{"text":"a","voter_count":1,"persistent_id":"p1"}],"total_voter_count":1,"is_closed":false,"is_anonymous":false,"type":"regular","allows_multiple_answers":false}}','2026-01-01 02:00:00.123456+02','2026-01-01 00:01:00+00','[{"persistent_id":"p1","text":"a","voter_count":1}]','2026-01-01 00:01:00+00',30,'snapshot',NULL),
 (-1004242,102,7002,'ordinary synthetic', '{"message_id":102,"date":1767225600,"chat":{"id":-1004242,"type":"supergroup","title":"Synthetic"},"from":{"id":7002,"is_bot":false,"first_name":"Demo"},"text":"ordinary synthetic"}','2026-01-01 00:00:01+00','2026-01-01 00:00:01.000001+00',NULL,NULL,NULL,NULL,NULL),
 (-1004242,103,7002,'deleted reservation','{}','2026-01-01 00:00:02+00','2026-01-01 00:00:02+00',NULL,NULL,NULL,NULL,NULL);
DELETE FROM public.telegram_messages WHERE chat_id=-1004242 AND message_id=103;
BEGIN;
INSERT INTO public.telegram_messages(chat_id,message_id,user_id,text) VALUES(-1004242,104,7002,'rolled back reservation');
ROLLBACK;

INSERT INTO public.telegram_message_edits(chat_id,message_id,user_id,old_text,new_text,old_raw_json,new_raw_json,edited_at,observed_at)
VALUES (-1004242,102,7002,'old','new','{"text":"old"}','{"text":"new"}','2026-01-01 00:00:03.123456+00','2026-01-01 00:00:03.123457+00'),
 (-1004242,102,7002,'deleted','deleted','{}','{}','2026-01-01 00:00:04+00','2026-01-01 00:00:04+00');
DELETE FROM public.telegram_message_edits WHERE old_text='deleted';
BEGIN;
INSERT INTO public.telegram_message_edits(chat_id,message_id,user_id,new_text,edited_at) VALUES(-1004242,102,7002,'rolled back','2026-01-01 00:00:05+00');
ROLLBACK;

INSERT INTO public.telegram_poll_answers(chat_id,message_id,actor_kind,actor_id,update_id,option_ids,persistent_ids)
VALUES (-1004242,101,'user',7002,33,'[0]','["p1"]'),(-1004242,101,'user',7003,34,'[]','[]');
INSERT INTO public.telegram_poll_option_events(chat_id,message_id,persistent_id,service_id,update_id,option_data)
VALUES (-1004242,101,'p2',110,35,'{"persistent_id":"p2","text":"добавлено"}'),(-1004242,101,'p3',111,NULL,NULL);

INSERT INTO public.telegram_user_profiles(telegram_user_id,username,first_name,last_seen_at,updated_at,profile_raw_json,is_bot)
VALUES (7001,'fixturebot','Demo','2026-01-01 00:00:00+00','2026-01-01 00:00:00.000001+00','{"name":"synthetic"}',true),
 (7002,'fixtureuser','Human','2026-01-01 00:00:01+00','2026-01-01 00:00:01+00',NULL,false);
INSERT INTO public.telegram_chat_users(chat_id,telegram_user_id,first_seen_at,last_seen_at,first_message_id,last_message_id,message_count,is_admin,membership_first_confirmed_at,membership_last_confirmed_at)
VALUES (-1004242,7002,'2026-01-01 00:00:00+00','2026-01-01 00:00:01+00',101,102,2,false,'2026-01-01 00:00:00+00','2026-01-01 00:00:01+00'),
 (-1004242,7001,NULL,NULL,NULL,NULL,0,true,NULL,NULL);
INSERT INTO public.telegram_username_aliases(username_normalized,telegram_peer_id,peer_type,source,observed_at,is_active)
VALUES ('fixturebot',7001,'bot','known_bot_refresh','2026-01-01 00:00:00.001+00',true),
 ('fixtureuser',7002,'user','user_update','2026-01-01 00:00:01+00',false);
INSERT INTO public.telegram_profile_refresh_intents(instance_id,chat_id,telegram_user_id,revision,attempts,next_attempt_at,created_at,updated_at)
VALUES ('synthetic',-1004242,7002,2,1,'2026-01-02 00:00:00+00','2026-01-01 00:00:00+00','2026-01-01 00:00:01+00');

INSERT INTO public.post_comment_jobs(discussion_chat_id,discussion_message_id,source_channel_id,source_message_id,cleaned_post_text,status,bot_comment_message_id,sent_at)
VALUES (-1004242,101,-1005252,1,'synthetic comment job','sent',102,'2026-01-01 00:00:01+00'),
 (-1004242,105,-1005252,2,'synthetic pending job','pending',NULL,NULL);


-- Unified fixture part: reaction_source_fixture.sql
-- Synthetic values from the actual typed Telegram reaction wire domain.
-- The two source tables are FK-closed. JSONB object ordering is deliberately
-- varied for the same dedup key; array ordering remains significant.
SET timezone = 'Europe/Helsinki';
INSERT INTO public.telegram_message_reactions(chat_id,message_id,user_id,old_reactions,new_reactions,raw_json,event_at)
VALUES(-1004242,101,7002,'[]','[{"type":"emoji","emoji":"👍"},{"custom_emoji_id":"90071992547409931234","type":"custom_emoji"}]',
 '{"chat":{"id":-1004242,"type":"supergroup"},"message_id":101,"user":{"id":7002,"is_bot":false,"first_name":"Demo"},"date":1767225600,"old_reaction":[],"new_reaction":[{"type":"emoji","emoji":"👍"},{"type":"custom_emoji","custom_emoji_id":"90071992547409931234"}]}','2026-01-01 02:00:00+02');
-- Same unique event identity even with reordered object keys and changed
-- old/raw payload. PG JSONB dedup skips id allocation 2.
INSERT INTO public.telegram_message_reactions(chat_id,message_id,user_id,old_reactions,new_reactions,raw_json,event_at)
VALUES(-1004242,101,7002,'[{"type":"paid"}]','[{"emoji":"👍","type":"emoji"},{"type":"custom_emoji","custom_emoji_id":"90071992547409931234"}]',
 '{"fixture":"duplicate"}','2026-01-01 00:00:00+00') ON CONFLICT DO NOTHING;
-- Distinct signed actor-chat identity, same timestamp and same reactions.
INSERT INTO public.telegram_message_reactions(chat_id,message_id,actor_chat_id,old_reactions,new_reactions,raw_json,event_at)
VALUES(-1004242,101,-1007777,'[]','[{"type":"emoji","emoji":"👍"},{"type":"custom_emoji","custom_emoji_id":"90071992547409931234"}]',
 '{"chat":{"id":-1004242,"type":"supergroup"},"message_id":101,"actor_chat":{"id":-1007777,"type":"channel"},"date":1767225600,"old_reaction":[],"new_reaction":[{"type":"emoji","emoji":"👍"},{"type":"custom_emoji","custom_emoji_id":"90071992547409931234"}]}','2026-01-01 00:00:00+00');
-- Array order changes identity and must not be deduplicated.
INSERT INTO public.telegram_message_reactions(chat_id,message_id,user_id,old_reactions,new_reactions,raw_json,event_at)
VALUES(-1004242,101,7002,'[]','[{"type":"custom_emoji","custom_emoji_id":"90071992547409931234"},{"type":"emoji","emoji":"👍"}]',
 '{"chat":{"id":-1004242,"type":"supergroup"},"message_id":101,"user":{"id":7002,"is_bot":false,"first_name":"Demo"},"date":1767225600,"old_reaction":[],"new_reaction":[{"type":"custom_emoji","custom_emoji_id":"90071992547409931234"},{"type":"emoji","emoji":"👍"}]}','2026-01-01 00:00:00+00');
-- Historical source permits absent actor IDs. COALESCE maps NULL and zero
-- to the very same dedup identity. Preserve the row, don't invent XOR rules.
INSERT INTO public.telegram_message_reactions(chat_id,message_id,new_reactions,raw_json,event_at)
VALUES(-1004242,101,'[{"type":"paid"}]','{"fixture":"legacy actor absent"}','2026-01-01 00:00:00+00');
INSERT INTO public.telegram_message_reactions(chat_id,message_id,user_id,new_reactions,raw_json,event_at)
VALUES(-1004242,101,0,'[{"type":"paid"}]','{"fixture":"legacy zero duplicate"}','2026-01-01 00:00:00+00') ON CONFLICT DO NOTHING;
-- Deleted and rolled-back allocations must not be reused on cutover.
INSERT INTO public.telegram_message_reactions(chat_id,message_id,user_id,new_reactions,raw_json,event_at)
VALUES(-1004242,102,7002,'[{"type":"paid"}]','{"fixture":"deleted"}','2026-01-01 00:00:01+00');
DELETE FROM public.telegram_message_reactions WHERE message_id=102;
BEGIN;
INSERT INTO public.telegram_message_reactions(chat_id,message_id,user_id,new_reactions,raw_json,event_at)
VALUES(-1004242,103,7002,'[{"type":"paid"}]','{"fixture":"rolled back"}','2026-01-01 00:00:02+00');
ROLLBACK;

INSERT INTO public.telegram_message_reaction_counts(chat_id,message_id,reactions,total_count,raw_json,event_at)
VALUES(-1004242,101,'[{"total_count":2,"type":{"emoji":"👍","type":"emoji"}},{"type":{"type":"custom_emoji","custom_emoji_id":"90071992547409931234"},"total_count":3},{"type":{"type":"paid"},"total_count":5}]',10,
 '{"chat":{"id":-1004242,"type":"supergroup"},"message_id":101,"date":1767225600,"reactions":[{"type":{"type":"emoji","emoji":"👍"},"total_count":2},{"type":{"type":"custom_emoji","custom_emoji_id":"90071992547409931234"},"total_count":3},{"type":{"type":"paid"},"total_count":5}]}','2026-01-01 00:00:00+00'),
 (-1004242,102,'[]',0,'{"chat":{"id":-1004242,"type":"supergroup"},"message_id":102,"date":1767225601,"reactions":[]}','2026-01-01 00:00:01+00');


-- Unified fixture part: membership_source_fixture.sql
-- Draft synthetic membership rows, independent of final adapter SHA.
SET timezone='Europe/Helsinki';
INSERT INTO public.telegram_chat_member_events(chat_id,telegram_user_id,actor_user_id,old_status,new_status,invite_link,via_chat_folder_invite_link,raw_json,event_at,created_at)
VALUES(-1004242,7002,7001,'left','member','synthetic://invite',false,'{"fixture":"join"}','2026-01-01 02:00:00.123456+02','2026-01-01 02:01:00+02'),
 (-1004242,7002,7001,'left','member','synthetic://historical-duplicate',false,'{"fixture":"historical duplicate"}','2026-01-01 00:00:00.123456+00','2026-01-01 02:01:01+02'),
 (-1004242,7002,7003,'left','member',NULL,true,'{"fixture":"different actor"}','2026-01-01 02:00:00.123456+02','2026-01-01 02:01:02+02'),
 (-1004242,7002,NULL,'member','left',NULL,false,'{"fixture":"legacy null actor"}','2026-01-01 02:00:00.123457+02','2026-01-01 02:01:03+02');
-- Source dedup is a nonunique lookup predicate, not a SQL UNIQUE key.
-- Keep the physical legacy duplicate. Only a *new* identical actor/status/time
-- insert is skipped by source/native runtime predicate; do not rewrite history.
INSERT INTO public.telegram_chat_member_events(chat_id,telegram_user_id,actor_user_id,old_status,new_status,raw_json,event_at)
SELECT -1004242,7002,7001,'left','member','{}'::jsonb,'2026-01-01 00:00:00.123456+00'::timestamptz
WHERE NOT EXISTS (SELECT 1 FROM public.telegram_chat_member_events WHERE chat_id=-1004242 AND telegram_user_id=7002 AND actor_user_id=7001 AND old_status='left' AND new_status='member' AND event_at='2026-01-01 00:00:00.123456+00');
INSERT INTO public.telegram_chat_member_events(chat_id,telegram_user_id,actor_user_id,old_status,new_status,event_at) VALUES(-1004242,7002,7001,'member','left','2026-01-01 00:00:02+00');
DELETE FROM public.telegram_chat_member_events WHERE event_at='2026-01-01 00:00:02+00';
BEGIN;
INSERT INTO public.telegram_chat_member_events(chat_id,telegram_user_id,actor_user_id,old_status,new_status,event_at) VALUES(-1004242,7002,7001,'member','left','2026-01-01 00:00:03+00');
ROLLBACK;
INSERT INTO public.telegram_chat_member_snapshots(chat_id,telegram_user_id,status,is_admin,is_present,raw_json,observed_at)
VALUES(-1004242,7002,'left',false,false,'{"fixture":"snapshot left"}','2026-01-01 02:00:00.123457+02'),
 (-1004242,7001,'administrator',true,true,'{"fixture":"snapshot admin"}','2026-01-01 02:00:00+02');
-- Existing chat_users row comes from real-schema source_fixture.sql.
UPDATE public.telegram_chat_users SET member_status='left',is_present=false,member_observed_at='2026-01-01 02:00:00.123457+02',first_joined_at='2026-01-01 02:00:00.123456+02',last_joined_at='2026-01-01 02:00:00.123456+02',last_left_at='2026-01-01 02:00:00.123457+02' WHERE chat_id=-1004242 AND telegram_user_id=7002;


-- Unified fixture part: combined_archive_typed_pending_fixture.sql
-- Additional typed pending update for the independent native-only mock selector.
-- No Telegram call, actual dispatch, or message archive row during migration.
INSERT INTO public.telegram_update_inbox(bot_id,update_id,kind,payload,status,attempts,last_error,received_at,processed_at)
VALUES(123456,990001,'message','{"update_id":990001,"message":{"message_id":9901,"date":1767225700,"chat":{"id":-1004242,"type":"supergroup","title":"Synthetic"},"from":{"id":900111,"is_bot":false,"first_name":"Imported pending"},"text":"combined import pending runtime"}}','pending',0,NULL,'2026-01-01 00:01:40+00',NULL);


-- Unified fixture part: decision_source_fixture.sql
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


-- Unified fixture part: audit_action_source_fixture.sql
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


-- Unified fixture part: combined_decision_pre_label_fixture.sql
-- Source-only trigger oracle. No real challenge or external actions.
-- Initial source merge trigger uses max(first-message,Decision) and contact.
DO $$
BEGIN
 IF NOT EXISTS(SELECT 1 FROM telegram_new_user_profile_audits WHERE chat_id=-1004242 AND telegram_user_id=7001
   AND risk_decision_job_id=5 AND risk_score=97 AND risk_level='high') THEN
   RAISE EXCEPTION 'expected source merge trigger output absent';
 END IF;
END $$;
-- Next owner-normal label must revive only source recheck of this failed
-- synthetic challenge; no worker is ever started.
UPDATE telegram_risk_captcha_challenges SET status='failed' WHERE chat_id=-1004242 AND telegram_user_id=7001 AND decision_job_id=5;


-- Unified fixture part: spam_label_source_fixture.sql
-- Synthetic source labels only. No moderation actions.
SET timezone = 'Europe/Helsinki';
INSERT INTO spam_label_events(chat_id,telegram_user_id,label,subtype,source,reason,evidence,operator_telegram_user_id,created_at)
VALUES
(-1004242,7001,'spam','advertisement','owner_review','synthetic older spam','[{"exact":9007199254740993}]',901,'2026-01-01 02:00:00.123456+02'),
(-1004242,7001,'spam','advertisement','owner_manual','synthetic manual','[]',902,'2026-01-01 02:00:01.123456+02'),
(-1004242,7001,'not_spam','confirmed_normal','owner_review','synthetic later ham tie','[{"kind":"fixture"}]',903,'2026-01-01 02:00:01.123456+02'),
(-1004242,7002,'spam',NULL,'legacy_backfill','synthetic legacy','{"legacy":true}',NULL,'2026-01-01 02:00:02+02'),
(-1004243,7001,'spam','advertisement','system','synthetic other chat','[]',NULL,'2026-01-01 02:00:03+02'),
(-1004242,7003,'spam',NULL,'system','deleted reservation','[]',NULL,'2026-01-01 02:00:03+02');
DELETE FROM spam_label_events WHERE reason='deleted reservation';
BEGIN;
INSERT INTO spam_label_events(chat_id,telegram_user_id,label,source,reason) VALUES(-1004242,7003,'spam','system','rolled back reservation');
ROLLBACK;


-- Unified fixture part: combined_decision_extra_fixture.sql
-- Source-only combined migration closure for actual Decision generation.
SET timezone='UTC';
-- Source normal label inserted by spam_label_source_fixture has revoked
-- earlier Decision/contact metrics and scheduled challenge recheck.
DO $$
BEGIN
 IF NOT EXISTS(SELECT 1 FROM telegram_new_user_profile_audits WHERE chat_id=-1004242 AND telegram_user_id=7001
    AND risk_decision_job_id IS NULL AND risk_decision_score=0 AND risk_contact_score=0 AND risk_level='low') THEN
    RAISE EXCEPTION 'normal label did not revoke profile score';
 END IF;
 IF NOT EXISTS(SELECT 1 FROM telegram_risk_captcha_challenges WHERE chat_id=-1004242 AND telegram_user_id=7001
    AND decision_job_id=5 AND status='pending' AND setup_error_kind='decision_recheck') THEN
    RAISE EXCEPTION 'normal label did not schedule source challenge recheck';
 END IF;
END $$;

-- Existing actual source fixture user 7001 was a bot/admin. This separate
-- Decision artifact makes primary source a human nonadmin with a recent
-- authored message, preserving old join service 8d earlier.
-- Preserve poll and its dependent data without making the former
-- synthetic bot's old poll another authored contribution by primary human.
UPDATE telegram_messages SET user_id=7199,raw_json=jsonb_set(raw_json,'{from,id}','7199'::jsonb) WHERE chat_id=-1004242 AND message_id=101;
UPDATE telegram_user_profiles SET is_bot=false,username='fixturehuman' WHERE telegram_user_id=7001;
UPDATE telegram_chat_users SET first_seen_at='2026-01-01 00:00:00+00',last_seen_at='2026-01-01 00:00:00+00',
first_message_id=501,last_message_id=501,message_count=1,is_admin=false,is_present=true,member_status='member',
member_observed_at='2026-01-01 00:00:00+00' WHERE chat_id=-1004242 AND telegram_user_id=7001;
UPDATE telegram_chat_member_snapshots SET status='member',is_admin=false,is_present=true,raw_json='{"fixture":"human member"}',
observed_at='2026-01-01 00:00:00+00' WHERE chat_id=-1004242 AND telegram_user_id=7001;
INSERT INTO telegram_user_profiles(telegram_user_id,first_name,username,last_seen_at,updated_at,is_bot)
VALUES(7101,'Clean','clean_fixture','2026-01-01 00:00:00+00','2026-01-01 00:00:00+00',false),
(7102,'Ham','ham_fixture','2026-01-01 00:00:00+00','2026-01-01 00:00:00+00',false),
(7103,'Admin','admin_fixture','2026-01-01 00:00:00+00','2026-01-01 00:00:00+00',false),
(7104,'Bot','bot_fixture','2026-01-01 00:00:00+00','2026-01-01 00:00:00+00',true);
INSERT INTO telegram_chat_users(chat_id,telegram_user_id,first_seen_at,last_seen_at,first_message_id,last_message_id,message_count,is_admin,is_present,member_status,member_observed_at)
VALUES(-1004242,7101,'2026-01-01 00:00:00+00','2026-01-01 00:00:00+00',502,502,1,false,true,'member','2026-01-01 00:00:00+00'),
(-1004242,7102,'2026-01-01 00:00:00+00','2026-01-01 00:00:00+00',503,503,1,false,true,'member','2026-01-01 00:00:00+00'),
(-1004242,7103,'2026-01-01 00:00:00+00','2026-01-01 00:00:00+00',504,504,1,true,true,'administrator','2026-01-01 00:00:00+00'),
(-1004242,7104,'2026-01-01 00:00:00+00','2026-01-01 00:00:00+00',505,505,1,false,true,'member','2026-01-01 00:00:00+00');
INSERT INTO telegram_chat_member_snapshots(chat_id,telegram_user_id,status,is_admin,is_present,raw_json,observed_at)
VALUES(-1004242,7101,'member',false,true,'{}','2026-01-01 00:00:00+00'),
(-1004242,7102,'member',false,true,'{}','2026-01-01 00:00:00+00'),
(-1004242,7103,'administrator',true,true,'{}','2026-01-01 00:00:00+00'),
(-1004242,7104,'member',false,true,'{}','2026-01-01 00:00:00+00');
INSERT INTO telegram_messages(chat_id,message_id,user_id,text,raw_json,created_at,updated_at)
VALUES(-1004242,500,7001,NULL,'{"message_id":500,"date":1766534400,"chat":{"id":-1004242,"type":"supergroup","title":"Synthetic"},"from":{"id":7001,"is_bot":false,"first_name":"Demo"},"new_chat_members":[{"id":7001,"is_bot":false,"first_name":"Demo"}]}','2025-12-24 00:00:00+00','2025-12-24 00:00:00+00'),
(-1004242,501,7001,'synthetic authored contribution','{"message_id":501,"date":1767225600,"chat":{"id":-1004242,"type":"supergroup","title":"Synthetic"},"from":{"id":7001,"is_bot":false,"first_name":"Demo"},"text":"synthetic authored contribution"}','2026-01-01 00:00:00+00','2026-01-01 00:00:00+00'),
(-1004242,502,7101,'synthetic clean contribution','{"message_id":502,"date":1767225600,"chat":{"id":-1004242,"type":"supergroup","title":"Synthetic"},"from":{"id":7101,"is_bot":false,"first_name":"Clean"},"text":"synthetic clean contribution"}','2026-01-01 00:00:00+00','2026-01-01 00:00:00+00'),
(-1004242,503,7102,'synthetic ham contribution','{"message_id":503,"date":1767225600,"chat":{"id":-1004242,"type":"supergroup","title":"Synthetic"},"from":{"id":7102,"is_bot":false,"first_name":"Ham"},"text":"synthetic ham contribution"}','2026-01-01 00:00:00+00','2026-01-01 00:00:00+00'),
(-1004242,504,7103,'synthetic admin contribution','{"message_id":504,"date":1767225600,"chat":{"id":-1004242,"type":"supergroup","title":"Synthetic"},"from":{"id":7103,"is_bot":false,"first_name":"Admin"},"text":"synthetic admin contribution"}','2026-01-01 00:00:00+00','2026-01-01 00:00:00+00'),
(-1004242,505,7104,'synthetic bot contribution','{"message_id":505,"date":1767225600,"chat":{"id":-1004242,"type":"supergroup","title":"Synthetic"},"from":{"id":7104,"is_bot":true,"first_name":"Bot"},"text":"synthetic bot contribution"}','2026-01-01 00:00:00+00','2026-01-01 00:00:00+00'),
(-1004242,104,7002,'synthetic revocable source','{"message_id":104,"date":1767225600,"chat":{"id":-1004242,"type":"supergroup","title":"Synthetic"},"from":{"id":7002,"is_bot":false,"first_name":"Human"},"text":"synthetic revocable source"}','2026-01-01 00:00:00+00','2026-01-01 00:00:00+00');
-- Source edit trigger must distinguish unchanged input from a real revision.
UPDATE telegram_messages SET text=text,edited_at=edited_at WHERE chat_id=-1004242 AND message_id=104;
DO $$
BEGIN
 IF NOT EXISTS(SELECT 1 FROM telegram_new_user_profile_audits WHERE chat_id=-1004242 AND telegram_user_id=7002 AND risk_decision_job_id=4) THEN
   RAISE EXCEPTION 'unchanged source invalidated Decision';
 END IF;
END $$;
UPDATE telegram_messages SET text='synthetic revised source',edited_at='2026-01-01 00:00:03+00',updated_at='2026-01-01 00:00:03+00'
WHERE chat_id=-1004242 AND message_id=104;
DO $$
BEGIN
 IF NOT EXISTS(SELECT 1 FROM telegram_new_user_profile_audits WHERE chat_id=-1004242 AND telegram_user_id=7002 AND risk_decision_job_id IS NULL) THEN
    RAISE EXCEPTION 'changed source did not invalidate Decision';
 END IF;
END $$;

-- Previous label IDs 6/7 were deleted/rolled back; primary latest spam8
-- makes current generation source proof possible. The clean user has no
-- label or historical action; ham/admin/bot negative subjects separate.
INSERT INTO spam_label_events(chat_id,telegram_user_id,label,subtype,source,reason,evidence,operator_telegram_user_id,created_at)
VALUES(-1004242,7001,'spam','advertisement','owner_manual','synthetic primary label','[]',902,'2026-01-01 00:00:05+00'),
(-1004242,7102,'not_spam','confirmed_normal','owner_review','synthetic ham veto','[]',903,'2026-01-01 00:00:05+00');


-- Unified fixture part: moderation_reports_source_fixture.sql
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


-- Unified fixture part: combined_decision_avatar_review_source_fixture.sql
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


-- Unified fixture part: derived_source_fixture.sql
-- Actual migrated schema; synthetic chat/message and job states only.
SET timezone = 'Europe/Helsinki';
INSERT INTO telegram_messages(chat_id,message_id,user_id,text,raw_json,created_at,updated_at,has_links)
VALUES (-1004242,201,7001,'see this', '{"message_id":201,"date":1767225600,"chat":{"id":-1004242,"type":"supergroup","title":"Synthetic"},"from":{"id":7001,"is_bot":false,"first_name":"Demo"},"text":"see this","entities":[{"type":"text_link","offset":4,"length":4,"url":"https://example.invalid/path"}]}','2026-01-01 02:00:00.123456+02','2026-01-01 02:00:00.123457+02',true),
(-1004242,202,7002,'old link','{"text":"old link"}','2026-01-01 02:00:01+02','2026-01-01 02:00:01+02',true),
(-1004242,203,7002,'synthetic pending','{}','2026-01-01 02:00:02+02','2026-01-01 02:00:02+02',false),
(-1004242,204,7002,'deleted reservation','{}','2026-01-01 02:00:03+02','2026-01-01 02:00:03+02',false);
DELETE FROM telegram_messages WHERE chat_id=-1004242 AND message_id=204;
BEGIN;
INSERT INTO telegram_messages(chat_id,message_id,user_id,text) VALUES(-1004242,205,7002,'rolled back reservation');
ROLLBACK;

INSERT INTO telegram_message_url_evidence(chat_id,message_id,parser_version,item_index,kind,source,target_sha256,host,display_hint,privacy_sensitive,created_at,qr_relation)
VALUES (-1004242,201,2,0,'url','telegram_entity',repeat('a',64),'example.invalid','example.invalid',false,'2026-01-01 02:00:00.123456+02',NULL),
(-1004242,201,2,0,'url','qr',repeat('b',64),'example.invalid','example.invalid',true,'2026-01-01 02:00:00.123457+02','external'),
(-1004242,202,2,0,'url','visible_text',repeat('c',64),'example.invalid','example.invalid',false,'2026-01-01 02:00:01+02',NULL);
INSERT INTO telegram_message_url_evidence_runs(chat_id,message_id,parser_version,source_fingerprint,target_count,processed_at)
VALUES(-1004242,201,2,repeat('d',64),2,'2026-01-01 02:00:00.123457+02'),(-1004242,202,2,repeat('e',64),1,'2026-01-01 02:00:01+02');

INSERT INTO telegram_qr_scan_jobs(chat_id,message_id,file_id,file_unique_id,status,attempts,lease_generation,lease_expires_at,retry_at,created_at,updated_at,reference_count)
VALUES(-1004242,202,'old-qr','old-unique','leased',2,7,'2026-01-01 02:10:00+02','2026-01-01 02:00:01+02','2026-01-01 02:00:01+02','2026-01-01 02:00:01+02',0),
(-1004242,201,'done-qr','done-unique','succeeded',1,1,NULL,'2026-01-01 02:00:00+02','2026-01-01 02:00:00+02','2026-01-01 02:00:00+02',1),
(-1004242,203,'wait-qr','wait-unique','pending',0,0,NULL,'2026-01-01 02:00:02+02','2026-01-01 02:00:02+02','2026-01-01 02:00:02+02',0);
INSERT INTO telegram_qr_scan_jobs(chat_id,message_id,file_id,file_unique_id) VALUES (-1004242,203,'deleted-reservation','deleted-reservation');
DELETE FROM telegram_qr_scan_jobs WHERE file_unique_id='deleted-reservation';
BEGIN;
INSERT INTO telegram_qr_scan_jobs(chat_id,message_id,file_id,file_unique_id) VALUES (-1004242,203,'rolled-back-reservation','rolled-back-reservation');
ROLLBACK;

INSERT INTO telegram_message_embeddings(chat_id,message_id,embedding,embedding_model,status,attempts,next_attempt_at,created_at,updated_at)
VALUES(-1004242,201,array_fill(0.125::real,ARRAY[312])::vector(312),'synthetic-312','ready',1,'2026-01-01 02:00:00+02','2026-01-01 02:00:00+02','2026-01-01 02:00:00+02'),
(-1004242,203,NULL,NULL,'ignored',0,'2026-01-01 02:00:02+02','2026-01-01 02:00:02+02','2026-01-01 02:00:02+02');
INSERT INTO telegram_message_embeddings_gemma(chat_id,message_id,embedding,embedding_model,status,attempts,next_attempt_at,created_at,updated_at)
VALUES(-1004242,201,array_fill(0.1234::real,ARRAY[768])::halfvec(768),'synthetic-half768','ready',1,'2026-01-01 02:00:00+02','2026-01-01 02:00:00+02','2026-01-01 02:00:00+02');
INSERT INTO telegram_message_embeddings_gemma2(chat_id,message_id,embedding,embedding_model,status,attempts,next_attempt_at,processing_started_at,lease_expires_at,created_at,updated_at,lease_reclaim_count)
VALUES(-1004242,201,array_fill(-0.25::real,ARRAY[512])::vector(512),'synthetic-512','ready',1,'2026-01-01 02:00:00+02',NULL,NULL,'2026-01-01 02:00:00+02','2026-01-01 02:00:00+02',0),
(-1004242,202,NULL,NULL,'processing',3,'2026-01-01 02:00:01+02','2026-01-01 02:00:01+02','2026-01-01 02:10:00+02','2026-01-01 02:00:01+02','2026-01-01 02:00:01+02',1),
(-1004242,203,NULL,NULL,'retry_wait',2,'2026-01-01 02:00:02+02',NULL,NULL,'2026-01-01 02:00:02+02','2026-01-01 02:00:02+02',1);
INSERT INTO sticker_message_embeddings(chat_id,telegram_user_id,message_id,sticker_file_unique_id,sticker_file_id,pack_name,embedding,embedding_model,status,attempts,next_attempt_at,created_at,updated_at)
VALUES(-1004242,7001,201,'ready-sticker','fixture-sticker','synthetic',array_fill(0.5::real,ARRAY[512])::vector(512),'synthetic-512','ready',1,'2026-01-01 02:00:00+02','2026-01-01 02:00:00+02','2026-01-01 02:00:00+02'),
(-1004242,7002,203,'pending-sticker','fixture-sticker-2',NULL,NULL,NULL,'pending',0,'2026-01-01 02:00:02+02','2026-01-01 02:00:02+02','2026-01-01 02:00:02+02');

-- Replay the storage effects of a different-media, link-free newer edit
-- (source SQL predicates in db/telegram.rs::store_revision_effects and
-- db/url_evidence.rs::supersede_qr_scan_jobs_on). Not an application hook test.
BEGIN;
UPDATE telegram_messages SET text='link removed',raw_json='{"text":"link removed","edit_date":1767225603}',edited_at='2026-01-01 02:00:03+02',edit_count=1,has_links=false,updated_at='2026-01-01 02:00:03+02' WHERE chat_id=-1004242 AND message_id=202;
UPDATE telegram_qr_scan_jobs SET status='failed',error_kind='message_media_superseded',lease_generation=lease_generation+1,lease_expires_at=NULL,updated_at='2026-01-01 02:00:03+02' WHERE chat_id=-1004242 AND message_id=202 AND status IN ('pending','leased');
DELETE FROM telegram_message_embeddings_gemma2 WHERE chat_id=-1004242 AND message_id=202;
DELETE FROM telegram_message_url_evidence WHERE chat_id=-1004242 AND message_id=202 AND parser_version<=2;
UPDATE telegram_message_url_evidence_runs SET source_fingerprint=repeat('f',64),target_count=0,processed_at='2026-01-01 02:00:03+02' WHERE chat_id=-1004242 AND message_id=202 AND parser_version=2;
COMMIT;

INSERT INTO telegram_linked_chat_cache(source_channel_id,linked_chat_id,observed_at,checked_at)
VALUES(-1005555,-1004242,'2026-01-01 02:00:00+02','2026-01-01 02:00:01+02'),(-1005556,NULL,'2026-01-01 02:00:00+02','2026-01-01 02:00:01+02');
INSERT INTO telegram_url_shadow_observations(chat_id,telegram_user_id,source_fingerprint,observed_at,shadow_score,evidence)
VALUES(-1004242,7001,repeat('a',64),'2026-01-01 02:00:01+02',2,'{"kind":"synthetic","exact":9007199254740993}');
INSERT INTO telegram_url_shadow_refresh_jobs(instance_id,chat_id,telegram_user_id,evidence_revision,status,attempts,lease_generation,lease_expires_at,retry_at,error_kind,created_at,updated_at)
VALUES('fixture-a',-1004242,7001,repeat('a',64),'completed',1,1,NULL,'2026-01-01 02:00:01+02',NULL,'2026-01-01 02:00:01+02','2026-01-01 02:00:02+02'),
('fixture-a',-1004242,7001,repeat('b',64),'leased',2,5,'2026-01-01 02:10:00+02','2026-01-01 02:00:03+02',NULL,'2026-01-01 02:00:03+02','2026-01-01 02:00:04+02'),
('fixture-b',-1004242,7001,repeat('b',64),'pending',0,0,NULL,'2026-01-01 02:00:03+02',NULL,'2026-01-01 02:00:03+02','2026-01-01 02:00:03+02');
INSERT INTO telegram_url_shadow_refresh_jobs(instance_id,chat_id,telegram_user_id,evidence_revision) VALUES('deleted-reservation',-1004242,7001,repeat('c',64));
DELETE FROM telegram_url_shadow_refresh_jobs WHERE instance_id='deleted-reservation';
BEGIN;
INSERT INTO telegram_url_shadow_refresh_jobs(instance_id,chat_id,telegram_user_id,evidence_revision) VALUES('rolled-back-reservation',-1004242,7001,repeat('c',64));
ROLLBACK;


-- Unified fixture part: voice_source_fixture.sql
-- No credentials, real files, ASR or outbound sends. Preserve recorded
-- uncertainty and stale/active leases exactly; no synthetic worker execution.
SET timezone='Europe/Helsinki';
INSERT INTO public.voice_transcription_jobs(chat_id,message_id,user_id,file_id,media_kind,status,attempts,failure_count,created_at,updated_at,next_attempt_at,processing_started_at,lease_expires_at,error_kind,error,raw_transcript,segments_json,final_html,progress_message_id)
VALUES
(-1004242,101,7001,'synthetic-pending','voice','pending',0,0,'2026-01-01 02:00:00+02','2026-01-01 02:00:00+02','2026-01-01 02:00:00+02',NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL),
(-1004242,102,7001,'synthetic-processing','audio','processing',2,1,'2026-01-01 02:00:00.123456+02','2026-01-01 02:01:00+02','2026-01-01 02:00:00+02','2026-01-01 02:01:00+02','2026-01-01 02:04:00+02',NULL,NULL,NULL,NULL,NULL,1020),
(-1004242,103,7001,'synthetic-unknown','voice','delivery_unknown',1,0,'2026-01-01 02:00:00+02','2026-01-01 02:01:00+02','2026-01-01 02:00:00+02',NULL,NULL,'delivery_unknown','synthetic uncertain send','synthetic transcript','[{"text":"synthetic","start":0}]','<b>synthetic</b>',1030),
(-1004242,104,7001,'synthetic-sent','voice','sent',1,0,'2026-01-01 02:00:00+02','2026-01-01 02:01:00+02','2026-01-01 02:00:00+02',NULL,NULL,NULL,NULL,'synthetic transcript','[]','synthetic',1040),
(-1004242,105,7001,'synthetic-delivering-expired','video_note','delivering',3,2,'2026-01-01 02:00:00+02','2026-01-01 02:01:00+02','2026-01-01 02:00:00+02','2026-01-01 02:01:00+02','2026-01-01 02:02:00+02',NULL,NULL,'synthetic transcript','[]','synthetic',1050),
(-1004242,106,7001,'synthetic-delivering-active','audio','delivering',1,0,'2026-01-01 02:00:00+02','2026-01-01 02:01:00+02','2026-01-01 02:00:00+02','2026-01-01 02:01:00+02','2026-01-01 03:00:00+02',NULL,NULL,'synthetic transcript','[]','synthetic',1060),
(-1004242,107,NULL,'synthetic-retry','voice','retry_wait',2,2,'2026-01-01 02:00:00+02','2026-01-01 02:01:00+02','2026-01-01 03:00:00+02',NULL,NULL,'rate_limit','synthetic retry',NULL,NULL,NULL,NULL);
-- A collision and a rolled-back allocation both consume a PG sequence ID.
INSERT INTO public.voice_transcription_jobs(chat_id,message_id,file_id,media_kind) VALUES(-1004242,101,'duplicate','voice') ON CONFLICT DO NOTHING;
INSERT INTO public.voice_transcription_jobs(chat_id,message_id,file_id,media_kind) VALUES(-1004242,108,'deleted','voice');
DELETE FROM public.voice_transcription_jobs WHERE message_id=108;
BEGIN;
INSERT INTO public.voice_transcription_jobs(chat_id,message_id,file_id,media_kind) VALUES(-1004242,109,'rollback','voice');
ROLLBACK;


-- Unified fixture part: migrations/20261222170000_voice_preview_delivery_fence.sql
-- Upgrade requires all legacy voice workers stopped. A historical active
-- job without a saved addressable preview might already have sent it.
-- Never infer non-delivery from the absence of the message ID.
alter table public.voice_transcription_jobs
    drop constraint if exists voice_transcription_jobs_status_check;
alter table public.voice_transcription_jobs
    add constraint voice_transcription_jobs_status_check
    check (status in (
        'pending', 'retry_wait', 'processing', 'preview_sending',
        'downloading', 'transcribing', 'cleaning', 'delivering',
        'delivery_unknown', 'sent', 'failed', 'skipped'
    ));
update public.voice_transcription_jobs
set status = 'delivery_unknown',
    error_kind = 'legacy_preview_delivery_unknown',
    error = 'pre-upgrade voice preview delivery cannot be determined',
    processing_started_at = null, lease_expires_at = null, updated_at = now()
where status in ('pending','retry_wait','processing','downloading','transcribing','cleaning','delivering')
  and ((progress_message_id is not null and progress_message_id <= 0)
       or (progress_message_id is null and
           (status <> 'pending' or attempts > 0)));
drop index if exists public.voice_transcription_jobs_delivery_lease_idx;
create index voice_transcription_jobs_delivery_lease_idx
    on public.voice_transcription_jobs (lease_expires_at, id)
    where status in ('delivering','preview_sending');


-- Unified fixture part: manual_moderation_source_fixture.sql
-- Actual source schema synthetic manual moderation states.
-- No Telegram action, handler, provider or reconciliation is executed.
SET timezone='Europe/Helsinki';
INSERT INTO public.manual_moderation_batches(chat_id,actor_user_id,source_message_id,command,request_json,status,created_at,updated_at,processing_lease_expires_at)
VALUES(-1004242,7001,101,'warn','{}','completed','2026-01-01 02:00:00+02','2026-01-01 02:01:00+02',NULL),
 (-1004242,7001,102,'warn','{}','unknown','2026-01-01 02:00:00+02','2026-01-01 02:01:00+02',NULL),
 (-1004242,7001,103,'ban','{}','running','2026-01-01 02:00:00+02','2026-01-01 02:01:00+02','2026-01-01 03:00:00+02'),
 (-1004242,7001,104,'warn','{}','prepared','2026-01-01 02:00:00+02','2026-01-01 02:01:00+02',NULL),
 (-1004242,7001,105,'mute','{}','accepted','2026-01-01 02:00:00+02','2026-01-01 02:01:00+02',NULL);
INSERT INTO public.manual_moderation_actions(batch_id,chat_id,target_user_id,actor_user_id,action,reason,status,created_at,expires_at,processing_lease_expires_at,automatic)
VALUES(1,-1004242,7002,7001,'warn','synthetic old','superseded','2026-01-01 02:00:00.123456+02','2026-01-02 02:00:00+02',NULL,false),
 (2,-1004242,7002,7001,'warn','synthetic newer','revoked','2026-01-01 02:01:00+02','2026-01-02 02:00:00+02',NULL,false),
 (2,-1004242,7003,7001,'mute','synthetic recorded uncertainty','unknown','2026-01-01 02:00:00+02','2026-01-02 02:00:00+02',NULL,false),
 (3,-1004242,7004,7001,'ban','synthetic active lease','processing','2026-01-01 02:00:00+02',NULL,'2026-01-01 03:00:00+02',false),
 (3,-1004242,7005,7001,'auto_mute','synthetic applied','applied','2026-01-01 02:00:00+02','2026-01-02 02:00:00+02',NULL,true),
 (4,-1004242,7006,7001,'warn','synthetic failed self-link','failed','2026-01-01 02:00:00+02',NULL,NULL,false),
 (5,-1004242,7007,7001,'mute','synthetic pending','pending','2026-01-01 02:00:00+02',NULL,NULL,false);
-- Source schema permits logical legacy cycles and self-reference. These
-- synthetic rows prove the migration must preserve rather than invent a DAG.
UPDATE public.manual_moderation_actions SET supersedes_action_id=2 WHERE id=1;
UPDATE public.manual_moderation_actions SET supersedes_action_id=1 WHERE id=2;
UPDATE public.manual_moderation_actions SET supersedes_action_id=6 WHERE id=6;
INSERT INTO public.manual_moderation_events(batch_id,action_id,chat_id,target_user_id,actor_user_id,event,reason,details,created_at)
VALUES(1,1,-1004242,7002,7001,'superseded','synthetic','legacy chain','2026-01-01 02:01:00+02'),
 (2,3,-1004242,7003,7001,'unknown','synthetic','recorded uncertain result','2026-01-01 02:01:00+02'),
 (3,5,-1004242,7005,7001,'applied','synthetic','recorded result','2026-01-01 02:01:00+02'),
 (4,NULL,-1004242,NULL,7001,'undo_skipped','synthetic','no action id','2026-01-01 02:01:00+02');
INSERT INTO public.manual_moderation_operations(batch_id,action_id,chat_id,target_user_id,actor_user_id,operation_kind,status,lease_expires_at,details,created_at,updated_at)
VALUES(2,3,-1004242,7003,7001,'apply','unknown',NULL,'recorded uncertainty','2026-01-01 02:00:00+02','2026-01-01 02:01:00+02'),
 (3,4,-1004242,7004,7001,'apply','processing','2026-01-01 03:00:00+02',NULL,'2026-01-01 02:00:00+02','2026-01-01 02:01:00+02'),
 (3,5,-1004242,7005,7001,'apply','succeeded',NULL,'recorded applied','2026-01-01 02:00:00+02','2026-01-01 02:01:00+02'),
 (5,7,-1004242,7007,7001,'apply','pending',NULL,NULL,'2026-01-01 02:00:00+02','2026-01-01 02:01:00+02');
INSERT INTO public.manual_sender_chat_operations(chat_id,command_message_id,sender_chat_id,actor_user_id,action,reason,status,created_at,completed_at,reconciled_at,reconciled_by,resolution,reconciliation_note)
VALUES(-1004242,201,-1005252,7001,'ban','synthetic started','started','2026-01-01 02:00:00+02',NULL,NULL,NULL,NULL,NULL),
 (-1004242,202,-1005253,7001,'unban','synthetic unresolved','unknown','2026-01-01 02:00:00+02',NULL,NULL,NULL,NULL,NULL),
 (-1004242,203,-1005254,7001,'ban','synthetic applied','succeeded','2026-01-01 02:00:00+02','2026-01-01 02:01:00+02','2026-01-01 02:01:00+02',7001,'applied','recorded reconciliation'),
 (-1004242,204,-1005255,7001,'unban','synthetic failed','failed','2026-01-01 02:00:00+02','2026-01-01 02:01:00+02','2026-01-01 02:01:00+02',7001,'not_applied','recorded reconciliation');
-- Committed deleted allocations and rolled-back allocations for all five IDs.
INSERT INTO public.manual_moderation_batches(chat_id,actor_user_id,source_message_id,command) VALUES(-1004242,7001,106,'deleted');
DELETE FROM public.manual_moderation_batches WHERE source_message_id=106;
BEGIN;
INSERT INTO public.manual_moderation_batches(chat_id,actor_user_id,source_message_id,command) VALUES(-1004242,7001,107,'rollback');
ROLLBACK;
INSERT INTO public.manual_moderation_actions(batch_id,chat_id,target_user_id,actor_user_id,action,status,reason) VALUES(5,-1004242,7010,7001,'warn','failed','deleted');
DELETE FROM public.manual_moderation_actions WHERE reason='deleted';
BEGIN;
INSERT INTO public.manual_moderation_actions(batch_id,chat_id,target_user_id,actor_user_id,action,status,reason) VALUES(5,-1004242,7011,7001,'warn','failed','rollback');
ROLLBACK;
INSERT INTO public.manual_moderation_events(batch_id,chat_id,actor_user_id,event,reason) VALUES(5,-1004242,7001,'failed','deleted');
DELETE FROM public.manual_moderation_events WHERE reason='deleted';
BEGIN;
INSERT INTO public.manual_moderation_events(batch_id,chat_id,actor_user_id,event,reason) VALUES(5,-1004242,7001,'failed','rollback');
ROLLBACK;
INSERT INTO public.manual_moderation_operations(batch_id,action_id,chat_id,target_user_id,actor_user_id,operation_kind,status,details) VALUES(5,7,-1004242,7007,7001,'legacy','failed','deleted');
DELETE FROM public.manual_moderation_operations WHERE details='deleted';
BEGIN;
INSERT INTO public.manual_moderation_operations(batch_id,action_id,chat_id,target_user_id,actor_user_id,operation_kind,status,details) VALUES(5,7,-1004242,7007,7001,'legacy','failed','rollback');
ROLLBACK;
INSERT INTO public.manual_sender_chat_operations(chat_id,command_message_id,sender_chat_id,actor_user_id,action,status) VALUES(-1004242,205,-1005256,7001,'ban','failed');
DELETE FROM public.manual_sender_chat_operations WHERE command_message_id=205;
BEGIN;
INSERT INTO public.manual_sender_chat_operations(chat_id,command_message_id,sender_chat_id,actor_user_id,action,status) VALUES(-1004242,206,-1005257,7001,'unban','failed');
ROLLBACK;


-- Unified fixture part: first_comment_source_fixture.sql
-- Actual source schema; entirely synthetic state. Nothing is sent or claimed.
SET timezone='Europe/Helsinki';
INSERT INTO public.post_comment_jobs(discussion_chat_id,discussion_message_id,source_channel_id,source_message_id,cleaned_post_text,
 status,attempts,lease_reclaim_count,operator_retry_only,created_at,updated_at,next_attempt_at,processing_started_at,lease_expires_at,sending_started_at,sent_at,bot_comment_message_id,error_kind,error)
SELECT -1004244,msg,-1005254,1000+msg,format('synthetic post %s',msg),status,attempts,reclaims,op,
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
VALUES(-1004244,101,-1005254,1101,'duplicate') ON CONFLICT DO NOTHING;
INSERT INTO public.post_comment_jobs(discussion_chat_id,discussion_message_id,source_channel_id,source_message_id,cleaned_post_text)
VALUES(-1004244,114,-1005254,1114,'deleted');
DELETE FROM public.post_comment_jobs WHERE discussion_message_id=114;
BEGIN;
INSERT INTO public.post_comment_jobs(discussion_chat_id,discussion_message_id,source_channel_id,source_message_id,cleaned_post_text)
VALUES(-1004244,115,-1005254,1115,'rolled back');
ROLLBACK;

INSERT INTO public.post_comment_job_operator_audit(post_comment_job_id,action,actor,reason,previous_status,resulting_status,created_at)
VALUES(10,'mark_delivered','синтетический оператор','подтверждена условная доставка','delivery_unknown','sent','2026-01-01 02:01:00+02'),
 (11,'mark_failed','synthetic','manual resolution fixture','delivery_unknown','failed','2026-01-01 02:01:00+02'),
 (12,'retry','synthetic','authorized retry fixture','delivery_unknown','processing','2026-01-01 02:00:00+02'),
 (13,'retry','synthetic','authorized retry fixture','delivery_unknown','processing','2026-01-01 02:00:00+02'),
 (14,'retry','synthetic','authorized retry fixture','delivery_unknown','processing','2026-01-01 02:00:00+02'),
 (14,'retry','operator-retry','recorded expiry fixture; never send','sending','delivery_unknown','2026-01-01 02:01:00+02');
INSERT INTO public.post_comment_job_operator_audit(post_comment_job_id,action,actor,reason,previous_status,resulting_status)
VALUES(14,'retry','synthetic','deleted','sending','delivery_unknown');
DELETE FROM public.post_comment_job_operator_audit WHERE reason='deleted';
BEGIN;
INSERT INTO public.post_comment_job_operator_audit(post_comment_job_id,action,actor,reason,previous_status,resulting_status)
VALUES(14,'retry','synthetic','rolled back','sending','delivery_unknown');
ROLLBACK;

INSERT INTO public.llm_generations(post_comment_job_id,provider,model,prompt,image_used,response,final_html,created_at,attempts,used_search_result_id,used_chat_message_ids)
VALUES(3,'synthetic','synthetic','synthetic prompt',false,'recorded result',NULL,'2026-01-01 02:01:00+02','[{"attempt":1}]',NULL,ARRAY[101,-2147483648,2147483647]),
 (8,'synthetic','synthetic','synthetic prompt',true,'recorded result','<b>synthetic</b>','2026-01-01 02:01:00+02','[]',1,ARRAY[]::integer[]),
 (9,'synthetic','synthetic','synthetic prompt',false,'uncertain delivery payload','recorded only','2026-01-01 02:01:00+02','[]',NULL,ARRAY[107]),
 (10,'synthetic','synthetic','synthetic prompt',false,'sent payload','recorded sent','2026-01-01 02:01:00+02','[]',NULL,ARRAY[108]),
 (NULL,'synthetic','synthetic','independent generation one',false,NULL,NULL,'2026-01-01 02:01:00+02','[]',NULL,ARRAY[]::integer[]),
 (NULL,'synthetic','synthetic','independent generation two',false,NULL,NULL,'2026-01-01 02:01:00+02','[]',NULL,ARRAY[]::integer[]);
INSERT INTO public.llm_generations(post_comment_job_id,provider,model,prompt)
VALUES(3,'synthetic','synthetic','duplicate') ON CONFLICT DO NOTHING;
INSERT INTO public.llm_generations(provider,model,prompt) VALUES('synthetic','synthetic','deleted');
DELETE FROM public.llm_generations WHERE prompt='deleted';
BEGIN;
INSERT INTO public.llm_generations(provider,model,prompt) VALUES('synthetic','synthetic','rolled back');
ROLLBACK;

INSERT INTO public.post_history_entries(post_comment_job_id,source_channel_id,source_message_id,post_text,bot_comment,used_search_result,summary,entities,status,attempts,next_attempt_at,processing_started_at,embedding,embedding_model,created_at,updated_at,lease_expires_at,lease_reclaim_count,embedding_gemma2,embedding_gemma2_model)
VALUES(3,-1005254,1101,'synthetic','synthetic',NULL,NULL,ARRAY[]::text[],'pending',0,'2026-01-01 02:00:00+02',NULL,NULL,NULL,'2026-01-01 02:00:00+02','2026-01-01 02:01:00+02',NULL,0,NULL,NULL),
 (5,-1005254,1103,'synthetic','synthetic',NULL,NULL,ARRAY['entity'],'processing',2,'2026-01-01 02:00:00+02','2026-01-01 02:01:00+02',NULL,NULL,'2026-01-01 02:00:00+02','2026-01-01 02:01:00+02','2026-01-01 03:00:00+02',1,NULL,NULL),
 (11,-1005254,1109,'synthetic','synthetic',NULL,NULL,ARRAY[]::text[],'ignored',1,'2026-01-01 02:00:00+02',NULL,NULL,NULL,'2026-01-01 02:00:00+02','2026-01-01 02:01:00+02',NULL,0,NULL,NULL),
 (10,-1005254,1108,'synthetic','synthetic','{"fixture":9007199254740993}','summary',ARRAY['синтетика','ordered'],'ready',1,'2026-01-01 02:00:00+02',NULL,array_fill(0.125::real,ARRAY[312])::vector(312),'synthetic-312','2026-01-01 02:00:00+02','2026-01-01 02:01:00+02',NULL,0,array_fill(-0.25::real,ARRAY[512])::vector(512),'synthetic-512'),
 (15,-1005254,1113,'synthetic','synthetic',NULL,'second summary',ARRAY[]::text[],'ready',1,'2026-01-01 02:00:00+02',NULL,NULL,NULL,'2026-01-01 02:00:00+02','2026-01-01 02:01:00+02',NULL,0,array_fill(0.5::real,ARRAY[512])::vector(512),'synthetic-512'),
 (4,-1005254,1102,'synthetic','synthetic',NULL,NULL,ARRAY[]::text[],'retry',2,'2026-01-01 02:20:00+02',NULL,NULL,NULL,'2026-01-01 02:00:00+02','2026-01-01 02:01:00+02',NULL,1,NULL,NULL),
 (6,-1005254,1104,'synthetic','synthetic',NULL,NULL,ARRAY[]::text[],'failed',4,'2026-01-01 02:00:00+02',NULL,NULL,NULL,'2026-01-01 02:00:00+02','2026-01-01 02:01:00+02',NULL,1,NULL,NULL);
INSERT INTO public.post_history_entries(post_comment_job_id,source_channel_id,source_message_id,post_text,bot_comment)
VALUES(3,-1005254,1101,'duplicate','duplicate') ON CONFLICT DO NOTHING;
INSERT INTO public.post_history_entries(post_comment_job_id,source_channel_id,source_message_id,post_text,bot_comment)
VALUES(7,-1005254,1105,'deleted','deleted');
DELETE FROM public.post_history_entries WHERE post_text='deleted';
BEGIN;
INSERT INTO public.post_history_entries(post_comment_job_id,source_channel_id,source_message_id,post_text,bot_comment)
VALUES(8,-1005254,1106,'rolled back','rolled back');
ROLLBACK;


-- Unified fixture part: research_storage_source_fixture.sql
-- Source research storage facts only, after exact first-comment fixture.
SET timezone='Europe/Helsinki';
INSERT INTO search_runs(post_comment_job_id,status,skipped_reason,latency_ms,queries,results,created_at)
VALUES(3,'completed',NULL,42,'["synthetic query"]','[{"exact":9007199254740993}]','2026-01-01 02:01:00+02'),
(3,'skipped','synthetic skip',0,'[]','[]','2026-01-01 02:01:01+02'),
(10,'completed',NULL,10,'[]','[]','2026-01-01 02:01:02+02');
INSERT INTO search_runs(post_comment_job_id,status) VALUES(3,'deleted reservation');
DELETE FROM search_runs WHERE status='deleted reservation';
BEGIN;INSERT INTO search_runs(post_comment_job_id,status) VALUES(3,'rolled back reservation');ROLLBACK;
INSERT INTO chat_research_runs(post_comment_job_id,plan,retrieval_candidates,expanded_contexts,used_chat_message_ids,evidence_rejection_reason,created_at,updated_at)
VALUES(3,'{"kind":"synthetic"}','[{"candidate":"fixture"}]','[{"context":"fixture"}]',ARRAY[101,-2147483648,2147483647],NULL,'2026-01-01 02:01:00+02','2026-01-01 02:01:01+02'),
(10,'{}','[]','[]',ARRAY[]::integer[],'synthetic no evidence','2026-01-01 02:01:01+02','2026-01-01 02:01:02+02'),
(NULL,NULL,'[]','[]',ARRAY[]::integer[],'independent fixture 1','2026-01-01 02:01:01+02','2026-01-01 02:01:01+02'),
(NULL,NULL,'[]','[]',ARRAY[102],'independent fixture 2','2026-01-01 02:01:01+02','2026-01-01 02:01:01+02');
INSERT INTO chat_research_runs(post_comment_job_id,evidence_rejection_reason) VALUES(NULL,'deleted reservation');
DELETE FROM chat_research_runs WHERE evidence_rejection_reason='deleted reservation';
BEGIN;INSERT INTO chat_research_runs(post_comment_job_id,evidence_rejection_reason) VALUES(NULL,'rolled back reservation');ROLLBACK;


-- Unified fixture part: ask_storage_source_fixture.sql
SET timezone='Europe/Helsinki';
INSERT INTO ask_conversation_memory(instance_id,profile_key,chat_id,thread_root_message_id,participant_user_id,command_message_id,reply_to_message_id,user_text,assistant_text,source_message_ids,source_urls,created_at,expires_at)
VALUES
('fixture-a','profile-a',-1004242,0,7001,101,NULL,'synthetic question','synthetic answer','[97,98]','["https://example.invalid/fixture"]','2026-01-01 02:00:00.123456+02','2026-01-03 02:00:00+02'),
('fixture-a','profile-a',-1004242,0,7001,102,101,'follow up','synthetic answer 2','[]','[]','2026-01-01 02:00:01+02','2026-01-03 02:00:01+02'),
('fixture-a','profile-b',-1004242,0,7001,101,NULL,'other profile','separate scope','[]','[]','2026-01-01 02:00:00+02','2026-01-03 02:00:00+02'),
('fixture-a','profile-a',-1004242,77,7002,101,NULL,'other thread and participant','separate scope','[]','[]','2026-01-01 02:00:00+02','2026-01-03 02:00:00+02'),
('fixture-b','profile-a',-1004242,0,7001,101,NULL,'other instance','expired historical scope','[]','[]','2025-12-29 02:00:00+02','2025-12-30 02:00:00+02');
INSERT INTO ask_conversation_memory_epochs(instance_id,profile_key,chat_id,thread_root_message_id,participant_user_id,epoch,updated_at)
VALUES('fixture-a','profile-a',-1004242,0,7001,3,'2026-01-01 02:00:00+02'),
('fixture-a','forgotten-profile',-1004242,0,7001,4,'2026-01-01 02:00:00+02'),
('fixture-a','profile-a',-1004242,77,7002,1,'2026-01-01 02:00:00+02');
INSERT INTO ask_gateway_invocations(instance_id,chat_id,message_id,claim_token,lease_until,completed_at,created_at)
VALUES
('fixture-a',-1004242,101,'00000000-0000-0000-0000-000000000101','2026-01-01 02:10:00+02',NULL,'2026-01-01 02:00:00+02'),
('fixture-a',-1004242,102,'00000000-0000-0000-0000-000000000102','2025-12-31 02:10:00+02',NULL,'2025-12-31 02:00:00+02'),
('fixture-a',-1004242,103,'00000000-0000-0000-0000-000000000103','2026-01-01 02:10:00+02','2026-01-01 02:00:05+02','2026-01-01 02:00:00+02'),
('fixture-b',-1004242,101,'00000000-0000-0000-0000-000000000104','2026-01-01 02:10:00+02',NULL,'2026-01-01 02:00:00+02');
INSERT INTO ask_runs(chat_id,command_message_id,requester_user_id,question,reply_to_message_id,provider,model,status,error_kind,step_count,tool_call_count,answer_markdown,created_at,completed_at,render_captured_now,render_dialect,render_version,render_timezone,renderer_revision,rendered_markdown,delivery_certainty,delivery_outcome)
VALUES
(-1004242,101,7001,'synthetic pending',NULL,'fixture','fixture','running',NULL,0,0,NULL,'2026-01-01 02:00:00+02',NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL),
(-1004242,102,7001,'synthetic uncertain delivered',101,'fixture','fixture','completed',NULL,2,2,'synthetic answer','2026-01-01 02:00:01+02','2026-01-01 02:00:02+02','2026-01-01 02:00:01+02','markdown','v1','UTC','fixture','synthetic rendered answer','unknown','delivery_unknown'),
(-1004243,103,7002,'synthetic rejected',NULL,'fixture','fixture','failed','fixture_failure',1,1,NULL,'2026-01-01 02:00:03+02','2026-01-01 02:00:04+02',NULL,NULL,NULL,NULL,NULL,NULL,'rejected','rejected');
INSERT INTO ask_runs(chat_id,command_message_id,requester_user_id,question,status) VALUES(-1004242,104,7001,'deleted reservation','running');
DELETE FROM ask_runs WHERE question='deleted reservation';
BEGIN;
INSERT INTO ask_runs(chat_id,command_message_id,requester_user_id,question,status) VALUES(-1004242,105,7001,'rolled back reservation','running');
ROLLBACK;
INSERT INTO ask_tool_calls(ask_run_id,step_number,tool_name,arguments,status,result_count,latency_ms,error_kind,created_at)
VALUES(2,1,'fixture_read','{"exact":9007199254740993,"subject":"synthetic"}','ok',2,5,NULL,'2026-01-01 02:00:01+02'),
(2,2,'fixture_empty','{}','ok',0,1,NULL,'2026-01-01 02:00:01.123456+02'),
(3,1,'fixture_failed','[]','error',NULL,10,'fixture_failure','2026-01-01 02:00:03+02');
INSERT INTO ask_tool_calls(ask_run_id,step_number,tool_name,status) VALUES(2,3,'deleted reservation','ok');
DELETE FROM ask_tool_calls WHERE tool_name='deleted reservation';
BEGIN;
INSERT INTO ask_tool_calls(ask_run_id,step_number,tool_name,status) VALUES(2,3,'rolled back reservation','ok');
ROLLBACK;
INSERT INTO telegram_chat_notes(chat_id,note,created_by_user_id,source_ask_run_id,status,created_at,retracted_at,retracted_by_user_id)
VALUES(-1004242,'synthetic active chat note',7001,2,'active','2026-01-01 02:00:02+02',NULL,NULL),
(-1004242,'synthetic retracted chat note',7001,2,'retracted','2026-01-01 02:00:02+02','2026-01-01 02:00:03+02',7002);
INSERT INTO telegram_chat_notes(chat_id,note,created_by_user_id) VALUES(-1004242,'deleted reservation',7001);
DELETE FROM telegram_chat_notes WHERE note='deleted reservation';
BEGIN;
INSERT INTO telegram_chat_notes(chat_id,note,created_by_user_id) VALUES(-1004242,'rolled back reservation',7001);
ROLLBACK;
INSERT INTO telegram_user_notes(chat_id,telegram_user_id,note,created_by_user_id,source_ask_run_id,status,created_at,retracted_at,retracted_by_user_id,source_message_ids)
VALUES(-1004242,7001,'synthetic active user note',7001,2,'active','2026-01-01 02:00:02+02',NULL,NULL,'[101,102]'),
(-1004242,7002,'synthetic retracted user note',7001,2,'retracted','2026-01-01 02:00:02+02','2026-01-01 02:00:03+02',7001,'[103]'),
(-1004243,7001,'synthetic other chat user note',7002,3,'active','2026-01-01 02:00:03+02',NULL,NULL,'[104]');
INSERT INTO telegram_user_notes(chat_id,telegram_user_id,note,created_by_user_id) VALUES(-1004242,7001,'deleted reservation',7001);
DELETE FROM telegram_user_notes WHERE note='deleted reservation';
BEGIN;
INSERT INTO telegram_user_notes(chat_id,telegram_user_id,note,created_by_user_id) VALUES(-1004242,7001,'rolled back reservation',7001);
ROLLBACK;


-- Unified fixture part: core_identity_source_fixture.sql
-- Synthetic settings/identity facts only. No configuration credentials or
-- actual user profile values, no public API calls.
SET timezone='Europe/Helsinki';
INSERT INTO bot_settings(key,value,updated_at)
VALUES('fixture.text','synthetic','2026-01-01 02:00:00.123456+02'),('fixture.json','{"opaque":9007199254740993}','2026-01-01 02:00:01+02');
INSERT INTO telegram_chats(telegram_chat_id,title,kind,created_at,updated_at)
VALUES(-1004242,'Synthetic','supergroup','2026-01-01 02:00:00+02','2026-01-01 02:00:00+02'),(-1004243,NULL,'channel','2026-01-01 02:00:01+02','2026-01-01 02:00:01+02');
INSERT INTO telegram_chats(telegram_chat_id,title,kind) VALUES(-1004244,'deleted reservation','group');
DELETE FROM telegram_chats WHERE telegram_chat_id=-1004244;
BEGIN;
INSERT INTO telegram_chats(telegram_chat_id,title,kind) VALUES(-1004245,'rolled back reservation','group');
ROLLBACK;
INSERT INTO telegram_users(telegram_user_id,username,first_name,last_name,is_admin,created_at,updated_at)
VALUES(7001,'fixtureuser','Fixture','One',false,'2026-01-01 02:00:00+02','2026-01-01 02:00:00+02'),
(7002,NULL,'Fixture',NULL,true,'2026-01-01 02:00:01+02','2026-01-01 02:00:01+02');
INSERT INTO telegram_users(telegram_user_id) VALUES(7003);
DELETE FROM telegram_users WHERE telegram_user_id=7003;
BEGIN;
INSERT INTO telegram_users(telegram_user_id) VALUES(7004);
ROLLBACK;
INSERT INTO telegram_profile_identity_observations(telegram_user_id,snapshot_key,username_normalized,display_name_normalized,profile_photo_file_unique_id,first_seen_at,last_seen_at)
VALUES(7001,'opaque-fixture-a','fixtureuser','fixture',NULL,'2026-01-01 02:00:00+02','2026-01-01 02:00:00+02'),
(7001,'opaque-fixture-b',NULL,'fixture alternate','synthetic-avatar','2026-01-01 02:00:01+02','2026-01-01 02:00:01+02');
-- Real upsert pattern advances sequence attempt without changing existing
-- observation public ID or first seen. Keep explicit source timestamps.
INSERT INTO telegram_profile_identity_observations(telegram_user_id,snapshot_key,first_seen_at,last_seen_at)
VALUES(7001,'opaque-fixture-a','2026-01-01 02:00:02+02','2026-01-01 02:00:02+02')
ON CONFLICT(telegram_user_id,snapshot_key) DO UPDATE SET last_seen_at=excluded.last_seen_at;
-- GENERATED BY DEFAULT permits a source-owned explicit public ID beyond
-- current sequence high-water. A future allocator must respect MAX as well.
INSERT INTO telegram_profile_identity_observations(telegram_user_id,snapshot_key,observation_id,first_seen_at,last_seen_at)
VALUES(7002,'opaque-fixture-explicit',50,'2026-01-01 02:00:01+02','2026-01-01 02:00:01+02');
INSERT INTO telegram_profile_identity_observations(telegram_user_id,snapshot_key) VALUES(7002,'deleted reservation');
DELETE FROM telegram_profile_identity_observations WHERE snapshot_key='deleted reservation';
BEGIN;
INSERT INTO telegram_profile_identity_observations(telegram_user_id,snapshot_key) VALUES(7002,'rolled back reservation');
ROLLBACK;
