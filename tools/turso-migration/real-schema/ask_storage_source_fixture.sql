-- Actual migrated schema; synthetic conversation scopes and historical
-- records only. No user chats, credentials, LLM or network.
SET timezone='Europe/Helsinki';
INSERT INTO telegram_user_profiles(telegram_user_id,username,first_name,last_seen_at,updated_at,is_bot)
VALUES(7001,'ask_fixture','Ask fixture','2026-01-01 02:00:00+02','2026-01-01 02:00:01+02',false),
(7002,'ask_other','Ask other','2026-01-01 02:00:00+02','2026-01-01 02:00:01+02',false);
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
