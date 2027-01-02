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
