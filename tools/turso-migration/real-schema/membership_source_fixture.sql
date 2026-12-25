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
