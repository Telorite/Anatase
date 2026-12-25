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
