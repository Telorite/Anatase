-- New selected synthetic Ask source (never change prior unified artifact).
-- Same actual source schema and independent coherent fixture graph.
SET timezone='UTC';
DELETE FROM telegram_update_inbox WHERE bot_id=123456 AND update_id=990001 AND status='pending';
INSERT INTO telegram_user_profiles(telegram_user_id,first_name,is_bot,last_seen_at,updated_at)
VALUES(700001,'Fixture',false,'2026-01-01 00:00:00+00','2026-01-01 00:00:00+00');
INSERT INTO telegram_messages(chat_id,message_id,user_id,text,raw_json,created_at,updated_at)
VALUES(-1002,700001,700001,'native ask orchid fixture','{"message_id":700001,"date":1767225600,"chat":{"id":-1002,"type":"supergroup","title":"Synthetic"},"from":{"id":700001,"is_bot":false,"first_name":"Fixture"},"text":"native ask orchid fixture"}','2026-01-01 00:00:00+00','2026-01-01 00:00:00+00'),
(-1003,700001,700001,'native ask orchid fixture foreign source never visible','{"message_id":700001,"date":1767225600,"chat":{"id":-1003,"type":"supergroup","title":"Foreign"},"from":{"id":700001,"is_bot":false,"first_name":"Fixture"},"text":"native ask orchid fixture foreign source never visible"}','2026-01-01 00:00:00+00','2026-01-01 00:00:00+00');
INSERT INTO telegram_chat_users(chat_id,telegram_user_id,first_seen_at,last_seen_at,first_message_id,last_message_id,message_count)
VALUES(-1002,700001,'2026-01-01 00:00:00+00','2026-01-01 00:00:00+00',700001,700001,1);
DO $$ BEGIN
 IF EXISTS(SELECT 1 FROM telegram_messages WHERE chat_id=-1002 AND message_id=700002)
    OR EXISTS(SELECT 1 FROM telegram_update_inbox WHERE bot_id=123456 AND status='pending')
 THEN RAISE EXCEPTION 'native Ask fixture source command/pending queue already present'; END IF;
END $$;
