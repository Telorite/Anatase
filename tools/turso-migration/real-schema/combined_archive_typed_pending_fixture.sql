-- Additional typed pending update for the independent native-only mock selector.
-- No Telegram call, actual dispatch, or message archive row during migration.
INSERT INTO public.telegram_update_inbox(bot_id,update_id,kind,payload,status,attempts,last_error,received_at,processed_at)
VALUES(123456,990001,'message','{"update_id":990001,"message":{"message_id":9901,"date":1767225700,"chat":{"id":-1004242,"type":"supergroup","title":"Synthetic"},"from":{"id":900111,"is_bot":false,"first_name":"Imported pending"},"text":"combined import pending runtime"}}','pending',0,NULL,'2026-01-01 00:01:40+00',NULL);
