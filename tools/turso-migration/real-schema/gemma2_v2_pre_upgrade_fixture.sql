-- Additional legacy processing row BEFORE exact incremental source upgrade.
-- Run after all six original QR19 source fixture fragments. No external actions.
SET timezone='Europe/Helsinki';
INSERT INTO telegram_messages(chat_id,message_id,user_id,text,raw_json,created_at,updated_at,has_photo)
VALUES(-1004242,207,7002,'synthetic legacy generation zero claim','{"message_id":207,"date":1767225603,"chat":{"id":-1004242,"type":"supergroup","title":"Synthetic"},"from":{"id":7002,"is_bot":false,"first_name":"Demo"},"text":"synthetic legacy generation zero claim"}','2026-01-01 02:00:03.123456+02','2026-01-01 02:00:03.123457+02',false);
INSERT INTO telegram_message_embeddings_gemma2(chat_id,message_id,status,attempts,next_attempt_at,processing_started_at,lease_expires_at,created_at,updated_at,lease_reclaim_count)
VALUES(-1004242,207,'processing',3,'2026-01-01 02:00:03+02','2026-01-01 02:00:03+02','2026-01-01 02:10:00+02','2026-01-01 02:00:03+02','2026-01-01 02:00:03+02',1);
-- Preserve rolledback historical message sequence floor > explicit retained row.
SELECT setval(pg_get_serial_sequence('telegram_messages','id'),GREATEST((SELECT last_value FROM telegram_messages_id_seq),(SELECT max(id) FROM telegram_messages),10),true);
