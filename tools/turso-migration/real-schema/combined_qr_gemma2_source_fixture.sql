-- Separate exact 19-table source closure, after combined17 fixture.
-- Preserve historical facts and explicit synthetic media candidate.
SET timezone='Europe/Helsinki';
INSERT INTO telegram_messages(chat_id,message_id,user_id,text,raw_json,created_at,updated_at,has_photo)
VALUES(-1004242,203,7002,'synthetic photo caption','{"message_id":203,"date":1767225602,"chat":{"id":-1004242,"type":"supergroup","title":"Synthetic"},"from":{"id":7002,"is_bot":false,"first_name":"Demo"},"photo":[{"file_id":"synthetic-photo-203","file_unique_id":"synthetic-photo-unique-203","width":128,"height":128}],"caption":"synthetic photo caption"}','2026-01-01 02:00:02.123456+02','2026-01-01 02:00:02.123457+02',true);

INSERT INTO telegram_qr_scan_jobs(chat_id,message_id,file_id,file_unique_id,status,attempts,lease_generation,lease_expires_at,retry_at,created_at,updated_at,reference_count)
VALUES(-1004242,202,'old-qr','old-unique','leased',2,7,'2026-01-01 02:10:00+02','2026-01-01 02:00:01+02','2026-01-01 02:00:01+02','2026-01-01 02:00:01+02',0),
(-1004242,201,'done-qr','done-unique','succeeded',1,1,NULL,'2026-01-01 02:00:00+02','2026-01-01 02:00:00+02','2026-01-01 02:00:00+02',1),
(-1004242,203,'synthetic-photo-203','synthetic-photo-unique-203','pending',0,0,NULL,'2026-01-01 02:00:02+02','2026-01-01 02:00:02+02','2026-01-01 02:00:02+02',0);
INSERT INTO telegram_qr_scan_jobs(chat_id,message_id,file_id,file_unique_id) VALUES (-1004242,203,'deleted-reservation','deleted-reservation');
DELETE FROM telegram_qr_scan_jobs WHERE file_unique_id='deleted-reservation';
BEGIN;
INSERT INTO telegram_qr_scan_jobs(chat_id,message_id,file_id,file_unique_id) VALUES (-1004242,203,'rolled-back-reservation','rolled-back-reservation');
ROLLBACK;
INSERT INTO telegram_message_embeddings_gemma2(chat_id,message_id,embedding,embedding_model,status,attempts,next_attempt_at,processing_started_at,lease_expires_at,created_at,updated_at,lease_reclaim_count)
VALUES(-1004242,201,array_fill(-0.25::real,ARRAY[512])::vector(512),'synthetic-512','ready',1,'2026-01-01 02:00:00+02',NULL,NULL,'2026-01-01 02:00:00+02','2026-01-01 02:00:00+02',0),
(-1004242,202,NULL,NULL,'processing',3,'2026-01-01 02:00:01+02','2026-01-01 02:00:01+02','2026-01-01 02:10:00+02','2026-01-01 02:00:01+02','2026-01-01 02:00:01+02',1),
(-1004242,203,NULL,NULL,'retry_wait',2,'2026-01-01 02:00:02+02',NULL,NULL,'2026-01-01 02:00:02+02','2026-01-01 02:00:02+02',1);
-- Persist already accepted edit outcomes for 202, not a live worker.
BEGIN;
UPDATE telegram_qr_scan_jobs SET status='failed',error_kind='message_media_superseded',lease_generation=lease_generation+1,lease_expires_at=NULL,updated_at='2026-01-01 02:00:03+02' WHERE chat_id=-1004242 AND message_id=202 AND status IN ('pending','leased');
DELETE FROM telegram_message_embeddings_gemma2 WHERE chat_id=-1004242 AND message_id=202;
COMMIT;
