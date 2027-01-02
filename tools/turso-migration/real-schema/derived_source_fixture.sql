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
