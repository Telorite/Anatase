-- Run after the original combined archive fixture; source-only historical
-- projection. Two actual typed message parents, no QR/embedding job tables.
SET timezone = 'Europe/Helsinki';
INSERT INTO telegram_messages(chat_id,message_id,user_id,text,raw_json,created_at,updated_at,has_links)
VALUES (-1004242,201,7001,'see this','{"message_id":201,"date":1767225600,"chat":{"id":-1004242,"type":"supergroup","title":"Synthetic"},"from":{"id":7001,"is_bot":false,"first_name":"Demo"},"text":"see this","entities":[{"type":"text_link","offset":4,"length":4,"url":"https://example.invalid/path"}]}','2026-01-01 02:00:00.123456+02','2026-01-01 02:00:00.123457+02',true),
(-1004242,202,7002,'link removed','{"message_id":202,"date":1767225600,"edit_date":1767225603,"chat":{"id":-1004242,"type":"supergroup","title":"Synthetic"},"from":{"id":7002,"is_bot":false,"first_name":"Demo"},"text":"link removed"}','2026-01-01 02:00:01+02','2026-01-01 02:00:03+02',false);
UPDATE telegram_messages SET edited_at='2026-01-01 02:00:03+02',edit_count=1 WHERE chat_id=-1004242 AND message_id=202;
INSERT INTO telegram_message_url_evidence(chat_id,message_id,parser_version,item_index,kind,source,target_sha256,host,display_hint,privacy_sensitive,created_at,qr_relation)
VALUES (-1004242,201,2,0,'url','telegram_entity',repeat('a',64),'example.invalid','example.invalid',false,'2026-01-01 02:00:00.123456+02',NULL),
(-1004242,201,2,0,'url','qr',repeat('b',64),'example.invalid','example.invalid',true,'2026-01-01 02:00:00.123457+02','external');
-- Deliberately opaque historical hashes: prove exact preservation, not
-- parser fingerprint equality. Runtime gate should exercise new messages.
INSERT INTO telegram_message_url_evidence_runs(chat_id,message_id,parser_version,source_fingerprint,target_count,processed_at)
VALUES(-1004242,201,2,repeat('d',64),2,'2026-01-01 02:00:00.123457+02'),
(-1004242,202,2,repeat('f',64),0,'2026-01-01 02:00:03+02');
