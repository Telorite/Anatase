-- Synthetic source labels only. No moderation actions.
SET timezone = 'Europe/Helsinki';
INSERT INTO spam_label_events(chat_id,telegram_user_id,label,subtype,source,reason,evidence,operator_telegram_user_id,created_at)
VALUES
(-1004242,7001,'spam','advertisement','owner_review','synthetic older spam','[{"exact":9007199254740993}]',901,'2026-01-01 02:00:00.123456+02'),
(-1004242,7001,'spam','advertisement','owner_manual','synthetic manual','[]',902,'2026-01-01 02:00:01.123456+02'),
(-1004242,7001,'not_spam','confirmed_normal','owner_review','synthetic later ham tie','[{"kind":"fixture"}]',903,'2026-01-01 02:00:01.123456+02'),
(-1004242,7002,'spam',NULL,'legacy_backfill','synthetic legacy','{"legacy":true}',NULL,'2026-01-01 02:00:02+02'),
(-1004243,7001,'spam','advertisement','system','synthetic other chat','[]',NULL,'2026-01-01 02:00:03+02'),
(-1004242,7003,'spam',NULL,'system','deleted reservation','[]',NULL,'2026-01-01 02:00:03+02');
DELETE FROM spam_label_events WHERE reason='deleted reservation';
BEGIN;
INSERT INTO spam_label_events(chat_id,telegram_user_id,label,source,reason) VALUES(-1004242,7003,'spam','system','rolled back reservation');
ROLLBACK;
