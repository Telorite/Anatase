-- Source-only combined migration closure for actual Decision generation.
SET timezone='UTC';
-- Source normal label inserted by spam_label_source_fixture has revoked
-- earlier Decision/contact metrics and scheduled challenge recheck.
DO $$
BEGIN
 IF NOT EXISTS(SELECT 1 FROM telegram_new_user_profile_audits WHERE chat_id=-1004242 AND telegram_user_id=7001
    AND risk_decision_job_id IS NULL AND risk_decision_score=0 AND risk_contact_score=0 AND risk_level='low') THEN
    RAISE EXCEPTION 'normal label did not revoke profile score';
 END IF;
 IF NOT EXISTS(SELECT 1 FROM telegram_risk_captcha_challenges WHERE chat_id=-1004242 AND telegram_user_id=7001
    AND decision_job_id=5 AND status='pending' AND setup_error_kind='decision_recheck') THEN
    RAISE EXCEPTION 'normal label did not schedule source challenge recheck';
 END IF;
END $$;

-- Existing actual source fixture user 7001 was a bot/admin. This separate
-- Decision artifact makes primary source a human nonadmin with a recent
-- authored message, preserving old join service 8d earlier.
-- Preserve poll and its dependent data without making the former
-- synthetic bot's old poll another authored contribution by primary human.
UPDATE telegram_messages SET user_id=7199,raw_json=jsonb_set(raw_json,'{from,id}','7199'::jsonb) WHERE chat_id=-1004242 AND message_id=101;
UPDATE telegram_user_profiles SET is_bot=false,username='fixturehuman' WHERE telegram_user_id=7001;
UPDATE telegram_chat_users SET first_seen_at='2026-01-01 00:00:00+00',last_seen_at='2026-01-01 00:00:00+00',
first_message_id=501,last_message_id=501,message_count=1,is_admin=false,is_present=true,member_status='member',
member_observed_at='2026-01-01 00:00:00+00' WHERE chat_id=-1004242 AND telegram_user_id=7001;
UPDATE telegram_chat_member_snapshots SET status='member',is_admin=false,is_present=true,raw_json='{"fixture":"human member"}',
observed_at='2026-01-01 00:00:00+00' WHERE chat_id=-1004242 AND telegram_user_id=7001;
INSERT INTO telegram_user_profiles(telegram_user_id,first_name,username,last_seen_at,updated_at,is_bot)
VALUES(7101,'Clean','clean_fixture','2026-01-01 00:00:00+00','2026-01-01 00:00:00+00',false),
(7102,'Ham','ham_fixture','2026-01-01 00:00:00+00','2026-01-01 00:00:00+00',false),
(7103,'Admin','admin_fixture','2026-01-01 00:00:00+00','2026-01-01 00:00:00+00',false),
(7104,'Bot','bot_fixture','2026-01-01 00:00:00+00','2026-01-01 00:00:00+00',true);
INSERT INTO telegram_chat_users(chat_id,telegram_user_id,first_seen_at,last_seen_at,first_message_id,last_message_id,message_count,is_admin,is_present,member_status,member_observed_at)
VALUES(-1004242,7101,'2026-01-01 00:00:00+00','2026-01-01 00:00:00+00',502,502,1,false,true,'member','2026-01-01 00:00:00+00'),
(-1004242,7102,'2026-01-01 00:00:00+00','2026-01-01 00:00:00+00',503,503,1,false,true,'member','2026-01-01 00:00:00+00'),
(-1004242,7103,'2026-01-01 00:00:00+00','2026-01-01 00:00:00+00',504,504,1,true,true,'administrator','2026-01-01 00:00:00+00'),
(-1004242,7104,'2026-01-01 00:00:00+00','2026-01-01 00:00:00+00',505,505,1,false,true,'member','2026-01-01 00:00:00+00');
INSERT INTO telegram_chat_member_snapshots(chat_id,telegram_user_id,status,is_admin,is_present,raw_json,observed_at)
VALUES(-1004242,7101,'member',false,true,'{}','2026-01-01 00:00:00+00'),
(-1004242,7102,'member',false,true,'{}','2026-01-01 00:00:00+00'),
(-1004242,7103,'administrator',true,true,'{}','2026-01-01 00:00:00+00'),
(-1004242,7104,'member',false,true,'{}','2026-01-01 00:00:00+00');
INSERT INTO telegram_messages(chat_id,message_id,user_id,text,raw_json,created_at,updated_at)
VALUES(-1004242,500,7001,NULL,'{"message_id":500,"date":1766534400,"chat":{"id":-1004242,"type":"supergroup","title":"Synthetic"},"from":{"id":7001,"is_bot":false,"first_name":"Demo"},"new_chat_members":[{"id":7001,"is_bot":false,"first_name":"Demo"}]}','2025-12-24 00:00:00+00','2025-12-24 00:00:00+00'),
(-1004242,501,7001,'synthetic authored contribution','{"message_id":501,"date":1767225600,"chat":{"id":-1004242,"type":"supergroup","title":"Synthetic"},"from":{"id":7001,"is_bot":false,"first_name":"Demo"},"text":"synthetic authored contribution"}','2026-01-01 00:00:00+00','2026-01-01 00:00:00+00'),
(-1004242,502,7101,'synthetic clean contribution','{"message_id":502,"date":1767225600,"chat":{"id":-1004242,"type":"supergroup","title":"Synthetic"},"from":{"id":7101,"is_bot":false,"first_name":"Clean"},"text":"synthetic clean contribution"}','2026-01-01 00:00:00+00','2026-01-01 00:00:00+00'),
(-1004242,503,7102,'synthetic ham contribution','{"message_id":503,"date":1767225600,"chat":{"id":-1004242,"type":"supergroup","title":"Synthetic"},"from":{"id":7102,"is_bot":false,"first_name":"Ham"},"text":"synthetic ham contribution"}','2026-01-01 00:00:00+00','2026-01-01 00:00:00+00'),
(-1004242,504,7103,'synthetic admin contribution','{"message_id":504,"date":1767225600,"chat":{"id":-1004242,"type":"supergroup","title":"Synthetic"},"from":{"id":7103,"is_bot":false,"first_name":"Admin"},"text":"synthetic admin contribution"}','2026-01-01 00:00:00+00','2026-01-01 00:00:00+00'),
(-1004242,505,7104,'synthetic bot contribution','{"message_id":505,"date":1767225600,"chat":{"id":-1004242,"type":"supergroup","title":"Synthetic"},"from":{"id":7104,"is_bot":true,"first_name":"Bot"},"text":"synthetic bot contribution"}','2026-01-01 00:00:00+00','2026-01-01 00:00:00+00'),
(-1004242,104,7002,'synthetic revocable source','{"message_id":104,"date":1767225600,"chat":{"id":-1004242,"type":"supergroup","title":"Synthetic"},"from":{"id":7002,"is_bot":false,"first_name":"Human"},"text":"synthetic revocable source"}','2026-01-01 00:00:00+00','2026-01-01 00:00:00+00');
-- Source edit trigger must distinguish unchanged input from a real revision.
UPDATE telegram_messages SET text=text,edited_at=edited_at WHERE chat_id=-1004242 AND message_id=104;
DO $$
BEGIN
 IF NOT EXISTS(SELECT 1 FROM telegram_new_user_profile_audits WHERE chat_id=-1004242 AND telegram_user_id=7002 AND risk_decision_job_id=4) THEN
   RAISE EXCEPTION 'unchanged source invalidated Decision';
 END IF;
END $$;
UPDATE telegram_messages SET text='synthetic revised source',edited_at='2026-01-01 00:00:03+00',updated_at='2026-01-01 00:00:03+00'
WHERE chat_id=-1004242 AND message_id=104;
DO $$
BEGIN
 IF NOT EXISTS(SELECT 1 FROM telegram_new_user_profile_audits WHERE chat_id=-1004242 AND telegram_user_id=7002 AND risk_decision_job_id IS NULL) THEN
    RAISE EXCEPTION 'changed source did not invalidate Decision';
 END IF;
END $$;

-- Previous label IDs 6/7 were deleted/rolled back; primary latest spam8
-- makes current generation source proof possible. The clean user has no
-- label or historical action; ham/admin/bot negative subjects separate.
INSERT INTO spam_label_events(chat_id,telegram_user_id,label,subtype,source,reason,evidence,operator_telegram_user_id,created_at)
VALUES(-1004242,7001,'spam','advertisement','owner_manual','synthetic primary label','[]',902,'2026-01-01 00:00:05+00'),
(-1004242,7102,'not_spam','confirmed_normal','owner_review','synthetic ham veto','[]',903,'2026-01-01 00:00:05+00');
