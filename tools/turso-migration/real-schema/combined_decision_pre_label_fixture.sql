-- Source-only trigger oracle. No real challenge or external actions.
-- Initial source merge trigger uses max(first-message,Decision) and contact.
DO $$
BEGIN
 IF NOT EXISTS(SELECT 1 FROM telegram_new_user_profile_audits WHERE chat_id=-1004242 AND telegram_user_id=7001
   AND risk_decision_job_id=5 AND risk_score=97 AND risk_level='high') THEN
   RAISE EXCEPTION 'expected source merge trigger output absent';
 END IF;
END $$;
-- Next owner-normal label must revive only source recheck of this failed
-- synthetic challenge; no worker is ever started.
UPDATE telegram_risk_captcha_challenges SET status='failed' WHERE chat_id=-1004242 AND telegram_user_id=7001 AND decision_job_id=5;
