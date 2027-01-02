-- Requires quiesced old report workers. Every legacy processing row could
-- already have reached Telegram; never infer non-delivery from a missing ID.
LOCK TABLE telegram_reports, telegram_report_deliveries IN ACCESS EXCLUSIVE MODE;
ALTER TABLE telegram_report_deliveries DROP CONSTRAINT telegram_report_deliveries_status_check;
ALTER TABLE telegram_report_deliveries ADD CONSTRAINT telegram_report_deliveries_status_check
    CHECK (status IN ('pending','processing','sending','sent','unreachable','failed','delivery_unknown','accepted_unaddressable'));
UPDATE telegram_report_deliveries
SET status='delivery_unknown', error_kind='legacy_report_delivery_unknown', lease_expires_at=NULL
WHERE status='processing';
UPDATE telegram_report_deliveries
SET status='unreachable', error_kind='telegram_retry_exhausted', lease_expires_at=NULL
WHERE status IN ('pending','failed') AND attempt_count>=5;
UPDATE telegram_report_deliveries
SET status='accepted_unaddressable', error_kind='legacy_report_address_missing', lease_expires_at=NULL
WHERE status='sent' AND (telegram_message_id IS NULL OR telegram_message_id<=0);
UPDATE telegram_reports AS report SET status=CASE
    WHEN totals.total=totals.sent THEN 'sent'
    WHEN totals.sent>0 THEN 'partial'
    WHEN totals.active>0 THEN 'pending'
    ELSE 'failed' END
FROM (SELECT report_id,count(*) AS total,count(*) FILTER (WHERE status='sent') AS sent,
    count(*) FILTER (WHERE status IN ('pending','processing','sending','failed')) AS active
    FROM telegram_report_deliveries GROUP BY report_id) AS totals
WHERE report.id=totals.report_id;
