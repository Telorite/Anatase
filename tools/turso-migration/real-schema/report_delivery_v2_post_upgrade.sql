-- Verify authoritative PG transformation, then add a v2-only in-flight row.
DO $$
BEGIN
 IF (SELECT count(*) FROM telegram_report_deliveries WHERE status='delivery_unknown' AND lease_expires_at IS NULL AND error_kind='legacy_report_delivery_unknown')<>3
 OR NOT EXISTS(SELECT 1 FROM telegram_report_deliveries WHERE report_id=1 AND admin_user_id=9003 AND status='delivery_unknown' AND attempt_count=4 AND telegram_message_id=9303)
 OR (SELECT count(*) FROM telegram_report_deliveries WHERE status='unreachable' AND attempt_count=5 AND error_kind='telegram_retry_exhausted' AND lease_expires_at IS NULL)<>2
 OR (SELECT count(*) FROM telegram_report_deliveries WHERE status='accepted_unaddressable' AND error_kind='legacy_report_address_missing' AND lease_expires_at IS NULL)<>2
 OR (SELECT array_agg(status ORDER BY id) FROM telegram_reports)<>ARRAY['pending','partial','pending','failed','sent','pending']::text[]
 THEN RAISE EXCEPTION 'report delivery v2 legacy source normalization mismatch'; END IF;
END $$;
-- Valid corrected worker's pre-send/ambiguous phase is not legacy processing.
INSERT INTO telegram_report_deliveries(report_id,admin_user_id,status,attempt_count,next_attempt_at,lease_expires_at,telegram_message_id,error_kind,created_at,updated_at)
VALUES(8,9001,'sending',1,'2026-01-01 00:00:00+00','2026-01-01 00:10:00+00',NULL,NULL,'2026-01-01 00:00:00+00','2026-01-01 00:00:00+00');
