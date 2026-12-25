-- AFTER exact incremental SQL. Preserve generation-zero legacy row and old
-- ready vector unchanged; represent later committed claim history separately.
DO $$ BEGIN
 IF (SELECT count(*) FROM telegram_gemma2_claim_clock WHERE singleton=1 AND generation=0) <> 1
    OR EXISTS (SELECT 1 FROM telegram_message_embeddings_gemma2 WHERE claim_generation<>0)
    OR NOT EXISTS (SELECT 1 FROM telegram_message_embeddings_gemma2 WHERE message_id=207 AND status='processing' AND claim_generation=0)
 THEN RAISE EXCEPTION 'Gemma2 additive migration lost legacy state'; END IF;
END $$;
BEGIN;
UPDATE telegram_gemma2_claim_clock SET generation=11 WHERE singleton=1;
UPDATE telegram_message_embeddings_gemma2 SET claim_generation=7 WHERE chat_id=-1004242 AND message_id=203;
COMMIT;
-- Clock exceeds retained max due completed/deleted claims, not MAX(row generation).
