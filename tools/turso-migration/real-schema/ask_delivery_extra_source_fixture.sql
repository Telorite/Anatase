-- Separate source epoch after exact coherent Ask25 source fixture and new
-- additive ledger SQL; all receipts synthetic, never invoke Telegram/provider.
SET timezone='UTC';
-- Previous completed claim remains non-reclaimable without an invented receipt.
DO $$ BEGIN
 IF EXISTS(SELECT 1 FROM ask_gateway_delivery) OR NOT EXISTS(
 SELECT 1 FROM ask_gateway_invocations WHERE instance_id='fixture-a' AND chat_id=-1004242 AND message_id=103 AND completed_at IS NOT NULL)
 THEN RAISE EXCEPTION 'historic source gateway changed at delivery upgrade'; END IF;
END $$;
-- Independent synthetic historical command IDs, none match runtime command700002.
INSERT INTO ask_gateway_invocations(instance_id,chat_id,message_id,claim_token,lease_until,completed_at,created_at)
SELECT 'test',-1002,n,('00000000-0000-0000-0000-'||lpad(n::text,12,'0'))::uuid,
 '2026-01-02 00:01:00+00','2026-01-02 00:00:00+00','2026-01-02 00:00:00+00'
FROM unnest(ARRAY[720001,720002,720003,720004,720005,720006,720007,720008,720009,720010,720011,720012,720013]) n;
-- The run owner is logical, not a physical FK. Preserve exactly typed outcomes
-- for rich confirmed, in-flight rich, fallback unknown, rich acceptance with
-- no addressable ID and fallback confirmed following a known rich rejection.
INSERT INTO ask_runs(chat_id,command_message_id,requester_user_id,question,status,delivery_outcome,delivery_certainty,created_at,completed_at)
VALUES
(-1002,720003,700001,'synthetic confirmed','completed','rich_delivered',NULL,'2026-01-02 00:00:00+00','2026-01-02 00:00:03+00'),
(-1002,720004,700001,'synthetic rich intent','delivery_pending','delivery_started',NULL,'2026-01-02 00:00:00+00',NULL),
(-1002,720005,700001,'synthetic fallback unknown','failed','fallback_delivery_unknown','unknown','2026-01-02 00:00:00+00','2026-01-02 00:00:04+00'),
(-1002,720006,700001,'synthetic accepted no ID','failed','accepted_without_id','unknown','2026-01-02 00:00:00+00','2026-01-02 00:00:03+00'),
(-1002,720007,700001,'synthetic fallback confirmed','completed','fallback_delivered',NULL,'2026-01-02 00:00:00+00','2026-01-02 00:00:04+00'),
(-1002,720009,700001,'synthetic rich unknown','failed','rich_delivery_unknown','unknown','2026-01-02 00:00:00+00','2026-01-02 00:00:03+00'),
(-1002,720010,700001,'synthetic fallback intent','failed','fallback_delivery_started',NULL,'2026-01-02 00:00:00+00','2026-01-02 00:00:03+00'),
(-1002,720011,700001,'synthetic fallback no ID','failed','accepted_without_id','unknown','2026-01-02 00:00:00+00','2026-01-02 00:00:04+00'),
(-1002,720012,700001,'synthetic fallback rejected','failed','fallback_rejected','rejected','2026-01-02 00:00:00+00','2026-01-02 00:00:04+00'),
(-1002,720013,700001,'synthetic fallback not attempted','failed','fallback_not_attempted','not_attempted','2026-01-02 00:00:00+00','2026-01-02 00:00:04+00');
INSERT INTO ask_gateway_delivery(instance_id,chat_id,message_id,claim_token,requester_user_id,preview_mode,preview_state,preview_message_id,preview_started_at,preview_finished_at,ask_run_id,answer_status,rich_state,rich_message_id,rich_started_at,rich_finished_at,fallback_state,fallback_message_id,fallback_started_at,fallback_finished_at)
SELECT g.instance_id,g.chat_id,g.message_id,g.claim_token,700001,v.preview_mode,v.preview_state,v.preview_id,'2026-01-02 00:00:00+00',v.preview_finished::timestamptz,r.id,v.answer_status,v.rich_state,v.rich_id,v.rich_started::timestamptz,v.rich_finished::timestamptz,v.fallback_state,v.fallback_id,v.fallback_started::timestamptz,v.fallback_finished::timestamptz
FROM (VALUES
(720001,'public_edit','sending',NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL),
(720002,'public_edit','unknown',NULL,'2026-01-02 00:00:01+00',NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL),
(720003,'public_edit','public_addressable',730003,'2026-01-02 00:00:01+00','completed','confirmed',730003,'2026-01-02 00:00:02+00','2026-01-02 00:00:03+00',NULL,NULL,NULL,NULL),
(720004,'private_draft','private_acknowledged',NULL,'2026-01-02 00:00:01+00','completed','sending',NULL,'2026-01-02 00:00:02+00',NULL,NULL,NULL,NULL,NULL),
(720005,'public_edit','rejected',NULL,'2026-01-02 00:00:01+00','completed','rejected',NULL,'2026-01-02 00:00:02+00','2026-01-02 00:00:03+00','unknown',NULL,'2026-01-02 00:00:03+00','2026-01-02 00:00:04+00'),
(720006,'public_edit','public_addressable',730006,'2026-01-02 00:00:01+00','completed','accepted_without_id',NULL,'2026-01-02 00:00:02+00','2026-01-02 00:00:03+00',NULL,NULL,NULL,NULL),
(720007,'private_draft','not_attempted',NULL,'2026-01-02 00:00:01+00','completed','not_attempted',NULL,'2026-01-02 00:00:02+00','2026-01-02 00:00:03+00','confirmed',730007,'2026-01-02 00:00:03+00','2026-01-02 00:00:04+00'),
(720008,'public_edit','accepted_without_id',NULL,'2026-01-02 00:00:01+00',NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL),
(720009,'public_edit','public_addressable',730009,'2026-01-02 00:00:01+00','completed','unknown',NULL,'2026-01-02 00:00:02+00','2026-01-02 00:00:03+00',NULL,NULL,NULL,NULL),
(720010,'public_edit','rejected',NULL,'2026-01-02 00:00:01+00','completed','rejected',NULL,'2026-01-02 00:00:02+00','2026-01-02 00:00:03+00','sending',NULL,'2026-01-02 00:00:03+00',NULL),
(720011,'private_draft','private_acknowledged',NULL,'2026-01-02 00:00:01+00','completed','rejected',NULL,'2026-01-02 00:00:02+00','2026-01-02 00:00:03+00','accepted_without_id',NULL,'2026-01-02 00:00:03+00','2026-01-02 00:00:04+00'),
(720012,'public_edit','rejected',NULL,'2026-01-02 00:00:01+00','completed','rejected',NULL,'2026-01-02 00:00:02+00','2026-01-02 00:00:03+00','rejected',NULL,'2026-01-02 00:00:03+00','2026-01-02 00:00:04+00'),
(720013,'public_edit','not_attempted',NULL,'2026-01-02 00:00:01+00','failed','not_attempted',NULL,'2026-01-02 00:00:02+00','2026-01-02 00:00:03+00','not_attempted',NULL,'2026-01-02 00:00:03+00','2026-01-02 00:00:04+00')
) AS v(command_id,preview_mode,preview_state,preview_id,preview_finished,answer_status,rich_state,rich_id,rich_started,rich_finished,fallback_state,fallback_id,fallback_started,fallback_finished)
JOIN ask_gateway_invocations g ON g.instance_id='test' AND g.chat_id=-1002 AND g.message_id=v.command_id
LEFT JOIN ask_runs r ON r.chat_id=g.chat_id AND r.command_message_id=g.message_id AND r.requester_user_id=700001;
-- Negative fixtures: source FK RESTRICT, phase consistency, no ID-free false
-- confirmed receipt and no fallback after ambiguous rich delivery.
DO $$ BEGIN
 BEGIN DELETE FROM ask_gateway_invocations WHERE instance_id='test' AND chat_id=-1002 AND message_id=720003;
  RAISE EXCEPTION 'gateway deletion should be restricted'; EXCEPTION WHEN foreign_key_violation THEN NULL; END;
 BEGIN UPDATE ask_gateway_delivery SET rich_message_id=NULL WHERE message_id=720003;
  RAISE EXCEPTION 'confirmed receipt cannot omit Telegram ID'; EXCEPTION WHEN check_violation THEN NULL; END;
 BEGIN UPDATE ask_gateway_delivery SET fallback_state='sending',fallback_started_at=now() WHERE message_id=720006;
  RAISE EXCEPTION 'unknown rich delivery cannot permit fallback'; EXCEPTION WHEN check_violation THEN NULL; END;
 IF EXISTS(SELECT 1 FROM ask_gateway_delivery WHERE message_id=700002) THEN RAISE EXCEPTION 'runtime command preseeded'; END IF;
END $$;
