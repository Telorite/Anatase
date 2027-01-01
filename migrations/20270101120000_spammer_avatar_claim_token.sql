-- Avatar rows are physically removed when a normal label is confirmed.
-- Attempts and the logical key can repeat after re-enqueue; neither fences
-- an old provider result. Quiesce legacy attempt-only workers before
-- deploying the token-aware binary. A NULL token also represents an old
-- processing row, which only a new claim may finalize.
ALTER TABLE public.spammer_avatar_embeddings
    ADD COLUMN claim_token uuid,
    ADD CONSTRAINT spammer_avatar_claim_token_processing
        CHECK (claim_token IS NULL OR status = 'processing');
