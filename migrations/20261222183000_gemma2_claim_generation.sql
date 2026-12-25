-- Additive, durable claim generation independent of retry attempts.
-- Quiesce legacy attempt-only workers before switching binaries, otherwise
-- their finalizers do not know about the new generation fence. Existing
-- queue/vector rows remain intact; generation zero denotes an old claim or
-- an unclaimed row until a new qualified claim allocates a generation.
ALTER TABLE public.telegram_message_embeddings_gemma2
    ADD COLUMN claim_generation bigint NOT NULL DEFAULT 0
        CHECK (claim_generation >= 0);

CREATE TABLE public.telegram_gemma2_claim_clock (
    singleton smallint PRIMARY KEY CHECK (singleton = 1),
    generation bigint NOT NULL CHECK (generation >= 0)
);
INSERT INTO public.telegram_gemma2_claim_clock(singleton,generation) VALUES (1,0);

DO $$ BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'nedobot_mcp_ro') THEN
        REVOKE ALL ON TABLE public.telegram_gemma2_claim_clock FROM nedobot_mcp_ro;
    END IF;
END $$;
