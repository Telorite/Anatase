-- A gateway's completed_at is a non-reclaimability fence, NOT a Telegram
-- receipt. Historic completed claims remain untouched; new outbound attempts
-- have separate, explicit receipts. Retain the initial rich outcome even if
-- a proven rejection permits a separate fallback attempt.
CREATE TABLE ask_gateway_delivery (
    instance_id TEXT NOT NULL,
    chat_id BIGINT NOT NULL,
    message_id INTEGER NOT NULL,
    claim_token UUID NOT NULL,
    requester_user_id BIGINT NOT NULL CHECK (requester_user_id > 0),
    preview_mode TEXT NOT NULL CHECK (preview_mode IN ('public_edit', 'private_draft')),
    preview_state TEXT NOT NULL CHECK (preview_state IN ('sending','private_acknowledged','public_addressable','accepted_without_id','unknown','rejected','not_attempted')),
    preview_message_id INTEGER CHECK (preview_message_id > 0),
    preview_started_at TIMESTAMPTZ NOT NULL,
    preview_finished_at TIMESTAMPTZ,
    ask_run_id BIGINT,
    answer_status TEXT CHECK (answer_status IN ('completed','failed')),
    rich_state TEXT CHECK (rich_state IN ('sending','confirmed','accepted_without_id','unknown','rejected','not_attempted')),
    rich_message_id INTEGER CHECK (rich_message_id > 0),
    rich_started_at TIMESTAMPTZ,
    rich_finished_at TIMESTAMPTZ,
    fallback_state TEXT CHECK (fallback_state IN ('sending','confirmed','accepted_without_id','unknown','rejected','not_attempted')),
    fallback_message_id INTEGER CHECK (fallback_message_id > 0),
    fallback_started_at TIMESTAMPTZ,
    fallback_finished_at TIMESTAMPTZ,
    PRIMARY KEY (instance_id, chat_id, message_id),
    FOREIGN KEY (instance_id, chat_id, message_id) REFERENCES ask_gateway_invocations ON DELETE RESTRICT,
    CHECK ((preview_state = 'public_addressable') = (preview_message_id IS NOT NULL)),
    CHECK (preview_state <> 'public_addressable' OR preview_mode = 'public_edit'),
    CHECK (preview_state <> 'private_acknowledged' OR preview_mode = 'private_draft'),
    CHECK ((preview_state = 'sending') = (preview_finished_at IS NULL)),
    CHECK ((rich_state IS NULL) = (rich_started_at IS NULL)),
    CHECK ((rich_state IS NULL) = (answer_status IS NULL)),
    CHECK (answer_status IS NULL OR answer_status = 'failed' OR ask_run_id IS NOT NULL),
    CHECK ((rich_state IS NULL OR rich_state = 'sending') = (rich_finished_at IS NULL)),
    CHECK (COALESCE(rich_state = 'confirmed', false) = (rich_message_id IS NOT NULL)),
    CHECK ((fallback_state IS NULL) = (fallback_started_at IS NULL)),
    CHECK (fallback_state IS NULL OR COALESCE(rich_state IN ('rejected','not_attempted'), false)),
    CHECK ((fallback_state IS NULL OR fallback_state = 'sending') = (fallback_finished_at IS NULL)),
    CHECK (COALESCE(fallback_state = 'confirmed', false) = (fallback_message_id IS NOT NULL))
);
DO $$ BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'nedobot_mcp_ro') THEN
        REVOKE ALL ON TABLE ask_gateway_delivery FROM nedobot_mcp_ro;
    END IF;
END $$;
